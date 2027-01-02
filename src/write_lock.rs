//! Per-table commit lock shared by the HTTP server and the Postgres frontend.
//!
//! [`LockingCommitter`] takes the mutex only on a task that set [`COMMIT_SCOPE`], and only
//! while `inner` commits or while a [`crate::commit::CommitGuard`] is held. A bounded ring of
//! superseded `main` snapshot ids turns a stale local plan into a conflict before the catalog
//! round trip. [`InsertGroups`] is the Postgres INSERT grouper: append and merge-on-read
//! statements that arrive within `linger` share one `write_rows`.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
#[cfg(feature = "pg")]
use std::time::Duration;
use std::time::Instant;

#[cfg(feature = "pg")]
use arrow_array::RecordBatch;
use async_trait::async_trait;
use iceberg::spec::MAIN_BRANCH;
use iceberg::{Error, ErrorKind, Result, TableIdent, TableRequirement, TableUpdate};
#[cfg(feature = "pg")]
use tokio::sync::{oneshot, watch};

use crate::commit::{CommitGuard, CommitPhase, TableChange, TableCommitter, private};
use crate::error::mutex_lock;
#[cfg(feature = "pg")]
use crate::mutate::{RowMutator, WriteMode, WriteOutcome};

/// Table name plus the commit-lock wait and re-entrant guard depth on this task.
#[derive(Clone)]
pub(crate) struct CommitScope {
    pub table: String,
    pub wait_us: Arc<AtomicU64>,
    pub held: Arc<AtomicUsize>,
    fresh_depth: Arc<AtomicUsize>,
}

tokio::task_local! {
    pub(crate) static COMMIT_SCOPE: CommitScope;
}

/// Run `fut` as a commit for `table`. Catalog commits on this task take the per-table lock.
/// The returned wait is how long those commits blocked on the lock.
pub(crate) async fn with_commit_table<F: Future>(table: String, fut: F) -> (F::Output, u64) {
    let wait_us = Arc::new(AtomicU64::new(0));
    let scope = CommitScope {
        table,
        wait_us: Arc::clone(&wait_us),
        held: Arc::new(AtomicUsize::new(0)),
        fresh_depth: Arc::new(AtomicUsize::new(0)),
    };
    let out = COMMIT_SCOPE.scope(scope, fut).await;
    (out, wait_us.load(Ordering::Relaxed))
}

struct ScopedLockGuard {
    _lock: Option<tokio::sync::OwnedMutexGuard<()>>,
    held: Arc<AtomicUsize>,
    fresh_depth: Option<Arc<AtomicUsize>>,
}

impl Drop for ScopedLockGuard {
    fn drop(&mut self) {
        if let Some(depth) = &self.fresh_depth {
            depth.fetch_sub(1, Ordering::AcqRel);
        }
        self.held.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Holds [`TableWriteLocks`] only while `inner` commits (or while a caller holds a
/// [`CommitGuard`] from [`TableCommitter::acquire_commit_guard`]), and only on a task that
/// set [`COMMIT_SCOPE`].
pub(crate) struct LockingCommitter {
    inner: Arc<dyn TableCommitter>,
    locks: TableWriteLocks,
}

impl LockingCommitter {
    pub(crate) fn new(inner: Arc<dyn TableCommitter>, locks: TableWriteLocks) -> Self {
        Self { inner, locks }
    }

    /// Skip the superseded-snapshot hint if metadata will be loaded *after* taking the lock.
    /// In particular, an external rollback can legitimately restore a superseded snapshot.
    async fn guard(&self, fresh: bool) -> Result<Option<CommitGuard>> {
        let Ok(scope) = COMMIT_SCOPE.try_with(|scope| scope.clone()) else {
            return Ok(None);
        };
        let lock = if scope.held.load(Ordering::Acquire) == 0 {
            let (guard, waited) = self.locks.acquire_timed(&scope.table).await?;
            scope.wait_us.fetch_add(waited, Ordering::Relaxed);
            Some(guard)
        } else {
            None
        };
        scope.held.fetch_add(1, Ordering::AcqRel);
        let fresh_depth = fresh.then(|| {
            scope.fresh_depth.fetch_add(1, Ordering::AcqRel);
            Arc::clone(&scope.fresh_depth)
        });
        Ok(Some(CommitGuard::new(ScopedLockGuard {
            _lock: lock,
            held: scope.held,
            fresh_depth,
        })))
    }
}

impl std::fmt::Debug for LockingCommitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LockingCommitter").field("inner", &self.inner).finish_non_exhaustive()
    }
}

impl private::Sealed for LockingCommitter {}

#[async_trait]
impl TableCommitter for LockingCommitter {
    async fn commit(&self, changes: Vec<TableChange>) -> Result<()> {
        let scope = COMMIT_SCOPE.try_with(|scope| scope.clone()).ok();
        let fresh = scope.as_ref().is_some_and(|s| s.fresh_depth.load(Ordering::Acquire) > 0);
        let _guard = match scope {
            Some(ref scope) if scope.held.load(Ordering::Acquire) == 0 => {
                let (guard, waited) = self.locks.acquire_timed(&scope.table).await?;
                scope.wait_us.fetch_add(waited, Ordering::Relaxed);
                Some(guard)
            }
            _ => None,
        };
        if !fresh && self.locks.has_superseded(&changes)? {
            return Err(Error::new(
                ErrorKind::CatalogCommitConflicts,
                "commit conflict: expected snapshot was superseded by a local commit",
            )
            .with_retryable(true));
        }
        let transitions = extract_main_transitions(&changes);
        let out = self.inner.commit(changes).await;
        if out.is_ok() {
            self.locks.record_transitions(&transitions)?;
        }
        out
    }

    fn atomic_multi_table(&self) -> bool {
        self.inner.atomic_multi_table()
    }

    async fn acquire_commit_guard(&self, phase: CommitPhase) -> Result<Option<CommitGuard>> {
        self.guard(phase == CommitPhase::Rebase).await
    }
}

const MAX_SUPERSEDED_PER_TABLE: usize = 16;

/// Per-table mutex held by [`LockingCommitter`] for catalog commits and rebases, plus a
/// bounded ring of recently superseded `main` snapshot IDs so a concurrent local writer
/// planned against an already-replaced snapshot enters rebase without a doomed 409 round-trip.
#[derive(Clone, Default)]
pub(crate) struct TableWriteLocks {
    inner: Arc<std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    superseded: Arc<std::sync::Mutex<HashMap<TableIdent, VecDeque<i64>>>>,
}

impl TableWriteLocks {
    pub(crate) async fn acquire(&self, table: &str) -> Result<tokio::sync::OwnedMutexGuard<()>> {
        Ok(self.acquire_timed(table).await?.0)
    }

    pub(crate) async fn acquire_timed(&self, table: &str) -> Result<(tokio::sync::OwnedMutexGuard<()>, u64)> {
        let lock = {
            let mut map = mutex_lock(&self.inner, "table write lock")?;
            map.entry(table.to_string()).or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))).clone()
        };
        let started = Instant::now();
        let guard = lock.lock_owned().await;
        Ok((guard, started.elapsed().as_micros() as u64))
    }

    fn has_superseded(&self, changes: &[TableChange]) -> Result<bool> {
        let map = mutex_lock(&self.superseded, "superseded snapshot")?;
        for change in changes {
            let Some(ring) = map.get(&change.ident) else {
                continue;
            };
            for req in &change.requirements {
                if let TableRequirement::RefSnapshotIdMatch {
                    r#ref,
                    snapshot_id: Some(expected),
                } = req
                    && r#ref == MAIN_BRANCH
                    && ring.contains(expected)
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    fn record_transitions(&self, transitions: &[(TableIdent, Option<i64>, i64)]) -> Result<()> {
        if transitions.is_empty() {
            return Ok(());
        }
        let mut map = mutex_lock(&self.superseded, "superseded snapshot")?;
        for (ident, old_id, new_id) in transitions {
            let ring = map.entry(ident.clone()).or_default();
            ring.retain(|id| id != new_id);
            if let Some(old) = old_id
                && old != new_id
                && !ring.contains(old)
            {
                if ring.len() >= MAX_SUPERSEDED_PER_TABLE {
                    ring.pop_front();
                }
                ring.push_back(*old);
            }
        }
        Ok(())
    }
}

fn extract_main_transitions(changes: &[TableChange]) -> Vec<(TableIdent, Option<i64>, i64)> {
    let mut out = Vec::new();
    for change in changes {
        let new_id = change.updates.iter().find_map(|u| match u {
            TableUpdate::SetSnapshotRef { ref_name, reference } if ref_name == MAIN_BRANCH => Some(reference.snapshot_id),
            _ => None,
        });
        let Some(new_id) = new_id else {
            continue;
        };
        let old_id = change.requirements.iter().find_map(|r| match r {
            TableRequirement::RefSnapshotIdMatch { r#ref, snapshot_id } if r#ref == MAIN_BRANCH => *snapshot_id,
            _ => None,
        });
        out.push((change.ident.clone(), old_id, new_id));
    }
    out
}

/// Fresh table guard taken before a merge-on-read lookup, held through the base commit.
/// Append does not use this; its commit lock is enough.
pub(crate) async fn fresh_merge_guard(committer: &dyn TableCommitter) -> Result<Option<CommitGuard>> {
    committer.acquire_commit_guard(CommitPhase::Rebase).await
}

/// Concurrent `INSERT` statements for one table and mode that arrive within `linger` and fit
/// in `max_rows` share one [`RowMutator::write_rows`]. Each caller keeps its own row count.
/// One error fails the whole group. Merge-on-write does not enter here.
#[cfg(feature = "pg")]
pub(crate) struct InsertGroups {
    linger: Duration,
    max_rows: u64,
    tables: std::sync::Mutex<HashMap<(String, WriteMode), Flight>>,
    committer: Arc<LockingCommitter>,
}

#[cfg(feature = "pg")]
impl std::fmt::Debug for InsertGroups {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InsertGroups")
            .field("linger", &self.linger)
            .field("max_rows", &self.max_rows)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "pg")]
struct Flight {
    rows: u64,
    pieces: Vec<Piece>,
    sealed: watch::Sender<()>,
}

#[cfg(feature = "pg")]
struct PendingFlight<'a> {
    groups: &'a InsertGroups,
    key: Option<(String, WriteMode)>,
}

#[cfg(feature = "pg")]
impl PendingFlight<'_> {
    fn take(&mut self) -> Vec<Piece> {
        let Some(key) = self.key.take() else {
            return Vec::new();
        };
        // Drop cannot return an iceberg error. Recover a poisoned map so waiters still wake.
        let mut map = self.groups.tables.lock().unwrap_or_else(|err| err.into_inner());
        map.remove(&key).map(|flight| flight.pieces).unwrap_or_default()
    }
}

#[cfg(feature = "pg")]
impl Drop for PendingFlight<'_> {
    fn drop(&mut self) {
        self.take();
    }
}

#[cfg(feature = "pg")]
struct Piece {
    rows: u64,
    batches: Vec<RecordBatch>,
    done: oneshot::Sender<std::result::Result<WriteOutcome, Arc<Error>>>,
}

#[cfg(feature = "pg")]
impl InsertGroups {
    pub(crate) fn new(linger_ms: u64, max_rows: u64, committer: Arc<LockingCommitter>) -> Self {
        Self {
            linger: Duration::from_millis(linger_ms),
            max_rows: max_rows.max(1),
            tables: std::sync::Mutex::new(HashMap::new()),
            committer,
        }
    }

    /// Commit `batches` with any peers that join this table and `mode`. The returned count is
    /// this statement's rows, including when the snapshot also contains other statements.
    pub(crate) async fn write(
        &self,
        ident: &TableIdent,
        mode: WriteMode,
        primary_key: Option<String>,
        batches: Vec<RecordBatch>,
        mutator: Arc<RowMutator>,
    ) -> Result<u64> {
        let rows = batches.iter().map(|b| b.num_rows() as u64).sum();
        if rows == 0 {
            return Ok(0);
        }
        let table = ident.to_string();
        let ident = ident.clone();
        let (tx, rx) = oneshot::channel();
        let lead = self.join(&table, mode, rows, batches, tx).await?;
        if let Some(flight) = lead {
            self.lead(&table, mode, flight, move |all| {
                let mutator = Arc::clone(&mutator);
                let ident = ident.clone();
                let primary_key = primary_key.clone();
                async move { mutator.write_rows(&ident, mode, primary_key.as_deref(), all).await }
            })
            .await?;
        }
        let out = rx.await.map_err(|_| crate::error::unexpected("write group dropped"))?;
        if let Ok(outcome) = &out {
            crate::pg::note_committed_write(&table, outcome);
        }
        // Followers share the snapshot. The row count stays this statement's.
        out.map(|_| rows).map_err(|err| match Arc::try_unwrap(err) {
            Ok(err) => err,
            Err(err) => Error::new(err.kind(), err.to_string()),
        })
    }

    async fn join(
        &self,
        table: &str,
        mode: WriteMode,
        rows: u64,
        batches: Vec<RecordBatch>,
        done: oneshot::Sender<std::result::Result<WriteOutcome, Arc<Error>>>,
    ) -> Result<Option<PendingFlight<'_>>> {
        let key = (table.to_string(), mode);
        loop {
            let mut sealed = {
                let mut map = mutex_lock(&self.tables, "insert group")?;
                if let Some(flight) = map.get_mut(&key) {
                    if let Some(total) = flight.rows.checked_add(rows).filter(|n| *n <= self.max_rows) {
                        flight.rows = total;
                        flight.pieces.push(Piece { rows, batches, done });
                        return Ok(None);
                    }
                    flight.sealed.subscribe()
                } else {
                    map.insert(
                        key.clone(),
                        Flight {
                            rows,
                            pieces: vec![Piece { rows, batches, done }],
                            sealed: watch::channel(()).0,
                        },
                    );
                    return Ok(Some(PendingFlight { groups: self, key: Some(key) }));
                }
            };
            let _ = sealed.changed().await;
        }
    }

    async fn lead<F, Fut>(&self, table: &str, mode: WriteMode, mut flight: PendingFlight<'_>, commit: F) -> Result<()>
    where
        F: FnOnce(Vec<RecordBatch>) -> Fut + Send,
        Fut: Future<Output = Result<WriteOutcome>> + Send,
    {
        if self.linger.is_zero() {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(self.linger).await;
        }
        let started = Instant::now();
        let ((pieces, committed), wait) = with_commit_table(table.to_string(), async {
            // Two merge-on-read batches revising different keys can replace the same delete vector.
            // Queue before the lookup, not after producing files that must be discarded.
            let guard = if mode == WriteMode::MergeOnRead {
                match fresh_merge_guard(self.committer.as_ref()).await {
                    Ok(guard) => guard,
                    Err(err) => return (flight.take(), Err(err)),
                }
            } else {
                None
            };
            let mut pieces = flight.take();
            let all = pieces.iter_mut().flat_map(|p| std::mem::take(&mut p.batches)).collect();
            let committed = commit(all).await;
            drop(guard);
            (pieces, committed)
        })
        .await;
        let mutate_us = started.elapsed().as_micros() as u64;
        let committed = committed.map(|mut outcome| {
            outcome.lock_wait_us = wait;
            outcome.mutate_us = mutate_us.saturating_sub(wait);
            outcome
        });
        let shared = committed.map_err(Arc::new);
        for piece in pieces {
            let one = shared.clone().map(|outcome| WriteOutcome { rows: piece.rows, ..outcome });
            let _ = piece.done.send(one);
        }
        Ok(())
    }
}
