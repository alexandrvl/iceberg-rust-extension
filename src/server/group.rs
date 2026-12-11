//! Group commit for append and merge-on-read. Requests for one table and mode that arrive
//! within `linger` and fit in `max_batch_rows` share one `write_rows` call. Each response
//! keeps its own row count and the shared snapshot id. One error fails the whole group.
//! Merge-on-write does not enter here.
//!
//! A merge-on-read flight stays open until it has the table's commit lock. It then plans
//! and writes against the current snapshot. Append flights need the lock only to commit.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use async_trait::async_trait;
use iceberg::spec::MAIN_BRANCH;
use iceberg::{Error, ErrorKind, Result, TableIdent, TableRequirement, TableUpdate};
use tokio::sync::{oneshot, watch};

use crate::commit::{CommitGuard, CommitPhase, TableChange, TableCommitter};
use crate::mutate::{WriteMode, WriteOutcome};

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
    async fn guard(&self, fresh: bool) -> Option<CommitGuard> {
        let scope = COMMIT_SCOPE.try_with(|scope| scope.clone()).ok()?;
        let lock = if scope.held.load(Ordering::Acquire) == 0 {
            let (guard, waited) = self.locks.acquire_timed(&scope.table).await;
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
        Some(CommitGuard::new(ScopedLockGuard {
            _lock: lock,
            held: scope.held,
            fresh_depth,
        }))
    }
}

impl std::fmt::Debug for LockingCommitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LockingCommitter").field("inner", &self.inner).finish_non_exhaustive()
    }
}

#[async_trait]
impl TableCommitter for LockingCommitter {
    async fn commit(&self, changes: Vec<TableChange>) -> Result<()> {
        let scope = COMMIT_SCOPE.try_with(|scope| scope.clone()).ok();
        let fresh = scope.as_ref().is_some_and(|s| s.fresh_depth.load(Ordering::Acquire) > 0);
        let _guard = match scope {
            Some(ref scope) if scope.held.load(Ordering::Acquire) == 0 => {
                let (guard, waited) = self.locks.acquire_timed(&scope.table).await;
                scope.wait_us.fetch_add(waited, Ordering::Relaxed);
                Some(guard)
            }
            _ => None,
        };
        if !fresh && self.locks.has_superseded(&changes) {
            return Err(Error::new(
                ErrorKind::CatalogCommitConflicts,
                "commit conflict: expected snapshot was superseded by a local commit",
            )
            .with_retryable(true));
        }
        let transitions = extract_main_transitions(&changes);
        let out = self.inner.commit(changes).await;
        if out.is_ok() {
            self.locks.record_transitions(&transitions);
        }
        out
    }

    fn atomic_multi_table(&self) -> bool {
        self.inner.atomic_multi_table()
    }

    async fn acquire_commit_guard(&self, phase: CommitPhase) -> Option<CommitGuard> {
        self.guard(phase == CommitPhase::Rebase).await
    }
}

pub(crate) struct WriteGroups {
    linger: Duration,
    max_rows: u64,
    tables: std::sync::Mutex<HashMap<(String, WriteMode), Flight>>,
    committer: Arc<LockingCommitter>,
    /// Set when this process has ingest pools. Reserved after linger and before the table guard.
    scratch: Option<crate::server::ingest::budget::Budget>,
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
    pub(crate) async fn acquire(&self, table: &str) -> tokio::sync::OwnedMutexGuard<()> {
        self.acquire_timed(table).await.0
    }

    pub(crate) async fn acquire_timed(&self, table: &str) -> (tokio::sync::OwnedMutexGuard<()>, u64) {
        let lock = {
            let mut map = self.inner.lock().unwrap();
            map.entry(table.to_string()).or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))).clone()
        };
        let started = Instant::now();
        let guard = lock.lock_owned().await;
        (guard, started.elapsed().as_micros() as u64)
    }

    fn has_superseded(&self, changes: &[TableChange]) -> bool {
        let map = self.superseded.lock().unwrap();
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
                    return true;
                }
            }
        }
        false
    }

    fn record_transitions(&self, transitions: &[(TableIdent, Option<i64>, i64)]) {
        if transitions.is_empty() {
            return;
        }
        let mut map = self.superseded.lock().unwrap();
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

struct Flight {
    rows: u64,
    pieces: Vec<Piece>,
    // Dropping the sender wakes overflow requests, even if they haven't polled yet.
    sealed: watch::Sender<()>,
}

/// Remove the open flight (and release its waiters) even if the leader times out in
/// linger or while acquiring the MoR lock. No canceled leader remains in the map.
struct PendingFlight<'a> {
    groups: &'a WriteGroups,
    key: Option<(String, WriteMode)>,
}

impl PendingFlight<'_> {
    fn take(&mut self) -> Vec<Piece> {
        self.key
            .take()
            .map(|key| self.groups.tables.lock().unwrap().remove(&key).unwrap().pieces)
            .unwrap_or_default()
    }
}

impl Drop for PendingFlight<'_> {
    fn drop(&mut self) {
        self.take();
    }
}

struct Piece {
    batches: Vec<RecordBatch>,
    done: oneshot::Sender<FlightResult>,
}

type FlightResult = (std::result::Result<WriteOutcome, Arc<Error>>, WriteTiming);

/// Keep stage measurements even when `write_rows` returns a conflict.
#[derive(Clone, Copy, Default)]
pub(crate) struct WriteTiming {
    pub lock_wait_us: u64,
    pub mutate_us: u64,
}

impl WriteTiming {
    pub(crate) fn since(start: Instant, lock_wait_us: u64) -> Self {
        Self {
            lock_wait_us,
            mutate_us: (start.elapsed().as_micros() as u64).saturating_sub(lock_wait_us),
        }
    }
}

impl WriteGroups {
    pub(crate) fn new(linger_ms: u64, max_rows: u64, committer: Arc<LockingCommitter>) -> Self {
        Self {
            linger: Duration::from_millis(linger_ms),
            max_rows: max_rows.max(1),
            tables: std::sync::Mutex::new(HashMap::new()),
            committer,
            scratch: None,
        }
    }

    /// Share the process scratch ledger. Legacy leaders take one slot before the table guard.
    pub(crate) fn with_budget(mut self, budget: crate::server::ingest::budget::Budget) -> Self {
        self.scratch = Some(budget);
        self
    }

    pub(crate) async fn submit<F, Fut>(
        &self,
        table: &str,
        mode: WriteMode,
        rows: u64,
        batches: Vec<RecordBatch>,
        commit: F,
    ) -> (Result<WriteOutcome>, WriteTiming)
    where
        F: FnOnce(Vec<RecordBatch>) -> Fut + Send,
        Fut: Future<Output = Result<WriteOutcome>> + Send,
    {
        let started = Instant::now();
        let (tx, rx) = oneshot::channel();
        if let Some(flight) = self.join(table, mode, rows, batches, tx).await {
            self.lead(table, mode, flight, commit).await;
        }
        let Ok((out, mut timing)) = rx.await else {
            return (Err(crate::error::unexpected("write group dropped")), WriteTiming::default());
        };
        // A follower may have joined halfway through the leader's lock wait.
        timing.lock_wait_us = timing.lock_wait_us.min((started.elapsed().as_micros() as u64).saturating_sub(timing.mutate_us));
        (
            out.map(|o| WriteOutcome {
                rows,
                lock_wait_us: timing.lock_wait_us,
                mutate_us: timing.mutate_us,
                ..o
            })
            .map_err(unshare),
            timing,
        )
    }

    async fn join(&self, table: &str, mode: WriteMode, rows: u64, batches: Vec<RecordBatch>, done: oneshot::Sender<FlightResult>) -> Option<PendingFlight<'_>> {
        let key = (table.to_string(), mode);
        loop {
            let mut sealed = {
                let mut map = self.tables.lock().unwrap();
                if let Some(flight) = map.get_mut(&key) {
                    if let Some(total) = flight.rows.checked_add(rows).filter(|n| *n <= self.max_rows) {
                        flight.rows = total;
                        flight.pieces.push(Piece { batches, done });
                        return None;
                    }
                    flight.sealed.subscribe()
                } else {
                    map.insert(
                        key.clone(),
                        Flight {
                            rows,
                            pieces: vec![Piece { batches, done }],
                            sealed: watch::channel(()).0,
                        },
                    );
                    return Some(PendingFlight { groups: self, key: Some(key) });
                }
            };
            let _ = sealed.changed().await;
        }
    }

    async fn lead<F, Fut>(&self, table: &str, mode: WriteMode, mut flight: PendingFlight<'_>, commit: F)
    where
        F: FnOnce(Vec<RecordBatch>) -> Fut + Send,
        Fut: Future<Output = Result<WriteOutcome>> + Send,
    {
        if self.linger.is_zero() {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(self.linger).await;
        }
        let mutate_started = Instant::now();
        let _scratch = if let Some(budget) = &self.scratch {
            match budget.reserve_scratch(0) {
                Ok(permit) => Some(permit),
                Err(err) => {
                    let pieces = flight.take();
                    let shared = (Err(Arc::new(err)), WriteTiming::default());
                    for piece in pieces {
                        let _ = piece.done.send(shared.clone());
                    }
                    return;
                }
            }
        } else {
            None
        };
        let ((pieces, committed), lock_wait_us) = with_commit_table(table.to_string(), async {
            // Two MoR batches revising different keys can replace the same delete vector.
            // Queue before the lookup, not after producing files that must be discarded.
            let _guard = if mode == WriteMode::MergeOnRead {
                fresh_merge_guard(self.committer.as_ref()).await
            } else {
                None
            };
            let mut pieces = flight.take();
            let all = pieces.iter_mut().flat_map(|p| std::mem::take(&mut p.batches)).collect();
            (pieces, commit(all).await)
        })
        .await;
        let shared = (committed.map_err(Arc::new), WriteTiming::since(mutate_started, lock_wait_us));
        for piece in pieces {
            let _ = piece.done.send(shared.clone());
        }
    }
}

/// Fresh table guard taken before a merge-on-read lookup, held through the base commit.
/// Append does not use this; its commit lock is enough.
pub(crate) async fn fresh_merge_guard(committer: &dyn TableCommitter) -> Option<CommitGuard> {
    committer.acquire_commit_guard(CommitPhase::Rebase).await
}

fn unshare(err: Arc<Error>) -> Error {
    match Arc::try_unwrap(err) {
        Ok(err) => err,
        Err(err) => Error::new(err.kind(), err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::NamespaceIdent;
    use iceberg::spec::{SnapshotReference, SnapshotRetention};

    #[derive(Debug)]
    struct CountingCommitter {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl TableCommitter for CountingCommitter {
        async fn commit(&self, _changes: Vec<TableChange>) -> Result<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn atomic_multi_table(&self) -> bool {
            true
        }
    }

    fn main_change(ident: &TableIdent, old_id: Option<i64>, new_id: i64) -> TableChange {
        TableChange {
            ident: ident.clone(),
            requirements: vec![TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: old_id,
            }],
            updates: vec![TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: SnapshotReference::new(new_id, SnapshotRetention::branch(None, None, None)),
            }],
        }
    }

    #[tokio::test]
    async fn mor_coalesces_while_waiting_for_its_table() {
        let locks = TableWriteLocks::default();
        let gate = locks.acquire("ns.orders").await;
        let groups = WriteGroups::new(
            0,
            2,
            Arc::new(LockingCommitter::new(Arc::new(CountingCommitter { calls: Default::default() }), locks)),
        );
        let mut first = Box::pin(groups.submit("ns.orders", WriteMode::MergeOnRead, 1, vec![], |_| async {
            Ok(WriteOutcome {
                snapshot_id: Some(17),
                ..Default::default()
            })
        }));
        assert!(futures::poll!(&mut first).is_pending()); // zero-linger yield
        assert!(futures::poll!(&mut first).is_pending()); // waiting for the table
        let mut second = Box::pin(groups.submit("ns.orders", WriteMode::MergeOnRead, 1, vec![], |_| async {
            panic!("follower must share the queued commit")
        }));
        assert!(futures::poll!(&mut second).is_pending());
        let (other, _) = groups
            .submit("ns.other", WriteMode::MergeOnRead, 1, vec![], |_| async { Ok(WriteOutcome::default()) })
            .await;
        other.unwrap();
        drop(gate);
        for (result, _) in [first.await, second.await] {
            let result = result.unwrap();
            assert_eq!(result.snapshot_id, Some(17));
            assert_eq!(result.rows, 1);
        }
    }

    #[tokio::test]
    async fn canceled_leader_releases_followers_and_overflow() {
        let committer = Arc::new(LockingCommitter::new(
            Arc::new(CountingCommitter { calls: Default::default() }),
            TableWriteLocks::default(),
        ));
        let groups = WriteGroups::new(0, 2, committer);
        let mode = WriteMode::MergeOnRead;
        let (tx, _) = oneshot::channel();
        let leader = groups.join("ns.orders", mode, 1, vec![], tx).await.unwrap();
        let (tx, follower) = oneshot::channel();
        assert!(groups.join("ns.orders", mode, 1, vec![], tx).await.is_none());
        let (tx, _) = oneshot::channel();
        let mut overflow = Box::pin(groups.join("ns.orders", mode, 1, vec![], tx));
        assert!(futures::poll!(&mut overflow).is_pending());
        drop(leader);
        assert!(follower.await.is_err());
        let mut next = overflow.await.unwrap();
        assert_eq!(next.take().len(), 1);
    }

    #[tokio::test]
    async fn locking_committer_guard_is_reentrant_and_fast_fails_superseded_initial() {
        let calls = Arc::new(AtomicUsize::new(0));
        let locks = TableWriteLocks::default();
        let committer = LockingCommitter::new(Arc::new(CountingCommitter { calls: Arc::clone(&calls) }), locks);
        let ident = TableIdent::new(NamespaceIdent::new("ns".into()), "orders".into());

        // Guarded initial commit S10 -> S20 succeeds and records S10 as superseded.
        let (res, _) = with_commit_table("ns.orders".into(), async {
            let _guard = committer.acquire_commit_guard(CommitPhase::Initial).await;
            committer.commit(vec![main_change(&ident, Some(10), 20)]).await
        })
        .await;
        res.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Concurrent initial commit still expecting S10 fast-fails without hitting `inner`.
        let (res, _) = with_commit_table("ns.orders".into(), async {
            let _guard = committer.acquire_commit_guard(CommitPhase::Initial).await;
            committer.commit(vec![main_change(&ident, Some(10), 21)]).await
        })
        .await;
        let err = res.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::CatalogCommitConflicts);
        assert_eq!(calls.load(Ordering::SeqCst), 1, "superseded initial commit must not hit inner");

        // A rebase guard (fresh metadata loaded under the lock) bypasses the shortcut even if
        // an external rollback returned `main` to S10, and nested commit does not deadlock.
        let (res, _) = with_commit_table("ns.orders".into(), async {
            let _outer = committer.acquire_commit_guard(CommitPhase::Rebase).await;
            let _inner = committer.acquire_commit_guard(CommitPhase::Rebase).await;
            committer.commit(vec![main_change(&ident, Some(10), 22)]).await
        })
        .await;
        res.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn scratch_refusal_does_not_enter_the_table_guard() {
        use crate::server::ingest::budget::{Budget, BudgetLimits};
        use std::collections::BTreeMap;

        let calls = Arc::new(AtomicUsize::new(0));
        let committer = Arc::new(LockingCommitter::new(
            Arc::new(CountingCommitter { calls: Arc::clone(&calls) }),
            TableWriteLocks::default(),
        ));
        let mut table_retained = BTreeMap::new();
        table_retained.insert("ns.orders".into(), 10);
        let budget = Budget::from_limits(BudgetLimits {
            decode_pool_bytes: 10,
            max_decoders: 1,
            retained_pool_bytes: 10,
            flush_pool_bytes: 0,
            scratch_per_flush_bytes: 40,
            max_concurrent_flushes: 1,
            max_json_bytes: 10,
            table_retained,
        });
        let groups = WriteGroups::new(0, 2, committer).with_budget(budget);
        let (result, _) = groups
            .submit("ns.orders", WriteMode::Append, 1, vec![], |_| async {
                panic!("the table guard must not run without a scratch slot");
            })
            .await;
        let err = result.unwrap_err();
        assert!(err.to_string().contains("buffer_full"), "{err}");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
