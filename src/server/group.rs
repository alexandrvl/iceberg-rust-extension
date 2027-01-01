//! Group commit for append and merge-on-read. Requests for one table and mode that arrive
//! within `linger` and fit in `max_batch_rows` share one `write_rows` call. Each response
//! keeps its own row count and the shared snapshot id. One error fails the whole group.
//! Merge-on-write does not enter here.
//!
//! A merge-on-read flight stays open until it has the table's commit lock. It then plans
//! and writes against the current snapshot. Append flights need the lock only to commit.
//! The lock itself lives in [`crate::write_lock`] so the Postgres frontend can use it too.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use iceberg::{Error, Result};
use tokio::sync::{oneshot, watch};

use crate::error::mutex_lock;
use crate::mutate::{WriteMode, WriteOutcome};

pub(crate) use crate::write_lock::{COMMIT_SCOPE, LockingCommitter, TableWriteLocks, fresh_merge_guard, with_commit_table};

pub(crate) struct WriteGroups {
    linger: Duration,
    max_rows: u64,
    tables: std::sync::Mutex<HashMap<(String, WriteMode), Flight>>,
    committer: Arc<LockingCommitter>,
    /// Set when this process has ingest pools. Reserved after linger and before the table guard.
    scratch: Option<crate::server::ingest::budget::Budget>,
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
        let Some(key) = self.key.take() else {
            return Vec::new();
        };
        // Drop cannot return an iceberg error. Recover a poisoned map so waiters still wake.
        let mut map = self.groups.tables.lock().unwrap_or_else(|err| err.into_inner());
        map.remove(&key).map(|flight| flight.pieces).unwrap_or_default()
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
        match self.join(table, mode, rows, batches, tx).await {
            Ok(Some(flight)) => {
                if let Err(err) = self.lead(table, mode, flight, commit).await {
                    return (Err(err), WriteTiming::default());
                }
            }
            Ok(None) => {}
            Err(err) => return (Err(err), WriteTiming::default()),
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

    async fn join(
        &self,
        table: &str,
        mode: WriteMode,
        rows: u64,
        batches: Vec<RecordBatch>,
        done: oneshot::Sender<FlightResult>,
    ) -> Result<Option<PendingFlight<'_>>> {
        let key = (table.to_string(), mode);
        loop {
            let mut sealed = {
                let mut map = mutex_lock(&self.tables, "write group")?;
                if let Some(flight) = map.get_mut(&key) {
                    if let Some(total) = flight.rows.checked_add(rows).filter(|n| *n <= self.max_rows) {
                        flight.rows = total;
                        flight.pieces.push(Piece { batches, done });
                        return Ok(None);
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
                    return Ok(());
                }
            }
        } else {
            None
        };
        let ((pieces, committed), lock_wait_us) = with_commit_table(table.to_string(), async {
            // Two MoR batches revising different keys can replace the same delete vector.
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
        let shared = (committed.map_err(Arc::new), WriteTiming::since(mutate_started, lock_wait_us));
        for piece in pieces {
            let _ = piece.done.send(shared.clone());
        }
        Ok(())
    }
}

fn unshare(err: Arc<Error>) -> Error {
    match Arc::try_unwrap(err) {
        Ok(err) => err,
        Err(err) => Error::new(err.kind(), err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use async_trait::async_trait;
    use iceberg::spec::{MAIN_BRANCH, SnapshotReference, SnapshotRetention};
    use iceberg::{ErrorKind, NamespaceIdent, TableIdent, TableRequirement, TableUpdate};

    use crate::commit::{CommitPhase, TableChange, TableCommitter, private};

    #[derive(Debug)]
    struct CountingCommitter {
        calls: Arc<AtomicUsize>,
    }

    impl private::Sealed for CountingCommitter {}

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
        let gate = locks.acquire("ns.orders").await.unwrap();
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
        let leader = groups.join("ns.orders", mode, 1, vec![], tx).await.unwrap().unwrap();
        let (tx, follower) = oneshot::channel();
        assert!(groups.join("ns.orders", mode, 1, vec![], tx).await.unwrap().is_none());
        let (tx, _) = oneshot::channel();
        let mut overflow = Box::pin(groups.join("ns.orders", mode, 1, vec![], tx));
        assert!(futures::poll!(&mut overflow).is_pending());
        drop(leader);
        assert!(follower.await.is_err());
        let mut next = overflow.await.unwrap().unwrap();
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
            let _guard = committer.acquire_commit_guard(CommitPhase::Initial).await.unwrap();
            committer.commit(vec![main_change(&ident, Some(10), 20)]).await
        })
        .await;
        res.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Concurrent initial commit still expecting S10 fast-fails without hitting `inner`.
        let (res, _) = with_commit_table("ns.orders".into(), async {
            let _guard = committer.acquire_commit_guard(CommitPhase::Initial).await.unwrap();
            committer.commit(vec![main_change(&ident, Some(10), 21)]).await
        })
        .await;
        let err = res.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::CatalogCommitConflicts);
        assert_eq!(calls.load(Ordering::SeqCst), 1, "superseded initial commit must not hit inner");

        // A rebase guard (fresh metadata loaded under the lock) bypasses the shortcut even if
        // an external rollback returned `main` to S10, and nested commit does not deadlock.
        let (res, _) = with_commit_table("ns.orders".into(), async {
            let _outer = committer.acquire_commit_guard(CommitPhase::Rebase).await.unwrap();
            let _inner = committer.acquire_commit_guard(CommitPhase::Rebase).await.unwrap();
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
