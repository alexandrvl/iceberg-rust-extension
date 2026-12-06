//! Group commit for append and merge-on-read. Requests for one table and mode that arrive
//! within `linger` and fit in `max_batch_rows` share one `write_rows` call. Each response
//! keeps its own row count and the shared snapshot id. One error fails the whole group.
//! Merge-on-write does not enter here. A per-table lock serializes the actual commit so the
//! next group cannot start `write_rows` until the previous one has finished.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use iceberg::{Error, Result};
use tokio::sync::{Mutex, Notify, oneshot};

use crate::mutate::{WriteMode, WriteOutcome};

pub(crate) struct WriteGroups {
    linger: Duration,
    max_rows: u64,
    tables: Mutex<HashMap<(String, WriteMode), Arc<Flight>>>,
    locks: TableWriteLocks,
}

/// One in-flight `write_rows` per table, shared with merge-on-write.
#[derive(Clone, Default)]
pub(crate) struct TableWriteLocks {
    inner: Arc<std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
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
}

struct Flight {
    inner: Mutex<FlightInner>,
    notify: Notify,
}

struct FlightInner {
    closed: bool,
    rows: u64,
    pieces: Vec<Piece>,
}

struct Piece {
    batches: Vec<RecordBatch>,
    done: oneshot::Sender<std::result::Result<Shared, Arc<Error>>>,
}

#[derive(Clone)]
struct Shared {
    snapshot_id: Option<i64>,
    index_entries: u64,
    attempts: u32,
    lock_wait_us: u64,
    mutate_us: u64,
}

impl WriteGroups {
    pub(crate) fn new(linger_ms: u64, max_rows: u64, locks: TableWriteLocks) -> Self {
        Self {
            linger: Duration::from_millis(linger_ms),
            max_rows: max_rows.max(1),
            tables: Mutex::new(HashMap::new()),
            locks,
        }
    }

    pub(crate) async fn submit<F, Fut>(&self, table: &str, mode: WriteMode, rows: u64, batches: Vec<RecordBatch>, commit: F) -> Result<WriteOutcome>
    where
        F: FnOnce(Vec<RecordBatch>) -> Fut + Send,
        Fut: Future<Output = Result<WriteOutcome>> + Send,
    {
        let (tx, rx) = oneshot::channel();
        let (flight, leader) = self.join(table, mode, rows, batches, tx).await;
        if leader {
            self.lead(table, mode, &flight, commit).await;
        }
        match rx.await {
            Ok(Ok(shared)) => Ok(WriteOutcome {
                rows,
                snapshot_id: shared.snapshot_id,
                index_entries: shared.index_entries,
                attempts: shared.attempts,
                lock_wait_us: shared.lock_wait_us,
                mutate_us: shared.mutate_us,
            }),
            Ok(Err(err)) => Err(unshare(err)),
            Err(_) => Err(crate::error::unexpected("write group dropped")),
        }
    }

    async fn join(
        &self,
        table: &str,
        mode: WriteMode,
        rows: u64,
        batches: Vec<RecordBatch>,
        done: oneshot::Sender<std::result::Result<Shared, Arc<Error>>>,
    ) -> (Arc<Flight>, bool) {
        let key = (table.to_string(), mode);
        loop {
            let mut map = self.tables.lock().await;
            if let Some(flight) = map.get(&key).cloned() {
                let mut guard = flight.inner.lock().await;
                if guard.closed {
                    drop(guard);
                    if map.get(&key).is_some_and(|cur| Arc::ptr_eq(cur, &flight)) {
                        map.remove(&key);
                    }
                    continue;
                }
                if guard.pieces.is_empty() || guard.rows.saturating_add(rows) <= self.max_rows {
                    let leader = guard.pieces.is_empty();
                    guard.rows = guard.rows.saturating_add(rows);
                    guard.pieces.push(Piece { batches, done });
                    drop(guard);
                    return (flight, leader);
                }
                drop(guard);
                drop(map);
                flight.notify.notified().await;
                continue;
            }
            map.insert(
                key.clone(),
                Arc::new(Flight {
                    inner: Mutex::new(FlightInner {
                        closed: false,
                        rows: 0,
                        pieces: Vec::new(),
                    }),
                    notify: Notify::new(),
                }),
            );
        }
    }

    async fn lead<F, Fut>(&self, table: &str, mode: WriteMode, flight: &Arc<Flight>, commit: F)
    where
        F: FnOnce(Vec<RecordBatch>) -> Fut + Send,
        Fut: Future<Output = Result<WriteOutcome>> + Send,
    {
        if self.linger.is_zero() {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(self.linger).await;
        }
        let pieces = {
            let mut guard = flight.inner.lock().await;
            guard.closed = true;
            std::mem::take(&mut guard.pieces)
        };
        {
            let mut map = self.tables.lock().await;
            let key = (table.to_string(), mode);
            if map.get(&key).is_some_and(|cur| Arc::ptr_eq(cur, flight)) {
                map.remove(&key);
            }
        }
        flight.notify.notify_waiters();
        let mut all = Vec::new();
        for piece in &pieces {
            all.extend(piece.batches.iter().cloned());
        }
        // Hold the table lock across write_rows so a later group cannot commit until this
        // one has finished (avoids 409 storms). The next flight may still coalesce while
        // this commit runs.
        let (_gate, lock_wait_us) = self.locks.acquire_timed(table).await;
        let mutate_started = Instant::now();
        let shared = match commit(all).await {
            Ok(outcome) => Ok(Shared {
                snapshot_id: outcome.snapshot_id,
                index_entries: outcome.index_entries,
                attempts: outcome.attempts,
                lock_wait_us,
                mutate_us: mutate_started.elapsed().as_micros() as u64,
            }),
            Err(err) => Err(Arc::new(err)),
        };
        for piece in pieces {
            let msg = match &shared {
                Ok(ok) => Ok(ok.clone()),
                Err(err) => Err(Arc::clone(err)),
            };
            let _ = piece.done.send(msg);
        }
    }
}

fn unshare(err: Arc<Error>) -> Error {
    match Arc::try_unwrap(err) {
        Ok(err) => err,
        Err(err) => Error::new(err.kind(), err.to_string()),
    }
}
