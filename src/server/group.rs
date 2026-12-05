//! Append group commit. Requests for one table that arrive within `linger` and fit in
//! `max_batch_rows` share one `write_rows` call. Each response keeps its own row count and
//! the shared snapshot id. One error fails the whole group. Merge modes do not enter here.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use iceberg::{Error, Result};
use tokio::sync::{Mutex, Notify, oneshot};

use crate::mutate::WriteOutcome;

pub(crate) struct AppendGroups {
    linger: Duration,
    max_rows: u64,
    tables: Mutex<HashMap<String, Arc<Flight>>>,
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
}

impl AppendGroups {
    pub(crate) fn new(linger_ms: u64, max_rows: u64) -> Self {
        Self {
            linger: Duration::from_millis(linger_ms),
            max_rows: max_rows.max(1),
            tables: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) async fn append<F, Fut>(&self, table: &str, rows: u64, batches: Vec<RecordBatch>, commit: F) -> Result<WriteOutcome>
    where
        F: FnOnce(Vec<RecordBatch>) -> Fut + Send,
        Fut: Future<Output = Result<WriteOutcome>> + Send,
    {
        let (tx, rx) = oneshot::channel();
        let (flight, leader) = self.join(table, rows, batches, tx).await;
        if leader {
            self.lead(table, &flight, commit).await;
        }
        match rx.await {
            Ok(Ok(shared)) => Ok(WriteOutcome {
                rows,
                snapshot_id: shared.snapshot_id,
                index_entries: shared.index_entries,
                attempts: shared.attempts,
            }),
            Ok(Err(err)) => Err(unshare(err)),
            Err(_) => Err(crate::error::unexpected("append group dropped")),
        }
    }

    async fn join(
        &self,
        table: &str,
        rows: u64,
        batches: Vec<RecordBatch>,
        done: oneshot::Sender<std::result::Result<Shared, Arc<Error>>>,
    ) -> (Arc<Flight>, bool) {
        loop {
            let mut map = self.tables.lock().await;
            if let Some(flight) = map.get(table).cloned() {
                let mut guard = flight.inner.lock().await;
                if guard.closed {
                    drop(guard);
                    if map.get(table).is_some_and(|cur| Arc::ptr_eq(cur, &flight)) {
                        map.remove(table);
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
                table.to_string(),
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

    async fn lead<F, Fut>(&self, table: &str, flight: &Arc<Flight>, commit: F)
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
            if map.get(table).is_some_and(|cur| Arc::ptr_eq(cur, flight)) {
                map.remove(table);
            }
        }
        flight.notify.notify_waiters();
        let mut all = Vec::new();
        for piece in &pieces {
            all.extend(piece.batches.iter().cloned());
        }
        let shared = match commit(all).await {
            Ok(outcome) => Ok(Shared {
                snapshot_id: outcome.snapshot_id,
                index_entries: outcome.index_entries,
                attempts: outcome.attempts,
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
