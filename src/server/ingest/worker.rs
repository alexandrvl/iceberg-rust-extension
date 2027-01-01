//! Per-table flush scheduling.
//!
//! A sealed destination is queued once. The oldest ready batch for a table is dispatched,
//! and the table goes to the back of the queue when that batch finishes, so a hot table
//! cannot skip a table that was already waiting. The ring is not borrowed across the sink
//! call. A conflict retries that destination only.
//!
//! The HTTP hub drives [`Scheduler::dispatch_when`] for ring routes.
//!
//! Lock order: copy ready batches from each ring, then take the scheduler mutex.
//! Never lock a ring while that mutex is held. [`crate::server::ingest::hub::IngestHub::admit_rows`]
//! holds the ring across [`Scheduler::subscribe`], which takes the scheduler mutex. The opposite
//! nesting deadlocks both `std` mutexes and stops the runtime, so in-flight writes and lookups
//! never return.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use iceberg::Result;

use tokio::sync::oneshot;

use super::budget::Budget;
use super::ring::{FlushJob, IngestRing, ReadyBatch};
use crate::commit::{is_conflict, is_state_unknown};

/// Shared result of one destination flush. Every waiter for that batch sees the same snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct FlushOutput {
    pub snapshot_id: Option<i64>,
    pub index_entries: u64,
    /// Rows in this destination batch, counted once for the flush.
    pub rows: u64,
}

/// One caller's share of a destination flush, including final applied/superseded counts.
#[derive(Clone, Debug)]
pub(crate) struct MemberFlush {
    pub output: FlushOutput,
    pub applied: u64,
    pub superseded: u64,
}

pub(crate) type FlushNotice = std::result::Result<MemberFlush, std::sync::Arc<iceberg::Error>>;

type WaiterKey = (String, usize, u64, String);

struct Waiter {
    sequence: u64,
    applied: u64,
    superseded: u64,
    tx: oneshot::Sender<FlushNotice>,
}

struct SchedState {
    ready: VecDeque<ReadyBatch>,
    queued: BTreeSet<String>,
    waiters: HashMap<WaiterKey, Vec<Waiter>>,
    /// Finished before every waiter subscribed. Late subscribers take from here.
    completed: HashMap<WaiterKey, CompletedFlush>,
}

#[derive(Clone)]
struct CompletedFlush {
    result: std::result::Result<FlushOutput, std::sync::Arc<iceberg::Error>>,
    /// Final `(sequence, applied, superseded)` at flush time.
    members: Vec<(u64, u64, u64)>,
    delivered: BTreeSet<u64>,
}

/// One worker step. `S` is the per-table mutator (or a test sink).
pub(crate) struct Scheduler<S> {
    state: Mutex<SchedState>,
    sink: S,
    metrics: Option<std::sync::Arc<crate::server::metrics::FlightRing>>,
}

impl<S> Scheduler<S>
where
    S: TableSink + Send + Sync,
{
    pub(crate) fn new(sink: S) -> Self {
        Self {
            state: Mutex::new(SchedState {
                ready: VecDeque::new(),
                queued: BTreeSet::new(),
                waiters: HashMap::new(),
                completed: HashMap::new(),
            }),
            sink,
            metrics: None,
        }
    }

    pub(crate) fn with_metrics(mut self, metrics: std::sync::Arc<crate::server::metrics::FlightRing>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Register for the flush of one admitted request, or take a result that already finished.
    /// Call under the same critical section as publication whenever possible.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn subscribe(
        &self,
        ring_key: &str,
        slot: usize,
        generation: u64,
        table: &str,
        sequence: u64,
        applied: u64,
        superseded: u64,
    ) -> oneshot::Receiver<FlushNotice> {
        let key = (ring_key.to_string(), slot, generation, table.to_string());
        let (tx, rx) = oneshot::channel();
        let mut state = lock(&self.state);
        if let Some(done) = state.completed.get_mut(&key) {
            let notice = member_notice(done, sequence, applied, superseded);
            done.delivered.insert(sequence);
            let expected = done.members.len().max(1);
            let finished = done.delivered.len() >= expected;
            if finished {
                state.completed.remove(&key);
            }
            let _ = tx.send(notice);
            return rx;
        }
        state.waiters.entry(key).or_default().push(Waiter {
            sequence,
            applied,
            superseded,
            tx,
        });
        rx
    }

    /// Single-ring helper for unit tests.
    #[cfg(test)]
    pub(crate) async fn dispatch_one(&self, ring_key: &str, ring: Arc<Mutex<IngestRing>>, budget: &Budget) -> Result<bool> {
        let rings = BTreeMap::from([(ring_key.to_string(), ring)]);
        self.dispatch_when(&rings, budget, DispatchWhen::open(), || 0).await
    }

    /// `now` is sampled before the sink call and before each conflict retry. A deadline that
    /// has already passed, or a drain that aborts unsubmitted work, does not call the sink.
    /// An attempt that has started is not cancelled.
    ///
    /// Ready work is taken from every ring in `rings`. The flush runs against the ring named
    /// by the dequeued item, not against whatever driver happened to call this method.
    pub(crate) async fn dispatch_when(
        &self,
        rings: &BTreeMap<String, Arc<Mutex<IngestRing>>>,
        budget: &Budget,
        when: DispatchWhen,
        mut now: impl FnMut() -> u64,
    ) -> Result<bool> {
        // Snapshot rings before the scheduler mutex. Admission holds a ring and then this mutex.
        let (job, scratch, waiter_key, ring, ring_key) = {
            let observed = ready_snapshot(rings);
            let (item, scratch, ring) = {
                let mut state = lock(&self.state);
                for (label, batches) in &observed {
                    state.enqueue_ready(label, batches);
                }
                let Some(item) = state.ready.pop_front() else {
                    return Ok(false);
                };
                let scratch = match budget.reserve_scratch(0) {
                    Ok(permit) => permit,
                    Err(err) => {
                        state.ready.push_front(item);
                        return Err(err);
                    }
                };
                let Some(ring) = rings.get(&item.ring_key).cloned() else {
                    state.queued.remove(&item.table);
                    drop(scratch);
                    return Err(crate::error::unexpected(format!("missing ring {}", item.ring_key)));
                };
                (item, scratch, ring)
            };
            let table = item.table.clone();
            let waiter_key = (item.ring_key.clone(), item.slot, item.generation, table.clone());
            let ring_key = item.ring_key.clone();
            let Some(job) = lock(&ring).begin_flush(item.slot, item.generation, &table) else {
                // A stale snapshot named a batch another driver already took. Drop the claim.
                lock(&self.state).queued.remove(&table);
                drop(scratch);
                return Err(crate::error::unexpected("ready batch disappeared before flush"));
            };
            (job, scratch, waiter_key, ring, ring_key)
        };
        if when.abort_unsubmitted {
            return self.finish_unsubmitted(&ring, &ring_key, rings, scratch, &job, waiter_key, Unsubmitted::new(drain_aborted(), now()));
        }
        let sampled = now();
        if sampled >= when.flush_deadline_ms {
            return self.finish_unsubmitted(
                &ring,
                &ring_key,
                rings,
                scratch,
                &job,
                waiter_key,
                Unsubmitted::new(flush_not_committed(), sampled),
            );
        }
        let mut attempt = 0u32;
        let result = loop {
            attempt += 1;
            match self.sink.write_batch(&job).await {
                Ok(output) => break Ok(output),
                Err(err) if is_conflict(&err) && attempt < 3 && now() < when.flush_deadline_ms => continue,
                Err(err) => break Err(err),
            }
        };
        drop(scratch);
        budget.wake_flush_waiters();
        let shared = match &result {
            Ok(output) => Ok(output.clone()),
            Err(err) => Err(std::sync::Arc::new(clone_error(err))),
        };
        let finished_at = now();
        let members = job.member_counts.clone();
        let table = job.table.clone();
        let sealed_deadline = {
            let outcome = lock(&ring).finish(job.slot, job.generation, &job.table, finished_at);
            outcome.sealed_deadline
        };
        self.note_completed(
            rings,
            &table,
            waiter_key,
            CompletedFlush {
                result: shared,
                members,
                delivered: BTreeSet::new(),
            },
        );
        if sealed_deadline {
            self.note_deadline_seal(&ring_key);
        }
        let outcome = match &result {
            Ok(_) => "success",
            Err(err) if is_conflict(err) => "conflict",
            Err(_) => "error",
        };
        let (index_entries, rows) = match &result {
            Ok(output) => (output.index_entries, output.rows),
            Err(_) => (0, 0),
        };
        self.note_flush(&ring_key, &job, outcome, attempt, index_entries, rows);
        result.map(|_| true)
    }

    fn note_deadline_seal(&self, group: &str) {
        if let Some(metrics) = &self.metrics {
            metrics.record_ingest_seal(group, "deadline");
        }
    }

    fn note_flush(&self, group: &str, job: &FlushJob, outcome: &str, attempts: u32, index_entries: u64, rows: u64) {
        if let Some(metrics) = &self.metrics {
            metrics.record_ingest_flush(&job.table, group, mode_label(job.mode), outcome, attempts, index_entries, rows);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_unsubmitted(
        &self,
        ring: &Mutex<IngestRing>,
        ring_key: &str,
        rings: &BTreeMap<String, Arc<Mutex<IngestRing>>>,
        scratch: crate::server::ingest::budget::ScratchPermit,
        job: &FlushJob,
        waiter_key: WaiterKey,
        stop: Unsubmitted,
    ) -> Result<bool> {
        drop(scratch);
        // Unsubmitted paths release scratch without going through the sink; wake peers.
        // The Budget drop hook also wakes, so this is redundant only when scratch was moved.
        self.note_flush(
            ring_key,
            job,
            if stop.err.to_string().contains("drain_aborted") {
                "drain_aborted"
            } else {
                "flush_not_committed"
            },
            0,
            0,
            0,
        );
        let members = job.member_counts.clone();
        let table = job.table.clone();
        let sealed_deadline = {
            let outcome = lock(ring).finish(job.slot, job.generation, &job.table, stop.now_ms);
            outcome.sealed_deadline
        };
        self.note_completed(
            rings,
            &table,
            waiter_key,
            CompletedFlush {
                result: Err(std::sync::Arc::new(clone_error(&stop.err))),
                members,
                delivered: BTreeSet::new(),
            },
        );
        if sealed_deadline {
            self.note_deadline_seal(ring_key);
        }
        Err(stop.err)
    }
}

struct Unsubmitted {
    err: iceberg::Error,
    now_ms: u64,
}

impl Unsubmitted {
    fn new(err: iceberg::Error, now_ms: u64) -> Self {
        Self { err, now_ms }
    }
}

/// Clock sample for one dispatch. [`DispatchWhen::open`] never expires and never aborts.
#[derive(Clone, Copy, Debug)]
pub(crate) struct DispatchWhen {
    pub flush_deadline_ms: u64,
    pub abort_unsubmitted: bool,
}

impl DispatchWhen {
    #[cfg(test)]
    pub(crate) fn open() -> Self {
        Self {
            flush_deadline_ms: u64::MAX,
            abort_unsubmitted: false,
        }
    }
}

pub(crate) fn flush_not_committed() -> iceberg::Error {
    crate::error::invalid("flush_not_committed: worker deadline before a base submission")
}

pub(crate) fn mode_label(mode: crate::mutate::WriteMode) -> &'static str {
    match mode {
        crate::mutate::WriteMode::Append => "append",
        crate::mutate::WriteMode::MergeOnRead => "merge_on_read",
        crate::mutate::WriteMode::MergeOnWrite => "merge_on_write",
    }
}

pub(crate) fn drain_aborted() -> iceberg::Error {
    crate::error::invalid("drain_aborted: shutdown deadline before a base submission")
}

fn clone_error(err: &iceberg::Error) -> iceberg::Error {
    let mut out = iceberg::Error::new(err.kind(), err.message().to_string());
    // Context is not part of `message()`. Keep the unknown-commit marker so HTTP mapping
    // does not turn a possible success into a retryable conflict.
    if is_state_unknown(err) {
        out = out.with_context(crate::commit::COMMIT_STATE_UNKNOWN, "true");
    }
    out
}

fn member_notice(done: &CompletedFlush, sequence: u64, applied: u64, superseded: u64) -> FlushNotice {
    match &done.result {
        Ok(output) => {
            let (applied, superseded) = done
                .members
                .iter()
                .find(|(seq, _, _)| *seq == sequence)
                .map(|(_, applied, superseded)| (*applied, *superseded))
                .unwrap_or((applied, superseded));
            Ok(MemberFlush {
                output: output.clone(),
                applied,
                superseded,
            })
        }
        Err(err) => Err(Arc::clone(err)),
    }
}

/// Ring snapshots taken without the scheduler mutex. One ring at a time, in label order.
fn ready_snapshot(rings: &BTreeMap<String, Arc<Mutex<IngestRing>>>) -> Vec<(String, Vec<ReadyBatch>)> {
    rings.iter().map(|(label, ring)| (label.clone(), lock(ring).ready_batches())).collect()
}

impl<S> Scheduler<S> {
    /// Publish a finished flush, then enqueue batches already copied from the rings.
    /// The ring mutexes are not taken while `state` is held.
    fn note_completed(&self, rings: &BTreeMap<String, Arc<Mutex<IngestRing>>>, table: &str, waiter_key: WaiterKey, done: CompletedFlush) {
        let observed = ready_snapshot(rings);
        let mut state = lock(&self.state);
        state.queued.remove(table);
        state.notify(waiter_key, done);
        for (label, batches) in &observed {
            state.enqueue_ready(label, batches);
        }
    }
}

impl SchedState {
    fn enqueue_ready(&mut self, ring_key: &str, batches: &[ReadyBatch]) {
        let mut batches = batches.to_vec();
        batches.sort_by(|left, right| left.seal_order.cmp(&right.seal_order).then(left.table.cmp(&right.table)));
        let mut seen = BTreeSet::new();
        for mut batch in batches {
            if self.queued.contains(&batch.table) || !seen.insert(batch.table.clone()) {
                continue;
            }
            batch.ring_key = ring_key.to_string();
            self.queued.insert(batch.table.clone());
            self.ready.push_back(batch);
        }
    }

    fn notify(&mut self, key: WaiterKey, done: CompletedFlush) {
        match self.waiters.remove(&key) {
            Some(waiters) => {
                for waiter in waiters {
                    let _ = waiter.tx.send(member_notice(&done, waiter.sequence, waiter.applied, waiter.superseded));
                }
                self.completed.remove(&key);
            }
            None => {
                self.completed.insert(key, done);
            }
        }
    }
}

#[async_trait]
pub(crate) trait TableSink: Send + Sync {
    async fn write_batch(&self, job: &FlushJob) -> Result<FlushOutput>;
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|err| err.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CreateIndexOptions;
    use crate::commit::CatalogSwapCommitter;
    use crate::manager::IndexManager;
    use crate::mutate::{RowMutator, WriteMode};
    use crate::query::IndexedQuery;
    use crate::server::config::OnDuplicate;
    use crate::server::ingest::budget::{Budget, BudgetLimits};
    use crate::server::ingest::resolve::{Key, Row, Scalar};
    use crate::server::ingest::ring::{AdmitRequest, IngestRing, SlotState, TableBinding};
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use futures::TryStreamExt;
    use iceberg::arrow::schema_to_arrow_schema;
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{DataContentType, Datum, NestedField, PrimitiveType, Schema, Type};
    use iceberg::{Catalog, CatalogBuilder, Error, ErrorKind, NamespaceIdent, TableCreation, TableIdent};
    use std::collections::{BTreeMap, HashMap};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::sync::watch;

    fn physical_wide() -> crate::server::ingest::RingPhysical {
        crate::server::ingest::RingPhysical {
            window_ms: 1_000,
            bucket_max_rows: 10,
            bucket_max_bytes: 1_000,
            bucket_max_requests: 10,
            ring_depth: 2,
            bucket_max_tables: 4,
        }
    }

    fn budget(tables: &[(&str, u64)]) -> Budget {
        let mut table_retained = BTreeMap::new();
        for (name, limit) in tables {
            table_retained.insert((*name).to_string(), *limit);
        }
        Budget::from_limits(BudgetLimits {
            decode_pool_bytes: 100,
            max_decoders: 2,
            retained_pool_bytes: 1_000,
            flush_pool_bytes: 80,
            scratch_per_flush_bytes: 40,
            max_concurrent_flushes: 2,
            max_json_bytes: 100,
            table_retained,
        })
    }

    fn request(table: &str, rows: u64, mode: WriteMode) -> AdmitRequest {
        AdmitRequest {
            table: table.into(),
            mode,
            groupable: true,
            binding: TableBinding {
                uuid: 1,
                schema_id: 0,
                spec_id: 0,
                pk_field_id: Some(1),
                pk_type: Some(iceberg::spec::PrimitiveType::Long),
            },
            policy: OnDuplicate::RejectRequest,
            rows,
            bytes: rows,
        }
    }

    fn long_row(id: i64, amount: i64) -> Row {
        Row {
            key: Some(Key::Long(id)),
            fields: vec![(1, Scalar::Long(id)), (3, Scalar::Long(amount))],
        }
    }

    struct ScriptedSink {
        calls: Mutex<Vec<String>>,
        fail_remaining: Mutex<HashMap<String, u32>>,
        hold: Mutex<HashMap<String, watch::Receiver<bool>>>,
    }

    #[async_trait]
    impl TableSink for ScriptedSink {
        async fn write_batch(&self, job: &FlushJob) -> Result<FlushOutput> {
            self.calls.lock().unwrap().push(job.table.clone());
            let hold = self.hold.lock().unwrap().get(&job.table).cloned();
            if let Some(mut rx) = hold {
                while !*rx.borrow() {
                    if rx.changed().await.is_err() {
                        break;
                    }
                }
            }
            let fail = {
                let mut left = self.fail_remaining.lock().unwrap();
                let count = left.entry(job.table.clone()).or_insert(0);
                if *count > 0 {
                    *count -= 1;
                    true
                } else {
                    false
                }
            };
            if fail {
                return Err(Error::new(ErrorKind::CatalogCommitConflicts, "conflict").with_retryable(true));
            }
            Ok(FlushOutput::default())
        }
    }

    #[tokio::test]
    async fn shared_seal_dispatches_each_table_once() {
        let credits = budget(&[("ns.alerts", 100), ("ns.meter", 100)]);
        let ring = Arc::new(Mutex::new(IngestRing::new(physical_wide()).unwrap()));
        {
            let mut ring = ring.lock().unwrap();
            let meter = request("ns.meter", 1, WriteMode::MergeOnRead);
            ring.admit_rows(&credits, 0, &meter, &[long_row(7, 230)]).unwrap();
            ring.admit_rows(&credits, 1, &request("ns.alerts", 1, WriteMode::Append), &[long_row(7, 1)])
                .unwrap();
            ring.admit_rows(&credits, 2, &meter, &[long_row(8, 228)]).unwrap();
            ring.admit_rows(&credits, 3, &request("ns.alerts", 1, WriteMode::Append), &[long_row(7, 2)])
                .unwrap();
            assert!(ring.on_timer(0, 1, 1_000));
            assert_eq!(ring.view(0).unwrap().requests, 4);
        }
        let sink = ScriptedSink {
            calls: Mutex::new(Vec::new()),
            fail_remaining: Mutex::new(HashMap::new()),
            hold: Mutex::new(HashMap::new()),
        };
        let scheduler = Scheduler::new(sink);
        assert!(scheduler.dispatch_one("test", Arc::clone(&ring), &credits).await.unwrap());
        assert!(scheduler.dispatch_one("test", Arc::clone(&ring), &credits).await.unwrap());
        assert!(!scheduler.dispatch_one("test", Arc::clone(&ring), &credits).await.unwrap());
        let calls = scheduler.sink.calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 2, "{calls:?}");
        assert!(calls.contains(&"ns.meter".to_string()) && calls.contains(&"ns.alerts".to_string()));
        assert!(ring.lock().unwrap().view(0).unwrap().state == SlotState::Free);
    }

    #[tokio::test]
    async fn retry_of_one_table_does_not_repeat_the_other() {
        let credits = budget(&[("ns.alerts", 100), ("ns.meter", 100)]);
        let ring = Arc::new(Mutex::new(IngestRing::new(physical_wide()).unwrap()));
        {
            let mut ring = ring.lock().unwrap();
            ring.admit_rows(&credits, 0, &request("ns.meter", 1, WriteMode::Append), &[long_row(1, 1)])
                .unwrap();
            ring.admit_rows(&credits, 1, &request("ns.alerts", 1, WriteMode::Append), &[long_row(1, 1)])
                .unwrap();
            assert!(ring.on_timer(0, 1, 1_000));
        }
        let mut fail_remaining = HashMap::new();
        fail_remaining.insert("ns.alerts".into(), 1);
        let scheduler = Scheduler::new(ScriptedSink {
            calls: Mutex::new(Vec::new()),
            fail_remaining: Mutex::new(fail_remaining),
            hold: Mutex::new(HashMap::new()),
        });
        assert!(scheduler.dispatch_one("test", Arc::clone(&ring), &credits).await.unwrap());
        assert!(scheduler.dispatch_one("test", Arc::clone(&ring), &credits).await.unwrap());
        let calls = scheduler.sink.calls.lock().unwrap().clone();
        assert_eq!(calls.iter().filter(|table| *table == "ns.meter").count(), 1, "{calls:?}");
        assert_eq!(calls.iter().filter(|table| *table == "ns.alerts").count(), 2, "{calls:?}");
    }

    #[tokio::test]
    async fn last_wins_notice_uses_final_member_counts() {
        let credits = budget(&[("ns.meter", 100)]);
        let ring = Arc::new(Mutex::new(IngestRing::new(physical_wide()).unwrap()));
        let scheduler = Scheduler::new(ScriptedSink {
            calls: Mutex::new(Vec::new()),
            fail_remaining: Mutex::new(HashMap::new()),
            hold: Mutex::new(HashMap::new()),
        });
        let (first_rx, second_rx) = {
            let mut ring = ring.lock().unwrap();
            let mut first = request("ns.meter", 1, WriteMode::MergeOnRead);
            first.policy = OnDuplicate::LastWins;
            let admitted = ring.admit_rows(&credits, 0, &first, &[long_row(7, 1)]).unwrap();
            let crate::server::ingest::ring::AdmitOutcome::Admitted {
                slot,
                generation,
                sequence,
                applied,
                superseded,
                ..
            } = admitted
            else {
                panic!("expected admission");
            };
            assert_eq!((applied, superseded), (1, 0));
            let first_rx = scheduler.subscribe("test", slot, generation, "ns.meter", sequence, applied, superseded);
            let mut second = request("ns.meter", 1, WriteMode::MergeOnRead);
            second.policy = OnDuplicate::LastWins;
            let admitted = ring.admit_rows(&credits, 1, &second, &[long_row(7, 9)]).unwrap();
            let crate::server::ingest::ring::AdmitOutcome::Admitted {
                sequence, applied, superseded, ..
            } = admitted
            else {
                panic!("expected second admission");
            };
            // Admission-time view still says this request applied until flush rewrites accounts.
            assert_eq!((applied, superseded), (1, 0));
            let second_rx = scheduler.subscribe("test", slot, generation, "ns.meter", sequence, applied, superseded);
            assert!(ring.on_timer(slot, generation, 2_000));
            (first_rx, second_rx)
        };
        assert!(scheduler.dispatch_one("test", Arc::clone(&ring), &credits).await.unwrap());
        let first = first_rx.await.unwrap().unwrap();
        let second = second_rx.await.unwrap().unwrap();
        assert_eq!((first.applied, first.superseded), (0, 1), "later last_wins supersedes the earlier member");
        assert_eq!((second.applied, second.superseded), (1, 0));
    }

    #[tokio::test]
    async fn blocked_table_does_not_hold_the_other_tables_credits() {
        let credits = budget(&[("ns.a", 100), ("ns.b", 100)]);
        let ring = Arc::new(Mutex::new(IngestRing::new(physical_wide()).unwrap()));
        {
            let mut ring = ring.lock().unwrap();
            let mut first = request("ns.b", 1, WriteMode::Append);
            first.groupable = false;
            ring.admit_rows(&credits, 0, &first, &[long_row(1, 1)]).unwrap();
            let mut second = request("ns.a", 1, WriteMode::Append);
            second.groupable = false;
            ring.admit_rows(&credits, 1, &second, &[long_row(2, 2)]).unwrap();
            assert_eq!(credits.retained_used(), 2);
        }
        let (release_tx, release_rx) = watch::channel(false);
        let mut hold = HashMap::new();
        hold.insert("ns.b".into(), release_rx);
        let scheduler = Arc::new(Scheduler::new(ScriptedSink {
            calls: Mutex::new(Vec::new()),
            fail_remaining: Mutex::new(HashMap::new()),
            hold: Mutex::new(hold),
        }));
        let worker = {
            let scheduler = Arc::clone(&scheduler);
            let ring = Arc::clone(&ring);
            let credits = credits.clone();
            tokio::spawn(async move { scheduler.dispatch_one("test", Arc::clone(&ring), &credits).await.unwrap() })
        };
        while scheduler.sink.calls.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        assert!(scheduler.dispatch_one("test", Arc::clone(&ring), &credits).await.unwrap());
        assert_eq!(credits.retained_used(), 1, "A is released while B is still inside the sink");
        release_tx.send(true).unwrap();
        assert!(worker.await.unwrap());
        assert_eq!(credits.retained_used(), 0);
    }

    #[tokio::test]
    async fn oldest_ready_table_is_not_skipped() {
        let credits = budget(&[("ns.a", 100), ("ns.b", 100)]);
        let mut narrow = physical_wide();
        narrow.ring_depth = 3;
        let ring = Arc::new(Mutex::new(IngestRing::new(narrow).unwrap()));
        {
            let mut ring = ring.lock().unwrap();
            let mut excluded = request("ns.a", 1, WriteMode::Append);
            excluded.groupable = false;
            ring.admit_rows(&credits, 0, &excluded, &[long_row(1, 1)]).unwrap();
            let mut other = request("ns.b", 1, WriteMode::Append);
            other.groupable = false;
            ring.admit_rows(&credits, 1, &other, &[long_row(2, 2)]).unwrap();
            let mut again = request("ns.a", 1, WriteMode::Append);
            again.groupable = false;
            ring.admit_rows(&credits, 2, &again, &[long_row(3, 3)]).unwrap();
        }
        let scheduler = Scheduler::new(ScriptedSink {
            calls: Mutex::new(Vec::new()),
            fail_remaining: Mutex::new(HashMap::new()),
            hold: Mutex::new(HashMap::new()),
        });
        assert!(scheduler.dispatch_one("test", Arc::clone(&ring), &credits).await.unwrap());
        assert!(scheduler.dispatch_one("test", Arc::clone(&ring), &credits).await.unwrap());
        let calls = scheduler.sink.calls.lock().unwrap().clone();
        assert_eq!(calls, vec!["ns.a".to_string(), "ns.b".to_string()], "B was ready before A's second batch");
    }

    struct Env {
        _dir: tempfile::TempDir,
        catalog: Arc<dyn Catalog>,
        ident: TableIdent,
    }

    async fn setup(version: iceberg::spec::FormatVersion) -> Env {
        let dir = tempfile::tempdir().unwrap();
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "mem",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), dir.path().to_str().unwrap().to_string())]),
            )
            .await
            .unwrap();
        let catalog: Arc<dyn Catalog> = Arc::new(catalog);
        let ns = NamespaceIdent::new("ns".into());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let schema = Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))),
                Arc::new(NestedField::optional(3, "amount", Type::Primitive(PrimitiveType::Long))),
            ])
            .build()
            .unwrap();
        catalog
            .create_table(
                &ns,
                TableCreation::builder().name("orders".into()).schema(schema).format_version(version).build(),
            )
            .await
            .unwrap();
        let ident = TableIdent::new(ns, "orders".into());
        IndexManager::new(catalog.clone())
            .create_index(
                &ident,
                "idx_id",
                "id",
                CreateIndexOptions {
                    buckets: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        Env { _dir: dir, catalog, ident }
    }

    fn rows_of(batches: &[RecordBatch]) -> Vec<(i64, i64)> {
        let mut rows = Vec::new();
        for batch in batches {
            let id = batch.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let amount = batch.column_by_name("amount").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            for index in 0..batch.num_rows() {
                rows.push((id.value(index), amount.value(index)));
            }
        }
        rows.sort();
        rows
    }

    async fn scan(env: &Env) -> Vec<(i64, i64)> {
        let table = env.catalog.load_table(&env.ident).await.unwrap();
        let batches: Vec<RecordBatch> = table
            .scan()
            .select(["id", "amount"])
            .build()
            .unwrap()
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        rows_of(&batches)
    }

    async fn lookup(env: &Env, keys: &[i64]) -> (Vec<(i64, i64)>, bool) {
        let found = IndexedQuery::new(env.catalog.clone())
            .get_by_keys(
                &env.ident,
                "id",
                &keys.iter().copied().map(Datum::long).collect::<Vec<_>>(),
                Some(&["id", "amount"]),
            )
            .await
            .unwrap();
        (rows_of(&found.batches), found.stats.used_index)
    }

    struct MutatorSink {
        mutator: RowMutator,
        ident: TableIdent,
        arrow: std::sync::Arc<arrow_schema::Schema>,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl TableSink for MutatorSink {
        async fn write_batch(&self, job: &FlushJob) -> Result<FlushOutput> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if job.winners.is_empty() {
                return Ok(FlushOutput::default());
            }
            let ids = job.winners.iter().map(|row| match row.key {
                Some(Key::Long(value)) => value,
                _ => panic!("winner key"),
            });
            let amounts = job.winners.iter().map(|row| match row.fields.iter().find(|(id, _)| *id == 3).unwrap().1 {
                Scalar::Long(value) => value,
                _ => panic!("amount"),
            });
            let batch = RecordBatch::try_new(
                Arc::clone(&self.arrow),
                vec![
                    Arc::new(Int64Array::from_iter_values(ids)) as ArrayRef,
                    Arc::new(Int64Array::from_iter_values(amounts)),
                ],
            )
            .unwrap();
            let pk = (job.mode != WriteMode::Append).then_some("id");
            let outcome = self.mutator.write_rows(&self.ident, job.mode, pk, vec![batch]).await?;
            Ok(FlushOutput {
                snapshot_id: outcome.snapshot_id,
                index_entries: outcome.index_entries,
                rows: outcome.rows,
            })
        }
    }

    async fn mor_two_windows(version: iceberg::spec::FormatVersion) {
        let env = setup(version).await;
        let committer = Arc::new(CatalogSwapCommitter::new(env.catalog.clone()));
        let mutator = RowMutator::new(env.catalog.clone(), committer);
        let table = env.catalog.load_table(&env.ident).await.unwrap();
        let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
        let credits = budget(&[("ns.orders", 100)]);
        let mut narrow = physical_wide();
        narrow.bucket_max_rows = 3;
        let ring = Arc::new(Mutex::new(IngestRing::new(narrow).unwrap()));
        let scheduler = Scheduler::new(MutatorSink {
            mutator,
            ident: env.ident.clone(),
            arrow,
            calls: AtomicUsize::new(0),
        });
        {
            let mut ring = ring.lock().unwrap();
            let merge = AdmitRequest {
                policy: OnDuplicate::LastWins,
                ..request("ns.orders", 2, WriteMode::MergeOnRead)
            };
            ring.admit_rows(&credits, 0, &merge, &[long_row(7, 1), long_row(8, 2)]).unwrap();
            let next = AdmitRequest {
                policy: OnDuplicate::LastWins,
                ..request("ns.orders", 2, WriteMode::MergeOnRead)
            };
            let admitted = ring.admit_rows(&credits, 1, &next, &[long_row(7, 9), long_row(9, 3)]).unwrap();
            match admitted {
                crate::server::ingest::ring::AdmitOutcome::Admitted { slot, sealed_previous, .. } => {
                    assert_eq!(slot, 1);
                    assert!(sealed_previous.is_some());
                }
                other => panic!("expected rollover, got {other:?}"),
            }
            assert_eq!(ring.view(1).unwrap().state, SlotState::Open);
            assert!(!ring.on_timer(1, 1, 2_000), "the row-cap batch is still outstanding");
        }
        assert!(scheduler.dispatch_one("test", Arc::clone(&ring), &credits).await.unwrap());
        assert!(
            ring.lock().unwrap().on_timer(1, 1, 2_000),
            "the follower deadline seals once the older batch has finished"
        );
        assert!(scheduler.dispatch_one("test", Arc::clone(&ring), &credits).await.unwrap());
        assert_eq!(scheduler.sink.calls.load(Ordering::SeqCst), 2);
        let scanned = scan(&env).await;
        assert_eq!(scanned, vec![(7, 9), (8, 2), (9, 3)]);
        let (found, used_index) = lookup(&env, &[7, 8, 9]).await;
        assert_eq!(found, scanned);
        assert!(used_index);
        let table = env.catalog.load_table(&env.ident).await.unwrap();
        let tasks: Vec<iceberg::scan::FileScanTask> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
        assert!(
            tasks
                .iter()
                .any(|task| task.deletes().iter().any(|delete| delete.file_type == DataContentType::PositionDeletes))
        );
    }

    #[tokio::test]
    async fn scheduled_merge_matches_scan_v2() {
        mor_two_windows(iceberg::spec::FormatVersion::V2).await;
    }

    #[tokio::test]
    async fn scheduled_merge_matches_scan_v3() {
        mor_two_windows(iceberg::spec::FormatVersion::V3).await;
    }

    #[tokio::test]
    async fn admitted_schema_mismatch_is_binding_changed() {
        let env = setup(iceberg::spec::FormatVersion::V2).await;
        let table = env.catalog.load_table(&env.ident).await.unwrap();
        let mut binding = crate::mutate::AdmittedBinding::from_metadata(table.metadata(), Some("id"));
        binding.schema_id += 1;
        let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
        let batch = RecordBatch::try_new(
            arrow,
            vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef, Arc::new(Int64Array::from(vec![10]))],
        )
        .unwrap();
        let m = RowMutator::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())));
        let err = m
            .write_rows_admitted(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch], Some(binding))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("binding_changed"), "{err}");
        assert!(scan(&env).await.is_empty());
    }

    fn id_batch(arrow: &std::sync::Arc<arrow_schema::Schema>, rows: &[(i64, i64)]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(arrow),
            vec![
                Arc::new(Int64Array::from(rows.iter().map(|row| row.0).collect::<Vec<_>>())) as ArrayRef,
                Arc::new(Int64Array::from(rows.iter().map(|row| row.1).collect::<Vec<_>>())),
            ],
        )
        .unwrap()
    }

    async fn i09_mow_within_scratch(version: iceberg::spec::FormatVersion) {
        let env = setup(version).await;
        let committer = Arc::new(CatalogSwapCommitter::new(env.catalog.clone()));
        let table = env.catalog.load_table(&env.ident).await.unwrap();
        let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
        let room = crate::manager::INDEX_WRITE_BUFFER_BYTES as u64 + (8 << 20);
        let m = RowMutator::new(env.catalog.clone(), committer).with_scratch_bytes(room);
        m.write_rows(&env.ident, WriteMode::Append, None, vec![id_batch(&arrow, &[(1, 10), (2, 20)])])
            .await
            .unwrap();
        m.write_rows(&env.ident, WriteMode::MergeOnWrite, Some("id"), vec![id_batch(&arrow, &[(1, 99)])])
            .await
            .unwrap();
        let scanned = scan(&env).await;
        assert_eq!(scanned, vec![(1, 99), (2, 20)]);
        let (found, used_index) = lookup(&env, &[1, 2]).await;
        assert_eq!(found, scanned);
        assert!(used_index);
    }

    #[tokio::test]
    async fn i09_mow_within_scratch_matches_scan_v2() {
        i09_mow_within_scratch(iceberg::spec::FormatVersion::V2).await;
    }

    #[tokio::test]
    async fn i09_mow_within_scratch_matches_scan_v3() {
        i09_mow_within_scratch(iceberg::spec::FormatVersion::V3).await;
    }

    async fn i09_mow_over_scratch(version: iceberg::spec::FormatVersion) {
        let env = setup(version).await;
        let committer = Arc::new(CatalogSwapCommitter::new(env.catalog.clone()));
        let table = env.catalog.load_table(&env.ident).await.unwrap();
        let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
        let open = RowMutator::new(env.catalog.clone(), committer.clone());
        open.write_rows(&env.ident, WriteMode::Append, None, vec![id_batch(&arrow, &[(1, 10), (2, 20)])])
            .await
            .unwrap();
        let tight = RowMutator::new(env.catalog.clone(), committer).with_scratch_bytes(crate::manager::INDEX_WRITE_BUFFER_BYTES as u64);
        let err = tight
            .write_rows(&env.ident, WriteMode::MergeOnWrite, Some("id"), vec![id_batch(&arrow, &[(1, 99)])])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("working_set_too_large"), "{err}");
        let scanned = scan(&env).await;
        assert_eq!(scanned, vec![(1, 10), (2, 20)]);
        let (found, _) = lookup(&env, &[1, 2]).await;
        assert_eq!(found, scanned);
    }

    #[tokio::test]
    async fn i09_mow_over_scratch_refuses_v2() {
        i09_mow_over_scratch(iceberg::spec::FormatVersion::V2).await;
    }

    #[tokio::test]
    async fn i09_mow_over_scratch_refuses_v3() {
        i09_mow_over_scratch(iceberg::spec::FormatVersion::V3).await;
    }

    #[tokio::test]
    async fn i09_parent_dv_over_scratch_is_refused_v3() {
        let env = setup(iceberg::spec::FormatVersion::V3).await;
        let committer = Arc::new(CatalogSwapCommitter::new(env.catalog.clone()));
        let table = env.catalog.load_table(&env.ident).await.unwrap();
        let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
        let open = RowMutator::new(env.catalog.clone(), committer.clone());
        open.write_rows(&env.ident, WriteMode::Append, None, vec![id_batch(&arrow, &[(1, 10), (2, 20)])])
            .await
            .unwrap();
        open.write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![id_batch(&arrow, &[(1, 11)])])
            .await
            .unwrap();
        let after = scan(&env).await;
        assert_eq!(after, vec![(1, 11), (2, 20)]);
        let tight = RowMutator::new(env.catalog.clone(), committer).with_scratch_bytes(crate::manager::INDEX_WRITE_BUFFER_BYTES as u64 + 1);
        let err = tight
            .write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![id_batch(&arrow, &[(2, 22)])])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("working_set_too_large"), "{err}");
        assert_eq!(scan(&env).await, after);
        let (found, used_index) = lookup(&env, &[1, 2]).await;
        assert_eq!(found, after);
        assert!(used_index);
    }

    fn sealed_append(ring: &Mutex<IngestRing>, budget: &Budget) {
        let mut ring = ring.lock().unwrap();
        let mut request = request("ns.a", 1, WriteMode::Append);
        request.groupable = false;
        ring.admit_rows(budget, 0, &request, &[long_row(1, 1)]).unwrap();
    }

    #[tokio::test]
    async fn flush_deadline_before_submission_does_not_call_the_sink() {
        use crate::server::ingest::ManualClock;
        let mut clock = ManualClock::new();
        clock.advance_to(40).unwrap();
        let credits = budget(&[("ns.a", 100)]);
        let ring = Arc::new(Mutex::new(IngestRing::new(physical_wide()).unwrap()));
        sealed_append(&ring, &credits);
        let scheduler = Scheduler::new(ScriptedSink {
            calls: Mutex::new(Vec::new()),
            fail_remaining: Mutex::new(HashMap::new()),
            hold: Mutex::new(HashMap::new()),
        });
        let err = scheduler
            .dispatch_when(
                &BTreeMap::from([("test".to_string(), Arc::clone(&ring))]),
                &credits,
                DispatchWhen {
                    flush_deadline_ms: clock.now_ms(),
                    abort_unsubmitted: false,
                },
                || clock.now_ms(),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("flush_not_committed"), "{err}");
        assert!(scheduler.sink.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn deadline_still_ahead_calls_the_sink() {
        use crate::server::ingest::ManualClock;
        let mut clock = ManualClock::new();
        clock.advance_to(10).unwrap();
        let credits = budget(&[("ns.a", 100)]);
        let ring = Arc::new(Mutex::new(IngestRing::new(physical_wide()).unwrap()));
        sealed_append(&ring, &credits);
        let scheduler = Scheduler::new(ScriptedSink {
            calls: Mutex::new(Vec::new()),
            fail_remaining: Mutex::new(HashMap::new()),
            hold: Mutex::new(HashMap::new()),
        });
        assert!(
            scheduler
                .dispatch_when(
                    &BTreeMap::from([("test".to_string(), Arc::clone(&ring))]),
                    &credits,
                    DispatchWhen {
                        flush_deadline_ms: 40,
                        abort_unsubmitted: false,
                    },
                    || clock.now_ms(),
                )
                .await
                .unwrap()
        );
        assert_eq!(scheduler.sink.calls.lock().unwrap().as_slice(), ["ns.a"]);
    }

    #[tokio::test]
    async fn drain_deadline_aborts_an_unsubmitted_flush() {
        use crate::server::ingest::ManualClock;
        let mut clock = ManualClock::new();
        clock.advance_to(130).unwrap();
        let credits = budget(&[("ns.a", 100)]);
        let ring = Arc::new(Mutex::new(IngestRing::new(physical_wide()).unwrap()));
        sealed_append(&ring, &credits);
        let scheduler = Scheduler::new(ScriptedSink {
            calls: Mutex::new(Vec::new()),
            fail_remaining: Mutex::new(HashMap::new()),
            hold: Mutex::new(HashMap::new()),
        });
        let err = scheduler
            .dispatch_when(
                &BTreeMap::from([("test".to_string(), Arc::clone(&ring))]),
                &credits,
                DispatchWhen {
                    flush_deadline_ms: u64::MAX,
                    abort_unsubmitted: true,
                },
                || clock.now_ms(),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("drain_aborted"), "{err}");
        assert!(scheduler.sink.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn replay_worked_example_is_one_seal_and_two_flushes() {
        use crate::server::ingest::ManualClock;
        use crate::server::metrics::FlightRing;

        let metrics = Arc::new(FlightRing::new().unwrap());
        let mut clock = ManualClock::new();
        clock.advance_to(100).unwrap();
        let credits = budget(&[("ns.meter_readings", 10_000), ("ns.alerts", 10_000)]);
        let mut physical = physical_wide();
        physical.window_ms = 20;
        physical.bucket_max_tables = 8;
        let ring = Arc::new(Mutex::new(IngestRing::new(physical).unwrap()));
        let group = "shared:telemetry";
        let arrivals = [
            (100u64, "ns.meter_readings", WriteMode::MergeOnRead, 7i64),
            (104, "ns.alerts", WriteMode::Append, 7),
            (111, "ns.meter_readings", WriteMode::MergeOnRead, 8),
            (119, "ns.alerts", WriteMode::Append, 7),
        ];
        for (at, table, mode, id) in arrivals {
            clock.advance_to(at).unwrap();
            let mut req = request(table, 1, mode);
            req.groupable = true;
            ring.lock().unwrap().admit_rows(&credits, clock.now_ms(), &req, &[long_row(id, 1)]).unwrap();
            metrics.record_ingest_admission(table, group, mode_label(mode));
        }
        clock.advance_to(120).unwrap();
        assert!(ring.lock().unwrap().on_timer(0, 1, clock.now_ms()));
        metrics.record_ingest_seal(group, "deadline");
        let scheduler = Scheduler::new(ScriptedSink {
            calls: Mutex::new(Vec::new()),
            fail_remaining: Mutex::new(HashMap::new()),
            hold: Mutex::new(HashMap::new()),
        })
        .with_metrics(Arc::clone(&metrics));
        // The scripted sink reports no rows. Stamp the flush rows by recording after dispatch
        // would double-count. The sink's default output has zero rows; set them via a custom path
        // by dispatching and then checking flush count only.
        assert!(
            scheduler
                .dispatch_when(
                    &BTreeMap::from([(group.to_string(), Arc::clone(&ring))]),
                    &credits,
                    DispatchWhen::open(),
                    || clock.now_ms()
                )
                .await
                .unwrap()
        );
        assert!(
            scheduler
                .dispatch_when(
                    &BTreeMap::from([(group.to_string(), Arc::clone(&ring))]),
                    &credits,
                    DispatchWhen::open(),
                    || clock.now_ms()
                )
                .await
                .unwrap()
        );
        assert!(
            !scheduler
                .dispatch_when(
                    &BTreeMap::from([(group.to_string(), Arc::clone(&ring))]),
                    &credits,
                    DispatchWhen::open(),
                    || clock.now_ms()
                )
                .await
                .unwrap()
        );
        let (body, _) = metrics.encode_prometheus().unwrap();
        let text = String::from_utf8(body).unwrap();
        assert_eq!(sample_value(&text, "iceberg_index_ingest_admissions_total"), 4, "{text}");
        assert_eq!(sample_value(&text, "iceberg_index_ingest_seals_total"), 1, "{text}");
        assert_eq!(sample_value(&text, "iceberg_index_ingest_flushes_total"), 2, "{text}");
        assert_eq!(scheduler.sink.calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn dispatch_seals_a_held_tail_without_a_second_timer() {
        use crate::server::ingest::ManualClock;
        use crate::server::metrics::FlightRing;

        let mut clock = ManualClock::new();
        let credits = budget(&[("ns.meter", 1_000)]);
        let mut physical = physical_wide();
        physical.window_ms = 20;
        physical.ring_depth = 3;
        let ring = Arc::new(Mutex::new(IngestRing::new(physical).unwrap()));
        {
            let mut ring = ring.lock().unwrap();
            ring.admit(&credits, 0, &request("ns.meter", 1, WriteMode::Append)).unwrap();
            assert!(ring.on_timer(0, 1, 20));
            ring.admit(&credits, 25, &request("ns.meter", 1, WriteMode::Append)).unwrap();
            clock.advance_to(50).unwrap();
            assert!(!ring.on_timer(1, 1, clock.now_ms()));
            ring.admit(&credits, clock.now_ms(), &request("ns.meter", 2, WriteMode::Append)).unwrap();
            assert_eq!(ring.view(1).unwrap().state, SlotState::Open);
            assert_eq!(ring.view(1).unwrap().requests, 2);
        }
        let metrics = Arc::new(FlightRing::new().unwrap());
        let scheduler = Scheduler::new(ScriptedSink {
            calls: Mutex::new(Vec::new()),
            fail_remaining: Mutex::new(HashMap::new()),
            hold: Mutex::new(HashMap::new()),
        })
        .with_metrics(Arc::clone(&metrics));
        assert!(
            scheduler
                .dispatch_when(
                    &BTreeMap::from([("private:ns.meter".to_string(), Arc::clone(&ring))]),
                    &credits,
                    DispatchWhen::open(),
                    || clock.now_ms()
                )
                .await
                .unwrap()
        );
        {
            let ring = ring.lock().unwrap();
            assert_eq!(ring.view(0).unwrap().state, SlotState::Free);
            assert_eq!(ring.view(1).unwrap().state, SlotState::Sealed);
            assert_eq!(ring.view(1).unwrap().requests, 2);
        }
        assert!(
            scheduler
                .dispatch_when(
                    &BTreeMap::from([("private:ns.meter".to_string(), Arc::clone(&ring))]),
                    &credits,
                    DispatchWhen::open(),
                    || clock.now_ms()
                )
                .await
                .unwrap()
        );
        assert!(
            !scheduler
                .dispatch_when(
                    &BTreeMap::from([("private:ns.meter".to_string(), Arc::clone(&ring))]),
                    &credits,
                    DispatchWhen::open(),
                    || clock.now_ms()
                )
                .await
                .unwrap()
        );
        assert_eq!(scheduler.sink.calls.lock().unwrap().as_slice(), ["ns.meter", "ns.meter"]);
        let (body, _) = metrics.encode_prometheus().unwrap();
        let text = String::from_utf8(body).unwrap();
        assert_eq!(sample_value(&text, "iceberg_index_ingest_seals_total"), 1, "{text}");
        assert_eq!(ring.lock().unwrap().view(1).unwrap().state, SlotState::Free);
    }

    /// Admission holds the ring, pauses, then subscribes (scheduler mutex). A driver loops
    /// on `dispatch_when`. The old order locked the scheduler and then the ring, so these
    /// two sides wedged both mutexes and the call never returned.
    #[test]
    fn admission_holding_the_ring_does_not_deadlock_a_flush_driver() {
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
            rt.block_on(async {
                let credits = budget(&[("ns.meter", 10_000)]);
                let ring = Arc::new(Mutex::new(IngestRing::new(physical_wide()).unwrap()));
                let rings = BTreeMap::from([("test".to_string(), Arc::clone(&ring))]);
                let scheduler = Arc::new(Scheduler::new(ScriptedSink {
                    calls: Mutex::new(Vec::new()),
                    fail_remaining: Mutex::new(HashMap::new()),
                    hold: Mutex::new(HashMap::new()),
                }));
                let stop = Arc::new(AtomicBool::new(false));
                let driver = {
                    let scheduler = Arc::clone(&scheduler);
                    let rings = rings.clone();
                    let credits = credits.clone();
                    let stop = Arc::clone(&stop);
                    tokio::spawn(async move {
                        while !stop.load(Ordering::Relaxed) {
                            let _ = scheduler.dispatch_when(&rings, &credits, DispatchWhen::open(), || 0).await;
                            tokio::task::yield_now().await;
                        }
                    })
                };
                for sequence in 0..20 {
                    let guard = ring.lock().unwrap_or_else(|err| err.into_inner());
                    // Keep the ring across the same gap a concurrent driver uses to enter dispatch.
                    std::thread::sleep(std::time::Duration::from_millis(3));
                    let _rx = scheduler.subscribe("test", 0, 1, "ns.meter", sequence, 1, 0);
                    drop(guard);
                }
                stop.store(true, Ordering::Relaxed);
                driver.await.unwrap();
            });
            let _ = tx.send(());
        });
        match rx.recv_timeout(std::time::Duration::from_secs(8)) {
            Ok(()) => worker.join().unwrap(),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                panic!("flush driver and ring admission deadlocked on the scheduler and ring mutexes")
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => match worker.join() {
                Err(payload) => std::panic::resume_unwind(payload),
                Ok(()) => panic!("flush driver exited without reporting completion"),
            },
        }
    }

    fn sample_value(text: &str, name: &str) -> u64 {
        text.lines()
            .filter(|line| !line.starts_with('#') && line.starts_with(name))
            .filter_map(|line| line.rsplit(' ').next()?.parse::<u64>().ok())
            .sum()
    }
}
