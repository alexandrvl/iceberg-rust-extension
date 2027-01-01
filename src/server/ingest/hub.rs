//! Process rings, the scheduler, and the mutator sink used by ring-routed HTTP writes.
//!
//! Admission registers a waiter under the scheduler lock before any driver can observe the
//! sealed batch. Drivers flush across every ring from one process-wide ready queue.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use iceberg::spec::TableMetadata;
use iceberg::{Catalog, Result, TableIdent};

use super::budget::{AdmitCode, Budget, admit_code};
use super::resolve::Row;
use super::ring::{AdmitOutcome, AdmitRequest, IngestRing, TableBinding};
use super::rows::rows_to_batch;
use super::worker::{DispatchWhen, FlushNotice, FlushOutput, MemberFlush, Scheduler, TableSink, mode_label};
use super::{IngestPlan, RingId};
use crate::commit::{TableCommitter, is_state_unknown};
use crate::error::{invalid, unexpected};
use crate::mutate::{AdmittedBinding, RowMutator, WriteMode};
use crate::server::config::OnDuplicate;
use crate::server::group::{fresh_merge_guard, with_commit_table};

pub(crate) struct IngestHub {
    started: Instant,
    pub(crate) budget: Budget,
    rings: HashMap<RingId, Arc<Mutex<IngestRing>>>,
    ring_by_label: BTreeMap<String, Arc<Mutex<IngestRing>>>,
    scheduler: Scheduler<HttpSink>,
    metrics: Arc<crate::server::metrics::FlightRing>,
    gate: AdmissionGate,
    flush_timeout_ms: u64,
    drain_timeout_ms: u64,
    /// Process-owned flush tasks. Shutdown awaits these after HTTP drain.
    inflight: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

struct AdmissionGate {
    draining: AtomicBool,
    drain_started_ms: AtomicU64,
}

impl AdmissionGate {
    fn new() -> Self {
        Self {
            draining: AtomicBool::new(false),
            drain_started_ms: AtomicU64::new(0),
        }
    }

    fn begin_drain(&self, now_ms: u64) {
        self.drain_started_ms.store(now_ms, Ordering::SeqCst);
        self.draining.store(true, Ordering::SeqCst);
    }

    fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    fn abort_unsubmitted(&self, now_ms: u64, drain_timeout_ms: u64) -> bool {
        self.is_draining() && now_ms.saturating_sub(self.drain_started_ms.load(Ordering::SeqCst)) >= drain_timeout_ms
    }
}

pub(crate) fn draining_error() -> iceberg::Error {
    invalid("ingest_refuse:draining: admission is closed")
}

struct HttpSink {
    catalog: Arc<dyn Catalog>,
    mutator: Arc<RowMutator>,
    committer: Arc<dyn TableCommitter>,
}

impl IngestHub {
    pub(crate) fn new(
        plan: &IngestPlan,
        max_json_bytes: u64,
        catalog: Arc<dyn Catalog>,
        mutator: Arc<RowMutator>,
        committer: Arc<dyn TableCommitter>,
        metrics: Arc<crate::server::metrics::FlightRing>,
    ) -> Result<Self> {
        if plan.pools.is_none() {
            return Err(invalid("ingest hub requires an enabled ring"));
        }
        let mut rings = HashMap::new();
        let mut ring_by_label = BTreeMap::new();
        for (id, description) in &plan.rings {
            let ring = Arc::new(Mutex::new(IngestRing::new(description.physical)?));
            let label = Self::ring_label(id);
            ring_by_label.insert(label, Arc::clone(&ring));
            rings.insert(id.clone(), ring);
        }
        let budget = Budget::from_plan(plan, max_json_bytes).ok_or_else(|| invalid("ingest hub requires pool limits"))?;
        let (flush_timeout_ms, drain_timeout_ms) = plan
            .pools
            .as_ref()
            .map(|pools| (pools.flush_timeout_ms, pools.drain_timeout_ms))
            .ok_or_else(|| invalid("ingest hub requires pool limits"))?;
        Ok(Self {
            started: Instant::now(),
            budget,
            rings,
            ring_by_label,
            scheduler: Scheduler::new(HttpSink { catalog, mutator, committer }).with_metrics(Arc::clone(&metrics)),
            metrics,
            gate: AdmissionGate::new(),
            flush_timeout_ms,
            drain_timeout_ms,
            inflight: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn begin_drain(&self) {
        self.gate.begin_drain(self.now_ms());
    }

    /// Join process-owned flush drivers. Call after HTTP shutdown.
    pub(crate) async fn join_inflight(&self) {
        let handles = std::mem::take(&mut *self.inflight.lock().unwrap_or_else(|err| err.into_inner()));
        for handle in handles {
            let _ = handle.await;
        }
    }

    pub(crate) fn now_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    pub(crate) fn ring_label(id: &RingId) -> String {
        match id {
            RingId::Private(table) => format!("private:{table}"),
            RingId::Shared(name) => format!("shared:{name}"),
        }
    }

    /// Admit `rows` and wait until that destination's sealed batch has been written once.
    pub(crate) async fn write_rows(self: &Arc<Self>, request: RingWrite) -> Result<RingFlush> {
        let pending = self.admit_rows(request)?;
        pending.await
    }

    /// Publish under the ring lock, register the waiter, then return a future for the flush.
    /// Callers can drop decode permits before awaiting the returned future.
    pub(crate) fn admit_rows(self: &Arc<Self>, request: RingWrite) -> Result<RingPending> {
        let ring = self
            .rings
            .get(&request.ring_id)
            .cloned()
            .ok_or_else(|| unexpected(format!("missing ring for {}", request.table_key)))?;
        let label = Self::ring_label(&request.ring_id);
        let admit = AdmitRequest {
            table: request.table_key.clone(),
            mode: request.mode,
            groupable: request.groupable,
            binding: request.binding,
            policy: request.policy,
            rows: request.rows.len() as u64,
            bytes: request.charged_bytes.max(1),
        };
        if self.gate.is_draining() {
            self.metrics
                .record_ingest_rejection(&request.table_key, &label, mode_label(request.mode), "draining");
            return Err(draining_error());
        }
        // Hold the ring across admit + subscribe so a concurrent driver cannot finish before
        // this waiter is registered (or a completed notice is stored for it). Drivers must
        // copy ready batches before taking the scheduler mutex: this section takes that
        // mutex while the ring guard is still held.
        let mut guard = ring.lock().unwrap_or_else(|err| err.into_inner());
        let outcome = match guard.admit_rows(&self.budget, self.now_ms(), &admit, &request.rows) {
            Ok(outcome) => outcome,
            Err(err) => {
                let reason = admit_code(&err).map(|code| code.as_str()).unwrap_or("invalid_request");
                self.metrics
                    .record_ingest_rejection(&request.table_key, &label, mode_label(request.mode), reason);
                return Err(err);
            }
        };
        let (slot, generation, sequence, sealed, applied, superseded, seal_reason, sealed_previous) = match outcome {
            AdmitOutcome::Empty => {
                return Ok(RingPending::ready(Ok(RingFlush {
                    output: FlushOutput::default(),
                    applied: 0,
                    superseded: 0,
                })));
            }
            AdmitOutcome::Admitted {
                slot,
                generation,
                sequence,
                sealed,
                applied,
                superseded,
                seal_reason,
                sealed_previous,
            } => (slot, generation, sequence, sealed, applied, superseded, seal_reason, sealed_previous),
        };
        let rx = self
            .scheduler
            .subscribe(&label, slot, generation, &request.table_key, sequence, applied, superseded);
        drop(guard);

        self.metrics.record_ingest_admission(&request.table_key, &label, mode_label(request.mode));
        if let Some(reason) = seal_reason {
            self.metrics.record_ingest_seal(&label, reason.as_str());
        }
        if let Some(previous) = sealed_previous {
            self.metrics.record_ingest_seal(&label, previous.reason.as_str());
        }
        self.spawn_drive();
        if !sealed {
            let deadline = ring
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .view(slot)
                .map(|view| view.deadline_ms)
                .unwrap_or(0);
            let wait = deadline.saturating_sub(self.now_ms());
            let hub = Arc::clone(self);
            let ring_for_timer = Arc::clone(&ring);
            let handle = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(wait)).await;
                let sealed = ring_for_timer
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .on_timer(slot, generation, deadline);
                if sealed {
                    hub.metrics.record_ingest_seal(&label, "deadline");
                }
                hub.drive().await;
            });
            self.track(handle);
        }
        Ok(RingPending::waiting(rx))
    }

    fn spawn_drive(self: &Arc<Self>) {
        let hub = Arc::clone(self);
        let handle = tokio::spawn(async move {
            hub.drive().await;
        });
        self.track(handle);
    }

    fn track(&self, handle: tokio::task::JoinHandle<()>) {
        let mut inflight = self.inflight.lock().unwrap_or_else(|err| err.into_inner());
        inflight.retain(|h| !h.is_finished());
        inflight.push(handle);
    }

    async fn drive(&self) {
        loop {
            let now = self.now_ms();
            let when = DispatchWhen {
                flush_deadline_ms: now.saturating_add(self.flush_timeout_ms),
                abort_unsubmitted: self.gate.abort_unsubmitted(now, self.drain_timeout_ms),
            };
            match self.scheduler.dispatch_when(&self.ring_by_label, &self.budget, when, || self.now_ms()).await {
                Ok(true) => continue,
                Ok(false) => break,
                Err(err) if admit_code(&err) == Some(AdmitCode::BufferFull) => {
                    // Wait for any scratch release (including legacy/strict writers), then retry.
                    self.budget.scratch_released().await;
                    continue;
                }
                Err(_) => continue,
            }
        }
    }
}

pub(crate) struct RingFlush {
    pub output: FlushOutput,
    pub applied: u64,
    pub superseded: u64,
}

/// Future returned by [`IngestHub::admit_rows`].
pub(crate) struct RingPending {
    inner: RingPendingInner,
}

enum RingPendingInner {
    Ready(Result<RingFlush>),
    Waiting(tokio::sync::oneshot::Receiver<FlushNotice>),
}

impl RingPending {
    fn ready(value: Result<RingFlush>) -> Self {
        Self {
            inner: RingPendingInner::Ready(value),
        }
    }

    fn waiting(rx: tokio::sync::oneshot::Receiver<FlushNotice>) -> Self {
        Self {
            inner: RingPendingInner::Waiting(rx),
        }
    }
}

impl std::future::Future for RingPending {
    type Output = Result<RingFlush>;

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        match &mut this.inner {
            RingPendingInner::Ready(ready) => {
                let value = std::mem::replace(ready, Err(unexpected("ring pending polled twice")));
                std::task::Poll::Ready(value)
            }
            RingPendingInner::Waiting(rx) => {
                let pinned = std::pin::Pin::new(rx);
                match pinned.poll(cx) {
                    std::task::Poll::Ready(Ok(notice)) => std::task::Poll::Ready(member_flush(notice)),
                    std::task::Poll::Ready(Err(_)) => std::task::Poll::Ready(Err(unexpected("ingest flush dropped"))),
                    std::task::Poll::Pending => std::task::Poll::Pending,
                }
            }
        }
    }
}

fn member_flush(notice: FlushNotice) -> Result<RingFlush> {
    match notice {
        Ok(MemberFlush { output, applied, superseded }) => Ok(RingFlush { output, applied, superseded }),
        Err(err) => Err(preserve_unknown(err.as_ref())),
    }
}

fn preserve_unknown(err: &iceberg::Error) -> iceberg::Error {
    let mut out = iceberg::Error::new(err.kind(), err.message().to_string());
    if is_state_unknown(err) {
        out = out.with_context(crate::commit::COMMIT_STATE_UNKNOWN, "true");
    }
    out
}

#[async_trait]
impl TableSink for HttpSink {
    async fn write_batch(&self, job: &super::ring::FlushJob) -> Result<FlushOutput> {
        let ident = table_ident(&job.table)?;
        let table = self.catalog.load_table(&ident).await?;
        if job.winners.is_empty() {
            return Ok(FlushOutput::default());
        }
        let primary_key = (job.mode != WriteMode::Append).then(|| pk_name(table.metadata(), job.pk_field_id)).flatten();
        let admitted = AdmittedBinding {
            uuid: job.uuid,
            schema_id: job.schema_id,
            spec_id: job.spec_id,
            pk_field_id: job.pk_field_id,
            pk_type: job.pk_type.clone(),
        };
        admitted.matches(table.metadata(), primary_key.as_deref())?;
        let schema = table.metadata().current_schema();
        let batch = rows_to_batch(schema.as_ref(), &job.winners)?;
        let (outcome, _) = with_commit_table(job.table.clone(), async {
            // Hold through lookup and commit. Scoping the guard to the `if` drops it too early.
            let _guard = if job.mode == WriteMode::MergeOnRead {
                match fresh_merge_guard(self.committer.as_ref()).await {
                    Ok(guard) => guard,
                    Err(err) => return Err(err),
                }
            } else {
                None
            };
            self.mutator
                .write_rows_admitted(&ident, job.mode, primary_key.as_deref(), vec![batch], Some(admitted))
                .await
        })
        .await;
        let outcome = outcome?;
        Ok(FlushOutput {
            snapshot_id: outcome.snapshot_id,
            index_entries: outcome.index_entries,
            rows: outcome.rows,
        })
    }
}

fn pk_name(meta: &TableMetadata, field_id: Option<i32>) -> Option<String> {
    field_id.and_then(|id| meta.current_schema().as_struct().field_by_id(id).map(|field| field.name.clone()))
}

fn table_ident(key: &str) -> Result<TableIdent> {
    let (namespace, name) = key.split_once('.').ok_or_else(|| invalid(format!("table key {key}")))?;
    Ok(TableIdent::new(iceberg::NamespaceIdent::new(namespace.to_string()), name.to_string()))
}

pub(crate) struct RingWrite {
    pub ring_id: RingId,
    pub table_key: String,
    pub mode: WriteMode,
    pub groupable: bool,
    pub policy: OnDuplicate,
    pub binding: TableBinding,
    pub rows: Vec<Row>,
    pub charged_bytes: u64,
}

pub(crate) fn binding_of(meta: &TableMetadata, primary_key: Option<&str>) -> TableBinding {
    let admitted = AdmittedBinding::from_metadata(meta, primary_key);
    TableBinding {
        uuid: admitted.uuid,
        schema_id: admitted.schema_id,
        spec_id: admitted.spec_id,
        pk_field_id: admitted.pk_field_id,
        pk_type: admitted.pk_type,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::ingest::ManualClock;

    #[test]
    fn drain_timeout_uses_the_manual_clock() {
        let gate = AdmissionGate::new();
        let mut clock = ManualClock::new();
        clock.advance_to(100).unwrap();
        assert!(!gate.abort_unsubmitted(clock.now_ms(), 30));
        gate.begin_drain(clock.now_ms());
        assert!(gate.is_draining());
        assert!(!gate.abort_unsubmitted(clock.now_ms(), 30));
        clock.advance_to(130).unwrap();
        assert!(gate.abort_unsubmitted(clock.now_ms(), 30));
    }

    #[test]
    fn clone_preserves_commit_state_unknown() {
        let err = iceberg::Error::new(iceberg::ErrorKind::CatalogCommitConflicts, "lost").with_context(crate::commit::COMMIT_STATE_UNKNOWN, "true");
        let cloned = preserve_unknown(&err);
        assert!(is_state_unknown(&cloned));
        assert!(!crate::commit::is_conflict(&err));
        assert!(!crate::commit::is_conflict(&cloned));
    }
}
