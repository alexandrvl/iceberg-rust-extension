//! Process-wide decode, retained, and scratch credits.
//!
//! Reservations are synchronous. A failure leaves no partial hold, and dropping a permit
//! returns its credits. Nothing here waits or queues a payload. Dropping a scratch permit
//! wakes drivers that parked on a full flush pool.
//!
//! P0 decision this ledger enforces: one scratch reservation is `scratch_per_flush_bytes`,
//! taken entirely or not at all. The shared index Arrow budget fits in the default scratch
//! allowance. A deletion-vector blob may be as large as [`MAX_DV_BLOB_BYTES`](crate::deletes::MAX_DV_BLOB_BYTES),
//! which is above that allowance; a managed flush refuses that read from the manifest length.
//! Merge-on-write streams decoded batches only when a scratch ceiling is set. Without one,
//! and for the JSON reader tape, the decoded size is still not known before allocation.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use iceberg::Result;

use super::IngestPlan;
use crate::error::invalid;

/// Why admission refused work. The [`iceberg::Error`] message starts with `ingest_refuse:<tag>`.
/// HTTP status mapping is later; callers branch on [`admit_code`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdmitCode {
    /// Cannot fit even when every pool is idle.
    RequestTooLarge,
    /// Fits an idle pool, but current holders leave no room. Nothing was queued.
    BufferFull,
    /// The plan's working set is larger than one scratch reservation.
    WorkingSetTooLarge,
}

impl AdmitCode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::RequestTooLarge => "request_too_large",
            Self::BufferFull => "buffer_full",
            Self::WorkingSetTooLarge => "working_set_too_large",
        }
    }
}

pub(crate) fn refuse(code: AdmitCode, detail: impl std::fmt::Display) -> iceberg::Error {
    invalid(format!("ingest_refuse:{}: {detail}", code.as_str()))
}

pub(crate) fn admit_code(err: &iceberg::Error) -> Option<AdmitCode> {
    let text = err.to_string();
    let rest = text.split("ingest_refuse:").nth(1)?;
    let tag = rest.split(':').next()?.trim();
    match tag {
        "request_too_large" => Some(AdmitCode::RequestTooLarge),
        "buffer_full" => Some(AdmitCode::BufferFull),
        "working_set_too_large" => Some(AdmitCode::WorkingSetTooLarge),
        _ => None,
    }
}

/// Limits for one process. `table_retained` is the per-table cap keyed by `namespace.table`.
#[derive(Debug, Clone)]
pub(crate) struct BudgetLimits {
    pub decode_pool_bytes: u64,
    pub max_decoders: u64,
    pub retained_pool_bytes: u64,
    pub flush_pool_bytes: u64,
    pub scratch_per_flush_bytes: u64,
    pub max_concurrent_flushes: u64,
    pub max_json_bytes: u64,
    pub table_retained: BTreeMap<String, u64>,
}

#[derive(Debug)]
struct TableCredit {
    limit: u64,
    used: u64,
}

struct Inner {
    decode_limit: u64,
    decode_used: u64,
    max_decoders: u64,
    decoders: u64,
    retained_limit: u64,
    retained_used: u64,
    flush_limit: u64,
    flush_used: u64,
    scratch_per_flush: u64,
    flush_slots: u64,
    flush_slots_used: u64,
    /// Highest `flush_used` observed. This is the ledger, not process RSS.
    scratch_high_water: u64,
    decode_high_water: u64,
    retained_high_water: u64,
    max_json: u64,
    tables: BTreeMap<String, TableCredit>,
}

impl Inner {
    fn idle_retained(&self, table: &str, bytes: u64) -> Result<()> {
        let Some(credit) = self.tables.get(table) else {
            return Err(refuse(AdmitCode::RequestTooLarge, format!("no retained quota for {table}")));
        };
        if bytes > credit.limit || bytes > self.retained_limit {
            return Err(refuse(
                AdmitCode::RequestTooLarge,
                format!("{table} retained charge {bytes} exceeds an idle quota"),
            ));
        }
        Ok(())
    }

    fn reserve_retained(&mut self, table: &str, bytes: u64) -> Result<()> {
        self.idle_retained(table, bytes)?;
        let used = self.tables.get(table).map(|credit| credit.used).unwrap_or(0);
        let table_next = used.checked_add(bytes);
        let global_next = self.retained_used.checked_add(bytes);
        if table_next.is_none_or(|next| next > self.tables[table].limit) || global_next.is_none_or(|next| next > self.retained_limit) {
            return Err(refuse(AdmitCode::BufferFull, format!("{table} retained pool")));
        }
        let Some(table_next) = table_next else {
            return Err(refuse(AdmitCode::BufferFull, format!("{table} retained pool")));
        };
        let Some(global_next) = global_next else {
            return Err(refuse(AdmitCode::BufferFull, format!("{table} retained pool")));
        };
        let credit = self
            .tables
            .get_mut(table)
            .ok_or_else(|| invalid(format!("{table} retained credit is missing")))?;
        credit.used = table_next;
        self.retained_used = global_next;
        self.retained_high_water = self.retained_high_water.max(self.retained_used);
        Ok(())
    }

    fn release_retained(&mut self, table: &str, bytes: u64) {
        if bytes == 0 {
            return;
        }
        if let Some(credit) = self.tables.get_mut(table) {
            debug_assert!(credit.used >= bytes);
            credit.used = credit.used.saturating_sub(bytes);
        }
        debug_assert!(self.retained_used >= bytes);
        self.retained_used = self.retained_used.saturating_sub(bytes);
    }

    #[cfg(test)]
    fn is_idle(&self) -> bool {
        self.decode_used == 0
            && self.decoders == 0
            && self.retained_used == 0
            && self.flush_used == 0
            && self.flush_slots_used == 0
            && self.tables.values().all(|credit| credit.used == 0)
    }
}

/// Shared ledger. Permits keep an `Arc` so dropping one from any task returns its credits.
#[derive(Clone)]
pub(crate) struct Budget {
    inner: Arc<Mutex<Inner>>,
    // The hub has one dispatcher. A stored notification covers release racing its wait.
    scratch_released: Arc<tokio::sync::Notify>,
}

impl Budget {
    pub(crate) fn from_limits(limits: BudgetLimits) -> Self {
        let by_bytes = limits.flush_pool_bytes.checked_div(limits.scratch_per_flush_bytes).unwrap_or(0);
        let flush_slots = limits.max_concurrent_flushes.min(by_bytes);
        let tables = limits
            .table_retained
            .into_iter()
            .map(|(table, limit)| (table, TableCredit { limit, used: 0 }))
            .collect();
        Self {
            scratch_released: Arc::new(tokio::sync::Notify::new()),
            inner: Arc::new(Mutex::new(Inner {
                decode_limit: limits.decode_pool_bytes,
                decode_used: 0,
                max_decoders: limits.max_decoders,
                decoders: 0,
                retained_limit: limits.retained_pool_bytes,
                retained_used: 0,
                flush_limit: limits.flush_pool_bytes,
                flush_used: 0,
                scratch_per_flush: limits.scratch_per_flush_bytes,
                flush_slots,
                flush_slots_used: 0,
                scratch_high_water: 0,
                decode_high_water: 0,
                retained_high_water: 0,
                max_json: limits.max_json_bytes,
                tables,
            })),
        }
    }

    /// `None` when no table enabled the ring, so an old-YAML process does not install a ledger.
    pub(crate) fn from_plan(plan: &IngestPlan, max_json_bytes: u64) -> Option<Self> {
        let pools = plan.pools?;
        let table_retained = plan.tables.iter().map(|(key, table)| (key.clone(), table.table_max_retained_bytes)).collect();
        Some(Self::from_limits(BudgetLimits {
            decode_pool_bytes: pools.decode_pool_bytes,
            max_decoders: pools.max_decoders,
            retained_pool_bytes: pools.retained_pool_bytes,
            flush_pool_bytes: pools.flush_pool_bytes,
            scratch_per_flush_bytes: pools.scratch_per_flush_bytes,
            max_concurrent_flushes: pools.max_concurrent_flushes,
            max_json_bytes,
            table_retained,
        }))
    }

    #[cfg(test)]
    pub(crate) fn is_idle(&self) -> bool {
        self.lock().is_idle()
    }

    #[cfg(test)]
    pub(crate) fn retained_used(&self) -> u64 {
        self.lock().retained_used
    }

    #[cfg(test)]
    pub(crate) fn decode_used(&self) -> u64 {
        self.lock().decode_used
    }

    #[cfg(test)]
    pub(crate) fn decoders(&self) -> u64 {
        self.lock().decoders
    }

    #[cfg(test)]
    pub(crate) fn flush_slots(&self) -> u64 {
        self.lock().flush_slots
    }

    #[cfg(test)]
    pub(crate) fn flush_used(&self) -> u64 {
        self.lock().flush_used
    }

    /// `declared` is a trustworthy content length. `None` means chunked: bytes are charged as they arrive.
    pub(crate) fn begin_decode(&self, declared: Option<u64>) -> Result<DecodePermit> {
        let mut inner = self.lock();
        if inner.decoders >= inner.max_decoders {
            return Err(refuse(AdmitCode::BufferFull, "decoders"));
        }
        let bytes = declared.unwrap_or(0);
        if bytes > inner.max_json || bytes > inner.decode_limit {
            return Err(refuse(AdmitCode::RequestTooLarge, format!("declared decode length {bytes}")));
        }
        if bytes > inner.decode_limit - inner.decode_used {
            return Err(refuse(AdmitCode::BufferFull, "decode pool"));
        }
        inner.decoders += 1;
        inner.decode_used += bytes;
        inner.decode_high_water = inner.decode_high_water.max(inner.decode_used);
        drop(inner);
        Ok(DecodePermit {
            budget: Arc::clone(&self.inner),
            bytes,
            decoder: true,
        })
    }

    /// Whether `bytes` would fit this table and the global pool with every other holder gone.
    pub(crate) fn retained_fits_idle(&self, table: &str, bytes: u64) -> Result<()> {
        self.lock().idle_retained(table, bytes)
    }

    pub(crate) fn charge_retained(&self, table: &str, bytes: u64) -> Result<RetainedPermit> {
        let mut inner = self.lock();
        inner.reserve_retained(table, bytes)?;
        drop(inner);
        Ok(RetainedPermit {
            budget: Arc::clone(&self.inner),
            table: table.to_string(),
            bytes,
        })
    }

    /// Take one full scratch allowance and one worker slot, or neither.
    /// `working_set` larger than the allowance is [`AdmitCode::WorkingSetTooLarge`] even when a worker is free.
    /// A busy worker is [`AdmitCode::BufferFull`].
    /// Peak decode, retained, and flush-ledger bytes. Flush is `flush_used`, not process RSS.
    pub(crate) fn high_water(&self) -> (u64, u64, u64) {
        let inner = self.lock();
        (inner.decode_high_water, inner.retained_high_water, inner.scratch_high_water)
    }

    /// Bytes of scratch held at the busiest moment. Releasing a permit does not lower it.
    #[cfg(test)]
    pub(crate) fn scratch_high_water(&self) -> u64 {
        self.lock().scratch_high_water
    }

    pub(crate) async fn scratch_released(&self) {
        self.scratch_released.notified().await;
    }

    /// Extra wake after a path that released scratch without dropping a permit in this task.
    pub(crate) fn wake_flush_waiters(&self) {
        self.scratch_released.notify_waiters();
    }

    pub(crate) fn reserve_scratch(&self, working_set: u64) -> Result<ScratchPermit> {
        let mut inner = self.lock();
        if working_set > inner.scratch_per_flush {
            return Err(refuse(
                AdmitCode::WorkingSetTooLarge,
                format!("working set {working_set} exceeds scratch {}", inner.scratch_per_flush),
            ));
        }
        if inner.flush_slots_used >= inner.flush_slots {
            return Err(refuse(AdmitCode::BufferFull, "flush workers"));
        }
        let need = inner.scratch_per_flush;
        let Some(next) = inner.flush_used.checked_add(need) else {
            return Err(refuse(AdmitCode::RequestTooLarge, "flush byte count overflow"));
        };
        if next > inner.flush_limit {
            return Err(refuse(AdmitCode::BufferFull, "flush pool"));
        }
        inner.flush_used = next;
        inner.flush_slots_used += 1;
        inner.scratch_high_water = inner.scratch_high_water.max(inner.flush_used);
        drop(inner);
        Ok(ScratchPermit {
            budget: Arc::clone(&self.inner),
            released: Arc::clone(&self.scratch_released),
            bytes: need,
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|err| err.into_inner())
    }
}

pub(crate) struct DecodePermit {
    budget: Arc<Mutex<Inner>>,
    bytes: u64,
    decoder: bool,
}

impl std::fmt::Debug for DecodePermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodePermit")
            .field("bytes", &self.bytes)
            .field("decoder", &self.decoder)
            .finish()
    }
}

impl DecodePermit {
    #[cfg(test)]
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Charge the next chunk. Oversize (cannot fit idle) is distinct from a temporarily full pool.
    #[cfg(test)]
    pub(crate) fn push(&mut self, chunk: u64) -> Result<()> {
        if chunk == 0 {
            return Ok(());
        }
        let mut inner = lock(&self.budget);
        let Some(new_total) = self.bytes.checked_add(chunk) else {
            return Err(refuse(AdmitCode::RequestTooLarge, "decode byte count overflow"));
        };
        if new_total > inner.max_json || new_total > inner.decode_limit {
            return Err(refuse(AdmitCode::RequestTooLarge, format!("decode total {new_total} exceeds the idle cap")));
        }
        if chunk > inner.decode_limit - inner.decode_used {
            return Err(refuse(AdmitCode::BufferFull, "decode pool"));
        }
        inner.decode_used += chunk;
        inner.decode_high_water = inner.decode_high_water.max(inner.decode_used);
        self.bytes = new_total;
        Ok(())
    }

    /// Move this hold from the decode pool to retained. On failure the decode hold is unchanged.
    pub(crate) fn transfer_retained(&mut self, table: &str) -> Result<RetainedPermit> {
        let bytes = self.bytes;
        let mut inner = lock(&self.budget);
        inner.reserve_retained(table, bytes)?;
        debug_assert!(inner.decode_used >= bytes);
        inner.decode_used = inner.decode_used.saturating_sub(bytes);
        if self.decoder {
            debug_assert!(inner.decoders >= 1);
            inner.decoders -= 1;
            self.decoder = false;
        }
        self.bytes = 0;
        drop(inner);
        Ok(RetainedPermit {
            budget: Arc::clone(&self.budget),
            table: table.to_string(),
            bytes,
        })
    }
}

impl Drop for DecodePermit {
    fn drop(&mut self) {
        if self.bytes == 0 && !self.decoder {
            return;
        }
        let mut inner = lock(&self.budget);
        debug_assert!(inner.decode_used >= self.bytes);
        inner.decode_used = inner.decode_used.saturating_sub(self.bytes);
        if self.decoder {
            debug_assert!(inner.decoders >= 1);
            inner.decoders -= 1;
        }
        self.bytes = 0;
        self.decoder = false;
    }
}

pub(crate) struct RetainedPermit {
    budget: Arc<Mutex<Inner>>,
    table: String,
    bytes: u64,
}

impl std::fmt::Debug for RetainedPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetainedPermit")
            .field("table", &self.table)
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl Drop for RetainedPermit {
    fn drop(&mut self) {
        if self.bytes == 0 {
            return;
        }
        lock(&self.budget).release_retained(&self.table, self.bytes);
        self.bytes = 0;
    }
}

pub(crate) struct ScratchPermit {
    budget: Arc<Mutex<Inner>>,
    released: Arc<tokio::sync::Notify>,
    bytes: u64,
}

impl std::fmt::Debug for ScratchPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScratchPermit").field("bytes", &self.bytes).finish()
    }
}

impl Drop for ScratchPermit {
    fn drop(&mut self) {
        if self.bytes == 0 {
            return;
        }
        let mut inner = lock(&self.budget);
        debug_assert!(inner.flush_used >= self.bytes);
        inner.flush_used = inner.flush_used.saturating_sub(self.bytes);
        debug_assert!(inner.flush_slots_used >= 1);
        inner.flush_slots_used -= 1;
        self.bytes = 0;
        drop(inner);
        // Wake every parked driver: several rings may be waiting on one scratch slot.
        self.released.notify_waiters();
    }
}

fn lock(inner: &Mutex<Inner>) -> MutexGuard<'_, Inner> {
    inner.lock().unwrap_or_else(|err| err.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deletes::MAX_DV_BLOB_BYTES;
    use crate::manager::INDEX_WRITE_BUFFER_BYTES;
    use crate::mutate::WriteMode;
    use crate::server::config::DEFAULT_SCRATCH_PER_FLUSH_BYTES;
    use crate::server::config::OnDuplicate;
    use crate::server::ingest::{IngestPlan, IngestPools, IngestRoute, ResolvedTableIngest, RingPhysical};

    #[allow(clippy::too_many_arguments)]
    fn limits(decode: u64, retained: u64, flush: u64, scratch: u64, decoders: u64, flushes: u64, json: u64, table: u64) -> BudgetLimits {
        let mut table_retained = BTreeMap::new();
        table_retained.insert("ns.orders".into(), table);
        BudgetLimits {
            decode_pool_bytes: decode,
            max_decoders: decoders,
            retained_pool_bytes: retained,
            flush_pool_bytes: flush,
            scratch_per_flush_bytes: scratch,
            max_concurrent_flushes: flushes,
            max_json_bytes: json,
            table_retained,
        }
    }

    #[test]
    fn scratch_gate_tracks_known_writer_bounds() {
        // Index Arrow bytes are a fixed shared budget. A legal DV blob is larger than the
        // default scratch reservation, so the default envelope must refuse that read.
        assert!(INDEX_WRITE_BUFFER_BYTES as u64 <= DEFAULT_SCRATCH_PER_FLUSH_BYTES);
        assert!(MAX_DV_BLOB_BYTES as u64 > DEFAULT_SCRATCH_PER_FLUSH_BYTES);
        let fit = Budget::from_limits(limits(1, 1, DEFAULT_SCRATCH_PER_FLUSH_BYTES, DEFAULT_SCRATCH_PER_FLUSH_BYTES, 1, 1, 1, 1));
        let held = fit.reserve_scratch(INDEX_WRITE_BUFFER_BYTES as u64).unwrap();
        assert_eq!(fit.flush_used(), DEFAULT_SCRATCH_PER_FLUSH_BYTES);
        drop(held);
        assert!(fit.is_idle());

        let dv = Budget::from_limits(limits(1, 1, DEFAULT_SCRATCH_PER_FLUSH_BYTES, DEFAULT_SCRATCH_PER_FLUSH_BYTES, 1, 1, 1, 1));
        let err = dv.reserve_scratch(MAX_DV_BLOB_BYTES as u64).unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::WorkingSetTooLarge));
        assert!(dv.is_idle());
    }

    #[test]
    fn chunked_decode_distinguishes_oversize_from_overload() {
        let budget = Budget::from_limits(limits(100, 100, 50, 50, 2, 1, 80, 100));
        let mut body = budget.begin_decode(None).unwrap();
        body.push(40).unwrap();
        body.push(10).unwrap();
        assert_eq!(body.bytes(), 50);
        let err = body.push(40).unwrap_err();
        assert_eq!(
            admit_code(&err),
            Some(AdmitCode::RequestTooLarge),
            "50+40 exceeds max_json 80 and would not fit idle"
        );
        assert_eq!(body.bytes(), 50);
        assert_eq!(budget.decode_used(), 50);

        let other = budget.begin_decode(Some(50)).unwrap();
        let err = body.push(10).unwrap_err();
        assert_eq!(
            admit_code(&err),
            Some(AdmitCode::BufferFull),
            "60 fits the idle pool of 100 but not beside the other hold"
        );
        assert_eq!(body.bytes(), 50);
        drop(other);
        body.push(10).unwrap();
        assert_eq!(body.bytes(), 60);
        drop(body);
        assert!(budget.is_idle());
    }

    #[test]
    fn declared_oversize_does_not_take_a_decoder() {
        let budget = Budget::from_limits(limits(100, 100, 50, 50, 1, 1, 100, 100));
        let err = budget.begin_decode(Some(101)).unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::RequestTooLarge));
        assert_eq!(budget.decoders(), 0);
        assert!(budget.is_idle());

        let held = budget.begin_decode(Some(80)).unwrap();
        let err = budget.begin_decode(Some(30)).unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::BufferFull));
        assert_eq!(budget.decoders(), 1);
        drop(held);
        assert!(budget.is_idle());
    }

    #[test]
    fn transfer_keeps_decode_when_retained_is_full() {
        let budget = Budget::from_limits(limits(100, 30, 50, 50, 2, 1, 100, 30));
        let parked = budget.charge_retained("ns.orders", 30).unwrap();
        let mut incoming = budget.begin_decode(Some(10)).unwrap();
        let err = incoming.transfer_retained("ns.orders").unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::BufferFull));
        assert_eq!(incoming.bytes(), 10);
        assert_eq!(budget.decode_used(), 10);
        assert_eq!(budget.retained_used(), 30);
        drop(incoming);
        drop(parked);
        assert!(budget.is_idle());

        let mut incoming = budget.begin_decode(Some(12)).unwrap();
        let kept = incoming.transfer_retained("ns.orders").unwrap();
        assert_eq!(incoming.bytes(), 0);
        assert_eq!(budget.decode_used(), 0);
        assert_eq!(budget.decoders(), 0);
        assert_eq!(budget.retained_used(), 12);
        drop(incoming);
        drop(kept);
        assert!(budget.is_idle());
    }

    #[test]
    fn scratch_reservation_is_all_or_nothing() {
        let budget = Budget::from_limits(limits(10, 10, 80, 40, 1, 4, 10, 10));
        assert_eq!(budget.flush_slots(), 2, "min(4 workers, 80/40)");
        let first = budget.reserve_scratch(1).unwrap();
        let second = budget.reserve_scratch(40).unwrap();
        assert_eq!(budget.flush_used(), 80);
        let err = budget.reserve_scratch(0).unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::BufferFull));
        assert_eq!(budget.flush_used(), 80, "a refused worker must not hold a partial allowance");
        drop(first);
        let err = budget.reserve_scratch(41).unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::WorkingSetTooLarge));
        assert_eq!(budget.flush_used(), 40);
        drop(second);
        assert!(budget.is_idle());
        assert_eq!(budget.scratch_high_water(), 80, "releasing a permit must not forget the owned high water");
    }

    #[test]
    fn dropped_permits_restore_every_pool() {
        let budget = Budget::from_limits(limits(100, 100, 40, 40, 2, 1, 100, 50));
        let decode = budget.begin_decode(None).unwrap();
        let retained = budget.charge_retained("ns.orders", 20).unwrap();
        let scratch = budget.reserve_scratch(5).unwrap();
        drop(decode);
        drop(retained);
        drop(scratch);
        assert!(budget.is_idle());
    }

    #[test]
    fn plan_without_a_ring_does_not_build_a_ledger() {
        let physical = RingPhysical {
            window_ms: 20,
            bucket_max_rows: 10,
            bucket_max_bytes: 10,
            bucket_max_requests: 10,
            ring_depth: 1,
            bucket_max_tables: 1,
        };
        let table = ResolvedTableIngest {
            route: IngestRoute::Legacy,
            ring: None,
            on_duplicate: OnDuplicate::RejectRequest,
            buffer_modes: vec![WriteMode::Append],
            table_max_retained_bytes: 25,
            physical,
        };
        let mut tables = BTreeMap::new();
        tables.insert("ns.orders".into(), table);
        let idle = IngestPlan {
            pools: None,
            tables: tables.clone(),
            rings: BTreeMap::new(),
        };
        assert!(Budget::from_plan(&idle, 100).is_none());
        let enabled = IngestPlan {
            pools: Some(IngestPools {
                decode_pool_bytes: 200,
                retained_pool_bytes: 200,
                flush_pool_bytes: 80,
                scratch_per_flush_bytes: 40,
                max_decoders: 3,
                max_concurrent_flushes: 4,
                flush_timeout_ms: 1,
                drain_timeout_ms: 1,
            }),
            tables,
            rings: BTreeMap::new(),
        };
        let budget = Budget::from_plan(&enabled, 90).unwrap();
        assert_eq!(budget.flush_slots(), 2);
        assert!(budget.charge_retained("ns.orders", 25).is_ok());
        assert_eq!(
            admit_code(&budget.charge_retained("ns.orders", 26).unwrap_err()),
            Some(AdmitCode::RequestTooLarge)
        );
    }
}
