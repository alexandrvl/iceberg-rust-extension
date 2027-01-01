//! Synchronous admission ring.
//!
//! One ring has a fixed number of slot descriptors. `admit_rows` either publishes a request
//! into a slot or refuses it. It never blocks, never calls the catalog, and never splits a
//! request. Duplicate-key resolution is not done here: callers run that before admission and
//! pass the rows that should be published.
//!
//! Slot states are `free → open → sealed → draining → free`. A slot returns to free only
//! after every destination entry has finished. An excluded mode seals the open tail, then
//! occupies its own immediately sealed slot.

use std::collections::BTreeMap;

use iceberg::Result;
use iceberg::spec::PrimitiveType;

use super::RingPhysical;
use super::budget::{AdmitCode, Budget, RetainedPermit, refuse};
use super::resolve::{KeyBatch, Row, push_error};
use crate::mutate::WriteMode;
use crate::server::config::OnDuplicate;

/// Result of releasing one destination. `sealed_deadline` is set when this completion
/// removed the last hold on the open tail and that tail's deadline had already passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FinishOutcome {
    pub released: bool,
    pub sealed_deadline: bool,
}

impl FinishOutcome {
    fn ignored() -> Self {
        Self {
            released: false,
            sealed_deadline: false,
        }
    }
}

/// Identity checked so two requests for one table share a batch only when they still
/// describe the same table metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableBinding {
    pub uuid: u128,
    pub schema_id: i32,
    pub spec_id: i32,
    pub pk_field_id: Option<i32>,
    pub pk_type: Option<PrimitiveType>,
}

/// A request that has already passed auth, decode, and intrinsic validation.
#[derive(Debug, Clone)]
pub(crate) struct AdmitRequest {
    pub table: String,
    pub mode: WriteMode,
    /// False for a mode excluded from `buffer_modes`: a sealed singleton, not a follower.
    pub groupable: bool,
    pub binding: TableBinding,
    pub policy: OnDuplicate,
    pub rows: u64,
    pub bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SlotState {
    Free,
    Open,
    Sealed,
    Draining,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SealReason {
    Deadline,
    Rows,
    Bytes,
    Requests,
    Tables,
    Incompatible,
    Excluded,
}

impl SealReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Deadline => "deadline",
            Self::Rows => "rows",
            Self::Bytes => "bytes",
            Self::Requests => "requests",
            Self::Tables => "tables",
            Self::Incompatible => "incompatible",
            Self::Excluded => "excluded",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Seal {
    pub slot: usize,
    pub generation: u64,
    pub reason: SealReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AdmitOutcome {
    /// Zero rows and zero bytes. The ring is unchanged.
    Empty,
    Admitted {
        slot: usize,
        generation: u64,
        sequence: u64,
        sealed: bool,
        seal_reason: Option<SealReason>,
        /// Open tail closed so this request could take another slot.
        sealed_previous: Option<Seal>,
        /// Rows from this request that won, and rows it superseded. They sum to its input count.
        applied: u64,
        superseded: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EntryView {
    pub mode: WriteMode,
    pub policy: OnDuplicate,
    pub binding: TableBinding,
    pub rows: u64,
    pub bytes: u64,
    pub sequences: Vec<u64>,
    pub finished: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReadyBatch {
    pub ring_key: String,
    pub slot: usize,
    pub generation: u64,
    pub table: String,
    pub seal_order: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct FlushJob {
    pub table: String,
    pub slot: usize,
    pub generation: u64,
    pub mode: WriteMode,
    pub uuid: u128,
    pub schema_id: i32,
    pub spec_id: i32,
    pub pk_field_id: Option<i32>,
    pub pk_type: Option<PrimitiveType>,
    pub winners: Vec<Row>,
    /// Final `(admission_sequence, applied, superseded)` for each member at flush time.
    pub member_counts: Vec<(u64, u64, u64)>,
}

pub(crate) struct SlotView {
    #[cfg_attr(not(test), allow(dead_code))]
    pub state: SlotState,
    #[cfg_attr(not(test), allow(dead_code))]
    pub generation: u64,
    pub deadline_ms: u64,
    #[cfg_attr(not(test), allow(dead_code))]
    pub rows: u64,
    #[cfg_attr(not(test), allow(dead_code))]
    pub requests: u64,
    #[cfg_attr(not(test), allow(dead_code))]
    pub seal: Option<SealReason>,
    #[cfg_attr(not(test), allow(dead_code))]
    pub tables: BTreeMap<String, EntryView>,
}

struct Member {
    sequence: u64,
    rows: u64,
    bytes: u64,
    payload: Vec<Row>,
}

struct Entry {
    mode: WriteMode,
    policy: OnDuplicate,
    binding: TableBinding,
    members: Vec<Member>,
    credits: Vec<RetainedPermit>,
    keys: KeyBatch,
    finished: bool,
    flushing: bool,
}

struct Slot {
    state: SlotState,
    generation: u64,
    deadline_ms: u64,
    rows: u64,
    bytes: u64,
    requests: u64,
    seal: Option<SealReason>,
    seal_order: u64,
    entries: BTreeMap<String, Entry>,
}

impl Slot {
    fn fresh() -> Self {
        Self {
            state: SlotState::Free,
            generation: 0,
            deadline_ms: 0,
            rows: 0,
            bytes: 0,
            requests: 0,
            seal: None,
            seal_order: 0,
            entries: BTreeMap::new(),
        }
    }
}

struct Place {
    index: usize,
    now: u64,
    force_seal: bool,
    activate: bool,
    sealed_previous: Option<Seal>,
    payload: Vec<Row>,
    keys: Option<KeyBatch>,
}

impl Place {
    fn join(index: usize, sealed_previous: Option<Seal>) -> Self {
        Self {
            index,
            now: 0,
            force_seal: false,
            activate: false,
            sealed_previous,
            payload: Vec::new(),
            keys: None,
        }
    }

    fn open(index: usize, now: u64, force_seal: bool, sealed_previous: Option<Seal>) -> Self {
        Self {
            index,
            now,
            force_seal,
            activate: true,
            sealed_previous,
            payload: Vec::new(),
            keys: None,
        }
    }

    fn with_resolution(mut self, payload: Vec<Row>, keys: Option<KeyBatch>) -> Self {
        self.payload = payload;
        self.keys = keys;
        self
    }
}

pub(crate) struct IngestRing {
    physical: RingPhysical,
    slots: Vec<Slot>,
    next_sequence: u64,
    next_seal: u64,
}

impl IngestRing {
    pub(crate) fn new(physical: RingPhysical) -> Result<Self> {
        let depth = usize::try_from(physical.ring_depth).map_err(|_| crate::error::invalid("ring_depth does not fit this process"))?;
        let mut slots = Vec::with_capacity(depth);
        slots.resize_with(depth, Slot::fresh);
        Ok(Self {
            physical,
            slots,
            next_sequence: 1,
            next_seal: 1,
        })
    }

    pub(crate) fn view(&self, slot: usize) -> Option<SlotView> {
        let slot = self.slots.get(slot)?;
        let tables = slot
            .entries
            .iter()
            .map(|(table, entry)| {
                (
                    table.clone(),
                    EntryView {
                        mode: entry.mode,
                        policy: entry.policy,
                        binding: entry.binding.clone(),
                        rows: entry.members.iter().map(|member| member.rows).sum(),
                        bytes: entry.members.iter().map(|member| member.bytes).sum(),
                        sequences: entry.members.iter().map(|member| member.sequence).collect(),
                        finished: entry.finished,
                    },
                )
            })
            .collect();
        Some(SlotView {
            state: slot.state,
            generation: slot.generation,
            deadline_ms: slot.deadline_ms,
            rows: slot.rows,
            requests: slot.requests,
            seal: slot.seal,
            tables,
        })
    }

    /// Publish `req` at monotonic `now`, or refuse it.
    ///
    /// A groupable request larger than an empty bucket is `request_too_large` and does not
    /// seal anything. Closing a tail that cannot take the next request still happens when
    /// the new request then gets `buffer_full`.
    #[cfg(test)]
    pub(crate) fn admit(&mut self, budget: &Budget, now: u64, req: &AdmitRequest) -> Result<AdmitOutcome> {
        self.admit_placing(budget, now, req, Vec::new(), None)
    }

    fn admit_placing(&mut self, budget: &Budget, now: u64, req: &AdmitRequest, payload: Vec<Row>, keys: Option<KeyBatch>) -> Result<AdmitOutcome> {
        if req.rows == 0 && req.bytes == 0 {
            return Ok(AdmitOutcome::Empty);
        }
        if req.groupable && self.exceeds_empty(req) {
            return Err(refuse(AdmitCode::RequestTooLarge, "request exceeds an empty bucket"));
        }
        budget.retained_fits_idle(&req.table, req.bytes)?;

        let mut sealed_previous = None;
        if let Some(open) = self.open_index() {
            if let Some(reason) = self.cannot_join(open, now, req) {
                let generation = self.slots[open].generation;
                self.seal(open, reason);
                sealed_previous = Some(Seal {
                    slot: open,
                    generation,
                    reason,
                });
            } else {
                return self.publish(budget, req, Place::join(open, sealed_previous).with_resolution(payload, keys));
            }
        }

        let Some(free) = self.free_index() else {
            return Err(refuse(AdmitCode::BufferFull, "ring slots"));
        };
        // Charge inside publish, before the slot leaves Free, so a refused credit cannot leave an empty slot.
        self.publish(
            budget,
            req,
            Place::open(free, now, !req.groupable, sealed_previous).with_resolution(payload, keys),
        )
    }

    /// Like [`Self::admit`], after applying `on_duplicate` to `rows` for a groupable merge.
    /// Appends and excluded modes keep every row. A rejected merge does not publish and does
    /// not seal the open tail.
    pub(crate) fn admit_rows(&mut self, budget: &Budget, now: u64, req: &AdmitRequest, rows: &[Row]) -> Result<AdmitOutcome> {
        if req.rows == 0 && req.bytes == 0 {
            return Ok(AdmitOutcome::Empty);
        }
        let merge = req.groupable && req.mode != WriteMode::Append;
        if !merge {
            return self.admit_placing(budget, now, req, rows.to_vec(), None);
        }
        if let Some(open) = self.open_index()
            && self.cannot_join(open, now, req).is_none()
        {
            let mut batch = self.slots[open]
                .entries
                .get(&req.table)
                .map(|entry| entry.keys.clone())
                .unwrap_or_else(|| KeyBatch::new(req.policy));
            batch.push(rows).map_err(|reject| push_error(rows, reject))?;
            return self.publish(budget, req, Place::join(open, None).with_resolution(Vec::new(), Some(batch)));
        }
        let mut batch = KeyBatch::new(req.policy);
        batch.push(rows).map_err(|reject| push_error(rows, reject))?;
        self.admit_placing(budget, now, req, Vec::new(), Some(batch))
    }

    /// Seal the open window if this callback still names it and `now` is at or past the deadline.
    ///
    /// The deadline waits while every table in the slot still has an older sealed or draining
    /// batch. Arrivals keep joining that tail. The hub arms this callback once, so the skipped
    /// seal is not retried here; [`Self::finish`] seals the tail when the hold lifts.
    pub(crate) fn on_timer(&mut self, slot: usize, generation: u64, now: u64) -> bool {
        let (open, due) = match self.slots.get(slot) {
            Some(slot_state) => (
                slot_state.state == SlotState::Open && slot_state.generation == generation,
                now >= slot_state.deadline_ms,
            ),
            None => return false,
        };
        if !open || !due || self.deadline_held(slot) {
            return false;
        }
        self.seal(slot, SealReason::Deadline)
    }

    /// Release one destination's retained credits. A stale generation is ignored.
    /// The slot becomes free only after every destination has finished.
    ///
    /// When this release leaves the open tail past its deadline and no longer held, that tail
    /// is sealed before return so the scheduler can enqueue it without another timer tick.
    pub(crate) fn finish(&mut self, slot: usize, generation: u64, table: &str, now: u64) -> FinishOutcome {
        {
            let Some(slot_state) = self.slots.get_mut(slot) else {
                return FinishOutcome::ignored();
            };
            if slot_state.generation != generation || !matches!(slot_state.state, SlotState::Sealed | SlotState::Draining) {
                return FinishOutcome::ignored();
            }
            let Some(entry) = slot_state.entries.get_mut(table) else {
                return FinishOutcome::ignored();
            };
            if entry.finished {
                return FinishOutcome::ignored();
            }
            entry.finished = true;
            entry.credits.clear();
            entry.members.clear();
            entry.keys = KeyBatch::new(entry.policy);
            let all_done = slot_state.entries.values().all(|entry| entry.finished);
            if all_done {
                let generation = slot_state.generation;
                *slot_state = Slot::fresh();
                slot_state.generation = generation;
            } else {
                slot_state.state = SlotState::Draining;
            }
        }
        FinishOutcome {
            released: true,
            sealed_deadline: self.seal_open_tail_past_deadline(now),
        }
    }

    fn exceeds_empty(&self, req: &AdmitRequest) -> bool {
        let caps = &self.physical;
        req.rows > caps.bucket_max_rows || req.bytes > caps.bucket_max_bytes || caps.bucket_max_requests == 0 || 1 > caps.bucket_max_requests
    }

    fn cannot_join(&self, index: usize, now: u64, req: &AdmitRequest) -> Option<SealReason> {
        let deadline_ms = self.slots[index].deadline_ms;
        if now >= deadline_ms && !self.deadline_held(index) {
            return Some(SealReason::Deadline);
        }
        let slot = &self.slots[index];
        if !req.groupable {
            return Some(SealReason::Excluded);
        }
        if let Some(entry) = slot.entries.get(&req.table) {
            if entry.finished || entry.mode != req.mode || entry.policy != req.policy || entry.binding != req.binding {
                return Some(SealReason::Incompatible);
            }
        } else if slot.entries.len() as u64 >= self.physical.bucket_max_tables {
            return Some(SealReason::Tables);
        }
        if slot.rows.saturating_add(req.rows) > self.physical.bucket_max_rows {
            return Some(SealReason::Rows);
        }
        if slot.bytes.saturating_add(req.bytes) > self.physical.bucket_max_bytes {
            return Some(SealReason::Bytes);
        }
        if slot.requests.saturating_add(1) > self.physical.bucket_max_requests {
            return Some(SealReason::Requests);
        }
        None
    }

    fn publish(&mut self, budget: &Budget, req: &AdmitRequest, place: Place) -> Result<AdmitOutcome> {
        let Place {
            index,
            now,
            force_seal,
            sealed_previous,
            activate,
            payload,
            keys,
        } = place;
        let credit = budget.charge_retained(&req.table, req.bytes)?;
        if activate {
            self.activate(index, now);
        }
        let sequence = self.next_sequence;
        self.next_sequence = self.next_sequence.saturating_add(1);
        {
            let slot = &mut self.slots[index];
            slot.rows = slot.rows.saturating_add(req.rows);
            slot.bytes = slot.bytes.saturating_add(req.bytes);
            slot.requests = slot.requests.saturating_add(1);
            let entry = slot.entries.entry(req.table.clone()).or_insert_with(|| Entry {
                mode: req.mode,
                policy: req.policy,
                binding: req.binding.clone(),
                members: Vec::new(),
                credits: Vec::new(),
                keys: KeyBatch::new(req.policy),
                finished: false,
                flushing: false,
            });
            if let Some(keys) = keys {
                entry.keys = keys;
            }
            entry.members.push(Member {
                sequence,
                rows: req.rows,
                bytes: req.bytes,
                payload,
            });
            entry.credits.push(credit);
        }
        let (applied, superseded) = self.slots[index]
            .entries
            .get(&req.table)
            .and_then(|entry| entry.keys.last_stats())
            .map(|stats| (stats.applied, stats.superseded))
            .unwrap_or((req.rows, 0));
        let seal_reason = if force_seal {
            self.seal(index, SealReason::Excluded);
            Some(SealReason::Excluded)
        } else if let Some(reason) = self.exact_reason(index) {
            self.seal(index, reason);
            Some(reason)
        } else {
            None
        };
        let generation = self.slots[index].generation;
        Ok(AdmitOutcome::Admitted {
            slot: index,
            generation,
            sequence,
            sealed: seal_reason.is_some(),
            seal_reason,
            sealed_previous,
            applied,
            superseded,
        })
    }

    fn exact_reason(&self, index: usize) -> Option<SealReason> {
        let slot = &self.slots[index];
        let caps = &self.physical;
        if slot.requests >= caps.bucket_max_requests {
            Some(SealReason::Requests)
        } else if slot.rows >= caps.bucket_max_rows {
            Some(SealReason::Rows)
        } else if slot.bytes >= caps.bucket_max_bytes {
            Some(SealReason::Bytes)
        } else {
            None
        }
    }

    fn activate(&mut self, index: usize, now: u64) {
        let window = self.physical.window_ms;
        let slot = &mut self.slots[index];
        debug_assert_eq!(slot.state, SlotState::Free);
        slot.generation = slot.generation.wrapping_add(1);
        slot.state = SlotState::Open;
        slot.deadline_ms = now.saturating_add(window);
        slot.rows = 0;
        slot.bytes = 0;
        slot.requests = 0;
        slot.seal = None;
        slot.seal_order = 0;
        slot.entries.clear();
    }

    fn seal(&mut self, index: usize, reason: SealReason) -> bool {
        let order = self.next_seal;
        let sealed = {
            let slot = &mut self.slots[index];
            if slot.state != SlotState::Open {
                false
            } else {
                slot.state = SlotState::Sealed;
                slot.seal = Some(reason);
                slot.seal_order = order;
                true
            }
        };
        if sealed {
            self.next_seal = order.saturating_add(1);
        }
        sealed
    }

    pub(crate) fn ready_batches(&self) -> Vec<ReadyBatch> {
        let mut out = Vec::new();
        for (index, slot) in self.slots.iter().enumerate() {
            if !matches!(slot.state, SlotState::Sealed | SlotState::Draining) {
                continue;
            }
            for (table, entry) in &slot.entries {
                if entry.finished || entry.flushing {
                    continue;
                }
                out.push(ReadyBatch {
                    ring_key: String::new(),
                    slot: index,
                    generation: slot.generation,
                    table: table.clone(),
                    seal_order: slot.seal_order,
                });
            }
        }
        out
    }

    /// Take the rows to write and mark the entry flushing. A second call is `None`.
    pub(crate) fn begin_flush(&mut self, slot: usize, generation: u64, table: &str) -> Option<FlushJob> {
        let slot_state = self.slots.get_mut(slot)?;
        if slot_state.generation != generation || !matches!(slot_state.state, SlotState::Sealed | SlotState::Draining) {
            return None;
        }
        let entry = slot_state.entries.get_mut(table)?;
        if entry.finished || entry.flushing {
            return None;
        }
        entry.flushing = true;
        let member_counts = if entry.keys.has_requests() {
            entry
                .members
                .iter()
                .enumerate()
                .map(|(index, member)| {
                    let stats = entry.keys.stats(index).unwrap_or(super::resolve::RequestStats {
                        applied: 0,
                        superseded: member.rows,
                    });
                    (member.sequence, stats.applied, stats.superseded)
                })
                .collect()
        } else {
            entry.members.iter().map(|member| (member.sequence, member.rows, 0)).collect()
        };
        let winners = if entry.keys.has_requests() {
            let winners = entry.keys.winners();
            // Payload is no longer needed after winners are selected; drop it with the credits on finish.
            entry.members.iter_mut().for_each(|member| member.payload.clear());
            winners
        } else {
            entry.members.drain(..).flat_map(|member| member.payload).collect()
        };
        Some(FlushJob {
            table: table.to_string(),
            slot,
            generation,
            mode: entry.mode,
            uuid: entry.binding.uuid,
            schema_id: entry.binding.schema_id,
            spec_id: entry.binding.spec_id,
            pk_field_id: entry.binding.pk_field_id,
            pk_type: entry.binding.pk_type.clone(),
            winners,
            member_counts,
        })
    }

    /// True when every table in this open slot still has an older sealed or draining batch.
    ///
    /// Any sealed or draining slot is older than the single open tail: a new slot opens only
    /// after that tail seals. An empty slot is not held, so an idle deadline still fires.
    fn deadline_held(&self, open_index: usize) -> bool {
        let Some(slot) = self.slots.get(open_index) else {
            return false;
        };
        if slot.entries.is_empty() {
            return false;
        }
        let tables: Vec<String> = slot.entries.keys().cloned().collect();
        tables.iter().all(|table| self.has_older_batch(table, open_index))
    }

    fn has_older_batch(&self, table: &str, open_index: usize) -> bool {
        self.slots.iter().enumerate().any(|(index, slot)| {
            index != open_index && matches!(slot.state, SlotState::Sealed | SlotState::Draining) && slot.entries.get(table).is_some_and(|entry| !entry.finished)
        })
    }

    fn seal_open_tail_past_deadline(&mut self, now: u64) -> bool {
        let Some(open) = self.open_index() else {
            return false;
        };
        let deadline_ms = self.slots[open].deadline_ms;
        if now < deadline_ms || self.deadline_held(open) {
            return false;
        }
        self.seal(open, SealReason::Deadline)
    }

    fn open_index(&self) -> Option<usize> {
        self.slots.iter().position(|slot| slot.state == SlotState::Open)
    }

    fn free_index(&self) -> Option<usize> {
        self.slots.iter().position(|slot| slot.state == SlotState::Free)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::ingest::budget::{AdmitCode, Budget, BudgetLimits, admit_code};
    use crate::server::ingest::resolve::{Key, Row, Scalar};
    use crate::server::ingest::{ManualClock, RingPhysical};
    use std::collections::BTreeMap;

    fn physical(rows: u64, bytes: u64, requests: u64, depth: u64, tables: u64, window: u64) -> RingPhysical {
        RingPhysical {
            window_ms: window,
            bucket_max_rows: rows,
            bucket_max_bytes: bytes,
            bucket_max_requests: requests,
            ring_depth: depth,
            bucket_max_tables: tables,
        }
    }

    fn binding() -> TableBinding {
        TableBinding {
            uuid: 7,
            schema_id: 1,
            spec_id: 0,
            pk_field_id: Some(1),
            pk_type: Some(PrimitiveType::Long),
        }
    }

    fn req(table: &str, rows: u64, bytes: u64, groupable: bool, mode: WriteMode) -> AdmitRequest {
        AdmitRequest {
            table: table.into(),
            mode,
            groupable,
            binding: binding(),
            policy: OnDuplicate::RejectRequest,
            rows,
            bytes,
        }
    }

    fn budget(tables: &[(&str, u64)], retained: u64) -> Budget {
        let mut table_retained = BTreeMap::new();
        for (table, limit) in tables {
            table_retained.insert((*table).to_string(), *limit);
        }
        Budget::from_limits(BudgetLimits {
            decode_pool_bytes: 1_000,
            max_decoders: 4,
            retained_pool_bytes: retained,
            flush_pool_bytes: 100,
            scratch_per_flush_bytes: 50,
            max_concurrent_flushes: 2,
            max_json_bytes: 1_000,
            table_retained,
        })
    }

    #[test]
    fn flush_job_keeps_the_admitted_binding() {
        let budget = budget(&[("ns.meter", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(1, 10, 10, 1, 1, 1_000)).unwrap();
        let mut request = req("ns.meter", 1, 1, true, WriteMode::MergeOnRead);
        request.binding.uuid = 99;
        request.binding.schema_id = 4;
        request.binding.spec_id = 2;
        request.binding.pk_field_id = Some(7);
        request.binding.pk_type = Some(PrimitiveType::String);
        ring.admit(&budget, 0, &request).unwrap();
        let job = ring.begin_flush(0, 1, "ns.meter").unwrap();
        assert_eq!(job.uuid, 99);
        assert_eq!(job.schema_id, 4);
        assert_eq!(job.spec_id, 2);
        assert_eq!(job.pk_field_id, Some(7));
        assert_eq!(job.pk_type, Some(PrimitiveType::String));
    }

    fn admitted(outcome: &AdmitOutcome) -> (usize, u64, bool) {
        match outcome {
            AdmitOutcome::Admitted { slot, generation, sealed, .. } => (*slot, *generation, *sealed),
            AdmitOutcome::Empty => panic!("expected an admission"),
        }
    }

    #[test]
    fn deadline_is_fixed_at_first_admission() {
        let mut clock = ManualClock::new();
        clock.advance_to(100).unwrap();
        let budget = budget(&[("ns.meter", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(50, 1_000, 50, 2, 8, 20)).unwrap();
        for _ in 0..5 {
            assert!(!ring.on_timer(0, 1, clock.now_ms()));
            assert_eq!(ring.view(0).unwrap().state, SlotState::Free);
        }
        ring.admit(&budget, clock.now_ms(), &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert_eq!(ring.view(0).unwrap().deadline_ms, 120);
        clock.advance_to(119).unwrap();
        ring.admit(&budget, clock.now_ms(), &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert_eq!(ring.view(0).unwrap().deadline_ms, 120, "a later arrival must not slide the deadline");
        assert_eq!(ring.view(0).unwrap().requests, 2);
        assert!(!ring.on_timer(0, 1, 119));
        clock.advance_to(120).unwrap();
        assert!(ring.on_timer(0, 1, 120));
        assert!(!ring.on_timer(0, 1, 120), "a second callback must not seal again");
        let late = ring.admit(&budget, 120, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        let (slot, generation, _) = admitted(&late);
        assert_eq!((slot, generation), (1, 1));
        assert_eq!(ring.view(1).unwrap().requests, 1);
        assert_eq!(ring.view(0).unwrap().requests, 2);
    }

    #[test]
    fn idle_table_still_seals_on_the_deadline() {
        let budget = budget(&[("ns.meter", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(50, 1_000, 50, 2, 4, 20)).unwrap();
        ring.admit(&budget, 100, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(!ring.on_timer(0, 1, 119));
        assert_eq!(ring.view(0).unwrap().state, SlotState::Open);
        assert!(ring.on_timer(0, 1, 120));
        assert_eq!(ring.view(0).unwrap().seal, Some(SealReason::Deadline));
        assert!(ring.ready_batches().iter().any(|batch| batch.slot == 0 && batch.table == "ns.meter"));
    }

    #[test]
    fn deadline_stays_open_while_every_table_has_an_older_batch() {
        let budget = budget(&[("ns.meter", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(50, 1_000, 50, 3, 4, 20)).unwrap();
        ring.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(ring.on_timer(0, 1, 20));
        assert_eq!(ring.view(0).unwrap().state, SlotState::Sealed);

        ring.admit(&budget, 25, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert_eq!(ring.view(1).unwrap().state, SlotState::Open);
        assert_eq!(ring.view(1).unwrap().deadline_ms, 45);
        assert!(!ring.on_timer(1, 1, 45), "a held deadline must not seal");
        assert!(!ring.on_timer(1, 1, 45), "the single timer callback must not seal on a retry");
        let joined = ring.admit(&budget, 50, &req("ns.meter", 2, 2, true, WriteMode::Append)).unwrap();
        let (slot, _, sealed) = admitted(&joined);
        assert_eq!(slot, 1);
        assert!(!sealed);
        assert_eq!(ring.view(1).unwrap().state, SlotState::Open);
        assert_eq!(ring.view(1).unwrap().requests, 2);
        assert_eq!(ring.view(0).unwrap().requests, 1, "a sealed slot does not take a later request");
    }

    #[test]
    fn row_byte_and_request_caps_still_seal_while_a_flush_is_outstanding() {
        let budget = budget(&[("ns.meter", 1_000)], 1_000);

        let mut rows = IngestRing::new(physical(3, 1_000, 10, 3, 4, 20)).unwrap();
        rows.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(rows.on_timer(0, 1, 20));
        rows.admit(&budget, 30, &req("ns.meter", 2, 2, true, WriteMode::Append)).unwrap();
        assert!(!rows.on_timer(1, 1, 50));
        let rotated = rows.admit(&budget, 60, &req("ns.meter", 2, 2, true, WriteMode::Append)).unwrap();
        assert_eq!(admitted(&rotated).0, 2);
        assert_eq!(rows.view(1).unwrap().seal, Some(SealReason::Rows));
        assert_eq!(rows.view(1).unwrap().rows, 2);

        let mut bytes = IngestRing::new(physical(100, 10, 10, 3, 4, 20)).unwrap();
        bytes.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(bytes.on_timer(0, 1, 20));
        bytes.admit(&budget, 30, &req("ns.meter", 1, 6, true, WriteMode::Append)).unwrap();
        assert!(!bytes.on_timer(1, 1, 50));
        let rotated = bytes.admit(&budget, 60, &req("ns.meter", 1, 6, true, WriteMode::Append)).unwrap();
        assert_eq!(admitted(&rotated).0, 2);
        assert_eq!(bytes.view(1).unwrap().seal, Some(SealReason::Bytes));

        let mut requests = IngestRing::new(physical(100, 1_000, 2, 3, 4, 20)).unwrap();
        requests.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(requests.on_timer(0, 1, 20));
        requests.admit(&budget, 30, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(!requests.on_timer(1, 1, 50));
        let exact = requests.admit(&budget, 60, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(matches!(
            exact,
            AdmitOutcome::Admitted {
                slot: 1,
                sealed: true,
                seal_reason: Some(SealReason::Requests),
                ..
            }
        ));
        assert_eq!(requests.view(0).unwrap().requests, 1);
    }

    #[test]
    fn finish_seals_the_open_tail_when_its_deadline_has_passed() {
        let budget = budget(&[("ns.meter", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(50, 1_000, 50, 3, 4, 20)).unwrap();
        ring.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(ring.on_timer(0, 1, 20));
        ring.admit(&budget, 25, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        let early = ring.finish(0, 1, "ns.meter", 30);
        assert!(early.released);
        assert!(!early.sealed_deadline);
        assert_eq!(ring.view(1).unwrap().state, SlotState::Open);

        let mut ring = IngestRing::new(physical(50, 1_000, 50, 3, 4, 20)).unwrap();
        ring.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(ring.on_timer(0, 1, 20));
        ring.admit(&budget, 25, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(!ring.on_timer(1, 1, 50));
        ring.admit(&budget, 55, &req("ns.meter", 3, 3, true, WriteMode::Append)).unwrap();
        assert_eq!(ring.view(1).unwrap().requests, 2);
        let done = ring.finish(0, 1, "ns.meter", 55);
        assert!(done.released);
        assert!(done.sealed_deadline);
        let tail = ring.view(1).unwrap();
        assert_eq!(tail.state, SlotState::Sealed);
        assert_eq!(tail.seal, Some(SealReason::Deadline));
        assert_eq!(tail.requests, 2);
        assert!(!ring.on_timer(1, 1, 55), "a second timer tick is not what seals the tail");
        let ready = ring.ready_batches();
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].slot, 1);
        assert_eq!(ready[0].table, "ns.meter");
        let later = ring.admit(&budget, 55, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert_eq!(admitted(&later).0, 0);
        assert_eq!(ring.view(1).unwrap().requests, 2);
    }

    #[test]
    fn shared_slot_skips_the_deadline_only_when_every_table_has_an_older_batch() {
        let budget = budget(&[("ns.meter", 1_000), ("ns.alerts", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(50, 1_000, 50, 3, 4, 20)).unwrap();
        ring.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        ring.admit(&budget, 1, &req("ns.alerts", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(ring.on_timer(0, 1, 20));
        ring.admit(&budget, 30, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        ring.admit(&budget, 31, &req("ns.alerts", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(!ring.on_timer(1, 1, 50));
        let joined = ring.admit(&budget, 60, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert_eq!(admitted(&joined).0, 1);
        assert_eq!(ring.view(1).unwrap().state, SlotState::Open);
        assert_eq!(ring.view(1).unwrap().requests, 3);
        assert_eq!(ring.view(0).unwrap().requests, 2);
        let done = ring.finish(0, 1, "ns.meter", 60);
        assert!(done.released);
        assert!(done.sealed_deadline, "one table without an older batch lifts the hold");
        assert_eq!(ring.view(1).unwrap().seal, Some(SealReason::Deadline));
        assert_eq!(ring.view(0).unwrap().state, SlotState::Draining);

        let mut partial = IngestRing::new(physical(50, 1_000, 50, 3, 4, 20)).unwrap();
        partial.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(partial.on_timer(0, 1, 20));
        partial.admit(&budget, 30, &req("ns.alerts", 1, 1, true, WriteMode::Append)).unwrap();
        partial.admit(&budget, 31, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(partial.on_timer(1, 1, 50), "alerts has no older batch, so the deadline still seals");
        assert_eq!(partial.view(1).unwrap().seal, Some(SealReason::Deadline));
        assert_eq!(partial.view(0).unwrap().requests, 1);
        assert_eq!(partial.view(1).unwrap().requests, 2);
    }

    #[test]
    fn a_request_never_joins_a_sealed_slot() {
        let budget = budget(&[("ns.meter", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(50, 1_000, 50, 3, 4, 20)).unwrap();
        ring.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(ring.on_timer(0, 1, 20));
        let next = ring.admit(&budget, 21, &req("ns.meter", 4, 4, true, WriteMode::Append)).unwrap();
        assert_eq!(admitted(&next).0, 1);
        assert_eq!(ring.view(0).unwrap().state, SlotState::Sealed);
        assert_eq!(ring.view(0).unwrap().requests, 1);
        assert_eq!(ring.view(0).unwrap().rows, 1);
    }

    #[test]
    fn whole_request_rotates_or_is_rejected() {
        let budget = budget(&[("ns.meter", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(3, 30, 10, 2, 4, 1_000)).unwrap();
        for _ in 0..3 {
            ring.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        }
        let view = ring.view(0).unwrap();
        assert_eq!(view.state, SlotState::Sealed);
        assert_eq!(view.seal, Some(SealReason::Rows));
        assert_eq!(view.rows, 3);

        let mut ring = IngestRing::new(physical(3, 30, 10, 2, 4, 1_000)).unwrap();
        ring.admit(&budget, 0, &req("ns.meter", 2, 2, true, WriteMode::Append)).unwrap();
        let rotated = ring.admit(&budget, 0, &req("ns.meter", 2, 2, true, WriteMode::Append)).unwrap();
        let (slot, _, sealed) = admitted(&rotated);
        assert_eq!(slot, 1);
        assert!(!sealed);
        assert_eq!(ring.view(0).unwrap().seal, Some(SealReason::Rows));
        assert_eq!(ring.view(0).unwrap().rows, 2);
        assert_eq!(ring.view(1).unwrap().rows, 2);

        let err = ring.admit(&budget, 0, &req("ns.meter", 4, 1, true, WriteMode::Append)).unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::RequestTooLarge));
        assert_eq!(ring.view(0).unwrap().state, SlotState::Sealed);
        assert_eq!(ring.view(1).unwrap().state, SlotState::Open);
        assert_eq!(ring.view(1).unwrap().rows, 2, "an oversized request must not join or replace a slot");

        let mut bytes = IngestRing::new(physical(100, 10, 10, 2, 4, 1_000)).unwrap();
        bytes.admit(&budget, 0, &req("ns.meter", 1, 10, true, WriteMode::Append)).unwrap();
        assert_eq!(bytes.view(0).unwrap().seal, Some(SealReason::Bytes));
        let err = bytes.admit(&budget, 0, &req("ns.meter", 1, 11, true, WriteMode::Append)).unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::RequestTooLarge));

        let mut count = IngestRing::new(physical(100, 1_000, 2, 2, 4, 1_000)).unwrap();
        count.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        let second = count.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(matches!(
            second,
            AdmitOutcome::Admitted {
                sealed: true,
                seal_reason: Some(SealReason::Requests),
                ..
            }
        ));
        let third = count.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert_eq!(admitted(&third).0, 1);
    }

    #[test]
    fn depth_one_accepts_peers_until_a_new_slot_is_required() {
        let budget = budget(&[("ns.meter", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(10, 1_000, 10, 1, 4, 1_000)).unwrap();
        ring.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        ring.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert_eq!(ring.view(0).unwrap().state, SlotState::Open);
        assert!(ring.on_timer(0, 1, 1_000));
        let err = ring.admit(&budget, 1_000, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::BufferFull));
        assert_eq!(ring.view(0).unwrap().requests, 2);
        assert!(ring.finish(0, 1, "ns.meter", 1_000).released);
        assert_eq!(ring.view(0).unwrap().state, SlotState::Free);
        ring.admit(&budget, 1_000, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        assert_eq!(ring.view(0).unwrap().generation, 2);
    }

    #[test]
    fn excluded_singleton_and_incompatible_mode_seal_the_tail() {
        let budget = budget(&[("ns.meter", 1_000), ("ns.other", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(3, 1_000, 10, 2, 4, 1_000)).unwrap();
        ring.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        let excluded = ring.admit(&budget, 0, &req("ns.meter", 4, 1, false, WriteMode::MergeOnWrite)).unwrap();
        match excluded {
            AdmitOutcome::Admitted {
                slot,
                sealed,
                seal_reason,
                sealed_previous,
                ..
            } => {
                assert_eq!(slot, 1);
                assert!(sealed);
                assert_eq!(seal_reason, Some(SealReason::Excluded));
                assert_eq!(sealed_previous.unwrap().reason, SealReason::Excluded);
            }
            AdmitOutcome::Empty => panic!("excluded request was empty"),
        }
        assert_eq!(ring.view(0).unwrap().rows, 1);
        assert_eq!(ring.view(1).unwrap().rows, 4);
        assert_eq!(ring.view(1).unwrap().requests, 1);
        let follower = ring.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap_err();
        assert_eq!(admit_code(&follower), Some(AdmitCode::BufferFull));

        let mut ring = IngestRing::new(physical(10, 1_000, 10, 2, 4, 1_000)).unwrap();
        ring.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap();
        let switched = ring.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::MergeOnRead)).unwrap();
        assert_eq!(admitted(&switched).0, 1);
        assert_eq!(ring.view(0).unwrap().seal, Some(SealReason::Incompatible));
        assert_eq!(ring.view(0).unwrap().tables["ns.meter"].mode, WriteMode::Append);
        assert_eq!(ring.view(1).unwrap().tables["ns.meter"].mode, WriteMode::MergeOnRead);
    }

    #[test]
    fn shared_window_seals_once_and_finishes_per_table() {
        let budget = budget(&[("ns.meter", 1_000), ("ns.alerts", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(50, 1_000, 50, 1, 8, 20)).unwrap();
        let mut clock = ManualClock::new();
        clock.advance_to(100).unwrap();
        ring.admit(&budget, clock.now_ms(), &req("ns.meter", 1, 1, true, WriteMode::MergeOnRead))
            .unwrap();
        clock.advance_to(104).unwrap();
        ring.admit(&budget, clock.now_ms(), &req("ns.alerts", 1, 1, true, WriteMode::Append)).unwrap();
        clock.advance_to(111).unwrap();
        ring.admit(&budget, clock.now_ms(), &req("ns.meter", 1, 1, true, WriteMode::MergeOnRead))
            .unwrap();
        clock.advance_to(119).unwrap();
        ring.admit(&budget, clock.now_ms(), &req("ns.alerts", 1, 1, true, WriteMode::Append)).unwrap();
        assert_eq!(ring.view(0).unwrap().state, SlotState::Open);
        assert_eq!(ring.view(0).unwrap().requests, 4);
        clock.advance_to(120).unwrap();
        assert!(ring.on_timer(0, 1, 120));
        let view = ring.view(0).unwrap();
        assert_eq!(view.seal, Some(SealReason::Deadline));
        assert_eq!(view.tables["ns.meter"].rows, 2);
        assert_eq!(view.tables["ns.alerts"].rows, 2);
        assert_eq!(view.tables["ns.meter"].sequences, vec![1, 3]);
        assert_eq!(view.tables["ns.alerts"].sequences, vec![2, 4]);
        assert_eq!(budget.retained_used(), 4);

        let err = ring.admit(&budget, 120, &req("ns.meter", 1, 1, true, WriteMode::MergeOnRead)).unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::BufferFull));
        assert!(ring.finish(0, 1, "ns.meter", 120).released);
        assert_eq!(ring.view(0).unwrap().state, SlotState::Draining);
        assert_eq!(budget.retained_used(), 2, "meters credits drop while alerts stays");
        assert!(!ring.finish(0, 1, "ns.meter", 120).released);
        let err = ring.admit(&budget, 120, &req("ns.meter", 1, 1, true, WriteMode::MergeOnRead)).unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::BufferFull));
        assert!(ring.finish(0, 1, "ns.alerts", 120).released);
        assert_eq!(ring.view(0).unwrap().state, SlotState::Free);
        assert!(budget.is_idle());
        assert!(
            !ring.finish(0, 1, "ns.alerts", 120).released,
            "a stale completion must not release the next generation"
        );

        ring.admit(&budget, 120, &req("ns.meter", 1, 5, true, WriteMode::MergeOnRead)).unwrap();
        assert_eq!(ring.view(0).unwrap().generation, 2);
        assert!(!ring.finish(0, 1, "ns.meter", 120).released);
        assert!(!ring.on_timer(0, 1, 200));
        assert_eq!(budget.retained_used(), 5);
        assert!(ring.on_timer(0, 2, 140));
        assert!(ring.finish(0, 2, "ns.meter", 140).released);
        assert!(budget.is_idle());
    }

    #[test]
    fn depth_two_reuses_a_free_slot_while_the_other_is_pinned() {
        let budget = budget(&[("ns.a", 1_000), ("ns.b", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(10, 1_000, 10, 2, 4, 1_000)).unwrap();
        ring.admit(&budget, 0, &req("ns.b", 1, 1, false, WriteMode::Append)).unwrap();
        assert_eq!(ring.view(0).unwrap().state, SlotState::Sealed);
        ring.admit(&budget, 0, &req("ns.a", 1, 1, true, WriteMode::Append)).unwrap();
        assert!(ring.on_timer(1, 1, 1_000));
        assert!(ring.finish(1, 1, "ns.a", 1_000).released);
        ring.admit(&budget, 1_000, &req("ns.a", 1, 1, true, WriteMode::Append)).unwrap();
        assert_eq!(ring.view(1).unwrap().generation, 2);
        assert!(ring.on_timer(1, 2, 2_000));
        assert!(ring.finish(1, 2, "ns.a", 2_000).released);
        ring.admit(&budget, 2_000, &req("ns.a", 1, 1, true, WriteMode::Append)).unwrap();
        assert_eq!(ring.view(1).unwrap().generation, 3);
        assert_eq!(ring.view(0).unwrap().generation, 1);
        assert_eq!(ring.view(0).unwrap().tables["ns.b"].rows, 1);
    }

    fn keyed(id: i64, amount: &str) -> Row {
        Row {
            key: Some(Key::Long(id)),
            fields: vec![(1, Scalar::Long(id)), (2, Scalar::String(amount.into()))],
        }
    }

    #[test]
    fn rejected_duplicate_does_not_seal_or_publish() {
        let credits = budget(&[("ns.meter", 1_000)], 1_000);
        let mut ring = IngestRing::new(physical(4, 1_000, 10, 2, 2, 1_000)).unwrap();
        let first = req("ns.meter", 2, 2, true, WriteMode::MergeOnRead);
        ring.admit_rows(&credits, 0, &first, &[keyed(7, "a"), keyed(8, "x")]).unwrap();
        let err = ring
            .admit_rows(
                &credits,
                1,
                &req("ns.meter", 2, 2, true, WriteMode::MergeOnRead),
                &[keyed(7, "b"), keyed(9, "y")],
            )
            .unwrap_err();
        let text = err.to_string();
        assert!(text.contains("duplicate_key"), "{text}");
        assert!(text.contains("table_batch"), "{text}");
        assert_eq!(ring.view(0).unwrap().state, SlotState::Open);
        assert_eq!(ring.view(0).unwrap().requests, 1);
        assert_eq!(credits.retained_used(), 2);
        assert_eq!(ring.view(1).unwrap().state, SlotState::Free);
    }

    #[test]
    fn empty_input_does_not_open_a_slot() {
        let budget = budget(&[("ns.meter", 100)], 100);
        let mut ring = IngestRing::new(physical(3, 30, 3, 1, 1, 20)).unwrap();
        assert!(matches!(
            ring.admit(&budget, 0, &req("ns.meter", 0, 0, true, WriteMode::Append)).unwrap(),
            AdmitOutcome::Empty
        ));
        assert_eq!(ring.view(0).unwrap().state, SlotState::Free);
        assert!(budget.is_idle());
    }

    #[test]
    fn retained_overload_does_not_publish_and_a_full_tail_still_seals() {
        let budget = budget(&[("ns.meter", 5)], 5);
        let mut ring = IngestRing::new(physical(3, 100, 10, 2, 2, 1_000)).unwrap();
        ring.admit(&budget, 0, &req("ns.meter", 2, 2, true, WriteMode::Append)).unwrap();
        let err = ring.admit(&budget, 0, &req("ns.meter", 2, 4, true, WriteMode::Append)).unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::BufferFull));
        assert_eq!(ring.view(0).unwrap().state, SlotState::Sealed);
        assert_eq!(ring.view(0).unwrap().rows, 2);
        assert_eq!(ring.view(1).unwrap().state, SlotState::Free);
        assert_eq!(budget.retained_used(), 2);
        drop(ring);
        assert!(budget.is_idle());

        let mut open = IngestRing::new(physical(10, 100, 10, 1, 2, 1_000)).unwrap();
        open.admit(&budget, 0, &req("ns.meter", 1, 5, true, WriteMode::Append)).unwrap();
        let err = open.admit(&budget, 0, &req("ns.meter", 1, 1, true, WriteMode::Append)).unwrap_err();
        assert_eq!(admit_code(&err), Some(AdmitCode::BufferFull));
        assert_eq!(open.view(0).unwrap().state, SlotState::Open);
        assert_eq!(open.view(0).unwrap().requests, 1);
    }

    #[test]
    fn seeded_single_table_matches_a_list_of_buckets() {
        // Independent of IngestRing: one groupable table, row cap, fixed window, depth 2.
        let rows_cap = 5u64;
        let window = 10u64;
        let depth = 2usize;
        let budget = budget(&[("ns.meter", 10_000)], 10_000);
        let mut ring = IngestRing::new(physical(rows_cap, 10_000, 100, depth as u64, 4, window)).unwrap();
        let mut reference = RefRing::new(depth, window, rows_cap);
        let mut now = 0u64;
        let mut rng = 0x00C0_FFEEu64;
        for step in 0..200 {
            let roll = mix(&mut rng) % 10;
            if roll < 7 {
                let dt = mix(&mut rng) % 7;
                now = now.saturating_add(dt);
                let rows = 1 + mix(&mut rng) % 4;
                let outcome = ring.admit(&budget, now, &req("ns.meter", rows, rows, true, WriteMode::Append));
                reference.admit(now, rows);
                match (outcome, reference.last) {
                    (Ok(_), RefResult::Ok) => {}
                    (Err(err), RefResult::TooLarge) => assert_eq!(admit_code(&err), Some(AdmitCode::RequestTooLarge), "step {step}"),
                    (Err(err), RefResult::Full) => assert_eq!(admit_code(&err), Some(AdmitCode::BufferFull), "step {step}"),
                    (other, expected) => panic!("step {step} now={now} rows={rows}: ring={other:?} reference={expected:?}"),
                }
            } else if roll < 9 {
                let slot = (mix(&mut rng) as usize) % depth;
                let generation = ring.view(slot).unwrap().generation;
                let fired = ring.on_timer(slot, generation, now);
                let expected = reference.timer(slot, generation, now);
                assert_eq!(fired, expected, "step {step} timer slot {slot}");
            } else {
                let slot = (mix(&mut rng) as usize) % depth;
                let generation = ring.view(slot).unwrap().generation;
                let done = ring.finish(slot, generation, "ns.meter", now).released;
                let expected = reference.finish(slot, generation, now);
                assert_eq!(done, expected, "step {step} finish slot {slot}");
            }
            reference.assert_matches(&ring, step);
            assert!(budget.retained_used() <= 10_000);
        }
    }

    fn mix(state: &mut u64) -> u64 {
        *state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        *state >> 33
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum RefState {
        Free,
        Open,
        Sealed,
    }

    #[derive(Clone, Copy, Debug)]
    struct RefSlot {
        state: RefState,
        generation: u64,
        deadline: u64,
        rows: u64,
    }

    #[derive(Clone, Copy, Debug)]
    enum RefResult {
        Ok,
        TooLarge,
        Full,
    }

    struct RefRing {
        window: u64,
        rows_cap: u64,
        slots: Vec<RefSlot>,
        last: RefResult,
    }

    impl RefRing {
        fn new(depth: usize, window: u64, rows_cap: u64) -> Self {
            Self {
                window,
                rows_cap,
                slots: vec![
                    RefSlot {
                        state: RefState::Free,
                        generation: 0,
                        deadline: 0,
                        rows: 0,
                    };
                    depth
                ],
                last: RefResult::Ok,
            }
        }

        fn held(&self, open: usize) -> bool {
            self.slots
                .iter()
                .enumerate()
                .any(|(index, slot)| index != open && slot.state == RefState::Sealed)
        }

        fn admit(&mut self, now: u64, rows: u64) {
            if rows > self.rows_cap {
                self.last = RefResult::TooLarge;
                return;
            }
            if let Some(open) = self.slots.iter().position(|slot| slot.state == RefState::Open) {
                let slot = &self.slots[open];
                let over_rows = slot.rows + rows > self.rows_cap;
                let deadline = now >= slot.deadline && !self.held(open);
                if over_rows || deadline {
                    self.slots[open].state = RefState::Sealed;
                } else {
                    self.slots[open].rows += rows;
                    if self.slots[open].rows == self.rows_cap {
                        self.slots[open].state = RefState::Sealed;
                    }
                    self.last = RefResult::Ok;
                    return;
                }
            }
            let Some(free) = self.slots.iter().position(|slot| slot.state == RefState::Free) else {
                self.last = RefResult::Full;
                return;
            };
            let generation = self.slots[free].generation.wrapping_add(1);
            self.slots[free] = RefSlot {
                state: if rows == self.rows_cap { RefState::Sealed } else { RefState::Open },
                generation,
                deadline: now.saturating_add(self.window),
                rows,
            };
            self.last = RefResult::Ok;
        }

        fn timer(&mut self, slot: usize, generation: u64, now: u64) -> bool {
            let open = self.slots[slot].state == RefState::Open && self.slots[slot].generation == generation && now >= self.slots[slot].deadline;
            if open && !self.held(slot) {
                self.slots[slot].state = RefState::Sealed;
                true
            } else {
                false
            }
        }

        fn finish(&mut self, slot: usize, generation: u64, now: u64) -> bool {
            if self.slots[slot].state == RefState::Sealed && self.slots[slot].generation == generation {
                let kept = self.slots[slot].generation;
                self.slots[slot] = RefSlot {
                    state: RefState::Free,
                    generation: kept,
                    deadline: 0,
                    rows: 0,
                };
                self.seal_open_if_due(now);
                true
            } else {
                false
            }
        }

        fn seal_open_if_due(&mut self, now: u64) {
            let Some(open) = self.slots.iter().position(|slot| slot.state == RefState::Open) else {
                return;
            };
            if now >= self.slots[open].deadline && !self.held(open) {
                self.slots[open].state = RefState::Sealed;
            }
        }

        fn assert_matches(&self, ring: &IngestRing, step: u32) {
            for (index, expected) in self.slots.iter().enumerate() {
                let view = ring.view(index).unwrap();
                let state = match expected.state {
                    RefState::Free => SlotState::Free,
                    RefState::Open => SlotState::Open,
                    RefState::Sealed => SlotState::Sealed,
                };
                assert_eq!(view.state, state, "step {step} slot {index} state");
                assert_eq!(view.generation, expected.generation, "step {step} slot {index} generation");
                assert_eq!(view.rows, expected.rows, "step {step} slot {index} rows");
                if expected.state == RefState::Open {
                    assert_eq!(view.deadline_ms, expected.deadline, "step {step} slot {index} deadline");
                }
            }
        }
    }
}
