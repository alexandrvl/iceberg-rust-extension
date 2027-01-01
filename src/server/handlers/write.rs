use std::sync::Arc;
use std::time::Instant;

use axum::Json;
use axum::extract::{Path, State};
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::error::invalid;
use crate::mutate::{WriteMode, WriteOutcome};

use super::super::group::{WriteTiming, fresh_merge_guard, with_commit_table};
use super::super::ingest::IngestRoute;
use super::super::ingest::hub::binding_of;
use super::super::ingest::rows::batches_to_rows;
use super::super::json::records_to_batches;
use super::super::metrics::WriteSample;
use super::super::state::AppState;
use super::ApiError;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteBody {
    #[serde(default)]
    mode: Option<WriteMode>,
    records: Value,
}

#[derive(Debug, Serialize)]
pub(crate) struct WriteResponse {
    status: &'static str,
    mode: WriteMode,
    rows_affected: u64,
    snapshot_id: Option<i64>,
    index_entries_written: u64,
    /// Ring replies only. Incoming rows that won, plus rows superseded in the batch.
    #[serde(skip_serializing_if = "Option::is_none")]
    rows_applied: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rows_superseded: Option<u64>,
}

pub async fn write(
    State(state): State<Arc<AppState>>,
    Path((ns, table)): Path<(String, String)>,
    body: axum::body::Bytes,
) -> std::result::Result<Json<WriteResponse>, ApiError> {
    let started = Instant::now();
    let charged_bytes = body.len() as u64;
    let key = format!("{ns}.{table}");
    let section = state.config.tables.get(&key).ok_or_else(|| invalid(format!("table {key} is not exposed")))?;
    let route = state.plan.tables.get(&key).map(|table| table.route).unwrap_or(IngestRoute::Legacy);
    let managed = state.plan.pools.is_some() || matches!(route, IngestRoute::Ring);
    // Hold a decoder slot through JSON→Arrow. Ring admission takes its own retained credits;
    // legacy/strict transfer decode bytes into retained until the commit finishes.
    let mut decode = if let Some(hub) = state.ingest.as_ref() {
        Some(
            hub.budget
                .begin_decode(Some(charged_bytes))
                .map_err(|err| if managed { ApiError::managed(err) } else { ApiError::from(err) })?,
        )
    } else {
        None
    };
    let body: WriteBody = serde_json::from_slice(&body).map_err(|e| invalid(format!("invalid JSON: {e}")))?;
    let mode = match body.mode {
        None => section.write_mode,
        Some(mode) if mode == section.write_mode || section.allow_mode_override => mode,
        Some(_) => return Err(invalid("write mode override is not allowed").into()),
    };
    let ident = super::ident(&ns, &table)?;
    let loaded = state.catalog.load_table(&ident).await?;
    let batches = records_to_batches(loaded.metadata().current_schema().as_ref(), &body.records)?;
    let primary_key = match mode {
        WriteMode::Append => None,
        WriteMode::MergeOnRead | WriteMode::MergeOnWrite => section.primary_key.as_ref().and_then(|cols| cols.first().map(String::as_str)),
    };
    let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
    let pk = primary_key.map(str::to_string);
    let retained = match (route, decode.as_mut()) {
        (IngestRoute::Ring, _) => {
            // Ring `publish` charges retained; release the decode hold after Arrow is built.
            drop(decode.take());
            None
        }
        (_, Some(permit)) => Some(
            permit
                .transfer_retained(&key)
                .map_err(|err| if managed { ApiError::managed(err) } else { ApiError::from(err) })?,
        ),
        (_, None) => None,
    };
    let (outcome, timing, ring_counts) = match route {
        IngestRoute::Legacy => {
            let (outcome, timing) = legacy_write(&state, &key, &ident, mode, pk.clone(), batches).await;
            (outcome, timing, None)
        }
        IngestRoute::StrictOff => {
            if rows == 0 {
                (Ok(WriteOutcome::default()), WriteTiming::since(Instant::now(), 0), None)
            } else {
                let (outcome, timing) = strict_write(&state, &key, &ident, mode, pk.clone(), batches).await;
                (outcome, timing, None)
            }
        }
        IngestRoute::Ring => ring_write(&state, &key, &loaded, mode, pk.as_deref(), &batches, charged_bytes).await,
    };
    drop(retained);
    let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
    let lock_wait_ms = timing.lock_wait_us as f64 / 1000.0;
    let mutate_ms = timing.mutate_us as f64 / 1000.0;
    let conflict = outcome.as_ref().is_err_and(crate::commit::is_conflict);
    let sample = WriteSample {
        conflict,
        error: outcome.is_err() && !conflict,
        duration_ms,
        prepare_ms: (duration_ms - lock_wait_ms - mutate_ms).max(0.0),
        lock_wait_ms,
        mutate_ms,
        index_entries: outcome.as_ref().map_or(0, |ok| ok.index_entries),
        attempts: outcome.as_ref().map_or(0, |ok| ok.attempts),
        rows: outcome.as_ref().map_or(0, |ok| ok.rows),
    };
    state.metrics.record_write(&key, sample)?;
    let outcome = outcome.map_err(|err| if managed { ApiError::managed(err) } else { ApiError::from(err) })?;
    if outcome.snapshot_id.is_some() {
        super::super::state::schedule_index_compaction(&state, &loaded, &ident);
        super::super::state::schedule_optimize(&state, &ident);
    }
    Ok(Json(WriteResponse {
        status: "committed",
        mode,
        rows_affected: outcome.rows,
        snapshot_id: outcome.snapshot_id,
        index_entries_written: outcome.index_entries,
        rows_applied: ring_counts.map(|(applied, _)| applied),
        rows_superseded: ring_counts.map(|(_, superseded)| superseded),
    }))
}

async fn legacy_write(
    state: &Arc<AppState>,
    key: &str,
    ident: &iceberg::TableIdent,
    mode: WriteMode,
    pk: Option<String>,
    batches: Vec<arrow_array::RecordBatch>,
) -> (iceberg::Result<WriteOutcome>, WriteTiming) {
    match mode {
        WriteMode::Append | WriteMode::MergeOnRead => {
            let rows = batches.iter().map(|batch| batch.num_rows() as u64).sum();
            let commit_state = Arc::clone(state);
            let ident = ident.clone();
            state
                .groups
                .submit(key, mode, rows, batches, move |all| {
                    let commit_state = Arc::clone(&commit_state);
                    let ident = ident.clone();
                    let pk = pk.clone();
                    async move { commit_state.mutator.write_rows(&ident, mode, pk.as_deref(), all).await }
                })
                .await
        }
        WriteMode::MergeOnWrite => direct_write(state, key, ident, mode, pk.as_deref(), batches, false).await,
    }
}

async fn strict_write(
    state: &Arc<AppState>,
    key: &str,
    ident: &iceberg::TableIdent,
    mode: WriteMode,
    pk: Option<String>,
    batches: Vec<arrow_array::RecordBatch>,
) -> (iceberg::Result<WriteOutcome>, WriteTiming) {
    direct_write(state, key, ident, mode, pk.as_deref(), batches, mode == WriteMode::MergeOnRead).await
}

async fn direct_write(
    state: &Arc<AppState>,
    key: &str,
    ident: &iceberg::TableIdent,
    mode: WriteMode,
    pk: Option<&str>,
    batches: Vec<arrow_array::RecordBatch>,
    fresh_guard: bool,
) -> (iceberg::Result<WriteOutcome>, WriteTiming) {
    let pk = pk.map(str::to_string);
    let mutate_started = Instant::now();
    let _scratch = match reserve_flush_scratch(state) {
        Ok(permit) => permit,
        Err(err) => return (Err(err), WriteTiming::since(mutate_started, 0)),
    };
    let (result, lock_wait_us) = with_commit_table(key.to_string(), async {
        // Hold through lookup and commit. An `if`-scoped guard drops before write_rows.
        let _guard = if fresh_guard {
            match fresh_merge_guard(state.committer.as_ref()).await {
                Ok(guard) => guard,
                Err(err) => return Err(err),
            }
        } else {
            None
        };
        state.mutator.write_rows(ident, mode, pk.as_deref(), batches).await
    })
    .await;
    (result, WriteTiming::since(mutate_started, lock_wait_us))
}

/// One scratch slot, or neither. Taken before the table guard. Absent when no ring is enabled.
fn reserve_flush_scratch(state: &AppState) -> iceberg::Result<Option<crate::server::ingest::budget::ScratchPermit>> {
    let Some(hub) = state.ingest.as_ref() else {
        return Ok(None);
    };
    Ok(Some(hub.budget.reserve_scratch(0)?))
}

async fn ring_write(
    state: &Arc<AppState>,
    key: &str,
    loaded: &iceberg::table::Table,
    mode: WriteMode,
    pk: Option<&str>,
    batches: &[arrow_array::RecordBatch],
    charged_bytes: u64,
) -> (iceberg::Result<WriteOutcome>, WriteTiming, Option<(u64, u64)>) {
    let started = Instant::now();
    let rows = batches.iter().map(|batch| batch.num_rows() as u64).sum();
    if rows == 0 {
        return (Ok(WriteOutcome::default()), WriteTiming::since(started, 0), Some((0, 0)));
    }
    let Some(hub) = state.ingest.as_ref() else {
        return (
            Err(invalid(format!("table {key} is routed to the ring but no ingest hub is running"))),
            WriteTiming::since(started, 0),
            None,
        );
    };
    let Some(resolved) = state.plan.tables.get(key) else {
        return (Err(invalid(format!("table {key} has no ingest route"))), WriteTiming::since(started, 0), None);
    };
    let Some(ring_id) = resolved.ring.clone() else {
        return (Err(invalid(format!("table {key} has no ring"))), WriteTiming::since(started, 0), None);
    };
    let groupable = resolved.buffer_modes.contains(&mode);
    let parsed = match batches_to_rows(loaded.metadata().current_schema().as_ref(), batches, pk) {
        Ok(rows) => rows,
        Err(err) => return (Err(err), WriteTiming::since(started, 0), None),
    };
    let result = hub
        .write_rows(super::super::ingest::hub::RingWrite {
            ring_id,
            table_key: key.to_string(),
            mode,
            groupable,
            policy: resolved.on_duplicate,
            binding: binding_of(loaded.metadata(), pk),
            rows: parsed,
            charged_bytes,
        })
        .await;
    let (outcome, counts) = match result {
        Ok(flush) => (
            Ok(WriteOutcome {
                rows,
                snapshot_id: flush.output.snapshot_id,
                index_entries: flush.output.index_entries,
                ..WriteOutcome::default()
            }),
            Some((flush.applied, flush.superseded)),
        ),
        Err(err) => (Err(err), None),
    };
    (outcome, WriteTiming::since(started, 0), counts)
}
