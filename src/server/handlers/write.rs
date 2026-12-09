use std::sync::Arc;
use std::time::Instant;

use axum::Json;
use axum::extract::{Path, State};
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::error::invalid;
use crate::mutate::WriteMode;

use super::super::group::{WriteTiming, with_commit_table};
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
}

pub async fn write(
    State(state): State<Arc<AppState>>,
    Path((ns, table)): Path<(String, String)>,
    body: axum::body::Bytes,
) -> std::result::Result<Json<WriteResponse>, ApiError> {
    let started = Instant::now();
    let body: WriteBody = serde_json::from_slice(&body).map_err(|e| invalid(format!("invalid JSON: {e}")))?;
    let key = format!("{ns}.{table}");
    let section = state.config.tables.get(&key).ok_or_else(|| invalid(format!("table {key} is not exposed")))?;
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
    let rows = batches.iter().map(|b| b.num_rows() as u64).sum();
    let pk = primary_key.map(str::to_string);
    let (outcome, timing) = match mode {
        WriteMode::Append | WriteMode::MergeOnRead => {
            let commit_state = Arc::clone(&state);
            let ident = ident.clone();
            let pk = pk.clone();
            state
                .groups
                .submit(&key, mode, rows, batches, move |all| {
                    let commit_state = Arc::clone(&commit_state);
                    let ident = ident.clone();
                    let pk = pk.clone();
                    async move { commit_state.mutator.write_rows(&ident, mode, pk.as_deref(), all).await }
                })
                .await
        }
        WriteMode::MergeOnWrite => {
            let mutate_started = Instant::now();
            let (result, lock_wait_us) = with_commit_table(key.clone(), state.mutator.write_rows(&ident, mode, pk.as_deref(), batches)).await;
            (result, WriteTiming::since(mutate_started, lock_wait_us))
        }
    };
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
    state.metrics.record_write(&key, sample);
    let outcome = outcome?;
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
    }))
}
