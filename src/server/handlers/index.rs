use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::invalid;
use crate::manager::{CreateIndexOptions, DEFAULT_BUCKETS, RefreshOutcome};
use crate::registry::{IndexOrigin, IndexUse, PartitionStrategy};

use super::super::state::AppState;
use super::ApiError;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateIndexBody {
    name: String,
    column: String,
    #[serde(default)]
    buckets: Option<u32>,
    #[serde(default)]
    included: Vec<String>,
    /// `global` (default) or `aligned`.
    #[serde(default)]
    strategy: Option<String>,
    #[serde(default)]
    page_size_bytes: Option<usize>,
    #[serde(default)]
    page_row_limit: Option<usize>,
    #[serde(default)]
    row_group_size_bytes: Option<usize>,
    #[serde(default)]
    row_group_row_limit: Option<usize>,
}

#[derive(Debug, Serialize)]
struct IndexInfo {
    name: String,
    column: String,
    synced_snapshot_id: Option<i64>,
    current_snapshot_id: Option<i64>,
    synced: bool,
    use_state: IndexUse,
    origin: IndexOrigin,
}

#[derive(Debug, Serialize)]
struct RefreshInfo {
    name: String,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    files: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    entries: Option<u64>,
}

pub async fn create(
    State(state): State<Arc<AppState>>,
    Path((ns, table)): Path<(String, String)>,
    body: axum::body::Bytes,
) -> std::result::Result<Json<Value>, ApiError> {
    let body: CreateIndexBody = serde_json::from_slice(&body).map_err(|e| invalid(format!("invalid JSON: {e}")))?;
    if body.name.is_empty() || body.column.is_empty() {
        return Err(invalid("name and column are required").into());
    }
    if body.page_size_bytes == Some(0) || body.page_row_limit == Some(0) || body.row_group_size_bytes == Some(0) || body.row_group_row_limit == Some(0) {
        return Err(invalid("page and row group limits must be greater than 0").into());
    }
    let strategy = match body.strategy.as_deref() {
        None | Some("global") => PartitionStrategy::Global,
        Some("aligned") => PartitionStrategy::Aligned,
        Some(other) => return Err(invalid(format!("unknown partition strategy {other}")).into()),
    };
    let ident = super::ident(&ns, &table)?;
    let key = format!("{ns}.{table}");
    let table_defaults = state.config.tables.get(&key).and_then(|t| t.index_defaults.as_ref());
    let page_size_bytes = body.page_size_bytes.or_else(|| table_defaults.and_then(|d| d.page_size_bytes));
    let page_row_limit = body.page_row_limit.or_else(|| table_defaults.and_then(|d| d.page_row_limit));
    let row_group_size_bytes = body.row_group_size_bytes.or_else(|| table_defaults.and_then(|d| d.row_group_size_bytes));
    let row_group_row_limit = body.row_group_row_limit.or_else(|| table_defaults.and_then(|d| d.row_group_row_limit));

    let _gate = state.write_locks.acquire(&key).await?;
    let def = state
        .index_manager()
        .create_index(
            &ident,
            &body.name,
            &body.column,
            CreateIndexOptions {
                buckets: body.buckets.unwrap_or(DEFAULT_BUCKETS),
                included: body.included,
                page_size_bytes,
                page_row_limit,
                row_group_size_bytes,
                row_group_row_limit,
                strategy,
                ..Default::default()
            },
        )
        .await?;
    Ok(Json(json!({
        "name": def.name,
        "column": def.column,
        "buckets": def.buckets,
        "included": def.included.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        "use_state": def.use_state,
        "origin": def.origin,
        "synced_snapshot_id": def.synced_snapshot_id,
    })))
}

pub async fn list(State(state): State<Arc<AppState>>, Path((ns, table)): Path<(String, String)>) -> std::result::Result<Json<Value>, ApiError> {
    let ident = super::ident(&ns, &table)?;
    let loaded = state.catalog.load_table(&ident).await?;
    let current = loaded.metadata().current_snapshot_id();
    let defs = state.index_manager().list_indexes(&ident).await?;
    let indexes = defs
        .into_iter()
        .map(|def| IndexInfo {
            synced: def.synced_snapshot_id == current,
            name: def.name,
            column: def.column,
            synced_snapshot_id: def.synced_snapshot_id,
            current_snapshot_id: current,
            use_state: def.use_state,
            origin: def.origin,
        })
        .collect::<Vec<_>>();
    Ok(Json(json!({ "indexes": indexes })))
}

pub async fn refresh(State(state): State<Arc<AppState>>, Path((ns, table)): Path<(String, String)>) -> std::result::Result<Json<Value>, ApiError> {
    let ident = super::ident(&ns, &table)?;
    let mgr = state.index_manager();
    let defs = mgr.list_indexes(&ident).await?;
    let mut refreshed: std::collections::HashMap<String, RefreshOutcome> = mgr.refresh_indexes(&ident).await?.into_iter().collect();
    let mut indexes = Vec::with_capacity(defs.len());
    for def in defs {
        let outcome = refreshed.remove(&def.name).unwrap_or(RefreshOutcome::UpToDate);
        let (status, files, entries) = match outcome {
            RefreshOutcome::UpToDate => ("up_to_date", None, None),
            RefreshOutcome::Incremental { files, entries } => ("incremental", Some(files), Some(entries)),
            RefreshOutcome::Rebuilt { entries } => ("rebuilt", None, Some(entries)),
        };
        indexes.push(RefreshInfo {
            name: def.name,
            status,
            files,
            entries,
        });
    }
    Ok(Json(json!({ "indexes": indexes })))
}
