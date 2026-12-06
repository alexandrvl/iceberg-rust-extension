use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::invalid;
use crate::manager::{CreateIndexOptions, DEFAULT_BUCKETS, IndexManager, RefreshOutcome};
use crate::registry::{IndexOrigin, IndexUse};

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
    let ident = super::ident(&ns, &table)?;
    let key = format!("{ns}.{table}");
    let _gate = state.write_locks.acquire(&key).await;
    let def = IndexManager::new(state.catalog.clone())
        .create_index(
            &ident,
            &body.name,
            &body.column,
            CreateIndexOptions {
                buckets: body.buckets.unwrap_or(DEFAULT_BUCKETS),
                included: body.included,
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
    let defs = IndexManager::new(state.catalog.clone()).list_indexes(&ident).await?;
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
    let mgr = IndexManager::new(state.catalog.clone());
    let defs = mgr.list_indexes(&ident).await?;
    let mut indexes = Vec::with_capacity(defs.len());
    for def in defs {
        let outcome = mgr.refresh_index(&ident, &def.name).await?;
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
