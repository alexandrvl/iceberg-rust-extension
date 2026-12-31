use std::collections::HashMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use iceberg::spec::Type;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::invalid;
use crate::registry;

use super::super::json::{batches_to_json, json_to_datum};
use super::super::state::AppState;
use super::ApiError;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryBody {
    column: String,
    keys: Vec<Value>,
    #[serde(default)]
    select: Option<Vec<String>>,
    #[serde(default)]
    limit: Option<usize>,
    /// Equality predicates on aligned partition sources. A missing object reads every partition.
    #[serde(default)]
    partition: Option<HashMap<String, Value>>,
}

pub async fn query(
    State(state): State<Arc<AppState>>,
    Path((ns, table)): Path<(String, String)>,
    body: axum::body::Bytes,
) -> std::result::Result<Json<Value>, ApiError> {
    let body: QueryBody = serde_json::from_slice(&body).map_err(|e| invalid(format!("invalid JSON: {e}")))?;
    let ident = super::ident(&ns, &table)?;
    let loaded = state.catalog.load_table(&ident).await?;
    let field = loaded
        .metadata()
        .current_schema()
        .field_by_name(&body.column)
        .ok_or_else(|| invalid(format!("column {} not found", body.column)))?
        .clone();
    let Type::Primitive(ty) = field.field_type.as_ref().clone() else {
        return Err(invalid(format!("column {} is not a primitive", body.column)).into());
    };
    let mut keys = Vec::with_capacity(body.keys.len());
    for key in &body.keys {
        keys.push(json_to_datum(key, &ty)?);
    }
    if let Some(cols) = &body.select {
        let schema = loaded.metadata().current_schema();
        for name in cols {
            if schema.field_by_name(name).is_none() {
                return Err(invalid(format!("column {name} not found")).into());
            }
        }
    }
    let cap = body.limit.unwrap_or(state.config.server.max_rows).min(state.config.server.max_rows);
    let projection: Option<Vec<&str>> = body.select.as_ref().map(|cols| cols.iter().map(String::as_str).collect());
    let def = registry::find_index_for_column(loaded.metadata(), &body.column)?;
    let mut partition = Vec::new();
    if let Some(spec) = &body.partition {
        let schema = loaded.metadata().current_schema();
        for (name, value) in spec {
            let field = schema
                .field_by_name(name)
                .ok_or_else(|| invalid(format!("partition column {name} not found")))?;
            let Type::Primitive(ty) = field.field_type.as_ref() else {
                return Err(invalid(format!("partition column {name} is not a primitive")).into());
            };
            partition.push((name.clone(), json_to_datum(value, ty)?));
        }
    }
    let probe = crate::query::IndexProbe {
        column: body.column.clone(),
        keys: keys.clone(),
        def,
        partition,
    };
    let result = state
        .query
        .get_probes(&loaded, &[probe], crate::query::IndexCombine::And, projection.as_deref(), Some(cap))
        .await?;
    state.metrics.record_query(&format!("{ns}.{table}"), &body.column, &keys, &result.stats)?;
    let files_scanned = result.stats.point_read_files + result.stats.fallback_files + result.stats.scan_routed_files + result.stats.catchup_files;
    let micros = result.stats.plan_us + result.stats.index_us + result.stats.point_read_us + result.stats.data_scan_us;
    let rows = batches_to_json(&result.batches, cap)?;
    Ok(Json(json!({
        "rows": rows,
        "stats": {
            "matched_rows": result.num_rows(),
            "files_scanned": files_scanned,
            "duration_ms": micros as f64 / 1000.0,
            "used_index": result.stats.used_index,
            "plan_us": result.stats.plan_us,
            "index_us": result.stats.index_us,
            "point_read_us": result.stats.point_read_us,
            "data_scan_us": result.stats.data_scan_us,
            "plan_cached": result.stats.plan_cached,
            "catchup_files": result.stats.catchup_files,
            "index_files_planned": result.stats.index_files_planned,
            "index_files_opened": result.stats.index_files_opened,
            "layout_scan": result.stats.layout_scan,
            "footer_hits": result.stats.footer_hits,
            "footer_misses": result.stats.footer_misses,
            "fallback_files": result.stats.fallback_files,
            "sidecar_files": result.stats.sidecar_files,
            "sidecar_scan_files": result.stats.sidecar_scan_files,
            "xray_files": result.stats.xray_files,
        }
    })))
}
