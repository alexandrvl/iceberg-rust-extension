use std::collections::HashMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use iceberg::spec::FormatVersion;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::arrow_util::{
    DEFAULT_ZSTD_LEVEL, PROP_PARQUET_COMPRESSION_CODEC, PROP_PARQUET_COMPRESSION_LEVEL, PROP_PARQUET_DICT_SIZE_BYTES, PROP_PARQUET_PAGE_ROW_LIMIT,
    PROP_PARQUET_PAGE_SIZE_BYTES, PROP_PARQUET_ROW_GROUP_ROW_LIMIT, PROP_PARQUET_ROW_GROUP_SIZE_BYTES, parse_compression_codec, parse_property_usize,
};
use crate::error::invalid;

use super::super::state::AppState;
use super::{ApiError, ident};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchPropertiesBody {
    properties: HashMap<String, String>,
}

#[derive(Debug, Serialize)]
struct EffectiveWriterProperties {
    page_size_bytes: Option<usize>,
    page_row_limit: Option<usize>,
    row_group_size_bytes: Option<usize>,
    row_group_row_limit: Option<usize>,
    dict_size_bytes: Option<usize>,
    compression_codec: String,
    compression_level: Option<usize>,
    page_index_enabled: bool,
}

fn validate_property(key: &str, val: &str) -> iceberg::Result<()> {
    match key {
        PROP_PARQUET_PAGE_SIZE_BYTES
        | PROP_PARQUET_PAGE_ROW_LIMIT
        | PROP_PARQUET_ROW_GROUP_SIZE_BYTES
        | PROP_PARQUET_ROW_GROUP_ROW_LIMIT
        | PROP_PARQUET_DICT_SIZE_BYTES
        | PROP_PARQUET_COMPRESSION_LEVEL => {
            let n = val.trim().parse::<usize>().map_err(|_| invalid(format!("invalid {key} {val:?}")))?;
            if n == 0 {
                return Err(invalid(format!("{key} must be greater than 0")));
            }
        }
        PROP_PARQUET_COMPRESSION_CODEC if parse_compression_codec(val, None).is_none() => {
            return Err(invalid(format!("unsupported compression codec {val:?}")));
        }
        _ => {}
    }
    Ok(())
}

pub async fn get_properties(State(state): State<Arc<AppState>>, Path((ns, table)): Path<(String, String)>) -> std::result::Result<Json<Value>, ApiError> {
    let ident = ident(&ns, &table)?;
    let key = format!("{ns}.{table}");
    let t = state.catalog.load_table(&ident).await?;
    let props = t.metadata().properties();
    let format_version = t.metadata().format_version();

    let yaml_cfg = state.config.tables.get(&key).and_then(|ts| ts.parquet.as_ref());
    let enforce = yaml_cfg.map(|c| c.enforce).unwrap_or(false);

    let resolve_usize = |k: &str, yaml_val: Option<usize>| -> Option<usize> {
        let tbl_val = parse_property_usize(props, k);
        if enforce { yaml_val.or(tbl_val) } else { tbl_val.or(yaml_val) }
    };

    let table_codec = props.get(PROP_PARQUET_COMPRESSION_CODEC).cloned();
    let table_level = parse_property_usize(props, PROP_PARQUET_COMPRESSION_LEVEL);
    let (codec, level) = if enforce {
        let c = yaml_cfg.and_then(|c| c.compression_codec.clone()).or(table_codec);
        let l = yaml_cfg.and_then(|c| c.compression_level).or(table_level);
        (c.unwrap_or_else(|| "zstd".into()), l)
    } else {
        let c = table_codec.or_else(|| yaml_cfg.and_then(|c| c.compression_codec.clone()));
        let l = table_level.or_else(|| yaml_cfg.and_then(|c| c.compression_level));
        (c.unwrap_or_else(|| "zstd".into()), l)
    };
    let level = match level {
        Some(level) => Some(level),
        None if codec.eq_ignore_ascii_case("zstd") => Some(DEFAULT_ZSTD_LEVEL as usize),
        None => None,
    };

    let effective = EffectiveWriterProperties {
        page_size_bytes: resolve_usize(PROP_PARQUET_PAGE_SIZE_BYTES, yaml_cfg.and_then(|c| c.page_size_bytes)),
        page_row_limit: resolve_usize(PROP_PARQUET_PAGE_ROW_LIMIT, yaml_cfg.and_then(|c| c.page_row_limit)),
        row_group_size_bytes: resolve_usize(PROP_PARQUET_ROW_GROUP_SIZE_BYTES, yaml_cfg.and_then(|c| c.row_group_size_bytes)),
        row_group_row_limit: resolve_usize(PROP_PARQUET_ROW_GROUP_ROW_LIMIT, yaml_cfg.and_then(|c| c.row_group_row_limit)),
        dict_size_bytes: resolve_usize(PROP_PARQUET_DICT_SIZE_BYTES, yaml_cfg.and_then(|c| c.dict_size_bytes)),
        compression_codec: codec,
        compression_level: level,
        page_index_enabled: format_version >= FormatVersion::V2,
    };

    Ok(Json(json!({
        "table": key,
        "format_version": format_version as u8,
        "properties": props,
        "effective_writer_properties": effective,
    })))
}

pub async fn patch_properties(
    State(state): State<Arc<AppState>>,
    Path((ns, table)): Path<(String, String)>,
    body: axum::body::Bytes,
) -> std::result::Result<Json<Value>, ApiError> {
    let body: PatchPropertiesBody = serde_json::from_slice(&body).map_err(|e| invalid(format!("invalid JSON: {e}")))?;
    if body.properties.is_empty() {
        return Err(invalid("properties must not be empty").into());
    }
    for (k, v) in &body.properties {
        validate_property(k, v)?;
    }

    let ident = ident(&ns, &table)?;
    let key = format!("{ns}.{table}");
    let _gate = state.write_locks.acquire(&key).await;

    let t = state.catalog.load_table(&ident).await?;
    let tx = Transaction::new(&t);
    let mut action = tx.update_table_properties();
    let mut updated_keys = Vec::new();
    for (k, v) in &body.properties {
        action = action.set(k.clone(), v.clone());
        updated_keys.push(k.clone());
    }
    let tx = action.apply(tx)?;
    tx.commit(state.catalog.as_ref()).await?;

    let refreshed = state.catalog.load_table(&ident).await?;
    Ok(Json(json!({
        "table": key,
        "updated": updated_keys,
        "properties": refreshed.metadata().properties(),
    })))
}
