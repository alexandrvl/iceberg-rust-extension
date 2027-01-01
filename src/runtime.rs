//! Process handles shared by the HTTP server and the Postgres frontend.
//!
//! A [`CatalogRuntime`] owns the catalog, committer, query, and mutator. Table policy
//! (write mode, primary key, Parquet and index defaults) is read from table properties
//! or from the HTTP table section.

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::{Catalog, Result, TableIdent};
use serde::{Deserialize, Serialize};

use crate::arrow_util::ParquetWriterConfig;
use crate::commit::TableCommitter;
use crate::error::invalid;
use crate::maintenance::Maintenance;
use crate::manager::{DEFAULT_INDEX_RING_DEPTH, IndexManager, clamp_index_ring_depth};
use crate::mutate::{RowMutator, WriteMode};
use crate::query::IndexedQuery;

/// Table property selecting [`WriteMode`] for SQL `INSERT`.
pub const PROP_WRITE_MODE: &str = "ext.write-mode";
/// Table property naming the one primary-key column merge writes require.
pub const PROP_PRIMARY_KEY: &str = "ext.primary-key";

tokio::task_local! {
    /// Connection-level override of [`PROP_WRITE_MODE`], set by the Postgres session.
    pub static WRITE_MODE_OVERRIDE: WriteMode;
}

/// Optional per-table default Parquet settings for secondary indexes.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct IndexDefaults {
    #[serde(default)]
    pub page_size_bytes: Option<usize>,
    #[serde(default)]
    pub page_row_limit: Option<usize>,
    #[serde(default)]
    pub row_group_size_bytes: Option<usize>,
    #[serde(default)]
    pub row_group_row_limit: Option<usize>,
}

/// Write mode, primary key, and writer defaults for one table.
#[derive(Debug, Clone)]
pub struct TablePolicy {
    pub write_mode: WriteMode,
    pub allow_mode_override: bool,
    pub primary_key: Option<String>,
    pub index_defaults: IndexDefaults,
    pub parquet: Option<ParquetWriterConfig>,
}

impl Default for TablePolicy {
    fn default() -> Self {
        Self {
            write_mode: WriteMode::Append,
            allow_mode_override: true,
            primary_key: None,
            index_defaults: IndexDefaults::default(),
            parquet: None,
        }
    }
}

impl TablePolicy {
    /// Policy stored on the table itself (`ext.write-mode`, `ext.primary-key`).
    ///
    /// # Errors
    ///
    /// Returns an error when `ext.write-mode` is not a supported write mode.
    pub fn from_properties(properties: &HashMap<String, String>) -> Result<Self> {
        Ok(Self {
            write_mode: parse_write_mode(properties.get(PROP_WRITE_MODE).map(String::as_str))?,
            allow_mode_override: true,
            primary_key: primary_key_property(properties),
            index_defaults: IndexDefaults::default(),
            parquet: None,
        })
    }
}

/// `append` (the default), `merge_on_read`, or `merge_on_write`.
///
/// # Errors
///
/// Returns an error when `value` is set and is not a supported write mode.
pub fn parse_write_mode(value: Option<&str>) -> Result<WriteMode> {
    match value.map(str::trim) {
        None | Some("") | Some("append") => Ok(WriteMode::Append),
        Some("merge_on_read") => Ok(WriteMode::MergeOnRead),
        Some("merge_on_write") => Ok(WriteMode::MergeOnWrite),
        Some(other) => Err(invalid(format!("unsupported write mode {other}"))),
    }
}

/// Primary-key column from `ext.primary-key`, if the property is present and nonempty.
pub fn primary_key_property(properties: &HashMap<String, String>) -> Option<String> {
    properties.get(PROP_PRIMARY_KEY).map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

/// Write mode for an `INSERT`: the task-local override, then the table property.
///
/// # Errors
///
/// Returns an error when the table property is not a supported write mode.
#[cfg(feature = "datafusion-sql")]
pub fn effective_write_mode(properties: &HashMap<String, String>) -> Result<WriteMode> {
    if let Ok(mode) = WRITE_MODE_OVERRIDE.try_with(|mode| *mode) {
        return Ok(mode);
    }
    parse_write_mode(properties.get(PROP_WRITE_MODE).map(String::as_str))
}

/// Catalog, committer, lookup, and mutator for one process.
pub struct CatalogRuntime {
    pub catalog: Arc<dyn Catalog>,
    pub committer: Arc<dyn TableCommitter>,
    pub query: IndexedQuery,
    pub mutator: Arc<RowMutator>,
    index_ring_depth: usize,
    parquet_configs: HashMap<TableIdent, ParquetWriterConfig>,
    scratch_bytes: Option<u64>,
}

impl CatalogRuntime {
    /// Runtime for `catalog` that commits through `committer`.
    pub fn new(catalog: Arc<dyn Catalog>, committer: Arc<dyn TableCommitter>) -> Self {
        let query = IndexedQuery::new(catalog.clone());
        let mutator = Arc::new(RowMutator::new(catalog.clone(), committer.clone()));
        Self {
            catalog,
            committer,
            query,
            mutator,
            index_ring_depth: DEFAULT_INDEX_RING_DEPTH,
            parquet_configs: HashMap::new(),
            scratch_bytes: None,
        }
    }

    pub fn with_index_ring_depth(mut self, depth: usize) -> Self {
        self.index_ring_depth = clamp_index_ring_depth(depth);
        self.rebuild_mutator();
        self
    }

    pub fn with_parquet_configs(mut self, configs: HashMap<TableIdent, ParquetWriterConfig>) -> Self {
        self.parquet_configs = configs;
        self.rebuild_mutator();
        self
    }

    pub fn with_scratch_bytes(mut self, bytes: u64) -> Self {
        self.scratch_bytes = Some(bytes);
        self.rebuild_mutator();
        self
    }

    pub fn index_ring_depth(&self) -> usize {
        self.index_ring_depth
    }

    pub fn manager(&self) -> IndexManager {
        IndexManager::new(Arc::clone(&self.catalog)).with_index_ring_depth(self.index_ring_depth)
    }

    pub fn maintenance(&self) -> Maintenance {
        Maintenance::new(Arc::clone(&self.catalog), Arc::clone(&self.committer))
            .with_index_ring_depth(self.index_ring_depth)
            .with_parquet_configs(self.parquet_configs.clone())
    }

    fn rebuild_mutator(&mut self) {
        let mut built = RowMutator::new(self.catalog.clone(), self.committer.clone())
            .with_index_ring_depth(self.index_ring_depth)
            .with_parquet_configs(self.parquet_configs.clone());
        if let Some(bytes) = self.scratch_bytes {
            built = built.with_scratch_bytes(bytes);
        }
        self.mutator = Arc::new(built);
    }
}
