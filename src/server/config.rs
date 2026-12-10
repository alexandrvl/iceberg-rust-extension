//! YAML configuration for the REST server.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use iceberg::io::{
    LocalFsStorageFactory, S3_ACCESS_KEY_ID, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION,
    S3_SECRET_ACCESS_KEY,
};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, Result, TableIdent};
use serde::Deserialize;

use crate::arrow_util::ParquetWriterConfig;
use crate::commit::{CatalogSwapCommitter, TableCommitter};
use crate::error::{ext, invalid};
use crate::manager::{DEFAULT_INDEX_RING_DEPTH, MAX_INDEX_RING_DEPTH};
use crate::mutate::WriteMode;
use crate::rest_commit::RestCommitter;

fn default_true() -> bool {
    true
}

/// Process log level. Other crates stay at `warn`, so their debug logs are not written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Error,
    Warn,
    #[default]
    Info,
    Debug,
    Trace,
}

impl LogLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug",
            Self::Trace => "trace",
        }
    }

    /// `ICEBERG_LOG_LEVEL` and tests. YAML uses serde's lowercase names.
    pub fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "error" => Ok(Self::Error),
            "warn" => Ok(Self::Warn),
            "info" => Ok(Self::Info),
            "debug" => Ok(Self::Debug),
            "trace" => Ok(Self::Trace),
            _ => Err(invalid(format!("log level {value:?} must be one of error, warn, info, debug, trace"))),
        }
    }

    /// Default `warn` for every crate, then this process and HTTP access at `self`.
    /// `RUST_LOG` is not part of this string. A shell `RUST_LOG=debug` must not
    /// turn on Iceberg, OpenDAL, or hyper debug logs.
    pub(crate) fn filter_directives(self) -> String {
        let level = self.as_str();
        format!("warn,iceberg_index_ext={level},iceberg_rest_server={level},tower_http={level}")
    }
}

fn default_timeout() -> u64 {
    30
}

fn default_body() -> usize {
    8_388_608
}

fn default_rows() -> usize {
    10_000
}

fn default_group_rows() -> u64 {
    50_000
}

fn default_ring_depth() -> usize {
    DEFAULT_INDEX_RING_DEPTH
}

fn default_opt_interval() -> u64 {
    5_000
}

fn default_opt_cooldown() -> u64 {
    2_000
}

fn default_opt_min_files() -> usize {
    8
}

fn default_opt_max_files() -> usize {
    8
}

fn default_layout_rate() -> f64 {
    0.05
}

fn default_backoff() -> u32 {
    3
}

fn default_max_auto_indexes() -> usize {
    2
}

fn default_min_query_samples() -> u32 {
    32
}

fn default_max_selectivity() -> f64 {
    0.10
}

fn default_shadow_samples() -> u32 {
    32
}

fn default_promote_factor() -> f64 {
    0.8
}

fn default_write_regress_pct() -> f64 {
    15.0
}

fn default_disable_windows() -> u32 {
    2
}

fn default_auto_index_cooldown() -> u64 {
    600_000
}

fn default_index_margin_bytes() -> i64 {
    crate::query::DEFAULT_ROUTE_MARGIN_BYTES
}

fn default_rewrite_plan_us() -> u64 {
    10_000
}

fn default_max_refresh_files() -> usize {
    32
}

fn default_small_file_bytes() -> Option<u64> {
    Some(32 << 20)
}

/// Background data compaction. Off unless `enabled` is true. Query replicas must leave it off.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OptimizeSection {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_opt_interval")]
    pub interval_ms: u64,
    #[serde(default = "default_opt_cooldown")]
    pub cooldown_ms: u64,
    #[serde(default = "default_opt_min_files")]
    pub min_files_with_deletes: usize,
    #[serde(default = "default_opt_min_files")]
    pub min_delete_files: usize,
    #[serde(default = "default_opt_max_files")]
    pub max_files_per_pass: usize,
    /// 0 skips small-file binpack. Default 32 MiB.
    #[serde(default = "default_small_file_bytes")]
    pub small_file_bytes: Option<u64>,
    #[serde(default = "default_layout_rate")]
    pub layout_scan_rate: f64,
    #[serde(default = "default_backoff")]
    pub backoff_conflicts: u32,
    /// Create equality indexes from `/query` history. Off until compact is proven.
    #[serde(default)]
    pub auto_index: bool,
    #[serde(default = "default_max_auto_indexes")]
    pub max_auto_indexes: usize,
    #[serde(default = "default_min_query_samples")]
    pub min_query_samples: u32,
    #[serde(default = "default_max_selectivity")]
    pub max_selectivity: f64,
    #[serde(default = "default_shadow_samples")]
    pub shadow_samples: u32,
    /// Index path must be this times faster than scan to promote. `0` skips the speed check.
    #[serde(default = "default_promote_factor")]
    pub promote_factor: f64,
    #[serde(default = "default_write_regress_pct")]
    pub write_regress_pct: f64,
    #[serde(default = "default_disable_windows")]
    pub disable_windows: u32,
    #[serde(default = "default_auto_index_cooldown")]
    pub auto_index_cooldown_ms: u64,
    /// Extra bytes on the index-path estimate (same default as lookup routing). Tests may set 0.
    #[serde(default = "default_index_margin_bytes")]
    pub index_margin_bytes: i64,
    /// Cold-plan p50 `plan_us` (µs) that triggers a manifest rewrite. `0` disables.
    #[serde(default = "default_rewrite_plan_us")]
    pub rewrite_manifests_plan_us: u64,
    /// Automatic refresh on the optimizer skip path covers at most this many new data files.
    /// A larger lag stays on the query catch-up path. `POST /indexes/refresh` is unbounded.
    #[serde(default = "default_max_refresh_files")]
    pub max_refresh_files: usize,
    /// Snapshot expiry + optional orphan cleanup. `0` disables the timer.
    #[serde(default)]
    pub expire_interval_ms: u64,
    /// Expire snapshots older than this many milliseconds. Omit to use table properties.
    #[serde(default)]
    pub expire_max_age_ms: Option<u64>,
    /// Keep at least this many snapshots. Omit to use table properties.
    #[serde(default)]
    pub expire_retain_last: Option<usize>,
    /// Delete unreferenced files older than this. `None` or `0` skips orphan listing.
    #[serde(default)]
    pub orphan_max_age_ms: Option<u64>,
}

impl Default for OptimizeSection {
    fn default() -> Self {
        Self {
            enabled: false,
            interval_ms: default_opt_interval(),
            cooldown_ms: default_opt_cooldown(),
            min_files_with_deletes: default_opt_min_files(),
            min_delete_files: default_opt_min_files(),
            max_files_per_pass: default_opt_max_files(),
            small_file_bytes: Some(32 << 20),
            layout_scan_rate: default_layout_rate(),
            backoff_conflicts: default_backoff(),
            auto_index: false,
            max_auto_indexes: default_max_auto_indexes(),
            min_query_samples: default_min_query_samples(),
            max_selectivity: default_max_selectivity(),
            shadow_samples: default_shadow_samples(),
            promote_factor: default_promote_factor(),
            write_regress_pct: default_write_regress_pct(),
            disable_windows: default_disable_windows(),
            auto_index_cooldown_ms: default_auto_index_cooldown(),
            index_margin_bytes: default_index_margin_bytes(),
            rewrite_manifests_plan_us: default_rewrite_plan_us(),
            max_refresh_files: default_max_refresh_files(),
            expire_interval_ms: 0,
            expire_max_age_ms: None,
            expire_retain_last: None,
            orphan_max_age_ms: None,
        }
    }
}

impl OptimizeSection {
    pub(crate) fn policy(&self) -> crate::optimize::OptimizePolicy {
        crate::optimize::OptimizePolicy {
            min_files_with_deletes: self.min_files_with_deletes,
            min_delete_files: self.min_delete_files,
            max_files_per_pass: self.max_files_per_pass.max(1),
            small_file_bytes: self.small_file_bytes.filter(|n| *n > 0),
            layout_scan_rate: self.layout_scan_rate,
            backoff_conflicts: self.backoff_conflicts,
            rewrite_manifests_plan_us: self.rewrite_manifests_plan_us,
        }
    }
}

/// `server` section.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerSection {
    pub listen: String,
    /// `error`, `warn`, `info`, `debug`, or `trace`. Default `info`.
    /// `ICEBERG_LOG_LEVEL` overrides this. Other crates stay at `warn`.
    #[serde(default)]
    pub log_level: LogLevel,
    #[serde(default)]
    pub workers: Option<usize>,
    #[serde(default = "default_timeout")]
    pub request_timeout_secs: u64,
    #[serde(default = "default_body")]
    pub max_json_bytes: usize,
    #[serde(default = "default_rows")]
    pub max_rows: usize,
    /// How long the first append or merge-on-read of a group waits for more requests.
    /// `0` commits alone unless another request of the same mode is already queued.
    /// `20` is the value to set when enabling.
    #[serde(default)]
    pub group_commit_linger_ms: u64,
    /// Incoming rows that may share one append or merge-on-read commit.
    #[serde(default = "default_group_rows")]
    pub group_commit_max_batch_rows: u64,
    /// Index Parquet uploads in flight for one commit. Slots are reused, so this is not one
    /// writer per bucket. `1` is serial. The maximum is [`MAX_INDEX_RING_DEPTH`].
    #[serde(default = "default_ring_depth")]
    pub index_ring_depth: usize,
    /// Writer-only background compaction. Default off. Query replicas must keep this off.
    #[serde(default)]
    pub optimize: OptimizeSection,
}

/// `rest` or `memory`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogKind {
    Rest,
    Memory,
}

/// `s3` or `local`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageKind {
    S3,
    Local,
}

/// `catalog.storage` section.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageSection {
    #[serde(rename = "type")]
    pub kind: StorageKind,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub access_key_id: Option<String>,
    #[serde(default)]
    pub secret_access_key: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    /// SeaweedFS and MinIO need path-style access. Set false for virtual-hosted AWS S3.
    #[serde(default = "default_true")]
    pub path_style_access: bool,
    #[serde(default)]
    pub warehouse_path: Option<String>,
}

impl StorageSection {
    /// Build an S3 [`OpendalFileLister`](crate::OpendalFileLister) suitable for the given table location.
    pub fn build_s3_lister(&self, location: &str) -> iceberg::Result<crate::OpendalFileLister> {
        let parts = crate::pointer_path::split_uri(location)
            .ok_or_else(|| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, format!("Invalid S3 location: {location}")))?;
        let bucket = parts.authority;
        if bucket.is_empty() {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::DataInvalid,
                format!("Missing bucket in S3 location: {location}"),
            ));
        }

        let mut cfg = opendal::services::S3Config::default();
        cfg.bucket = bucket.to_string();
        cfg.enable_virtual_host_style = !self.path_style_access;
        if let Some(v) = &self.endpoint {
            cfg.endpoint = Some(v.clone());
        }
        if let Some(v) = &self.access_key_id {
            cfg.access_key_id = Some(v.clone());
        }
        if let Some(v) = &self.secret_access_key {
            cfg.secret_access_key = Some(v.clone());
        }
        if let Some(v) = &self.region {
            cfg.region = Some(v.clone());
        }
        if self.access_key_id.is_some() {
            cfg.disable_config_load = true;
            cfg.disable_ec2_metadata = true;
        }

        use opendal::Configurator;
        let op = opendal::Operator::new(cfg.into_builder())
            .map_err(|e| iceberg::Error::new(iceberg::ErrorKind::Unexpected, "failed to build opendal operator").with_source(e))?;

        Ok(crate::OpendalFileLister::s3(op, bucket))
    }
}

/// `catalog` section.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogSection {
    #[serde(rename = "type")]
    pub kind: CatalogKind,
    #[serde(default)]
    pub uri: Option<String>,
    #[serde(default)]
    pub warehouse: Option<String>,
    /// Required for `rest`. The empty string means the catalog has no prefix
    /// (`/v1/transactions/commit`). Polaris uses the catalog name.
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub token: Option<String>,
    pub storage: StorageSection,
}

/// Optional per-table default Parquet settings for secondary indexes.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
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

/// One exposed table, keyed `namespace.table` in the file.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableSection {
    pub write_mode: WriteMode,
    #[serde(default = "default_true")]
    pub allow_mode_override: bool,
    #[serde(default)]
    pub primary_key: Option<Vec<String>>,
    #[serde(default)]
    pub read_tokens: Vec<String>,
    #[serde(default)]
    pub write_tokens: Vec<String>,
    #[serde(default)]
    pub index_defaults: Option<IndexDefaults>,
    #[serde(default)]
    pub parquet: Option<ParquetWriterConfig>,
}

/// Loaded server configuration. Tokens have already been expanded from the environment.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub server: ServerSection,
    pub catalog: CatalogSection,
    #[serde(default)]
    pub admin_tokens: Vec<String>,
    pub tables: BTreeMap<String, TableSection>,
}

impl ServerConfig {
    /// Parse YAML, substitute `${NAME}` from the process environment, and validate.
    pub fn from_yaml(text: &str) -> Result<Self> {
        Self::from_yaml_with(text, |name| std::env::var(name).ok())
    }

    /// Read a config file.
    pub fn from_path(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).map_err(ext("read config"))?;
        Self::from_yaml(&text)
    }

    /// Extract a map of table identifier to configured [`ParquetWriterConfig`] for exposed tables.
    pub fn table_parquet_configs(&self) -> HashMap<TableIdent, ParquetWriterConfig> {
        let mut map = HashMap::new();
        for (key, section) in &self.tables {
            if let Some(p) = &section.parquet
                && let Some((ns, tbl)) = key.split_once('.')
            {
                let ident = TableIdent::new(NamespaceIdent::new(ns.to_string()), tbl.to_string());
                map.insert(ident, p.clone());
            }
        }
        map
    }

    fn from_yaml_with(text: &str, get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let mut cfg: Self = serde_yaml::from_str(text).map_err(ext("parse config"))?;
        cfg.expand(&get)?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn expand(&mut self, get: &impl Fn(&str) -> Option<String>) -> Result<()> {
        expand_opt(&mut self.catalog.uri, get)?;
        expand_opt(&mut self.catalog.warehouse, get)?;
        expand_opt(&mut self.catalog.prefix, get)?;
        expand_opt(&mut self.catalog.token, get)?;
        expand_opt(&mut self.catalog.storage.endpoint, get)?;
        expand_opt(&mut self.catalog.storage.access_key_id, get)?;
        expand_opt(&mut self.catalog.storage.secret_access_key, get)?;
        expand_opt(&mut self.catalog.storage.region, get)?;
        expand_opt(&mut self.catalog.storage.warehouse_path, get)?;
        expand_list(&mut self.admin_tokens, get)?;
        for table in self.tables.values_mut() {
            if let Some(cols) = table.primary_key.as_mut() {
                expand_list(cols, get)?;
            }
            expand_list(&mut table.read_tokens, get)?;
            expand_list(&mut table.write_tokens, get)?;
        }
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        self.server
            .listen
            .parse::<std::net::SocketAddr>()
            .map_err(|_| invalid(format!("server.listen is not an address: {}", self.server.listen)))?;
        if self.server.workers == Some(0) {
            return Err(invalid("server.workers must be >= 1"));
        }
        if self.server.request_timeout_secs == 0 {
            return Err(invalid("server.request_timeout_secs must be >= 1"));
        }
        if self.server.max_json_bytes == 0 || self.server.max_rows == 0 {
            return Err(invalid("server.max_json_bytes and server.max_rows must be >= 1"));
        }
        if self.server.index_ring_depth == 0 || self.server.index_ring_depth > MAX_INDEX_RING_DEPTH {
            return Err(invalid(format!("server.index_ring_depth must be between 1 and {MAX_INDEX_RING_DEPTH}")));
        }
        if self.server.optimize.max_files_per_pass == 0 {
            return Err(invalid("server.optimize.max_files_per_pass must be >= 1"));
        }
        if !(0.0..=1.0).contains(&self.server.optimize.layout_scan_rate) {
            return Err(invalid("server.optimize.layout_scan_rate must be between 0 and 1"));
        }
        if !(0.0..=1.0).contains(&self.server.optimize.max_selectivity) {
            return Err(invalid("server.optimize.max_selectivity must be between 0 and 1"));
        }
        if self.server.optimize.promote_factor < 0.0 {
            return Err(invalid("server.optimize.promote_factor must be >= 0"));
        }
        if self.server.optimize.disable_windows == 0 {
            return Err(invalid("server.optimize.disable_windows must be >= 1"));
        }
        reject_empty_tokens("admin_tokens", &self.admin_tokens)?;
        match self.catalog.kind {
            CatalogKind::Rest => {
                if self.catalog.uri.as_deref().unwrap_or("").is_empty() {
                    return Err(invalid("catalog.uri is required for a rest catalog"));
                }
                if self.catalog.prefix.is_none() {
                    return Err(invalid(
                        "catalog.prefix is required for a rest catalog (use \"\" when the catalog has no prefix)",
                    ));
                }
            }
            CatalogKind::Memory => {
                if self.catalog.storage.kind != StorageKind::Local {
                    return Err(invalid("a memory catalog uses local storage"));
                }
                if self.catalog.storage.warehouse_path.as_deref().unwrap_or("").is_empty() {
                    return Err(invalid("catalog.storage.warehouse_path is required for a memory catalog"));
                }
            }
        }
        if self.catalog.token.as_deref() == Some("") {
            return Err(invalid("catalog.token is empty"));
        }
        if self.tables.is_empty() {
            return Err(invalid("tables must name at least one table"));
        }
        for (key, table) in &self.tables {
            let Some((ns, name)) = key.split_once('.') else {
                return Err(invalid(format!("table key {key:?} must be namespace.table")));
            };
            if ns.is_empty() || name.is_empty() || name.contains('.') || ns.contains('/') || name.contains('/') {
                return Err(invalid(format!("table key {key:?} must be a single namespace and table")));
            }
            reject_empty_tokens(&format!("{key} read_tokens"), &table.read_tokens)?;
            reject_empty_tokens(&format!("{key} write_tokens"), &table.write_tokens)?;
            let needs_key = table.write_mode != WriteMode::Append || table.allow_mode_override;
            match &table.primary_key {
                Some(cols) if cols.len() == 1 && !cols[0].is_empty() => {}
                None if !needs_key => {}
                Some(_) => return Err(invalid(format!("{key} primary_key must contain exactly one column"))),
                None => return Err(invalid(format!("{key} primary_key is required for this write mode"))),
            }
            if let Some(defaults) = &table.index_defaults {
                if defaults.page_size_bytes == Some(0) {
                    return Err(invalid(format!("{key} index_defaults.page_size_bytes must be > 0")));
                }
                if defaults.page_row_limit == Some(0) {
                    return Err(invalid(format!("{key} index_defaults.page_row_limit must be > 0")));
                }
                if defaults.row_group_size_bytes == Some(0) {
                    return Err(invalid(format!("{key} index_defaults.row_group_size_bytes must be > 0")));
                }
                if defaults.row_group_row_limit == Some(0) {
                    return Err(invalid(format!("{key} index_defaults.row_group_row_limit must be > 0")));
                }
            }
            if let Some(parquet) = &table.parquet {
                parquet.validate().map_err(|e| invalid(format!("{key} parquet: {}", e.message())))?;
            }
        }
        Ok(())
    }

    /// Install the process logger from [`ServerSection::log_level`].
    /// Call once, before [`crate::server::serve`]. `RUST_LOG` is not read.
    pub fn init_tracing(&mut self) -> Result<()> {
        self.apply_log_level_env()?;
        let directives = self.server.log_level.filter_directives();
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new(directives))
            .try_init()
            .map_err(|e| crate::error::unexpected(format!("init tracing: {e}")))?;
        tracing::info!(log_level = self.server.log_level.as_str(), "logging configured");
        Ok(())
    }

    /// `ICEBERG_LOG_LEVEL` overrides `server.log_level`. Unset or empty leaves the file value.
    pub fn apply_log_level_env(&mut self) -> Result<()> {
        if let Ok(value) = std::env::var("ICEBERG_LOG_LEVEL")
            && !value.trim().is_empty()
        {
            self.server.log_level = LogLevel::parse(&value)?;
        }
        Ok(())
    }

    /// `ICEBERG_OPTIMIZE=0|false` forces the loop off (query replicas). `1|true` forces it on.
    /// `ICEBERG_AUTO_INDEX` likewise forces `optimize.auto_index`.
    /// `ICEBERG_EXPIRE=0|false` forces `optimize.expire_interval_ms = 0`.
    pub fn apply_optimize_env(&mut self) {
        match std::env::var("ICEBERG_OPTIMIZE") {
            Ok(v) if v == "0" || v.eq_ignore_ascii_case("false") => self.server.optimize.enabled = false,
            Ok(v) if v == "1" || v.eq_ignore_ascii_case("true") => self.server.optimize.enabled = true,
            _ => {}
        }
        match std::env::var("ICEBERG_AUTO_INDEX") {
            Ok(v) if v == "0" || v.eq_ignore_ascii_case("false") => self.server.optimize.auto_index = false,
            Ok(v) if v == "1" || v.eq_ignore_ascii_case("true") => self.server.optimize.auto_index = true,
            _ => {}
        }
        match std::env::var("ICEBERG_EXPIRE") {
            Ok(v) if v == "0" || v.eq_ignore_ascii_case("false") => self.server.optimize.expire_interval_ms = 0,
            _ => {}
        }
    }

    /// Open the catalog and the committer described by this file.
    pub async fn connect(&self) -> Result<(Arc<dyn Catalog>, Arc<dyn TableCommitter>)> {
        match self.catalog.kind {
            CatalogKind::Memory => {
                let path = self.catalog.storage.warehouse_path.clone().unwrap_or_default();
                let catalog = MemoryCatalogBuilder::default()
                    .with_storage_factory(Arc::new(LocalFsStorageFactory))
                    .load("memory", std::collections::HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), path)]))
                    .await?;
                let catalog: Arc<dyn Catalog> = Arc::new(catalog);
                let committer: Arc<dyn TableCommitter> = Arc::new(CatalogSwapCommitter::new(catalog.clone()));
                Ok((catalog, committer))
            }
            CatalogKind::Rest => {
                let uri = self.catalog.uri.clone().unwrap_or_default();
                let prefix = self.catalog.prefix.clone().unwrap_or_default();
                let mut props = std::collections::HashMap::new();
                props.insert(iceberg_catalog_rest::REST_CATALOG_PROP_URI.to_string(), uri.clone());
                if let Some(w) = &self.catalog.warehouse {
                    props.insert(iceberg_catalog_rest::REST_CATALOG_PROP_WAREHOUSE.to_string(), w.clone());
                }
                if let Some(t) = &self.catalog.token {
                    props.insert("token".to_string(), t.clone());
                }
                if !prefix.is_empty() {
                    props.insert("prefix".to_string(), prefix.clone());
                }
                let factory: Arc<dyn iceberg::io::StorageFactory> = match self.catalog.storage.kind {
                    StorageKind::Local => Arc::new(LocalFsStorageFactory),
                    StorageKind::S3 => {
                        if let Some(v) = &self.catalog.storage.endpoint {
                            props.insert(S3_ENDPOINT.to_string(), v.clone());
                        }
                        if let Some(v) = &self.catalog.storage.access_key_id {
                            props.insert(S3_ACCESS_KEY_ID.to_string(), v.clone());
                        }
                        if let Some(v) = &self.catalog.storage.secret_access_key {
                            props.insert(S3_SECRET_ACCESS_KEY.to_string(), v.clone());
                        }
                        if let Some(v) = &self.catalog.storage.region {
                            props.insert(S3_REGION.to_string(), v.clone());
                        }
                        props.insert(
                            S3_PATH_STYLE_ACCESS.to_string(),
                            if self.catalog.storage.path_style_access { "true" } else { "false" }.to_string(),
                        );
                        if self.catalog.storage.access_key_id.is_some() {
                            props.insert(S3_DISABLE_CONFIG_LOAD.to_string(), "true".to_string());
                            props.insert(S3_DISABLE_EC2_METADATA.to_string(), "true".to_string());
                        }
                        Arc::new(iceberg_storage_opendal::OpenDalStorageFactory::S3 {
                            customized_credential_load: None,
                        })
                    }
                };
                let catalog = iceberg_catalog_rest::RestCatalogBuilder::default()
                    .with_storage_factory(factory)
                    .load("rest", props)
                    .await?;
                let catalog: Arc<dyn Catalog> = Arc::new(catalog);
                let mut committer = RestCommitter::new(&uri, (!prefix.is_empty()).then_some(prefix.as_str()));
                if let Some(t) = &self.catalog.token {
                    committer = committer.with_token(t.clone());
                }
                Ok((catalog, Arc::new(committer)))
            }
        }
    }
}

fn reject_empty_tokens(what: &str, tokens: &[String]) -> Result<()> {
    if tokens.iter().any(|t| t.is_empty()) {
        return Err(invalid(format!("{what} contains an empty token")));
    }
    Ok(())
}

fn expand_list(list: &mut [String], get: &impl Fn(&str) -> Option<String>) -> Result<()> {
    for item in list {
        *item = expand_with(item, get)?;
    }
    Ok(())
}

fn expand_opt(value: &mut Option<String>, get: &impl Fn(&str) -> Option<String>) -> Result<()> {
    if let Some(v) = value {
        *v = expand_with(v, get)?;
    }
    Ok(())
}

fn expand_with(input: &str, get: &impl Fn(&str) -> Option<String>) -> Result<String> {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            return Err(invalid(format!("unclosed environment substitution in {input:?}")));
        };
        let name = &after[..end];
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(invalid(format!("invalid environment variable name {name:?}")));
        }
        let val = get(name).ok_or_else(|| invalid(format!("environment variable {name} is not set")))?;
        out.push_str(&val);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rest_shell(tables: &str) -> String {
        format!(
            r#"
server:
  listen: "127.0.0.1:8080"
catalog:
  type: rest
  uri: "http://localhost:8181"
  warehouse: "wh"
  prefix: ""
  storage:
    type: local
tables:
{tables}
"#
        )
    }

    #[test]
    fn expands_environment_values() {
        let text = r#"
server:
  listen: "127.0.0.1:8080"
catalog:
  type: rest
  uri: "http://localhost:8181"
  warehouse: "wh"
  prefix: "wh"
  token: "${CATALOG_TOKEN_FOR_TEST}"
  storage:
    type: local
admin_tokens: ["${ADMIN_TOKEN_FOR_TEST}"]
tables:
  "ns.orders":
    write_mode: append
    allow_mode_override: false
"#;
        let cfg = ServerConfig::from_yaml_with(text, |name| match name {
            "CATALOG_TOKEN_FOR_TEST" => Some("catalog-secret".into()),
            "ADMIN_TOKEN_FOR_TEST" => Some("admin-secret".into()),
            _ => None,
        })
        .unwrap();
        assert_eq!(cfg.catalog.token.as_deref(), Some("catalog-secret"));
        assert_eq!(cfg.admin_tokens, vec!["admin-secret".to_string()]);
    }

    #[test]
    fn unset_variable_fails() {
        let text = rest_shell(
            r#"
  "ns.orders":
    write_mode: append
    allow_mode_override: false
    read_tokens: ["${MISSING_CONFIG_TOKEN}"]
"#,
        );
        let err = ServerConfig::from_yaml_with(&text, |_| None).unwrap_err();
        assert!(err.to_string().contains("MISSING_CONFIG_TOKEN"), "{err}");
    }

    #[test]
    fn merge_mode_requires_one_primary_key() {
        let text = rest_shell(
            r#"
  "ns.orders":
    write_mode: merge_on_read
"#,
        );
        assert!(ServerConfig::from_yaml(&text).is_err());
    }

    #[test]
    fn override_on_append_requires_a_key() {
        let missing = rest_shell(
            r#"
  "ns.orders":
    write_mode: append
    allow_mode_override: true
"#,
        );
        assert!(ServerConfig::from_yaml(&missing).is_err());
        let present = rest_shell(
            r#"
  "ns.orders":
    write_mode: append
    allow_mode_override: true
    primary_key: ["id"]
"#,
        );
        assert!(ServerConfig::from_yaml(&present).is_ok());
        let locked = rest_shell(
            r#"
  "ns.orders":
    write_mode: append
    allow_mode_override: false
"#,
        );
        assert!(ServerConfig::from_yaml(&locked).is_ok());
    }

    #[test]
    fn optimize_defaults_off() {
        let cfg = ServerConfig::from_yaml(&rest_shell(
            r#"
  "ns.orders":
    write_mode: append
    allow_mode_override: false
"#,
        ))
        .unwrap();
        assert!(!cfg.server.optimize.enabled);
        assert_eq!(cfg.server.log_level, LogLevel::Info);
        assert_eq!(cfg.server.optimize.max_files_per_pass, 8);
        assert_eq!(cfg.server.optimize.min_delete_files, 8);
        assert!(!cfg.server.optimize.auto_index);
        assert_eq!(cfg.server.optimize.max_auto_indexes, 2);
        assert_eq!(cfg.server.optimize.min_query_samples, 32);
        assert_eq!(cfg.server.optimize.rewrite_manifests_plan_us, 10_000);
        assert_eq!(cfg.server.optimize.expire_interval_ms, 0);
        assert_eq!(cfg.server.index_ring_depth, DEFAULT_INDEX_RING_DEPTH);
    }

    #[test]
    fn index_ring_depth_is_bounded() {
        let ok = r#"
server:
  listen: "127.0.0.1:8080"
  index_ring_depth: 8
catalog:
  type: rest
  uri: "http://localhost:8181"
  warehouse: "wh"
  prefix: ""
  storage:
    type: local
tables:
  "ns.orders":
    write_mode: append
    allow_mode_override: false
"#;
        let cfg = ServerConfig::from_yaml(ok).unwrap();
        assert_eq!(cfg.server.index_ring_depth, 8);
        for bad in [0, MAX_INDEX_RING_DEPTH + 1] {
            let text = ok.replace("index_ring_depth: 8", &format!("index_ring_depth: {bad}"));
            assert!(ServerConfig::from_yaml(&text).is_err(), "depth {bad} should be rejected");
        }
    }

    #[test]
    fn log_level_is_this_process_only() {
        assert_eq!(
            LogLevel::Info.filter_directives(),
            "warn,iceberg_index_ext=info,iceberg_rest_server=info,tower_http=info"
        );
        assert_eq!(
            LogLevel::Debug.filter_directives(),
            "warn,iceberg_index_ext=debug,iceberg_rest_server=debug,tower_http=debug"
        );
        assert_eq!(LogLevel::parse("WARN").unwrap(), LogLevel::Warn);
        assert!(LogLevel::parse("verbose").is_err());
        for level in [LogLevel::Error, LogLevel::Warn, LogLevel::Info, LogLevel::Debug, LogLevel::Trace] {
            tracing_subscriber::EnvFilter::try_new(level.filter_directives()).expect("directives");
        }

        let text = rest_shell(
            r#"
  "ns.orders":
    write_mode: append
    allow_mode_override: false
"#,
        )
        .replacen("listen: \"127.0.0.1:8080\"", "listen: \"127.0.0.1:8080\"\n  log_level: warn", 1);
        let cfg = ServerConfig::from_yaml(&text).unwrap();
        assert_eq!(cfg.server.log_level, LogLevel::Warn);
        let bad = text.replace("log_level: warn", "log_level: verbose");
        assert!(ServerConfig::from_yaml(&bad).is_err());
    }

    #[test]
    fn rejects_nested_namespace_keys() {
        let text = rest_shell(
            r#"
  "a.b.c":
    write_mode: append
    allow_mode_override: false
"#,
        );
        let err = ServerConfig::from_yaml(&text).unwrap_err();
        assert!(err.to_string().contains("a.b.c"), "{err}");
    }

    #[test]
    fn parses_index_defaults() {
        let text = rest_shell(
            r#"
  "ns.orders":
    write_mode: append
    allow_mode_override: false
    index_defaults:
      page_size_bytes: 65536
      page_row_limit: 1000
      row_group_size_bytes: 8388608
      row_group_row_limit: 50000
"#,
        );
        let cfg = ServerConfig::from_yaml(&text).unwrap();
        let table = cfg.tables.get("ns.orders").unwrap();
        let defaults = table.index_defaults.as_ref().unwrap();
        assert_eq!(defaults.page_size_bytes, Some(65536));
        assert_eq!(defaults.page_row_limit, Some(1000));
        assert_eq!(defaults.row_group_size_bytes, Some(8388608));
        assert_eq!(defaults.row_group_row_limit, Some(50000));

        let bad_zero = text.replace("page_size_bytes: 65536", "page_size_bytes: 0");
        assert!(ServerConfig::from_yaml(&bad_zero).is_err());
    }

    #[test]
    fn parses_parquet_config() {
        let text = rest_shell(
            r#"
  "ns.orders":
    write_mode: append
    allow_mode_override: false
    parquet:
      page_size_bytes: 65536
      page_row_limit: 1000
      row_group_size_bytes: 67108864
      row_group_row_limit: 100000
      dict_size_bytes: 2097152
      compression_codec: zstd
      compression_level: 3
      enforce: true
"#,
        );
        let cfg = ServerConfig::from_yaml(&text).unwrap();
        let table = cfg.tables.get("ns.orders").unwrap();
        let p = table.parquet.as_ref().unwrap();
        assert_eq!(p.page_size_bytes, Some(65536));
        assert_eq!(p.page_row_limit, Some(1000));
        assert_eq!(p.row_group_size_bytes, Some(67108864));
        assert_eq!(p.row_group_row_limit, Some(100000));
        assert_eq!(p.dict_size_bytes, Some(2097152));
        assert_eq!(p.compression_codec.as_deref(), Some("zstd"));
        assert_eq!(p.compression_level, Some(3));
        assert!(p.enforce);

        let bad_zero = text.replace("page_size_bytes: 65536", "page_size_bytes: 0");
        assert!(ServerConfig::from_yaml(&bad_zero).is_err());

        let bad_codec = text.replace("compression_codec: zstd", "compression_codec: nonexistent_codec");
        assert!(ServerConfig::from_yaml(&bad_codec).is_err());
    }
}
