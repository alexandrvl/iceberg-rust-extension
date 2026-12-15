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

/// Proposed windowed-ingestion defaults. Byte values are retained input, not compressed file size.
pub(crate) const DEFAULT_INGEST_WINDOW_MS: u64 = 20;
pub(crate) const DEFAULT_BUCKET_MAX_ROWS: u64 = 50_000;
pub(crate) const DEFAULT_BUCKET_MAX_BYTES: u64 = 8_388_608;
pub(crate) const DEFAULT_BUCKET_MAX_REQUESTS: u64 = 256;
pub(crate) const DEFAULT_INGEST_RING_DEPTH: u64 = 3;
pub(crate) const DEFAULT_BUCKET_MAX_TABLES: u64 = 8;
pub(crate) const DEFAULT_TABLE_MAX_RETAINED_BYTES: u64 = 25_165_824;
pub(crate) const DEFAULT_DECODE_POOL_BYTES: u64 = 67_108_864;
pub(crate) const DEFAULT_RETAINED_POOL_BYTES: u64 = 134_217_728;
pub(crate) const DEFAULT_FLUSH_POOL_BYTES: u64 = 268_435_456;
pub(crate) const DEFAULT_SCRATCH_PER_FLUSH_BYTES: u64 = 134_217_728;
pub(crate) const DEFAULT_MAX_DECODERS: u64 = 8;
pub(crate) const DEFAULT_MAX_CONCURRENT_FLUSHES: u64 = 2;
pub(crate) const DEFAULT_FLUSH_TIMEOUT_MS: u64 = 60_000;
pub(crate) const DEFAULT_DRAIN_TIMEOUT_MS: u64 = 30_000;

fn default_ingest_window_ms() -> u64 {
    DEFAULT_INGEST_WINDOW_MS
}
fn default_bucket_max_rows() -> u64 {
    DEFAULT_BUCKET_MAX_ROWS
}
fn default_bucket_max_bytes() -> u64 {
    DEFAULT_BUCKET_MAX_BYTES
}
fn default_bucket_max_requests() -> u64 {
    DEFAULT_BUCKET_MAX_REQUESTS
}
fn default_ingest_ring_depth() -> u64 {
    DEFAULT_INGEST_RING_DEPTH
}
fn default_bucket_max_tables() -> u64 {
    DEFAULT_BUCKET_MAX_TABLES
}
fn default_table_max_retained_bytes() -> u64 {
    DEFAULT_TABLE_MAX_RETAINED_BYTES
}
fn default_decode_pool_bytes() -> u64 {
    DEFAULT_DECODE_POOL_BYTES
}
fn default_retained_pool_bytes() -> u64 {
    DEFAULT_RETAINED_POOL_BYTES
}
fn default_flush_pool_bytes() -> u64 {
    DEFAULT_FLUSH_POOL_BYTES
}
fn default_scratch_per_flush_bytes() -> u64 {
    DEFAULT_SCRATCH_PER_FLUSH_BYTES
}
fn default_max_decoders() -> u64 {
    DEFAULT_MAX_DECODERS
}
fn default_max_concurrent_flushes() -> u64 {
    DEFAULT_MAX_CONCURRENT_FLUSHES
}
fn default_flush_timeout_ms() -> u64 {
    DEFAULT_FLUSH_TIMEOUT_MS
}
fn default_drain_timeout_ms() -> u64 {
    DEFAULT_DRAIN_TIMEOUT_MS
}
fn default_buffer_modes() -> Vec<WriteMode> {
    vec![WriteMode::Append, WriteMode::MergeOnRead]
}

/// What a buffered merge does with a repeated incoming primary key.
/// Appends ignore this. It is not a uniqueness check against stored rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnDuplicate {
    /// Reject the whole incoming request when any key repeats inside it or the open batch.
    #[default]
    RejectRequest,
    /// Coalesce identical full rows. Reject the whole request if any repeated key differs.
    RejectConflictingValues,
    /// Keep the earliest admitted full row for each key.
    FirstWins,
    /// Keep the latest admitted full row for each key.
    LastWins,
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

fn default_max_bytes_per_pass() -> Option<u64> {
    Some(crate::optimize::DEFAULT_MAX_BYTES_PER_PASS)
}

/// Background data compaction. Off unless `enabled` is true.
/// Ingest and query roles force it off. The maintain role forces it on.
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
    /// Input-byte cap for one compaction pass. `0` disables the cap.
    /// The first file is still rewritten when it is larger than the cap.
    /// Default 512 MiB. Delete compaction does not use `small_file_bytes`.
    #[serde(default = "default_max_bytes_per_pass")]
    pub max_bytes_per_pass: Option<u64>,
    /// `Some` turns on a size pack of files under `write.target-file-size-bytes`
    /// (512 MiB when that property is absent), excluding the current snapshot.
    /// The number is not the ceiling. `0` disables the pack. Default on.
    /// A delete pass rewrites files with deletes at any size.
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
            max_bytes_per_pass: default_max_bytes_per_pass(),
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
            max_bytes_per_pass: self.max_bytes_per_pass.filter(|n| *n > 0),
            small_file_bytes: self.small_file_bytes.filter(|n| *n > 0),
            layout_scan_rate: self.layout_scan_rate,
            backoff_conflicts: self.backoff_conflicts,
            rewrite_manifests_plan_us: self.rewrite_manifests_plan_us,
            maintain_manifest_rewrite: false,
        }
    }
}

/// Which work this process accepts. Unset `ICEBERG_ROLE` is [`ProcessRole::All`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProcessRole {
    /// Writes, queries, and whatever `server.optimize` says. Single-process deployments.
    #[default]
    All,
    /// Windowed ingest. No background compaction, expiry, or orphan cleanup.
    Ingest,
    /// Lookups only. No writes and no maintenance loop.
    Query,
    /// Data compaction, index compaction, snapshot expiry, and orphan removal.
    /// No client writes and no ingest ring.
    Maintain,
}

impl ProcessRole {
    pub fn as_str(self) -> &'static str {
        match self {
            ProcessRole::All => "all",
            ProcessRole::Ingest => "ingest",
            ProcessRole::Query => "query",
            ProcessRole::Maintain => "maintain",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        let value = value.trim();
        if value.is_empty() || value.eq_ignore_ascii_case("all") {
            return Ok(ProcessRole::All);
        }
        if value.eq_ignore_ascii_case("ingest") {
            return Ok(ProcessRole::Ingest);
        }
        if value.eq_ignore_ascii_case("query") {
            return Ok(ProcessRole::Query);
        }
        if value.eq_ignore_ascii_case("maintain") || value.eq_ignore_ascii_case("maintenance") {
            return Ok(ProcessRole::Maintain);
        }
        Err(invalid(format!("ICEBERG_ROLE must be all, ingest, query, or maintain, got {value:?}")))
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
    /// Background compaction. Default off. The maintain role turns it on; ingest and query turn it off.
    #[serde(default)]
    pub optimize: OptimizeSection,
    /// Windowed ingestion settings. Omitted `enabled` does not select a route.
    /// The write path does not read this yet; linger still groups every table.
    #[serde(default)]
    pub ingest_buffer: IngestBufferSection,
}

/// Process-wide windowed ingestion settings. `shared_group` is table-only.
///
/// Missing `enabled` is not `false`: the table inherits, and if the server omits it too the
/// route stays legacy. Pool fields cannot be set per table.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestBufferSection {
    /// `None` means unset. `Some(false)` is strict single-request writes. `Some(true)` is the ring.
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default = "default_ingest_window_ms")]
    pub window_ms: u64,
    #[serde(default = "default_bucket_max_rows")]
    pub bucket_max_rows: u64,
    #[serde(default = "default_bucket_max_bytes")]
    pub bucket_max_bytes: u64,
    #[serde(default = "default_bucket_max_requests")]
    pub bucket_max_requests: u64,
    /// Reusable bucket slots for one private table or one named group. Not [`ServerSection::index_ring_depth`].
    #[serde(default = "default_ingest_ring_depth")]
    pub ring_depth: u64,
    #[serde(default = "default_bucket_max_tables")]
    pub bucket_max_tables: u64,
    #[serde(default = "default_table_max_retained_bytes")]
    pub table_max_retained_bytes: u64,
    #[serde(default = "default_buffer_modes")]
    pub buffer_modes: Vec<WriteMode>,
    #[serde(default)]
    pub on_duplicate: OnDuplicate,
    #[serde(default = "default_decode_pool_bytes")]
    pub decode_pool_bytes: u64,
    #[serde(default = "default_retained_pool_bytes")]
    pub retained_pool_bytes: u64,
    #[serde(default = "default_flush_pool_bytes")]
    pub flush_pool_bytes: u64,
    #[serde(default = "default_scratch_per_flush_bytes")]
    pub scratch_per_flush_bytes: u64,
    #[serde(default = "default_max_decoders")]
    pub max_decoders: u64,
    #[serde(default = "default_max_concurrent_flushes")]
    pub max_concurrent_flushes: u64,
    #[serde(default = "default_flush_timeout_ms")]
    pub flush_timeout_ms: u64,
    #[serde(default = "default_drain_timeout_ms")]
    pub drain_timeout_ms: u64,
}

impl Default for IngestBufferSection {
    fn default() -> Self {
        Self {
            enabled: None,
            window_ms: default_ingest_window_ms(),
            bucket_max_rows: default_bucket_max_rows(),
            bucket_max_bytes: default_bucket_max_bytes(),
            bucket_max_requests: default_bucket_max_requests(),
            ring_depth: default_ingest_ring_depth(),
            bucket_max_tables: default_bucket_max_tables(),
            table_max_retained_bytes: default_table_max_retained_bytes(),
            buffer_modes: default_buffer_modes(),
            on_duplicate: OnDuplicate::RejectRequest,
            decode_pool_bytes: default_decode_pool_bytes(),
            retained_pool_bytes: default_retained_pool_bytes(),
            flush_pool_bytes: default_flush_pool_bytes(),
            scratch_per_flush_bytes: default_scratch_per_flush_bytes(),
            max_decoders: default_max_decoders(),
            max_concurrent_flushes: default_max_concurrent_flushes(),
            flush_timeout_ms: default_flush_timeout_ms(),
            drain_timeout_ms: default_drain_timeout_ms(),
        }
    }
}

/// Per-table windowed ingestion overrides. Process pool fields are rejected here.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableIngestSection {
    #[serde(default)]
    pub enabled: Option<bool>,
    /// Nonempty table-only ring name. Absent means a private ring when this table is enabled.
    #[serde(default)]
    pub shared_group: Option<String>,
    #[serde(default)]
    pub window_ms: Option<u64>,
    #[serde(default)]
    pub bucket_max_rows: Option<u64>,
    #[serde(default)]
    pub bucket_max_bytes: Option<u64>,
    #[serde(default)]
    pub bucket_max_requests: Option<u64>,
    #[serde(default)]
    pub ring_depth: Option<u64>,
    #[serde(default)]
    pub bucket_max_tables: Option<u64>,
    #[serde(default)]
    pub table_max_retained_bytes: Option<u64>,
    /// Replaces the server list. It is not appended to it.
    #[serde(default)]
    pub buffer_modes: Option<Vec<WriteMode>>,
    #[serde(default)]
    pub on_duplicate: Option<OnDuplicate>,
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
    /// Table route and ring overrides. Omitted `enabled` inherits the server value.
    #[serde(default)]
    pub ingest_buffer: TableIngestSection,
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
    /// Set from `ICEBERG_ROLE` in [`Self::apply_process_env`]. Not a YAML field.
    #[serde(skip, default)]
    pub role: ProcessRole,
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
        // Route resolution is part of startup. The write handler does not read the plan yet.
        self.resolve_ingest()?;
        Ok(())
    }

    /// One route per table and one physical ring per enabled private table or shared name.
    /// Behavior is described in `docs/DESIGN.md` (windowed HTTP ingestion).
    pub(crate) fn resolve_ingest(&self) -> Result<super::ingest::IngestPlan> {
        super::ingest::resolve(self)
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

    /// `ICEBERG_OPTIMIZE=0|false` forces the loop off. `1|true` forces it on.
    /// `ICEBERG_AUTO_INDEX` likewise forces `optimize.auto_index`.
    /// `ICEBERG_EXPIRE=0|false` forces `optimize.expire_interval_ms = 0`.
    /// A millisecond count belongs to [`Self::apply_process_env`].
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

    /// Apply `ICEBERG_ROLE` and the maintenance overrides, then lock the role.
    ///
    /// `ingest` keeps the YAML ingest ring and refuses compaction and expiry.
    /// `query` serves lookups only. `maintain` runs compaction, index compaction,
    /// expiry, and orphan removal, and does not accept client writes.
    /// Explicit `ICEBERG_OPTIMIZE` / `ICEBERG_AUTO_INDEX` apply before the role lock,
    /// so a split role cannot be talked out of its job by the shared YAML.
    pub fn apply_process_env(&mut self) -> Result<()> {
        let role = match std::env::var("ICEBERG_ROLE") {
            Err(_) => ProcessRole::All,
            Ok(value) => ProcessRole::parse(&value)?,
        };
        self.apply_role(role);
        self.apply_optimize_env();
        self.apply_maintenance_numbers()?;
        if let Some(workers) = env_u64("ICEBERG_WORKERS")? {
            if workers == 0 {
                return Err(invalid("ICEBERG_WORKERS must be >= 1"));
            }
            self.server.workers = Some(workers as usize);
        }
        // Role wins over the shared file and over ICEBERG_OPTIMIZE on the split roles.
        self.apply_role(self.role);
        Ok(())
    }

    /// Install `role` without reading the environment. The second call from
    /// [`Self::apply_process_env`] does not clear expiry numbers on `maintain`.
    pub fn apply_role(&mut self, role: ProcessRole) {
        self.role = role;
        match role {
            ProcessRole::All => {}
            ProcessRole::Ingest => self.clear_maintenance(),
            ProcessRole::Query => {
                self.clear_maintenance();
                self.disable_ingest();
            }
            ProcessRole::Maintain => {
                self.server.optimize.enabled = true;
                self.server.optimize.auto_index = false;
                self.disable_ingest();
            }
        }
    }

    /// Drop every switch that starts a compact, expire, or orphan loop.
    fn clear_maintenance(&mut self) {
        let opt = &mut self.server.optimize;
        opt.enabled = false;
        opt.auto_index = false;
        opt.expire_interval_ms = 0;
        opt.expire_max_age_ms = None;
        opt.expire_retain_last = None;
        opt.orphan_max_age_ms = None;
        opt.small_file_bytes = Some(0);
    }

    fn disable_ingest(&mut self) {
        self.server.ingest_buffer.enabled = Some(false);
        for table in self.tables.values_mut() {
            table.ingest_buffer.enabled = Some(false);
        }
    }

    fn apply_maintenance_numbers(&mut self) -> Result<()> {
        if let Some(ms) = env_u64("ICEBERG_EXPIRE")? {
            self.server.optimize.expire_interval_ms = ms;
        }
        if let Some(ms) = env_u64("ICEBERG_EXPIRE_MAX_AGE_MS")? {
            self.server.optimize.expire_max_age_ms = Some(ms);
        }
        if let Some(n) = env_u64("ICEBERG_EXPIRE_RETAIN_LAST")? {
            self.server.optimize.expire_retain_last = Some(n as usize);
        }
        if let Some(ms) = env_u64("ICEBERG_ORPHAN_MAX_AGE_MS")? {
            self.server.optimize.orphan_max_age_ms = Some(ms);
        }
        if let Some(bytes) = env_u64("ICEBERG_SMALL_FILE_BYTES")? {
            self.server.optimize.small_file_bytes = Some(bytes);
        }
        if let Some(ms) = env_u64("ICEBERG_OPTIMIZE_INTERVAL_MS")? {
            if ms < 1000 {
                return Err(invalid("ICEBERG_OPTIMIZE_INTERVAL_MS must be >= 1000"));
            }
            self.server.optimize.interval_ms = ms;
        }
        if let Some(ms) = env_u64("ICEBERG_OPTIMIZE_COOLDOWN_MS")? {
            self.server.optimize.cooldown_ms = ms;
        }
        if let Some(n) = env_u64("ICEBERG_OPTIMIZE_MAX_FILES")? {
            if n == 0 {
                return Err(invalid("ICEBERG_OPTIMIZE_MAX_FILES must be >= 1"));
            }
            self.server.optimize.max_files_per_pass = n as usize;
        }
        if let Some(bytes) = env_u64("ICEBERG_OPTIMIZE_MAX_BYTES")? {
            self.server.optimize.max_bytes_per_pass = Some(bytes);
        }
        if let Some(depth) = env_u64("ICEBERG_INDEX_RING_DEPTH")? {
            if depth == 0 || depth > MAX_INDEX_RING_DEPTH as u64 {
                return Err(invalid(format!("ICEBERG_INDEX_RING_DEPTH must be between 1 and {MAX_INDEX_RING_DEPTH}")));
            }
            self.server.index_ring_depth = depth as usize;
        }
        Ok(())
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

/// Integer environment values. Empty, `true`, and `false` are ignored so boolean
/// forms of `ICEBERG_EXPIRE` stay with [`ServerConfig::apply_optimize_env`].
fn env_u64(name: &str) -> Result<Option<u64>> {
    let Ok(raw) = std::env::var(name) else {
        return Ok(None);
    };
    let value = raw.trim();
    if value.is_empty() || value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("false") {
        return Ok(None);
    }
    value
        .parse::<u64>()
        .map(Some)
        .map_err(|_| invalid(format!("{name} must be an integer, got {value:?}")))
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

    /// Restore process environment after a test. `set_var` is process-wide.
    struct EnvGuard {
        _lock: std::sync::MutexGuard<'static, ()>,
        saved: Vec<(&'static str, Option<String>)>,
    }

    fn env_lock() -> &'static std::sync::Mutex<()> {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        &LOCK
    }

    impl EnvGuard {
        fn set(pairs: &[(&'static str, &str)]) -> Self {
            let lock = env_lock().lock().unwrap();
            let saved = pairs.iter().map(|(key, _)| (*key, std::env::var(key).ok())).collect();
            for (key, value) in pairs {
                // Edition 2024 makes set_var unsafe because it races other threads.
                // The mutex above is the only caller in this module.
                unsafe { std::env::set_var(key, value) };
            }
            Self { _lock: lock, saved }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (key, previous) in &self.saved {
                unsafe {
                    match previous {
                        Some(value) => std::env::set_var(key, value),
                        None => std::env::remove_var(key),
                    }
                }
            }
        }
    }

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
        assert_eq!(cfg.server.optimize.max_bytes_per_pass, Some(crate::optimize::DEFAULT_MAX_BYTES_PER_PASS));
        assert_eq!(
            cfg.server.optimize.policy().max_bytes_per_pass,
            Some(crate::optimize::DEFAULT_MAX_BYTES_PER_PASS)
        );
        assert_eq!(cfg.server.optimize.min_delete_files, 8);
        assert!(!cfg.server.optimize.auto_index);
        assert_eq!(cfg.server.optimize.max_auto_indexes, 2);
        assert_eq!(cfg.server.optimize.min_query_samples, 32);
        assert_eq!(cfg.server.optimize.rewrite_manifests_plan_us, 10_000);
        assert_eq!(cfg.server.optimize.expire_interval_ms, 0);
        assert_eq!(cfg.server.index_ring_depth, DEFAULT_INDEX_RING_DEPTH);
        assert_eq!(cfg.role, ProcessRole::All);
    }

    #[test]
    fn process_role_splits_ingest_query_and_maintenance() {
        let yaml = r#"
server:
  listen: "127.0.0.1:8080"
  optimize:
    enabled: true
    auto_index: true
    expire_interval_ms: 15000
  ingest_buffer:
    enabled: true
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
    ingest_buffer:
      enabled: true
"#;
        let mut ingest = ServerConfig::from_yaml(yaml).unwrap();
        ingest.apply_role(ProcessRole::Ingest);
        assert_eq!(ingest.role, ProcessRole::Ingest);
        assert!(!ingest.server.optimize.enabled);
        assert!(!ingest.server.optimize.auto_index);
        assert_eq!(ingest.server.optimize.expire_interval_ms, 0);
        assert_eq!(ingest.server.optimize.orphan_max_age_ms, None);
        assert_eq!(ingest.server.optimize.small_file_bytes, Some(0));
        assert_eq!(ingest.tables["ns.orders"].ingest_buffer.enabled, Some(true));

        let mut query = ServerConfig::from_yaml(yaml).unwrap();
        query.apply_role(ProcessRole::Query);
        assert!(!query.server.optimize.enabled);
        assert_eq!(query.server.ingest_buffer.enabled, Some(false));
        assert_eq!(query.tables["ns.orders"].ingest_buffer.enabled, Some(false));

        let mut maintain = ServerConfig::from_yaml(yaml).unwrap();
        maintain.server.optimize.enabled = false;
        maintain.server.optimize.expire_interval_ms = 300_000;
        maintain.server.optimize.orphan_max_age_ms = Some(3_600_000);
        maintain.apply_role(ProcessRole::Maintain);
        assert!(maintain.server.optimize.enabled);
        assert!(!maintain.server.optimize.auto_index);
        assert_eq!(maintain.server.optimize.expire_interval_ms, 300_000);
        assert_eq!(maintain.server.optimize.orphan_max_age_ms, Some(3_600_000));
        assert_eq!(maintain.tables["ns.orders"].ingest_buffer.enabled, Some(false));

        assert_eq!(ProcessRole::parse("maintenance").unwrap(), ProcessRole::Maintain);
        assert!(ProcessRole::parse("writer").is_err());
    }

    /// The load-test file leaves `optimize.enabled` true for `--single`. The ingest
    /// container must still end with every maintenance switch off, even if the
    /// maintainer's environment variables are present in the process.
    #[test]
    fn ingest_role_ignores_shared_optimize_and_maintainer_env() {
        let yaml = r#"
server:
  listen: "127.0.0.1:8080"
  optimize:
    enabled: true
    auto_index: true
    expire_interval_ms: 15000
    small_file_bytes: 33554432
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
    ingest_buffer:
      enabled: true
"#;
        let _env = EnvGuard::set(&[
            ("ICEBERG_ROLE", "ingest"),
            ("ICEBERG_OPTIMIZE", "true"),
            ("ICEBERG_AUTO_INDEX", "1"),
            ("ICEBERG_EXPIRE", "300000"),
            ("ICEBERG_EXPIRE_MAX_AGE_MS", "3600000"),
            ("ICEBERG_EXPIRE_RETAIN_LAST", "20"),
            ("ICEBERG_ORPHAN_MAX_AGE_MS", "3600000"),
            ("ICEBERG_SMALL_FILE_BYTES", "33554432"),
        ]);
        let mut cfg = ServerConfig::from_yaml(yaml).unwrap();
        assert!(cfg.server.optimize.enabled);
        cfg.apply_process_env().unwrap();
        assert_eq!(cfg.role, ProcessRole::Ingest);
        assert!(!cfg.server.optimize.enabled);
        assert!(!cfg.server.optimize.auto_index);
        assert_eq!(cfg.server.optimize.expire_interval_ms, 0);
        assert_eq!(cfg.server.optimize.expire_max_age_ms, None);
        assert_eq!(cfg.server.optimize.expire_retain_last, None);
        assert_eq!(cfg.server.optimize.orphan_max_age_ms, None);
        assert_eq!(cfg.server.optimize.small_file_bytes, Some(0));
        assert_eq!(cfg.tables["ns.orders"].ingest_buffer.enabled, Some(true));
    }

    #[test]
    fn maintain_role_keeps_a_slow_compaction_cadence() {
        let yaml = r#"
server:
  listen: "127.0.0.1:8080"
  index_ring_depth: 16
  optimize:
    enabled: true
    interval_ms: 30000
    cooldown_ms: 15000
    max_files_per_pass: 8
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
    ingest_buffer:
      enabled: true
"#;
        let _env = EnvGuard::set(&[
            ("ICEBERG_ROLE", "maintain"),
            ("ICEBERG_OPTIMIZE_INTERVAL_MS", "300000"),
            ("ICEBERG_OPTIMIZE_COOLDOWN_MS", "300000"),
            ("ICEBERG_OPTIMIZE_MAX_FILES", "4"),
            ("ICEBERG_INDEX_RING_DEPTH", "2"),
            ("ICEBERG_SMALL_FILE_BYTES", "0"),
            ("ICEBERG_EXPIRE", "1800000"),
            ("ICEBERG_EXPIRE_MAX_AGE_MS", "7200000"),
            ("ICEBERG_EXPIRE_RETAIN_LAST", "100"),
            ("ICEBERG_ORPHAN_MAX_AGE_MS", "7200000"),
        ]);
        let mut cfg = ServerConfig::from_yaml(yaml).unwrap();
        cfg.apply_process_env().unwrap();
        assert_eq!(cfg.role, ProcessRole::Maintain);
        assert!(cfg.server.optimize.enabled);
        assert!(!cfg.server.optimize.auto_index);
        assert_eq!(cfg.server.optimize.interval_ms, 300_000);
        assert_eq!(cfg.server.optimize.cooldown_ms, 300_000);
        assert_eq!(cfg.server.optimize.max_files_per_pass, 4);
        assert_eq!(cfg.server.optimize.small_file_bytes, Some(0));
        assert_eq!(cfg.server.optimize.policy().small_file_bytes, None);
        assert_eq!(
            cfg.server.optimize.policy().max_bytes_per_pass,
            Some(crate::optimize::DEFAULT_MAX_BYTES_PER_PASS)
        );
        assert_eq!(cfg.server.optimize.expire_interval_ms, 1_800_000);
        assert_eq!(cfg.server.optimize.expire_max_age_ms, Some(7_200_000));
        assert_eq!(cfg.server.optimize.expire_retain_last, Some(100));
        assert_eq!(cfg.server.optimize.orphan_max_age_ms, Some(7_200_000));
        assert_eq!(cfg.server.index_ring_depth, 2);
        assert_eq!(cfg.server.ingest_buffer.enabled, Some(false));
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
