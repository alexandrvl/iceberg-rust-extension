//! Snapshot health and the policy that picks a data-compaction action.
//!
//! The HTTP loop lives in `server`. This module is usable from `index-core` tests.

mod cost;

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use std::cmp::Ordering;

use futures::{StreamExt, TryStreamExt};
use iceberg::Result;
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataFileFormat, Datum, ManifestContentType, ManifestFile};
use iceberg::table::Table;

use crate::error::mutex_lock;
use crate::maintenance::{DataCompactionOptions, RewriteOrder};
use crate::point_reader::file_has_offset_index;
use crate::snapshot::MANIFEST_BINPACK_MIN_MANIFESTS;

pub use cost::{FileCost, IndexCostEstimate, IndexCostPolicy, collect_file_costs, estimate_index, recommend_index};

/// File counts of the current snapshot, plus whether the dominant file can be point-read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableHealth {
    pub snapshot_id: Option<i64>,
    pub data_files: usize,
    pub delete_files: usize,
    pub files_with_deletes: usize,
    pub small_files: usize,
    pub total_bytes: u64,
    pub dominant_bytes: u64,
    pub dominant_path: Option<String>,
    pub dominant_has_offset_index: bool,
    /// Live data-file row count from the file plan (sum of `record_count`).
    pub live_rows: u64,
    /// Manifest-list length of the current snapshot.
    pub manifests: usize,
    /// Snapshots in table metadata. Not a scan of delete files.
    pub snapshot_count: usize,
    /// `total_bytes / data_files`, or 0 when the snapshot has no data files.
    pub mean_file_bytes: u64,
    /// Partition whose source-column upper bound is greatest.
    /// `None` when the spec is unpartitioned: the open partition is the whole table.
    pub open_partition: Option<String>,
}

/// Cached [`inspect_table`] result. Hits when the table UUID and snapshot id match.
#[derive(Default)]
pub struct TableHealthCache {
    inner: Mutex<HashMap<String, (i64, TableHealth)>>,
}

impl TableHealthCache {
    /// Return a cached health or plan files and store the result.
    ///
    /// # Errors
    ///
    /// Returns an error when the snapshot file plan cannot be read.
    pub async fn get_or_inspect(&self, table: &Table, small_file_bytes: Option<u64>) -> Result<TableHealth> {
        let uuid = table.metadata().uuid().to_string();
        if let Some(sid) = table.metadata().current_snapshot_id() {
            let hit = mutex_lock(&self.inner, "table health")?.get(&uuid).cloned();
            if let Some((cached, health)) = hit
                && cached == sid
            {
                return Ok(health);
            }
        }
        let health = inspect_table(table, small_file_bytes).await?;
        if let Some(sid) = health.snapshot_id {
            mutex_lock(&self.inner, "table health")?.insert(uuid, (sid, health.clone()));
        }
        Ok(health)
    }
}

impl TableHealth {
    /// True when one file holds at least 90% of snapshot bytes.
    pub fn dominant_share_high(&self) -> bool {
        self.total_bytes > 0 && self.dominant_bytes.saturating_mul(10) >= self.total_bytes.saturating_mul(9)
    }
}

/// Default input-byte cap for one optimizer compaction pass (512 MiB).
pub const DEFAULT_MAX_BYTES_PER_PASS: u64 = 512 << 20;

/// A maintain-role tick rewrites manifests when the list is longer than this.
/// The cold-plan trigger stays for every other role.
pub const MAINTAINER_MANIFEST_REWRITE_MIN: usize = 50;

/// Prometheus threshold for data-file count. This crate does not alert on it.
pub const HEALTH_DATA_FILES_THRESHOLD: u64 = 100;

/// Prometheus threshold for manifest count. This crate does not alert on it.
pub const HEALTH_MANIFESTS_THRESHOLD: u64 = 100;

/// Knobs the optimizer uses to pick [`OptimizeAction`]. Server config maps onto this.
#[derive(Debug, Clone)]
pub struct OptimizePolicy {
    pub min_files_with_deletes: usize,
    pub min_delete_files: usize,
    pub max_files_per_pass: usize,
    /// `None` is no byte cap. The product default is [`DEFAULT_MAX_BYTES_PER_PASS`].
    pub max_bytes_per_pass: Option<u64>,
    pub small_file_bytes: Option<u64>,
    pub layout_scan_rate: f64,
    pub backoff_conflicts: u32,
    /// Rewrite manifests when a cold plan's p50 `plan_us` is at least this (µs). `0` disables.
    pub rewrite_manifests_plan_us: u64,
    /// Maintainer tick: rewrite when [`TableHealth::manifests`] exceeds
    /// [`MAINTAINER_MANIFEST_REWRITE_MIN`], with no query traffic required.
    pub maintain_manifest_rewrite: bool,
}

impl Default for OptimizePolicy {
    fn default() -> Self {
        Self {
            min_files_with_deletes: 8,
            min_delete_files: 8,
            max_files_per_pass: 8,
            max_bytes_per_pass: Some(DEFAULT_MAX_BYTES_PER_PASS),
            small_file_bytes: Some(32 << 20),
            layout_scan_rate: 0.05,
            backoff_conflicts: 3,
            rewrite_manifests_plan_us: 10_000,
            maintain_manifest_rewrite: false,
        }
    }
}

/// Rolling request features that feed [`decide`].
#[derive(Debug, Clone, Default)]
pub struct FlightWindow {
    pub queries: u32,
    /// Queries in the window whose lookup dropped at least one stale pointer.
    pub queries_with_stale: u32,
    /// Queries whose index lagged the base snapshot (`catchup_files > 0`).
    pub queries_with_catchup: u32,
    pub layout_scans: u32,
    pub conflicts: u32,
    pub writes: u32,
    pub write_p50_ms: Option<f64>,
    pub index_entries: u64,
    pub plan_cached: u32,
    pub plan_us_p50: Option<u64>,
}

impl FlightWindow {
    /// Share of queries that saw a stale pointer. Zero when the window has no queries.
    pub fn stale_query_rate(&self) -> f64 {
        if self.queries == 0 {
            0.0
        } else {
            f64::from(self.queries_with_stale) / f64::from(self.queries)
        }
    }

    pub fn layout_scan_rate(&self) -> f64 {
        if self.queries == 0 {
            0.0
        } else {
            f64::from(self.layout_scans) / f64::from(self.queries)
        }
    }

    pub fn plan_cached_rate(&self) -> f64 {
        if self.queries == 0 {
            0.0
        } else {
            f64::from(self.plan_cached) / f64::from(self.queries)
        }
    }
}

/// What one optimizer tick should run. `Skip` makes no commit.
#[derive(Debug, Clone, PartialEq)]
pub enum OptimizeAction {
    Skip,
    CompactData(DataCompactionOptions),
    /// Pack small manifests. No data-file rewrite.
    RewriteManifests,
}

/// Plan files of `table`'s current snapshot and summarise them.
///
/// # Errors
///
/// Returns an error when the snapshot file plan cannot be read.
pub async fn inspect_table(table: &Table, small_file_bytes: Option<u64>) -> Result<TableHealth> {
    let Some(current) = table.metadata().current_snapshot().cloned() else {
        return Ok(TableHealth::default());
    };
    let tasks: Vec<FileScanTask> = table
        .scan()
        .snapshot_id(current.snapshot_id())
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await?;
    let mut data: HashSet<String> = HashSet::new();
    let mut deletes: HashSet<String> = HashSet::new();
    let mut with_deletes: HashSet<String> = HashSet::new();
    let mut small_files = 0usize;
    let mut total_bytes = 0u64;
    let mut dominant_bytes = 0u64;
    let mut dominant_path = None;
    let mut live_rows = 0u64;
    let target = crate::arrow_util::target_file_size_bytes(table, None);
    let current_seq = current.sequence_number();
    for t in &tasks {
        let path = t.data_file_path().to_string();
        let size = t.file_size_in_bytes();
        if data.insert(path.clone()) {
            total_bytes += size;
            live_rows += t.record_count().unwrap_or(0);
            if size >= dominant_bytes {
                dominant_bytes = size;
                dominant_path = Some(path.clone());
            }
            // `Some` enables a size pack. The cutoff is the table target, not the
            // option's number. Files this snapshot added are still being revised.
            if small_file_bytes.is_some() && size < target && t.data_sequence_number() != Some(current_seq) {
                small_files += 1;
            }
        }
        // Deletes are counted at every size. `small_file_bytes` only feeds the size-pack
        // branch. A delete pass rewrites these files; the replacement has no deletes.
        if !t.deletes().is_empty() {
            with_deletes.insert(path);
        }
        for d in t.deletes() {
            deletes.insert(d.file_path.clone());
        }
    }
    let files_with_deletes = with_deletes.len();
    let mut dominant_has_offset_index = true;
    if let Some(path) = &dominant_path {
        let size = dominant_bytes;
        let parquet = tasks
            .iter()
            .any(|t| t.data_file_path() == path && t.data_file_format() == DataFileFormat::Parquet);
        dominant_has_offset_index = parquet && file_has_offset_index(table.file_io(), path, size).await?;
    }
    let list = table.manifest_list_reader(&current).load().await?;
    let manifests = list.entries().len();
    let manifest_files: Vec<ManifestFile> = list.entries().to_vec();
    let open_partition = open_partition(table, manifest_files, &tasks).await?;
    let data_files = data.len();
    Ok(TableHealth {
        snapshot_id: Some(current.snapshot_id()),
        data_files,
        delete_files: deletes.len(),
        files_with_deletes,
        small_files,
        total_bytes,
        dominant_bytes,
        dominant_path,
        dominant_has_offset_index,
        live_rows,
        manifests,
        snapshot_count: table.metadata().snapshots().count(),
        mean_file_bytes: if data_files == 0 { 0 } else { total_bytes / data_files as u64 },
        open_partition,
    })
}

/// `None` when the default spec is unpartitioned. Otherwise the partition of the
/// live file whose upper bound on the first partition source is greatest.
async fn open_partition(table: &Table, manifests: Vec<ManifestFile>, tasks: &[FileScanTask]) -> Result<Option<String>> {
    let spec = table.metadata().default_partition_spec();
    if spec.is_unpartitioned() {
        return Ok(None);
    }
    let Some(part_field) = spec.fields().first() else {
        return Ok(None);
    };
    let source_id = part_field.source_id;
    let data: Vec<ManifestFile> = manifests.into_iter().filter(|m| m.content == ManifestContentType::Data).collect();
    let mut best: Option<(Datum, String)> = None;
    let mut loaded = futures::stream::iter(data)
        .map(|mf| {
            let reader = table.manifest_reader();
            async move { reader.read(&mf).await }
        })
        .buffer_unordered(16);
    while let Some(manifest) = loaded.try_next().await? {
        for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
            let file = entry.data_file();
            let Some(bound) = file.upper_bounds().get(&source_id) else {
                continue;
            };
            let path = file.file_path().to_string();
            let replace = match &best {
                None => true,
                Some((prev, _)) => matches!(bound.partial_cmp(prev), Some(Ordering::Greater)),
            };
            if replace {
                best = Some((bound.clone(), path));
            }
        }
    }
    if let Some((_, path)) = &best
        && let Some(task) = tasks.iter().find(|t| t.data_file_path() == path)
        && let Some(partition) = task.partition()
    {
        return Ok(Some(render_partition(partition)));
    }
    Ok(greatest_partition(tasks))
}

fn render_partition(partition: &iceberg::spec::Struct) -> String {
    partition
        .fields()
        .iter()
        .map(|field| match field.as_ref().and_then(iceberg::spec::Literal::as_primitive_literal) {
            Some(lit) => format!("{lit:?}"),
            None => "null".to_string(),
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn greatest_partition(tasks: &[FileScanTask]) -> Option<String> {
    let mut best: Option<(iceberg::spec::PrimitiveLiteral, String)> = None;
    for task in tasks {
        let Some(partition) = task.partition() else {
            continue;
        };
        let Some(lit) = partition
            .fields()
            .first()
            .and_then(|field| field.as_ref())
            .and_then(iceberg::spec::Literal::as_primitive_literal)
        else {
            continue;
        };
        let label = render_partition(partition);
        let replace = match &best {
            None => true,
            Some((prev, _)) => matches!(lit.partial_cmp(prev), Some(Ordering::Greater)),
        };
        if replace {
            best = Some((lit, label));
        }
    }
    best.map(|(_, label)| label)
}

/// Pick a compact action from health and the recent request window. Does not I/O.
pub fn decide(health: &TableHealth, policy: &OptimizePolicy, flight: &FlightWindow) -> OptimizeAction {
    if flight.conflicts >= policy.backoff_conflicts && policy.backoff_conflicts > 0 {
        return OptimizeAction::Skip;
    }
    let layout = (health.dominant_share_high() && !health.dominant_has_offset_index)
        || (flight.layout_scan_rate() >= policy.layout_scan_rate && policy.layout_scan_rate > 0.0 && health.dominant_path.is_some());
    if layout && let Some(path) = &health.dominant_path {
        return OptimizeAction::CompactData(DataCompactionOptions {
            rewrite_files_with_deletes: false,
            small_file_bytes: None,
            max_files: Some(1),
            max_bytes: policy.max_bytes_per_pass,
            rewrite_order: RewriteOrder::SizeAsc,
            force_paths: vec![path.clone()],
        });
    }
    let by_deletes = health.files_with_deletes >= policy.min_files_with_deletes || health.delete_files >= policy.min_delete_files;
    if by_deletes {
        return OptimizeAction::CompactData(DataCompactionOptions {
            rewrite_files_with_deletes: true,
            // Size pack is the next branch. A delete pass must not use this threshold
            // to skip a large file that still has deletes.
            small_file_bytes: None,
            max_files: Some(policy.max_files_per_pass.max(1)),
            max_bytes: policy.max_bytes_per_pass,
            rewrite_order: RewriteOrder::DeletesDesc,
            force_paths: Vec::new(),
        });
    }
    if policy.small_file_bytes.is_some() && health.small_files >= 2 {
        return OptimizeAction::CompactData(DataCompactionOptions {
            rewrite_files_with_deletes: false,
            // `Some` enables the pack. The cutoff is the table target, counted in `inspect_table`.
            small_file_bytes: policy.small_file_bytes,
            max_files: Some(policy.max_files_per_pass.max(1)),
            max_bytes: policy.max_bytes_per_pass,
            rewrite_order: RewriteOrder::SizeAsc,
            force_paths: Vec::new(),
        });
    }
    // Own commit. A compaction due above still takes this tick.
    if policy.maintain_manifest_rewrite && health.manifests > MAINTAINER_MANIFEST_REWRITE_MIN {
        return OptimizeAction::RewriteManifests;
    }
    if health.manifests > MANIFEST_BINPACK_MIN_MANIFESTS
        && policy.rewrite_manifests_plan_us > 0
        && flight.queries > 0
        && flight.plan_cached_rate() < 0.5
        && flight.plan_us_p50.unwrap_or(0) >= policy.rewrite_manifests_plan_us
    {
        return OptimizeAction::RewriteManifests;
    }
    OptimizeAction::Skip
}

#[cfg(test)]
mod tests {
    use super::*;

    fn health(files_with_deletes: usize, delete_files: usize, small_files: usize, total: u64, dominant: u64, offset: bool) -> TableHealth {
        TableHealth {
            snapshot_id: Some(1),
            data_files: 10,
            delete_files,
            files_with_deletes,
            small_files,
            total_bytes: total,
            dominant_bytes: dominant,
            dominant_path: Some("s3://t/data.parquet".into()),
            dominant_has_offset_index: offset,
            live_rows: 10_000,
            manifests: 1,
            snapshot_count: 1,
            mean_file_bytes: 10,
            open_partition: None,
        }
    }

    #[test]
    fn maintainer_rewrites_a_long_manifest_list_without_queries() {
        let mut h = health(0, 0, 0, 100, 20, true);
        h.manifests = MAINTAINER_MANIFEST_REWRITE_MIN + 1;
        let policy = OptimizePolicy {
            maintain_manifest_rewrite: true,
            rewrite_manifests_plan_us: 0,
            small_file_bytes: None,
            ..OptimizePolicy::default()
        };
        assert_eq!(decide(&h, &policy, &FlightWindow::default()), OptimizeAction::RewriteManifests);
        let quiet = OptimizePolicy {
            maintain_manifest_rewrite: false,
            rewrite_manifests_plan_us: 0,
            small_file_bytes: None,
            ..OptimizePolicy::default()
        };
        assert_eq!(decide(&h, &quiet, &FlightWindow::default()), OptimizeAction::Skip);
    }

    #[test]
    fn compaction_takes_the_tick_ahead_of_a_long_manifest_list() {
        let mut h = health(0, 8, 0, 100, 20, true);
        h.manifests = MAINTAINER_MANIFEST_REWRITE_MIN + 1;
        let policy = OptimizePolicy {
            maintain_manifest_rewrite: true,
            ..OptimizePolicy::default()
        };
        assert!(matches!(decide(&h, &policy, &FlightWindow::default()), OptimizeAction::CompactData(_)));
    }

    #[test]
    fn rewrite_manifests_when_cold_plan_is_slow() {
        let mut h = health(0, 0, 0, 100, 20, true);
        h.manifests = MANIFEST_BINPACK_MIN_MANIFESTS + 1;
        let flight = FlightWindow {
            queries: 8,
            plan_cached: 1,
            plan_us_p50: Some(20_000),
            ..FlightWindow::default()
        };
        assert_eq!(decide(&h, &OptimizePolicy::default(), &flight), OptimizeAction::RewriteManifests);
    }

    #[test]
    fn skips_when_below_threshold() {
        let h = health(2, 2, 0, 100, 20, true);
        assert_eq!(decide(&h, &OptimizePolicy::default(), &FlightWindow::default()), OptimizeAction::Skip);
    }

    #[test]
    fn compact_when_enough_delete_files() {
        let h = health(3, 8, 0, 100, 20, true);
        match decide(&h, &OptimizePolicy::default(), &FlightWindow::default()) {
            OptimizeAction::CompactData(opts) => {
                assert!(opts.rewrite_files_with_deletes);
                assert_eq!(opts.max_files, Some(8));
                assert_eq!(opts.small_file_bytes, None);
                assert_eq!(opts.max_bytes, Some(DEFAULT_MAX_BYTES_PER_PASS));
                assert_eq!(opts.rewrite_order, RewriteOrder::DeletesDesc);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn layout_rewrite_when_dominant_lacks_offset_index() {
        let h = health(0, 0, 0, 100, 95, false);
        match decide(&h, &OptimizePolicy::default(), &FlightWindow::default()) {
            OptimizeAction::CompactData(opts) => {
                assert_eq!(opts.force_paths, vec!["s3://t/data.parquet".to_string()]);
                assert_eq!(opts.max_files, Some(1));
                assert!(!opts.rewrite_files_with_deletes);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn backoff_on_conflicts() {
        let h = health(20, 20, 0, 100, 20, true);
        let flight = FlightWindow {
            conflicts: 3,
            ..FlightWindow::default()
        };
        assert_eq!(decide(&h, &OptimizePolicy::default(), &flight), OptimizeAction::Skip);
    }

    #[test]
    fn small_files_binpack() {
        let h = health(0, 0, 4, 100, 20, true);
        match decide(&h, &OptimizePolicy::default(), &FlightWindow::default()) {
            OptimizeAction::CompactData(opts) => {
                assert_eq!(opts.small_file_bytes, Some(32 << 20));
                assert!(!opts.rewrite_files_with_deletes);
                assert_eq!(opts.max_bytes, Some(DEFAULT_MAX_BYTES_PER_PASS));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn zero_small_file_bytes_does_not_size_pack() {
        let h = health(0, 0, 4, 100, 20, true);
        let policy = OptimizePolicy {
            small_file_bytes: None,
            ..OptimizePolicy::default()
        };
        assert_eq!(decide(&h, &policy, &FlightWindow::default()), OptimizeAction::Skip);
    }
}
