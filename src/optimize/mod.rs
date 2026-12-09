//! Snapshot health and the policy that picks a data-compaction action.
//!
//! The HTTP loop lives in `server`. This module is usable from `index-core` tests.

mod cost;

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use futures::TryStreamExt;
use iceberg::Result;
use iceberg::scan::FileScanTask;
use iceberg::spec::DataFileFormat;
use iceberg::table::Table;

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
}

/// Cached [`inspect_table`] result. Hits when the table UUID and snapshot id match.
#[derive(Default)]
pub struct TableHealthCache {
    inner: Mutex<HashMap<String, (i64, TableHealth)>>,
}

impl TableHealthCache {
    /// Return a cached health or plan files and store the result.
    pub async fn get_or_inspect(&self, table: &Table, small_file_bytes: Option<u64>) -> Result<TableHealth> {
        let uuid = table.metadata().uuid().to_string();
        if let Some(sid) = table.metadata().current_snapshot_id() {
            let hit = self.inner.lock().unwrap().get(&uuid).cloned();
            if let Some((cached, health)) = hit
                && cached == sid
            {
                return Ok(health);
            }
        }
        let health = inspect_table(table, small_file_bytes).await?;
        if let Some(sid) = health.snapshot_id {
            self.inner.lock().unwrap().insert(uuid, (sid, health.clone()));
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

/// Knobs the optimizer uses to pick [`OptimizeAction`]. Server config maps onto this.
#[derive(Debug, Clone)]
pub struct OptimizePolicy {
    pub min_files_with_deletes: usize,
    pub min_delete_files: usize,
    pub max_files_per_pass: usize,
    pub small_file_bytes: Option<u64>,
    pub layout_scan_rate: f64,
    pub backoff_conflicts: u32,
    /// Rewrite manifests when a cold plan's p50 `plan_us` is at least this (µs). `0` disables.
    pub rewrite_manifests_plan_us: u64,
}

impl Default for OptimizePolicy {
    fn default() -> Self {
        Self {
            min_files_with_deletes: 8,
            min_delete_files: 8,
            max_files_per_pass: 8,
            small_file_bytes: Some(32 << 20),
            layout_scan_rate: 0.05,
            backoff_conflicts: 3,
            rewrite_manifests_plan_us: 10_000,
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
            if small_file_bytes.is_some_and(|lim| size < lim) {
                small_files += 1;
            }
        }
        // Match `compact_data_once`: when `small_file_bytes` is set, already-compacted files at
        // or above that limit are left alone on background delete passes, so counting their
        // deletes here would make `decide` emit no-op CompactData passes and starve Skip work.
        if small_file_bytes.is_none_or(|lim| size < lim) {
            if !t.deletes().is_empty() {
                with_deletes.insert(path);
            }
            for d in t.deletes() {
                deletes.insert(d.file_path.clone());
            }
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
    let manifests = table.manifest_list_reader(&current).load().await?.entries().len();
    Ok(TableHealth {
        snapshot_id: Some(current.snapshot_id()),
        data_files: data.len(),
        delete_files: deletes.len(),
        files_with_deletes,
        small_files,
        total_bytes,
        dominant_bytes,
        dominant_path,
        dominant_has_offset_index,
        live_rows,
        manifests,
    })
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
            rewrite_order: RewriteOrder::SizeAsc,
            force_paths: vec![path.clone()],
        });
    }
    let by_deletes = health.files_with_deletes >= policy.min_files_with_deletes || health.delete_files >= policy.min_delete_files;
    if by_deletes {
        return OptimizeAction::CompactData(DataCompactionOptions {
            rewrite_files_with_deletes: true,
            small_file_bytes: policy.small_file_bytes,
            max_files: Some(policy.max_files_per_pass.max(1)),
            rewrite_order: RewriteOrder::DeletesDesc,
            force_paths: Vec::new(),
        });
    }
    if policy.small_file_bytes.is_some() && health.small_files >= 2 {
        return OptimizeAction::CompactData(DataCompactionOptions {
            rewrite_files_with_deletes: false,
            small_file_bytes: policy.small_file_bytes,
            max_files: Some(policy.max_files_per_pass.max(1)),
            rewrite_order: RewriteOrder::SizeAsc,
            force_paths: Vec::new(),
        });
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
        }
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
            }
            other => panic!("{other:?}"),
        }
    }
}
