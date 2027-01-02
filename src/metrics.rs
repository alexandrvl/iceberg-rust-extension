//! Per-table ring of recent write/query samples plus Prometheus histograms.
//!
//! Shared by the HTTP server and the Postgres process. The ring feeds
//! [`crate::optimize::decide`]. Counters and histograms are scraped from `GET /metrics`
//! in Prometheus text format (`text/plain; version=0.0.4`).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Mutex;

use iceberg::spec::Datum;
use prometheus::{Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGaugeVec, Opts, Registry, TextEncoder};
#[cfg(feature = "pg")]
use serde_json::{Value, json};

use crate::error::mutex_lock;
use crate::optimize::FlightWindow;
use crate::query::LookupStats;

/// Prometheus content type scrapers must send.
#[cfg(feature = "pg")]
pub(crate) const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

const CAP: usize = 256;
const KEY_CAP: usize = 64;

/// Seconds. Writes under the compact lock can sit in the 1–30s range.
const WRITE_BUCKETS: [f64; 14] = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0];
/// Seconds. Query stages are often sub-millisecond on a warm plan.
const QUERY_BUCKETS: [f64; 14] = [0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0];

#[derive(Clone)]
enum Sample {
    Query {
        layout_scan: bool,
        used_index: bool,
        column: String,
        keys: Vec<Datum>,
        catchup_files: usize,
        stale_pointers: usize,
        scan_routed_files: usize,
        point_read_files: usize,
        plan_cached: bool,
        plan_us: u64,
    },
    Write {
        conflict: bool,
        duration_ms: f64,
        index_entries: u64,
    },
}

/// One write sample for [`FlightRing::record_write`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct WriteSample {
    pub conflict: bool,
    pub error: bool,
    pub duration_ms: f64,
    pub prepare_ms: f64,
    pub lock_wait_ms: f64,
    pub mutate_ms: f64,
    pub index_entries: u64,
    pub attempts: u32,
    pub rows: u64,
}

/// Equality-query history of one column in the ring.
#[derive(Debug, Clone, Default)]
pub(crate) struct ColumnHistory {
    pub queries: u32,
    pub used_index: u32,
    pub layout_scans: u32,
    pub catchup: u32,
    pub scan_routed_no_point: u32,
    pub key_counts: Vec<usize>,
    pub replay: Vec<Vec<Datum>>,
}

impl ColumnHistory {
    pub(crate) fn median_keys(&self) -> usize {
        if self.key_counts.is_empty() {
            return 0;
        }
        let mut v = self.key_counts.clone();
        v.sort_unstable();
        v[self.key_counts.len() / 2]
    }
}

struct Prom {
    registry: Registry,
    write_stage: HistogramVec,
    write_attempts: HistogramVec,
    write_requests: IntCounterVec,
    write_conflicts: IntCounterVec,
    write_errors: IntCounterVec,
    write_rows: IntCounterVec,
    write_index_entries: IntCounterVec,
    query_stage: HistogramVec,
    query_requests: IntCounterVec,
    query_layout_scans: IntCounterVec,
    query_used_index: IntCounterVec,
    query_catchup_files: IntCounterVec,
    query_footer_hits: IntCounterVec,
    query_footer_misses: IntCounterVec,
    optimize_stage: HistogramVec,
    optimize_runs: IntCounterVec,
    optimize_failures: IntCounterVec,
    optimize_skips: IntCounterVec,
    index_compact_duration: HistogramVec,
    index_compact_runs: IntCounterVec,
    index_compact_failures: IntCounterVec,
    index_compact_files_rewritten: IntCounterVec,
    index_compact_files_kept: IntCounterVec,
    ingest_admissions: IntCounterVec,
    ingest_rejections: IntCounterVec,
    ingest_seals: IntCounterVec,
    ingest_flushes: IntCounterVec,
    ingest_catalog_attempts: IntCounterVec,
    ingest_flush_index_entries: IntCounterVec,
    ingest_flush_rows: IntCounterVec,
    ingest_pool_high_water: IntGaugeVec,
    table_data_files: IntGaugeVec,
    table_mean_file_bytes: IntGaugeVec,
    table_manifests: IntGaugeVec,
    table_snapshots: IntGaugeVec,
    table_delete_files: IntGaugeVec,
    table_data_files_threshold: IntGaugeVec,
    table_manifests_threshold: IntGaugeVec,
    table_delete_files_threshold: IntGaugeVec,
    table_open_partition: IntGaugeVec,
    process_up: IntGaugeVec,
}

impl Prom {
    fn new() -> iceberg::Result<Self> {
        let registry = Registry::new();
        let write_stage = hist(
            "iceberg_index_write_stage_duration_seconds",
            "Write request duration by stage (prepare, lock_wait, mutate, total).",
            &["table", "stage"],
            &WRITE_BUCKETS,
            &registry,
        )?;
        let write_attempts = hist(
            "iceberg_index_write_attempts",
            "Commit attempts per write request. Greater than 1 after a conflict retry.",
            &["table"],
            &[1.0, 2.0, 3.0, 4.0, 5.0, 8.0],
            &registry,
        )?;
        Ok(Self {
            write_stage,
            write_attempts,
            write_requests: counter(
                "iceberg_index_write_requests_total",
                "Write requests that finished (ok, conflict, or error).",
                &["table"],
                &registry,
            )?,
            write_conflicts: counter(
                "iceberg_index_write_conflicts_total",
                "Write requests that failed with a catalog commit conflict.",
                &["table"],
                &registry,
            )?,
            write_errors: counter(
                "iceberg_index_write_errors_total",
                "Write requests that failed for a reason other than conflict.",
                &["table"],
                &registry,
            )?,
            write_rows: counter("iceberg_index_write_rows_total", "Incoming rows on successful writes.", &["table"], &registry)?,
            write_index_entries: counter(
                "iceberg_index_write_index_entries_total",
                "Index entries written on successful writes.",
                &["table"],
                &registry,
            )?,
            query_stage: hist(
                "iceberg_index_query_stage_duration_seconds",
                "Lookup duration by stage (plan, index, point_read, data_scan, total).",
                &["table", "stage"],
                &QUERY_BUCKETS,
                &registry,
            )?,
            query_requests: counter(
                "iceberg_index_query_requests_total",
                "Key-lookup requests that finished.",
                &["table"],
                &registry,
            )?,
            query_layout_scans: counter(
                "iceberg_index_query_layout_scans_total",
                "Lookups that scanned because the dominant file has no offset index.",
                &["table"],
                &registry,
            )?,
            query_used_index: counter(
                "iceberg_index_query_used_index_total",
                "Lookups that used a secondary index.",
                &["table"],
                &registry,
            )?,
            query_catchup_files: counter(
                "iceberg_index_query_catchup_files_total",
                "Base files scanned because the index lagged the snapshot.",
                &["table"],
                &registry,
            )?,
            query_footer_hits: counter(
                "iceberg_index_query_footer_hits_total",
                "Parquet footers served from the metadata cache.",
                &["table"],
                &registry,
            )?,
            query_footer_misses: counter(
                "iceberg_index_query_footer_misses_total",
                "Parquet footers loaded from storage.",
                &["table"],
                &registry,
            )?,
            optimize_stage: hist(
                "iceberg_index_optimize_stage_duration_seconds",
                "Background data compact / manifest rewrite duration by stage (lock_wait, total).",
                &["table", "stage"],
                &WRITE_BUCKETS,
                &registry,
            )?,
            optimize_runs: counter(
                "iceberg_index_optimize_runs_total",
                "Optimizer ticks that ran a compact or manifest rewrite (ok or fail).",
                &["table"],
                &registry,
            )?,
            optimize_failures: counter(
                "iceberg_index_optimize_failures_total",
                "Optimizer ticks that returned an error.",
                &["table"],
                &registry,
            )?,
            optimize_skips: counter(
                "iceberg_index_optimize_skips_total",
                "Optimizer ticks that decided Skip.",
                &["table"],
                &registry,
            )?,
            index_compact_duration: hist(
                "iceberg_index_index_compact_duration_seconds",
                "Background index compaction duration.",
                &["table"],
                &WRITE_BUCKETS,
                &registry,
            )?,
            index_compact_runs: counter(
                "iceberg_index_index_compact_runs_total",
                "Background index compaction attempts.",
                &["table"],
                &registry,
            )?,
            index_compact_failures: counter(
                "iceberg_index_index_compact_failures_total",
                "Background index compaction attempts that failed.",
                &["table"],
                &registry,
            )?,
            index_compact_files_rewritten: counter(
                "iceberg_index_index_compact_files_rewritten_total",
                "Index files removed because their bucket was rewritten.",
                &["table"],
                &registry,
            )?,
            index_compact_files_kept: counter(
                "iceberg_index_index_compact_files_kept_total",
                "Index files left on their existing paths by a bucket rewrite.",
                &["table"],
                &registry,
            )?,
            ingest_admissions: counter(
                "iceberg_index_ingest_admissions_total",
                "Requests admitted to a ring. One event per request, not per waiter.",
                &["table", "group", "mode"],
                &registry,
            )?,
            ingest_rejections: counter(
                "iceberg_index_ingest_rejections_total",
                "Requests refused before or instead of a base submission.",
                &["table", "group", "mode", "reason"],
                &registry,
            )?,
            ingest_seals: counter(
                "iceberg_index_ingest_seals_total",
                "Physical buckets sealed. One event per slot generation.",
                &["group", "reason"],
                &registry,
            )?,
            ingest_flushes: counter(
                "iceberg_index_ingest_flushes_total",
                "Terminal outcomes of one destination batch. Not multiplied by waiters.",
                &["table", "group", "mode", "outcome"],
                &registry,
            )?,
            ingest_catalog_attempts: counter(
                "iceberg_index_ingest_catalog_attempts_total",
                "Sink calls for a destination flush, including conflict retries.",
                &["table"],
                &registry,
            )?,
            ingest_flush_index_entries: counter(
                "iceberg_index_ingest_flush_index_entries_total",
                "Index entries from one successful destination flush, counted once.",
                &["table"],
                &registry,
            )?,
            ingest_flush_rows: counter(
                "iceberg_index_ingest_flush_rows_total",
                "Rows written by one successful destination flush, counted once.",
                &["table"],
                &registry,
            )?,
            ingest_pool_high_water: gauge(
                "iceberg_index_ingest_pool_high_water_bytes",
                "Peak bytes held in an ingestion ledger pool. This is the ledger, not process RSS.",
                &["pool"],
                &registry,
            )?,
            table_data_files: gauge(
                "iceberg_index_table_data_files",
                "Live data files in the current snapshot.",
                &["table"],
                &registry,
            )?,
            table_mean_file_bytes: gauge(
                "iceberg_index_table_mean_file_bytes",
                "Mean live data-file size in bytes.",
                &["table"],
                &registry,
            )?,
            table_manifests: gauge(
                "iceberg_index_table_manifests",
                "Manifests in the current snapshot's manifest list.",
                &["table"],
                &registry,
            )?,
            table_snapshots: gauge("iceberg_index_table_snapshots", "Snapshots in table metadata.", &["table"], &registry)?,
            table_delete_files: gauge(
                "iceberg_index_table_delete_files",
                "Delete files referenced by the current snapshot. Counted from the file plan, not by reading delete files.",
                &["table"],
                &registry,
            )?,
            table_data_files_threshold: gauge(
                "iceberg_index_table_data_files_threshold",
                "Prometheus alert input for data-file count. This process does not alert.",
                &["table"],
                &registry,
            )?,
            table_manifests_threshold: gauge(
                "iceberg_index_table_manifests_threshold",
                "Prometheus alert input for manifest count. This process does not alert.",
                &["table"],
                &registry,
            )?,
            table_delete_files_threshold: gauge(
                "iceberg_index_table_delete_files_threshold",
                "Prometheus alert input for delete-file count, equal to min_delete_files. This process does not alert.",
                &["table"],
                &registry,
            )?,
            table_open_partition: gauge(
                "iceberg_index_table_open_partition",
                "1 for the open partition. partition=\"table\" is the whole table when the spec is unpartitioned.",
                &["table", "partition"],
                &registry,
            )?,
            process_up: gauge(
                "iceberg_index_metrics_process_up",
                "1 while this process is serving its metrics registry.",
                &["role", "instance"],
                &registry,
            )?,
            registry,
        })
    }
}

fn gauge(name: &'static str, help: &'static str, labels: &[&str], registry: &Registry) -> iceberg::Result<IntGaugeVec> {
    let v = IntGaugeVec::new(Opts::new(name, help), labels).map_err(crate::error::ext(&format!("prometheus {name}")))?;
    registry
        .register(Box::new(v.clone()))
        .map_err(crate::error::ext(&format!("prometheus register {name}")))?;
    Ok(v)
}

fn hist(name: &'static str, help: &'static str, labels: &[&str], buckets: &[f64], registry: &Registry) -> iceberg::Result<HistogramVec> {
    let v = HistogramVec::new(HistogramOpts::new(name, help).buckets(buckets.to_vec()), labels).map_err(crate::error::ext(&format!("prometheus {name}")))?;
    registry
        .register(Box::new(v.clone()))
        .map_err(crate::error::ext(&format!("prometheus register {name}")))?;
    Ok(v)
}

fn counter(name: &'static str, help: &'static str, labels: &[&str], registry: &Registry) -> iceberg::Result<IntCounterVec> {
    let v = IntCounterVec::new(Opts::new(name, help), labels).map_err(crate::error::ext(&format!("prometheus {name}")))?;
    registry
        .register(Box::new(v.clone()))
        .map_err(crate::error::ext(&format!("prometheus register {name}")))?;
    Ok(v)
}

/// Role and listen identity stamped onto producer exposition.
#[derive(Clone, Debug, Default)]
pub(crate) struct ProcessIdentity {
    pub role: String,
    pub instance: String,
}

/// Lock-protected rings keyed by `namespace.table`, plus a private Prometheus registry.
pub(crate) struct FlightRing {
    inner: Mutex<HashMap<String, VecDeque<Sample>>>,
    prom: Prom,
    identity: Option<ProcessIdentity>,
}

impl FlightRing {
    pub(crate) fn new() -> iceberg::Result<Self> {
        Self::with_identity(None)
    }

    /// `identity` is set on Postgres producers so REST aggregation can keep `role`.
    pub(crate) fn with_identity(identity: Option<ProcessIdentity>) -> iceberg::Result<Self> {
        let ring = Self {
            inner: Mutex::new(HashMap::new()),
            prom: Prom::new()?,
            identity: identity.clone(),
        };
        if let Some(id) = identity {
            ring.prom.process_up.with_label_values(&[&id.role, &id.instance]).set(1);
        } else {
            ring.prom.process_up.with_label_values(&["local", "local"]).set(1);
        }
        Ok(ring)
    }

    pub(crate) fn record_query(&self, table: &str, column: &str, keys: &[Datum], stats: &LookupStats) -> iceberg::Result<()> {
        let mut stored = keys.to_vec();
        stored.truncate(KEY_CAP);
        let duration_us = stats.plan_us + stats.index_us + stats.point_read_us + stats.data_scan_us;
        self.push(
            table,
            Sample::Query {
                layout_scan: stats.layout_scan,
                used_index: stats.used_index,
                column: column.to_string(),
                keys: stored,
                catchup_files: stats.catchup_files,
                stale_pointers: stats.stale_pointers,
                scan_routed_files: stats.scan_routed_files,
                point_read_files: stats.point_read_files,
                plan_cached: stats.plan_cached,
                plan_us: stats.plan_us,
            },
        )?;
        let t = &[table];
        let p = &self.prom;
        p.query_requests.with_label_values(t).inc();
        if stats.layout_scan {
            p.query_layout_scans.with_label_values(t).inc();
        }
        if stats.used_index {
            p.query_used_index.with_label_values(t).inc();
        }
        p.query_catchup_files.with_label_values(t).inc_by(stats.catchup_files as u64);
        p.query_footer_hits.with_label_values(t).inc_by(stats.footer_hits);
        p.query_footer_misses.with_label_values(t).inc_by(stats.footer_misses);
        p.query_stage.with_label_values(&[table, "plan"]).observe(us_to_s(stats.plan_us));
        p.query_stage.with_label_values(&[table, "index"]).observe(us_to_s(stats.index_us));
        p.query_stage.with_label_values(&[table, "point_read"]).observe(us_to_s(stats.point_read_us));
        p.query_stage.with_label_values(&[table, "data_scan"]).observe(us_to_s(stats.data_scan_us));
        p.query_stage.with_label_values(&[table, "total"]).observe(us_to_s(duration_us));
        Ok(())
    }

    pub(crate) fn record_write(&self, table: &str, sample: WriteSample) -> iceberg::Result<()> {
        self.push(
            table,
            Sample::Write {
                conflict: sample.conflict,
                duration_ms: sample.duration_ms,
                index_entries: sample.index_entries,
            },
        )?;
        let t = &[table];
        let p = &self.prom;
        p.write_requests.with_label_values(t).inc();
        if sample.conflict {
            p.write_conflicts.with_label_values(t).inc();
        }
        if sample.error {
            p.write_errors.with_label_values(t).inc();
        }
        if !sample.conflict && !sample.error {
            p.write_rows.with_label_values(t).inc_by(sample.rows);
            p.write_index_entries.with_label_values(t).inc_by(sample.index_entries);
        }
        p.write_stage.with_label_values(&[table, "prepare"]).observe(ms_to_s(sample.prepare_ms));
        p.write_stage.with_label_values(&[table, "lock_wait"]).observe(ms_to_s(sample.lock_wait_ms));
        p.write_stage.with_label_values(&[table, "mutate"]).observe(ms_to_s(sample.mutate_ms));
        p.write_stage.with_label_values(&[table, "total"]).observe(ms_to_s(sample.duration_ms));
        if sample.attempts > 0 {
            p.write_attempts.with_label_values(t).observe(f64::from(sample.attempts));
        }
        Ok(())
    }

    pub(crate) fn record_optimize(&self, table: &str, ok: bool, skipped: bool, duration_ms: u64, lock_wait_ms: u64) {
        let t = &[table];
        let p = &self.prom;
        if lock_wait_ms > 0 {
            p.optimize_stage.with_label_values(&[table, "lock_wait"]).observe(ms_to_s(lock_wait_ms as f64));
        }
        if skipped {
            p.optimize_skips.with_label_values(t).inc();
            return;
        }
        p.optimize_runs.with_label_values(t).inc();
        if !ok {
            p.optimize_failures.with_label_values(t).inc();
        }
        p.optimize_stage.with_label_values(&[table, "total"]).observe(ms_to_s(duration_ms as f64));
    }

    pub(crate) fn record_index_compact(&self, table: &str, ok: bool, duration_ms: u64) {
        let t = &[table];
        let p = &self.prom;
        p.index_compact_runs.with_label_values(t).inc();
        if !ok {
            p.index_compact_failures.with_label_values(t).inc();
        }
        p.index_compact_duration.with_label_values(t).observe(ms_to_s(duration_ms as f64));
    }

    pub(crate) fn record_ingest_admission(&self, table: &str, group: &str, mode: &str) {
        self.prom.ingest_admissions.with_label_values(&[table, group, mode]).inc();
    }

    pub(crate) fn record_ingest_rejection(&self, table: &str, group: &str, mode: &str, reason: &str) {
        self.prom.ingest_rejections.with_label_values(&[table, group, mode, reason]).inc();
    }

    pub(crate) fn record_ingest_seal(&self, group: &str, reason: &str) {
        self.prom.ingest_seals.with_label_values(&[group, reason]).inc();
    }

    /// One destination batch. `index_entries` and `rows` are counted once, not once per waiter.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_ingest_flush(&self, table: &str, group: &str, mode: &str, outcome: &str, attempts: u32, index_entries: u64, rows: u64) {
        self.prom.ingest_flushes.with_label_values(&[table, group, mode, outcome]).inc();
        if attempts > 0 {
            self.prom.ingest_catalog_attempts.with_label_values(&[table]).inc_by(u64::from(attempts));
        }
        if outcome == "success" {
            self.prom.ingest_flush_index_entries.with_label_values(&[table]).inc_by(index_entries);
            self.prom.ingest_flush_rows.with_label_values(&[table]).inc_by(rows);
        }
    }

    /// Ledger peaks. `flush` is the scratch pool's peak `flush_used`, not process RSS.
    pub(crate) fn set_pool_high_water(&self, decode: u64, retained: u64, flush: u64) {
        let g = &self.prom.ingest_pool_high_water;
        g.with_label_values(&["decode"]).set(i64::try_from(decode).unwrap_or(i64::MAX));
        g.with_label_values(&["retained"]).set(i64::try_from(retained).unwrap_or(i64::MAX));
        g.with_label_values(&["flush"]).set(i64::try_from(flush).unwrap_or(i64::MAX));
    }

    pub(crate) fn record_index_compact_files(&self, table: &str, rewritten: u64, kept: u64) {
        let t = &[table];
        let p = &self.prom;
        if rewritten > 0 {
            p.index_compact_files_rewritten.with_label_values(t).inc_by(rewritten);
        }
        if kept > 0 {
            p.index_compact_files_kept.with_label_values(t).inc_by(kept);
        }
    }

    fn push(&self, table: &str, sample: Sample) -> iceberg::Result<()> {
        let mut map = mutex_lock(&self.inner, "flight ring")?;
        let ring = map.entry(table.to_string()).or_default();
        if ring.len() >= CAP {
            ring.pop_front();
        }
        ring.push_back(sample);
        Ok(())
    }

    pub(crate) fn window(&self, table: &str) -> iceberg::Result<FlightWindow> {
        let map = mutex_lock(&self.inner, "flight ring")?;
        let Some(ring) = map.get(table) else {
            return Ok(FlightWindow::default());
        };
        let mut out = FlightWindow::default();
        let mut write_ms = Vec::new();
        let mut plan_us = Vec::new();
        for s in ring {
            match s {
                Sample::Query {
                    layout_scan,
                    plan_cached,
                    plan_us: pus,
                    stale_pointers,
                    catchup_files,
                    ..
                } => {
                    out.queries += 1;
                    if *stale_pointers > 0 {
                        out.queries_with_stale += 1;
                    }
                    if *catchup_files > 0 {
                        out.queries_with_catchup += 1;
                    }
                    if *layout_scan {
                        out.layout_scans += 1;
                    }
                    if *plan_cached {
                        out.plan_cached += 1;
                    }
                    plan_us.push(*pus);
                }
                Sample::Write {
                    conflict,
                    duration_ms,
                    index_entries,
                } => {
                    out.writes += 1;
                    out.index_entries += *index_entries;
                    if *conflict {
                        out.conflicts += 1;
                    }
                    write_ms.push(*duration_ms);
                }
            }
        }
        out.write_p50_ms = p50_f64(&mut write_ms);
        out.plan_us_p50 = p50_u64(&mut plan_us);
        Ok(out)
    }

    /// Gauges from one [`crate::optimize::TableHealth`]. Thresholds are scrape values, not alerts.
    pub(crate) fn record_table_health(&self, table: &str, health: &crate::optimize::TableHealth, delete_file_threshold: u64) {
        self.prom.table_data_files.with_label_values(&[table]).set(health.data_files as i64);
        self.prom.table_mean_file_bytes.with_label_values(&[table]).set(health.mean_file_bytes as i64);
        self.prom.table_manifests.with_label_values(&[table]).set(health.manifests as i64);
        self.prom.table_snapshots.with_label_values(&[table]).set(health.snapshot_count as i64);
        self.prom.table_delete_files.with_label_values(&[table]).set(health.delete_files as i64);
        self.prom
            .table_data_files_threshold
            .with_label_values(&[table])
            .set(crate::optimize::HEALTH_DATA_FILES_THRESHOLD as i64);
        self.prom
            .table_manifests_threshold
            .with_label_values(&[table])
            .set(crate::optimize::HEALTH_MANIFESTS_THRESHOLD as i64);
        self.prom
            .table_delete_files_threshold
            .with_label_values(&[table])
            .set(delete_file_threshold as i64);
        let partition = health.open_partition.as_deref().unwrap_or("table");
        self.prom.table_open_partition.with_label_values(&[table, partition]).set(1);
    }

    /// Prometheus text exposition. `content_type` is what scrapers must send as `Content-Type`.
    pub(crate) fn encode_prometheus(&self) -> prometheus::Result<(Vec<u8>, String)> {
        let encoder = TextEncoder::new();
        let families = self.prom.registry.gather();
        let mut buf = Vec::new();
        encoder.encode(&families, &mut buf)?;
        let mut text = String::from_utf8(buf).unwrap_or_default();
        if let Some(id) = &self.identity {
            text = inject_identity_labels(&text, &id.role, &id.instance);
        }
        Ok((text.into_bytes(), encoder.format_type().to_string()))
    }

    /// JSON flight snapshot for maintain. Prometheus counters cannot rebuild p50 or replay keys.
    #[cfg(feature = "pg")]
    pub(crate) fn flight_json(&self) -> iceberg::Result<Value> {
        let tables: Vec<String> = {
            let map = mutex_lock(&self.inner, "flight ring")?;
            map.keys().cloned().collect()
        };
        let mut out = serde_json::Map::new();
        for table in tables {
            let window = self.window(&table)?;
            let columns = self.query_columns(&table)?;
            let mut history = serde_json::Map::new();
            for (name, _) in &columns {
                let hist = self.column_history(&table, name)?;
                history.insert(
                    name.clone(),
                    json!({
                        "queries": hist.queries,
                        "used_index": hist.used_index,
                        "layout_scans": hist.layout_scans,
                        "catchup": hist.catchup,
                        "scan_routed_no_point": hist.scan_routed_no_point,
                        "key_counts": hist.key_counts,
                        "replay": hist.replay,
                    }),
                );
            }
            out.insert(
                table,
                json!({
                    "queries": window.queries,
                    "queries_with_stale": window.queries_with_stale,
                    "queries_with_catchup": window.queries_with_catchup,
                    "layout_scans": window.layout_scans,
                    "conflicts": window.conflicts,
                    "writes": window.writes,
                    "write_p50_ms": window.write_p50_ms,
                    "index_entries": window.index_entries,
                    "plan_cached": window.plan_cached,
                    "plan_us_p50": window.plan_us_p50,
                    "query_columns": columns.iter().map(|(name, n)| json!({"column": name, "queries": n})).collect::<Vec<_>>(),
                    "column_history": history,
                }),
            );
        }
        Ok(json!({ "tables": out }))
    }

    pub(crate) fn column_history(&self, table: &str, column: &str) -> iceberg::Result<ColumnHistory> {
        let map = mutex_lock(&self.inner, "flight ring")?;
        let Some(ring) = map.get(table) else {
            return Ok(ColumnHistory::default());
        };
        let mut out = ColumnHistory::default();
        for s in ring {
            let Sample::Query {
                layout_scan,
                used_index,
                column: col,
                keys,
                catchup_files,
                scan_routed_files,
                point_read_files,
                ..
            } = s
            else {
                continue;
            };
            if col != column {
                continue;
            }
            out.queries += 1;
            if *used_index {
                out.used_index += 1;
            }
            if *layout_scan {
                out.layout_scans += 1;
            }
            if *catchup_files > 0 {
                out.catchup += 1;
            }
            if *scan_routed_files > 0 && *point_read_files == 0 {
                out.scan_routed_no_point += 1;
            }
            out.key_counts.push(keys.len());
            if !keys.is_empty() {
                out.replay.push(keys.clone());
            }
        }
        Ok(out)
    }

    /// Query counts per column, highest first.
    pub(crate) fn query_columns(&self, table: &str) -> iceberg::Result<Vec<(String, u32)>> {
        let map = mutex_lock(&self.inner, "flight ring")?;
        let Some(ring) = map.get(table) else {
            return Ok(Vec::new());
        };
        let mut counts: HashMap<String, u32> = HashMap::new();
        for s in ring {
            if let Sample::Query { column, .. } = s {
                *counts.entry(column.clone()).or_default() += 1;
            }
        }
        let mut v: Vec<(String, u32)> = counts.into_iter().collect();
        v.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        Ok(v)
    }
}

fn ms_to_s(ms: f64) -> f64 {
    ms / 1000.0
}

fn us_to_s(us: u64) -> f64 {
    us as f64 / 1_000_000.0
}

fn p50_f64(v: &mut [f64]) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    Some(v[v.len() / 2])
}

fn p50_u64(v: &mut [u64]) -> Option<u64> {
    if v.is_empty() {
        return None;
    }
    v.sort_unstable();
    Some(v[v.len() / 2])
}

/// Constant-time equality for scrape tokens. Length mismatch is a miss.
pub(crate) fn token_eq(a: &str, b: &str) -> bool {
    let a = a.as_bytes();
    let b = b.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// One producer scrape, successful or not.
pub(crate) struct ScrapePart {
    pub role: String,
    pub instance: String,
    pub duration_secs: f64,
    pub text: Option<String>,
}

/// Merge local REST text with producer scrapes. Operator exposition drops `instance`.
pub(crate) fn merge_scrapes(local: Option<&str>, parts: &[ScrapePart]) -> String {
    let mut families: BTreeMap<String, Family> = BTreeMap::new();
    if let Some(text) = local {
        absorb(&mut families, text, None, false);
    }
    for part in parts {
        let up = part.text.is_some();
        upsert_gauge(
            &mut families,
            "iceberg_index_metrics_scrape_up",
            "1 when the producer answered this scrape.",
            &[("role", part.role.as_str()), ("instance", part.instance.as_str())],
            if up { 1.0 } else { 0.0 },
        );
        upsert_gauge(
            &mut families,
            "iceberg_index_metrics_scrape_duration_seconds",
            "Seconds spent fetching one producer.",
            &[("role", part.role.as_str()), ("instance", part.instance.as_str())],
            part.duration_secs,
        );
        if let Some(text) = &part.text {
            absorb(&mut families, text, Some(part), true);
        }
    }
    encode_families(&families)
}

struct Family {
    help: String,
    kind: String,
    samples: BTreeMap<String, f64>,
}

fn absorb(families: &mut BTreeMap<String, Family>, text: &str, part: Option<&ScrapePart>, drop_instance: bool) {
    let mut current = String::new();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, help) = split_once_space(rest);
            current = name.to_string();
            families
                .entry(current.clone())
                .or_insert_with(|| Family {
                    help: help.to_string(),
                    kind: "untyped".into(),
                    samples: BTreeMap::new(),
                })
                .help = help.to_string();
            continue;
        }
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = split_once_space(rest);
            current = name.to_string();
            families
                .entry(current.clone())
                .or_insert_with(|| Family {
                    help: String::new(),
                    kind: kind.to_string(),
                    samples: BTreeMap::new(),
                })
                .kind = kind.to_string();
            continue;
        }
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((metric, value)) = line.rsplit_once(' ') else {
            continue;
        };
        let Ok(value) = value.parse::<f64>() else {
            continue;
        };
        let (sample_name, mut labels) = split_metric(metric);
        let family_name = family_of(&sample_name);
        if current.is_empty() {
            current = family_name.clone();
        }
        // Table-health gauges come from maintain. Ingest pool gauges come from the writer.
        // Role stays on those series, so the merge key would otherwise keep replica copies.
        if drop_instance && let Some(part) = part {
            if family_name.starts_with("iceberg_index_table_") && part.role != "maintain" {
                continue;
            }
            if family_name.contains("ingest_pool_high_water") && part.role != "writer" {
                continue;
            }
        }
        if let Some(part) = part {
            labels.entry("role".into()).or_insert_with(|| part.role.clone());
            if !drop_instance {
                labels.entry("instance".into()).or_insert_with(|| part.instance.clone());
            } else {
                labels.remove("instance");
            }
        } else if drop_instance {
            labels.remove("instance");
        }
        let key = render_sample(&sample_name, &labels);
        let family = families.entry(family_name.clone()).or_insert_with(|| Family {
            help: String::new(),
            kind: guess_kind(&sample_name),
            samples: BTreeMap::new(),
        });
        merge_sample(family, &family_name, &sample_name, &labels, key, value, part.map(|p| p.role.as_str()));
    }
}

fn merge_sample(family: &mut Family, family_name: &str, sample_name: &str, labels: &BTreeMap<String, String>, key: String, value: f64, role: Option<&str>) {
    let kind = family.kind.as_str();
    if kind == "gauge" || family_name.contains("high_water") || family_name.starts_with("iceberg_index_table_") {
        if let Some(existing) = family.samples.get(&key).copied() {
            family.samples.insert(key, pick_gauge(family_name, role, existing, value));
        } else {
            family.samples.insert(key, value);
        }
        return;
    }
    let _ = sample_name;
    let _ = labels;
    *family.samples.entry(key).or_insert(0.0) += value;
}

fn pick_gauge(name: &str, role: Option<&str>, existing: f64, incoming: f64) -> f64 {
    if name.starts_with("iceberg_index_table_") {
        if role == Some("maintain") {
            return incoming;
        }
        return existing;
    }
    if name.contains("ingest_pool_high_water") {
        if role == Some("writer") {
            return incoming;
        }
        return existing;
    }
    incoming
}

fn upsert_gauge(families: &mut BTreeMap<String, Family>, name: &str, help: &str, labels: &[(&str, &str)], value: f64) {
    let family = families.entry(name.to_string()).or_insert_with(|| Family {
        help: help.to_string(),
        kind: "gauge".into(),
        samples: BTreeMap::new(),
    });
    family.help = help.to_string();
    family.kind = "gauge".into();
    let mut map = BTreeMap::new();
    for (k, v) in labels {
        map.insert((*k).to_string(), (*v).to_string());
    }
    family.samples.insert(render_sample(name, &map), value);
}

fn encode_families(families: &BTreeMap<String, Family>) -> String {
    let mut out = String::new();
    for (name, family) in families {
        if !family.help.is_empty() {
            out.push_str("# HELP ");
            out.push_str(name);
            out.push(' ');
            out.push_str(&family.help);
            out.push('\n');
        }
        if !family.kind.is_empty() {
            out.push_str("# TYPE ");
            out.push_str(name);
            out.push(' ');
            out.push_str(&family.kind);
            out.push('\n');
        }
        for (sample, value) in &family.samples {
            out.push_str(sample);
            out.push(' ');
            out.push_str(&trim_float(*value));
            out.push('\n');
        }
    }
    out
}

fn inject_identity_labels(text: &str, role: &str, instance: &str) -> String {
    let mut out = String::new();
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            out.push_str(line);
            out.push('\n');
            continue;
        }
        let Some((metric, value)) = line.rsplit_once(' ') else {
            out.push_str(line);
            out.push('\n');
            continue;
        };
        let (name, mut labels) = split_metric(metric);
        labels.entry("role".into()).or_insert_with(|| role.to_string());
        labels.entry("instance".into()).or_insert_with(|| instance.to_string());
        out.push_str(&render_sample(&name, &labels));
        out.push(' ');
        out.push_str(value);
        out.push('\n');
    }
    out
}

fn split_once_space(s: &str) -> (&str, &str) {
    s.split_once(' ').unwrap_or((s, ""))
}

fn split_metric(metric: &str) -> (String, BTreeMap<String, String>) {
    let Some(start) = metric.find('{') else {
        return (metric.to_string(), BTreeMap::new());
    };
    let name = metric[..start].to_string();
    let inner = metric[start + 1..].strip_suffix('}').unwrap_or(&metric[start + 1..]);
    (name, parse_labels(inner))
}

fn parse_labels(inner: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let mut rest = inner;
    while !rest.is_empty() {
        let Some((key, after_eq)) = rest.split_once('=') else {
            break;
        };
        let key = key.trim().trim_start_matches(',').trim();
        let after_eq = after_eq.trim_start();
        let Some(stripped) = after_eq.strip_prefix('"') else {
            break;
        };
        let mut value = String::new();
        let mut chars = stripped.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                if let Some(n) = chars.next() {
                    value.push(n);
                }
            } else if c == '"' {
                break;
            } else {
                value.push(c);
            }
        }
        out.insert(key.to_string(), value);
        rest = chars.as_str().trim_start_matches(',').trim_start();
    }
    out
}

fn render_sample(name: &str, labels: &BTreeMap<String, String>) -> String {
    if labels.is_empty() {
        return name.to_string();
    }
    let mut out = String::from(name);
    out.push('{');
    for (i, (k, v)) in labels.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(k);
        out.push_str("=\"");
        for c in v.chars() {
            if c == '\\' || c == '"' {
                out.push('\\');
            }
            out.push(c);
        }
        out.push('"');
    }
    out.push('}');
    out
}

fn family_of(sample: &str) -> String {
    for suffix in ["_bucket", "_sum", "_count"] {
        if let Some(name) = sample.strip_suffix(suffix) {
            return name.to_string();
        }
    }
    sample.to_string()
}

fn guess_kind(sample: &str) -> String {
    if sample.ends_with("_bucket") || sample.ends_with("_sum") || sample.ends_with("_count") {
        "histogram".into()
    } else if sample.ends_with("_total") {
        "counter".into()
    } else {
        "gauge".into()
    }
}

fn trim_float(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e15 {
        format!("{}", value as i64)
    } else {
        format!("{value}")
    }
}

/// True when the exposition has at least one sample line.
pub(crate) fn has_samples(text: &str) -> bool {
    text.lines().any(|line| !line.is_empty() && !line.starts_with('#'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wraps_and_exposes_prometheus_text() {
        let ring = FlightRing::new().unwrap();
        let stats = LookupStats {
            layout_scan: true,
            plan_us: 1_000,
            ..LookupStats::default()
        };
        for _ in 0..CAP + 10 {
            ring.record_query("ns.a", "email", &[Datum::string("a@x")], &stats).unwrap();
        }
        ring.record_write(
            "ns.b",
            WriteSample {
                conflict: true,
                error: false,
                duration_ms: 12.0,
                prepare_ms: 1.0,
                lock_wait_ms: 8.0,
                mutate_ms: 3.0,
                index_entries: 0,
                attempts: 1,
                rows: 2,
            },
        )
        .unwrap();
        let a = ring.window("ns.a").unwrap();
        assert_eq!(a.queries, CAP as u32);
        assert_eq!(a.layout_scans, CAP as u32);
        assert_eq!(a.conflicts, 0);
        let b = ring.window("ns.b").unwrap();
        assert_eq!(b.conflicts, 1);
        assert_eq!(b.queries, 0);
        assert_eq!(b.writes, 1);
        let hist = ring.column_history("ns.a", "email").unwrap();
        assert_eq!(hist.queries, CAP as u32);
        assert_eq!(hist.median_keys(), 1);
        assert_eq!(ring.query_columns("ns.a").unwrap()[0].0, "email");

        let (body, content_type) = ring.encode_prometheus().unwrap();
        let text = String::from_utf8(body).unwrap();
        assert!(content_type.contains("text/plain"), "{content_type}");
        assert!(text.contains("# TYPE iceberg_index_write_stage_duration_seconds histogram"), "{text}");
        assert!(text.contains("# TYPE iceberg_index_write_conflicts_total counter"), "{text}");
        assert!(text.contains("iceberg_index_write_conflicts_total{table=\"ns.b\"} 1"), "{text}");
        assert!(text.contains("stage=\"lock_wait\""), "{text}");
        assert!(text.contains("iceberg_index_query_layout_scans_total{table=\"ns.a\"}"), "{text}");
        assert!(!sample_line(&text, "iceberg_index_ingest_admissions_total"), "{text}");
        assert!(!sample_line(&text, "iceberg_index_ingest_seals_total"), "{text}");
        assert!(!sample_line(&text, "iceberg_index_ingest_flushes_total"), "{text}");
        assert!(!sample_line(&text, "iceberg_index_ingest_pool_high_water_bytes"), "{text}");
    }

    #[test]
    fn replay_counts_four_admissions_one_seal_two_flushes() {
        let ring = FlightRing::new().unwrap();
        let group = "shared:telemetry";
        ring.record_ingest_admission("ns.meter_readings", group, "merge_on_read");
        ring.record_ingest_admission("ns.alerts", group, "append");
        ring.record_ingest_admission("ns.meter_readings", group, "merge_on_read");
        ring.record_ingest_admission("ns.alerts", group, "append");
        ring.record_ingest_seal(group, "deadline");
        ring.record_ingest_flush("ns.meter_readings", group, "merge_on_read", "success", 1, 2, 2);
        ring.record_ingest_flush("ns.alerts", group, "append", "success", 1, 2, 2);
        ring.set_pool_high_water(10, 20, 40);
        let (body, _) = ring.encode_prometheus().unwrap();
        let text = String::from_utf8(body).unwrap();
        assert!(
            text.contains("iceberg_index_ingest_admissions_total{group=\"shared:telemetry\",mode=\"merge_on_read\",table=\"ns.meter_readings\"} 2"),
            "{text}"
        );
        assert!(
            text.contains("iceberg_index_ingest_admissions_total{group=\"shared:telemetry\",mode=\"append\",table=\"ns.alerts\"} 2"),
            "{text}"
        );
        assert!(
            text.contains("iceberg_index_ingest_seals_total{group=\"shared:telemetry\",reason=\"deadline\"} 1"),
            "{text}"
        );
        assert!(
            text.contains(
                "iceberg_index_ingest_flushes_total{group=\"shared:telemetry\",mode=\"merge_on_read\",outcome=\"success\",table=\"ns.meter_readings\"} 1"
            ),
            "{text}"
        );
        assert!(
            text.contains("iceberg_index_ingest_flushes_total{group=\"shared:telemetry\",mode=\"append\",outcome=\"success\",table=\"ns.alerts\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("iceberg_index_ingest_flush_index_entries_total{table=\"ns.meter_readings\"} 2"),
            "{text}"
        );
        assert!(text.contains("iceberg_index_ingest_flush_rows_total{table=\"ns.alerts\"} 2"), "{text}");
        assert!(
            text.contains("iceberg_index_ingest_catalog_attempts_total{table=\"ns.meter_readings\"} 1"),
            "{text}"
        );
        assert!(text.contains("iceberg_index_ingest_pool_high_water_bytes{pool=\"flush\"} 40"), "{text}");
        assert!(!text.contains("rss"), "{text}");
        assert!(text.contains("iceberg_index_metrics_process_up"), "{text}");
        assert!(has_samples(&text), "{text}");
    }

    #[test]
    fn producer_encode_adds_role_and_instance() {
        let ring = FlightRing::with_identity(Some(ProcessIdentity {
            role: "writer".into(),
            instance: "pg-writer".into(),
        }))
        .unwrap();
        ring.record_write(
            "ns.b",
            WriteSample {
                conflict: false,
                error: false,
                duration_ms: 4.0,
                prepare_ms: 1.0,
                lock_wait_ms: 1.0,
                mutate_ms: 2.0,
                index_entries: 1,
                attempts: 1,
                rows: 1,
            },
        )
        .unwrap();
        let (body, _) = ring.encode_prometheus().unwrap();
        let text = String::from_utf8(body).unwrap();
        assert!(
            text.contains("iceberg_index_write_requests_total{instance=\"pg-writer\",role=\"writer\",table=\"ns.b\"} 1"),
            "{text}"
        );
        assert!(has_samples(&text), "{text}");
    }

    #[test]
    fn merge_keeps_table_and_sums_counters() {
        let writer = "\
# TYPE iceberg_index_write_requests_total counter
iceberg_index_write_requests_total{instance=\"w1\",role=\"writer\",table=\"ns.orders\"} 2
";
        let query = "\
# TYPE iceberg_index_query_requests_total counter
iceberg_index_query_requests_total{instance=\"q1\",role=\"query\",table=\"ns.orders\"} 3
";
        let merged = merge_scrapes(
            None,
            &[
                ScrapePart {
                    role: "writer".into(),
                    instance: "w1".into(),
                    duration_secs: 0.01,
                    text: Some(writer.into()),
                },
                ScrapePart {
                    role: "query".into(),
                    instance: "q1".into(),
                    duration_secs: 0.02,
                    text: Some(query.into()),
                },
            ],
        );
        assert!(
            merged.contains("iceberg_index_write_requests_total{role=\"writer\",table=\"ns.orders\"} 2"),
            "{merged}"
        );
        assert!(
            merged.contains("iceberg_index_query_requests_total{role=\"query\",table=\"ns.orders\"} 3"),
            "{merged}"
        );
        assert!(
            merged.contains("iceberg_index_metrics_scrape_up{instance=\"w1\",role=\"writer\"} 1"),
            "{merged}"
        );
        assert!(!merged.contains("instance=\"w1\",role=\"writer\",table="), "{merged}");
        assert!(has_samples(&merged), "{merged}");
    }

    #[test]
    fn failed_producer_sets_scrape_up_zero() {
        let merged = merge_scrapes(
            None,
            &[ScrapePart {
                role: "maintain".into(),
                instance: "m1".into(),
                duration_secs: 0.5,
                text: None,
            }],
        );
        assert!(
            merged.contains("iceberg_index_metrics_scrape_up{instance=\"m1\",role=\"maintain\"} 0"),
            "{merged}"
        );
        assert!(
            merged.contains("iceberg_index_metrics_scrape_duration_seconds{instance=\"m1\",role=\"maintain\"}"),
            "{merged}"
        );
    }

    #[test]
    fn merge_sums_histograms_and_query_replica_counters() {
        let q1 = "\
# TYPE iceberg_index_query_requests_total counter
iceberg_index_query_requests_total{instance=\"q1\",role=\"query\",table=\"ns.orders\"} 2
# TYPE iceberg_index_query_stage_duration_seconds histogram
iceberg_index_query_stage_duration_seconds_bucket{instance=\"q1\",le=\"0.001\",role=\"query\",stage=\"total\",table=\"ns.orders\"} 1
iceberg_index_query_stage_duration_seconds_sum{instance=\"q1\",role=\"query\",stage=\"total\",table=\"ns.orders\"} 0.0004
iceberg_index_query_stage_duration_seconds_count{instance=\"q1\",role=\"query\",stage=\"total\",table=\"ns.orders\"} 1
";
        let q2 = "\
# TYPE iceberg_index_query_requests_total counter
iceberg_index_query_requests_total{instance=\"q2\",role=\"query\",table=\"ns.orders\"} 3
# TYPE iceberg_index_query_stage_duration_seconds histogram
iceberg_index_query_stage_duration_seconds_bucket{instance=\"q2\",le=\"0.001\",role=\"query\",stage=\"total\",table=\"ns.orders\"} 2
iceberg_index_query_stage_duration_seconds_sum{instance=\"q2\",role=\"query\",stage=\"total\",table=\"ns.orders\"} 0.0006
iceberg_index_query_stage_duration_seconds_count{instance=\"q2\",role=\"query\",stage=\"total\",table=\"ns.orders\"} 2
";
        let merged = merge_scrapes(
            None,
            &[
                ScrapePart {
                    role: "query".into(),
                    instance: "q1".into(),
                    duration_secs: 0.01,
                    text: Some(q1.into()),
                },
                ScrapePart {
                    role: "query".into(),
                    instance: "q2".into(),
                    duration_secs: 0.01,
                    text: Some(q2.into()),
                },
            ],
        );
        assert!(
            merged.contains("iceberg_index_query_requests_total{role=\"query\",table=\"ns.orders\"} 5"),
            "{merged}"
        );
        assert!(
            merged.contains("iceberg_index_query_stage_duration_seconds_bucket{le=\"0.001\",role=\"query\",stage=\"total\",table=\"ns.orders\"} 3"),
            "{merged}"
        );
        assert!(
            merged.contains("iceberg_index_query_stage_duration_seconds_count{role=\"query\",stage=\"total\",table=\"ns.orders\"} 3"),
            "{merged}"
        );
        assert!(!merged.contains("instance=\"q1\",role=\"query\",table="), "{merged}");
    }

    #[test]
    fn merge_takes_maintain_table_gauges_and_writer_pool_gauges() {
        let query = "\
# TYPE iceberg_index_table_data_files gauge
iceberg_index_table_data_files{instance=\"q1\",role=\"query\",table=\"ns.orders\"} 9
# TYPE iceberg_index_ingest_pool_high_water_bytes gauge
iceberg_index_ingest_pool_high_water_bytes{instance=\"q1\",pool=\"flush\",role=\"query\"} 99
";
        let writer = "\
# TYPE iceberg_index_ingest_pool_high_water_bytes gauge
iceberg_index_ingest_pool_high_water_bytes{instance=\"w1\",pool=\"flush\",role=\"writer\"} 40
# TYPE iceberg_index_table_data_files gauge
iceberg_index_table_data_files{instance=\"w1\",role=\"writer\",table=\"ns.orders\"} 8
";
        let maintain = "\
# TYPE iceberg_index_table_data_files gauge
iceberg_index_table_data_files{instance=\"m1\",role=\"maintain\",table=\"ns.orders\"} 3
";
        let merged = merge_scrapes(
            None,
            &[
                ScrapePart {
                    role: "query".into(),
                    instance: "q1".into(),
                    duration_secs: 0.01,
                    text: Some(query.into()),
                },
                ScrapePart {
                    role: "writer".into(),
                    instance: "w1".into(),
                    duration_secs: 0.01,
                    text: Some(writer.into()),
                },
                ScrapePart {
                    role: "maintain".into(),
                    instance: "m1".into(),
                    duration_secs: 0.01,
                    text: Some(maintain.into()),
                },
            ],
        );
        assert!(
            merged.contains("iceberg_index_table_data_files{role=\"maintain\",table=\"ns.orders\"} 3"),
            "{merged}"
        );
        assert!(!merged.contains("iceberg_index_table_data_files{role=\"query\""), "{merged}");
        assert!(!merged.contains("iceberg_index_table_data_files{role=\"writer\""), "{merged}");
        assert!(
            merged.contains("iceberg_index_ingest_pool_high_water_bytes{pool=\"flush\",role=\"writer\"} 40"),
            "{merged}"
        );
        assert!(
            !merged.contains("iceberg_index_ingest_pool_high_water_bytes{pool=\"flush\",role=\"query\"}"),
            "{merged}"
        );
    }

    #[cfg(feature = "pg")]
    #[test]
    fn flight_json_includes_column_history_and_replay() {
        let ring = FlightRing::with_identity(Some(ProcessIdentity {
            role: "query".into(),
            instance: "pg-query".into(),
        }))
        .unwrap();
        ring.record_query(
            "ns.orders",
            "email",
            &[Datum::string("a@x")],
            &LookupStats {
                used_index: true,
                plan_us: 100,
                ..LookupStats::default()
            },
        )
        .unwrap();
        let body = ring.flight_json().unwrap();
        let table = &body["tables"]["ns.orders"];
        assert_eq!(table["queries"], 1);
        assert_eq!(table["column_history"]["email"]["queries"], 1);
        assert_eq!(table["column_history"]["email"]["used_index"], 1);
        assert_eq!(table["column_history"]["email"]["replay"][0][0]["type"], "string");
    }

    fn sample_line(text: &str, name: &str) -> bool {
        text.lines().any(|line| !line.starts_with('#') && line.starts_with(name))
    }
}
