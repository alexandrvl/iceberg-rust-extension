//! Process-wide handles shared by every request.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use iceberg::table::Table;
use iceberg::{Catalog, NamespaceIdent, Result, TableIdent};

use crate::commit::{CommitPhase, TableCommitter};
use crate::error::mutex_lock;
use crate::maintenance::{INDEX_BUCKET_FILE_LIMIT, Maintenance};
use crate::manager::{CreateIndexOptions, IndexManager, RefreshOutcome};
use crate::mutate::RowMutator;
use crate::optimize::{IndexCostPolicy, OptimizeAction, TableHealth, TableHealthCache, collect_file_costs, decide, recommend_index};
use crate::query::IndexedQuery;
use crate::registry::{self, IndexDefinition, IndexOrigin, IndexUse};
use crate::schema;

use super::config::{ProcessRole, ServerConfig};
use super::group::{COMMIT_SCOPE, LockingCommitter, TableWriteLocks, WriteGroups, with_commit_table};
use super::ingest::IngestPlan;
use super::ingest::hub::IngestHub;
use crate::metrics::FlightRing;

/// Catalog, committer, and the allowlist for one process.
pub struct AppState {
    pub catalog: Arc<dyn Catalog>,
    pub committer: Arc<dyn TableCommitter>,
    pub query: IndexedQuery,
    pub mutator: Arc<RowMutator>,
    pub config: ServerConfig,
    pub(crate) plan: IngestPlan,
    pub(crate) ingest: Option<Arc<IngestHub>>,
    pub(crate) groups: WriteGroups,
    pub(crate) write_locks: TableWriteLocks,
    pub(crate) metrics: Arc<FlightRing>,
    compactor: IndexCompactor,
    optimizer: IndexCompactor,
    last_optimize: Mutex<HashMap<String, Instant>>,
    last_index_compact: Mutex<HashMap<String, Instant>>,
    /// When the flight window first crossed the stale-pointer rate. Cleared when the rate drops.
    stale_high_since: Mutex<HashMap<String, Instant>>,
    health_cache: TableHealthCache,
    auto_index: Mutex<AutoIndexTracker>,
}

impl AppState {
    /// Build state around an already opened catalog. Tests use this with `MemoryCatalog`.
    /// Does not start the optimizer loop; call [`spawn_optimizer`] or [`optimize_once`].
    ///
    /// # Errors
    ///
    /// Returns an error when ingest is enabled and the validated plan cannot build a ring hub,
    /// or when Prometheus metric registration fails.
    pub fn new(catalog: Arc<dyn Catalog>, committer: Arc<dyn TableCommitter>, config: ServerConfig) -> Result<Self> {
        let write_locks = TableWriteLocks::default();
        let locking = Arc::new(LockingCommitter::new(committer, write_locks.clone()));
        let plan = config.resolve_ingest().unwrap_or(IngestPlan {
            pools: None,
            tables: std::collections::BTreeMap::new(),
            rings: std::collections::BTreeMap::new(),
        });
        let committer_for_runtime: Arc<dyn crate::commit::TableCommitter> = locking.clone();
        let mut runtime = crate::runtime::CatalogRuntime::new(catalog.clone(), committer_for_runtime)
            .with_index_ring_depth(config.server.index_ring_depth)
            .with_parquet_configs(config.table_parquet_configs());
        if let Some(pools) = plan.pools.as_ref() {
            runtime = runtime.with_scratch_bytes(pools.scratch_per_flush_bytes);
        }
        let query = runtime.query;
        let mutator = runtime.mutator;
        let catalog = runtime.catalog;
        let committer = runtime.committer;
        let committer_dyn: Arc<dyn crate::commit::TableCommitter> = committer.clone();
        let metrics = Arc::new(FlightRing::new()?);
        let ingest = match plan.pools.as_ref() {
            Some(_) => Some(Arc::new(IngestHub::new(
                &plan,
                config.server.max_json_bytes as u64,
                catalog.clone(),
                Arc::clone(&mutator),
                committer_dyn.clone(),
                Arc::clone(&metrics),
            )?)),
            None => None,
        };
        let mut groups = WriteGroups::new(config.server.group_commit_linger_ms, config.server.group_commit_max_batch_rows, locking);
        if let Some(hub) = ingest.as_ref() {
            groups = groups.with_budget(hub.budget.clone());
        }
        Ok(Self {
            catalog,
            committer,
            query,
            mutator,
            plan,
            ingest,
            groups,
            write_locks,
            config,
            metrics,
            compactor: IndexCompactor::default(),
            optimizer: IndexCompactor::default(),
            last_optimize: Mutex::new(HashMap::new()),
            last_index_compact: Mutex::new(HashMap::new()),
            stale_high_since: Mutex::new(HashMap::new()),
            health_cache: TableHealthCache::default(),
            auto_index: Mutex::new(AutoIndexTracker::default()),
        })
    }

    /// Open the catalog named in `config`. Starts the optimizer loop when it is enabled.
    /// Stop new ring admissions. An in-flight commit is not cancelled.
    pub fn begin_drain(&self) {
        if let Some(hub) = &self.ingest {
            hub.begin_drain();
        }
    }

    pub async fn connect(config: ServerConfig) -> iceberg::Result<Arc<Self>> {
        let (catalog, committer) = config.connect().await?;
        let state = Arc::new(Self::new(catalog, committer, config)?);
        spawn_optimizer(Arc::clone(&state));
        spawn_expire(Arc::clone(&state));
        Ok(state)
    }

    pub(crate) fn index_manager(&self) -> IndexManager {
        IndexManager::new(Arc::clone(&self.catalog)).with_index_ring_depth(self.config.server.index_ring_depth)
    }

    pub(crate) fn maintenance(&self) -> Maintenance {
        Maintenance::new(Arc::clone(&self.catalog), Arc::clone(&self.committer))
            .with_index_ring_depth(self.config.server.index_ring_depth)
            .with_parquet_configs(self.config.table_parquet_configs())
    }
}

#[derive(Default)]
struct CompactJob {
    running: bool,
    /// A commit arrived while a compaction of this table was already running.
    again: bool,
}

/// One background job per table. A later request sets [`CompactJob::again`]
/// instead of starting a second task.
#[derive(Default)]
struct IndexCompactor {
    jobs: Mutex<HashMap<String, CompactJob>>,
}

impl IndexCompactor {
    /// `true` when the caller should spawn the task. A table that is already compacting
    /// only records that another pass is needed.
    fn begin(&self, key: &str) -> Result<bool> {
        let mut jobs = mutex_lock(&self.jobs, "index compact jobs")?;
        let job = jobs.entry(key.to_string()).or_default();
        if job.running {
            job.again = true;
            Ok(false)
        } else {
            job.running = true;
            job.again = false;
            Ok(true)
        }
    }

    /// After one pass: `true` when another pass was requested while this one ran.
    fn again(&self, key: &str) -> Result<bool> {
        let mut jobs = mutex_lock(&self.jobs, "index compact jobs")?;
        let Some(job) = jobs.get_mut(key) else {
            return Ok(false);
        };
        if job.again {
            job.again = false;
            Ok(true)
        } else {
            job.running = false;
            Ok(false)
        }
    }

    fn is_running(&self, key: &str) -> Result<bool> {
        Ok(mutex_lock(&self.jobs, "index compact jobs")?.get(key).is_some_and(|job| job.running))
    }
}

/// Minimum gap between background index rewrites of one table.
const INDEX_COMPACT_COOLDOWN: Duration = Duration::from_secs(30);

/// Skip-path dead sweep: at least this many recent queries, and at least this share of them
/// saw a stale pointer, for [`INDEX_COMPACT_COOLDOWN`].
const STALE_SWEEP_MIN_QUERIES: u32 = 4;
const STALE_SWEEP_RATE: f64 = 0.5;

/// After a successful write, compact in the background when a cached index plan already
/// shows a bucket over [`INDEX_BUCKET_FILE_LIMIT`]. Does not plan files and does not wait.
/// At most once per [`INDEX_COMPACT_COOLDOWN`]. Holds the table lock for plan + rewrite +
/// commit so a concurrent MoR write cannot invalidate the snapshot mid-pass.
/// Ingest and query roles skip this. The maintain role plans on its own interval instead,
/// because it never sees the writer's file cache.
pub(crate) fn schedule_index_compaction(state: &Arc<AppState>, table: &Table, ident: &TableIdent) {
    // Role `all` keeps the write-triggered fold even when the data-optimize loop is off.
    // Split roles do not: ingest stays on the commit lane, and maintain plans on its interval.
    if matches!(state.config.role, ProcessRole::Ingest | ProcessRole::Query | ProcessRole::Maintain) {
        return;
    }
    let uuid = table.metadata().uuid().to_string();
    let over = match (
        state.query.cached_index_bucket_over(&uuid, INDEX_BUCKET_FILE_LIMIT),
        state.mutator.cached_index_bucket_over(&uuid, INDEX_BUCKET_FILE_LIMIT),
    ) {
        (Ok(query_over), Ok(mutate_over)) => query_over || mutate_over,
        (Err(err), _) | (_, Err(err)) => {
            tracing::error!(table = %ident, error = %err, "index bucket cache lock failed");
            return;
        }
    };
    if !over {
        return;
    }
    spawn_index_compaction(state, ident);
}

/// Maintain role: plan every index on the optimizer interval. `compact_indexes` commits
/// only buckets over [`INDEX_BUCKET_FILE_LIMIT`].
fn schedule_planned_index_compaction(state: &Arc<AppState>, ident: &TableIdent) {
    if state.config.role != ProcessRole::Maintain || !state.config.server.optimize.enabled {
        return;
    }
    spawn_index_compaction(state, ident);
}

fn spawn_index_compaction(state: &Arc<AppState>, ident: &TableIdent) {
    let key = ident.to_string();
    match mutex_lock(&state.last_index_compact, "index compact cooldown") {
        Ok(last) if last.get(&key).is_some_and(|t| t.elapsed() < INDEX_COMPACT_COOLDOWN) => return,
        Ok(_) => {}
        Err(err) => {
            tracing::error!(table = %ident, error = %err, "index compact cooldown lock failed");
            return;
        }
    }
    match state.compactor.begin(&key) {
        Ok(true) => {}
        Ok(false) => return,
        Err(err) => {
            tracing::error!(table = %ident, error = %err, "index compact job lock failed");
            return;
        }
    }
    if let Err(err) = mutex_lock(&state.last_index_compact, "index compact cooldown").map(|mut last| {
        last.insert(key.clone(), Instant::now());
    }) {
        tracing::error!(table = %ident, error = %err, "index compact cooldown lock failed");
        return;
    }
    let state = Arc::clone(state);
    let ident = ident.clone();
    tokio::spawn(async move {
        with_commit_table(key.clone(), async {
            // Same lock MoR holds for lookup→commit. Plan under it or every pass 409s.
            let _guard = match state.committer.acquire_commit_guard(CommitPhase::Rebase).await {
                Ok(guard) => guard,
                Err(err) => {
                    tracing::error!(table = %ident, error = %err, "commit guard failed");
                    return;
                }
            };
            loop {
                let maint = state.maintenance();
                let started = Instant::now();
                match maint.compact_indexes(&ident).await {
                    Ok(out) => {
                        let duration_ms = started.elapsed().as_millis() as u64;
                        let rewritten: u64 = out.values().map(|c| c.files_rewritten as u64).sum();
                        let kept: u64 = out.values().map(|c| c.files_kept as u64).sum();
                        state.metrics.record_index_compact(&key, true, duration_ms);
                        state.metrics.record_index_compact_files(&key, rewritten, kept);
                        tracing::info!(table = %ident, duration_ms, files_rewritten = rewritten, files_kept = kept, "compacted indexes");
                    }
                    Err(e) => {
                        let duration_ms = started.elapsed().as_millis() as u64;
                        state.metrics.record_index_compact(&key, false, duration_ms);
                        tracing::warn!("background index compaction of {ident} failed: {e}");
                    }
                }
                match state.compactor.again(&key) {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(err) => {
                        tracing::error!(table = %ident, error = %err, "index compact job lock failed");
                        break;
                    }
                }
            }
        })
        .await;
    });
}

/// After a successful write, or on the interval loop: one data-compaction tick per table.
pub(crate) fn schedule_optimize(state: &Arc<AppState>, ident: &TableIdent) {
    if !state.config.server.optimize.enabled {
        return;
    }
    let key = ident.to_string();
    match state.optimizer.begin(&key) {
        Ok(true) => {}
        Ok(false) => return,
        Err(err) => {
            tracing::error!(table = %ident, error = %err, "optimize job lock failed");
            return;
        }
    }
    let state = Arc::clone(state);
    let ident = ident.clone();
    tokio::spawn(async move {
        loop {
            if let Err(e) = optimize_once(&state, &ident).await {
                tracing::warn!("background optimize of {ident} failed: {e}");
            }
            match state.optimizer.again(&key) {
                Ok(true) => {}
                Ok(false) => break,
                Err(err) => {
                    tracing::error!(table = %ident, error = %err, "optimize job lock failed");
                    break;
                }
            }
        }
    });
}

/// Interval loop. No-op when optimize is disabled. Tests using [`AppState::new`] do not start it.
pub(crate) fn spawn_optimizer(state: Arc<AppState>) {
    if !state.config.server.optimize.enabled {
        return;
    }
    tokio::spawn(async move {
        let ms = state.config.server.optimize.interval_ms.max(100);
        let mut iv = tokio::time::interval(Duration::from_millis(ms));
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Data health on every tick. Index folding on every other tick so the two
        // rewrites do not read and upload at the same time.
        let mut tick_n = 0u64;
        loop {
            iv.tick().await;
            tick_n = tick_n.saturating_add(1);
            let keys: Vec<String> = state.config.tables.keys().cloned().collect();
            for key in keys {
                if let Some(ident) = table_ident(&key) {
                    schedule_optimize(&state, &ident);
                    if tick_n.is_multiple_of(2) {
                        schedule_planned_index_compaction(&state, &ident);
                    }
                }
            }
        }
    });
}

fn table_ident(key: &str) -> Option<TableIdent> {
    let (ns, name) = key.split_once('.')?;
    if ns.is_empty() || name.is_empty() {
        return None;
    }
    Some(TableIdent::new(NamespaceIdent::new(ns.to_string()), name.to_string()))
}

fn optimize_policy(state: &AppState) -> crate::optimize::OptimizePolicy {
    let mut policy = state.config.server.optimize.policy();
    policy.maintain_manifest_rewrite = state.config.role == ProcessRole::Maintain;
    policy
}

fn record_health(state: &AppState, ident: &TableIdent, health: &TableHealth) {
    state
        .metrics
        .record_table_health(&ident.to_string(), health, state.config.server.optimize.min_delete_files as u64);
}

/// Inspect outside the write lock. When a compact or refresh is due, the locked pass holds
/// the table mutex for plan + rewrite + commit. Compact-first: auto-index only runs when
/// [`decide`] returns Skip.
pub async fn optimize_once(state: &Arc<AppState>, ident: &TableIdent) -> Result<OptimizeAction> {
    expire_if_snapshot_count_high(state, ident).await?;
    let key = ident.to_string();
    let cooldown = Duration::from_millis(state.config.server.optimize.cooldown_ms);
    if cooldown > Duration::ZERO {
        let last = mutex_lock(&state.last_optimize, "optimize cooldown")?.get(&key).copied();
        if last.is_some_and(|t| t.elapsed() < cooldown) {
            return Ok(OptimizeAction::Skip);
        }
    }
    let table = state.catalog.load_table(ident).await?;
    let policy = optimize_policy(state);
    let health = state.health_cache.get_or_inspect(&table, policy.small_file_bytes).await?;
    record_health(state, ident, &health);
    let flight = state.metrics.window(&key)?;
    let action = decide(&health, &policy, &flight);
    let refresh_due = capped_refresh_due(state, ident, &table, &flight).await?;
    let needs_lock = !matches!(action, OptimizeAction::Skip) || state.config.server.optimize.auto_index || dead_sweep_due(state, &key, &flight)? || refresh_due;
    if !needs_lock {
        state.metrics.record_optimize(&key, true, true, 0, 0);
        return Ok(OptimizeAction::Skip);
    }
    let started = Instant::now();
    let (out, lock_wait_us) = with_commit_table(key.clone(), optimize_locked(state, ident, &key, cooldown)).await;
    let lock_wait_ms = lock_wait_us / 1000;
    let duration_ms = started.elapsed().as_millis() as u64;
    match &out {
        Ok(OptimizeAction::Skip) => state.metrics.record_optimize(&key, true, true, duration_ms, lock_wait_ms),
        Ok(_) => state.metrics.record_optimize(&key, true, false, duration_ms, lock_wait_ms),
        Err(_) => state.metrics.record_optimize(&key, false, false, duration_ms, lock_wait_ms),
    }
    out
}

async fn optimize_locked(state: &Arc<AppState>, ident: &TableIdent, key: &str, cooldown: Duration) -> Result<OptimizeAction> {
    // Wait for any in-flight MoR/append commit, then load fresh metadata. Planning a
    // compact against a snapshot that another local writer is about to replace always 409s.
    let _guard = state.committer.acquire_commit_guard(CommitPhase::Rebase).await?;
    if cooldown > Duration::ZERO {
        let last = mutex_lock(&state.last_optimize, "optimize cooldown")?.get(key).copied();
        if last.is_some_and(|t| t.elapsed() < cooldown) {
            return Ok(OptimizeAction::Skip);
        }
    }
    let table = state.catalog.load_table(ident).await?;
    let policy = optimize_policy(state);
    let health = state.health_cache.get_or_inspect(&table, policy.small_file_bytes).await?;
    record_health(state, ident, &health);
    let flight = state.metrics.window(key)?;
    let action = decide(&health, &policy, &flight);
    match action.clone() {
        OptimizeAction::CompactData(opts) => {
            refresh_lagging(state, ident, health.snapshot_id).await?;
            let maint = state.maintenance();
            let compact = maint.compact_data_files(ident, opts).await?;
            mutex_lock(&state.last_optimize, "optimize cooldown")?.insert(key.to_string(), Instant::now());
            if compact.files_removed > 0 {
                tracing::info!(
                    table = %ident,
                    files_removed = compact.files_removed,
                    files_added = compact.files_added,
                    delete_files_removed = compact.delete_files_removed,
                    rows = compact.rows,
                    lock_wait_ms = COMMIT_SCOPE.try_with(|scope| scope.wait_us.load(std::sync::atomic::Ordering::Relaxed)).unwrap_or(0) / 1000,
                    "optimized table"
                );
            }
            Ok(action)
        }
        OptimizeAction::RewriteManifests => {
            let maint = state.maintenance();
            let packed = maint.rewrite_manifests(ident).await?;
            mutex_lock(&state.last_optimize, "optimize cooldown")?.insert(key.to_string(), Instant::now());
            if packed.committed {
                tracing::info!(
                    table = %ident,
                    manifests_before = packed.manifests_before,
                    manifests_after = packed.manifests_after,
                    "rewrote manifests"
                );
            }
            Ok(action)
        }
        OptimizeAction::Skip => {
            if dead_sweep_due(state, key, &flight)? && !state.compactor.is_running(key)? {
                sweep_dead_indexes(state, ident, key).await?;
            }
            if capped_refresh_due(state, ident, &table, &flight).await? {
                refresh_capped(state, ident).await?;
            }
            if state.config.server.optimize.auto_index {
                auto_index_tick(state, ident, key, &table, &health, &flight).await?;
            }
            Ok(action)
        }
    }
}

/// True when the stale-pointer rate has stayed at or above [`STALE_SWEEP_RATE`] for
/// [`INDEX_COMPACT_COOLDOWN`], and a file-count fold is not in its cooldown or running.
fn dead_sweep_due(state: &AppState, key: &str, flight: &crate::optimize::FlightWindow) -> Result<bool> {
    if !state.config.server.optimize.enabled {
        return Ok(false);
    }
    let high = flight.queries >= STALE_SWEEP_MIN_QUERIES && flight.stale_query_rate() >= STALE_SWEEP_RATE;
    let mut since = mutex_lock(&state.stale_high_since, "stale sweep")?;
    if !high {
        since.remove(key);
        return Ok(false);
    }
    let started = since.entry(key.to_string()).or_insert_with(Instant::now);
    if started.elapsed() < INDEX_COMPACT_COOLDOWN {
        return Ok(false);
    }
    drop(since);
    if state.compactor.is_running(key)? {
        return Ok(false);
    }
    Ok(!mutex_lock(&state.last_index_compact, "index compact cooldown")?
        .get(key)
        .is_some_and(|t| t.elapsed() < INDEX_COMPACT_COOLDOWN))
}

/// Dead-pointer sweep for every maintained index. Does not fold thin buckets that are still live.
async fn sweep_dead_indexes(state: &AppState, ident: &TableIdent, key: &str) -> Result<()> {
    mutex_lock(&state.stale_high_since, "stale sweep")?.remove(key);
    mutex_lock(&state.last_index_compact, "index compact cooldown")?.insert(key.to_string(), Instant::now());
    let maint = state.maintenance();
    let names: Vec<String> = state
        .index_manager()
        .list_indexes(ident)
        .await?
        .into_iter()
        .filter(|d| d.is_maintained())
        .map(|d| d.name)
        .collect();
    let started = Instant::now();
    let mut rewritten = 0u64;
    let mut kept = 0u64;
    for name in names {
        match maint.compact_index_dead(ident, &name).await {
            Ok(stats) => {
                rewritten += stats.files_rewritten as u64;
                kept += stats.files_kept as u64;
            }
            Err(e) => {
                state.metrics.record_index_compact(key, false, started.elapsed().as_millis() as u64);
                return Err(e);
            }
        }
    }
    let duration_ms = started.elapsed().as_millis() as u64;
    state.metrics.record_index_compact(key, true, duration_ms);
    state.metrics.record_index_compact_files(key, rewritten, kept);
    tracing::info!(table = %ident, duration_ms, files_rewritten = rewritten, files_kept = kept, "swept dead index pointers");
    Ok(())
}

/// Expire when the base table or an index has more snapshots than `expire_retain_last`
/// and at least one of them is older than `expire_max_age_ms` (every snapshot, when that
/// age is unset). The 15-minute timer is not the only trigger.
async fn expire_if_snapshot_count_high(state: &Arc<AppState>, ident: &TableIdent) -> Result<()> {
    let Some(retain) = state.config.server.optimize.expire_retain_last.filter(|n| *n > 0) else {
        return Ok(());
    };
    let older_than_ms = expire_cutoff_ms(state.config.server.optimize.expire_max_age_ms);
    let table = state.catalog.load_table(ident).await?;
    if snapshots_exceed(&table, retain, older_than_ms) {
        return expire_once(state, ident).await;
    }
    for def in registry::list_indexes(table.metadata())?.into_values() {
        if !def.is_maintained() {
            continue;
        }
        let Ok(index_ident) = def.index_ident() else {
            continue;
        };
        let Ok(index) = state.catalog.load_table(&index_ident).await else {
            continue;
        };
        if snapshots_exceed(&index, retain, older_than_ms) {
            return expire_once(state, ident).await;
        }
    }
    Ok(())
}

fn expire_cutoff_ms(max_age_ms: Option<u64>) -> Option<i64> {
    max_age_ms.map(|age| {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        now.saturating_sub(age as i64)
    })
}

fn snapshots_exceed(table: &Table, retain: usize, older_than_ms: Option<i64>) -> bool {
    let meta = table.metadata();
    if meta.snapshots().count() <= retain {
        return false;
    }
    match older_than_ms {
        None => true,
        Some(cutoff) => meta.snapshots().any(|snap| snap.timestamp_ms() < cutoff),
    }
}

/// Refresh indexes, expire old snapshots, then optionally delete local orphans.
/// Tests call this directly. Query replicas keep `expire_interval_ms = 0`.
pub async fn expire_once(state: &Arc<AppState>, ident: &TableIdent) -> Result<()> {
    let key = ident.to_string();
    let opt = &state.config.server.optimize;
    let maint = state.maintenance();
    let older_than_ms = expire_cutoff_ms(opt.expire_max_age_ms);
    let out = {
        let _gate = state.write_locks.acquire(&key).await?;
        maint
            .expire_snapshots(
                ident,
                crate::ExpireOptions {
                    older_than_ms,
                    retain_last: opt.expire_retain_last,
                },
            )
            .await?
    };
    tracing::info!(table = %ident, base_expired = out.base_expired, index_expired = out.index_expired, "expired snapshots");
    if let Some(age) = opt.orphan_max_age_ms.filter(|n| *n > 0) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let opts = crate::OrphanOptions {
            older_than_ms: now.saturating_sub(age as i64),
            dry_run: false,
        };
        let orphans = match state.config.catalog.storage.kind {
            super::config::StorageKind::Local => maint.remove_orphan_files(ident, &crate::LocalFileLister, opts).await?,
            super::config::StorageKind::S3 => {
                let table = state.catalog.load_table(ident).await?;
                let location = table.metadata().location();
                let lister = state.config.catalog.storage.build_s3_lister(location)?;
                maint.remove_orphan_files(ident, &lister, opts).await?
            }
        };
        if !orphans.orphans.is_empty() {
            tracing::info!(table = %ident, n = orphans.orphans.len(), "removed orphan files");
        }
    }
    Ok(())
}

fn spawn_expire(state: Arc<AppState>) {
    let ms = state.config.server.optimize.expire_interval_ms;
    if ms == 0 {
        return;
    }
    tokio::spawn(async move {
        let mut iv = tokio::time::interval(Duration::from_millis(ms.max(1000)));
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            iv.tick().await;
            let keys: Vec<String> = state.config.tables.keys().cloned().collect();
            for key in keys {
                if let Some(ident) = table_ident(&key)
                    && let Err(e) = expire_once(&state, &ident).await
                {
                    tracing::warn!("background expire of {ident} failed: {e}");
                }
            }
        }
    });
}

async fn refresh_lagging(state: &Arc<AppState>, ident: &TableIdent, snapshot_id: Option<i64>) -> Result<()> {
    let Some(current) = snapshot_id else {
        return Ok(());
    };
    let mgr = state.index_manager();
    let behind = mgr
        .list_indexes(ident)
        .await?
        .into_iter()
        .any(|def| def.is_maintained() && def.synced_snapshot_id != Some(current));
    if behind {
        mgr.refresh_indexes(ident).await?;
    }
    Ok(())
}

/// True when the skip path should refresh every maintained index.
/// The lag must be a whole snapshot of at most `max_refresh_files` data files.
/// Query replicas (`optimize.enabled` false, including `ICEBERG_OPTIMIZE=false`) stay idle.
async fn capped_refresh_due(state: &AppState, ident: &TableIdent, table: &Table, flight: &crate::optimize::FlightWindow) -> Result<bool> {
    if !state.config.server.optimize.enabled {
        return Ok(false);
    }
    if flight.queries_with_catchup == 0 {
        return Ok(false);
    }
    let current = table.metadata().current_snapshot_id();
    let mgr = state.index_manager();
    let behind: Vec<_> = mgr
        .list_indexes(ident)
        .await?
        .into_iter()
        .filter(|def| def.is_maintained() && def.synced_snapshot_id != current)
        .collect();
    if behind.is_empty() {
        return Ok(false);
    }
    let mut uncovered = 0usize;
    for def in &behind {
        uncovered = uncovered.max(crate::manager::uncovered_data_files(table, def).await?);
    }
    let cap = state.config.server.optimize.max_refresh_files;
    if uncovered == 0 || uncovered > cap {
        if uncovered > cap {
            tracing::info!(table = %ident, uncovered, cap, "index lag exceeds the automatic refresh cap; leaving it to query catch-up");
        }
        return Ok(false);
    }
    Ok(true)
}

async fn refresh_capped(state: &Arc<AppState>, ident: &TableIdent) -> Result<()> {
    let mgr = state.index_manager();
    let outcomes = mgr.refresh_indexes(ident).await?;
    let refreshed = outcomes.iter().filter(|(_, outcome)| !matches!(outcome, RefreshOutcome::UpToDate)).count();
    if refreshed > 0 {
        tracing::info!(table = %ident, indexes = refreshed, "refreshed lagging indexes");
    }
    Ok(())
}

#[derive(Default)]
struct AutoIndexTracker {
    bad_windows: HashMap<String, u32>,
    last_disable: HashMap<String, Instant>,
    write_p50_at_create: HashMap<String, f64>,
}

fn tracker_key(table: &str, name: &str) -> String {
    format!("{table}\0{name}")
}

fn protected_columns(state: &AppState, table_key: &str) -> HashSet<String> {
    state
        .config
        .tables
        .get(table_key)
        .and_then(|t| t.primary_key.clone())
        .into_iter()
        .flatten()
        .collect()
}

async fn auto_index_tick(
    state: &Arc<AppState>,
    ident: &TableIdent,
    key: &str,
    table: &Table,
    health: &TableHealth,
    flight: &crate::optimize::FlightWindow,
) -> Result<()> {
    let opt = &state.config.server.optimize;
    if flight.conflicts > 0 {
        return Ok(());
    }
    let protected = protected_columns(state, key);
    let mgr = state.index_manager();
    let defs = mgr.list_indexes(ident).await?;
    for def in &defs {
        if def.origin != IndexOrigin::Auto {
            continue;
        }
        if protected.contains(&def.column) {
            continue;
        }
        match def.use_state {
            IndexUse::Disabled => maybe_reenable(state, ident, key, table, health, &mgr, def).await?,
            IndexUse::Shadow | IndexUse::Active => evaluate_auto_index(state, ident, key, table, health, flight, &mgr, def).await?,
        }
    }
    if flight.writes > 64 {
        return Ok(());
    }
    let live = mgr.list_indexes(ident).await?;
    let auto_live = live.iter().filter(|d| d.origin == IndexOrigin::Auto && d.is_maintained()).count();
    if auto_live >= opt.max_auto_indexes {
        return Ok(());
    }
    let indexed: HashSet<String> = live.iter().map(|d| d.column.clone()).collect();
    for (column, n) in state.metrics.query_columns(key)? {
        if n < opt.min_query_samples {
            continue;
        }
        if protected.contains(&column) || indexed.contains(&column) {
            continue;
        }
        let Ok(name) = registry::auto_index_name(&column) else { continue };
        if live.iter().any(|d| d.name == name) {
            continue;
        }
        let Some(field) = table.metadata().current_schema().field_by_name(&column) else {
            continue;
        };
        if schema::check_indexable(field.field_type.as_ref()).is_err() {
            continue;
        }
        let hist = state.metrics.column_history(key, &column)?;
        if hist.median_keys() > crate::query::UNION_MAX_POINTERS {
            continue;
        }
        let Some(sample) = hist.replay.last() else { continue };
        let files = collect_file_costs(table, field.id).await?;
        let cost = IndexCostPolicy {
            max_selectivity: opt.max_selectivity,
            margin_bytes: opt.index_margin_bytes,
            ..IndexCostPolicy::default()
        };
        if !recommend_index(health, &files, sample, &cost) {
            continue;
        }
        let created = mgr
            .create_index(
                ident,
                &name,
                &column,
                CreateIndexOptions {
                    use_state: IndexUse::Shadow,
                    origin: IndexOrigin::Auto,
                    ..CreateIndexOptions::default()
                },
            )
            .await?;
        let tk = tracker_key(key, &created.name);
        if let Some(p50) = flight.write_p50_ms {
            mutex_lock(&state.auto_index, "auto index")?.write_p50_at_create.insert(tk, p50);
        }
        mutex_lock(&state.last_optimize, "optimize cooldown")?.insert(key.to_string(), Instant::now());
        tracing::info!(table = %ident, index = %created.name, column = %column, "auto-index created in shadow");
        break;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_auto_index(
    state: &Arc<AppState>,
    ident: &TableIdent,
    key: &str,
    table: &Table,
    health: &TableHealth,
    flight: &crate::optimize::FlightWindow,
    mgr: &IndexManager,
    def: &IndexDefinition,
) -> Result<()> {
    let opt = &state.config.server.optimize;
    let hist = state.metrics.column_history(key, &def.column)?;
    let need = opt.shadow_samples.max(1);
    if hist.queries < need {
        return Ok(());
    }
    let replay_n = (opt.shadow_samples.clamp(1, 8) as usize).min(hist.replay.len());
    if replay_n == 0 {
        return Ok(());
    }
    let mut index_us = Vec::new();
    let mut scan_us = Vec::new();
    let mut layout = 0u32;
    let mut catchup = 0u32;
    let mut routed = 0u32;
    let mut rows_ok = true;
    for keys in hist.replay.iter().rev().take(replay_n) {
        let with = state.query.get_by_keys_on(table, Some(def), &def.column, keys, None).await?;
        let without = state.query.get_by_keys_on(table, None, &def.column, keys, None).await?;
        if with.num_rows() != without.num_rows() {
            rows_ok = false;
        }
        index_us.push(
            with.stats
                .index_us
                .saturating_add(with.stats.point_read_us)
                .saturating_add(with.stats.data_scan_us),
        );
        scan_us.push(without.stats.plan_us.saturating_add(without.stats.data_scan_us));
        if with.stats.layout_scan {
            layout += 1;
        }
        if with.stats.catchup_files > 0 && def.synced_snapshot_id != health.snapshot_id {
            catchup += 1;
        }
        if with.stats.scan_routed_files > 0 && with.stats.point_read_files == 0 {
            routed += 1;
        }
    }
    let half = (replay_n as u32).div_ceil(2);
    let regress = write_regressed(state, key, &def.name, flight, opt.write_regress_pct)?;
    let faster = should_promote(p50_u64(&index_us), p50_u64(&scan_us), opt.promote_factor);
    let good = rows_ok && layout < half && catchup < half && routed < half && faster && !regress;
    let tk = tracker_key(key, &def.name);
    if good {
        mutex_lock(&state.auto_index, "auto index")?.bad_windows.remove(&tk);
        if def.use_state == IndexUse::Shadow {
            mgr.set_use_state(ident, &def.name, IndexUse::Active).await?;
            tracing::info!(table = %ident, index = %def.name, "auto-index promoted to active");
        }
        return Ok(());
    }
    let bad = {
        let mut t = mutex_lock(&state.auto_index, "auto index")?;
        let n = t.bad_windows.entry(tk.clone()).or_insert(0);
        *n += 1;
        *n
    };
    if bad >= opt.disable_windows {
        mgr.set_use_state(ident, &def.name, IndexUse::Disabled).await?;
        let mut t = mutex_lock(&state.auto_index, "auto index")?;
        t.bad_windows.remove(&tk);
        t.last_disable.insert(tk, Instant::now());
        tracing::info!(table = %ident, index = %def.name, "auto-index disabled");
    }
    Ok(())
}

async fn maybe_reenable(
    state: &Arc<AppState>,
    ident: &TableIdent,
    key: &str,
    table: &Table,
    health: &TableHealth,
    mgr: &IndexManager,
    def: &IndexDefinition,
) -> Result<()> {
    let opt = &state.config.server.optimize;
    let tk = tracker_key(key, &def.name);
    let cool = Duration::from_millis(opt.auto_index_cooldown_ms);
    if cool > Duration::ZERO {
        let last = mutex_lock(&state.auto_index, "auto index")?.last_disable.get(&tk).copied();
        if last.is_none_or(|t| t.elapsed() < cool) {
            return Ok(());
        }
    }
    let hist = state.metrics.column_history(key, &def.column)?;
    let Some(sample) = hist.replay.last() else {
        return Ok(());
    };
    let Some(field) = table.metadata().current_schema().field_by_name(&def.column) else {
        return Ok(());
    };
    let files = collect_file_costs(table, field.id).await?;
    let cost = IndexCostPolicy {
        max_selectivity: opt.max_selectivity,
        margin_bytes: opt.index_margin_bytes,
        ..IndexCostPolicy::default()
    };
    if !recommend_index(health, &files, sample, &cost) {
        return Ok(());
    }
    mgr.set_use_state(ident, &def.name, IndexUse::Shadow).await?;
    mgr.refresh_index(ident, &def.name).await?;
    mutex_lock(&state.auto_index, "auto index")?.last_disable.remove(&tk);
    tracing::info!(table = %ident, index = %def.name, "auto-index re-entered shadow");
    Ok(())
}

fn should_promote(index_us: u64, scan_us: u64, factor: f64) -> bool {
    if factor <= 0.0 {
        return true;
    }
    (index_us.max(1) as f64) * factor < scan_us as f64
}

fn p50_u64(v: &[u64]) -> u64 {
    if v.is_empty() {
        return 0;
    }
    let mut s = v.to_vec();
    s.sort_unstable();
    s[s.len() / 2]
}

fn write_regressed(state: &AppState, table: &str, name: &str, flight: &crate::optimize::FlightWindow, pct: f64) -> Result<bool> {
    let Some(now) = flight.write_p50_ms else {
        return Ok(false);
    };
    let tk = tracker_key(table, name);
    let Some(before) = mutex_lock(&state.auto_index, "auto index")?.write_p50_at_create.get(&tk).copied() else {
        return Ok(false);
    };
    Ok(before > 0.0 && (now - before) / before * 100.0 > pct)
}
