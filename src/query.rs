//! Index-accelerated key lookups on a base table.
//!
//! Algorithm for `get_by_keys(table, column, keys)`:
//! 1. plan the base table's current snapshot (unfiltered, cached per snapshot) → live files
//!    with their delete files and column bounds;
//! 2. concurrently look the keys up in the index table → `(file, pos)`;
//! 3. drop pointers into files that are no longer live (compaction / overwrite);
//! 4. drop positions deleted in the current snapshot (DVs / positional deletes);
//! 5. point-read the remaining rows (page-level I/O, concurrent) and re-check the key;
//! 6. *catch-up*: candidate files not covered by the index (written after
//!    `synced_snapshot_id`, possibly by another engine) and whose key bounds admit a key
//!    are read with the planned tasks, retargeted to the key predicate.
//!
//! Each candidate file is served by exactly one of point read / scan, so no duplicates.
//!
//! Equality deletes are applied to point-read rows by value (the equality columns are read
//! alongside). Files that cannot be point-read (non-Parquet or nested equality deletes,
//! missing field ids) fall back to the filtered scan, so the result always equals a full `WHERE column IN (keys)` scan.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::SchemaRef as ArrowSchemaRef;
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::{ArrowReaderBuilder, schema_to_arrow_schema};
use iceberg::expr::{Bind, BoundPredicate, Reference};
use iceberg::metadata_columns::{RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS, get_metadata_field_id, is_metadata_column_name};
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataContentType, DataFile, Datum, ManifestContentType, ManifestFile, ManifestStatus, NameMapping, Operation, Schema, SnapshotRef, Type};
use iceberg::table::Table;
use iceberg::{Catalog, Result, Runtime, TableIdent};

use crate::arrow_util::{conform, field_id, filter_by_keys, to_string_array};
use crate::deletes::{DeleteResolver, equality_field_ids, supports_point_read};
use crate::error::{invalid, unexpected};
use crate::manager::{covered_files, synced_is_ancestor};
use crate::point_reader::{MetadataCache, PointRead, PointReadOptions, ScanRouting, read_positions_with, should_scan};
use crate::registry::{self, IndexDefinition};
use crate::schema::{COL_FILE, COL_KEY, COL_POS};

/// Statistics of one indexed lookup (for tests / EXPLAIN ANALYZE).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct LookupStats {
    pub index_hits: usize,
    pub stale_pointers: usize,
    pub deleted_rows: usize,
    pub point_read_files: usize,
    pub fallback_files: usize,
    pub catchup_files: usize,
    /// Indexed files read with a filtered scan because the point read was estimated to
    /// read more bytes (hits spread over most pages).
    pub scan_routed_files: usize,
    /// Whether an index was used at all.
    pub used_index: bool,
    /// Whether the base snapshot's file plan came from the per-snapshot plan cache
    /// (no manifest reads). Always `false` when no index is used.
    pub plan_cached: bool,
    /// Whether a plan-cache miss was served by extending a cached ancestor's plan with the
    /// files that append-only snapshots added since (only the new manifests are read).
    pub plan_incremental: bool,
}

/// Result of a lookup.
#[derive(Debug)]
pub struct LookupResult {
    pub schema: ArrowSchemaRef,
    pub batches: Vec<RecordBatch>,
    pub stats: LookupStats,
}

impl LookupResult {
    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(|b| b.num_rows()).sum()
    }
}

/// Executes index lookups against tables in a catalog. Reuse one instance across
/// lookups: it caches per-snapshot metadata.
pub struct IndexedQuery {
    catalog: Arc<dyn Catalog>,
    cache: CoveredCache,
}

impl std::fmt::Debug for IndexedQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexedQuery").finish_non_exhaustive()
    }
}

impl IndexedQuery {
    pub fn new(catalog: Arc<dyn Catalog>) -> Self {
        Self {
            catalog,
            cache: CoveredCache::default(),
        }
    }

    /// Per-file routing between point read and filtered scan: an indexed file is scanned
    /// when its estimated point-read bytes exceed the file's key-column bytes by more than
    /// `margin_bytes`. `None` always point-reads. Results are identical either way.
    pub fn with_scan_routing(mut self, margin_bytes: Option<i64>) -> Self {
        self.cache.route_margin_bytes = margin_bytes;
        self
    }

    /// `SELECT <projection> FROM base WHERE column IN (keys)`, using an index on `column`
    /// if one exists (otherwise a plain filtered scan). `projection = None` selects all.
    pub async fn get_by_keys(&self, base: &TableIdent, column: &str, keys: &[Datum], projection: Option<&[&str]>) -> Result<LookupResult> {
        let table = self.catalog.load_table(base).await?;
        let def = registry::find_index_for_column(table.metadata(), column)?;
        lookup(self.catalog.as_ref(), &self.cache, &table, def.as_ref(), column, keys, projection).await
    }

    /// Like [`Self::get_by_keys`] on an already loaded table with an explicit index.
    pub async fn get_by_keys_on(
        &self,
        table: &Table,
        def: Option<&IndexDefinition>,
        column: &str,
        keys: &[Datum],
        projection: Option<&[&str]>,
    ) -> Result<LookupResult> {
        lookup(self.catalog.as_ref(), &self.cache, table, def, column, keys, projection).await
    }

    /// Like [`Self::get_by_keys_on`], returning at most `limit` rows.
    pub async fn get_by_keys_on_with_limit(
        &self,
        table: &Table,
        def: Option<&IndexDefinition>,
        column: &str,
        keys: &[Datum],
        projection: Option<&[&str]>,
        limit: Option<usize>,
    ) -> Result<LookupResult> {
        lookup_with_limit(self.catalog.as_ref(), &self.cache, table, def, column, keys, projection, limit).await
    }

    pub fn catalog(&self) -> &Arc<dyn Catalog> {
        &self.catalog
    }
}

/// Core lookup on a loaded table, with an explicit (optional) index definition.
pub async fn lookup(
    catalog: &dyn Catalog,
    cache: &CoveredCache,
    table: &Table,
    def: Option<&IndexDefinition>,
    column: &str,
    keys: &[Datum],
    projection: Option<&[&str]>,
) -> Result<LookupResult> {
    lookup_impl(catalog, cache, table, def, column, keys, projection, false, None).await
}

/// [`lookup`] returning at most `limit` rows (any `limit` of them). Point reads stop once
/// enough matching rows were found, and the catch-up scan is skipped when it is not needed.
#[allow(clippy::too_many_arguments)]
pub async fn lookup_with_limit(
    catalog: &dyn Catalog,
    cache: &CoveredCache,
    table: &Table,
    def: Option<&IndexDefinition>,
    column: &str,
    keys: &[Datum],
    projection: Option<&[&str]>,
    limit: Option<usize>,
) -> Result<LookupResult> {
    lookup_impl(catalog, cache, table, def, column, keys, projection, false, limit).await
}

/// Name of the row-position output columns of [`lookup_impl`] with `with_positions`.
pub(crate) const OUT_FILE: &str = RESERVED_COL_NAME_FILE;
pub(crate) const OUT_POS: &str = RESERVED_COL_NAME_POS;

/// [`lookup`]; with `with_positions` every output batch additionally carries
/// `_file: Utf8` and `_pos: Int64` (the row's location in the current snapshot).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn lookup_impl(
    catalog: &dyn Catalog,
    cache: &CoveredCache,
    table: &Table,
    def: Option<&IndexDefinition>,
    column: &str,
    keys: &[Datum],
    projection: Option<&[&str]>,
    with_positions: bool,
    limit: Option<usize>,
) -> Result<LookupResult> {
    let schema = table.metadata().current_schema().clone();
    let key_field = schema
        .field_by_name(column)
        .ok_or_else(|| invalid(format!("column {column} not found")))?
        .clone();
    let key_type: Type = key_field.field_type.as_ref().clone();

    // Output columns; the key column is always read for the re-check, then projected away.
    let out_cols: Vec<String> = match projection {
        Some(p) => p.iter().map(|s| s.to_string()).collect(),
        None => schema.as_struct().fields().iter().map(|f| f.name.clone()).collect(),
    };
    let mut read_cols = out_cols.clone();
    if !read_cols.iter().any(|c| c == column) {
        read_cols.push(column.to_string());
    }
    let read_schema = arrow_schema_for(table, &read_cols)?;
    let out_schema = arrow_schema_for(table, &out_cols)?;
    let mut plan_cols = read_cols.clone();
    let (read_schema_x, out_schema_x) = if with_positions {
        plan_cols.extend([OUT_FILE.to_string(), OUT_POS.to_string()]);
        (with_position_fields(&read_schema), with_position_fields(&out_schema))
    } else {
        (read_schema.clone(), out_schema.clone())
    };

    let mut stats = LookupStats::default();
    let Some(current) = table.metadata().current_snapshot().cloned() else {
        return Ok(LookupResult {
            schema: out_schema_x,
            batches: vec![],
            stats,
        });
    };
    if keys.is_empty() || limit == Some(0) {
        return Ok(LookupResult {
            schema: out_schema_x,
            batches: vec![],
            stats,
        });
    }
    let key_pred = Reference::new(column).is_in(keys.iter().cloned());

    // Index unusable → plain filtered scan.
    let usable = def.filter(|d| d.column_field_id == key_field.id && synced_is_ancestor(table, d, current.snapshot_id()));
    let Some(def) = usable else {
        let stream = table
            .scan()
            .snapshot_id(current.snapshot_id())
            .select(plan_cols.iter().map(String::as_str))
            .with_filter(key_pred)
            .build()?
            .to_arrow()
            .await?;
        let mut stream = stream;
        let mut batches = Vec::new();
        let mut rows = 0;
        while let Some(b) = stream.try_next().await? {
            let b = recheck(&normalize_file_col(&b)?, &read_schema_x, column, &key_type, keys)?;
            rows += b.num_rows();
            batches.push(b);
            if limit.is_some_and(|l| rows >= l) {
                break;
            }
        }
        return finish(batches, &out_schema_x, stats, limit);
    };
    stats.used_index = true;

    // 1+2. The snapshot's unfiltered plan (cached per snapshot, see [`SnapshotPlan`]) and the
    // index pointers, concurrently.
    let (snap_plan, pointers, covered) = futures::try_join!(
        cache.plan(table, &current),
        index_pointers(catalog, cache, table, def, keys),
        cache.covered(table, def)
    )?;
    let (snap_plan, plan_source) = snap_plan;
    stats.plan_cached = plan_source == PlanSource::Cached;
    stats.plan_incremental = plan_source == PlanSource::Incremental;
    stats.index_hits = pointers.values().map(|s| s.len()).sum();
    // Tasks are retargeted to this lookup's projection and key predicate, so fallback and
    // catch-up reads keep row-group/page pruning and the row filter.
    let snap_schema = current.schema(table.metadata())?;
    let field_ids = project_field_ids(&snap_schema, &plan_cols)?;
    let bound_pred = key_pred.bind(snap_schema, true)?;
    let retarget = |t: &FileScanTask| retarget_task(t, &field_ids, &bound_pred);

    // 3. Each candidate file is served by exactly one path: point read (covered files) or
    // filtered scan (uncovered = catch-up, or not point-readable). Pointers into uncovered
    // files (left by a refresh that failed after appending) are ignored: catch-up reads them.
    // Liveness is checked against the *unpruned* plan, so only pointers into files that left
    // the snapshot count as stale.
    let mut point: Vec<(FileScanTask, BTreeSet<i64>)> = Vec::new();
    let mut fallback: Vec<FileScanTask> = Vec::new();
    for (path, positions) in pointers {
        match snap_plan.tasks.get(&path) {
            Some(task) if covered.contains(&path) => {
                if supports_point_read(task, &schema) {
                    point.push((retarget(task)?, positions));
                } else {
                    fallback.push(retarget(task)?);
                }
            }
            Some(_) => {} // uncovered: handled by catch-up below
            None => stats.stale_pointers += positions.len(),
        }
    }

    // 4+5. Delete filtering and page-level point reads, `POINT_READ_CONCURRENCY` files at a time.
    let resolver = DeleteResolver::new(table.file_io().clone(), point.iter().map(|(t, _)| t.data_file_path().to_string()).collect());
    let full_arrow = Arc::new(schema_to_arrow_schema(&schema)?);
    // Routing a file to the scan is only worth it when the whole lookup is not row-limited
    // (a limited lookup stops early and usually reads few pages).
    let route = match cache.route_margin_bytes {
        Some(margin_bytes) if limit.is_none() => Some(ScanRouting {
            key_field_id: key_field.id,
            keys,
            margin_bytes,
        }),
        _ => None,
    };
    let opts = PointReadOptions { cache: Some(&cache.metadata) };
    let mut routed: Vec<FileScanTask> = Vec::new();
    let mut outcomes = futures::stream::iter(point)
        .map(|(task, positions)| {
            let resolver = &resolver;
            let read_schema = &read_schema;
            let read_schema_x = &read_schema_x;
            let full_arrow = &full_arrow;
            let schema = &schema;
            async move {
                let eq_ids = equality_field_ids(&task);
                // Route on the pre-delete positions, before loading the file's deletes: a routed
                // file's deletes are then read only once, by the scan. The estimate can only be
                // slightly high (deleted pointers are counted), which never affects results.
                if let Some(route) = route {
                    let target = if eq_ids.is_empty() {
                        read_schema.clone()
                    } else {
                        with_fields(read_schema, full_arrow, &eq_ids)
                    };
                    let (path, size) = (task.data_file_path(), task.file_size_in_bytes());
                    if should_scan(table.file_io(), path, size, &positions, &target, opts.cache, route).await? {
                        return Ok::<_, iceberg::Error>((0, PointRead::PreferScan, task));
                    }
                }
                let deleted = resolver.deleted_positions(&task, &positions).await?;
                let positions: BTreeSet<i64> = positions.difference(&deleted).copied().collect();
                if eq_ids.is_empty() {
                    let r = read_positions_with(table.file_io(), task.data_file_path(), task.file_size_in_bytes(), &positions, read_schema, opts).await?;
                    let r = match r {
                        PointRead::Rows(b) if with_positions => PointRead::Rows(vec![attach_positions(read_schema, &b, task.data_file_path(), &positions)?]),
                        r => r,
                    };
                    return Ok::<_, iceberg::Error>((deleted.len(), r, task));
                }
                // Equality deletes: read the equality columns too, drop matching rows, then
                // project back. Rows keep their positions, so `_file`/`_pos` stay exact.
                let ext_schema = with_fields(read_schema, full_arrow, &eq_ids);
                let r = read_positions_with(table.file_io(), task.data_file_path(), task.file_size_in_bytes(), &positions, &ext_schema, opts).await?;
                let b = match r {
                    PointRead::Rows(b) => b,
                    other => return Ok((deleted.len(), other, task)),
                };
                let mut b = attach_positions(&ext_schema, &b, task.data_file_path(), &positions)?;
                let before = b.num_rows();
                for set in resolver.equality_deletes(&task, schema).await? {
                    let keep = set.keep_mask(&b, schema)?;
                    b = arrow_select::filter::filter_record_batch(&b, &keep).map_err(crate::error::ext("apply equality deletes"))?;
                }
                let eq_deleted = before - b.num_rows();
                let b = conform(&b, if with_positions { read_schema_x } else { read_schema })?;
                Ok((deleted.len() + eq_deleted, PointRead::Rows(vec![b]), task))
            }
        })
        .buffer_unordered(POINT_READ_CONCURRENCY);
    let mut batches = Vec::new();
    let mut rows = 0usize;
    let enough = |rows: usize| limit.is_some_and(|l| rows >= l);
    while let Some((deleted, read, task)) = outcomes.try_next().await? {
        stats.deleted_rows += deleted;
        match read {
            PointRead::Rows(b) => {
                stats.point_read_files += 1;
                for b in b {
                    let b = recheck(&b, &read_schema_x, column, &key_type, keys)?;
                    rows += b.num_rows();
                    batches.push(b);
                }
            }
            PointRead::Unsupported => fallback.push(task),
            PointRead::PreferScan => routed.push(task),
        }
        if enough(rows) {
            break; // dropping the stream cancels the remaining point reads
        }
    }
    drop(outcomes);
    if enough(rows) {
        return finish(batches, &out_schema_x, stats, limit);
    }
    stats.fallback_files = fallback.len();
    stats.scan_routed_files = routed.len();
    fallback.extend(routed);

    // 6. Catch-up: candidate files the index does not cover, minus files whose key-column
    // stats exclude every key (they cannot contain matches).
    let uncovered: Vec<&FileScanTask> = snap_plan
        .tasks
        .iter()
        .filter(|(path, _)| !covered.contains(path.as_str()))
        .map(|(_, t)| t)
        .collect();
    let catchup: Vec<FileScanTask> = if uncovered.is_empty() {
        vec![]
    } else {
        let bounds = snap_plan.column_bounds(table, key_field.id).await?;
        uncovered
            .into_iter()
            .filter(|t| may_contain(&bounds, t.data_file_path(), keys))
            .map(retarget)
            .collect::<Result<_>>()?
    };
    stats.catchup_files = catchup.len();
    fallback.extend(catchup);
    if !fallback.is_empty() {
        let mut stream = read_tasks(table, fallback)?;
        while let Some(b) = stream.try_next().await? {
            let b = recheck(&normalize_file_col(&b)?, &read_schema_x, column, &key_type, keys)?;
            rows += b.num_rows();
            batches.push(b);
            if enough(rows) {
                break;
            }
        }
    }
    finish(batches, &out_schema_x, stats, limit)
}

/// Default margin of the point-read vs scan routing (see [`IndexedQuery::with_scan_routing`]).
pub const DEFAULT_ROUTE_MARGIN_BYTES: i64 = 1 << 20;

/// Max data files point-read concurrently in one lookup.
pub const POINT_READ_CONCURRENCY: usize = 32;

/// Per-lookup-engine caches. "Files covered by the index" sets are a pure function of
/// (index table, synced snapshot), so entries never go stale; a new sync gets a new key.
/// Parquet footers are cached by path (data files are immutable).
pub struct CoveredCache {
    inner: std::sync::Mutex<HashMap<CoveredKey, Arc<HashSet<String>>>>,
    tables: std::sync::Mutex<HashMap<CoveredKey, Table>>,
    /// Unfiltered file plan of the latest planned snapshot, by base table uuid.
    plans: std::sync::Mutex<HashMap<String, PlanSlot>>,
    pub(crate) metadata: MetadataCache,
    /// Route indexed files whose point read is estimated to cost more than a scan by more
    /// than this many bytes; `None` disables routing.
    pub(crate) route_margin_bytes: Option<i64>,
}

impl Default for CoveredCache {
    fn default() -> Self {
        Self {
            inner: Default::default(),
            tables: Default::default(),
            plans: Default::default(),
            metadata: MetadataCache::default(),
            route_margin_bytes: Some(DEFAULT_ROUTE_MARGIN_BYTES),
        }
    }
}

/// (base table uuid + index table name, synced snapshot id).
type CoveredKey = (String, i64);

/// (snapshot id, single-flight plan cell).
type PlanSlot = (i64, Arc<tokio::sync::OnceCell<Arc<SnapshotPlan>>>);

impl CoveredCache {
    const MAX_ENTRIES: usize = 64;

    async fn covered(&self, table: &Table, def: &IndexDefinition) -> Result<Arc<HashSet<String>>> {
        let Some(synced) = def.synced_snapshot_id else {
            return Ok(Arc::default());
        };
        let key = (format!("{}/{}", table.metadata().uuid(), def.index_table), synced);
        if let Some(v) = self.inner.lock().unwrap().get(&key) {
            return Ok(v.clone());
        }
        let v = Arc::new(covered_files(table, def).await?);
        let mut map = self.inner.lock().unwrap();
        if map.len() >= Self::MAX_ENTRIES {
            map.clear();
        }
        map.insert(key, v.clone());
        Ok(v)
    }

    /// Index table handle for the definition's synced snapshot. Every index commit that a
    /// sync relies on lands before the base commit that advances `synced_snapshot_id`, so a
    /// handle loaded after observing that id already contains all covered entries; newer
    /// index snapshots only add entries for uncovered files, which lookups ignore.
    /// Returns the handle and whether it came from the cache.
    async fn index_table(&self, catalog: &dyn Catalog, table: &Table, def: &IndexDefinition) -> Result<(Table, bool)> {
        let ident = def.index_ident()?;
        let Some(synced) = def.synced_snapshot_id else {
            return Ok((catalog.load_table(&ident).await?, false));
        };
        let key = (format!("{}/{}", table.metadata().uuid(), def.index_table), synced);
        if let Some(t) = self.tables.lock().unwrap().get(&key) {
            return Ok((t.clone(), true));
        }
        let t = catalog.load_table(&ident).await?;
        let mut map = self.tables.lock().unwrap();
        if map.len() >= Self::MAX_ENTRIES {
            map.clear();
        }
        map.insert(key, t.clone());
        Ok((t, false))
    }

    /// Unfiltered plan of `snapshot`, and where it came from. A snapshot is immutable, so its
    /// plan never goes stale. Only the latest planned snapshot is kept per table, and
    /// concurrent misses on one snapshot share a single load. A miss first tries to extend
    /// the replaced plan when it belongs to an ancestor reached through appends only.
    async fn plan(&self, table: &Table, snapshot: &SnapshotRef) -> Result<(Arc<SnapshotPlan>, PlanSource)> {
        let uuid = table.metadata().uuid().to_string();
        let mut previous: Option<Arc<SnapshotPlan>> = None;
        let cell = {
            let mut map = self.plans.lock().unwrap();
            match map.get(&uuid) {
                Some((id, cell)) if *id == snapshot.snapshot_id() => cell.clone(),
                other => {
                    previous = other.and_then(|(_, c)| c.get().cloned());
                    if map.len() >= Self::MAX_ENTRIES && !map.contains_key(&uuid) {
                        // Evict one other table, not all of them.
                        if let Some(k) = map.keys().next().cloned() {
                            map.remove(&k);
                        }
                    }
                    let cell = Arc::new(tokio::sync::OnceCell::new());
                    map.insert(uuid, (snapshot.snapshot_id(), cell.clone()));
                    cell
                }
            }
        };
        if let Some(p) = cell.get() {
            return Ok((p.clone(), PlanSource::Cached));
        }
        // Stays `Cached` when a concurrent miss on the same snapshot did the load.
        let mut source = PlanSource::Cached;
        let p = cell
            .get_or_try_init(|| async {
                source = PlanSource::Full;
                if let Some(parent) = previous
                    && let Some(p) = SnapshotPlan::extend(table, snapshot, &parent).await?
                {
                    source = PlanSource::Incremental;
                    return Ok(Arc::new(p));
                }
                SnapshotPlan::load(table, snapshot).await.map(Arc::new)
            })
            .await?
            .clone();
        Ok((p, source))
    }

    fn forget_index_table(&self, table: &Table, def: &IndexDefinition) {
        if let Some(synced) = def.synced_snapshot_id {
            self.tables
                .lock()
                .unwrap()
                .remove(&(format!("{}/{}", table.metadata().uuid(), def.index_table), synced));
        }
    }
}

/// Unfiltered file plan of one snapshot: every live data file's task (full schema, no
/// predicate), plus lazily loaded key-column bounds.
///
/// `FileScanTask` fields are private upstream but its builder is public, so cached tasks are
/// rebuilt per lookup with that lookup's projection and bound key predicate
/// ([`retarget_task`]); the cache is keyed only on the snapshot. File-level stats pruning,
/// which `plan_files` would do with a filter, is done for catch-up files from the key
/// column's manifest bounds ([`may_contain`]).
pub(crate) struct SnapshotPlan {
    pub(crate) tasks: HashMap<String, FileScanTask>,
    snapshot: SnapshotRef,
    /// Table name mapping the tasks were built with; an incremental plan requires it unchanged.
    name_mapping: Option<Arc<NameMapping>>,
    /// Key-column bounds per field id, loaded on first need (only lookups with catch-up
    /// candidates pay for the second manifest pass; iceberg's manifest cache is `pub(crate)`).
    bounds: std::sync::Mutex<HashMap<i32, Arc<tokio::sync::OnceCell<Arc<ColumnBounds>>>>>,
}

/// Where a lookup's snapshot plan came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlanSource {
    Cached,
    Incremental,
    Full,
}

/// The table's default name mapping, as `plan_files` attaches it to tasks.
fn name_mapping(table: &Table) -> Result<Option<Arc<NameMapping>>> {
    Ok(table.metadata().table_properties().default_name_mapping()?.map(Arc::new))
}

/// `file path -> (lower, upper)` of one column.
type ColumnBounds = HashMap<String, (Option<Datum>, Option<Datum>)>;

impl SnapshotPlan {
    async fn load(table: &Table, snapshot: &SnapshotRef) -> Result<Self> {
        let tasks = table
            .scan()
            .snapshot_id(snapshot.snapshot_id())
            .build()?
            .plan_files()
            .await?
            .map_ok(|t| (t.data_file_path().to_string(), t))
            .try_collect::<HashMap<String, FileScanTask>>()
            .await?;
        Ok(Self {
            tasks,
            snapshot: snapshot.clone(),
            name_mapping: name_mapping(table)?,
            bounds: Default::default(),
        })
    }

    /// Plan of `snapshot` built from `parent`'s plan when every snapshot between them is an
    /// `append`: the parent's tasks plus the `ADDED` entries of the manifests those appends
    /// wrote, so only the new manifests are read instead of the whole snapshot. `None` when
    /// the shortcut does not apply (not a descendant, a non-append in between, a schema or
    /// name-mapping change, delete manifests or removed entries in the new manifests); the
    /// caller then plans the snapshot in full.
    ///
    /// Appends add no delete files, and existing delete files never apply to newer data
    /// files (position and equality deletes only cover data with a lower or equal sequence
    /// number; DVs name their data file), so new tasks carry no deletes and the parent's
    /// tasks keep theirs. The tasks are built the way `plan_files` builds them (full schema
    /// projection, no predicate); `iceberg::scan`'s plan context is `pub(crate)`.
    async fn extend(table: &Table, snapshot: &SnapshotRef, parent: &SnapshotPlan) -> Result<Option<Self>> {
        const MAX_CHAIN: usize = 32;
        let meta = table.metadata();
        let parent_id = parent.snapshot.snapshot_id();
        if snapshot.schema_id() != parent.snapshot.schema_id() || name_mapping(table)? != parent.name_mapping {
            return Ok(None);
        }
        // Snapshots added since the parent, all appends.
        let mut chain = HashSet::new();
        let mut cur = snapshot.clone();
        while cur.snapshot_id() != parent_id {
            if chain.len() >= MAX_CHAIN || cur.summary().operation != Operation::Append {
                return Ok(None);
            }
            chain.insert(cur.snapshot_id());
            let Some(next) = cur.parent_snapshot_id().and_then(|id| meta.snapshot_by_id(id)) else {
                return Ok(None);
            };
            cur = next.clone();
        }
        let schema = snapshot.schema(meta)?;
        let field_ids: Vec<i32> = schema.as_struct().fields().iter().map(|f| f.id).collect();
        let list = table.manifest_list_reader(snapshot).load().await?;
        let new: Vec<ManifestFile> = list.consume_entries().into_iter().filter(|m| chain.contains(&m.added_snapshot_id)).collect();
        if new.iter().any(|m| m.content != ManifestContentType::Data) {
            return Ok(None);
        }
        let mut tasks = parent.tasks.clone();
        let mut added: Vec<DataFile> = Vec::new();
        let mut manifests = futures::stream::iter(new)
            .map(|mf| {
                let reader = table.manifest_reader();
                async move { reader.read(&mf).await.map(|m| (mf.partition_spec_id, m)) }
            })
            .buffer_unordered(16);
        while let Some((spec_id, m)) = manifests.try_next().await? {
            let spec = meta.partition_spec_by_id(spec_id).cloned();
            for e in m.entries() {
                let in_chain = e.snapshot_id().is_some_and(|id| chain.contains(&id));
                match e.status() {
                    // Rewritten (merged) manifests also carry older live files as EXISTING.
                    ManifestStatus::Existing => continue,
                    ManifestStatus::Added if in_chain => {}
                    _ => return Ok(None),
                }
                let f = e.data_file();
                if f.content_type() != DataContentType::Data {
                    return Ok(None);
                }
                let task = FileScanTask::builder()
                    .with_file_size_in_bytes(e.file_size_in_bytes())
                    .with_start(0)
                    .with_length(e.file_size_in_bytes())
                    .with_record_count(Some(e.record_count()))
                    .with_first_row_id(f.first_row_id())
                    .with_data_sequence_number(e.sequence_number())
                    .with_data_file_path(e.file_path().to_string())
                    .with_data_file_format(e.file_format())
                    .with_schema(schema.clone())
                    .with_project_field_ids(field_ids.clone())
                    .with_predicate(None)
                    .with_deletes(vec![])
                    .with_partition(Some(f.partition().clone()))
                    .with_partition_spec(spec.clone())
                    .with_name_mapping(parent.name_mapping.clone())
                    .with_unified_partition_type(None)
                    .with_case_sensitive(true)
                    .with_key_metadata(f.key_metadata().map(Box::from))
                    .build()?;
                tasks.insert(e.file_path().to_string(), task);
                added.push(f.clone());
            }
        }
        // Carry over key-column bounds the parent already loaded, extended with the new files.
        let mut bounds = HashMap::new();
        for (field_id, cell) in parent.bounds.lock().unwrap().iter() {
            let Some(b) = cell.get() else { continue };
            let mut b = ColumnBounds::clone(b);
            for f in &added {
                b.insert(
                    f.file_path().to_string(),
                    (f.lower_bounds().get(field_id).cloned(), f.upper_bounds().get(field_id).cloned()),
                );
            }
            bounds.insert(*field_id, Arc::new(tokio::sync::OnceCell::new_with(Some(Arc::new(b)))));
        }
        Ok(Some(Self {
            tasks,
            snapshot: snapshot.clone(),
            name_mapping: parent.name_mapping.clone(),
            bounds: std::sync::Mutex::new(bounds),
        }))
    }

    /// Bounds of column `field_id` for every live data file (single-flight, cached).
    async fn column_bounds(&self, table: &Table, field_id: i32) -> Result<Arc<ColumnBounds>> {
        let cell = self.bounds.lock().unwrap().entry(field_id).or_default().clone();
        cell.get_or_try_init(|| async {
            let list = table.manifest_list_reader(&self.snapshot).load().await?;
            let data: Vec<ManifestFile> = list
                .consume_entries()
                .into_iter()
                .filter(|m: &ManifestFile| m.content == ManifestContentType::Data)
                .collect();
            let mut out = ColumnBounds::new();
            let mut manifests = futures::stream::iter(data)
                .map(|mf| {
                    let reader = table.manifest_reader();
                    async move { reader.read(&mf).await }
                })
                .buffer_unordered(16);
            while let Some(m) = manifests.try_next().await? {
                for e in m.entries().iter().filter(|e| e.is_alive()) {
                    let f = e.data_file();
                    out.insert(
                        f.file_path().to_string(),
                        (f.lower_bounds().get(&field_id).cloned(), f.upper_bounds().get(&field_id).cloned()),
                    );
                }
            }
            Ok::<_, iceberg::Error>(Arc::new(out))
        })
        .await
        .cloned()
    }
}

/// Whether a file's bounds admit any of `keys`. Missing or incomparable bounds keep the file.
/// Only skips reads: kept files are still re-checked by key.
fn may_contain(bounds: &ColumnBounds, path: &str, keys: &[Datum]) -> bool {
    let Some((lo, hi)) = bounds.get(path) else { return true };
    keys.iter().any(|k| {
        let above = lo.as_ref().is_none_or(|lo| !matches!(k.partial_cmp(lo), Some(std::cmp::Ordering::Less)));
        let below = hi.as_ref().is_none_or(|hi| !matches!(k.partial_cmp(hi), Some(std::cmp::Ordering::Greater)));
        above && below
    })
}

/// Field ids `TableScan::select` would project for `cols` (metadata columns use reserved ids).
fn project_field_ids(schema: &Schema, cols: &[String]) -> Result<Vec<i32>> {
    cols.iter()
        .map(|c| {
            if is_metadata_column_name(c) {
                get_metadata_field_id(c)
            } else {
                schema.field_id_by_name(c).ok_or_else(|| invalid(format!("column {c} not found")))
            }
        })
        .collect()
}

/// A cached unfiltered task with this lookup's projection and predicate.
fn retarget_task(t: &FileScanTask, field_ids: &[i32], pred: &BoundPredicate) -> Result<FileScanTask> {
    FileScanTask::builder()
        .with_file_size_in_bytes(t.file_size_in_bytes())
        .with_start(t.start())
        .with_length(t.length())
        .with_record_count(t.record_count())
        .with_first_row_id(t.first_row_id())
        .with_data_sequence_number(t.data_sequence_number())
        .with_data_file_path(t.data_file_path().to_string())
        .with_data_file_format(t.data_file_format())
        .with_schema(t.schema_ref())
        .with_project_field_ids(field_ids.to_vec())
        .with_predicate(Some(pred.clone()))
        .with_deletes(t.deletes().to_vec())
        .with_partition(t.partition().cloned())
        .with_partition_spec(t.partition_spec().cloned())
        .with_name_mapping(t.name_mapping().cloned())
        .with_unified_partition_type(t.unified_partition_type().cloned())
        .with_case_sensitive(t.case_sensitive())
        .with_key_metadata(t.key_metadata().map(Box::from))
        .build()
}

/// Exact key re-check of fetched rows, conformed to `read_schema`.
fn recheck(b: &RecordBatch, read_schema: &ArrowSchemaRef, column: &str, key_type: &Type, keys: &[Datum]) -> Result<RecordBatch> {
    filter_by_keys(&conform(b, read_schema)?, column, key_type, keys)
}

/// Project re-checked batches to the output schema, dropping empty ones and cutting at `limit`.
fn finish(batches: Vec<RecordBatch>, out_schema: &ArrowSchemaRef, stats: LookupStats, limit: Option<usize>) -> Result<LookupResult> {
    let mut left = limit.unwrap_or(usize::MAX);
    let mut out = Vec::with_capacity(batches.len());
    for b in batches {
        if left == 0 {
            break;
        }
        if b.num_rows() == 0 {
            continue;
        }
        let b = conform(&b, out_schema)?;
        let b = if b.num_rows() > left { b.slice(0, left) } else { b };
        left -= b.num_rows();
        out.push(b);
    }
    let batches = out;
    Ok(LookupResult {
        schema: out_schema.clone(),
        batches,
        stats,
    })
}

/// Read pointers for `keys` from the index table: `file_path -> {pos}`.
/// Uses the cached index table handle; a cached handle may point at index files that index
/// compaction replaced and expiry deleted since, so a failed read is retried once on a fresh load.
async fn index_pointers(
    catalog: &dyn Catalog,
    cache: &CoveredCache,
    table: &Table,
    def: &IndexDefinition,
    keys: &[Datum],
) -> Result<BTreeMap<String, BTreeSet<i64>>> {
    let (index_table, cached) = cache.index_table(catalog, table, def).await?;
    match read_pointers(&index_table, keys).await {
        Err(_) if cached => {
            cache.forget_index_table(table, def);
            let (fresh, _) = cache.index_table(catalog, table, def).await?;
            read_pointers(&fresh, keys).await
        }
        r => r,
    }
}

async fn read_pointers(index_table: &Table, keys: &[Datum]) -> Result<BTreeMap<String, BTreeSet<i64>>> {
    let mut out: BTreeMap<String, BTreeSet<i64>> = BTreeMap::new();
    if index_table.metadata().current_snapshot().is_none() {
        return Ok(out);
    }
    let mut stream = index_table
        .scan()
        .select([COL_FILE, COL_POS])
        .with_filter(Reference::new(COL_KEY).is_in(keys.iter().cloned()))
        .with_row_selection_enabled(true)
        .build()?
        .to_arrow()
        .await?;
    while let Some(batch) = stream.try_next().await? {
        let files = to_string_array(batch.column_by_name(COL_FILE).ok_or_else(|| unexpected("file_path"))?)?;
        let pos = batch
            .column_by_name(COL_POS)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>().cloned())
            .ok_or_else(|| unexpected("pos column"))?;
        for i in 0..batch.num_rows() {
            if files.is_valid(i) {
                out.entry(files.value(i).to_string()).or_default().insert(pos.value(i));
            }
        }
    }
    Ok(out)
}

/// Read already-planned tasks. They were retargeted to the key predicate, so they carry it
/// (row-group/page pruning + row filter); deletes are applied by the iceberg reader.
fn read_tasks(table: &Table, tasks: Vec<FileScanTask>) -> Result<iceberg::scan::ArrowRecordBatchStream> {
    Ok(ArrowReaderBuilder::new(table.file_io().clone(), Runtime::current())
        .with_row_selection_enabled(true)
        .build()
        .read(futures::stream::iter(tasks.into_iter().map(Ok)).boxed())?
        .stream())
}

/// `schema` plus the fields of `full` with ids in `ids` that `schema` lacks.
fn with_fields(schema: &ArrowSchemaRef, full: &ArrowSchemaRef, ids: &BTreeSet<i32>) -> ArrowSchemaRef {
    let mut fields: Vec<arrow_schema::FieldRef> = schema.fields().iter().cloned().collect();
    for f in full.fields() {
        if field_id(f).is_some_and(|id| ids.contains(&id)) && !fields.iter().any(|x| field_id(x) == field_id(f)) {
            fields.push(f.clone());
        }
    }
    Arc::new(arrow_schema::Schema::new(fields))
}

/// `schema` + `_file: Utf8` + `_pos: Int64`.
fn with_position_fields(schema: &ArrowSchemaRef) -> ArrowSchemaRef {
    let mut fields: Vec<arrow_schema::FieldRef> = schema.fields().iter().cloned().collect();
    fields.push(Arc::new(arrow_schema::Field::new(OUT_FILE, arrow_schema::DataType::Utf8, false)));
    fields.push(Arc::new(arrow_schema::Field::new(OUT_POS, arrow_schema::DataType::Int64, false)));
    Arc::new(arrow_schema::Schema::new(fields))
}

/// Point-read rows (one per position, ascending) + `_file`/`_pos` columns.
fn attach_positions(schema: &ArrowSchemaRef, batches: &[RecordBatch], path: &str, positions: &BTreeSet<i64>) -> Result<RecordBatch> {
    let b = arrow_select::concat::concat_batches(schema, batches).map_err(crate::error::ext("concat point reads"))?;
    if b.num_rows() != positions.len() {
        return Err(unexpected(format!(
            "point read of {path} returned {} rows for {} positions",
            b.num_rows(),
            positions.len()
        )));
    }
    let mut cols = b.columns().to_vec();
    cols.push(Arc::new(arrow_array::StringArray::from(vec![path; positions.len()])));
    cols.push(Arc::new(Int64Array::from_iter_values(positions.iter().copied())));
    RecordBatch::try_new(with_position_fields(schema), cols).map_err(crate::error::ext("attach positions"))
}

/// The iceberg reader emits `_file` run-end encoded; make it plain `Utf8`.
pub(crate) fn normalize_file_col(b: &RecordBatch) -> Result<RecordBatch> {
    let Ok(i) = b.schema().index_of(OUT_FILE) else { return Ok(b.clone()) };
    if b.column(i).data_type() == &arrow_schema::DataType::Utf8 {
        return Ok(b.clone());
    }
    let mut cols = b.columns().to_vec();
    cols[i] = Arc::new(to_string_array(&cols[i])?);
    let mut fields: Vec<arrow_schema::FieldRef> = b.schema().fields().iter().cloned().collect();
    fields[i] = Arc::new(arrow_schema::Field::new(OUT_FILE, arrow_schema::DataType::Utf8, false));
    RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), cols).map_err(crate::error::ext("normalize _file"))
}

fn arrow_schema_for(table: &Table, cols: &[String]) -> Result<ArrowSchemaRef> {
    let schema = table.metadata().current_schema();
    let full = schema_to_arrow_schema(schema)?;
    let fields = cols
        .iter()
        .map(|c| full.field_with_name(c).cloned().map_err(|_| invalid(format!("column {c} not found"))))
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(arrow_schema::Schema::new(fields)))
}
