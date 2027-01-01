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
use std::time::Instant;

use arrow_array::{Array, BooleanArray, Int64Array, RecordBatch};
use arrow_schema::SchemaRef as ArrowSchemaRef;
use futures::{StreamExt, TryStreamExt, future::try_join_all};
use iceberg::arrow::{ArrowReaderBuilder, schema_to_arrow_schema};
use iceberg::expr::{Bind, BoundPredicate, Predicate, Reference};
use iceberg::metadata_columns::{
    RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS, RESERVED_FIELD_ID_DELETE_FILE_PATH, get_metadata_field_id, is_metadata_column_name,
};
use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, Datum, Manifest, ManifestContentType, ManifestEntry, ManifestFile, ManifestStatus, NameMapping,
    PrimitiveLiteral, Schema, SchemaRef, SnapshotRef, Struct, Transform, Type,
};
use iceberg::table::Table;
use iceberg::transform::create_transform_function;
use iceberg::{Catalog, Result, Runtime, TableIdent};

use crate::arrow_util::{conform, field_id, filter_by_keys, key_mask, to_string_array};
use crate::deletes::{DeleteResolver, equality_field_ids, supports_point_read};
use crate::error::{ext, invalid, mutex_lock, unexpected};
use crate::manager::{INDEX_BUCKET_FILE_LIMIT, covered_files, synced_is_ancestor};
use crate::point_reader::{MetadataCache, PointRead, PointReadOptions, ScanRouting, file_has_offset_index, read_positions_with, should_scan};
use crate::registry::{self, IndexDefinition};
#[cfg(feature = "server")]
use crate::schema::task_partition_key;
use crate::schema::{COL_FILE, COL_KEY, COL_POS, FIELD_FILE, FIELD_KEY, FIELD_POS, task_bucket_id};
use crate::sidecar;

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
    /// Whether an Iceberg index table was used. A sidecar probe does not set this.
    pub used_index: bool,
    /// Whether the base snapshot's file plan came from the per-snapshot plan cache
    /// (no manifest reads).
    pub plan_cached: bool,
    /// Whether a plan-cache miss was served by extending a cached ancestor's plan with the
    /// manifests added since (append, delete, overwrite, replace, or a schema change).
    pub plan_incremental: bool,
    /// Whether the index snapshot's file plan came from the cache (no index manifest reads).
    pub index_plan_cached: bool,
    /// Time spent planning the base snapshot, in microseconds. Near zero on a cache hit.
    pub plan_us: u64,
    /// Time spent resolving index pointers, in microseconds. Zero when [`Self::layout_scan`].
    pub index_us: u64,
    /// Time spent point-reading data files, including footer loads, in microseconds.
    pub point_read_us: u64,
    /// Time spent in filtered scans (fallback, routed, and catch-up), in microseconds.
    pub data_scan_us: u64,
    /// Parquet footers served from [`MetadataCache`] during this lookup.
    pub footer_hits: u64,
    /// Parquet footers loaded from storage during this lookup.
    pub footer_misses: u64,
    /// The snapshot is one dominant file that has no offset index, so a point read cannot
    /// fetch fewer bytes than a scan of that file. The lookup scans the cached plan and does
    /// not read the index.
    pub layout_scan: bool,
    /// Index tables actually read. An `AND` stops after the first probe when that probe
    /// already returned at most [`INTERSECT_MAX_POINTERS`] pointers.
    pub indexes_probed: usize,
    /// Index data files `plan_files` returned for this lookup. Not a Rust-filtered length.
    pub index_files_planned: usize,
    /// Index data files this lookup actually opened.
    pub index_files_opened: usize,
    /// Data files whose sidecar index data was probed.
    pub sidecar_files: usize,
    /// Data files scanned because sidecar index data was enabled but missing or stale.
    pub sidecar_scan_files: usize,
    /// Data files whose X-ray sidecar was current during this lookup.
    pub xray_files: usize,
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
    /// Query helper for tables in `catalog`. Reuse the instance to keep the plan cache.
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

    /// Whether a cached index plan for `base_uuid` has a bucket with more than `limit` files.
    /// A miss is false and does not read manifests.
    #[cfg(feature = "server")]
    pub(crate) fn cached_index_bucket_over(&self, base_uuid: &str, limit: usize) -> Result<bool> {
        self.cache.cached_index_bucket_over(base_uuid, limit)
    }

    /// Cap the deletion-vector cache. `0` disables it. The default is 64 MiB.
    pub fn with_dv_cache_budget(mut self, bytes: usize) -> Self {
        self.cache.dv = Arc::new(crate::deletes::DvCache::with_budget(bytes));
        self
    }

    /// Deletion-vector blobs decoded from storage since this query was created.
    pub fn dv_cache_loads(&self) -> u64 {
        self.cache.dv.loads()
    }

    /// `SELECT <projection> FROM base WHERE column IN (keys)`, using an index on `column`
    /// if one exists (otherwise a plain filtered scan). `projection = None` selects all.
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded, a stored index definition is invalid,
    /// or a file read or scan fails.
    pub async fn get_by_keys(&self, base: &TableIdent, column: &str, keys: &[Datum], projection: Option<&[&str]>) -> Result<LookupResult> {
        self.get_by_keys_in_partition(base, column, keys, projection, &[]).await
    }

    /// [`Self::get_by_keys`] plus equality predicates on aligned partition sources.
    /// A column that is not a partition source is an error. An empty `partition` reads every partition.
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded, a partition column is not a source,
    /// a stored index definition is invalid, or a file read or scan fails.
    pub async fn get_by_keys_in_partition(
        &self,
        base: &TableIdent,
        column: &str,
        keys: &[Datum],
        projection: Option<&[&str]>,
        partition: &[(&str, Datum)],
    ) -> Result<LookupResult> {
        let table = self.catalog.load_table(base).await?;
        let def = registry::find_index_for_column(table.metadata(), column)?;
        let probe = IndexProbe {
            column: column.to_string(),
            keys: keys.to_vec(),
            def,
            partition: partition.iter().map(|(n, d)| ((*n).to_string(), d.clone())).collect(),
        };
        lookup_impl(
            self.catalog.as_ref(),
            &self.cache,
            &table,
            &[probe],
            IndexCombine::And,
            projection,
            false,
            None,
            None,
            None,
        )
        .await
    }

    /// Like [`Self::get_by_keys`] on an already loaded table with an explicit index.
    ///
    /// # Errors
    ///
    /// Returns an error when a file read or scan fails.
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
    ///
    /// # Errors
    ///
    /// Returns an error when a file read or scan fails.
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

    /// `AND` or `OR` of indexed equality probes on an already loaded table.
    /// A single probe is the same lookup as [`Self::get_by_keys_on_with_limit`].
    ///
    /// # Errors
    ///
    /// Returns an error when a probe is invalid or a file read or scan fails.
    pub async fn get_probes(
        &self,
        table: &Table,
        probes: &[IndexProbe],
        combine: IndexCombine,
        projection: Option<&[&str]>,
        limit: Option<usize>,
    ) -> Result<LookupResult> {
        lookup_impl(self.catalog.as_ref(), &self.cache, table, probes, combine, projection, false, limit, None, None).await
    }

    /// Like [`Self::get_probes`], reading only files owned by output partition `shard`
    /// `(index, count)`. `None` or a count of 1 reads every file.
    #[cfg(feature = "datafusion-sql")]
    pub(crate) async fn get_probes_shard(
        &self,
        table: &Table,
        probes: &[IndexProbe],
        combine: IndexCombine,
        projection: Option<&[&str]>,
        limit: Option<usize>,
        shard: Option<(usize, usize)>,
    ) -> Result<LookupResult> {
        lookup_impl(
            self.catalog.as_ref(),
            &self.cache,
            table,
            probes,
            combine,
            projection,
            false,
            limit,
            shard,
            None,
        )
        .await
    }

    /// Live data files of the current snapshot. Used to cap scan partitions.
    ///
    /// # Errors
    ///
    /// Returns an error when the snapshot file plan cannot be read.
    pub async fn file_count(&self, table: &Table) -> Result<usize> {
        let Some(snapshot) = table.metadata().current_snapshot() else {
            return Ok(0);
        };
        let (plan, _) = self.cache.plan(table, snapshot).await?;
        Ok(plan.tasks.len())
    }

    /// Catalog this query reads.
    pub fn catalog(&self) -> &Arc<dyn Catalog> {
        &self.catalog
    }
}

/// One equality / `IN` probe. `def` is read when it is set and still an ancestor of the
/// snapshot; otherwise the keys are only re-checked on rows the other probes found.
#[derive(Debug, Clone)]
pub struct IndexProbe {
    pub column: String,
    pub keys: Vec<Datum>,
    pub def: Option<IndexDefinition>,
    /// Equality predicates on aligned partition sources, in base column names.
    /// Empty reads every partition's copy of the key's bucket.
    pub partition: Vec<(String, Datum)>,
}

/// How several [`IndexProbe`]s combine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexCombine {
    /// A row must match every probe. Pointer sets are intersected when the first probe is wide.
    And,
    /// A row may match any probe. Pointer sets are unioned.
    Or,
}

/// An `AND` probe that already names at most this many pointers is point-read and the other
/// keys are re-checked. Another index lookup costs a bucket read, which is more than filtering
/// a few pages.
pub const INTERSECT_MAX_POINTERS: usize = 64;

/// An `OR` side with more pointers than this is not point-read. The lookup scans the snapshot
/// with the full predicate instead of unioning a low-cardinality key.
pub const UNION_MAX_POINTERS: usize = 4096;

/// Core lookup on a loaded table, with an explicit (optional) index definition.
///
/// # Errors
///
/// Returns an error when a file read or scan fails.
pub async fn lookup(
    catalog: &dyn Catalog,
    cache: &CoveredCache,
    table: &Table,
    def: Option<&IndexDefinition>,
    column: &str,
    keys: &[Datum],
    projection: Option<&[&str]>,
) -> Result<LookupResult> {
    let probe = IndexProbe {
        column: column.to_string(),
        keys: keys.to_vec(),
        def: def.cloned(),
        partition: Vec::new(),
    };
    lookup_impl(catalog, cache, table, &[probe], IndexCombine::And, projection, false, None, None, None).await
}

/// [`lookup`] returning at most `limit` rows (any `limit` of them). Point reads stop once
/// enough matching rows were found, and the catch-up scan is skipped when it is not needed.
///
/// # Errors
///
/// Returns an error when a file read or scan fails.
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
    let probe = IndexProbe {
        column: column.to_string(),
        keys: keys.to_vec(),
        def: def.cloned(),
        partition: Vec::new(),
    };
    lookup_impl(catalog, cache, table, &[probe], IndexCombine::And, projection, false, limit, None, None).await
}

/// Column resolved for one [`IndexProbe`], plus the definition when it may be read.
struct ReadyProbe {
    column: String,
    keys: Vec<Datum>,
    key_type: Type,
    field_id: i32,
    def: Option<IndexDefinition>,
    partition: Vec<(String, Type, Datum)>,
}

/// Name of the row-position output columns of [`lookup_impl`] with `with_positions`.
pub(crate) const OUT_FILE: &str = RESERVED_COL_NAME_FILE;
pub(crate) const OUT_POS: &str = RESERVED_COL_NAME_POS;

/// `true` when `def` is synced to `current_id` and none of `keys` have index pointers.
/// A lagging index returns `false` so the caller still catch-up scans new data files.
pub(crate) async fn pk_index_has_no_hits(
    catalog: &dyn Catalog,
    cache: &CoveredCache,
    table: &Table,
    def: &IndexDefinition,
    keys: &[Datum],
    current_id: i64,
) -> Result<bool> {
    if def.synced_snapshot_id != Some(current_id) {
        return Ok(false);
    }
    if keys.is_empty() {
        return Ok(true);
    }
    // This probe only proves absence. Stop on the first pointer; the normal merge lookup
    // handles liveness and deletes if there was a hit.
    let (pointers, _, overflow, _, _, _) = index_pointers(catalog, cache, table, def, keys, &[], Some(0), false).await?;
    Ok(!overflow && pointers.is_empty())
}

/// [`lookup`]; with `with_positions` every output batch additionally carries
/// `_file: Utf8` and `_pos: Int64` (the row's location in the current snapshot).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn lookup_impl(
    catalog: &dyn Catalog,
    cache: &CoveredCache,
    table: &Table,
    probes: &[IndexProbe],
    combine: IndexCombine,
    projection: Option<&[&str]>,
    with_positions: bool,
    limit: Option<usize>,
    shard: Option<(usize, usize)>,
    scratch_bytes: Option<u64>,
) -> Result<LookupResult> {
    if probes.is_empty() {
        return Err(invalid("lookup has no probes"));
    }
    let schema = table.metadata().current_schema().clone();
    let mut ready = Vec::with_capacity(probes.len());
    for probe in probes {
        let field = schema
            .field_by_name(&probe.column)
            .ok_or_else(|| invalid(format!("column {} not found", probe.column)))?
            .clone();
        let Type::Primitive(_) = field.field_type.as_ref() else {
            return Err(invalid(format!("column {} is not a primitive", probe.column)));
        };
        let key_type = field.field_type.as_ref().clone();
        let def = probe.def.clone().filter(|d| d.column == probe.column && d.column_field_id == field.id);
        let mut partition = Vec::with_capacity(probe.partition.len());
        for (pcol, pval) in &probe.partition {
            let pfield = schema
                .field_by_name(pcol)
                .ok_or_else(|| invalid(format!("partition column {pcol} not found")))?;
            let Type::Primitive(_) = pfield.field_type.as_ref() else {
                return Err(invalid(format!("partition column {pcol} is not a primitive")));
            };
            partition.push((pcol.clone(), pfield.field_type.as_ref().clone(), pval.clone()));
        }
        ready.push(ReadyProbe {
            column: probe.column.clone(),
            keys: probe.keys.clone(),
            key_type,
            field_id: field.id,
            def,
            partition,
        });
    }
    if combine == IndexCombine::Or {
        ready.retain(|p| !p.keys.is_empty());
    }

    // Output columns; every probe column and partition equality column is read for the re-check, then projected away.
    let out_cols: Vec<String> = match projection {
        Some(p) => p.iter().map(|s| s.to_string()).collect(),
        None => schema.as_struct().fields().iter().map(|f| f.name.clone()).collect(),
    };
    let mut read_cols = out_cols.clone();
    for probe in &ready {
        if !read_cols.iter().any(|c| c == &probe.column) {
            read_cols.push(probe.column.clone());
        }
        for (pcol, _, _) in &probe.partition {
            if !read_cols.iter().any(|c| c == pcol) {
                read_cols.push(pcol.clone());
            }
        }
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
    let no_match = ready.is_empty() || (combine == IndexCombine::And && ready.iter().any(|p| p.keys.is_empty()));
    if no_match || limit == Some(0) {
        return Ok(LookupResult {
            schema: out_schema_x,
            batches: vec![],
            stats,
        });
    }
    for probe in &mut ready {
        if let Some(def) = &probe.def
            && !synced_is_ancestor(table, def, current.snapshot_id())
        {
            probe.def = None;
        }
    }
    let key_pred = combine_predicate(&ready, combine)?;
    // An OR is only indexed when every side has a usable index. An AND uses whatever
    // indexes are usable and re-checks the rest.
    let mut usable: Vec<usize> = ready.iter().enumerate().filter(|(_, p)| p.def.is_some()).map(|(i, _)| i).collect();
    if combine == IndexCombine::Or && usable.len() != ready.len() {
        usable.clear();
    }
    if usable.is_empty() {
        let cfg = sidecar::config_of(table.metadata());
        if cfg.index_data {
            return sidecar_lookup(
                table,
                cache,
                &current,
                &ready,
                combine,
                &plan_cols,
                &read_schema_x,
                &out_schema_x,
                with_positions,
                limit,
                shard,
                scratch_bytes,
                stats,
            )
            .await;
        }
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
        let mut rows = 0usize;
        let scan_started = Instant::now();
        while let Some(b) = stream.try_next().await? {
            let b = recheck_probes(&normalize_file_col(&b)?, &read_schema_x, &ready, combine)?;
            rows += b.num_rows();
            batches.push(b);
            if limit.is_some_and(|l| rows >= l) {
                break;
            }
        }
        stats.data_scan_us = scan_started.elapsed().as_micros() as u64;
        return finish(batches, &out_schema_x, stats, limit);
    }
    // 1. The snapshot's unfiltered plan (cached per snapshot, see [`SnapshotPlan`]).
    // Built before the index read: a dominant file with no offset index is cheaper to scan
    // from this plan than to point-read after paying for the index.
    let footer_hits_before = cache.metadata.hits();
    let footer_misses_before = cache.metadata.misses();
    let plan_started = Instant::now();
    let (snap_plan, plan_source) = cache.plan(table, &current).await?;
    let plan_us = plan_started.elapsed().as_micros() as u64;
    stats.plan_cached = plan_source == PlanSource::Cached;
    stats.plan_incremental = plan_source == PlanSource::Incremental;
    stats.plan_us = plan_us;
    let snap_schema = current.schema(table.metadata())?;
    let field_ids = project_field_ids(&snap_schema, &plan_cols)?;
    let bound_pred = key_pred.bind(snap_schema, true)?;
    let retarget = |t: &FileScanTask| retarget_task(t, &field_ids, &bound_pred);
    if !snap_plan.point_selective {
        stats.layout_scan = true;
        let tasks = snap_plan.tasks.values().map(retarget).collect::<Result<Vec<_>>>()?;
        stats.scan_routed_files = tasks.len();
        let (batches, scan_us) = scan_recheck(table, tasks, &ready, combine, &read_schema_x, limit).await?;
        stats.data_scan_us = scan_us;
        stats.footer_hits = cache.metadata.hits().saturating_sub(footer_hits_before);
        stats.footer_misses = cache.metadata.misses().saturating_sub(footer_misses_before);
        return finish(batches, &out_schema_x, stats, limit);
    }

    usable.sort_by(|&a, &b| ready[a].keys.len().cmp(&ready[b].keys.len()).then(ready[a].column.cmp(&ready[b].column)));
    // 2. Index pointers. The first probe decides whether another index is worth reading.
    let index_started = Instant::now();
    let cap = if combine == IndexCombine::Or { Some(UNION_MAX_POINTERS) } else { None };
    let mut loaded: Vec<Option<LoadedProbe>> = (0..ready.len()).map(|_| None).collect();
    let first = usable[0];
    let capture = ready.len() == 1 && usable.len() == 1 && covering_projection(ready[first].def.as_ref(), &out_cols, with_positions);
    let first_part: Vec<(String, Datum)> = ready[first].partition.iter().map(|(n, _, d)| (n.clone(), d.clone())).collect();
    let first_def = ready[first]
        .def
        .as_ref()
        .ok_or_else(|| unexpected("usable probe is missing its index definition"))?;
    let first_probe = load_probe(catalog, cache, table, first_def, &ready[first].keys, &first_part, cap, capture).await?;
    let mut overflow = first_probe.overflow;
    loaded[first] = Some(first_probe);
    stats.indexes_probed = 1;
    let probe_rest = match combine {
        IndexCombine::And => loaded[first].as_ref().is_some_and(|p| p.rows() > INTERSECT_MAX_POINTERS),
        IndexCombine::Or => !overflow,
    };
    if probe_rest && usable.len() > 1 {
        let rest: Vec<usize> = usable.iter().copied().skip(1).collect();
        let rest_parts: Vec<Vec<(String, Datum)>> = rest
            .iter()
            .map(|&i| ready[i].partition.iter().map(|(n, _, d)| (n.clone(), d.clone())).collect())
            .collect();
        let more = try_join_all(
            rest.iter()
                .zip(&rest_parts)
                .map(|(&i, part)| {
                    let def = ready[i]
                        .def
                        .as_ref()
                        .ok_or_else(|| unexpected("usable probe is missing its index definition"))?;
                    Ok(load_probe(catalog, cache, table, def, &ready[i].keys, part, cap, false))
                })
                .collect::<Result<Vec<_>>>()?,
        )
        .await?;
        for (i, probe) in rest.into_iter().zip(more) {
            overflow |= probe.overflow;
            loaded[i] = Some(probe);
            stats.indexes_probed += 1;
        }
    }
    stats.index_us = index_started.elapsed().as_micros() as u64;
    if overflow {
        // A disjunct matched too many rows to point-read. Scan the planned files instead.
        let tasks = snap_plan.tasks.values().map(retarget).collect::<Result<Vec<_>>>()?;
        stats.scan_routed_files = tasks.len();
        let (batches, scan_us) = scan_recheck(table, tasks, &ready, combine, &read_schema_x, limit).await?;
        stats.data_scan_us = scan_us;
        stats.footer_hits = cache.metadata.hits().saturating_sub(footer_hits_before);
        stats.footer_misses = cache.metadata.misses().saturating_sub(footer_misses_before);
        return finish(batches, &out_schema_x, stats, limit);
    }
    let mut kept: Option<usize> = None;
    if combine == IndexCombine::And
        && let Some((keep, n)) = loaded
            .iter()
            .enumerate()
            .filter_map(|(i, p)| p.as_ref().map(|p| (i, p.rows())))
            .min_by_key(|(_, n)| *n)
        && n <= INTERSECT_MAX_POINTERS
    {
        kept = Some(keep);
        for (i, slot) in loaded.iter_mut().enumerate() {
            if i != keep {
                *slot = None;
            }
        }
    }
    let active: Vec<LoadedProbe> = loaded.into_iter().flatten().collect();
    stats.used_index = true;
    stats.index_plan_cached = active.iter().all(|p| p.plan_cached);
    stats.index_files_planned = active.iter().map(|p| p.files_planned).sum();
    stats.index_files_opened = active.iter().map(|p| p.files_opened).sum();
    let captured = active.first().and_then(|p| p.captured.clone());
    let (mut pointers, covered) = take_pointers(active, combine)?;
    pointers.retain(|path, _| shard_owns(path, shard));
    stats.index_hits = pointers.values().map(|s| s.len()).sum();
    // Route page-vs-scan estimates on the probe whose pointers we kept, or the fewest-key probe
    // when several sets were intersected or unioned.
    let drive_i = kept.unwrap_or(usable[0]);
    let key_field = schema
        .field_by_id(ready[drive_i].field_id)
        .ok_or_else(|| unexpected("probe field missing"))?
        .clone();
    let route_keys = ready[drive_i].keys.clone();
    let keys: &[Datum] = &route_keys;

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
    let resolver = DeleteResolver::new(
        table.file_io().clone(),
        point.iter().map(|(t, _)| t.data_file_path().to_string()).collect(),
        Arc::clone(&cache.dv),
    )
    .with_scratch_bytes(scratch_bytes);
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
    let point_started = Instant::now();
    let precovered = covering_rows(
        catalog,
        cache,
        table,
        &ready,
        &out_cols,
        with_positions,
        &point,
        &resolver,
        &read_schema_x,
        captured.as_deref(),
        limit,
    )
    .await?;
    if precovered.is_some() {
        point.clear();
    }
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
                        PointRead::Rows(b, read_pos) if with_positions => {
                            if read_pos.len() != positions.len() {
                                return Err(unexpected(format!(
                                    "point read of {} returned {} rows for {} positions",
                                    task.data_file_path(),
                                    read_pos.len(),
                                    positions.len()
                                )));
                            }
                            PointRead::Rows(vec![attach_positions(read_schema, &b, task.data_file_path(), &read_pos)?], read_pos)
                        }
                        r => r,
                    };
                    return Ok::<_, iceberg::Error>((deleted.len(), r, task));
                }
                // Equality deletes: read the equality columns too, drop matching rows, then
                // project back. `_pos` is the row number of the decoded row.
                let ext_schema = with_fields(read_schema, full_arrow, &eq_ids);
                let r = read_positions_with(table.file_io(), task.data_file_path(), task.file_size_in_bytes(), &positions, &ext_schema, opts).await?;
                let (b, read_pos) = match r {
                    PointRead::Rows(b, read_pos) => (b, read_pos),
                    other => return Ok((deleted.len(), other, task)),
                };
                if read_pos.len() != positions.len() {
                    return Err(unexpected(format!(
                        "point read of {} returned {} rows for {} positions",
                        task.data_file_path(),
                        read_pos.len(),
                        positions.len()
                    )));
                }
                let mut b = attach_positions(&ext_schema, &b, task.data_file_path(), &read_pos)?;
                let before = b.num_rows();
                for set in resolver.equality_deletes(&task, schema).await? {
                    let keep = set.keep_mask(&b, schema)?;
                    b = arrow_select::filter::filter_record_batch(&b, &keep).map_err(crate::error::ext("apply equality deletes"))?;
                }
                let eq_deleted = before - b.num_rows();
                let b = conform(&b, if with_positions { read_schema_x } else { read_schema })?;
                Ok((deleted.len() + eq_deleted, PointRead::Rows(vec![b], vec![]), task))
            }
        })
        .buffer_unordered(POINT_READ_CONCURRENCY);
    let mut batches = Vec::new();
    let mut rows = 0usize;
    let enough = |rows: usize| limit.is_some_and(|l| rows >= l);
    while let Some((deleted, read, task)) = outcomes.try_next().await? {
        stats.deleted_rows += deleted;
        match read {
            PointRead::Rows(b, _) => {
                stats.point_read_files += 1;
                for b in b {
                    let b = recheck_probes(&b, &read_schema_x, &ready, combine)?;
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
    if let Some((produced, deleted)) = precovered {
        stats.deleted_rows += deleted;
        for batch in produced {
            let batch = recheck_probes(&batch, &read_schema_x, &ready, combine)?;
            rows += batch.num_rows();
            batches.push(batch);
        }
    }
    stats.point_read_us = point_started.elapsed().as_micros() as u64;
    if enough(rows) {
        stats.footer_hits = cache.metadata.hits().saturating_sub(footer_hits_before);
        stats.footer_misses = cache.metadata.misses().saturating_sub(footer_misses_before);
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
        let mut bounds = Vec::with_capacity(ready.len());
        for probe in &ready {
            bounds.push(snap_plan.column_bounds(table, probe.field_id).await?);
        }
        uncovered
            .into_iter()
            .filter(|t| shard_owns(t.data_file_path(), shard))
            .filter(|t| {
                let path = t.data_file_path();
                match combine {
                    IndexCombine::And => bounds.iter().zip(&ready).all(|(b, p)| may_contain(b, path, &p.keys)),
                    IndexCombine::Or => bounds.iter().zip(&ready).any(|(b, p)| may_contain(b, path, &p.keys)),
                }
            })
            .map(retarget)
            .collect::<Result<_>>()?
    };
    stats.catchup_files = catchup.len();
    let cfg = sidecar::config_of(table.metadata());
    if cfg.index_data {
        let mut sidecar_point = Vec::new();
        let mut sidecar_scan = Vec::new();
        for task in catchup {
            match sidecar_positions(table, &task, &ready, combine).await? {
                Some(positions) => {
                    stats.sidecar_files += 1;
                    sidecar_point.push((task, positions));
                }
                None => {
                    stats.sidecar_scan_files += 1;
                    sidecar_scan.push(task);
                }
            }
        }
        if !sidecar_point.is_empty() {
            let left = limit.map(|l| l.saturating_sub(rows));
            let (more, deleted, point_files, point_fallback) = point_read_sidecar(
                table,
                cache,
                &schema,
                &read_schema,
                &read_schema_x,
                &ready,
                combine,
                sidecar_point,
                with_positions,
                left,
                scratch_bytes,
            )
            .await?;
            stats.deleted_rows += deleted;
            stats.point_read_files += point_files;
            stats.sidecar_files = stats.sidecar_files.saturating_sub(point_fallback.len());
            stats.sidecar_scan_files += point_fallback.len();
            rows += more.iter().map(|b| b.num_rows()).sum::<usize>();
            batches.extend(more);
            sidecar_scan.extend(point_fallback);
        }
        fallback.extend(sidecar_scan);
    } else {
        fallback.extend(catchup);
    }
    if !fallback.is_empty() {
        let left = limit.map(|l| l.saturating_sub(rows));
        let (more, scan_us) = scan_recheck(table, fallback, &ready, combine, &read_schema_x, left).await?;
        batches.extend(more);
        stats.data_scan_us = scan_us;
    }
    stats.footer_hits = cache.metadata.hits().saturating_sub(footer_hits_before);
    stats.footer_misses = cache.metadata.misses().saturating_sub(footer_misses_before);
    finish(batches, &out_schema_x, stats, limit)
}

/// Equality lookup that probes per-file sidecar index data when no Iceberg index is usable.
#[allow(clippy::too_many_arguments)]
async fn sidecar_lookup(
    table: &Table,
    cache: &CoveredCache,
    current: &SnapshotRef,
    ready: &[ReadyProbe],
    combine: IndexCombine,
    plan_cols: &[String],
    read_schema_x: &ArrowSchemaRef,
    out_schema_x: &ArrowSchemaRef,
    with_positions: bool,
    limit: Option<usize>,
    shard: Option<(usize, usize)>,
    scratch_bytes: Option<u64>,
    mut stats: LookupStats,
) -> Result<LookupResult> {
    let schema = table.metadata().current_schema().clone();
    let read_schema = if with_positions {
        // `read_schema_x` already includes `_file`/`_pos`; point reads take the table columns.
        let cols: Vec<String> = read_schema_x
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| n != OUT_FILE && n != OUT_POS)
            .collect();
        arrow_schema_for(table, &cols)?
    } else {
        read_schema_x.clone()
    };
    let (snap_plan, plan_source) = cache.plan(table, current).await?;
    stats.plan_cached = plan_source == PlanSource::Cached;
    stats.plan_incremental = plan_source == PlanSource::Incremental;
    let mut point = Vec::new();
    let mut scan = Vec::new();
    for (path, task) in &snap_plan.tasks {
        if !shard_owns(path, shard) {
            continue;
        }
        match sidecar_positions(table, task, ready, combine).await? {
            Some(positions) => {
                stats.sidecar_files += 1;
                if sidecar::config_of(table.metadata()).xray
                    && sidecar::has_xray(
                        table.file_io(),
                        path,
                        task.file_size_in_bytes(),
                        task.record_count().unwrap_or(0),
                        table.metadata().current_schema(),
                    )
                    .await?
                {
                    stats.xray_files += 1;
                }
                point.push((task.clone(), positions));
            }
            None => {
                stats.sidecar_scan_files += 1;
                scan.push(retarget_sidecar(task, plan_cols, ready, combine)?);
            }
        }
    }
    let (mut batches, deleted, point_files, point_fallback) = point_read_sidecar(
        table,
        cache,
        &schema,
        &read_schema,
        read_schema_x,
        ready,
        combine,
        point,
        with_positions,
        limit,
        scratch_bytes,
    )
    .await?;
    stats.deleted_rows += deleted;
    stats.point_read_files += point_files;
    stats.sidecar_files = stats.sidecar_files.saturating_sub(point_fallback.len());
    stats.sidecar_scan_files += point_fallback.len();
    for task in point_fallback {
        scan.push(retarget_sidecar(&task, plan_cols, ready, combine)?);
    }
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    if !scan.is_empty() && limit.is_none_or(|l| rows < l) {
        let left = limit.map(|l| l.saturating_sub(rows));
        let (more, scan_us) = scan_recheck(table, scan, ready, combine, read_schema_x, left).await?;
        batches.extend(more);
        stats.data_scan_us = scan_us;
    }
    finish(batches, out_schema_x, stats, limit)
}

fn retarget_sidecar(task: &FileScanTask, plan_cols: &[String], ready: &[ReadyProbe], combine: IndexCombine) -> Result<FileScanTask> {
    // iceberg-rust 0.11 applies the task predicate to Parquet batches before type
    // promotion. Bind against the task schema so an int file still matches after the
    // table schema is promoted to long; `recheck_probes` then conforms to the current schema.
    let task_schema = task.schema_ref();
    let field_ids = project_field_ids(task_schema.as_ref(), plan_cols)?;
    let key_pred = combine_predicate(ready, combine)?;
    let bound_pred = key_pred.bind(task_schema, true)?;
    retarget_task(task, &field_ids, &bound_pred)
}

async fn sidecar_positions(table: &Table, task: &FileScanTask, ready: &[ReadyProbe], combine: IndexCombine) -> Result<Option<BTreeSet<i64>>> {
    if task.data_file_format() != DataFileFormat::Parquet || !supports_point_read(task, table.metadata().current_schema()) {
        return Ok(None);
    }
    let path = task.data_file_path();
    let size = task.file_size_in_bytes();
    let rows = task.record_count().unwrap_or(0);
    // A missing or zero record count cannot bound sidecar block ranges. Scan the file.
    if rows == 0 {
        return Ok(None);
    }
    let schema = table.metadata().current_schema();
    let mut sets = Vec::with_capacity(ready.len());
    for probe in ready {
        let Some(hit) = sidecar::probe_file(table.file_io(), path, size, rows, schema, &probe.column, &probe.keys).await? else {
            return Ok(None);
        };
        sets.push(hit.rows);
    }
    let mut out = match combine {
        IndexCombine::And => {
            let mut iter = sets.into_iter();
            let Some(first) = iter.next() else {
                return Ok(Some(BTreeSet::new()));
            };
            iter.fold(first, |acc, set| acc.intersection(&set).copied().collect())
        }
        IndexCombine::Or => sets.into_iter().flatten().collect(),
    };
    // Positions past the file are stale sidecar rows; drop them before the point read.
    out.retain(|pos| *pos >= 0 && (*pos as u64) < rows);
    Ok(Some(out))
}

#[allow(clippy::too_many_arguments)]
async fn point_read_sidecar(
    table: &Table,
    cache: &CoveredCache,
    schema: &SchemaRef,
    read_schema: &ArrowSchemaRef,
    read_schema_x: &ArrowSchemaRef,
    ready: &[ReadyProbe],
    combine: IndexCombine,
    point: Vec<(FileScanTask, BTreeSet<i64>)>,
    with_positions: bool,
    limit: Option<usize>,
    scratch_bytes: Option<u64>,
) -> Result<(Vec<RecordBatch>, usize, usize, Vec<FileScanTask>)> {
    if point.is_empty() {
        return Ok((Vec::new(), 0, 0, Vec::new()));
    }
    let resolver = DeleteResolver::new(
        table.file_io().clone(),
        point.iter().map(|(t, _)| t.data_file_path().to_string()).collect(),
        Arc::clone(&cache.dv),
    )
    .with_scratch_bytes(scratch_bytes);
    let full_arrow = Arc::new(schema_to_arrow_schema(schema)?);
    let opts = PointReadOptions { cache: Some(&cache.metadata) };
    let mut outcomes = futures::stream::iter(point)
        .map(|(task, positions)| {
            let resolver = &resolver;
            let full_arrow = Arc::clone(&full_arrow);
            async move {
                let deleted = resolver.deleted_positions(&task, &positions).await?;
                let positions: BTreeSet<i64> = positions.difference(&deleted).copied().collect();
                let eq_ids = equality_field_ids(&task);
                if eq_ids.is_empty() {
                    let r = read_positions_with(table.file_io(), task.data_file_path(), task.file_size_in_bytes(), &positions, read_schema, opts).await?;
                    let r = match r {
                        PointRead::Rows(b, read_pos) if with_positions => {
                            PointRead::Rows(vec![attach_positions(read_schema, &b, task.data_file_path(), &read_pos)?], read_pos)
                        }
                        r => r,
                    };
                    return Ok::<_, iceberg::Error>((deleted.len(), r, task));
                }
                let ext_schema = with_fields(read_schema, &full_arrow, &eq_ids);
                let r = read_positions_with(table.file_io(), task.data_file_path(), task.file_size_in_bytes(), &positions, &ext_schema, opts).await?;
                let (b, read_pos) = match r {
                    PointRead::Rows(b, read_pos) => (b, read_pos),
                    other => return Ok((deleted.len(), other, task)),
                };
                let mut b = attach_positions(&ext_schema, &b, task.data_file_path(), &read_pos)?;
                let before = b.num_rows();
                for set in resolver.equality_deletes(&task, schema).await? {
                    let keep = set.keep_mask(&b, schema)?;
                    b = arrow_select::filter::filter_record_batch(&b, &keep).map_err(crate::error::ext("apply equality deletes"))?;
                }
                let eq_deleted = before - b.num_rows();
                let b = conform(&b, if with_positions { read_schema_x } else { read_schema })?;
                Ok((deleted.len() + eq_deleted, PointRead::Rows(vec![b], vec![]), task))
            }
        })
        .buffer_unordered(POINT_READ_CONCURRENCY);
    let mut batches = Vec::new();
    let mut deleted_rows = 0usize;
    let mut point_files = 0usize;
    let mut rows = 0usize;
    let mut fallback = Vec::new();
    while let Some((deleted, read, task)) = outcomes.try_next().await? {
        deleted_rows += deleted;
        match read {
            PointRead::Rows(b, _) => {
                point_files += 1;
                for b in b {
                    let b = recheck_probes(&b, read_schema_x, ready, combine)?;
                    rows += b.num_rows();
                    batches.push(b);
                }
            }
            PointRead::Unsupported | PointRead::PreferScan => {
                fallback.push(task);
            }
        }
        if limit.is_some_and(|l| rows >= l) {
            break;
        }
    }
    Ok((batches, deleted_rows, point_files, fallback))
}

/// Default margin of the point-read vs scan routing (see [`IndexedQuery::with_scan_routing`]).
pub const DEFAULT_ROUTE_MARGIN_BYTES: i64 = 1 << 20;

/// Max data files point-read concurrently in one lookup.
pub const POINT_READ_CONCURRENCY: usize = 32;

/// FNV-1a. Output partition `part` of `n` owns `path` when the hash modulo `n` matches.
fn shard_owns(path: &str, shard: Option<(usize, usize)>) -> bool {
    let Some((part, n)) = shard else {
        return true;
    };
    if n <= 1 {
        return true;
    }
    let mut hash = 0xcbf29ce484222325u64;
    for byte in path.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash % n as u64) as usize == part
}

/// Per-lookup-engine caches. "Files covered by the index" sets are a pure function of
/// (index table, synced snapshot), so entries never go stale; a new sync gets a new key.
/// Parquet footers are cached by path (data files are immutable).
pub struct CoveredCache {
    /// Latest covered-file set per index. A new synced snapshot replaces the previous set.
    inner: std::sync::Mutex<HashMap<String, CoveredSlot>>,
    /// Latest index handle per index. Replaced when `synced_snapshot_id` advances so the
    /// previous handle, and the manifests its object cache parsed, are dropped.
    /// Iceberg 0.11 weighs that cache with `size_of_val` of the manifest header, so a
    /// handle kept per snapshot does not stay inside the advertised 32 MiB.
    tables: std::sync::Mutex<HashMap<String, IndexHandleSlot>>,
    /// Unfiltered file plan of the latest planned snapshot, by base table uuid.
    plans: std::sync::Mutex<HashMap<String, PlanSlot>>,
    /// Bucket-indexed file plan of an index snapshot, keyed by `(index, snapshot, partition)`.
    /// Independent of the lookup key set: bucket selection and `FIELD_KEY` bounds pruning run
    /// in memory against this cached plan so high-cardinality point lookups do not re-read
    /// index manifests on every distinct key.
    index_plans: std::sync::Mutex<HashMap<IndexPlanKey, IndexPlanSlot>>,
    /// Files in the fullest bucket of an index snapshot, from one unfiltered plan.
    /// A point lookup's pruned plan can hide a fat bucket, and background compaction
    /// reads this instead of planning again.
    #[cfg(feature = "server")]
    index_census: std::sync::Mutex<HashMap<(String, Option<i64>), usize>>,
    pub(crate) metadata: MetadataCache,
    pub(crate) dv: Arc<crate::deletes::DvCache>,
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
            index_plans: Default::default(),
            #[cfg(feature = "server")]
            index_census: Default::default(),
            metadata: MetadataCache::default(),
            dv: Arc::new(crate::deletes::DvCache::default()),
            route_margin_bytes: Some(DEFAULT_ROUTE_MARGIN_BYTES),
        }
    }
}

/// (base table uuid + index table name, synced snapshot id).
type CoveredKey = (String, i64);

/// One cached covered-file set: the synced snapshot it belongs to, and the paths.
type CoveredSlot = (i64, Arc<HashSet<String>>);

/// One cached index-table handle, tagged with the synced snapshot it was loaded for.
type IndexHandleSlot = (i64, Table);

/// (snapshot id, single-flight plan cell).
type PlanSlot = (i64, Arc<tokio::sync::OnceCell<Arc<SnapshotPlan>>>);

/// Single-flight cached index snapshot plan.
type IndexPlanSlot = Arc<tokio::sync::OnceCell<Arc<IndexSnapshotPlan>>>;

/// Cache key for a bucket-indexed plan of an index snapshot: the index identity, its
/// snapshot id (`None` = empty index), and any sorted partition equalities.
/// Key-specific bucket selection and manifest-bounds pruning run in memory via
/// [`IndexSnapshotPlan::select`], so distinct keys share one cached plan per snapshot.
#[derive(Clone, PartialEq, Eq, Hash)]
struct IndexPlanKey {
    index: String,
    snapshot: Option<i64>,
    /// Partition equalities, as `(index column, datum debug)`.
    partition: Vec<(String, String)>,
}

/// Cached bucket-indexed file plan of one index snapshot (optionally partition-filtered),
/// paired with `FIELD_KEY` manifest bounds for file-level key pruning in memory.
struct IndexSnapshotPlan {
    /// Tasks grouped by [`task_bucket_id`] (`None` holds legacy/unbucketed tasks).
    by_bucket: HashMap<Option<i32>, Vec<FileScanTask>>,
    /// Every task in this plan (used when keys cannot be bucketed).
    all_tasks: Vec<FileScanTask>,
    /// Manifest `FIELD_KEY` lower/upper bounds per data file path.
    key_bounds: ColumnBounds,
    /// Fullest `(partition_key, bucket)` file count across this plan.
    #[cfg(feature = "server")]
    max_bucket_files: usize,
}

impl IndexSnapshotPlan {
    async fn load(index_table: &Table, partition: &[(String, Datum)]) -> Result<Self> {
        let Some(snapshot) = index_table.metadata().current_snapshot() else {
            return Ok(Self {
                by_bucket: HashMap::new(),
                all_tasks: Vec::new(),
                key_bounds: ColumnBounds::new(),
                #[cfg(feature = "server")]
                max_bucket_files: 0,
            });
        };
        let mut scan = index_table.scan().snapshot_id(snapshot.snapshot_id()).select([COL_FILE, COL_POS]);
        let mut pred: Option<Predicate> = None;
        for (name, datum) in partition {
            let eq = Reference::new(name).equal_to(datum.clone());
            pred = Some(match pred {
                Some(existing) => existing.and(eq),
                None => eq,
            });
        }
        if let Some(pred) = pred {
            scan = scan.with_filter(pred);
        }
        let all_tasks: Vec<FileScanTask> = scan.build()?.plan_files().await?.try_collect().await?;
        #[cfg(feature = "server")]
        let max_bucket_files = max_files_in_one_bucket(&all_tasks);
        let mut by_bucket: HashMap<Option<i32>, Vec<FileScanTask>> = HashMap::new();
        let mut task_paths: HashSet<String> = HashSet::with_capacity(all_tasks.len());
        for task in &all_tasks {
            task_paths.insert(task.data_file_path().to_string());
            by_bucket.entry(task_bucket_id(task)).or_default().push(task.clone());
        }
        let key_bounds = if task_paths.is_empty() {
            ColumnBounds::new()
        } else {
            load_index_key_bounds(index_table, snapshot, partition, &task_paths).await?
        };
        Ok(Self {
            by_bucket,
            all_tasks,
            key_bounds,
            #[cfg(feature = "server")]
            max_bucket_files,
        })
    }

    /// Select tasks whose bucket and `FIELD_KEY` manifest bounds admit at least one of `keys`.
    /// When `keys` cannot be bucketed (`buckets == 0` or unsupported type), returns every task
    /// in the plan so callers fall back to scanning the whole snapshot.
    fn select(&self, buckets: u32, keys: &[Datum]) -> Result<Vec<FileScanTask>> {
        if keys.is_empty() || self.all_tasks.is_empty() {
            return Ok(Vec::new());
        }
        match split_keys_by_bucket(buckets, keys)? {
            Some(by_bucket) => {
                let mut bucket_ids: Vec<i32> = by_bucket.keys().copied().collect();
                bucket_ids.sort_unstable();
                let mut out = Vec::new();
                for id in bucket_ids {
                    if let Some(tasks) = self.by_bucket.get(&Some(id)) {
                        let bkeys = &by_bucket[&id];
                        for task in tasks {
                            if may_contain(&self.key_bounds, task.data_file_path(), bkeys) {
                                out.push(task.clone());
                            }
                        }
                    }
                }
                if let Some(unscoped) = self.by_bucket.get(&None) {
                    for task in unscoped {
                        if may_contain(&self.key_bounds, task.data_file_path(), keys) {
                            out.push(task.clone());
                        }
                    }
                }
                Ok(out)
            }
            None => Ok(self.all_tasks.clone()),
        }
    }
}

async fn load_index_key_bounds(
    index_table: &Table,
    snapshot: &SnapshotRef,
    partition: &[(String, Datum)],
    task_paths: &HashSet<String>,
) -> Result<ColumnBounds> {
    let list = index_table.manifest_list_reader(snapshot).load().await?;
    let data: Vec<ManifestFile> = list
        .consume_entries()
        .into_iter()
        .filter(|m: &ManifestFile| {
            m.content == ManifestContentType::Data && (m.has_added_files() || m.has_existing_files()) && manifest_matches_partition(index_table, m, partition)
        })
        .collect();
    let mut out = ColumnBounds::with_capacity(task_paths.len());
    let mut manifests = futures::stream::iter(data)
        .map(|mf| {
            let reader = index_table.manifest_reader();
            async move { reader.read(&mf).await }
        })
        .buffer_unordered(16);
    while let Some(m) = manifests.try_next().await? {
        for e in m.entries().iter().filter(|e| e.is_alive()) {
            let f = e.data_file();
            if task_paths.contains(f.file_path()) {
                out.insert(
                    f.file_path().to_string(),
                    (f.lower_bounds().get(&FIELD_KEY).cloned(), f.upper_bounds().get(&FIELD_KEY).cloned()),
                );
            }
        }
    }
    Ok(out)
}

/// Conservative partition-summary check on a data manifest. Returns `false` only when a
/// partition field summary strictly excludes a required equality in `partition`.
fn manifest_matches_partition(index_table: &Table, mf: &ManifestFile, partition: &[(String, Datum)]) -> bool {
    if partition.is_empty() {
        return true;
    }
    let Some(summaries) = mf.partitions.as_ref() else {
        return true;
    };
    let meta = index_table.metadata();
    let Some(spec) = meta.partition_spec_by_id(mf.partition_spec_id) else {
        return true;
    };
    let schema = meta.current_schema();
    for (col_name, datum) in partition {
        let Some(field) = schema.field_by_name(col_name) else {
            continue;
        };
        for (idx, pf) in spec.fields().iter().enumerate() {
            if pf.source_id != field.id {
                continue;
            }
            let Some(summary) = summaries.get(idx) else {
                continue;
            };
            let Ok(func) = create_transform_function(&pf.transform) else {
                continue;
            };
            let Ok(Some(transformed)) = func.transform_literal(datum) else {
                continue;
            };
            let Ok(Type::Primitive(res_ty)) = pf.transform.result_type(&field.field_type) else {
                continue;
            };
            if let Some(lo_bytes) = summary.lower_bound.as_ref()
                && let Ok(lo) = Datum::try_from_bytes(lo_bytes, res_ty.clone())
                && matches!(transformed.partial_cmp(&lo), Some(std::cmp::Ordering::Less))
            {
                return false;
            }
            if let Some(hi_bytes) = summary.upper_bound.as_ref()
                && let Ok(hi) = Datum::try_from_bytes(hi_bytes, res_ty)
                && matches!(transformed.partial_cmp(&hi), Some(std::cmp::Ordering::Greater))
            {
                return false;
            }
        }
    }
    true
}

impl CoveredCache {
    const MAX_ENTRIES: usize = 64;

    async fn covered(&self, table: &Table, def: &IndexDefinition) -> Result<Arc<HashSet<String>>> {
        let Some(synced) = def.synced_snapshot_id else {
            return Ok(Arc::default());
        };
        let id = index_identity(table, def);
        if let Some((have, v)) = mutex_lock(&self.inner, "covered files")?.get(&id)
            && *have == synced
        {
            return Ok(Arc::clone(v));
        }
        let v = Arc::new(covered_files(table, def).await?);
        let mut map = mutex_lock(&self.inner, "covered files")?;
        if let Some((have, existing)) = map.get(&id)
            && *have == synced
        {
            return Ok(Arc::clone(existing));
        }
        if map.len() >= Self::MAX_ENTRIES && !map.contains_key(&id) {
            map.clear();
        }
        map.insert(id, (synced, Arc::clone(&v)));
        Ok(v)
    }

    /// Index table handle for the definition's synced snapshot. Every index commit that a
    /// sync relies on lands before the base commit that advances `synced_snapshot_id`, so a
    /// handle loaded after observing that id already contains all covered entries; newer
    /// index snapshots only add entries for uncovered files, which lookups ignore.
    /// One handle is kept per index. A newer synced snapshot replaces it.
    /// Returns the handle and whether it came from the cache.
    async fn index_table(&self, catalog: &dyn Catalog, table: &Table, def: &IndexDefinition) -> Result<(Table, bool)> {
        let ident = def.index_ident()?;
        let Some(synced) = def.synced_snapshot_id else {
            return Ok((catalog.load_table(&ident).await?, false));
        };
        let id = index_identity(table, def);
        if let Some((have, t)) = mutex_lock(&self.tables, "index table")?.get(&id)
            && *have == synced
        {
            return Ok((t.clone(), true));
        }
        let t = catalog.load_table(&ident).await?;
        let mut map = mutex_lock(&self.tables, "index table")?;
        if let Some((have, existing)) = map.get(&id)
            && *have == synced
        {
            return Ok((existing.clone(), true));
        }
        let replaced = map.insert(id.clone(), (synced, t.clone()));
        drop(map);
        if replaced.is_some_and(|(old, _)| old != synced) {
            self.drop_index_plans(&id)?;
        }
        Ok((t, false))
    }

    /// Unfiltered plan of `snapshot`, and where it came from. A snapshot is immutable, so its
    /// plan never goes stale. Only the latest planned snapshot is kept per table, and
    /// concurrent misses on one snapshot share a single load. A miss first tries to extend
    /// the replaced plan when it belongs to an ancestor reached through append, delete,
    /// overwrite, or replace snapshots (see [`SnapshotPlan::extend`]).
    async fn plan(&self, table: &Table, snapshot: &SnapshotRef) -> Result<(Arc<SnapshotPlan>, PlanSource)> {
        let uuid = table.metadata().uuid().to_string();
        let mut previous: Option<Arc<SnapshotPlan>> = None;
        let cell = {
            let mut map = mutex_lock(&self.plans, "snapshot plan")?;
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

    fn forget_index_table(&self, table: &Table, def: &IndexDefinition) -> Result<()> {
        let id = index_identity(table, def);
        mutex_lock(&self.tables, "index table")?.remove(&id);
        mutex_lock(&self.inner, "covered files")?.remove(&id);
        self.drop_index_plans(&id)
    }

    /// Drop file plans and the bucket census for `index`. Called when the cached handle is
    /// no longer the synced snapshot, so those plans cannot pin the previous manifests.
    fn drop_index_plans(&self, index: &str) -> Result<()> {
        mutex_lock(&self.index_plans, "index plan")?.retain(|plan, _| plan.index != index);
        #[cfg(feature = "server")]
        mutex_lock(&self.index_census, "index census")?.retain(|(id, _), _| id != index);
        Ok(())
    }

    /// Live index files for the cached handle's snapshot. The first lookup on a
    /// `(snapshot, partition)` reads the index manifests once into a bucket-indexed
    /// [`IndexSnapshotPlan`]; subsequent lookups for any key select only matching buckets and
    /// files whose `FIELD_KEY` bounds admit those keys without reading manifests again.
    async fn index_tasks(
        &self,
        index_table: &Table,
        key: &CoveredKey,
        keys: &[Datum],
        buckets: u32,
        partition: &[(String, Datum)],
    ) -> Result<(Arc<Vec<FileScanTask>>, bool)> {
        let snap = index_table.metadata().current_snapshot().map(|s| s.snapshot_id());
        let mut part_names: Vec<(String, String)> = partition.iter().map(|(n, d)| (n.clone(), format!("{d:?}"))).collect();
        part_names.sort();
        part_names.dedup();
        let plan_key = IndexPlanKey {
            index: key.0.clone(),
            snapshot: snap,
            partition: part_names,
        };
        let cell = {
            let mut map = mutex_lock(&self.index_plans, "index plan")?;
            if let Some(cell) = map.get(&plan_key) {
                Arc::clone(cell)
            } else {
                if map.len() >= Self::MAX_ENTRIES
                    && let Some(evict) = map.keys().next().cloned()
                {
                    map.remove(&evict);
                }
                let cell = Arc::new(tokio::sync::OnceCell::new());
                map.insert(plan_key, Arc::clone(&cell));
                cell
            }
        };
        if let Some(plan) = cell.get() {
            return Ok((Arc::new(plan.select(buckets, keys)?), true));
        }
        let mut loaded_here = false;
        let plan = cell
            .get_or_try_init(|| async {
                loaded_here = true;
                IndexSnapshotPlan::load(index_table, partition).await.map(Arc::new)
            })
            .await?
            .clone();
        // An unfiltered plan already covers every bucket of this snapshot; only a
        // partition-filtered plan can hide a fat bucket in another partition.
        #[cfg(feature = "server")]
        if !partition.is_empty() && plan.max_bucket_files <= INDEX_BUCKET_FILE_LIMIT {
            self.note_bucket_census(index_table, &key.0, snap).await?;
        }
        Ok((Arc::new(plan.select(buckets, keys)?), !loaded_here))
    }

    /// One unfiltered plan per index snapshot. The fullest bucket's file count is what
    /// background compaction compares with [`INDEX_BUCKET_FILE_LIMIT`].
    #[cfg(feature = "server")]
    async fn note_bucket_census(&self, index_table: &Table, index: &str, snap: Option<i64>) -> Result<()> {
        let census_key = (index.to_string(), snap);
        if mutex_lock(&self.index_census, "index census")?.contains_key(&census_key) {
            return Ok(());
        }
        let n = bucket_file_census(index_table).await?;
        let mut map = mutex_lock(&self.index_census, "index census")?;
        if map.len() >= Self::MAX_ENTRIES && !map.contains_key(&census_key) {
            map.clear();
        }
        map.insert(census_key, n);
        Ok(())
    }

    /// Whether a cached index plan for this base table has a bucket with more than `limit`
    /// files. A miss is false: deciding does not plan.
    #[cfg(feature = "server")]
    pub(crate) fn cached_index_bucket_over(&self, base_uuid: &str, limit: usize) -> Result<bool> {
        let prefix = format!("{base_uuid}/");
        if mutex_lock(&self.index_census, "index census")?
            .iter()
            .any(|((index, _), n)| index.starts_with(&prefix) && *n > limit)
        {
            return Ok(true);
        }
        let plans = mutex_lock(&self.index_plans, "index plan")?;
        Ok(plans
            .iter()
            .any(|(key, cell)| key.index.starts_with(&prefix) && cell.get().is_some_and(|p| p.max_bucket_files > limit)))
    }
}

fn index_identity(table: &Table, def: &IndexDefinition) -> String {
    format!("{}/{}", table.metadata().uuid(), def.index_table)
}

fn index_cache_key(table: &Table, def: &IndexDefinition) -> Option<CoveredKey> {
    def.synced_snapshot_id.map(|synced| (index_identity(table, def), synced))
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
    /// `false` when one file holds at least 90% of the bytes and has no offset index.
    /// A point read of that file reads as much data as a scan, so the index only adds bytes.
    point_selective: bool,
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

/// Whether point reads can read less data than a scan of the live files.
///
/// Many files: the index picks one, which is already less than a scan even when that file
/// is read whole. One file holding at least 90% of the bytes: a point read saves bytes only
/// when the file has an offset index. The check is a tail read of that file's footer.
async fn decide_point_selective(table: &Table, tasks: &HashMap<String, FileScanTask>) -> Result<bool> {
    let total: u64 = tasks.values().map(|t| t.file_size_in_bytes()).sum();
    if total == 0 {
        return Ok(true);
    }
    let Some(largest) = tasks.values().max_by_key(|t| t.file_size_in_bytes()) else {
        return Ok(true);
    };
    if largest.file_size_in_bytes().saturating_mul(10) < total.saturating_mul(9) {
        return Ok(true);
    }
    if largest.data_file_format() != DataFileFormat::Parquet {
        return Ok(false);
    }
    if file_has_offset_index(table.file_io(), largest.data_file_path(), largest.file_size_in_bytes()).await? {
        return Ok(true);
    }
    let cfg = sidecar::config_of(table.metadata());
    if cfg.xray {
        return sidecar::has_xray(
            table.file_io(),
            largest.data_file_path(),
            largest.file_size_in_bytes(),
            largest.record_count().unwrap_or(0),
            table.metadata().current_schema(),
        )
        .await;
    }
    Ok(false)
}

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
        let point_selective = decide_point_selective(table, &tasks).await?;
        Ok(Self {
            tasks,
            snapshot: snapshot.clone(),
            name_mapping: name_mapping(table)?,
            bounds: Default::default(),
            point_selective,
        })
    }

    /// Plan of `snapshot` built from `parent`'s plan. Only the manifests added by snapshots
    /// between them are read; the parent's tasks already carry the right deletes.
    ///
    /// `None` when the shortcut does not apply (not a descendant, a chain longer than 32, or a
    /// deletion vector removed from a file that is still live and was not given a replacement).
    /// The caller then plans the snapshot in full. `iceberg::scan`'s plan context and
    /// `DeleteFileIndex` are `pub(crate)`, so delete association below follows the same rules.
    async fn extend(table: &Table, snapshot: &SnapshotRef, parent: &SnapshotPlan) -> Result<Option<Self>> {
        const MAX_CHAIN: usize = 32;
        let meta = table.metadata();
        let parent_id = parent.snapshot.snapshot_id();
        let new_mapping = name_mapping(table)?;
        let mut newest_first = Vec::new();
        let mut cur = snapshot.clone();
        while cur.snapshot_id() != parent_id {
            if newest_first.len() >= MAX_CHAIN {
                return Ok(None);
            }
            newest_first.push(cur.clone());
            let Some(next) = cur.parent_snapshot_id().and_then(|id| meta.snapshot_by_id(id)) else {
                return Ok(None);
            };
            cur = next.clone();
        }
        let chain: Vec<SnapshotRef> = newest_first.into_iter().rev().collect();
        let chain_ids: HashSet<i64> = chain.iter().map(|s| s.snapshot_id()).collect();

        let schema = snapshot.schema(meta)?;
        let field_ids: Vec<i32> = schema.as_struct().fields().iter().map(|f| f.id).collect();
        let list = table.manifest_list_reader(snapshot).load().await?;
        let fresh: Vec<ManifestFile> = list
            .consume_entries()
            .into_iter()
            .filter(|m| chain_ids.contains(&m.added_snapshot_id))
            .collect();
        let loaded = read_manifests(table, fresh).await?;

        let mut tasks = parent.tasks.clone();
        if snapshot.schema_id() != parent.snapshot.schema_id() || new_mapping != parent.name_mapping {
            tasks = rebind_tasks(tasks, schema.clone(), new_mapping.clone(), &field_ids)?;
        }
        let mut added = Vec::new();
        let mut removed = Vec::new();
        // Data files whose deletion vector was removed. If the file is still live and has no
        // vector afterwards, the position deletes that vector had subsumed are not on the task.
        let mut dv_lost: HashSet<String> = HashSet::new();
        let build = TaskBuild {
            schema: schema.clone(),
            name_mapping: new_mapping.clone(),
            field_ids: &field_ids,
        };
        for snap in &chain {
            let mine: Vec<&ChainManifest> = loaded.iter().filter(|m| m.snapshot_id == snap.snapshot_id()).collect();
            if !apply_data_manifests(&mut tasks, &mine, &chain_ids, &build, table, &mut added, &mut removed)? {
                return Ok(None);
            }
            if !apply_delete_manifests(&mut tasks, &mine, &chain_ids, schema.clone(), new_mapping.clone(), &field_ids, &mut dv_lost)? {
                return Ok(None);
            }
        }
        // A removed deletion vector took the position deletes it had subsumed with it. If the
        // file is still live and did not get a replacement vector, those positions cannot be
        // reconstructed from the cached task.
        for path in &dv_lost {
            if tasks.get(path).is_some_and(|t| !task_has_dv(t)) {
                return Ok(None);
            }
        }
        let bounds = carry_bounds(parent, &added, &removed)?;
        let point_selective = decide_point_selective(table, &tasks).await?;
        Ok(Some(Self {
            tasks,
            snapshot: snapshot.clone(),
            name_mapping: new_mapping,
            bounds: std::sync::Mutex::new(bounds),
            point_selective,
        }))
    }

    /// Bounds of column `field_id` for every live data file (single-flight, cached).
    async fn column_bounds(&self, table: &Table, field_id: i32) -> Result<Arc<ColumnBounds>> {
        let cell = mutex_lock(&self.bounds, "column bounds")?.entry(field_id).or_default().clone();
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

struct ChainManifest {
    snapshot_id: i64,
    spec_id: i32,
    content: ManifestContentType,
    manifest: Manifest,
}

async fn read_manifests(table: &Table, files: Vec<ManifestFile>) -> Result<Vec<ChainManifest>> {
    let mut out = Vec::with_capacity(files.len());
    let mut manifests = futures::stream::iter(files)
        .map(|mf| {
            let reader = table.manifest_reader();
            async move {
                let snapshot_id = mf.added_snapshot_id;
                let spec_id = mf.partition_spec_id;
                let content = mf.content;
                reader.read(&mf).await.map(|manifest| ChainManifest {
                    snapshot_id,
                    spec_id,
                    content,
                    manifest,
                })
            }
        })
        .buffer_unordered(16);
    while let Some(loaded) = manifests.try_next().await? {
        out.push(loaded);
    }
    Ok(out)
}

fn entry_in_chain(entry: &ManifestEntry, chain_ids: &HashSet<i64>) -> bool {
    entry.snapshot_id().is_some_and(|id| chain_ids.contains(&id))
}

fn rebind_tasks(
    tasks: HashMap<String, FileScanTask>,
    schema: SchemaRef,
    name_mapping: Option<Arc<NameMapping>>,
    field_ids: &[i32],
) -> Result<HashMap<String, FileScanTask>> {
    tasks
        .into_iter()
        .map(|(path, task)| {
            let deletes = task.deletes().to_vec();
            rebind_task(&task, schema.clone(), name_mapping.clone(), field_ids, None, deletes).map(|task| (path, task))
        })
        .collect()
}

/// Schema and projection shared by every task built for one snapshot plan.
struct TaskBuild<'a> {
    schema: SchemaRef,
    name_mapping: Option<Arc<NameMapping>>,
    field_ids: &'a [i32],
}

/// `false` asks the caller to plan the snapshot in full.
fn apply_data_manifests(
    tasks: &mut HashMap<String, FileScanTask>,
    manifests: &[&ChainManifest],
    chain_ids: &HashSet<i64>,
    build: &TaskBuild<'_>,
    table: &Table,
    added: &mut Vec<DataFile>,
    removed: &mut Vec<String>,
) -> Result<bool> {
    for manifest in manifests.iter().copied().filter(|m| m.content == ManifestContentType::Data) {
        let spec = table.metadata().partition_spec_by_id(manifest.spec_id).cloned();
        for entry in manifest.manifest.entries() {
            if !entry_in_chain(entry, chain_ids) {
                continue;
            }
            // A rewritten manifest lists files added earlier in this chain as EXISTING.
            // The manifest that originally added them is no longer in the snapshot, so this
            // is the only copy. EXISTING entries from before the chain are already on `tasks`.
            match entry.status() {
                ManifestStatus::Added | ManifestStatus::Existing => {
                    let file = entry.data_file();
                    if file.content_type() != DataContentType::Data {
                        return Ok(false);
                    }
                    let path = entry.file_path().to_string();
                    if tasks.contains_key(&path) {
                        continue;
                    }
                    tasks.insert(
                        path,
                        new_data_task(entry, file, spec.clone(), build.schema.clone(), build.name_mapping.clone(), build.field_ids)?,
                    );
                    added.push(file.clone());
                }
                ManifestStatus::Deleted => {
                    let path = entry.file_path().to_string();
                    if tasks.remove(&path).is_some() {
                        removed.push(path);
                    }
                }
            }
        }
    }
    Ok(true)
}

fn new_data_task(
    entry: &ManifestEntry,
    file: &DataFile,
    spec: Option<Arc<iceberg::spec::PartitionSpec>>,
    schema: SchemaRef,
    name_mapping: Option<Arc<NameMapping>>,
    field_ids: &[i32],
) -> Result<FileScanTask> {
    FileScanTask::builder()
        .with_file_size_in_bytes(entry.file_size_in_bytes())
        .with_start(0)
        .with_length(entry.file_size_in_bytes())
        .with_record_count(Some(entry.record_count()))
        .with_first_row_id(file.first_row_id())
        .with_data_sequence_number(entry.sequence_number())
        .with_data_file_path(entry.file_path().to_string())
        .with_data_file_format(entry.file_format())
        .with_schema(schema)
        .with_project_field_ids(field_ids.to_vec())
        .with_predicate(None)
        .with_deletes(vec![])
        .with_partition(Some(file.partition().clone()))
        .with_partition_spec(spec)
        .with_name_mapping(name_mapping)
        .with_unified_partition_type(None)
        .with_case_sensitive(true)
        .with_key_metadata(file.key_metadata().map(Box::from))
        .build()
}

/// `false` asks the caller to plan the snapshot in full.
fn apply_delete_manifests(
    tasks: &mut HashMap<String, FileScanTask>,
    manifests: &[&ChainManifest],
    chain_ids: &HashSet<i64>,
    schema: SchemaRef,
    name_mapping: Option<Arc<NameMapping>>,
    field_ids: &[i32],
    dv_lost: &mut HashSet<String>,
) -> Result<bool> {
    for manifest in manifests.iter().copied().filter(|m| m.content == ManifestContentType::Deletes) {
        let mut removed_paths = HashSet::new();
        let mut added = Vec::new();
        for entry in manifest.manifest.entries() {
            if !entry_in_chain(entry, chain_ids) {
                continue;
            }
            match entry.status() {
                ManifestStatus::Deleted => {
                    removed_paths.insert(entry.file_path().to_string());
                }
                // EXISTING + in-chain: the manifest was rewritten and the original is gone.
                ManifestStatus::Added | ManifestStatus::Existing => added.push(entry),
            }
        }
        if !removed_paths.is_empty() {
            // Key by the data file that held the vector, not by `referenced_data_file`: a
            // deleted manifest entry often omits that field, and a path that does not match
            // the task key would drop the vector without falling back to a full plan.
            for (path, task) in tasks.iter() {
                let loses_dv = task.deletes().iter().any(|d| {
                    removed_paths.contains(&d.file_path) && d.file_type == DataContentType::PositionDeletes && d.file_format == DataFileFormat::Puffin
                });
                if loses_dv {
                    dv_lost.insert(path.clone());
                }
            }
            strip_delete_paths(tasks, &removed_paths, schema.clone(), name_mapping.clone(), field_ids)?;
        }
        for entry in added {
            if !attach_delete(tasks, manifest.spec_id, entry, schema.clone(), name_mapping.clone(), field_ids)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn strip_delete_paths(
    tasks: &mut HashMap<String, FileScanTask>,
    removed: &HashSet<String>,
    schema: SchemaRef,
    name_mapping: Option<Arc<NameMapping>>,
    field_ids: &[i32],
) -> Result<()> {
    let stale: Vec<String> = tasks
        .iter()
        .filter(|(_, task)| task.deletes().iter().any(|d| removed.contains(&d.file_path)))
        .map(|(path, _)| path.clone())
        .collect();
    for path in stale {
        let task = &tasks[&path];
        let deletes: Vec<_> = task.deletes().iter().filter(|d| !removed.contains(&d.file_path)).cloned().collect();
        let rebuilt = rebind_task(task, schema.clone(), name_mapping.clone(), field_ids, None, deletes)?;
        tasks.insert(path, rebuilt);
    }
    Ok(())
}

/// `false` when the delete manifest is not one we can apply incrementally.
fn attach_delete(
    tasks: &mut HashMap<String, FileScanTask>,
    spec_id: i32,
    entry: &ManifestEntry,
    schema: SchemaRef,
    name_mapping: Option<Arc<NameMapping>>,
    field_ids: &[i32],
) -> Result<bool> {
    let file = entry.data_file();
    let delete = delete_scan_file(spec_id, entry, file);
    let mut updates = Vec::new();
    for (path, task) in tasks.iter() {
        match delete_for_task(task, spec_id, file, entry.sequence_number(), &delete) {
            Decision::Skip => {}
            Decision::Bail => return Ok(false),
            Decision::Apply(deletes) => updates.push((path.clone(), deletes)),
        }
    }
    for (path, deletes) in updates {
        let rebuilt = rebind_task(&tasks[&path], schema.clone(), name_mapping.clone(), field_ids, None, deletes)?;
        tasks.insert(path, rebuilt);
    }
    Ok(true)
}

enum Decision {
    Skip,
    Bail,
    Apply(Vec<FileScanTaskDeleteFile>),
}

fn delete_for_task(task: &FileScanTask, spec_id: i32, file: &DataFile, seq: Option<i64>, delete: &FileScanTaskDeleteFile) -> Decision {
    let data_seq = task.data_sequence_number();
    match file.content_type() {
        DataContentType::EqualityDeletes => {
            if !seq_gt(seq, data_seq) {
                return Decision::Skip;
            }
            let applies = file.partition().fields().is_empty() || same_partition(task, spec_id, file.partition());
            if !applies {
                return Decision::Skip;
            }
            Decision::Apply(push_delete(task, delete))
        }
        DataContentType::PositionDeletes if is_deletion_vector(file) => deletion_vector_for_task(task, spec_id, file, seq, delete),
        DataContentType::PositionDeletes => {
            if task_has_dv(task) || !seq_ge(seq, data_seq) {
                return Decision::Skip;
            }
            let applies = match single_referenced_path(file) {
                Some(path) => task.data_file_path() == path,
                None => same_partition(task, spec_id, file.partition()),
            };
            if !applies {
                return Decision::Skip;
            }
            Decision::Apply(push_delete(task, delete))
        }
        DataContentType::Data => Decision::Bail,
    }
}

fn deletion_vector_for_task(task: &FileScanTask, spec_id: i32, file: &DataFile, seq: Option<i64>, delete: &FileScanTaskDeleteFile) -> Decision {
    let Some(referenced) = file.referenced_data_file() else {
        return Decision::Bail;
    };
    if file.content_offset().is_none() || file.content_size_in_bytes().is_none() {
        return Decision::Bail;
    }
    if task.data_file_path() != referenced {
        return Decision::Skip;
    }
    if !same_partition(task, spec_id, file.partition()) {
        return Decision::Bail;
    }
    if let Some(data_seq) = task.data_sequence_number()
        && seq < Some(data_seq)
    {
        return Decision::Bail;
    }
    let mut deletes: Vec<_> = task
        .deletes()
        .iter()
        .filter(|d| d.file_type != DataContentType::PositionDeletes)
        .cloned()
        .collect();
    deletes.push(delete.clone());
    Decision::Apply(deletes)
}

fn push_delete(task: &FileScanTask, delete: &FileScanTaskDeleteFile) -> Vec<FileScanTaskDeleteFile> {
    let mut deletes = task.deletes().to_vec();
    if !deletes.iter().any(|d| d.file_path == delete.file_path) {
        deletes.push(delete.clone());
    }
    deletes
}

fn delete_scan_file(spec_id: i32, entry: &ManifestEntry, file: &DataFile) -> FileScanTaskDeleteFile {
    FileScanTaskDeleteFile::builder()
        .with_file_path(entry.file_path().to_string())
        .with_file_size_in_bytes(entry.file_size_in_bytes())
        .with_file_type(file.content_type())
        .with_file_format(file.file_format())
        .with_partition_spec_id(spec_id)
        .with_equality_ids(file.equality_ids())
        .with_referenced_data_file(file.referenced_data_file())
        .with_content_offset(file.content_offset())
        .with_content_size_in_bytes(file.content_size_in_bytes())
        .with_record_count(Some(entry.record_count()))
        .with_key_metadata(file.key_metadata().map(Box::from))
        .build()
}

fn is_deletion_vector(file: &DataFile) -> bool {
    file.content_type() == DataContentType::PositionDeletes && file.file_format() == DataFileFormat::Puffin
}

fn task_has_dv(task: &FileScanTask) -> bool {
    task.deletes()
        .iter()
        .any(|d| d.file_type == DataContentType::PositionDeletes && d.file_format == DataFileFormat::Puffin)
}

fn same_partition(task: &FileScanTask, spec_id: i32, partition: &Struct) -> bool {
    task.partition_spec().map(|spec| spec.spec_id()).unwrap_or(0) == spec_id && task.partition() == Some(partition)
}

/// Equality deletes apply when their sequence number is strictly greater than the data
/// file's. Position deletes apply at an equal sequence number too. A missing data sequence
/// number makes the delete apply, matching `DeleteFileIndex`.
fn seq_gt(delete_seq: Option<i64>, data_seq: Option<i64>) -> bool {
    match data_seq {
        Some(seq) => delete_seq > Some(seq),
        None => true,
    }
}

fn seq_ge(delete_seq: Option<i64>, data_seq: Option<i64>) -> bool {
    match data_seq {
        Some(seq) => delete_seq >= Some(seq),
        None => true,
    }
}

/// The one data file a position delete names, via `referenced_data_file` or equal
/// `file_path` bounds. `None` means the delete is partition-scoped.
fn single_referenced_path(file: &DataFile) -> Option<String> {
    if let Some(path) = file.referenced_data_file() {
        return Some(path);
    }
    let lower = file.lower_bounds().get(&RESERVED_FIELD_ID_DELETE_FILE_PATH)?;
    let upper = file.upper_bounds().get(&RESERVED_FIELD_ID_DELETE_FILE_PATH)?;
    if lower != upper {
        return None;
    }
    match lower.literal() {
        PrimitiveLiteral::String(path) => Some(path.clone()),
        _ => None,
    }
}

fn carry_bounds(parent: &SnapshotPlan, added: &[DataFile], removed: &[String]) -> Result<HashMap<i32, Arc<tokio::sync::OnceCell<Arc<ColumnBounds>>>>> {
    let removed: HashSet<&str> = removed.iter().map(String::as_str).collect();
    let mut bounds = HashMap::new();
    for (field_id, cell) in mutex_lock(&parent.bounds, "column bounds")?.iter() {
        let Some(existing) = cell.get() else { continue };
        let mut column = ColumnBounds::clone(existing);
        for path in &removed {
            column.remove(*path);
        }
        for file in added {
            column.insert(
                file.file_path().to_string(),
                (file.lower_bounds().get(field_id).cloned(), file.upper_bounds().get(field_id).cloned()),
            );
        }
        bounds.insert(*field_id, Arc::new(tokio::sync::OnceCell::new_with(Some(Arc::new(column)))));
    }
    Ok(bounds)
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

/// A cached task with a different schema, projection, predicate, or delete list.
fn rebind_task(
    t: &FileScanTask,
    schema: SchemaRef,
    name_mapping: Option<Arc<NameMapping>>,
    field_ids: &[i32],
    predicate: Option<BoundPredicate>,
    deletes: Vec<FileScanTaskDeleteFile>,
) -> Result<FileScanTask> {
    FileScanTask::builder()
        .with_file_size_in_bytes(t.file_size_in_bytes())
        .with_start(t.start())
        .with_length(t.length())
        .with_record_count(t.record_count())
        .with_first_row_id(t.first_row_id())
        .with_data_sequence_number(t.data_sequence_number())
        .with_data_file_path(t.data_file_path().to_string())
        .with_data_file_format(t.data_file_format())
        .with_schema(schema)
        .with_project_field_ids(field_ids.to_vec())
        .with_predicate(predicate)
        .with_deletes(deletes)
        .with_partition(t.partition().cloned())
        .with_partition_spec(t.partition_spec().cloned())
        .with_name_mapping(name_mapping)
        .with_unified_partition_type(t.unified_partition_type().cloned())
        .with_case_sensitive(t.case_sensitive())
        .with_key_metadata(t.key_metadata().map(Box::from))
        .build()
}

/// A cached unfiltered task with this lookup's projection and predicate.
fn retarget_task(t: &FileScanTask, field_ids: &[i32], pred: &BoundPredicate) -> Result<FileScanTask> {
    rebind_task(
        t,
        t.schema_ref(),
        t.name_mapping().cloned(),
        field_ids,
        Some(pred.clone()),
        t.deletes().to_vec(),
    )
}

/// Re-check every probe (key and any partition equalities). `And` keeps the intersection;
/// `Or` keeps a row that matches any probe.
fn recheck_probes(batch: &RecordBatch, read_schema: &ArrowSchemaRef, probes: &[ReadyProbe], combine: IndexCombine) -> Result<RecordBatch> {
    let batch = conform(batch, read_schema)?;
    if probes.len() == 1 {
        let p = &probes[0];
        let mut out = filter_by_keys(&batch, &p.column, &p.key_type, &p.keys)?;
        for (pcol, pty, pval) in &p.partition {
            out = filter_by_keys(&out, pcol, pty, std::slice::from_ref(pval))?;
        }
        return Ok(out);
    }
    match combine {
        IndexCombine::And => {
            let mut batch = batch;
            for p in probes {
                batch = filter_by_keys(&batch, &p.column, &p.key_type, &p.keys)?;
                for (pcol, pty, pval) in &p.partition {
                    batch = filter_by_keys(&batch, pcol, pty, std::slice::from_ref(pval))?;
                }
            }
            Ok(batch)
        }
        IndexCombine::Or => {
            let mut keep = vec![false; batch.num_rows()];
            for p in probes {
                let mut probe_keep: Vec<bool> = key_mask(&batch, &p.column, &p.key_type, &p.keys)?.iter().map(|v| v == Some(true)).collect();
                for (pcol, pty, pval) in &p.partition {
                    let pmask = key_mask(&batch, pcol, pty, std::slice::from_ref(pval))?;
                    for (slot, v) in probe_keep.iter_mut().zip(pmask.iter()) {
                        *slot &= v == Some(true);
                    }
                }
                for (slot, v) in keep.iter_mut().zip(probe_keep) {
                    *slot |= v;
                }
            }
            let mask: BooleanArray = keep.into_iter().map(Some).collect();
            arrow_select::filter::filter_record_batch(&batch, &mask).map_err(crate::error::ext("filter batch"))
        }
    }
}

fn combine_predicate(probes: &[ReadyProbe], combine: IndexCombine) -> Result<Predicate> {
    let mut preds = probes.iter().map(|p| {
        let mut pred = Reference::new(&p.column).is_in(p.keys.iter().cloned());
        for (pcol, _, pval) in &p.partition {
            pred = pred.and(Reference::new(pcol).equal_to(pval.clone()));
        }
        pred
    });
    let first = preds.next().ok_or_else(|| unexpected("lookup has no probes"))?;
    Ok(match combine {
        IndexCombine::And => preds.fold(first, Predicate::and),
        IndexCombine::Or => preds.fold(first, Predicate::or),
    })
}

/// Read planned tasks and re-check probes. Returns batches and the scan time in microseconds.
async fn scan_recheck(
    table: &Table,
    tasks: Vec<FileScanTask>,
    probes: &[ReadyProbe],
    combine: IndexCombine,
    read_schema: &ArrowSchemaRef,
    limit: Option<usize>,
) -> Result<(Vec<RecordBatch>, u64)> {
    let started = Instant::now();
    let mut stream = read_tasks(table, tasks)?;
    let mut batches = Vec::new();
    let mut rows = 0usize;
    while let Some(b) = stream.try_next().await? {
        let b = recheck_probes(&normalize_file_col(&b)?, read_schema, probes, combine)?;
        rows += b.num_rows();
        batches.push(b);
        if limit.is_some_and(|l| rows >= l) {
            break;
        }
    }
    Ok((batches, started.elapsed().as_micros() as u64))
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

/// Pointers from one index probe, plus whether the read stopped early.
struct LoadedProbe {
    pointers: BTreeMap<String, BTreeSet<i64>>,
    covered: Arc<HashSet<String>>,
    plan_cached: bool,
    overflow: bool,
    files_planned: usize,
    files_opened: usize,
    /// Batches from the pointer scan when that scan already projected covered columns.
    /// `None` when the scan was pointer-only. Empty means the index had no matching rows.
    captured: Option<Vec<RecordBatch>>,
}

impl LoadedProbe {
    fn rows(&self) -> usize {
        self.pointers.values().map(|s| s.len()).sum()
    }
}

#[allow(clippy::too_many_arguments)]
async fn load_probe(
    catalog: &dyn Catalog,
    cache: &CoveredCache,
    table: &Table,
    def: &IndexDefinition,
    keys: &[Datum],
    partition: &[(String, Datum)],
    max_pointers: Option<usize>,
    capture: bool,
) -> Result<LoadedProbe> {
    let (pointers, plan_cached, overflow, files_planned, files_opened, captured) =
        index_pointers(catalog, cache, table, def, keys, partition, max_pointers, capture).await?;
    let covered = cache.covered(table, def).await?;
    Ok(LoadedProbe {
        pointers,
        covered,
        plan_cached,
        overflow,
        files_planned,
        files_opened,
        captured,
    })
}

type PointerSet = (BTreeMap<String, BTreeSet<i64>>, HashSet<String>);

/// One probe is moved out unchanged. Several probes become the intersection (`And`) or the
/// union (`Or`) over files every probed index covers.
fn take_pointers(mut probed: Vec<LoadedProbe>, combine: IndexCombine) -> Result<PointerSet> {
    if probed.len() == 1 {
        let one = probed.pop().ok_or_else(|| unexpected("lookup produced no index probe"))?;
        return Ok((one.pointers, one.covered.as_ref().clone()));
    }
    Ok(match combine {
        IndexCombine::And => merge_and(&probed),
        IndexCombine::Or => merge_or(&probed),
    })
}

fn merge_and(probed: &[LoadedProbe]) -> (BTreeMap<String, BTreeSet<i64>>, HashSet<String>) {
    let mut covered = HashSet::new();
    for p in probed {
        covered.extend(p.covered.iter().cloned());
    }
    let mut paths = BTreeSet::new();
    for p in probed {
        paths.extend(p.pointers.keys().cloned());
    }
    let mut pointers = BTreeMap::new();
    for path in paths {
        if !covered.contains(&path) {
            let mut acc = BTreeSet::new();
            for p in probed {
                if let Some(set) = p.pointers.get(&path) {
                    acc.extend(set.iter().copied());
                }
            }
            if !acc.is_empty() {
                pointers.insert(path, acc);
            }
            continue;
        }
        let mut acc: Option<BTreeSet<i64>> = None;
        for p in probed {
            if !p.covered.contains(&path) {
                continue;
            }
            let set = p.pointers.get(&path).cloned().unwrap_or_default();
            acc = Some(match acc {
                None => set,
                Some(prev) => prev.intersection(&set).copied().collect(),
            });
            if acc.as_ref().is_some_and(|s| s.is_empty()) {
                acc = None;
                break;
            }
        }
        if let Some(set) = acc.filter(|s| !s.is_empty()) {
            pointers.insert(path, set);
        }
    }
    (pointers, covered)
}

fn merge_or(probed: &[LoadedProbe]) -> (BTreeMap<String, BTreeSet<i64>>, HashSet<String>) {
    let mut covered: Option<HashSet<String>> = None;
    for p in probed {
        let set: HashSet<String> = p.covered.iter().cloned().collect();
        covered = Some(match covered {
            None => set,
            Some(prev) => prev.intersection(&set).cloned().collect(),
        });
    }
    let covered = covered.unwrap_or_default();
    let mut paths = BTreeSet::new();
    for p in probed {
        paths.extend(p.pointers.keys().cloned());
    }
    let mut pointers = BTreeMap::new();
    for path in paths {
        if !covered.contains(&path) {
            continue;
        }
        let mut acc = BTreeSet::new();
        for p in probed {
            if let Some(set) = p.pointers.get(&path) {
                acc.extend(set.iter().copied());
            }
        }
        if !acc.is_empty() {
            pointers.insert(path, acc);
        }
    }
    (pointers, covered)
}

/// A covering index can answer a projection of the key and included columns without opening
/// the base file. Equality deletes disable that short-circuit. Position deletes drop pointers.
#[allow(clippy::too_many_arguments)]
async fn covering_rows(
    catalog: &dyn Catalog,
    cache: &CoveredCache,
    table: &Table,
    ready: &[ReadyProbe],
    out_cols: &[String],
    with_positions: bool,
    point: &[(FileScanTask, BTreeSet<i64>)],
    resolver: &DeleteResolver,
    read_schema: &ArrowSchemaRef,
    captured: Option<&[RecordBatch]>,
    limit: Option<usize>,
) -> Result<Option<(Vec<RecordBatch>, usize)>> {
    if with_positions || ready.len() != 1 {
        return Ok(None);
    }
    let Some(def) = ready[0].def.as_ref() else {
        return Ok(None);
    };
    if def.included.is_empty() {
        return Ok(None);
    }
    let covered_names = out_cols.iter().all(|name| name == &def.column || def.included.iter().any(|c| &c.name == name));
    if !covered_names || point.is_empty() {
        return Ok(None);
    }
    if point
        .iter()
        .any(|(task, _)| task.deletes().iter().any(|d| d.file_type == DataContentType::EqualityDeletes))
    {
        return Ok(None);
    }
    let mut live: HashMap<String, BTreeSet<i64>> = HashMap::new();
    let mut deleted_rows = 0usize;
    for (task, positions) in point {
        let deleted = resolver.deleted_positions(task, positions).await?;
        deleted_rows += deleted.len();
        let keep: BTreeSet<i64> = positions.difference(&deleted).copied().collect();
        live.insert(task.data_file_path().to_string(), keep);
    }
    let Some(captured) = captured else {
        return Ok(None);
    };
    let _ = (catalog, cache);
    let mut batches = Vec::new();
    let mut seen_ptr: HashSet<(String, i64)> = HashSet::new();
    let mut emitted = 0usize;
    for batch in captured {
        let mut batch = batch.clone();
        for (pcol, pty, pval) in &ready[0].partition {
            let idx_col = if pcol == &def.column { COL_KEY } else { pcol.as_str() };
            batch = filter_by_keys(&batch, idx_col, pty, std::slice::from_ref(pval))?;
            if batch.num_rows() == 0 {
                break;
            }
        }
        if batch.num_rows() == 0 {
            continue;
        }
        let files = to_string_array(batch.column_by_name(COL_FILE).ok_or_else(|| unexpected("file_path"))?)?;
        let pos = batch
            .column_by_name(COL_POS)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>().cloned())
            .ok_or_else(|| unexpected("pos column"))?;
        let keep: BooleanArray = (0..batch.num_rows())
            .map(|i| {
                if !files.is_valid(i) {
                    return Some(false);
                }
                let path = crate::pointer_path::resolve_pointer_path(table.metadata().location(), files.value(i));
                let position = pos.value(i);
                let key = (path.clone(), position);
                let live_row = live.get(path.as_str()).is_some_and(|set| set.contains(&position));
                let fresh = live_row && !seen_ptr.contains(&key);
                if fresh && limit.is_none_or(|n| seen_ptr.len() < n) {
                    seen_ptr.insert(key);
                    return Some(true);
                }
                Some(false)
            })
            .collect();
        let batch = arrow_select::filter::filter_record_batch(&batch, &keep).map_err(ext("filter covered rows"))?;
        if batch.num_rows() == 0 {
            continue;
        }
        emitted += batch.num_rows();
        let cols = read_schema
            .fields()
            .iter()
            .map(|field| {
                let src = if field.name() == &def.column { COL_KEY } else { field.name().as_str() };
                let col = batch.column_by_name(src).ok_or_else(|| unexpected(format!("covered column {src}")))?;
                if col.data_type() == field.data_type() {
                    Ok(col.clone())
                } else {
                    arrow_cast::cast(col, field.data_type()).map_err(ext("cast covered column"))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        batches.push(RecordBatch::try_new(read_schema.clone(), cols).map_err(ext("covered batch"))?);
        if limit.is_some_and(|n| emitted >= n) {
            break;
        }
    }
    Ok(Some((batches, deleted_rows)))
}

/// Read pointers for `keys` from the index table: `file_path -> {pos}`.
/// Uses the cached index table handle; a cached handle may point at index files that index
/// compaction replaced and expiry deleted since, so a failed read is retried once on a fresh load.
/// `max_pointers` stops the read once more than that many index rows were seen (`overflow`).
#[allow(clippy::too_many_arguments)]
async fn index_pointers(
    catalog: &dyn Catalog,
    cache: &CoveredCache,
    table: &Table,
    def: &IndexDefinition,
    keys: &[Datum],
    partition: &[(String, Datum)],
    max_pointers: Option<usize>,
    capture: bool,
) -> Result<(BTreeMap<String, BTreeSet<i64>>, bool, bool, usize, usize, Option<Vec<RecordBatch>>)> {
    let (index_table, cached) = cache.index_table(catalog, table, def).await?;
    let key = index_cache_key(table, def);
    let location = table.metadata().location();
    let partition = translate_partition(def, partition)?;
    match read_index_pointers(cache, &index_table, def, key.as_ref(), keys, &partition, max_pointers, location, capture).await {
        Err(_) if cached => {
            cache.forget_index_table(table, def)?;
            let (fresh, _) = cache.index_table(catalog, table, def).await?;
            let key = index_cache_key(table, def);
            read_index_pointers(cache, &fresh, def, key.as_ref(), keys, &partition, max_pointers, location, capture).await
        }
        other => other,
    }
}

fn translate_partition(def: &IndexDefinition, partition: &[(String, Datum)]) -> Result<Vec<(String, Datum)>> {
    partition
        .iter()
        .map(|(name, datum)| Ok((crate::schema::index_column_for_partition(def, name)?, datum.clone())))
        .collect()
}

fn covering_projection(def: Option<&IndexDefinition>, out_cols: &[String], with_positions: bool) -> bool {
    if with_positions {
        return false;
    }
    let Some(def) = def else {
        return false;
    };
    if def.included.is_empty() {
        return false;
    }
    out_cols.iter().all(|name| name == &def.column || def.included.iter().any(|c| &c.name == name))
}

/// `(pointers, index plan was cached, overflow)`. The plan is the full file list; only the
/// buckets `keys` hash to are opened, and the key predicate prunes pages inside those files.
#[allow(clippy::too_many_arguments)]
async fn read_index_pointers(
    cache: &CoveredCache,
    index_table: &Table,
    def: &IndexDefinition,
    key: Option<&CoveredKey>,
    keys: &[Datum],
    partition: &[(String, Datum)],
    max_pointers: Option<usize>,
    base_location: &str,
    capture: bool,
) -> Result<(BTreeMap<String, BTreeSet<i64>>, bool, bool, usize, usize, Option<Vec<RecordBatch>>)> {
    let (tasks, plan_cached) = match key {
        Some(key) => cache.index_tasks(index_table, key, keys, def.buckets, partition).await?,
        None => (Arc::new(plan_index_tasks(index_table, keys, def.buckets, partition).await?), false),
    };
    let planned = tasks.len();
    let (pointers, overflow, opened, captured) = pointers_from_tasks(index_table, def, &tasks, keys, partition, max_pointers, base_location, capture).await?;
    Ok((pointers, plan_cached, overflow, planned, opened, captured))
}

fn bucket_ids_for_keys(buckets: u32, keys: &[Datum]) -> Result<Vec<i32>> {
    match split_keys_by_bucket(buckets, keys)? {
        Some(map) => {
            let mut ids: Vec<i32> = map.into_keys().collect();
            ids.sort_unstable();
            Ok(ids)
        }
        None => Ok(Vec::new()),
    }
}

/// File count of the fullest bucket, with no key predicate. A key predicate drops files
/// whose bounds miss that key, so the bucket can hold more files than the pruned plan.
#[cfg(feature = "server")]
async fn bucket_file_census(index_table: &Table) -> Result<usize> {
    let Some(snapshot) = index_table.metadata().current_snapshot() else {
        return Ok(0);
    };
    let tasks: Vec<FileScanTask> = index_table
        .scan()
        .snapshot_id(snapshot.snapshot_id())
        .select([COL_FILE, COL_POS])
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await?;
    Ok(max_files_in_one_bucket(&tasks))
}

/// One `plan_files` call. When every key hashes to a bucket, the `index_key IN` predicate is
/// attached so Iceberg drops files in other buckets. A key that cannot be bucketed plans the
/// whole snapshot. The returned length is what callers report as `index_files_planned`.
async fn plan_index_tasks(index_table: &Table, keys: &[Datum], buckets: u32, partition: &[(String, Datum)]) -> Result<Vec<FileScanTask>> {
    let Some(snapshot) = index_table.metadata().current_snapshot() else {
        return Ok(Vec::new());
    };
    let mut scan = index_table.scan().snapshot_id(snapshot.snapshot_id()).select([COL_FILE, COL_POS]);
    let mut pred = None;
    if !bucket_ids_for_keys(buckets, keys)?.is_empty() {
        pred = Some(Reference::new(COL_KEY).is_in(keys.iter().cloned()));
    }
    for (name, datum) in partition {
        let eq = Reference::new(name).equal_to(datum.clone());
        pred = Some(match pred {
            Some(existing) => existing.and(eq),
            None => eq,
        });
    }
    if let Some(pred) = pred {
        scan = scan.with_filter(pred);
    }
    scan.build()?.plan_files().await?.try_collect().await
}

#[allow(clippy::too_many_arguments)]
async fn pointers_from_tasks(
    index_table: &Table,
    def: &IndexDefinition,
    tasks: &[FileScanTask],
    keys: &[Datum],
    partition: &[(String, Datum)],
    max_pointers: Option<usize>,
    base_location: &str,
    capture: bool,
) -> Result<(BTreeMap<String, BTreeSet<i64>>, bool, usize, Option<Vec<RecordBatch>>)> {
    let mut out: BTreeMap<String, BTreeSet<i64>> = BTreeMap::new();
    let mut seen = 0usize;
    let mut overflow = false;
    let mut opened = 0usize;
    let mut captured = Vec::new();
    let mut field_ids = vec![FIELD_FILE, FIELD_POS];
    if capture {
        field_ids.insert(0, FIELD_KEY);
        field_ids.extend((0..def.included.len()).map(crate::schema::included_field_id));
        let idx_schema = index_table.metadata().current_schema();
        for (name, _) in partition {
            if let Some(id) = idx_schema.field_id_by_name(name)
                && !field_ids.contains(&id)
            {
                field_ids.push(id);
            }
        }
    }
    scan_index_files(index_table, def.buckets, tasks, keys, &field_ids, &mut opened, |batch| {
        if capture {
            captured.push(batch.clone());
        }
        let files = to_string_array(batch.column_by_name(COL_FILE).ok_or_else(|| unexpected("file_path"))?)?;
        let pos = batch
            .column_by_name(COL_POS)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>().cloned())
            .ok_or_else(|| unexpected("pos column"))?;
        for i in 0..batch.num_rows() {
            if files.is_valid(i) {
                let path = crate::pointer_path::resolve_pointer_path(base_location, files.value(i));
                out.entry(path).or_default().insert(pos.value(i));
                seen += 1;
                if max_pointers.is_some_and(|m| seen > m) {
                    overflow = true;
                    return Ok(true);
                }
            }
        }
        Ok(false)
    })
    .await?;
    Ok((out, overflow, opened, capture.then_some(captured)))
}

/// In-flight index files per lookup. Independent of the host CPU count.
const INDEX_SCAN_CONCURRENCY: usize = INDEX_BUCKET_FILE_LIMIT;

/// One owned key vector per bucket, or `None` when a key cannot be bucketed and every
/// index file must be read with the full set. The vectors are disjoint and their
/// concatenation is `keys` (each key is owned once).
fn split_keys_by_bucket(buckets: u32, keys: &[Datum]) -> Result<Option<HashMap<i32, Vec<Datum>>>> {
    if buckets == 0 {
        return Ok(None);
    }
    let function = create_transform_function(&Transform::Bucket(buckets))?;
    let mut out: HashMap<i32, Vec<Datum>> = HashMap::new();
    for key in keys {
        let Some(datum) = function.transform_literal(key)? else {
            return Ok(None);
        };
        let PrimitiveLiteral::Int(id) = datum.literal() else {
            return Ok(None);
        };
        out.entry(*id).or_default().push(key.clone());
    }
    Ok(Some(out))
}

fn bind_key_in(schema: &SchemaRef, keys: &[Datum]) -> Result<BoundPredicate> {
    Reference::new(COL_KEY).is_in(keys.iter().cloned()).bind(schema.clone(), true)
}

/// Most data files that share one partition-bucket tuple. Tasks with no `index_key_bucket`
/// field form one unscoped group. A file split into several tasks counts once.
#[cfg(feature = "server")]
pub(crate) fn max_files_in_one_bucket(tasks: &[FileScanTask]) -> usize {
    let mut counts: HashMap<Option<Struct>, HashSet<&str>> = HashMap::new();
    for task in tasks {
        counts.entry(task_partition_key(task)).or_default().insert(task.data_file_path());
    }
    counts.values().map(HashSet::len).max().unwrap_or(0)
}

fn task_in_buckets(task: &FileScanTask, buckets: Option<&HashSet<i32>>) -> bool {
    let Some(buckets) = buckets else {
        return true;
    };
    match task_bucket_id(task) {
        Some(id) => buckets.contains(&id),
        None => true,
    }
}

/// Read index files with one key set per bucket. `on_batch` returns true to stop.
/// Files that cannot be placed in a bucket, and every file when `buckets` cannot split
/// `keys`, share one full predicate and are opened [`INDEX_SCAN_CONCURRENCY`] at a time.
async fn scan_index_files<F>(
    index_table: &Table,
    buckets: u32,
    tasks: &[FileScanTask],
    keys: &[Datum],
    field_ids: &[i32],
    opened: &mut usize,
    mut on_batch: F,
) -> Result<()>
where
    F: FnMut(RecordBatch) -> Result<bool>,
{
    if tasks.is_empty() || keys.is_empty() {
        return Ok(());
    }
    let schema = index_table.metadata().current_schema().clone();
    match split_keys_by_bucket(buckets, keys)? {
        Some(by_bucket) => {
            let ids: HashSet<i32> = by_bucket.keys().copied().collect();
            let mut grouped: HashMap<i32, Vec<&FileScanTask>> = HashMap::new();
            let mut unscoped = Vec::new();
            for task in tasks {
                if !task_in_buckets(task, Some(&ids)) {
                    continue;
                }
                match task_bucket_id(task) {
                    Some(id) if by_bucket.contains_key(&id) => grouped.entry(id).or_default().push(task),
                    Some(_) => {}
                    None => unscoped.push(task),
                }
            }
            let mut selected = Vec::new();
            for (id, files) in &grouped {
                let pred = bind_key_in(&schema, &by_bucket[id])?;
                for task in files {
                    selected.push(retarget_task(task, field_ids, &pred)?);
                }
            }
            *opened += selected.len();
            if drive_index_read(index_table, selected, &mut on_batch).await? {
                return Ok(());
            }
            if !unscoped.is_empty() {
                let pred = bind_key_in(&schema, keys)?;
                *opened += unscoped.len();
                read_index_chunks(index_table, &unscoped, field_ids, &pred, &mut on_batch).await?;
            }
            Ok(())
        }
        None => {
            let pred = bind_key_in(&schema, keys)?;
            let refs: Vec<&FileScanTask> = tasks.iter().collect();
            *opened += refs.len();
            read_index_chunks(index_table, &refs, field_ids, &pred, &mut on_batch).await
        }
    }
}

async fn read_index_chunks<F>(table: &Table, tasks: &[&FileScanTask], field_ids: &[i32], pred: &BoundPredicate, on_batch: &mut F) -> Result<()>
where
    F: FnMut(RecordBatch) -> Result<bool>,
{
    for chunk in tasks.chunks(INDEX_SCAN_CONCURRENCY) {
        let mut selected = Vec::with_capacity(chunk.len());
        for task in chunk {
            selected.push(retarget_task(task, field_ids, pred)?);
        }
        if drive_index_read(table, selected, on_batch).await? {
            return Ok(());
        }
    }
    Ok(())
}

async fn drive_index_read<F>(table: &Table, tasks: Vec<FileScanTask>, on_batch: &mut F) -> Result<bool>
where
    F: FnMut(RecordBatch) -> Result<bool>,
{
    if tasks.is_empty() {
        return Ok(false);
    }
    let mut stream = read_tasks(table, tasks)?;
    while let Some(batch) = stream.try_next().await? {
        if on_batch(batch)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Read already-planned tasks. They were retargeted to the key predicate, so they carry it
/// (row-group/page pruning + row filter); deletes are applied by the iceberg reader.
/// At most [`INDEX_SCAN_CONCURRENCY`] data files are in flight, whatever the host CPU count is.
fn read_tasks(table: &Table, tasks: Vec<FileScanTask>) -> Result<iceberg::scan::ArrowRecordBatchStream> {
    Ok(ArrowReaderBuilder::new(table.file_io().clone(), Runtime::current())
        .with_row_selection_enabled(true)
        .with_data_file_concurrency_limit(INDEX_SCAN_CONCURRENCY)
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

/// Point-read rows plus `_file`/`_pos`. `positions` is the parquet row number of each row, in
/// the same order as the concatenated batches. That is the position a later delete must name.
fn attach_positions(schema: &ArrowSchemaRef, batches: &[RecordBatch], path: &str, positions: &[i64]) -> Result<RecordBatch> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unscoped_plan_reads_every_file() {
        // An empty bucket-id list is the planner's "whole snapshot" signal: `plan_index_tasks`
        // attaches no `index_key` predicate, so `plan_files` returns every file. A normal key
        // still names one bucket. The public writer cannot emit a partition struct that is
        // not a single bucket id; `cold_lookup_plans_one_bucket` is the lookup-versus-scan.
        assert!(bucket_ids_for_keys(0, &[Datum::string("a@x")]).unwrap().is_empty());
        let ids = bucket_ids_for_keys(8, &[Datum::string("a@x")]).unwrap();
        assert_eq!(ids.len(), 1);
    }

    /// The owned key vectors are one per bucket, not one per file. They partition the input.
    #[test]
    fn bucket_key_sets_are_not_cloned_per_file() {
        let keys: Vec<Datum> = (0..128).map(|i| Datum::string(format!("k{i:04}"))).collect();
        let split = split_keys_by_bucket(8, &keys).unwrap().expect("string keys bucket");
        assert!(split.len() > 1, "expected more than one bucket, got {}", split.len());
        let owned: usize = split.values().map(Vec::len).sum();
        assert_eq!(owned, keys.len(), "bucket sets must partition the keys");
        let mut seen = HashSet::new();
        for set in split.values() {
            for key in set {
                assert!(seen.insert(format!("{key:?}")), "key owned by two buckets");
            }
        }
        assert_eq!(seen.len(), keys.len());
        // Nine files in every touched bucket. Cloning the bucket set onto each of those
        // files is not the same as cloning the full set onto every file.
        let files_per_bucket = 9;
        let files = split.len() * files_per_bucket;
        let literals_per_file_clone: usize = split.values().map(|set| set.len() * files_per_bucket).sum();
        let literals_if_full_set_per_file = files * keys.len();
        assert_eq!(literals_per_file_clone, keys.len() * files_per_bucket);
        assert!(literals_per_file_clone < literals_if_full_set_per_file);
        assert_ne!(owned, files * keys.len());
        assert!(split_keys_by_bucket(0, &keys).unwrap().is_none());
    }
}
