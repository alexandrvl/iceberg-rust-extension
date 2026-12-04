//! Index-accelerated key lookups on a base table.
//!
//! Algorithm for `get_by_keys(table, column, keys)`:
//! 1. plan the base table's current snapshot with the key predicate (one metadata pass,
//!    stats-pruned) → candidate live files with their delete files;
//! 2. concurrently look the keys up in the index table → `(file, pos)`;
//! 3. drop pointers into files that are no longer live (compaction / overwrite);
//! 4. drop positions deleted in the current snapshot (DVs / positional deletes);
//! 5. point-read the remaining rows (page-level I/O, concurrent) and re-check the key;
//! 6. *catch-up*: candidate files not covered by the index (written after
//!    `synced_snapshot_id`, possibly by another engine) are read with the planned scan tasks.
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
use iceberg::expr::Reference;
use iceberg::metadata_columns::{RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS};
use iceberg::scan::FileScanTask;
use iceberg::spec::{Datum, Type};
use iceberg::table::Table;
use iceberg::{Catalog, Result, Runtime, TableIdent};

use crate::arrow_util::{conform, field_id, filter_by_keys, to_string_array};
use crate::deletes::{DeleteResolver, equality_field_ids, supports_point_read};
use crate::error::{invalid, unexpected};
use crate::manager::{covered_files, synced_is_ancestor};
use crate::point_reader::{PointRead, read_positions};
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
    /// Whether an index was used at all.
    pub used_index: bool,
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

    // 1+2. Plan the current snapshot *with the key predicate* (one metadata pass; files whose
    // stats exclude every key are pruned and cannot contain matches) and query the index.
    let plan = async {
        table
            .scan()
            .snapshot_id(current.snapshot_id())
            .select(plan_cols.iter().map(String::as_str))
            .with_filter(key_pred)
            .build()?
            .plan_files()
            .await?
            .map_ok(|t| (t.data_file_path().to_string(), t))
            .try_collect::<HashMap<String, FileScanTask>>()
            .await
    };
    let (live, pointers, covered) = futures::try_join!(plan, index_pointers(catalog, def, keys), cache.covered(table, def))?;
    stats.index_hits = pointers.values().map(|s| s.len()).sum();

    // 3. Each candidate file is served by exactly one path: point read (covered files) or
    // filtered scan (uncovered = catch-up, or not point-readable). Pointers into uncovered
    // files (left by a refresh that failed after appending) are ignored: catch-up reads them.
    let mut point: Vec<(FileScanTask, BTreeSet<i64>)> = Vec::new();
    let mut fallback: Vec<FileScanTask> = Vec::new();
    for (path, positions) in pointers {
        match live.get(&path) {
            Some(task) if covered.contains(&path) => {
                if supports_point_read(task, &schema) {
                    point.push((task.clone(), positions));
                } else {
                    fallback.push(task.clone());
                }
            }
            Some(_) => {} // uncovered: handled by catch-up below
            None => stats.stale_pointers += positions.len(),
        }
    }

    // 4+5. Delete filtering and page-level point reads, `POINT_READ_CONCURRENCY` files at a time.
    let resolver = DeleteResolver::new(table.file_io().clone(), point.iter().map(|(t, _)| t.data_file_path().to_string()).collect());
    let full_arrow = Arc::new(schema_to_arrow_schema(&schema)?);
    let mut outcomes = futures::stream::iter(point)
        .map(|(task, positions)| {
            let resolver = &resolver;
            let read_schema = &read_schema;
            let read_schema_x = &read_schema_x;
            let full_arrow = &full_arrow;
            let schema = &schema;
            async move {
                let deleted = resolver.deleted_positions(&task, &positions).await?;
                let positions: BTreeSet<i64> = positions.difference(&deleted).copied().collect();
                let eq_ids = equality_field_ids(&task);
                if eq_ids.is_empty() {
                    let r = read_positions(table.file_io(), task.data_file_path(), task.file_size_in_bytes(), &positions, read_schema).await?;
                    let r = match r {
                        PointRead::Rows(b) if with_positions => PointRead::Rows(vec![attach_positions(read_schema, &b, task.data_file_path(), &positions)?]),
                        r => r,
                    };
                    return Ok::<_, iceberg::Error>((deleted.len(), r, task));
                }
                // Equality deletes: read the equality columns too, drop matching rows, then
                // project back. Rows keep their positions, so `_file`/`_pos` stay exact.
                let ext_schema = with_fields(read_schema, full_arrow, &eq_ids);
                let r = read_positions(table.file_io(), task.data_file_path(), task.file_size_in_bytes(), &positions, &ext_schema).await?;
                let PointRead::Rows(b) = r else {
                    return Ok((deleted.len(), PointRead::Unsupported, task));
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

    // 6. Catch-up: candidate files the index does not cover.
    let catchup: Vec<FileScanTask> = live.into_values().filter(|t| !covered.contains(t.data_file_path())).collect();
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

/// Max data files point-read concurrently in one lookup.
pub const POINT_READ_CONCURRENCY: usize = 32;

/// Cache of "files covered by the index" sets. The set is a pure function of
/// (index table, synced snapshot), so entries never go stale; a new sync gets a new key.
#[derive(Default)]
pub struct CoveredCache {
    inner: std::sync::Mutex<HashMap<CoveredKey, Arc<HashSet<String>>>>,
}

/// (base table uuid + index table name, synced snapshot id).
type CoveredKey = (String, i64);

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
async fn index_pointers(catalog: &dyn Catalog, def: &IndexDefinition, keys: &[Datum]) -> Result<BTreeMap<String, BTreeSet<i64>>> {
    let index_table = catalog.load_table(&def.index_ident()?).await?;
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

/// Read already-planned tasks. They were planned with the key predicate, so they carry it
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
