//! Index lifecycle: create, refresh (incremental LSM append), rebuild, drop.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use tokio::sync::Semaphore;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{Field, SchemaRef as ArrowSchemaRef};
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::{ArrowReaderBuilder, RecordBatchPartitionSplitter, schema_to_arrow_schema};
use iceberg::metadata_columns::{RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS};
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataFile, DataFileFormat, FormatVersion, Literal, PartitionKey, PrimitiveLiteral, Schema, Struct};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::partitioning::PartitioningWriter;
use iceberg::writer::partitioning::fanout_writer::FanoutWriter;
use iceberg::{Catalog, Result, Runtime, TableCreation, TableIdent};
use parquet::file::properties::WriterProperties;

use crate::arrow_util::{conform, to_string_array};
use crate::error::{ext, invalid, unexpected};
use crate::registry::{self, DEFINITION_VERSION, DEFINITION_VERSION_COVERING, IncludedColumn, IndexDefinition, IndexOrigin, IndexUse};
use crate::schema::{self, COL_FILE, COL_KEY, COL_POS, COL_SEQ};

/// Marker properties on index tables.
pub const PROP_BASE_TABLE: &str = "ext.index.base-table";
pub const PROP_INDEX_NAME: &str = "ext.index.name";

/// Index tables are always format v3. The base table's format version is not copied.
const INDEX_FORMAT_VERSION: FormatVersion = FormatVersion::V3;

/// Default number of buckets of an index table.
pub const DEFAULT_BUCKETS: u32 = 16;

/// Buffered Arrow bytes per index bucket before that bucket is sorted and flushed.
pub const INDEX_BUCKET_FLUSH_BYTES: usize = 4 << 20;

/// Shared Arrow buffer budget for every [`IndexEntryWriter`] open at once on a multi-index write.
/// Split across writers so three indexes buffer ~21 MiB each instead of 64 MiB each.
pub const INDEX_WRITE_BUFFER_BYTES: usize = 64 << 20;

/// Concurrent index `write_with` / Parquet PUTs on the shared-scan write path.
/// Close stays one writer at a time. The tap path stays sequential.
pub const INDEX_WRITE_CONCURRENCY: usize = 2;

/// Per-writer share of [`INDEX_WRITE_BUFFER_BYTES`].
pub(crate) fn index_write_budget(writers: usize) -> usize {
    (INDEX_WRITE_BUFFER_BYTES / writers.max(1)).max(1)
}

/// Rewrite a bucket once it already has more data files than this.
/// Background compaction uses the same bound and still drops dead entries.
/// A bucket with this many files or fewer is not rewritten.
pub const INDEX_BUCKET_FILE_LIMIT: usize = 8;

/// Options for [`IndexManager::create_index`].
#[derive(Debug, Clone)]
pub struct CreateIndexOptions {
    pub buckets: u32,
    /// Top-level primitive columns stored beside the key. Empty keeps definition version 1.
    pub included: Vec<String>,
    #[doc(hidden)]
    pub page_index: bool,
    #[doc(hidden)]
    pub flush_bytes: usize,
    #[doc(hidden)]
    pub max_row_group_rows: Option<usize>,
    #[doc(hidden)]
    pub page_row_limit: Option<usize>,
    /// Planner/writer mode of the new definition. Default [`IndexUse::Active`].
    pub use_state: IndexUse,
    /// Who created the index. Default [`IndexOrigin::User`] (never auto-disabled).
    pub origin: IndexOrigin,
}

impl Default for CreateIndexOptions {
    fn default() -> Self {
        Self {
            buckets: DEFAULT_BUCKETS,
            included: Vec::new(),
            page_index: true,
            flush_bytes: INDEX_BUCKET_FLUSH_BYTES,
            max_row_group_rows: None,
            page_row_limit: None,
            use_state: IndexUse::Active,
            origin: IndexOrigin::User,
        }
    }
}

impl CreateIndexOptions {
    pub fn with_included(mut self, columns: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.included = columns.into_iter().map(Into::into).collect();
        self
    }
}

/// What a refresh did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefreshOutcome {
    UpToDate,
    /// Appended entries for `files` new data files.
    Incremental {
        files: usize,
        entries: u64,
    },
    /// The synced snapshot is no longer an ancestor (rollback, expiry): index rebuilt.
    Rebuilt {
        entries: u64,
    },
}

/// Manages secondary indexes of tables in one catalog.
pub struct IndexManager {
    catalog: Arc<dyn Catalog>,
}

impl IndexManager {
    pub fn new(catalog: Arc<dyn Catalog>) -> Self {
        Self { catalog }
    }

    pub fn catalog(&self) -> &Arc<dyn Catalog> {
        &self.catalog
    }

    /// Create index `name` on `column` of `base` and build it from the current snapshot.
    pub async fn create_index(&self, base: &TableIdent, name: &str, column: &str, opts: CreateIndexOptions) -> Result<IndexDefinition> {
        registry::validate_index_name(name)?;
        if opts.buckets == 0 {
            return Err(invalid("buckets must be > 0"));
        }
        let table = self.catalog.load_table(base).await?;
        if registry::get_index(table.metadata(), name)?.is_some() {
            return Err(invalid(format!("index {name} already exists on {base}")));
        }
        let field = table
            .metadata()
            .current_schema()
            .field_by_name(column)
            .ok_or_else(|| invalid(format!("column {column} not found in {base}")))?
            .clone();
        schema::check_indexable(&field.field_type)?;
        let included = resolve_included(table.metadata().current_schema().as_ref(), column, &opts.included)?;

        let mut def = IndexDefinition {
            version: if included.is_empty() {
                DEFINITION_VERSION
            } else {
                DEFINITION_VERSION_COVERING
            },
            name: name.to_string(),
            column: column.to_string(),
            column_field_id: field.id,
            index_namespace: base.namespace().clone().inner(),
            index_table: format!("{}__idx_{}", base.name(), name),
            buckets: opts.buckets,
            generation: 0,
            synced_snapshot_id: None,
            synced_sequence_number: 0,
            included,
            use_state: opts.use_state,
            origin: opts.origin,
        };
        let entries = self.build_generation(&table, &mut def, &opts).await?;
        self.save_definition(base, &def).await?;
        let _ = entries;
        Ok(def)
    }

    /// Bring the index up to the base table's current snapshot.
    pub async fn refresh_index(&self, base: &TableIdent, name: &str) -> Result<RefreshOutcome> {
        let table = self.catalog.load_table(base).await?;
        let mut def = self.definition(&table, name)?;
        if !def.is_maintained() {
            return Ok(RefreshOutcome::UpToDate);
        }
        let Some(current) = table.metadata().current_snapshot().cloned() else {
            return Ok(RefreshOutcome::UpToDate);
        };
        if def.synced_snapshot_id == Some(current.snapshot_id()) {
            return Ok(RefreshOutcome::UpToDate);
        }
        if !synced_is_ancestor(&table, &def, current.snapshot_id()) {
            return self.rebuild(&table, def).await;
        }

        let covered = covered_files(&table, &def).await?;
        let tasks: Vec<FileScanTask> = plan_index_source(&table, &def, current.snapshot_id())
            .await?
            .into_iter()
            .filter(|t| !covered.contains(t.data_file_path()))
            .collect();
        let files = tasks.len();
        let index_table = ensure_index_v3(self.catalog.as_ref(), self.catalog.load_table(&def.index_ident()?).await?).await?;
        let (data_files, entries) = write_index_entries(&table, &index_table, &def, tasks, &CreateIndexOptions::default()).await?;
        if !data_files.is_empty() {
            commit_append(self.catalog.as_ref(), &index_table, data_files).await?;
        }
        def.synced_snapshot_id = Some(current.snapshot_id());
        def.synced_sequence_number = current.sequence_number();
        self.save_definition(base, &def).await?;
        Ok(RefreshOutcome::Incremental { files, entries })
    }

    /// Drop the index table and its definition.
    pub async fn drop_index(&self, base: &TableIdent, name: &str) -> Result<()> {
        let table = self.catalog.load_table(base).await?;
        let def = self.definition(&table, name)?;
        let tx = Transaction::new(&table);
        let tx = tx.update_table_properties().remove(def.property_key()).apply(tx)?;
        tx.commit(self.catalog.as_ref()).await?;
        let ident = def.index_ident()?;
        if self.catalog.table_exists(&ident).await? {
            self.catalog.drop_table(&ident).await?;
        }
        Ok(())
    }

    /// Definitions of all indexes of `base`.
    pub async fn list_indexes(&self, base: &TableIdent) -> Result<Vec<IndexDefinition>> {
        let table = self.catalog.load_table(base).await?;
        Ok(registry::list_indexes(table.metadata())?.into_values().collect())
    }

    /// Property-only update of [`IndexDefinition::use_state`]. Does not rewrite the index table.
    pub async fn set_use_state(&self, base: &TableIdent, name: &str, use_state: IndexUse) -> Result<IndexDefinition> {
        let table = self.catalog.load_table(base).await?;
        let mut def = self.definition(&table, name)?;
        if def.use_state == use_state {
            return Ok(def);
        }
        def.use_state = use_state;
        self.save_definition(base, &def).await?;
        Ok(def)
    }

    fn definition(&self, table: &Table, name: &str) -> Result<IndexDefinition> {
        registry::get_index(table.metadata(), name)?.ok_or_else(|| invalid(format!("index {name} not found on {}", table.identifier())))
    }

    async fn rebuild(&self, table: &Table, old: IndexDefinition) -> Result<RefreshOutcome> {
        let mut def = old.clone();
        def.generation += 1;
        def.index_table = format!("{}__idx_{}_g{}", table.identifier().name(), def.name, def.generation);
        let entries = self.build_generation(table, &mut def, &CreateIndexOptions::default()).await?;
        self.save_definition(table.identifier(), &def).await?;
        let old_ident = old.index_ident()?;
        if self.catalog.table_exists(&old_ident).await? {
            self.catalog.drop_table(&old_ident).await?;
        }
        Ok(RefreshOutcome::Rebuilt { entries })
    }

    /// Create the index table named in `def` and fill it from `table`'s current snapshot.
    async fn build_generation(&self, table: &Table, def: &mut IndexDefinition, opts: &CreateIndexOptions) -> Result<u64> {
        let base_schema = table.metadata().current_schema();
        let key_type = base_schema
            .field_by_id(def.column_field_id)
            .ok_or_else(|| invalid(format!("indexed column {} was dropped", def.column)))?
            .field_type
            .as_ref()
            .clone();
        let included = schema::included_fields(base_schema.as_ref(), &def.included)?;
        let idx_schema = schema::index_schema_with(&key_type, &included)?;
        let creation = TableCreation::builder()
            .name(def.index_table.clone())
            .schema(idx_schema.clone())
            .partition_spec(schema::index_partition_spec(def.buckets)?)
            .sort_order(schema::index_sort_order(&idx_schema)?)
            .format_version(INDEX_FORMAT_VERSION)
            .properties([
                (PROP_BASE_TABLE.to_string(), table.identifier().to_string()),
                (PROP_INDEX_NAME.to_string(), def.name.clone()),
            ])
            .build();
        let ident = def.index_ident()?;
        self.drop_orphan(table, def, &ident).await?;
        let index_table = ensure_index_v3(self.catalog.as_ref(), self.catalog.create_table(ident.namespace(), creation).await?).await?;

        let Some(current) = table.metadata().current_snapshot().cloned() else {
            return Ok(0);
        };
        let tasks = plan_index_source(table, def, current.snapshot_id()).await?;
        let (files, entries) = write_index_entries(table, &index_table, def, tasks, opts).await?;
        if !files.is_empty() {
            commit_append(self.catalog.as_ref(), &index_table, files).await?;
        }
        def.synced_snapshot_id = Some(current.snapshot_id());
        def.synced_sequence_number = current.sequence_number();
        Ok(entries)
    }

    /// `build_generation` is only called for a table name that no saved definition references,
    /// so an existing table under that name is a leftover of a failed create/rebuild. Drop it
    /// only if it carries our marker properties; never touch a foreign table.
    async fn drop_orphan(&self, base: &Table, def: &IndexDefinition, ident: &TableIdent) -> Result<()> {
        if !self.catalog.table_exists(ident).await? {
            return Ok(());
        }
        let existing = self.catalog.load_table(ident).await?;
        let props = existing.metadata().properties();
        let ours = props.get(PROP_BASE_TABLE) == Some(&base.identifier().to_string()) && props.get(PROP_INDEX_NAME) == Some(&def.name);
        if !ours {
            return Err(invalid(format!("table {ident} exists and is not an index table of {}", base.identifier())));
        }
        self.catalog.drop_table(ident).await
    }

    async fn save_definition(&self, base: &TableIdent, def: &IndexDefinition) -> Result<()> {
        let table = self.catalog.load_table(base).await?;
        let tx = Transaction::new(&table);
        let tx = tx.update_table_properties().set(def.property_key(), def.to_property_value()?).apply(tx)?;
        tx.commit(self.catalog.as_ref()).await?;
        Ok(())
    }
}

/// True when the snapshot the index is synced to is `current` or one of its ancestors.
pub(crate) fn synced_is_ancestor(table: &Table, def: &IndexDefinition, current: i64) -> bool {
    match def.synced_snapshot_id {
        None => true, // index built on an empty table covers nothing; every file is "new"
        Some(synced) => iceberg::util::snapshot::ancestors_of(&table.metadata_ref(), current).any(|s| s.snapshot_id() == synced),
    }
}

/// Paths of data files live at the synced snapshot (= files covered by the index).
pub(crate) async fn covered_files(table: &Table, def: &IndexDefinition) -> Result<HashSet<String>> {
    let Some(synced) = def.synced_snapshot_id else {
        return Ok(HashSet::new());
    };
    table
        .scan()
        .snapshot_id(synced)
        .select_empty()
        .build()?
        .plan_files()
        .await?
        .map_ok(|t| t.data_file_path().to_string())
        .try_collect()
        .await
}

fn resolve_included(schema: &Schema, key: &str, names: &[String]) -> Result<Vec<IncludedColumn>> {
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        if name == key {
            return Err(invalid(format!("included column {name} is the index key")));
        }
        if !seen.insert(name.as_str()) {
            return Err(invalid(format!("included column {name} is duplicated")));
        }
        if matches!(name.as_str(), COL_KEY | COL_FILE | COL_POS | COL_SEQ) {
            return Err(invalid(format!("included column {name} collides with an index column")));
        }
        let field = schema.field_by_name(name).ok_or_else(|| invalid(format!("included column {name} not found")))?;
        if !field.field_type.is_primitive() {
            return Err(crate::error::feature(format!("included column {name} is not a top-level primitive")));
        }
        out.push(IncludedColumn {
            name: name.clone(),
            field_id: field.id,
        });
    }
    Ok(out)
}

async fn plan_index_source(table: &Table, def: &IndexDefinition, snapshot_id: i64) -> Result<Vec<FileScanTask>> {
    let mut cols = vec![def.column.as_str(), RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS];
    cols.extend(def.included.iter().map(|c| c.name.as_str()));
    table
        .scan()
        .snapshot_id(snapshot_id)
        .select(cols)
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await
}

/// Scan `tasks` of the base table and write `(key, file, pos, seq)` rows into the index table.
async fn write_index_entries(
    base: &Table,
    index_table: &Table,
    def: &IndexDefinition,
    tasks: Vec<FileScanTask>,
    opts: &CreateIndexOptions,
) -> Result<(Vec<DataFile>, u64)> {
    if tasks.is_empty() {
        return Ok((vec![], 0));
    }
    let seq_by_file: HashMap<String, i64> = tasks
        .iter()
        .map(|t| (t.data_file_path().to_string(), t.data_sequence_number().unwrap_or(0)))
        .collect();
    let mut writer = IndexEntryWriter::with_options(index_table, opts)?;
    let stream = futures::stream::iter(tasks.into_iter().map(Ok)).boxed();
    let mut batches = ArrowReaderBuilder::new(base.file_io().clone(), Runtime::current())
        .build()
        .read(stream)?
        .stream();
    while let Some(batch) = batches.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        let key = batch
            .column_by_name(&def.column)
            .ok_or_else(|| invalid("indexed column missing in scan output"))?;
        let files: StringArray = to_string_array(batch.column_by_name(RESERVED_COL_NAME_FILE).unwrap())?;
        let pos = batch.column_by_name(RESERVED_COL_NAME_POS).unwrap().clone();
        let seq: Int64Array = files
            .iter()
            .map(|f| f.and_then(|f| seq_by_file.get(f).copied()).unwrap_or(0))
            .collect::<Vec<_>>()
            .into();
        let includes: Vec<ArrayRef> = def
            .included
            .iter()
            .map(|c| {
                batch
                    .column_by_name(&c.name)
                    .cloned()
                    .ok_or_else(|| invalid(format!("included column {} missing in scan output", c.name)))
            })
            .collect::<Result<_>>()?;
        if includes.is_empty() {
            writer.write(key, Arc::new(files), pos, Arc::new(seq)).await?;
        } else {
            writer.write_with(key, Arc::new(files), pos, Arc::new(seq), &includes).await?;
        }
    }
    writer.close().await
}

/// Files a writer commit removes because their bucket was folded into [`WrittenIndex::files`].
pub(crate) struct FoldedBuckets {
    pub removed: Vec<String>,
    /// Rows copied from `removed`. Subtract from the writer's close count to get new entries.
    pub rewritten: u64,
}

/// Index files produced for one table, including a fold of buckets already over
/// [`INDEX_BUCKET_FILE_LIMIT`]. `entries` counts only rows that were not copied.
pub(crate) struct WrittenIndex {
    pub files: Vec<DataFile>,
    pub removed: Vec<String>,
    pub entries: u64,
}

/// Writes index rows. Each bucket is buffered, sorted on flush, and written with a column
/// index. A file is globally ordered by `index_key` when one flush covers that bucket;
/// a later flush of the same bucket can overlap, and readers fall back when page ranges do.
///
/// `max_buffered` caps the sum of live bucket bytes (the shared multi-index budget).
/// `flush_gate` caps overlapping Parquet PUTs across writers on the shared-scan path.
pub(crate) struct IndexEntryWriter {
    idx_arrow: ArrowSchemaRef,
    splitter: RecordBatchPartitionSplitter,
    writer: FanoutWriter<DataFileWriterBuilder<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>>,
    entries: u64,
    buckets: HashMap<Struct, BucketBuf>,
    flush_bytes: usize,
    max_buffered: usize,
    flush_gate: Option<Arc<Semaphore>>,
}

struct BucketBuf {
    key: PartitionKey,
    batches: Vec<RecordBatch>,
    bytes: usize,
}

impl IndexEntryWriter {
    pub(crate) fn new(index_table: &Table) -> Result<Self> {
        Self::with_options(index_table, &CreateIndexOptions::default())
    }

    pub(crate) fn with_options(index_table: &Table, opts: &CreateIndexOptions) -> Result<Self> {
        Self::with_limits(index_table, opts, INDEX_WRITE_BUFFER_BYTES, None)
    }

    /// Like [`Self::with_options`], with a per-writer buffer cap and optional PUT gate.
    pub(crate) fn with_limits(index_table: &Table, opts: &CreateIndexOptions, max_buffered: usize, flush_gate: Option<Arc<Semaphore>>) -> Result<Self> {
        let idx_schema: Arc<Schema> = index_table.metadata().current_schema().clone();
        let idx_arrow: ArrowSchemaRef = Arc::new(schema_to_arrow_schema(&idx_schema)?);
        let spec = index_table.metadata().default_partition_spec().clone();
        let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(idx_schema.clone(), spec)?;
        let mut props = WriterProperties::builder().set_statistics_enabled(if opts.page_index {
            parquet::file::properties::EnabledStatistics::Page
        } else {
            parquet::file::properties::EnabledStatistics::None
        });
        if let Some(rows) = opts.max_row_group_rows {
            props = props.set_max_row_group_row_count(Some(rows));
        }
        if let Some(rows) = opts.page_row_limit {
            props = props.set_data_page_row_count_limit(rows);
        }
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(props.build(), idx_schema.clone()),
            index_table.file_io().clone(),
            DefaultLocationGenerator::new(index_table.metadata())?,
            DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
        );
        let writer = FanoutWriter::new(DataFileWriterBuilder::new(rolling));
        Ok(Self {
            idx_arrow,
            splitter,
            writer,
            entries: 0,
            buckets: HashMap::new(),
            flush_bytes: opts.flush_bytes.max(1),
            max_buffered: max_buffered.max(1),
            flush_gate,
        })
    }

    pub(crate) async fn write(&mut self, key: &ArrayRef, files: ArrayRef, pos: ArrayRef, seq: ArrayRef) -> Result<()> {
        self.write_with(key, files, pos, seq, &[]).await
    }

    pub(crate) async fn write_with(&mut self, key: &ArrayRef, files: ArrayRef, pos: ArrayRef, seq: ArrayRef, includes: &[ArrayRef]) -> Result<()> {
        let key_type = self.idx_arrow.field(0).data_type();
        let key: ArrayRef = if key.data_type() == key_type {
            key.clone()
        } else {
            arrow_cast::cast(key, key_type).map_err(ext("cast index key"))?
        };
        let mut cols = vec![key, files, pos, seq];
        cols.extend(includes.iter().cloned());
        if cols.len() != self.idx_arrow.fields().len() {
            return Err(invalid(format!(
                "index batch has {} columns, schema has {}",
                cols.len(),
                self.idx_arrow.fields().len()
            )));
        }
        let schema = Arc::new(arrow_schema::Schema::new(
            self.idx_arrow
                .fields()
                .iter()
                .zip(&cols)
                .map(|(field, col)| Arc::new(Field::new(field.name(), col.data_type().clone(), field.is_nullable()).with_metadata(field.metadata().clone())))
                .collect::<Vec<_>>(),
        ));
        let out = RecordBatch::try_new(schema, cols).map_err(ext("build index batch"))?;
        if out.num_rows() == 0 {
            return Ok(());
        }
        let parts = self.splitter.split(&out)?;
        let mut full = Vec::new();
        for (pk, part) in parts {
            if part.num_rows() == 0 {
                continue;
            }
            let bytes = part.columns().iter().map(|c| c.get_array_memory_size()).sum::<usize>();
            let struct_key = pk.data().clone();
            let buf = self.buckets.entry(struct_key).or_insert_with(|| BucketBuf {
                key: pk,
                batches: Vec::new(),
                bytes: 0,
            });
            buf.bytes += bytes;
            buf.batches.push(part);
            if buf.bytes >= self.flush_bytes {
                full.push(buf.key.data().clone());
            }
        }
        for key in full {
            self.flush_key(&key).await?;
        }
        self.flush_over_budget().await
    }

    fn buffered_bytes(&self) -> usize {
        self.buckets.values().map(|b| b.bytes).sum()
    }

    fn largest_bucket_key(&self) -> Option<Struct> {
        self.buckets.iter().max_by_key(|(_, b)| b.bytes).map(|(k, _)| k.clone())
    }

    async fn flush_over_budget(&mut self) -> Result<()> {
        while self.buffered_bytes() >= self.max_buffered {
            let Some(key) = self.largest_bucket_key() else {
                break;
            };
            self.flush_key(&key).await?;
        }
        Ok(())
    }

    async fn flush_key(&mut self, key: &Struct) -> Result<()> {
        let _permit = if let Some(gate) = self.flush_gate.clone() {
            Some(gate.acquire_owned().await.map_err(|_| unexpected("index flush gate closed"))?)
        } else {
            None
        };
        let Some(buf) = self.buckets.remove(key) else {
            return Ok(());
        };
        // Copied index rows are plain Utf8 / Int64. New rows use a dictionary path and a
        // run-length sequence. Cast each batch before concat so a fold can mix the two.
        let aligned = buf.batches.iter().map(|batch| conform(batch, &self.idx_arrow)).collect::<Result<Vec<_>>>()?;
        let merged = arrow_select::concat::concat_batches(&aligned[0].schema(), &aligned).map_err(ext("concat index bucket"))?;
        let sorted = sort_by_key(&merged)?;
        let plain = conform(&sorted, &self.idx_arrow)?;
        self.entries += plain.num_rows() as u64;
        self.writer.write(buf.key, plain).await
    }

    pub(crate) async fn close(mut self) -> Result<(Vec<DataFile>, u64)> {
        let keys: Vec<Struct> = self.buckets.keys().cloned().collect();
        for key in keys {
            self.flush_key(&key).await?;
        }
        Ok((self.writer.close().await?, self.entries))
    }

    /// Copy rows already stored in the index schema. Used to fold an existing bucket.
    pub(crate) async fn write_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let batch = conform(batch, &self.idx_arrow)?;
        let cols = batch.columns();
        if cols.len() < 4 {
            return Err(invalid("index schema is missing columns"));
        }
        let files = Arc::new(to_string_array(&cols[1])?);
        let includes = cols[4..].to_vec();
        self.write_with(&cols[0], files, cols[2].clone(), cols[3].clone(), &includes).await
    }

    /// Writer for `index_table` with every bucket that already has more than
    /// [`INDEX_BUCKET_FILE_LIMIT`] files copied in. The caller's snapshot must drop
    /// [`FoldedBuckets::removed`] and add [`Self::close_folded`]'s files together.
    /// A bucket at or under the limit is left unread.
    ///
    /// Writer commits do not call this. Background [`crate::Maintenance::compact_index`]
    /// rewrites over-limit buckets so a commit does not copy the index under the write lock.
    #[allow(dead_code)]
    pub(crate) async fn open_folding(index_table: &Table) -> Result<(Self, FoldedBuckets)> {
        Self::open_folding_with(index_table, INDEX_WRITE_BUFFER_BYTES, None).await
    }

    /// [`Self::open_folding`] with a per-writer buffer cap and optional PUT gate.
    #[allow(dead_code)]
    pub(crate) async fn open_folding_with(index_table: &Table, max_buffered: usize, flush_gate: Option<Arc<Semaphore>>) -> Result<(Self, FoldedBuckets)> {
        let (tasks, removed) = buckets_over_limit(index_table).await?;
        let mut writer = Self::with_limits(index_table, &CreateIndexOptions::default(), max_buffered, flush_gate)?;
        let rewritten = copy_index_tasks(index_table, tasks, &mut writer).await?;
        Ok((writer, FoldedBuckets { removed, rewritten }))
    }

    /// Finish a writer opened by [`Self::open_folding`]. `entries` excludes copied rows.
    #[allow(dead_code)]
    pub(crate) async fn close_folded(self, fold: FoldedBuckets) -> Result<WrittenIndex> {
        let (files, total) = self.close().await?;
        if total < fold.rewritten {
            return Err(unexpected(format!("index fold wrote {total} rows after copying {}", fold.rewritten)));
        }
        Ok(WrittenIndex {
            files,
            removed: fold.removed,
            entries: total - fold.rewritten,
        })
    }
}

/// Tasks in buckets that already have more than [`INDEX_BUCKET_FILE_LIMIT`] files, and
/// the paths the same snapshot must remove. Grouping matches `query::task_bucket_id`:
/// one file split into several tasks counts once, and tasks with no single bucket id
/// form one group.
async fn buckets_over_limit(index_table: &Table) -> Result<(Vec<FileScanTask>, Vec<String>)> {
    let Some(snapshot) = index_table.metadata().current_snapshot() else {
        return Ok((Vec::new(), Vec::new()));
    };
    let names: Vec<String> = index_table
        .metadata()
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|f| f.name.clone())
        .collect();
    let tasks: Vec<FileScanTask> = index_table
        .scan()
        .snapshot_id(snapshot.snapshot_id())
        .select(names.iter().map(String::as_str))
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await?;
    let mut counts: HashMap<Option<i32>, HashSet<String>> = HashMap::new();
    for task in &tasks {
        counts.entry(task_bucket_id(task)).or_default().insert(task.data_file_path().to_string());
    }
    let fat: HashSet<Option<i32>> = counts
        .into_iter()
        .filter(|(_, files)| files.len() > INDEX_BUCKET_FILE_LIMIT)
        .map(|(id, _)| id)
        .collect();
    if fat.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut removed = BTreeSet::new();
    let mut out = Vec::new();
    for task in tasks {
        if fat.contains(&task_bucket_id(&task)) {
            removed.insert(task.data_file_path().to_string());
            out.push(task);
        }
    }
    Ok((out, removed.into_iter().collect()))
}

fn task_bucket_id(task: &FileScanTask) -> Option<i32> {
    let partition = task.partition()?;
    let fields = partition.fields();
    if fields.len() != 1 {
        return None;
    }
    match fields[0].as_ref().and_then(Literal::as_primitive_literal) {
        Some(PrimitiveLiteral::Int(id)) => Some(id),
        _ => None,
    }
}

async fn copy_index_tasks(index_table: &Table, tasks: Vec<FileScanTask>, writer: &mut IndexEntryWriter) -> Result<u64> {
    if tasks.is_empty() {
        return Ok(0);
    }
    let mut stream = ArrowReaderBuilder::new(index_table.file_io().clone(), Runtime::current())
        .with_data_file_concurrency_limit(INDEX_BUCKET_FILE_LIMIT)
        .build()
        .read(futures::stream::iter(tasks.into_iter().map(Ok)).boxed())?
        .stream();
    let mut rows = 0u64;
    while let Some(batch) = stream.try_next().await? {
        let n = batch.num_rows() as u64;
        if n == 0 {
            continue;
        }
        writer.write_batch(&batch).await?;
        rows += n;
    }
    Ok(rows)
}

fn sort_by_key(batch: &RecordBatch) -> Result<RecordBatch> {
    let idx = arrow_ord::sort::sort_to_indices(batch.column(0), None, None).map_err(ext("sort index batch"))?;
    arrow_select::take::take_record_batch(batch, &idx).map_err(ext("sort index batch"))
}

/// Make `table` format v3 before an index snapshot is written.
///
/// Memory, Glue, HMS, and SQL catalogs honor `TableCreation::format_version`. The REST
/// create body in `iceberg-catalog-rest` 0.11 does not, so those catalogs return their
/// default (usually v2). Upgrade then, including an index that was created earlier as v2.
/// A v3 table is returned unchanged, so a retried upgrade is not committed again.
pub(crate) async fn ensure_index_v3(catalog: &dyn Catalog, table: Table) -> Result<Table> {
    if table.metadata().format_version() == INDEX_FORMAT_VERSION {
        return Ok(table);
    }
    let tx = Transaction::new(&table);
    let tx = tx.upgrade_table_version().set_format_version(INDEX_FORMAT_VERSION).apply(tx)?;
    tx.commit(catalog).await
}

async fn commit_append(catalog: &dyn Catalog, table: &Table, files: Vec<DataFile>) -> Result<Table> {
    let tx = Transaction::new(table);
    let tx = tx.fast_append().add_data_files(files).apply(tx)?;
    tx.commit(catalog).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_budget_splits_across_writers() {
        assert_eq!(index_write_budget(1), INDEX_WRITE_BUFFER_BYTES);
        assert_eq!(index_write_budget(3), INDEX_WRITE_BUFFER_BYTES / 3);
        assert_eq!(index_write_budget(0), INDEX_WRITE_BUFFER_BYTES);
        assert!(index_write_budget(3) < INDEX_BUCKET_FLUSH_BYTES * DEFAULT_BUCKETS as usize);
    }
}
