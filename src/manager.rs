//! Index lifecycle: create, refresh (incremental LSM append), rebuild, drop.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::SchemaRef as ArrowSchemaRef;
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::{ArrowReaderBuilder, RecordBatchPartitionSplitter, schema_to_arrow_schema};
use iceberg::metadata_columns::{RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS};
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataFile, DataFileFormat, Schema};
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
use crate::error::{ext, invalid};
use crate::registry::{self, DEFINITION_VERSION, IndexDefinition};
use crate::schema::{self, COL_FILE, COL_KEY, COL_POS, COL_SEQ};

/// Marker properties on index tables.
pub const PROP_BASE_TABLE: &str = "ext.index.base-table";
pub const PROP_INDEX_NAME: &str = "ext.index.name";

/// Default number of buckets of an index table.
pub const DEFAULT_BUCKETS: u32 = 16;

/// Options for [`IndexManager::create_index`].
#[derive(Debug, Clone)]
pub struct CreateIndexOptions {
    pub buckets: u32,
}

impl Default for CreateIndexOptions {
    fn default() -> Self {
        Self { buckets: DEFAULT_BUCKETS }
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

        let mut def = IndexDefinition {
            version: DEFINITION_VERSION,
            name: name.to_string(),
            column: column.to_string(),
            column_field_id: field.id,
            index_namespace: base.namespace().clone().inner(),
            index_table: format!("{}__idx_{}", base.name(), name),
            buckets: opts.buckets,
            generation: 0,
            synced_snapshot_id: None,
            synced_sequence_number: 0,
        };
        let entries = self.build_generation(&table, &mut def).await?;
        self.save_definition(base, &def).await?;
        let _ = entries;
        Ok(def)
    }

    /// Bring the index up to the base table's current snapshot.
    pub async fn refresh_index(&self, base: &TableIdent, name: &str) -> Result<RefreshOutcome> {
        let table = self.catalog.load_table(base).await?;
        let mut def = self.definition(&table, name)?;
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
        let index_table = self.catalog.load_table(&def.index_ident()?).await?;
        let (data_files, entries) = write_index_entries(&table, &index_table, &def, tasks).await?;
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

    fn definition(&self, table: &Table, name: &str) -> Result<IndexDefinition> {
        registry::get_index(table.metadata(), name)?.ok_or_else(|| invalid(format!("index {name} not found on {}", table.identifier())))
    }

    async fn rebuild(&self, table: &Table, old: IndexDefinition) -> Result<RefreshOutcome> {
        let mut def = old.clone();
        def.generation += 1;
        def.index_table = format!("{}__idx_{}_g{}", table.identifier().name(), def.name, def.generation);
        let entries = self.build_generation(table, &mut def).await?;
        self.save_definition(table.identifier(), &def).await?;
        let old_ident = old.index_ident()?;
        if self.catalog.table_exists(&old_ident).await? {
            self.catalog.drop_table(&old_ident).await?;
        }
        Ok(RefreshOutcome::Rebuilt { entries })
    }

    /// Create the index table named in `def` and fill it from `table`'s current snapshot.
    async fn build_generation(&self, table: &Table, def: &mut IndexDefinition) -> Result<u64> {
        let key_type = table
            .metadata()
            .current_schema()
            .field_by_id(def.column_field_id)
            .ok_or_else(|| invalid(format!("indexed column {} was dropped", def.column)))?
            .field_type
            .as_ref()
            .clone();
        let idx_schema = schema::index_schema(&key_type)?;
        let creation = TableCreation::builder()
            .name(def.index_table.clone())
            .schema(idx_schema.clone())
            .partition_spec(schema::index_partition_spec(def.buckets)?)
            .sort_order(schema::index_sort_order(&idx_schema)?)
            .properties([
                (PROP_BASE_TABLE.to_string(), table.identifier().to_string()),
                (PROP_INDEX_NAME.to_string(), def.name.clone()),
            ])
            .build();
        let ident = def.index_ident()?;
        self.drop_orphan(table, def, &ident).await?;
        let index_table = self.catalog.create_table(ident.namespace(), creation).await?;

        let Some(current) = table.metadata().current_snapshot().cloned() else {
            return Ok(0);
        };
        let tasks = plan_index_source(table, def, current.snapshot_id()).await?;
        let (files, entries) = write_index_entries(table, &index_table, def, tasks).await?;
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

async fn plan_index_source(table: &Table, def: &IndexDefinition, snapshot_id: i64) -> Result<Vec<FileScanTask>> {
    table
        .scan()
        .snapshot_id(snapshot_id)
        .select([def.column.as_str(), RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS])
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await
}

/// Scan `tasks` of the base table and write `(key, file, pos, seq)` rows into the index table.
async fn write_index_entries(base: &Table, index_table: &Table, def: &IndexDefinition, tasks: Vec<FileScanTask>) -> Result<(Vec<DataFile>, u64)> {
    if tasks.is_empty() {
        return Ok((vec![], 0));
    }
    let seq_by_file: HashMap<String, i64> = tasks
        .iter()
        .map(|t| (t.data_file_path().to_string(), t.data_sequence_number().unwrap_or(0)))
        .collect();
    let mut writer = IndexEntryWriter::new(index_table)?;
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
        writer.write(key, Arc::new(files), pos, Arc::new(seq)).await?;
    }
    writer.close().await
}

/// Writes `(index_key, file_path, pos, data_sequence_number)` rows into an index table:
/// each batch is sorted by key and split by bucket partition.
pub(crate) struct IndexEntryWriter {
    idx_arrow: ArrowSchemaRef,
    splitter: RecordBatchPartitionSplitter,
    writer: FanoutWriter<DataFileWriterBuilder<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>>,
    entries: u64,
}

impl IndexEntryWriter {
    pub(crate) fn new(index_table: &Table) -> Result<Self> {
        let idx_schema: Arc<Schema> = index_table.metadata().current_schema().clone();
        let idx_arrow: ArrowSchemaRef = Arc::new(schema_to_arrow_schema(&idx_schema)?);
        let spec = index_table.metadata().default_partition_spec().clone();
        let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(idx_schema.clone(), spec)?;
        let props = WriterProperties::builder().build();
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(props, idx_schema.clone()),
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
        })
    }

    pub(crate) async fn write(&mut self, key: &ArrayRef, files: ArrayRef, pos: ArrayRef, seq: ArrayRef) -> Result<()> {
        let key_type = self.idx_arrow.field(0).data_type();
        let key: ArrayRef = if key.data_type() == key_type {
            key.clone()
        } else {
            arrow_cast::cast(key, key_type).map_err(ext("cast index key"))?
        };
        let out = RecordBatch::try_new(self.idx_arrow.clone(), vec![key, files, pos, seq]).map_err(ext("build index batch"))?;
        let out = sort_by_key(&conform(&out, &self.idx_arrow)?)?;
        self.entries += out.num_rows() as u64;
        for (pk, part) in self.splitter.split(&out)? {
            self.writer.write(pk, part).await?;
        }
        Ok(())
    }

    pub(crate) async fn close(self) -> Result<(Vec<DataFile>, u64)> {
        debug_assert!([COL_KEY, COL_FILE, COL_POS, COL_SEQ].len() == 4);
        Ok((self.writer.close().await?, self.entries))
    }
}

fn sort_by_key(batch: &RecordBatch) -> Result<RecordBatch> {
    let idx = arrow_ord::sort::sort_to_indices(batch.column(0), None, None).map_err(ext("sort index batch"))?;
    arrow_select::take::take_record_batch(batch, &idx).map_err(ext("sort index batch"))
}

async fn commit_append(catalog: &dyn Catalog, table: &Table, files: Vec<DataFile>) -> Result<Table> {
    let tx = Transaction::new(table);
    let tx = tx.fast_append().add_data_files(files).apply(tx)?;
    tx.commit(catalog).await
}
