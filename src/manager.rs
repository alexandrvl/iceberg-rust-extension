//! Index lifecycle: create, refresh (incremental LSM append), rebuild, drop.

use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::sync::Arc;

use tokio::sync::Semaphore;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{Field, SchemaRef as ArrowSchemaRef};
use async_trait::async_trait;
use futures::stream::FuturesUnordered;
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::{ArrowReaderBuilder, RecordBatchPartitionSplitter, schema_to_arrow_schema};
use iceberg::io::FileIO;
use iceberg::metadata_columns::{RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS};
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataFile, DataFileFormat, FormatVersion, PartitionKey, Schema, Struct, TableProperties};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::partitioning::PartitioningWriter;
use iceberg::writer::partitioning::fanout_writer::FanoutWriter;
use iceberg::{Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, Runtime, TableCommit, TableCreation, TableIdent};
use parquet::file::properties::WriterProperties;

use crate::arrow_util::{
    PROP_PARQUET_COMPRESSION_CODEC, PROP_PARQUET_COMPRESSION_LEVEL, PROP_PARQUET_DICT_SIZE_BYTES, PROP_PARQUET_PAGE_ROW_LIMIT, PROP_PARQUET_PAGE_SIZE_BYTES,
    PROP_PARQUET_ROW_GROUP_ROW_LIMIT, PROP_PARQUET_ROW_GROUP_SIZE_BYTES, conform, parse_property_usize, to_string_array, writer_properties_builder_for_table,
};
use crate::commit::is_conflict;
use crate::error::{ext, invalid, unexpected};
use crate::registry::{
    self, DEFINITION_VERSION, DEFINITION_VERSION_COVERING, IncludedColumn, IndexDefinition, IndexOrigin, IndexUse, PartitionSource, PartitionStrategy,
};
use crate::schema::{self, COL_FILE, COL_KEY, COL_POS, COL_SEQ};

/// Marker properties on index tables.
pub const PROP_BASE_TABLE: &str = "ext.index.base-table";
pub const PROP_INDEX_NAME: &str = "ext.index.name";

/// Index-table property naming the base snapshot the latest refresh append covered.
/// Set in the same transaction as that append. Later index commits do not clear it.
pub const COVERED_SNAPSHOT_PROP: &str = "ext.index.covered-snapshot-id";

/// Attempts for a refresh whose index append or registry update lost a commit race.
const REFRESH_ATTEMPTS: u32 = 5;

/// Index tables are always format v3. The base table's format version is not copied.
const INDEX_FORMAT_VERSION: FormatVersion = FormatVersion::V3;

/// Default number of buckets of an index table.
pub const DEFAULT_BUCKETS: u32 = 16;

/// Buffered Arrow bytes per index bucket before that bucket is sorted and flushed.
pub const INDEX_BUCKET_FLUSH_BYTES: usize = 4 << 20;

/// Shared Arrow buffer budget for every [`IndexEntryWriter`] open at once on a multi-index write.
/// Split across writers so three indexes buffer ~21 MiB each instead of 64 MiB each.
pub const INDEX_WRITE_BUFFER_BYTES: usize = 64 << 20;

/// Parquet slots in flight for one index write. The server setting `index_ring_depth`
/// overrides this. Each slot is one bucket file: opened, uploaded, then dropped.
pub const DEFAULT_INDEX_RING_DEPTH: usize = 4;

/// Upper bound for [`DEFAULT_INDEX_RING_DEPTH`] and `server.index_ring_depth`.
/// A slot holds one bucket's Parquet buffers, so this stays far below one writer per bucket.
pub const MAX_INDEX_RING_DEPTH: usize = 32;

/// `depth` clamped to `1..=MAX_INDEX_RING_DEPTH`.
pub(crate) fn clamp_index_ring_depth(depth: usize) -> usize {
    depth.clamp(1, MAX_INDEX_RING_DEPTH)
}

/// Per-writer share of [`INDEX_WRITE_BUFFER_BYTES`].
pub(crate) fn index_write_budget(writers: usize) -> usize {
    (INDEX_WRITE_BUFFER_BYTES / writers.max(1)).max(1)
}

/// Rewrite a bucket once it already has more data files than this.
/// Background compaction uses the same bound and still drops dead entries.
/// A bucket with this many files or fewer is not rewritten.
pub const INDEX_BUCKET_FILE_LIMIT: usize = 8;

/// Default Parquet data page size for index tables (64 KiB).
pub const DEFAULT_INDEX_PAGE_SIZE_BYTES: usize = 64 * 1024;
/// Default Parquet data page row limit for index tables (1,000 rows).
pub const DEFAULT_INDEX_PAGE_ROW_LIMIT: usize = 1000;
/// Default Parquet row group size in bytes for index tables (8 MiB).
pub const DEFAULT_INDEX_ROW_GROUP_SIZE_BYTES: usize = 8 * 1024 * 1024;

/// Options for [`IndexManager::create_index`].
#[derive(Debug, Clone)]
pub struct CreateIndexOptions {
    pub buckets: u32,
    /// Top-level primitive columns stored beside the key. Empty keeps definition version 1.
    pub included: Vec<String>,
    /// Target Parquet data page size in bytes. Default [`DEFAULT_INDEX_PAGE_SIZE_BYTES`].
    pub page_size_bytes: Option<usize>,
    /// Target Parquet data page row limit. Default [`DEFAULT_INDEX_PAGE_ROW_LIMIT`].
    pub page_row_limit: Option<usize>,
    /// Target Parquet row group size in bytes. Default [`DEFAULT_INDEX_ROW_GROUP_SIZE_BYTES`].
    pub row_group_size_bytes: Option<usize>,
    /// Optional limit on the number of rows per row group.
    pub row_group_row_limit: Option<usize>,
    #[doc(hidden)]
    pub page_index: bool,
    #[doc(hidden)]
    pub flush_bytes: usize,
    #[doc(hidden)]
    pub max_row_group_rows: Option<usize>,
    /// Planner/writer mode of the new definition. Default [`IndexUse::Active`].
    pub use_state: IndexUse,
    /// Who created the index. Default [`IndexOrigin::User`] (never auto-disabled).
    pub origin: IndexOrigin,
    /// [`PartitionStrategy::Global`] unless the caller opts into [`PartitionStrategy::Aligned`].
    pub strategy: crate::registry::PartitionStrategy,
}

impl Default for CreateIndexOptions {
    fn default() -> Self {
        Self {
            buckets: DEFAULT_BUCKETS,
            included: Vec::new(),
            page_size_bytes: None,
            page_row_limit: None,
            row_group_size_bytes: None,
            row_group_row_limit: None,
            page_index: true,
            flush_bytes: INDEX_BUCKET_FLUSH_BYTES,
            max_row_group_rows: None,
            use_state: IndexUse::Active,
            origin: IndexOrigin::User,
            strategy: crate::registry::PartitionStrategy::Global,
        }
    }
}

impl CreateIndexOptions {
    pub fn with_included(mut self, columns: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.included = columns.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_page_size_bytes(mut self, bytes: usize) -> Self {
        self.page_size_bytes = Some(bytes);
        self
    }

    pub fn with_page_row_limit(mut self, limit: usize) -> Self {
        self.page_row_limit = Some(limit);
        self
    }

    pub fn with_row_group_size_bytes(mut self, bytes: usize) -> Self {
        self.row_group_size_bytes = Some(bytes);
        self
    }

    pub fn with_row_group_row_limit(mut self, limit: usize) -> Self {
        self.row_group_row_limit = Some(limit);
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
    ring_depth: usize,
}

impl IndexManager {
    /// Manager for indexes of tables in `catalog`.
    pub fn new(catalog: Arc<dyn Catalog>) -> Self {
        Self {
            catalog,
            ring_depth: DEFAULT_INDEX_RING_DEPTH,
        }
    }

    /// How many index Parquet uploads may run at once while this manager builds or refreshes.
    /// Values outside `1..=MAX_INDEX_RING_DEPTH` are clamped.
    pub fn with_index_ring_depth(mut self, depth: usize) -> Self {
        self.ring_depth = clamp_index_ring_depth(depth);
        self
    }

    /// Catalog this manager reads and writes.
    pub fn catalog(&self) -> &Arc<dyn Catalog> {
        &self.catalog
    }

    /// Create index `name` on `column` of `base` and build it from the current snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error when the name or options are invalid, the column cannot be indexed,
    /// the index already exists, or the catalog cannot load or commit the tables.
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
        let (partition_sources, partition_spec_ids) = aligned_layout(&table, field.id, &included, opts.strategy).await?;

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
            strategy: opts.strategy,
            partition_sources,
            partition_spec_ids,
        };
        let entries = self.build_generation(&table, &mut def, &opts).await?;
        self.save_definition(base, &def).await?;
        let _ = entries;
        Ok(def)
    }

    /// Bring the index up to the base table's current snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error when the index is missing, a catalog read or commit fails, or
    /// conflict retries are exhausted.
    pub async fn refresh_index(&self, base: &TableIdent, name: &str) -> Result<RefreshOutcome> {
        let outcomes = self.refresh_some(base, Some(name)).await?;
        outcomes
            .into_iter()
            .find(|(n, _)| n == name)
            .map(|(_, outcome)| outcome)
            .ok_or_else(|| invalid(format!("index {name} not found on {base}")))
    }

    /// Refresh every maintained index and write their registry entries in one base commit.
    /// Disabled indexes are skipped. Shadow indexes are refreshed and stay off the planner.
    /// A rebuild, when the synced snapshot is no longer an ancestor, stays one index at a time.
    ///
    /// # Errors
    ///
    /// Returns an error when a catalog read or commit fails, or conflict retries are exhausted.
    pub async fn refresh_indexes(&self, base: &TableIdent) -> Result<Vec<(String, RefreshOutcome)>> {
        self.refresh_some(base, None).await
    }

    async fn refresh_some(&self, base: &TableIdent, only: Option<&str>) -> Result<Vec<(String, RefreshOutcome)>> {
        let mut last = None;
        for attempt in 0..REFRESH_ATTEMPTS {
            match self.refresh_attempt(base, only).await {
                Ok(outcomes) => return Ok(outcomes),
                Err(e) if is_conflict(&e) && attempt + 1 < REFRESH_ATTEMPTS => last = Some(e),
                Err(e) => return Err(e),
            }
        }
        Err(last.unwrap_or_else(|| unexpected("refresh exhausted retries")))
    }

    async fn refresh_attempt(&self, base: &TableIdent, only: Option<&str>) -> Result<Vec<(String, RefreshOutcome)>> {
        let table = self.catalog.load_table(base).await?;
        if let Some(name) = only {
            let _ = self.definition(&table, name)?;
        }
        let mut defs: Vec<IndexDefinition> = registry::list_indexes(table.metadata())?.into_values().collect();
        if let Some(name) = only {
            defs.retain(|d| d.name == name);
        }
        let Some(initial) = table.metadata().current_snapshot().cloned() else {
            return Ok(defs.into_iter().map(|d| (d.name, RefreshOutcome::UpToDate)).collect());
        };

        let mut outcomes = Vec::new();
        let mut incremental = Vec::new();
        for def in defs {
            if !def.is_maintained() {
                if only.is_some() {
                    outcomes.push((def.name, RefreshOutcome::UpToDate));
                }
                continue;
            }
            if !synced_is_ancestor(&table, &def, initial.snapshot_id()) {
                let name = def.name.clone();
                let outcome = self.rebuild(&table, def).await?;
                outcomes.push((name, outcome));
                continue;
            }
            incremental.push(def);
        }

        // A rebuild commits the registry on its own and moves the base snapshot.
        let table = if outcomes.iter().any(|(_, o)| matches!(o, RefreshOutcome::Rebuilt { .. })) {
            self.catalog.load_table(base).await?
        } else {
            table
        };
        let Some(current) = table.metadata().current_snapshot().cloned() else {
            return Ok(outcomes);
        };
        let target = current.snapshot_id();
        for def in &incremental {
            aligned_spec_current(&table, def).await?;
        }

        let mut to_save = Vec::new();
        for mut def in incremental {
            if def.synced_snapshot_id.is_some_and(|stored| snapshot_covers(&table, stored, target)) {
                outcomes.push((def.name.clone(), RefreshOutcome::UpToDate));
                continue;
            }
            let appended = self.append_covered(&table, &def, target).await?;
            def.synced_snapshot_id = Some(target);
            def.synced_sequence_number = current.sequence_number();
            to_save.push(def.clone());
            outcomes.push((
                def.name,
                RefreshOutcome::Incremental {
                    files: appended.files,
                    entries: appended.entries,
                },
            ));
        }
        self.save_definitions_at(base, target, &to_save).await?;
        Ok(outcomes)
    }

    /// Append uncovered files, or skip when [`COVERED_SNAPSHOT_PROP`] already covers `target`.
    /// When a previous attempt already covered an intermediate ancestor `prev` between
    /// `def.synced_snapshot_id` and `target`, only the delta after `prev` is scanned and appended.
    /// One index at a time: the next index is not planned until this writer has closed.
    async fn append_covered(&self, base: &Table, def: &IndexDefinition, target: i64) -> Result<Appended> {
        let ident = def.index_ident()?;
        let index_table = ensure_index_v3(self.catalog.as_ref(), self.catalog.load_table(&ident).await?).await?;
        let marked = covered_snapshot_id(&index_table);
        if marked.is_some_and(|prev| snapshot_covers(base, prev, target)) {
            return Ok(Appended { files: 0, entries: 0 });
        }
        let base_covered = match marked {
            Some(prev) if snapshot_covers(base, target, prev) && def.synced_snapshot_id.is_none_or(|synced| snapshot_covers(base, prev, synced)) => Some(prev),
            _ => def.synced_snapshot_id,
        };
        let covered = match base_covered {
            Some(snap) => covered_files_at(base, snap).await?,
            None => HashSet::new(),
        };
        let tasks: Vec<FileScanTask> = plan_index_source(base, def, target)
            .await?
            .into_iter()
            .filter(|t| !covered.contains(t.data_file_path()))
            .collect();
        let files = tasks.len();
        let (data_files, entries) = write_index_entries(base, &index_table, def, tasks, &CreateIndexOptions::default(), self.ring_depth).await?;
        match commit_covered(self.catalog.clone(), &index_table, data_files, target).await {
            Ok(_) => Ok(Appended { files, entries }),
            Err(e) if is_conflict(&e) => {
                let reloaded = self.catalog.load_table(&ident).await?;
                if covered_snapshot_id(&reloaded).is_some_and(|c| snapshot_covers(base, c, target)) {
                    Ok(Appended { files: 0, entries: 0 })
                } else {
                    Err(e)
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Drop the index table and its definition.
    ///
    /// # Errors
    ///
    /// Returns an error when the index is missing or a catalog read, commit, or drop fails.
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
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded or a stored definition is invalid.
    pub async fn list_indexes(&self, base: &TableIdent) -> Result<Vec<IndexDefinition>> {
        let table = self.catalog.load_table(base).await?;
        Ok(registry::list_indexes(table.metadata())?.into_values().collect())
    }

    /// Property-only update of [`IndexDefinition::use_state`]. Does not rewrite the index table.
    ///
    /// # Errors
    ///
    /// Returns an error when the index is missing or the catalog cannot load or commit the table.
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
        let mut opts = CreateIndexOptions::default();
        let old_ident = old.index_ident()?;
        if let Ok(old_table) = self.catalog.load_table(&old_ident).await {
            let old_props = old_table.metadata().properties();
            opts.page_size_bytes = parse_property_usize(old_props, PROP_PARQUET_PAGE_SIZE_BYTES);
            opts.page_row_limit = parse_property_usize(old_props, PROP_PARQUET_PAGE_ROW_LIMIT);
            opts.row_group_size_bytes = parse_property_usize(old_props, PROP_PARQUET_ROW_GROUP_SIZE_BYTES);
            opts.row_group_row_limit = parse_property_usize(old_props, PROP_PARQUET_ROW_GROUP_ROW_LIMIT);
        }
        let entries = self.build_generation(table, &mut def, &opts).await?;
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
        let extras = schema::extra_partition_sources(def)
            .into_iter()
            .map(|src| {
                let field = base_schema
                    .field_by_id(src.field_id)
                    .ok_or_else(|| invalid(format!("partition source {} was dropped", src.name)))?;
                Ok((src.index_field_id, src.name.clone(), field.field_type.as_ref().clone(), field.required))
            })
            .collect::<Result<Vec<_>>>()?;
        let idx_schema = schema::index_schema_with_extras(&key_type, &included, &extras)?;
        let mut properties = vec![
            (PROP_BASE_TABLE.to_string(), table.identifier().to_string()),
            (PROP_INDEX_NAME.to_string(), def.name.clone()),
            (
                PROP_PARQUET_PAGE_SIZE_BYTES.to_string(),
                opts.page_size_bytes.unwrap_or(DEFAULT_INDEX_PAGE_SIZE_BYTES).to_string(),
            ),
            (
                PROP_PARQUET_PAGE_ROW_LIMIT.to_string(),
                opts.page_row_limit.unwrap_or(DEFAULT_INDEX_PAGE_ROW_LIMIT).to_string(),
            ),
            (
                PROP_PARQUET_ROW_GROUP_SIZE_BYTES.to_string(),
                opts.row_group_size_bytes.unwrap_or(DEFAULT_INDEX_ROW_GROUP_SIZE_BYTES).to_string(),
            ),
        ];
        if let Some(rows) = opts.row_group_row_limit.or(opts.max_row_group_rows) {
            properties.push((PROP_PARQUET_ROW_GROUP_ROW_LIMIT.to_string(), rows.to_string()));
        }
        let base_props = table.metadata().properties();
        if let Some(codec) = base_props.get(PROP_PARQUET_COMPRESSION_CODEC) {
            properties.push((PROP_PARQUET_COMPRESSION_CODEC.to_string(), codec.clone()));
            if let Some(level) = base_props.get(PROP_PARQUET_COMPRESSION_LEVEL) {
                properties.push((PROP_PARQUET_COMPRESSION_LEVEL.to_string(), level.clone()));
            }
        } else {
            properties.push((PROP_PARQUET_COMPRESSION_CODEC.to_string(), "zstd".to_string()));
        }
        if let Some(dict) = base_props.get(PROP_PARQUET_DICT_SIZE_BYTES) {
            properties.push((PROP_PARQUET_DICT_SIZE_BYTES.to_string(), dict.clone()));
        }
        let creation = TableCreation::builder()
            .name(def.index_table.clone())
            .schema(idx_schema.clone())
            .partition_spec(schema::index_partition_spec_with(def.buckets, &def.partition_sources)?)
            .sort_order(schema::index_sort_order(&idx_schema)?)
            .format_version(INDEX_FORMAT_VERSION)
            .properties(properties)
            .build();
        let ident = def.index_ident()?;
        self.drop_orphan(table, def, &ident).await?;
        let index_table = ensure_index_v3(self.catalog.as_ref(), self.catalog.create_table(ident.namespace(), creation).await?).await?;

        let Some(current) = table.metadata().current_snapshot().cloned() else {
            return Ok(0);
        };
        let tasks = plan_index_source(table, def, current.snapshot_id()).await?;
        let (files, entries) = write_index_entries(table, &index_table, def, tasks, opts, self.ring_depth).await?;
        commit_covered(Arc::clone(&self.catalog), &index_table, files, current.snapshot_id()).await?;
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

    /// One base commit for every definition that would not move `synced_snapshot_id` backwards.
    /// The commit conflicts when the base snapshot is no longer `planned`.
    async fn save_definitions_at(&self, base: &TableIdent, planned: i64, defs: &[IndexDefinition]) -> Result<()> {
        if defs.is_empty() {
            return Ok(());
        }
        let table = self.catalog.load_table(base).await?;
        if table.metadata().current_snapshot_id() != Some(planned) {
            return Err(Error::new(ErrorKind::CatalogCommitConflicts, format!("table {base} snapshot moved")).with_retryable(true));
        }
        let view = commit_once_view(&table)?;
        let tx = Transaction::new(&view);
        let mut action = tx.update_table_properties();
        let mut sets = 0usize;
        for def in defs {
            if let Some(stored) = registry::get_index(table.metadata(), &def.name)?
                && let (Some(old), Some(new_id)) = (stored.synced_snapshot_id, def.synced_snapshot_id)
                && old != new_id
                && snapshot_covers(&table, old, new_id)
            {
                continue;
            }
            action = action.set(def.property_key(), def.to_property_value()?);
            sets += 1;
        }
        if sets == 0 {
            return Ok(());
        }
        let tx = action.apply(tx)?;
        let guard = CommitGuard {
            inner: Arc::clone(&self.catalog),
            covered: None,
            snapshot: Some((base.clone(), planned)),
        };
        tx.commit(&guard).await?;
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
    covered_files_at(table, synced).await
}

async fn covered_files_at(table: &Table, snapshot_id: i64) -> Result<HashSet<String>> {
    table
        .scan()
        .snapshot_id(snapshot_id)
        .select_empty()
        .build()?
        .plan_files()
        .await?
        .map_ok(|t| t.data_file_path().to_string())
        .try_collect()
        .await
}

/// Partition sources and the spec ids an aligned index is allowed to see.
/// A global index records neither. Called before the index table is created.
async fn aligned_layout(
    table: &Table,
    key_field_id: i32,
    included: &[IncludedColumn],
    strategy: PartitionStrategy,
) -> Result<(Vec<PartitionSource>, Vec<i32>)> {
    if strategy != PartitionStrategy::Aligned {
        return Ok((Vec::new(), Vec::new()));
    }
    let meta = table.metadata();
    let spec = meta.default_partition_spec();
    if spec.is_unpartitioned() {
        return Err(invalid("aligned index requires a partition spec with fields"));
    }
    let spec_ids: Vec<i32> = {
        let mut ids: Vec<i32> = meta.partition_specs_iter().map(|s| s.spec_id()).collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    };
    if let Some(snapshot) = meta.current_snapshot() {
        let tasks: Vec<FileScanTask> = table
            .scan()
            .snapshot_id(snapshot.snapshot_id())
            .select_empty()
            .build()?
            .plan_files()
            .await?
            .try_collect()
            .await?;
        for task in &tasks {
            let id = task.partition_spec().map(|s| s.spec_id());
            if id != Some(spec.spec_id()) {
                return Err(invalid(format!(
                    "aligned index requires every current data file to use the default partition spec {}",
                    spec.spec_id()
                )));
            }
        }
    }
    let schema = meta.current_schema();
    let mut next = schema::FIELD_INCLUDE_BASE + included.len() as i32;
    let mut sources: Vec<PartitionSource> = Vec::new();
    for field in spec.fields() {
        if field.transform == iceberg::spec::Transform::Void {
            continue;
        }
        let source = schema
            .field_by_id(field.source_id)
            .ok_or_else(|| invalid(format!("partition source {} was dropped", field.source_id)))?;
        let index_field_id = if source.id == key_field_id {
            schema::FIELD_KEY
        } else if let Some((i, _)) = included.iter().enumerate().find(|(_, c)| c.field_id == source.id) {
            schema::included_field_id(i)
        } else if let Some(prev) = sources.iter().find(|s| s.field_id == source.id) {
            prev.index_field_id
        } else {
            let id = next;
            next += 1;
            id
        };
        sources.push(PartitionSource {
            name: source.name.clone(),
            field_id: source.id,
            index_field_id,
            partition_name: field.name.clone(),
            transform: field.transform,
        });
    }
    if sources.is_empty() {
        return Err(invalid("aligned index requires a partition spec with fields"));
    }
    Ok((sources, spec_ids))
}

/// Fail refresh when the base table gained a partition spec, or a current file uses one
/// this index was not created against. The caller has not appended yet.
async fn aligned_spec_current(table: &Table, def: &IndexDefinition) -> Result<()> {
    if def.strategy != PartitionStrategy::Aligned {
        return Ok(());
    }
    let known: HashSet<i32> = def.partition_spec_ids.iter().copied().collect();
    for spec in table.metadata().partition_specs_iter() {
        if !known.contains(&spec.spec_id()) {
            return Err(invalid(format!(
                "partition spec {} is new since index {} was created; rebuild the index",
                spec.spec_id(),
                def.name
            )));
        }
    }
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(());
    };
    let tasks: Vec<FileScanTask> = table
        .scan()
        .snapshot_id(snapshot.snapshot_id())
        .select_empty()
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await?;
    for task in &tasks {
        let Some(id) = task.partition_spec().map(|s| s.spec_id()) else {
            return Err(invalid(format!("a data file has no partition spec; rebuild index {}", def.name)));
        };
        if !known.contains(&id) {
            return Err(invalid(format!(
                "data file uses partition spec {id}, which index {} does not cover; rebuild the index",
                def.name
            )));
        }
    }
    Ok(())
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
    cols.extend(schema::extra_partition_sources(def).into_iter().map(|s| s.name.as_str()));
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
    ring_depth: usize,
) -> Result<(Vec<DataFile>, u64)> {
    if tasks.is_empty() {
        return Ok((vec![], 0));
    }
    let seq_by_file: HashMap<String, i64> = tasks
        .iter()
        .map(|t| (t.data_file_path().to_string(), t.data_sequence_number().unwrap_or(0)))
        .collect();
    let mut writer = IndexEntryWriter::with_options(index_table, opts)?
        .with_ring_depth(ring_depth)
        .with_base_location(base.metadata().location());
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
        let files: StringArray = to_string_array(
            batch
                .column_by_name(RESERVED_COL_NAME_FILE)
                .ok_or_else(|| invalid("file metadata column missing in scan output"))?,
        )?;
        let pos = batch
            .column_by_name(RESERVED_COL_NAME_POS)
            .ok_or_else(|| invalid("pos metadata column missing in scan output"))?
            .clone();
        let seq: Int64Array = files
            .iter()
            .map(|f| f.and_then(|f| seq_by_file.get(f).copied()).unwrap_or(0))
            .collect::<Vec<_>>()
            .into();
        let mut includes: Vec<ArrayRef> = def
            .included
            .iter()
            .map(|c| {
                batch
                    .column_by_name(&c.name)
                    .cloned()
                    .ok_or_else(|| invalid(format!("included column {} missing in scan output", c.name)))
            })
            .collect::<Result<_>>()?;
        for src in schema::extra_partition_sources(def) {
            includes.push(
                batch
                    .column_by_name(&src.name)
                    .cloned()
                    .ok_or_else(|| invalid(format!("partition source {} missing in scan output", src.name)))?,
            );
        }
        if includes.is_empty() {
            writer.write(key, Arc::new(files), pos, Arc::new(seq)).await?;
        } else {
            writer.write_with(key, Arc::new(files), pos, Arc::new(seq), &includes).await?;
        }
    }
    writer.close().await
}

/// Index files produced for one table. `entries` counts rows written.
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
/// `flush_gate`, when set, is the shared ring: every index writer on a commit takes a
/// permit from it, so N indexes do not multiply the slot count.
///
/// Up to `ring_depth` Parquet writers stay open, one per bucket. A later flush of a bucket
/// whose writer is still open appends to that file. When every slot is taken, the coldest
/// writer's file is closed and uploaded. A 64-bucket index does not keep 64 writers alive.
/// File names stay unique because the name generator's counter is shared.
pub(crate) struct IndexEntryWriter {
    idx_arrow: ArrowSchemaRef,
    splitter: RecordBatchPartitionSplitter,
    slot: IndexFileSlot,
    open: Vec<OpenSlot>,
    clock: u64,
    inflight: FuturesUnordered<RingJob>,
    files: Vec<DataFile>,
    entries: u64,
    buckets: HashMap<Struct, BucketBuf>,
    flush_bytes: usize,
    max_buffered: usize,
    ring_depth: usize,
    flush_gate: Option<Arc<Semaphore>>,
    /// Base table location. Data-file paths under it are stored relative.
    base_location: Option<String>,
}

type RingJob = tokio::task::JoinHandle<Result<Vec<DataFile>>>;

type IndexBucketWriter = FanoutWriter<DataFileWriterBuilder<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>>;

struct OpenSlot {
    id: Struct,
    writer: IndexBucketWriter,
    touched: u64,
}

/// Parquet writer template cloned into each in-flight ring slot.
#[derive(Clone)]
struct IndexFileSlot {
    schema: Arc<Schema>,
    props: WriterProperties,
    file_io: FileIO,
    location: DefaultLocationGenerator,
    names: DefaultFileNameGenerator,
}

impl IndexFileSlot {
    fn open_writer(&self) -> IndexBucketWriter {
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(self.props.clone(), self.schema.clone()),
            self.file_io.clone(),
            self.location.clone(),
            self.names.clone(),
        );
        FanoutWriter::new(DataFileWriterBuilder::new(rolling))
    }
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
        let mut props = writer_properties_builder_for_table(index_table);
        let table_props = index_table.metadata().properties();
        if table_props.get(PROP_PARQUET_PAGE_SIZE_BYTES).is_none() && opts.page_size_bytes.is_none() {
            props = props.set_data_page_size_limit(DEFAULT_INDEX_PAGE_SIZE_BYTES);
        }
        if table_props.get(PROP_PARQUET_PAGE_ROW_LIMIT).is_none() && opts.page_row_limit.is_none() {
            props = props.set_data_page_row_count_limit(DEFAULT_INDEX_PAGE_ROW_LIMIT);
            props = props.set_write_batch_size(DEFAULT_INDEX_PAGE_ROW_LIMIT.min(1024));
        }
        if table_props.get(PROP_PARQUET_ROW_GROUP_SIZE_BYTES).is_none() && opts.row_group_size_bytes.is_none() {
            props = props.set_max_row_group_bytes(Some(DEFAULT_INDEX_ROW_GROUP_SIZE_BYTES));
        }

        if !opts.page_index {
            props = props.set_statistics_enabled(parquet::file::properties::EnabledStatistics::None);
        }
        if let Some(bytes) = opts.row_group_size_bytes {
            props = props.set_max_row_group_bytes(Some(bytes));
        }
        if let Some(rows) = opts.row_group_row_limit.or(opts.max_row_group_rows) {
            props = props.set_max_row_group_row_count(Some(rows));
        }
        if let Some(bytes) = opts.page_size_bytes {
            props = props.set_data_page_size_limit(bytes);
        }
        if let Some(rows) = opts.page_row_limit {
            props = props.set_data_page_row_count_limit(rows);
            props = props.set_write_batch_size(rows.min(1024));
        }
        let slot = IndexFileSlot {
            schema: idx_schema,
            props: props.build(),
            file_io: index_table.file_io().clone(),
            location: DefaultLocationGenerator::new(index_table.metadata())?,
            names: DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
        };
        Ok(Self {
            idx_arrow,
            splitter,
            slot,
            open: Vec::new(),
            clock: 0,
            inflight: FuturesUnordered::new(),
            files: Vec::new(),
            entries: 0,
            buckets: HashMap::new(),
            flush_bytes: opts.flush_bytes.max(1),
            max_buffered: max_buffered.max(1),
            ring_depth: DEFAULT_INDEX_RING_DEPTH,
            flush_gate,
            base_location: None,
        })
    }

    /// How many bucket files this writer may upload at once. Clamped to `1..=MAX_INDEX_RING_DEPTH`.
    pub(crate) fn with_ring_depth(mut self, depth: usize) -> Self {
        self.ring_depth = clamp_index_ring_depth(depth);
        self
    }

    /// Store `file_path` relative to the base table location when the data file is a child of it.
    pub(crate) fn with_base_location(mut self, location: impl Into<String>) -> Self {
        self.base_location = Some(location.into());
        self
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
        let files = match &self.base_location {
            Some(base) => relativize_file_column(files, base)?,
            None => files,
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
        let Some(buf) = self.buckets.remove(key) else {
            return Ok(());
        };
        // Copied index rows are plain Utf8 / Int64. New rows use a dictionary path and a
        // run-length sequence. Cast each batch before concat so a fold can mix the two.
        // Sort here, one bucket at a time, so `ring_depth` workers do not each hold a sort copy.
        let aligned = buf.batches.iter().map(|batch| conform(batch, &self.idx_arrow)).collect::<Result<Vec<_>>>()?;
        let merged = arrow_select::concat::concat_batches(&aligned[0].schema(), &aligned).map_err(ext("concat index bucket"))?;
        let sorted = sort_by_key(&merged)?;
        let plain = conform(&sorted, &self.idx_arrow)?;
        self.entries += plain.num_rows() as u64;
        self.write_bucket(buf.key, plain).await
    }

    /// Append to this bucket's open writer, or take a ring slot for it. Evicting a slot
    /// starts that file's upload; at most `ring_depth` uploads run beside the open writers.
    async fn write_bucket(&mut self, key: PartitionKey, batch: RecordBatch) -> Result<()> {
        let id = key.data().clone();
        let existing = self.open.iter().position(|slot| slot.id == id);
        if let Some(pos) = existing {
            self.clock += 1;
            self.open[pos].touched = self.clock;
            self.open[pos].writer.write(key, batch).await?;
            return Ok(());
        }
        self.evict_if_full().await?;
        self.clock += 1;
        let touched = self.clock;
        let mut writer = self.slot.open_writer();
        writer.write(key, batch).await?;
        self.open.push(OpenSlot { id, writer, touched });
        Ok(())
    }

    async fn evict_if_full(&mut self) -> Result<()> {
        if self.open.len() < self.ring_depth {
            return Ok(());
        }
        while self.inflight.len() >= self.ring_depth {
            self.reap_one().await?;
        }
        if let Some(slot) = self.take_coldest() {
            self.spawn_close(slot);
        }
        Ok(())
    }

    fn take_coldest(&mut self) -> Option<OpenSlot> {
        let pos = self.open.iter().enumerate().min_by_key(|(_, slot)| slot.touched).map(|(i, _)| i)?;
        Some(self.open.remove(pos))
    }

    fn spawn_close(&mut self, slot: OpenSlot) {
        let gate = self.flush_gate.clone();
        let writer = slot.writer;
        self.inflight.push(tokio::spawn(async move {
            let _permit = if let Some(gate) = gate {
                Some(gate.acquire_owned().await.map_err(|_| unexpected("index flush gate closed"))?)
            } else {
                None
            };
            writer.close().await
        }));
    }

    async fn reap_one(&mut self) -> Result<()> {
        let Some(joined) = self.inflight.next().await else {
            return Ok(());
        };
        self.finish_job(joined)
    }

    async fn drain_inflight(&mut self) -> Result<()> {
        while let Some(joined) = self.inflight.next().await {
            self.finish_job(joined)?;
        }
        Ok(())
    }

    fn abort_inflight(&mut self) {
        for handle in std::mem::take(&mut self.inflight) {
            handle.abort();
        }
    }

    fn finish_job(&mut self, joined: std::result::Result<Result<Vec<DataFile>>, tokio::task::JoinError>) -> Result<()> {
        match joined {
            Ok(Ok(files)) => {
                self.files.extend(files);
                Ok(())
            }
            Ok(Err(e)) => {
                self.abort_inflight();
                Err(e)
            }
            Err(e) => {
                self.abort_inflight();
                Err(unexpected(format!("index ring worker stopped: {e}")))
            }
        }
    }

    pub(crate) async fn close(mut self) -> Result<(Vec<DataFile>, u64)> {
        let keys: Vec<Struct> = self.buckets.keys().cloned().collect();
        for key in keys {
            self.flush_key(&key).await?;
        }
        while let Some(slot) = self.open.pop() {
            while self.inflight.len() >= self.ring_depth {
                self.reap_one().await?;
            }
            self.spawn_close(slot);
        }
        self.drain_inflight().await?;
        Ok((std::mem::take(&mut self.files), self.entries))
    }
}

impl Drop for IndexEntryWriter {
    fn drop(&mut self) {
        self.abort_inflight();
    }
}

fn relativize_file_column(files: ArrayRef, base: &str) -> Result<ArrayRef> {
    if let Some(dict) = files.as_any().downcast_ref::<arrow_array::DictionaryArray<arrow_array::types::Int32Type>>() {
        let values = to_string_array(dict.values())?;
        let rel_values: StringArray = values
            .iter()
            .map(|v| v.map(|s| crate::pointer_path::to_relative_pointer_path(base, s)))
            .collect();
        let rebuilt = arrow_array::DictionaryArray::try_new(dict.keys().clone(), Arc::new(rel_values)).map_err(ext("relativize dictionary path"))?;
        return Ok(Arc::new(rebuilt));
    }
    let values = to_string_array(&files)?;
    let mut last: Option<(&str, String)> = None;
    let mut builder = arrow_array::builder::StringBuilder::with_capacity(values.len(), values.len() * 32);
    for v in values.iter() {
        match v {
            None => builder.append_null(),
            Some(s) => {
                if let Some((prev_in, prev_out)) = &last
                    && *prev_in == s
                {
                    builder.append_value(prev_out);
                } else {
                    let rel = crate::pointer_path::to_relative_pointer_path(base, s);
                    builder.append_value(&rel);
                    last = Some((s, rel));
                }
            }
        }
    }
    Ok(Arc::new(builder.finish()))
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

/// Base snapshot id recorded on the index table, if a refresh commit landed.
pub(crate) fn covered_snapshot_id(index_table: &Table) -> Option<i64> {
    index_table.metadata().properties().get(COVERED_SNAPSHOT_PROP).and_then(|v| v.parse().ok())
}

/// `stored` is `target` or a descendant of it, so writing `target` would move the sync point backwards.
fn snapshot_covers(table: &Table, stored: i64, target: i64) -> bool {
    iceberg::util::snapshot::ancestors_of(&table.metadata_ref(), stored).any(|s| s.snapshot_id() == target)
}

struct Appended {
    files: usize,
    entries: u64,
}

/// Append `files` and set [`COVERED_SNAPSHOT_PROP`] in one index transaction.
/// A commit that finds the property already naming `target` conflicts and writes nothing,
/// so a retry does not append the same pointers again.
/// Iceberg's `Transaction::commit` rebases onto a newer snapshot and retries. This commit
/// uses a one-shot view (`commit.retry.num-retries = 0`) so that conflict reaches the caller.
async fn commit_covered(catalog: Arc<dyn Catalog>, table: &Table, files: Vec<DataFile>, target: i64) -> Result<Table> {
    let view = commit_once_view(table)?;
    let mark = target.to_string();
    let mut summary = HashMap::new();
    summary.insert(COVERED_SNAPSHOT_PROP.to_string(), mark.clone());
    let tx = Transaction::new(&view);
    let tx = if files.is_empty() {
        tx
    } else {
        tx.fast_append().add_data_files(files).set_snapshot_properties(summary).apply(tx)?
    };
    let tx = tx.update_table_properties().set(COVERED_SNAPSHOT_PROP.to_string(), mark).apply(tx)?;
    let guard = CommitGuard {
        inner: catalog,
        covered: Some((table.identifier().clone(), target)),
        snapshot: None,
    };
    tx.commit(&guard).await
}

fn commit_once_view(table: &Table) -> Result<Table> {
    let mut props = table.metadata().properties().clone();
    props.insert(TableProperties::PROPERTY_COMMIT_NUM_RETRIES.to_string(), "0".to_string());
    let built = table
        .metadata()
        .clone()
        .into_builder(table.metadata_location().map(str::to_string))
        .set_properties(props)?
        .build()?;
    let mut builder = Table::builder()
        .identifier(table.identifier().clone())
        .metadata(built.metadata)
        .file_io(table.file_io().clone())
        .runtime(Runtime::current());
    if let Some(location) = table.metadata_location() {
        builder = builder.metadata_location(location);
    }
    builder.build()
}

/// `Catalog` wrapper used by a refresh commit.
///
/// `covered` rejects an index append once that snapshot is already marked, so the loser's
/// retry does not register a second copy of the pointers. `snapshot` rejects a registry
/// update once the base snapshot is no longer the one the refresh planned.
struct CommitGuard {
    inner: Arc<dyn Catalog>,
    covered: Option<(TableIdent, i64)>,
    snapshot: Option<(TableIdent, i64)>,
}

impl Debug for CommitGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommitGuard").finish_non_exhaustive()
    }
}

#[async_trait]
impl Catalog for CommitGuard {
    async fn list_namespaces(&self, parent: Option<&NamespaceIdent>) -> Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(&self, namespace: &NamespaceIdent, properties: HashMap<String, String>) -> Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(&self, namespace: &NamespaceIdent, properties: HashMap<String, String>) -> Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }

    async fn create_table(&self, namespace: &NamespaceIdent, creation: TableCreation) -> Result<Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        self.inner.load_table(table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        self.inner.drop_table(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        self.inner.purge_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table> {
        self.inner.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        let ident = commit.identifier().clone();
        if let Some((id, snap)) = &self.snapshot
            && &ident == id
        {
            let current = self.inner.load_table(id).await?;
            if current.metadata().current_snapshot_id() != Some(*snap) {
                return Err(Error::new(ErrorKind::CatalogCommitConflicts, format!("table {ident} snapshot moved")).with_retryable(true));
            }
        }
        if let Some((id, covered)) = &self.covered
            && &ident == id
        {
            let current = self.inner.load_table(id).await?;
            if covered_snapshot_id(&current) == Some(*covered) {
                return Err(Error::new(ErrorKind::CatalogCommitConflicts, format!("index {ident} already covers snapshot {covered}")).with_retryable(true));
            }
        }
        self.inner.update_table(commit).await
    }
}

/// Distinct data files of the current snapshot that `def` has not synced.
#[cfg(feature = "server")]
pub(crate) async fn uncovered_data_files(table: &Table, def: &IndexDefinition) -> Result<usize> {
    let Some(current) = table.metadata().current_snapshot_id() else {
        return Ok(0);
    };
    if def.synced_snapshot_id == Some(current) {
        return Ok(0);
    }
    let covered = covered_files(table, def).await?;
    let tasks = plan_index_source(table, def, current).await?;
    let mut paths = HashSet::new();
    for task in &tasks {
        if !covered.contains(task.data_file_path()) {
            paths.insert(task.data_file_path().to_string());
        }
    }
    Ok(paths.len())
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

    #[test]
    fn ring_depth_stays_inside_one_and_the_cap() {
        assert_eq!(clamp_index_ring_depth(0), 1);
        assert_eq!(clamp_index_ring_depth(1), 1);
        assert_eq!(clamp_index_ring_depth(DEFAULT_INDEX_RING_DEPTH), DEFAULT_INDEX_RING_DEPTH);
        assert_eq!(clamp_index_ring_depth(MAX_INDEX_RING_DEPTH), MAX_INDEX_RING_DEPTH);
        assert_eq!(clamp_index_ring_depth(MAX_INDEX_RING_DEPTH + 1), MAX_INDEX_RING_DEPTH);
    }

    #[test]
    fn relativize_preserves_dictionary_encoding() {
        let base = "s3://bucket/warehouse/orders";
        let keys = arrow_array::Int32Array::from(vec![0, 0, 0, 0]);
        let vals = Arc::new(StringArray::from(vec!["s3://bucket/warehouse/orders/data/f.parquet"]));
        let dict: ArrayRef = Arc::new(arrow_array::DictionaryArray::try_new(keys, vals).unwrap());
        let out = relativize_file_column(dict, base).unwrap();
        assert!(matches!(out.data_type(), arrow_schema::DataType::Dictionary(_, _)));
        let flat = to_string_array(&out).unwrap();
        assert_eq!(flat.len(), 4);
        for i in 0..4 {
            assert_eq!(flat.value(i), "data/f.parquet");
        }
    }
}
