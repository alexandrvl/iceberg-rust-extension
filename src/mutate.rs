//! Merge-on-read row mutations (DELETE / UPDATE) with index maintenance.
//!
//! A mutation:
//! 1. finds the target rows of the current snapshot with their `(_file, _pos)`: through an
//!    index lookup ([`Selection::Keys`]) or a filtered scan ([`Selection::Predicate`]),
//!    then narrows them with an optional exact [`RowFilter`];
//! 2. writes positional deletes for them (v3: merged deletion vectors, v2: position delete
//!    files, see [`crate::delete_writer`]);
//! 3. UPDATE only: writes the transformed rows as new data files;
//! 4. for every index synced to the current snapshot, appends entries for the new rows to
//!    the index table and advances `synced_snapshot_id` to the new snapshot in the *same*
//!    base-table commit. Over-limit buckets are left for background index compaction so a
//!    commit does not rewrite the index under the write lock. Deleted rows need no index
//!    change: their pointers are filtered by the delete files at lookup time and purged by
//!    index compaction. Indexes that lag behind are left alone; lookups serve the new files
//!    through catch-up. Several indexes on the shared-scan path share a 64 MiB Arrow buffer
//!    budget and one ring of open Parquet writers. The in-memory tap path stays one writer at a
//!    time and drops the tapped rows after the last index.
//!
//! Commit order with a non-atomic committer: index tables first, base table last. If the
//! base commit fails, the index tables only hold pointers into files that never became live,
//! which lookups drop as stale. Append conflicts may be restaged when the new snapshots
//! leave this attempt's files untouched. Keyed merges are planned again from the same
//! batches: a file-disjoint commit can still insert the same primary key. A commit whose
//! state is unknown is not planned again. A schema, default spec, uuid, or primary-key
//! field change since the attempt started fails with `binding_changed`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch};
use futures::{StreamExt, TryStreamExt, future::try_join_all};
use iceberg::arrow::{ArrowFileReader, ArrowReaderBuilder, RecordBatchPartitionSplitter, arrow_primitive_to_literal, schema_to_arrow_schema};
use iceberg::expr::{Predicate, Reference};
use iceberg::io::FileMetadata;
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataContentType, DataFile, DataFileFormat, Datum, Literal, PrimitiveLiteral, PrimitiveType, Type};
use iceberg::table::Table;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::partitioning::PartitioningWriter;
use iceberg::writer::partitioning::fanout_writer::FanoutWriter;
use iceberg::writer::partitioning::unpartitioned_writer::UnpartitionedWriter;
use iceberg::{Catalog, Result, Runtime, TableIdent, TableUpdate};
use parquet::arrow::ProjectionMask;
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use serde::{Deserialize, Serialize};

use crate::arrow_util::{ParquetWriterConfig, conform, field_id, to_string_array};
use crate::commit::{CommitPhase, TableChange, TableCommitter, is_conflict};
use crate::delete_writer::{FileDeletes, write_deletes_cached};
use crate::error::{ext, feature, invalid, unexpected, working_set_too_large};
use crate::manager::{IndexEntryWriter, WrittenIndex, clamp_index_ring_depth, index_write_budget};
use crate::query::{CoveredCache, IndexCombine, IndexProbe, OUT_FILE, OUT_POS, lookup_impl, normalize_file_col, pk_index_has_no_hits};
use crate::rebase::{AttemptErr, CommitSeed, IndexSeed};
use crate::registry::{self, IndexDefinition};
use crate::schema::check_indexable;
use crate::snapshot::{DeleteFileKey, SnapshotBuilder};
use crate::tap::{ClosedTap, DataTap, index_slices};

/// How [`RowMutator::write_rows`] applies a batch of full rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteMode {
    /// Append every row as a new data file.
    Append,
    /// Delete live rows with the same primary key, then append the incoming rows.
    MergeOnRead,
    /// Rewrite data files that contain those keys, without writing a new delete file.
    MergeOnWrite,
}

/// Result of [`RowMutator::write_rows`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WriteOutcome {
    /// Incoming row count. Zero when nothing was committed.
    pub rows: u64,
    /// New base snapshot, if a commit ran.
    pub snapshot_id: Option<i64>,
    /// Index entries written for the new files, summed over every index this commit advanced.
    pub index_entries: u64,
    /// Commit attempts used. Zero when no commit ran. Greater than one after a conflict retry.
    pub attempts: u32,
    /// Microseconds waiting on the per-table write lock. Zero outside the HTTP server.
    pub lock_wait_us: u64,
    /// Microseconds spent producing files and committing, excluding [`Self::lock_wait_us`].
    pub mutate_us: u64,
}

/// Which rows a mutation targets (before the optional [`RowFilter`]).
#[derive(Debug, Clone)]
pub enum Selection {
    /// All rows (no predicate).
    All,
    /// Rows matching an Iceberg predicate (applied exactly by the Iceberg reader).
    Predicate(Predicate),
    /// Rows with `column IN keys`; uses an index on `column` when one is usable.
    Keys { column: String, keys: Vec<Datum> },
}

/// Exact row filter evaluated on candidate rows (table columns; `_file`/`_pos` present too).
pub type RowFilter = Arc<dyn Fn(&RecordBatch) -> Result<BooleanArray> + Send + Sync>;

/// UPDATE transform: receives matched rows with the table's columns and returns the new
/// rows (same row count, table schema).
pub type UpdateFn = Arc<dyn Fn(&RecordBatch) -> Result<RecordBatch> + Send + Sync>;

/// One session `COMMIT`: position-delete committed rows that left the working view,
/// then append the remaining new row images. Built by the Postgres frontend.
#[cfg(feature = "pg")]
#[derive(Debug, Clone, Default)]
pub(crate) struct SessionCommitPlan {
    /// Snapshot the plan was built against. `None` when the table had no snapshot.
    pub snapshot_id: Option<i64>,
    /// Committed `(file, pos)` values that the transaction deleted or replaced.
    pub deletes: BTreeMap<String, BTreeSet<i64>>,
    /// New live rows to append (inserts and updated images).
    pub rows: Vec<RecordBatch>,
}

/// Result of a mutation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MutationOutcome {
    /// Rows deleted (DELETE) or updated (UPDATE).
    pub rows: u64,
    /// New base-table snapshot (`None` when nothing matched).
    pub snapshot_id: Option<i64>,
    /// Index entries appended for rewritten rows, over all indexes.
    pub index_entries: u64,
    /// Commit attempts used (> 1 after conflicts).
    pub attempts: u32,
}

/// Executes MoR DELETE / UPDATE on tables of one catalog.
/// Schema, default spec, table uuid, and primary-key field captured for one write.
/// Retries and restaged commits keep these ids. A later metadata change is `binding_changed`.
#[derive(Clone, Debug)]
pub(crate) struct AdmittedBinding {
    pub uuid: u128,
    pub schema_id: i32,
    pub spec_id: i32,
    pub pk_field_id: Option<i32>,
    pub pk_type: Option<PrimitiveType>,
}

impl AdmittedBinding {
    pub(crate) fn from_metadata(meta: &iceberg::spec::TableMetadata, primary_key: Option<&str>) -> Self {
        let mut binding = Self {
            uuid: meta.uuid().as_u128(),
            schema_id: meta.current_schema_id(),
            spec_id: meta.default_partition_spec_id(),
            pk_field_id: None,
            pk_type: None,
        };
        if let Some(name) = primary_key.filter(|name| !name.is_empty())
            && let Some(field) = meta.current_schema().field_by_name(name)
        {
            binding.pk_field_id = Some(field.id);
            if let Type::Primitive(ty) = field.field_type.as_ref() {
                binding.pk_type = Some(ty.clone());
            }
        }
        binding
    }

    pub(crate) fn matches(&self, meta: &iceberg::spec::TableMetadata, primary_key: Option<&str>) -> Result<()> {
        if meta.uuid().as_u128() != self.uuid {
            return Err(invalid("binding_changed: table uuid changed"));
        }
        if meta.current_schema_id() != self.schema_id || meta.default_partition_spec_id() != self.spec_id {
            return Err(invalid(format!(
                "binding_changed: schema {} spec {} does not match admitted schema {} spec {}",
                meta.current_schema_id(),
                meta.default_partition_spec_id(),
                self.schema_id,
                self.spec_id
            )));
        }
        let Some(pk_id) = self.pk_field_id else {
            return Ok(());
        };
        let Some(name) = primary_key.filter(|name| !name.is_empty()) else {
            return Err(invalid("binding_changed: primary key is required"));
        };
        let Some(field) = meta.current_schema().field_by_name(name) else {
            return Err(invalid(format!("binding_changed: column {name} not found")));
        };
        if field.id != pk_id {
            return Err(invalid(format!(
                "binding_changed: primary key field id {} does not match admitted {pk_id}",
                field.id
            )));
        }
        if let Some(expected) = &self.pk_type {
            match field.field_type.as_ref() {
                Type::Primitive(actual) if actual == expected => {}
                _ => return Err(invalid("binding_changed: primary key type changed")),
            }
        }
        Ok(())
    }
}

/// DELETE, UPDATE, and full-row writes that keep indexes in the same commit.
pub struct RowMutator {
    catalog: Arc<dyn Catalog>,
    committer: Arc<dyn TableCommitter>,
    cache: CoveredCache,
    max_attempts: u32,
    target_file_size: Option<usize>,
    index_ring_depth: usize,
    parquet_configs: HashMap<TableIdent, ParquetWriterConfig>,
    /// One flush's scratch allowance. `None` does not cap writer allocations.
    scratch_bytes: Option<u64>,
}

impl std::fmt::Debug for RowMutator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowMutator")
            .field("committer", &self.committer)
            .field("max_attempts", &self.max_attempts)
            .finish()
    }
}

impl RowMutator {
    /// Mutator that commits through `committer`.
    pub fn new(catalog: Arc<dyn Catalog>, committer: Arc<dyn TableCommitter>) -> Self {
        Self {
            catalog,
            committer,
            cache: CoveredCache::default(),
            max_attempts: 4,
            target_file_size: None,
            index_ring_depth: crate::manager::DEFAULT_INDEX_RING_DEPTH,
            parquet_configs: HashMap::new(),
            scratch_bytes: None,
        }
    }

    /// Committer this mutator uses. The Postgres frontend takes its table guard from here.
    #[cfg(feature = "pg")]
    pub(crate) fn committer(&self) -> &dyn TableCommitter {
        self.committer.as_ref()
    }

    /// Cap deletion-vector reads and merge-on-write decoded rows by this many bytes.
    /// The shared index Arrow budget is subtracted when a maintained index will be written.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(crate) fn with_scratch_bytes(mut self, bytes: u64) -> Self {
        self.scratch_bytes = Some(bytes);
        self
    }

    fn row_scratch(&self, indexes: &BTreeMap<String, IndexDefinition>) -> Result<Option<u64>> {
        let Some(limit) = self.scratch_bytes else {
            return Ok(None);
        };
        if !indexes.values().any(|def| def.is_maintained()) {
            return Ok(Some(limit));
        }
        let index = crate::manager::INDEX_WRITE_BUFFER_BYTES as u64;
        if index > limit {
            return Err(working_set_too_large(format!("index write budget {index} exceeds scratch {limit}")));
        }
        Ok(Some(limit - index))
    }

    /// Index Parquet uploads in flight during a write. Clamped to `1..=MAX_INDEX_RING_DEPTH`.
    /// Writers of one commit share this many slots.
    pub fn with_index_ring_depth(mut self, depth: usize) -> Self {
        self.index_ring_depth = clamp_index_ring_depth(depth);
        self
    }

    /// Override the data-file roll size. `None` uses `write.target-file-size-bytes`,
    /// or 512 MiB when that property is absent. A batch is never split across files.
    pub fn with_target_file_size(mut self, bytes: Option<usize>) -> Self {
        self.target_file_size = bytes;
        self
    }

    /// Configure base table Parquet writer properties for a specific table.
    pub fn with_parquet_config(mut self, ident: TableIdent, config: ParquetWriterConfig) -> Self {
        self.parquet_configs.insert(ident, config);
        self
    }

    /// Configure base table Parquet writer properties for multiple tables.
    pub fn with_parquet_configs(mut self, configs: HashMap<TableIdent, ParquetWriterConfig>) -> Self {
        self.parquet_configs.extend(configs);
        self
    }

    async fn try_rebase(&self, ident: &TableIdent, attempt: &mut u32, rows: u64, seed: Option<Box<CommitSeed>>) -> Result<Option<WriteOutcome>> {
        let Some(mut seed) = seed else {
            return Ok(None);
        };
        seed.rows = rows;
        while *attempt < self.max_attempts {
            let _guard = self.committer.acquire_commit_guard(CommitPhase::Rebase).await?;
            if !crate::rebase::can_rebase(self.catalog.as_ref(), ident, &seed).await? {
                return Ok(None);
            }
            *attempt += 1;
            match crate::rebase::rebase(self.catalog.as_ref(), self.committer.as_ref(), ident, &mut seed).await {
                Ok((snapshot_id, index_entries)) => {
                    return Ok(Some(WriteOutcome {
                        rows,
                        snapshot_id: Some(snapshot_id),
                        index_entries,
                        attempts: *attempt,
                        ..Default::default()
                    }));
                }
                Err(e) if is_conflict(&e) => {
                    if *attempt >= self.max_attempts {
                        return Err(e);
                    }
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(None)
    }

    async fn try_rebase_mutation(&self, ident: &TableIdent, attempt: &mut u32, seed: Option<Box<CommitSeed>>) -> Result<Option<MutationOutcome>> {
        let Some(mut seed) = seed else {
            return Ok(None);
        };
        while *attempt < self.max_attempts {
            let _guard = self.committer.acquire_commit_guard(CommitPhase::Rebase).await?;
            if !crate::rebase::can_rebase(self.catalog.as_ref(), ident, &seed).await? {
                return Ok(None);
            }
            *attempt += 1;
            match crate::rebase::rebase(self.catalog.as_ref(), self.committer.as_ref(), ident, &mut seed).await {
                Ok((snapshot_id, index_entries)) => {
                    return Ok(Some(MutationOutcome {
                        rows: seed.rows,
                        snapshot_id: Some(snapshot_id),
                        index_entries,
                        attempts: *attempt,
                    }));
                }
                Err(e) if is_conflict(&e) => {
                    if *attempt >= self.max_attempts {
                        return Err(e);
                    }
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(None)
    }

    pub fn with_max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = n.max(1);
        self
    }

    pub fn catalog(&self) -> &Arc<dyn Catalog> {
        &self.catalog
    }

    /// Whether a cached index plan for this base table has a bucket with more than `limit`
    /// files. A miss is false and does not read manifests.
    #[cfg(feature = "server")]
    pub(crate) fn cached_index_bucket_over(&self, base_uuid: &str, limit: usize) -> Result<bool> {
        self.cache.cached_index_bucket_over(base_uuid, limit)
    }

    /// DELETE. With a `filter`, rows passed to it carry all table columns; use
    /// [`Self::delete_with_filter_columns`] to read only the columns the filter needs.
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded, the selection is invalid, a filter
    /// fails, or the commit conflicts after retries or leaves the commit state unknown.
    pub async fn delete(&self, ident: &TableIdent, selection: Selection, filter: Option<RowFilter>) -> Result<MutationOutcome> {
        let cols = if filter.is_some() { None } else { Some(vec![]) };
        self.run(ident, &selection, filter.as_ref(), None, cols.as_deref()).await.map_err(|e| e.error)
    }

    /// DELETE reading only `filter_columns` (in table schema order, followed by `_file`,
    /// `_pos`) for the rows passed to `filter`. Nothing but positions is kept in memory.
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded, the selection is invalid, a filter
    /// fails, or the commit conflicts after retries or leaves the commit state unknown.
    pub async fn delete_with_filter_columns(
        &self,
        ident: &TableIdent,
        selection: Selection,
        filter: Option<RowFilter>,
        filter_columns: &[String],
    ) -> Result<MutationOutcome> {
        self.run(ident, &selection, filter.as_ref(), None, Some(filter_columns))
            .await
            .map_err(|e| e.error)
    }

    /// UPDATE matched rows with `transform`. Indexes stay in sync in the same commit.
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded, the selection or transform is invalid,
    /// or the commit conflicts after retries or leaves the commit state unknown.
    pub async fn update(&self, ident: &TableIdent, selection: Selection, filter: Option<RowFilter>, transform: UpdateFn) -> Result<MutationOutcome> {
        self.run(ident, &selection, filter.as_ref(), Some(&transform), None).await.map_err(|e| e.error)
    }

    /// Insert `batches` (table schema). [`WriteMode::Append`] adds them.
    /// [`WriteMode::MergeOnRead`] position-deletes live rows with the same primary key, then
    /// appends every incoming row. [`WriteMode::MergeOnWrite`] rewrites the data files that
    /// hold those keys and appends keys that were not present, without a new delete file.
    ///
    /// Merge modes need one primitive indexed column. An empty batch does not commit.
    /// Append conflicts may be restaged when they are file-disjoint. Keyed conflicts are
    /// planned again from the same batches. An uncertain commit that already landed is not
    /// applied again. The schema and spec are pinned from the first load.
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded, a merge write is missing a primary
    /// key, a batch does not match the table schema, or the commit conflicts after retries
    /// or leaves the commit state unknown.
    pub async fn write_rows(&self, ident: &TableIdent, mode: WriteMode, primary_key: Option<&str>, batches: Vec<RecordBatch>) -> Result<WriteOutcome> {
        self.write_rows_admitted(ident, mode, primary_key, batches, None).await
    }

    /// Apply a planned session buffer as one snapshot. Conflict retry stays with the caller,
    /// which re-plans against the latest `main`. An uncertain commit that already landed is
    /// not applied again (`commit_with_indexes` / `snapshot_landed`).
    #[cfg(feature = "pg")]
    pub(crate) async fn apply_session_plan(&self, ident: &TableIdent, plan: SessionCommitPlan, keyed: bool) -> Result<WriteOutcome> {
        let table = self.catalog.load_table(ident).await?;
        let current = table.metadata().current_snapshot().map(|s| s.snapshot_id());
        if current != plan.snapshot_id {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::CatalogCommitConflicts,
                "commit conflict: session plan snapshot changed",
            ));
        }
        let rows: u64 = plan.rows.iter().map(|b| b.num_rows() as u64).sum();
        if plan.deletes.is_empty() && rows == 0 {
            return Ok(WriteOutcome::default());
        }
        let indexes = registry::list_indexes(table.metadata())?;
        let row_scratch = self.row_scratch(&indexes)?;
        let mut snap = SnapshotBuilder::new(&table);
        snap.mark_keyed(keyed);
        let new_id = snap.snapshot_id();

        if !plan.deletes.is_empty() {
            let Some(current_id) = current else {
                return Err(unexpected("session delete plan needs a current snapshot"));
            };
            let tasks: HashMap<String, FileScanTask> = table
                .scan()
                .snapshot_id(current_id)
                .build()?
                .plan_files()
                .await?
                .map_ok(|t| (t.data_file_path().to_string(), t))
                .try_collect()
                .await?;
            let deletes = plan
                .deletes
                .into_iter()
                .map(|(path, positions)| {
                    let task = tasks
                        .get(&path)
                        .cloned()
                        .ok_or_else(|| unexpected(format!("session delete in {path}, which is not planned as live")))?;
                    Ok(FileDeletes { task, positions })
                })
                .collect::<Result<Vec<_>>>()?;
            let written = write_deletes_cached(&table, deletes, &self.cache.dv, row_scratch).await?;
            snap.add_delete_files(written.added).remove_delete_files(written.removed);
        }

        let parquet_cfg = self.parquet_configs.get(table.identifier());
        let new_files = if rows == 0 {
            Vec::new()
        } else {
            let files = write_data_files_with_config(&table, plan.rows, false, self.target_file_size, parquet_cfg, false).await?;
            crate::sidecar::write_new_files(&table, &files).await?;
            snap.add_data_files(table.metadata().default_partition_spec_id(), files.clone());
            files
        };

        let sync = match current {
            Some(id) => IndexSync::At(id),
            None if !indexes.is_empty() && indexes.values().all(|d| d.synced_snapshot_id.is_none()) => IndexSync::First,
            None => IndexSync::At(i64::MIN),
        };
        let index_entries = commit_seeded(
            self.catalog.as_ref(),
            self.committer.as_ref(),
            &table,
            sync,
            &indexes,
            snap,
            &new_files,
            None,
            self.index_ring_depth,
            None,
        )
        .await
        .map_err(|e| e.error)?;
        Ok(WriteOutcome {
            rows,
            snapshot_id: Some(new_id),
            index_entries,
            ..Default::default()
        })
    }

    /// [`Self::write_rows`] with a binding captured before this call. Retries keep it.
    pub(crate) async fn write_rows_admitted(
        &self,
        ident: &TableIdent,
        mode: WriteMode,
        primary_key: Option<&str>,
        batches: Vec<RecordBatch>,
        admitted: Option<AdmittedBinding>,
    ) -> Result<WriteOutcome> {
        let batches: Vec<RecordBatch> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        let rows = batches.iter().map(|b| b.num_rows() as u64).sum();
        if rows == 0 {
            return Ok(WriteOutcome::default());
        }
        let admitted = match admitted {
            Some(binding) => binding,
            None => {
                let table = self.catalog.load_table(ident).await?;
                AdmittedBinding::from_metadata(table.metadata(), primary_key)
            }
        };
        let keyed = matches!(mode, WriteMode::MergeOnRead | WriteMode::MergeOnWrite);
        let mut attempt = 0;
        loop {
            attempt += 1;
            match self.write_attempt(ident, mode, primary_key, batches.clone(), rows, &admitted).await {
                Ok(mut o) => {
                    o.attempts = attempt;
                    return Ok(o);
                }
                Err(err) if is_conflict(&err.error) && attempt < self.max_attempts => {
                    // A keyed seed is not file-disjoint restaged. Replan the same batches.
                    if !keyed && let Some(out) = self.try_rebase(ident, &mut attempt, rows, err.seed).await? {
                        return Ok(out);
                    }
                    if attempt >= self.max_attempts {
                        return Err(err.error);
                    }
                    continue;
                }
                Err(err) => return Err(err.error),
            }
        }
    }

    async fn write_attempt(
        &self,
        ident: &TableIdent,
        mode: WriteMode,
        primary_key: Option<&str>,
        batches: Vec<RecordBatch>,
        rows: u64,
        admitted: &AdmittedBinding,
    ) -> std::result::Result<WriteOutcome, AttemptErr> {
        let table = self.catalog.load_table(ident).await?;
        admitted.matches(table.metadata(), primary_key)?;
        let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
        let batches = batches.iter().map(|b| conform(b, &arrow)).collect::<Result<Vec<_>>>()?;
        let indexes = registry::list_indexes(table.metadata())?;
        let row_scratch = self.row_scratch(&indexes)?;
        let current = table.metadata().current_snapshot().map(|s| s.snapshot_id());

        let pk = primary_key.filter(|s| !s.is_empty());
        if mode == WriteMode::Append {
            return self.commit_appended(&table, current, &indexes, batches, rows, false).await;
        }
        let pk = pk.ok_or_else(|| invalid("primary_key is required"))?;
        let field = table
            .metadata()
            .current_schema()
            .field_by_name(pk)
            .ok_or_else(|| invalid(format!("column {pk} not found")))?
            .clone();
        let Type::Primitive(_) = field.field_type.as_ref() else {
            return Err(invalid(format!("column {pk} is not a primitive")).into());
        };
        check_indexable(&field.field_type)?;
        let def = registry::find_index_for_column(table.metadata(), pk)?.ok_or_else(|| invalid("index_required"))?;
        let key_type = field.field_type.as_ref();
        let keys = collect_keys(&batches, pk, key_type)?;
        let Some(current_id) = current else {
            return self.commit_appended(&table, None, &indexes, batches, rows, true).await;
        };
        // Synced PK index with no pointers: every key is new. Skip the data-file plan and
        // point-read; the index probe already opened only the buckets those keys hash to.
        if pk_index_has_no_hits(self.catalog.as_ref(), &self.cache, &table, &def, &keys, current_id).await? {
            return self.commit_appended(&table, Some(current_id), &indexes, batches, rows, true).await;
        }

        let selection = Selection::Keys {
            column: pk.to_string(),
            keys: keys.clone(),
        };
        let mut by_file: BTreeMap<String, BTreeSet<i64>> = BTreeMap::new();
        let mut sink = |b: RecordBatch| -> Result<()> {
            let files = to_string_array(b.column_by_name(OUT_FILE).ok_or_else(|| unexpected("_file"))?)?;
            let pos = b
                .column_by_name(OUT_POS)
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>().cloned())
                .ok_or_else(|| unexpected("_pos"))?;
            for i in 0..b.num_rows() {
                by_file.entry(files.value(i).to_string()).or_default().insert(pos.value(i));
            }
            Ok(())
        };
        let matched = self
            .matched_rows(&table, current_id, &selection, &indexes, &[pk.to_string()], row_scratch, &mut sink)
            .await?;
        if by_file.is_empty() {
            return self.commit_appended(&table, Some(current_id), &indexes, batches, rows, true).await;
        }

        match mode {
            WriteMode::Append => unreachable!("append returned above"),
            WriteMode::MergeOnRead => {
                let deletes = by_file
                    .into_iter()
                    .map(|(path, positions)| {
                        let task = matched
                            .get(&path)
                            .cloned()
                            .ok_or_else(|| unexpected(format!("matched row in {path}, which is not planned as live")))?;
                        Ok(FileDeletes { task, positions })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let written = write_deletes_cached(&table, deletes, &self.cache.dv, row_scratch).await?;
                let parquet_cfg = self.parquet_configs.get(table.identifier());
                let new_files = write_data_files_with_config(&table, batches, false, self.target_file_size, parquet_cfg, false).await?;
                crate::sidecar::write_new_files(&table, &new_files).await?;
                let mut snap = SnapshotBuilder::new(&table);
                snap.mark_keyed(true);
                let new_id = snap.snapshot_id();
                snap.add_delete_files(written.added)
                    .remove_delete_files(written.removed)
                    .add_data_files(table.metadata().default_partition_spec_id(), new_files.clone());
                let index_entries = commit_seeded(
                    self.catalog.as_ref(),
                    self.committer.as_ref(),
                    &table,
                    IndexSync::At(current_id),
                    &indexes,
                    snap,
                    &new_files,
                    None,
                    self.index_ring_depth,
                    None,
                )
                .await?;
                Ok(WriteOutcome {
                    rows,
                    snapshot_id: Some(new_id),
                    index_entries,
                    ..Default::default()
                })
            }
            WriteMode::MergeOnWrite => {
                self.merge_on_write(&table, current_id, &indexes, &batches, rows, pk, key_type, &keys, &by_file, row_scratch)
                    .await
            }
        }
    }

    fn decoded_bytes(batch: &RecordBatch) -> u64 {
        batch.get_array_memory_size() as u64
    }

    fn charge_decoded(used: u64, add: u64, limit: Option<u64>) -> Result<u64> {
        let Some(next) = used.checked_add(add) else {
            return Err(working_set_too_large("decoded row size overflow"));
        };
        if let Some(limit) = limit
            && next > limit
        {
            return Err(working_set_too_large(format!("decoded rows {next} exceed scratch {limit}")));
        }
        Ok(next)
    }

    #[allow(clippy::too_many_arguments)]
    async fn merge_on_write(
        &self,
        table: &Table,
        current_id: i64,
        indexes: &BTreeMap<String, IndexDefinition>,
        batches: &[RecordBatch],
        rows: u64,
        pk: &str,
        key_type: &iceberg::spec::Type,
        keys: &[Datum],
        by_file: &BTreeMap<String, BTreeSet<i64>>,
        row_scratch: Option<u64>,
    ) -> std::result::Result<WriteOutcome, AttemptErr> {
        let schema = table.metadata().current_schema();
        let cols: Vec<String> = schema.as_struct().fields().iter().map(|f| f.name.clone()).collect();
        let tasks: Vec<FileScanTask> = table
            .scan()
            .snapshot_id(current_id)
            .select(cols.iter().map(String::as_str))
            .build()?
            .plan_files()
            .await?
            .try_collect()
            .await?;
        let affected: HashSet<&str> = by_file.keys().map(String::as_str).collect();
        if let Some(t) = tasks
            .iter()
            .find(|t| affected.contains(t.data_file_path()) && (t.start() != 0 || t.length() != t.file_size_in_bytes()))
        {
            return Err(feature(format!("merge-on-write needs whole-file scan tasks, got a split of {}", t.data_file_path())).into());
        }
        let mut applies_to: HashMap<DeleteFileKey, HashSet<String>> = HashMap::new();
        for t in &tasks {
            for d in t.deletes() {
                applies_to
                    .entry((d.file_path.clone(), d.referenced_data_file.clone()))
                    .or_default()
                    .insert(t.data_file_path().to_string());
            }
        }
        let mut seen = HashSet::new();
        let mut chosen = Vec::new();
        for t in tasks {
            if affected.contains(t.data_file_path()) && seen.insert(t.data_file_path().to_string()) {
                chosen.push(t);
            }
        }
        let removed_files: Vec<String> = chosen.iter().map(|t| t.data_file_path().to_string()).collect();
        let removed_set: HashSet<&str> = removed_files.iter().map(String::as_str).collect();
        let removed_deletes: HashSet<DeleteFileKey> = chosen
            .iter()
            .flat_map(|t| t.deletes().iter())
            .filter(|d| d.file_type == DataContentType::PositionDeletes)
            .map(|d| (d.file_path.clone(), d.referenced_data_file.clone()))
            .filter(|k| applies_to.get(k).is_some_and(|files| files.iter().all(|f| removed_set.contains(f.as_str()))))
            .collect();

        let arrow = Arc::new(schema_to_arrow_schema(schema)?);
        let mut used = 0u64;
        for batch in batches {
            used = Self::charge_decoded(used, Self::decoded_bytes(batch), row_scratch)?;
        }
        let live = if row_scratch.is_none() {
            // No scratch ceiling: the decoded size is not known before this collect.
            ArrowReaderBuilder::new(table.file_io().clone(), Runtime::current())
                .build()
                .read(futures::stream::iter(chosen.into_iter().map(Ok)).boxed())?
                .stream()
                .try_collect()
                .await?
        } else {
            let mut stream = ArrowReaderBuilder::new(table.file_io().clone(), Runtime::current())
                .build()
                .read(futures::stream::iter(chosen.into_iter().map(Ok)).boxed())?
                .stream();
            let mut live = Vec::new();
            while let Some(batch) = stream.try_next().await? {
                used = Self::charge_decoded(used, Self::decoded_bytes(&batch), row_scratch)?;
                live.push(batch);
            }
            live
        };
        let mut out = Vec::new();
        for b in &live {
            if b.num_rows() == 0 {
                continue;
            }
            let b = conform(b, &arrow)?;
            let kept = drop_matching_keys(&b, pk, key_type, keys)?;
            if kept.num_rows() > 0 {
                out.push(kept);
            }
        }
        out.extend(batches.iter().cloned());
        let parquet_cfg = self.parquet_configs.get(table.identifier());
        let new_files = write_data_files_with_config(table, out, false, self.target_file_size, parquet_cfg, false).await?;
        crate::sidecar::write_new_files(table, &new_files).await?;
        let mut snap = SnapshotBuilder::new(table);
        snap.mark_keyed(true);
        let new_id = snap.snapshot_id();
        snap.remove_data_files(removed_files)
            .remove_delete_files(removed_deletes)
            .add_data_files(table.metadata().default_partition_spec_id(), new_files.clone());
        let index_entries = commit_seeded(
            self.catalog.as_ref(),
            self.committer.as_ref(),
            table,
            IndexSync::At(current_id),
            indexes,
            snap,
            &new_files,
            None,
            self.index_ring_depth,
            None,
        )
        .await?;
        Ok(WriteOutcome {
            rows,
            snapshot_id: Some(new_id),
            index_entries,
            ..Default::default()
        })
    }

    async fn commit_appended(
        &self,
        table: &Table,
        current: Option<i64>,
        indexes: &BTreeMap<String, IndexDefinition>,
        batches: Vec<RecordBatch>,
        rows: u64,
        keyed: bool,
    ) -> std::result::Result<WriteOutcome, AttemptErr> {
        let parquet_cfg = self.parquet_configs.get(table.identifier());
        let mut tap = DataTap::open_with_config(table, self.target_file_size, parquet_cfg)?;
        for batch in batches {
            tap.write(batch).await?;
        }
        let mut closed = tap.close().await?;
        let files = closed.files.clone();
        crate::sidecar::write_new_files(table, &files).await?;
        let mut snap = SnapshotBuilder::new(table);
        snap.mark_keyed(keyed);
        let new_id = snap.snapshot_id();
        snap.add_data_files(table.metadata().default_partition_spec_id(), files.clone());
        // Indexing `synced_snapshot_id == None` is safe only when this commit creates the
        // first snapshot: those indexes cover no earlier files. A later lag stays on catch-up.
        let sync = match current {
            Some(id) => IndexSync::At(id),
            None if !indexes.is_empty() && indexes.values().all(|d| d.synced_snapshot_id.is_none()) => IndexSync::First,
            None => IndexSync::At(i64::MIN),
        };
        let index_entries = commit_seeded(
            self.catalog.as_ref(),
            self.committer.as_ref(),
            table,
            sync,
            indexes,
            snap,
            &files,
            Some(&mut closed),
            self.index_ring_depth,
            None,
        )
        .await?;
        Ok(WriteOutcome {
            rows,
            snapshot_id: Some(new_id),
            index_entries,
            ..Default::default()
        })
    }

    async fn run(
        &self,
        ident: &TableIdent,
        selection: &Selection,
        filter: Option<&RowFilter>,
        transform: Option<&UpdateFn>,
        columns: Option<&[String]>,
    ) -> std::result::Result<MutationOutcome, AttemptErr> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            match self.attempt(ident, selection, filter, transform, columns).await {
                Ok(mut o) => {
                    o.attempts = attempt;
                    return Ok(o);
                }
                // Only definite conflicts are re-planned; an unknown commit state is surfaced.
                Err(err) if is_conflict(&err.error) && attempt < self.max_attempts => {
                    if let Some(out) = self.try_rebase_mutation(ident, &mut attempt, err.seed).await? {
                        return Ok(out);
                    }
                    if attempt >= self.max_attempts {
                        return Err(err.error.into());
                    }
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn attempt(
        &self,
        ident: &TableIdent,
        selection: &Selection,
        filter: Option<&RowFilter>,
        transform: Option<&UpdateFn>,
        columns: Option<&[String]>,
    ) -> std::result::Result<MutationOutcome, AttemptErr> {
        let table = self.catalog.load_table(ident).await?;
        let Some(current) = table.metadata().current_snapshot().cloned() else {
            return Ok(MutationOutcome::default());
        };
        let indexes = registry::list_indexes(table.metadata())?;
        let row_scratch = self.row_scratch(&indexes)?;

        // 1. Target rows with positions, folded batch by batch; full rows are kept only
        // for UPDATE (they are the input of the transform).
        let schema = table.metadata().current_schema();
        let all_cols: Vec<String> = schema.as_struct().fields().iter().map(|f| f.name.clone()).collect();
        let read_cols: Vec<String> = match (transform, columns) {
            (Some(_), _) | (None, None) => all_cols,
            // table order, as documented for the filter input
            (None, Some(c)) => all_cols.into_iter().filter(|n| c.contains(n)).collect(),
        };
        let mut by_file: BTreeMap<String, BTreeSet<i64>> = BTreeMap::new();
        let mut count = 0u64;
        let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
        let parquet_cfg = self.parquet_configs.get(table.identifier());
        let mut tap = if transform.is_some() {
            Some(DataTap::open_with_config(&table, self.target_file_size, parquet_cfg)?)
        } else {
            None
        };
        let tasks = if transform.is_some() {
            let (tasks, mut stream) = self
                .open_match_stream(&table, current.snapshot_id(), selection, &indexes, &read_cols, row_scratch)
                .await?;
            while let Some(b) = stream.try_next().await? {
                let b = match filter {
                    None => b,
                    Some(f) => {
                        let mask = f(&b)?;
                        let mask: BooleanArray = mask.iter().map(|v| Some(v == Some(true))).collect();
                        arrow_select::filter::filter_record_batch(&b, &mask).map_err(ext("apply row filter"))?
                    }
                };
                record_positions(&b, &mut by_file, &mut count)?;
                if let (Some(t), Some(tap)) = (transform, tap.as_mut())
                    && b.num_rows() > 0
                {
                    let input = conform(&b, &arrow)?;
                    let out = t(&input)?;
                    if out.num_rows() != input.num_rows() {
                        return Err(invalid("update transform must return one row per input row").into());
                    }
                    tap.write(conform(&out, &arrow)?).await?;
                }
            }
            tasks
        } else {
            let mut sink = |b: RecordBatch| -> Result<()> {
                let b = match filter {
                    None => b,
                    Some(f) => {
                        let mask = f(&b)?;
                        let mask: BooleanArray = mask.iter().map(|v| Some(v == Some(true))).collect();
                        arrow_select::filter::filter_record_batch(&b, &mask).map_err(ext("apply row filter"))?
                    }
                };
                record_positions(&b, &mut by_file, &mut count)
            };
            self.matched_rows(&table, current.snapshot_id(), selection, &indexes, &read_cols, row_scratch, &mut sink)
                .await?
        };
        if count == 0 {
            return Ok(MutationOutcome::default());
        }

        // 2. Deletes.
        let deletes = by_file
            .into_iter()
            .map(|(path, positions)| {
                let task = tasks
                    .get(&path)
                    .cloned()
                    .ok_or_else(|| unexpected(format!("matched row in {path}, which is not planned as live")))?;
                Ok(FileDeletes { task, positions })
            })
            .collect::<Result<Vec<_>>>()?;
        let written = write_deletes_cached(&table, deletes, &self.cache.dv, row_scratch).await?;

        let mut snap = SnapshotBuilder::new(&table);
        snap.add_delete_files(written.added).remove_delete_files(written.removed);

        // 3. New rows were streamed into the tap as each matched batch arrived.
        let mut closed = match tap {
            Some(tap) => Some(tap.close().await?),
            None => None,
        };
        if let Some(closed) = &closed {
            snap.add_data_files(table.metadata().default_partition_spec_id(), closed.files.clone());
        }

        // 4. Index maintenance + commit.
        let new_id = snap.snapshot_id();
        let files = closed.as_ref().map(|c| c.files.clone()).unwrap_or_default();
        let index_entries = commit_seeded(
            self.catalog.as_ref(),
            self.committer.as_ref(),
            &table,
            IndexSync::At(current.snapshot_id()),
            &indexes,
            snap,
            &files,
            closed.as_mut(),
            self.index_ring_depth,
            None,
        )
        .await
        .map_err(|mut err| {
            if let Some(seed) = err.seed.as_mut() {
                seed.rows = count;
            }
            err
        })?;
        Ok(MutationOutcome {
            rows: count,
            snapshot_id: Some(new_id),
            index_entries,
            attempts: 0,
        })
    }

    /// Like [`Self::matched_rows`], as a stream so an UPDATE can write each batch before the next.
    async fn open_match_stream(
        &self,
        table: &Table,
        snapshot_id: i64,
        selection: &Selection,
        indexes: &BTreeMap<String, IndexDefinition>,
        cols: &[String],
        row_scratch: Option<u64>,
    ) -> Result<(HashMap<String, FileScanTask>, futures::stream::BoxStream<'static, Result<RecordBatch>>)> {
        let schema = table.metadata().current_schema();
        let predicate = match_predicate(selection);
        let plan = || {
            let mut b = table
                .scan()
                .snapshot_id(snapshot_id)
                .select(cols.iter().map(String::as_str).chain([OUT_FILE, OUT_POS]));
            if let Some(p) = &predicate {
                b = b.with_filter(p.clone());
            }
            b.build()
        };
        let tasks: HashMap<String, FileScanTask> = plan()?
            .plan_files()
            .await?
            .map_ok(|t| (t.data_file_path().to_string(), t))
            .try_collect()
            .await?;
        let stream: futures::stream::BoxStream<'static, Result<RecordBatch>> = match selection {
            Selection::Keys { column, keys } => {
                let field_id = schema.field_by_name(column).ok_or_else(|| invalid(format!("column {column} not found")))?.id;
                let def = indexes.values().find(|d| d.column_field_id == field_id && d.column == *column);
                let proj: Vec<&str> = cols.iter().map(String::as_str).collect();
                let probe = IndexProbe {
                    column: column.clone(),
                    keys: keys.clone(),
                    def: def.cloned(),
                    partition: Vec::new(),
                };
                // The lookup already materialized its batches. Hand them out one at a time so the
                // transform does not keep a second copy of every matched row.
                let r = lookup_impl(
                    self.catalog.as_ref(),
                    &self.cache,
                    table,
                    &[probe],
                    IndexCombine::And,
                    Some(&proj),
                    true,
                    None,
                    None,
                    row_scratch,
                )
                .await?;
                Box::pin(futures::stream::iter(r.batches.into_iter().map(Ok)))
            }
            _ => {
                let stream = plan()?.to_arrow().await?;
                Box::pin(stream.map(|b| b.and_then(|b| normalize_file_col(&b))))
            }
        };
        Ok((tasks, stream))
    }

    /// Feed rows of the selection (`cols` + `_file` + `_pos`) to `sink`; return the planned
    /// live tasks of the files they may live in.
    #[allow(clippy::too_many_arguments)]
    async fn matched_rows(
        &self,
        table: &Table,
        snapshot_id: i64,
        selection: &Selection,
        indexes: &BTreeMap<String, IndexDefinition>,
        cols: &[String],
        scratch_bytes: Option<u64>,
        sink: &mut (dyn FnMut(RecordBatch) -> Result<()> + Send),
    ) -> Result<HashMap<String, FileScanTask>> {
        let schema = table.metadata().current_schema();
        let predicate = match selection {
            Selection::All => None,
            Selection::Predicate(p) => Some(p.clone()),
            Selection::Keys { column, keys } => Some(Reference::new(column.as_str()).is_in(keys.iter().cloned())),
        };
        let plan = || {
            let mut b = table
                .scan()
                .snapshot_id(snapshot_id)
                .select(cols.iter().map(String::as_str).chain([OUT_FILE, OUT_POS]));
            if let Some(p) = &predicate {
                b = b.with_filter(p.clone());
            }
            b.build()
        };
        let tasks: HashMap<String, FileScanTask> = plan()?
            .plan_files()
            .await?
            .map_ok(|t| (t.data_file_path().to_string(), t))
            .try_collect()
            .await?;

        match selection {
            Selection::Keys { column, keys } => {
                let field_id = schema.field_by_name(column).ok_or_else(|| invalid(format!("column {column} not found")))?.id;
                let def = indexes.values().find(|d| d.column_field_id == field_id && d.column == *column);
                let proj: Vec<&str> = cols.iter().map(String::as_str).collect();
                let probe = IndexProbe {
                    column: column.clone(),
                    keys: keys.clone(),
                    def: def.cloned(),
                    partition: Vec::new(),
                };
                let r = lookup_impl(
                    self.catalog.as_ref(),
                    &self.cache,
                    table,
                    &[probe],
                    IndexCombine::And,
                    Some(&proj),
                    true,
                    None,
                    None,
                    scratch_bytes,
                )
                .await?;
                for b in r.batches {
                    sink(b)?;
                }
            }
            _ => {
                let mut stream = plan()?.to_arrow().await?;
                while let Some(b) = stream.try_next().await? {
                    sink(normalize_file_col(&b)?)?;
                }
            }
        }
        Ok(tasks)
    }
}

fn record_positions(batch: &RecordBatch, by_file: &mut BTreeMap<String, BTreeSet<i64>>, count: &mut u64) -> Result<()> {
    let files = to_string_array(batch.column_by_name(OUT_FILE).ok_or_else(|| unexpected("_file"))?)?;
    let pos = batch
        .column_by_name(OUT_POS)
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>().cloned())
        .ok_or_else(|| unexpected("_pos"))?;
    for i in 0..batch.num_rows() {
        if by_file.entry(files.value(i).to_string()).or_default().insert(pos.value(i)) {
            *count += 1;
        }
    }
    Ok(())
}

fn match_predicate(selection: &Selection) -> Option<Predicate> {
    match selection {
        Selection::All => None,
        Selection::Predicate(p) => Some(p.clone()),
        Selection::Keys { column, keys } => Some(Reference::new(column.as_str()).is_in(keys.iter().cloned())),
    }
}

/// Rewrite index pointers for a zero-copy pack. Positions shift by `offsets` and the
/// sequence number becomes this commit's sequence. The old sequence would survive
/// `compact_index_dead`, which keeps every row newer than the synced sequence.
pub(crate) struct PointerRemap<'a> {
    pub offsets: &'a HashMap<String, i64>,
    pub new_path: &'a str,
}

/// Which index definitions a commit advances.
pub(crate) enum IndexSync {
    /// Definitions already synced to this snapshot.
    At(i64),
    /// The table's first snapshot. Definitions with `synced_snapshot_id == None` cover no earlier files.
    First,
}

/// Finish a base-table snapshot that adds `new_files`: every index selected by `sync`
/// gets entries for the new files and its `synced_snapshot_id` advanced in the same base
/// commit; then commit (index tables first unless the committer is atomic). An error after
/// which the snapshot is nevertheless found in `main` counts as success, so non-idempotent
/// changes are never re-planned. Returns the number of index entries written.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn commit_with_indexes(
    catalog: &dyn Catalog,
    committer: &dyn TableCommitter,
    table: &Table,
    sync: IndexSync,
    indexes: &BTreeMap<String, IndexDefinition>,
    snap: SnapshotBuilder<'_>,
    new_files: &[DataFile],
    tapped: Option<&mut ClosedTap>,
    ring_depth: usize,
    remap: Option<PointerRemap<'_>>,
) -> Result<u64> {
    commit_seeded(catalog, committer, table, sync, indexes, snap, new_files, tapped, ring_depth, remap)
        .await
        .map_err(|e| e.error)
}

#[allow(clippy::too_many_arguments)]
async fn commit_seeded(
    catalog: &dyn Catalog,
    committer: &dyn TableCommitter,
    table: &Table,
    sync: IndexSync,
    indexes: &BTreeMap<String, IndexDefinition>,
    mut snap: SnapshotBuilder<'_>,
    new_files: &[DataFile],
    mut tapped: Option<&mut ClosedTap>,
    ring_depth: usize,
    remap: Option<PointerRemap<'_>>,
) -> std::result::Result<u64, AttemptErr> {
    let new_seq = snap.sequence_number();
    let new_id = snap.snapshot_id();
    let advancing: Vec<IndexDefinition> = indexes
        .values()
        .filter(|def| def.is_maintained())
        .filter(|def| match (def.synced_snapshot_id, &sync) {
            (Some(have), IndexSync::At(want)) if have == *want => true,
            (None, IndexSync::First) => true,
            _ => false,
        })
        .cloned()
        .collect();
    // One read of each new data file projects every indexed column. The previous loop opened
    // the file once per index.
    let produced = if new_files.is_empty() || advancing.is_empty() {
        Vec::new()
    } else {
        let tables = try_join_all(advancing.iter().map(|def| async {
            let ident = def.index_ident()?;
            let loaded = catalog.load_table(&ident).await?;
            crate::manager::ensure_index_v3(catalog, loaded).await
        }))
        .await?;
        let written = if let Some(remap) = remap {
            remap_index_pointers(table, &advancing, &tables, remap.offsets, remap.new_path, new_seq, ring_depth).await?
        } else {
            match tapped.as_mut() {
                Some(closed) => index_from_tap(table.metadata().location(), &advancing, &tables, closed, new_seq, ring_depth).await?,
                None => index_new_files_all(table, &advancing, &tables, new_files, new_seq, ring_depth).await?,
            }
        };
        tables.into_iter().zip(written).collect::<Vec<_>>()
    };
    let mut index_changes = Vec::new();
    let mut index_entries = 0;
    let mut index_seeds = Vec::new();
    let mut produced = produced.into_iter();
    for mut def in advancing {
        if let Some((index_table, written)) = produced.next() {
            index_entries += written.entries;
            if !written.files.is_empty() || !written.removed.is_empty() {
                let mut isnap = SnapshotBuilder::new(&index_table);
                let spec_id = index_table.metadata().default_partition_spec_id();
                index_seeds.push(IndexSeed {
                    ident: index_table.identifier().clone(),
                    snapshot_id: isnap.snapshot_id(),
                    files: written.files.clone(),
                    removed: written.removed.clone(),
                    entries: written.entries,
                    spec_id,
                    schema_id: index_table.metadata().current_schema_id(),
                    parent_snapshot_id: index_table.metadata().current_snapshot_id(),
                    def: def.clone(),
                });
                if !written.files.is_empty() {
                    isnap.add_data_files(spec_id, written.files);
                }
                if !written.removed.is_empty() {
                    isnap.remove_data_files(written.removed);
                }
                index_changes.push(isnap.build().await?);
            }
        }
        def.synced_snapshot_id = Some(new_id);
        def.synced_sequence_number = new_seq;
        snap.add_update(TableUpdate::SetProperties {
            updates: HashMap::from([(def.property_key(), def.to_property_value()?)]),
        });
    }
    let meta = table.metadata();
    let seed = CommitSeed {
        parent_snapshot_id: meta.current_snapshot_id(),
        uuid: snap.asserted_uuid(),
        schema_id: snap.asserted_schema_id(),
        default_spec_id: snap.asserted_spec_id(),
        spec_ids: meta.partition_specs_iter().map(|s| s.spec_id()).collect(),
        keyed: snap.is_keyed(),
        added_data: snap.added_data().to_vec(),
        added_deletes: snap.added_deletes().to_vec(),
        removed_deletes: snap.removed_deletes().iter().cloned().collect(),
        removed_data: snap.removed_data().iter().cloned().collect(),
        touched: crate::rebase::touch_set(
            &snap.added_data().iter().map(|(f, _)| f.clone()).collect::<Vec<_>>(),
            &snap.removed_data().iter().cloned().collect::<Vec<_>>(),
            snap.added_deletes(),
        ),
        base_snapshot_id: new_id,
        indexes: index_seeds,
        summary: Vec::new(),
        rows: 0,
    };
    let base_change = snap.build().await?;
    match commit_changes(committer, index_changes, base_change).await {
        Ok(()) => Ok(index_entries),
        // The commit may have been applied although we got an error (lost response,
        // retried request answered with 409): check for our snapshot id first.
        Err(_) if snapshot_landed(catalog, table.identifier(), new_id).await => Ok(index_entries),
        Err(error) if crate::commit::is_conflict(&error) => Err(AttemptErr {
            error,
            seed: Some(Box::new(seed)),
        }),
        Err(error) => Err(AttemptErr { error, seed: None }),
    }
}

/// Whether snapshot `id` is in the table's `main` history (= our commit was applied).
pub(crate) async fn snapshot_landed(catalog: &dyn Catalog, ident: &TableIdent, id: i64) -> bool {
    let Ok(t) = catalog.load_table(ident).await else { return false };
    let Some(cur) = t.metadata().current_snapshot_id() else { return false };
    iceberg::util::snapshot::ancestors_of(&t.metadata_ref(), cur).any(|s| s.snapshot_id() == id)
}

async fn commit_changes(committer: &dyn TableCommitter, index_changes: Vec<TableChange>, base: TableChange) -> Result<()> {
    let _guard = committer.acquire_commit_guard(CommitPhase::Initial).await?;
    if committer.atomic_multi_table() {
        let mut all = index_changes;
        all.push(base);
        return committer.commit(all).await;
    }
    if !index_changes.is_empty() {
        committer.commit(index_changes).await?;
    }
    committer.commit(vec![base]).await
}

/// Write rows (table schema) as new data files of `table`.
#[allow(dead_code)]
pub(crate) async fn write_data_files(table: &Table, batches: Vec<RecordBatch>) -> Result<Vec<DataFile>> {
    write_data_files_with_config(table, batches, false, None, None, false).await
}

/// Like [`write_data_files`]. `page_index` writes Parquet offset/column indexes so a later
/// point read can skip pages (compaction must set this; ingest writers keep the default).
#[allow(dead_code)]
pub(crate) async fn write_data_files_with(table: &Table, batches: Vec<RecordBatch>, page_index: bool) -> Result<Vec<DataFile>> {
    write_data_files_with_config(table, batches, page_index, None, None, false).await
}

/// Like [`write_data_files_with`], optionally applying [`ParquetWriterConfig`] overrides/fallbacks.
/// `compaction` encodes a resolved ZSTD codec at level 3. Another codec stays as resolved.
pub(crate) async fn write_data_files_with_config(
    table: &Table,
    batches: Vec<RecordBatch>,
    page_index: bool,
    target_file_size: Option<usize>,
    config: Option<&ParquetWriterConfig>,
    compaction: bool,
) -> Result<Vec<DataFile>> {
    let schema = table.metadata().current_schema().clone();
    let spec = table.metadata().default_partition_spec().clone();
    let props = crate::arrow_util::data_file_writer_properties(table, config, page_index, compaction);
    let parquet = ParquetWriterBuilder::new(props, schema.clone());
    let file_io = table.file_io().clone();
    let location = DefaultLocationGenerator::new(table.metadata())?;
    let name = DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet);
    let rolling = RollingFileWriterBuilder::new(
        parquet,
        crate::arrow_util::target_file_size_bytes(table, target_file_size) as usize,
        file_io,
        location,
        name,
    );
    let builder = DataFileWriterBuilder::new(rolling);
    if spec.is_unpartitioned() {
        let mut w = UnpartitionedWriter::new(builder);
        for b in batches {
            w.write(b).await?;
        }
        w.close().await
    } else {
        let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(schema, spec)?;
        let mut w = FanoutWriter::new(builder);
        for b in batches {
            for (pk, part) in splitter.split(&b)? {
                w.write(pk, part).await?;
            }
        }
        w.close().await
    }
}

async fn index_from_tap(
    base_location: &str,
    defs: &[IndexDefinition],
    index_tables: &[Table],
    closed: &mut ClosedTap,
    seq: i64,
    ring_depth: usize,
) -> Result<Vec<WrittenIndex>> {
    // Sequential on purpose: the tap already holds every new row. Overlapping writers would
    // stack N bucket buffers on that heap. One writer at a time, full 64 MiB budget.
    // That writer still fills its own ring, so several buckets upload together.
    let mut out = Vec::with_capacity(defs.len());
    for (def, index_table) in defs.iter().zip(index_tables) {
        let mut writer = IndexEntryWriter::new(index_table)?
            .with_ring_depth(ring_depth)
            .with_base_location(base_location);
        for slice in index_slices(closed, seq, def)? {
            writer.write_with(&slice.key, slice.path, slice.positions, slice.seqs, &slice.includes).await?;
        }
        let (files, entries) = writer.close().await?;
        out.push(WrittenIndex {
            files,
            removed: Vec::new(),
            entries,
        });
    }
    closed.streams.clear();
    Ok(out)
}

fn column_of(batch: &RecordBatch, id: i32) -> Result<ArrayRef> {
    batch
        .schema()
        .fields()
        .iter()
        .zip(batch.columns())
        .find(|(field, _)| field_id(field) == Some(id))
        .map(|(_, col)| col.clone())
        .ok_or_else(|| unexpected(format!("field {id} missing in new data file")))
}

/// Index entries for freshly written data files. Each file is opened once and every indexed
/// key column is projected from that read. The row ordinal in the file is the position.
///
/// Writers share [`crate::manager::INDEX_WRITE_BUFFER_BYTES`] and one ring of `ring_depth`
/// Parquet slots. `close` is one writer at a time so sort copies do not stack.
async fn index_new_files_all(
    base: &Table,
    defs: &[IndexDefinition],
    index_tables: &[Table],
    files: &[DataFile],
    seq: i64,
    ring_depth: usize,
) -> Result<Vec<WrittenIndex>> {
    let budget = index_write_budget(defs.len());
    let depth = clamp_index_ring_depth(ring_depth);
    let flush_gate = Arc::new(tokio::sync::Semaphore::new(depth));
    let mut writers = Vec::with_capacity(defs.len());
    for index_table in index_tables {
        writers.push(
            IndexEntryWriter::with_limits(index_table, &crate::manager::CreateIndexOptions::default(), budget, Some(flush_gate.clone()))?
                .with_ring_depth(depth)
                .with_base_location(base.metadata().location()),
        );
    }
    for f in files {
        let input = base.file_io().new_input(f.file_path())?;
        let reader = ArrowFileReader::new(FileMetadata { size: f.file_size_in_bytes() }, input.reader().await?);
        let builder = ParquetRecordBatchStreamBuilder::new(reader).await.map_err(ext("open new data file"))?;
        let mut roots = Vec::with_capacity(defs.len());
        for def in defs {
            let mut ids = vec![def.column_field_id];
            ids.extend(def.included.iter().map(|c| c.field_id));
            ids.extend(crate::schema::extra_partition_sources(def).into_iter().map(|s| s.field_id));
            for id in ids {
                let root = builder
                    .schema()
                    .fields()
                    .iter()
                    .position(|x| field_id(x) == Some(id))
                    .ok_or_else(|| unexpected(format!("field {id} missing in new data file")))?;
                if !roots.contains(&root) {
                    roots.push(root);
                }
            }
        }
        let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
        let mut stream = builder.with_projection(mask).build().map_err(ext("read new data file"))?;
        let mut pos = 0i64;
        while let Some(batch) = stream.try_next().await.map_err(ext("read new data file"))? {
            let n = batch.num_rows();
            if n == 0 {
                continue;
            }
            let (paths, positions, seqs) = crate::arrow_util::repeated_pointer_columns(f.file_path(), pos, n, seq)?;
            feed_index_writers(&mut writers, defs, &batch, paths, positions, seqs).await?;
            pos += n as i64;
        }
    }
    let mut out = Vec::with_capacity(writers.len());
    for writer in writers {
        let (files, entries) = writer.close().await?;
        out.push(WrittenIndex {
            files,
            removed: Vec::new(),
            entries,
        });
    }
    Ok(out)
}

/// Copy index rows that point at packed files. The new position is the old one plus the
/// row count of every file concatenated before it. The sequence is this commit's, not the
/// file's old data sequence.
async fn remap_index_pointers(
    base: &Table,
    defs: &[IndexDefinition],
    index_tables: &[Table],
    offsets: &HashMap<String, i64>,
    new_path: &str,
    seq: i64,
    ring_depth: usize,
) -> Result<Vec<WrittenIndex>> {
    let base_location = base.metadata().location();
    let budget = index_write_budget(defs.len());
    let depth = clamp_index_ring_depth(ring_depth);
    let flush_gate = Arc::new(tokio::sync::Semaphore::new(depth));
    let mut out = Vec::with_capacity(defs.len());
    for (def, index_table) in defs.iter().zip(index_tables) {
        let mut writer = IndexEntryWriter::with_limits(index_table, &crate::manager::CreateIndexOptions::default(), budget, Some(flush_gate.clone()))?
            .with_ring_depth(depth)
            .with_base_location(base_location);
        let tasks: Vec<FileScanTask> = index_table.scan().build()?.plan_files().await?.try_collect().await?;
        if !tasks.is_empty() {
            let mut stream = ArrowReaderBuilder::new(index_table.file_io().clone(), Runtime::current())
                .build()
                .read(futures::stream::iter(tasks.into_iter().map(Ok)).boxed())?
                .stream();
            while let Some(batch) = stream.try_next().await? {
                let files = to_string_array(
                    batch
                        .column_by_name(crate::schema::COL_FILE)
                        .ok_or_else(|| unexpected(crate::schema::COL_FILE))?,
                )?;
                let pos = i64_column(&batch, crate::schema::COL_POS)?;
                let mut keep = Vec::with_capacity(batch.num_rows());
                let mut shifted = Vec::with_capacity(batch.num_rows());
                for i in 0..batch.num_rows() {
                    let off = if files.is_valid(i) && pos.is_valid(i) {
                        pointer_offset(base_location, files.value(i), offsets)
                    } else {
                        None
                    };
                    keep.push(off.is_some());
                    if let Some(off) = off {
                        let next = pos.value(i).checked_add(off).ok_or_else(|| unexpected("remapped position overflow"))?;
                        shifted.push(next);
                    }
                }
                if shifted.is_empty() {
                    continue;
                }
                let mask = BooleanArray::from(keep);
                let batch = arrow_select::filter::filter_record_batch(&batch, &mask).map_err(ext("filter remapped index rows"))?;
                let key = batch
                    .column_by_name(crate::schema::COL_KEY)
                    .cloned()
                    .ok_or_else(|| unexpected(crate::schema::COL_KEY))?;
                let n = batch.num_rows();
                let paths = Arc::new(arrow_array::StringArray::from(vec![new_path.to_string(); n])) as ArrayRef;
                let positions = Arc::new(Int64Array::from(shifted)) as ArrayRef;
                let seqs = Arc::new(Int64Array::from(vec![seq; n])) as ArrayRef;
                let mut includes = Vec::new();
                for col in def.included.iter() {
                    includes.push(batch.column_by_name(&col.name).cloned().ok_or_else(|| unexpected(col.name.clone()))?);
                }
                for src in crate::schema::extra_partition_sources(def) {
                    includes.push(batch.column_by_name(&src.name).cloned().ok_or_else(|| unexpected(src.name.clone()))?);
                }
                writer.write_with(&key, paths, positions, seqs, &includes).await?;
            }
        }
        let (files, entries) = writer.close().await?;
        out.push(WrittenIndex {
            files,
            removed: Vec::new(),
            entries,
        });
    }
    Ok(out)
}

fn pointer_offset(base: &str, stored: &str, offsets: &HashMap<String, i64>) -> Option<i64> {
    if let Some(off) = offsets.get(stored) {
        return Some(*off);
    }
    offsets.get(&crate::pointer_path::resolve_pointer_path(base, stored)).copied()
}

fn i64_column(batch: &RecordBatch, name: &str) -> Result<Int64Array> {
    let col = batch.column_by_name(name).ok_or_else(|| unexpected(name.to_string()))?;
    if let Some(values) = col.as_any().downcast_ref::<Int64Array>() {
        return Ok(values.clone());
    }
    let casted = arrow_cast::cast(col, &arrow_schema::DataType::Int64).map_err(ext("cast index position"))?;
    casted
        .as_any()
        .downcast_ref::<Int64Array>()
        .cloned()
        .ok_or_else(|| unexpected(name.to_string()))
}

async fn feed_index_writers(
    writers: &mut [IndexEntryWriter],
    defs: &[IndexDefinition],
    batch: &RecordBatch,
    paths: ArrayRef,
    positions: ArrayRef,
    seqs: ArrayRef,
) -> Result<()> {
    let jobs = defs
        .iter()
        .map(|def| {
            let key = column_of(batch, def.column_field_id)?;
            let mut includes = def.included.iter().map(|c| column_of(batch, c.field_id)).collect::<Result<Vec<_>>>()?;
            for src in crate::schema::extra_partition_sources(def) {
                includes.push(column_of(batch, src.field_id)?);
            }
            Ok((key, includes))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut i = 0;
    while i < writers.len() {
        if i + 1 < writers.len() {
            let (left, right) = writers[i..].split_at_mut(1);
            let (k0, inc0) = &jobs[i];
            let (k1, inc1) = &jobs[i + 1];
            tokio::try_join!(
                left[0].write_with(k0, paths.clone(), positions.clone(), seqs.clone(), inc0),
                right[0].write_with(k1, paths.clone(), positions.clone(), seqs.clone(), inc1),
            )?;
            i += 2;
        } else {
            let (key, includes) = &jobs[i];
            writers[i].write_with(key, paths.clone(), positions.clone(), seqs.clone(), includes).await?;
            i += 1;
        }
    }
    Ok(())
}

/// Primary-key values of `batches`. Nulls and duplicates are rejected.
fn collect_keys(batches: &[RecordBatch], column: &str, ty: &Type) -> Result<Vec<Datum>> {
    let mut keys = Vec::new();
    let mut seen = BTreeSet::new();
    for b in batches {
        let idx = b.schema().index_of(column).map_err(ext("primary key column"))?;
        let lits = arrow_primitive_to_literal(b.column(idx), ty)?;
        for lit in lits {
            let Some(lit) = lit else {
                return Err(invalid("null primary key"));
            };
            let Literal::Primitive(prim) = lit else {
                return Err(invalid("primary key must be a primitive"));
            };
            let datum = datum_of(ty, prim)?;
            if !seen.insert(datum.to_human_string()) {
                return Err(invalid("duplicate primary key"));
            }
            keys.push(datum);
        }
    }
    Ok(keys)
}

#[cfg(feature = "pg")]
pub(crate) fn datum_from_literal(ty: &PrimitiveType, lit: PrimitiveLiteral) -> Result<Datum> {
    datum_of(&Type::Primitive(ty.clone()), lit)
}

fn datum_of(ty: &Type, lit: PrimitiveLiteral) -> Result<Datum> {
    let Type::Primitive(ty) = ty else {
        return Err(invalid("primary key must be a primitive"));
    };
    match (ty, lit) {
        (PrimitiveType::Boolean, PrimitiveLiteral::Boolean(v)) => Ok(Datum::bool(v)),
        (PrimitiveType::Int, PrimitiveLiteral::Int(v)) => Ok(Datum::int(v)),
        (PrimitiveType::Date, PrimitiveLiteral::Int(v)) => Ok(Datum::date(v)),
        (PrimitiveType::Long, PrimitiveLiteral::Long(v)) => Ok(Datum::long(v)),
        (PrimitiveType::Time, PrimitiveLiteral::Long(v)) => Datum::time_micros(v).map_err(ext("time key")),
        (PrimitiveType::Timestamp, PrimitiveLiteral::Long(v)) => Ok(Datum::timestamp_micros(v)),
        (PrimitiveType::Timestamptz, PrimitiveLiteral::Long(v)) => Ok(Datum::timestamptz_micros(v)),
        (PrimitiveType::TimestampNs, PrimitiveLiteral::Long(v)) => Ok(Datum::timestamp_nanos(v)),
        (PrimitiveType::TimestamptzNs, PrimitiveLiteral::Long(v)) => Ok(Datum::timestamptz_nanos(v)),
        (PrimitiveType::Float, PrimitiveLiteral::Float(v)) => Ok(Datum::float(v.0)),
        (PrimitiveType::Double, PrimitiveLiteral::Double(v)) => Ok(Datum::double(v.0)),
        (PrimitiveType::String, PrimitiveLiteral::String(v)) => Ok(Datum::string(v)),
        (PrimitiveType::Uuid, PrimitiveLiteral::UInt128(v)) => Ok(Datum::uuid(uuid::Uuid::from_u128(v))),
        (PrimitiveType::Binary, PrimitiveLiteral::Binary(v)) => Ok(Datum::binary(v)),
        (PrimitiveType::Fixed(_), PrimitiveLiteral::Binary(v)) => Ok(Datum::fixed(v)),
        (PrimitiveType::Decimal { .. }, PrimitiveLiteral::Int128(v)) => Datum::try_from_bytes(&v.to_be_bytes(), ty.clone()).map_err(ext("decimal key")),
        _ => Err(invalid("unsupported primary key value")),
    }
}

/// Drop rows whose `column` is one of `keys`. Null keys are kept.
fn drop_matching_keys(batch: &RecordBatch, column: &str, ty: &Type, keys: &[Datum]) -> Result<RecordBatch> {
    let idx = batch.schema().index_of(column).map_err(ext("primary key column"))?;
    let lits = arrow_primitive_to_literal(batch.column(idx), ty)?;
    let wanted: Vec<Literal> = keys.iter().map(|d| Literal::Primitive(d.literal().clone())).collect();
    let mask: BooleanArray = lits.iter().map(|l| Some(l.as_ref().is_none_or(|l| !wanted.contains(l)))).collect();
    arrow_select::filter::filter_record_batch(batch, &mask).map_err(ext("filter replaced rows"))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use futures::TryStreamExt;
    use iceberg::arrow::schema_to_arrow_schema;
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{DataFile, FormatVersion, NestedField, PrimitiveType, Schema, Type};
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
    use iceberg::writer::file_writer::ParquetWriterBuilder;
    use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
    use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
    use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
    use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
    use parquet::file::properties::WriterProperties;

    use super::*;
    use crate::commit::CatalogSwapCommitter;
    use crate::rebase::touch_set;

    struct Fixture {
        _dir: tempfile::TempDir,
        catalog: Arc<dyn Catalog>,
        ident: TableIdent,
    }

    async fn setup() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "mem",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), dir.path().to_str().unwrap().to_string())]),
            )
            .await
            .unwrap();
        let catalog: Arc<dyn Catalog> = Arc::new(catalog);
        let ns = NamespaceIdent::new("ns".into());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let schema = Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))),
                Arc::new(NestedField::optional(2, "email", Type::Primitive(PrimitiveType::String))),
            ])
            .build()
            .unwrap();
        let creation = TableCreation::builder()
            .name("orders".into())
            .schema(schema)
            .format_version(FormatVersion::V3)
            .build();
        catalog.create_table(&ns, creation).await.unwrap();
        Fixture {
            _dir: dir,
            catalog,
            ident: TableIdent::new(ns, "orders".into()),
        }
    }

    async fn write_rows(fx: &Fixture, ids: &[i64]) -> Vec<DataFile> {
        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let schema = table.metadata().current_schema().clone();
        let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(WriterProperties::builder().build(), schema),
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata()).unwrap(),
            DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
        );
        let mut writer = DataFileWriterBuilder::new(rolling).build(None).await.unwrap();
        let emails: Vec<String> = ids.iter().map(|id| format!("user{id}@example.com")).collect();
        let batch = RecordBatch::try_new(
            arrow,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef,
                Arc::new(StringArray::from(emails)) as ArrayRef,
            ],
        )
        .unwrap();
        writer.write(batch).await.unwrap();
        writer.close().await.unwrap()
    }

    async fn append_rows(fx: &Fixture, ids: &[i64]) {
        let files = write_rows(fx, ids).await;
        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let tx = Transaction::new(&table);
        let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
        tx.commit(fx.catalog.as_ref()).await.unwrap();
    }

    async fn live_paths(fx: &Fixture) -> Vec<String> {
        fx.catalog
            .load_table(&fx.ident)
            .await
            .unwrap()
            .scan()
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .map_ok(|task| task.data_file_path().to_string())
            .try_collect()
            .await
            .unwrap()
    }

    async fn pending_seed(fx: &Fixture) -> (CommitSeed, String) {
        append_rows(fx, &[1, 2]).await;
        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let pending = write_rows(fx, &[3]).await;
        let path = pending[0].file_path().to_string();
        let spec = table.metadata().default_partition_spec_id();
        let added: Vec<(DataFile, i32)> = pending.iter().cloned().map(|file| (file, spec)).collect();
        append_rows(fx, &[10]).await;
        let seed = CommitSeed {
            parent_snapshot_id: table.metadata().current_snapshot_id(),
            uuid: table.metadata().uuid(),
            schema_id: table.metadata().current_schema_id(),
            default_spec_id: spec,
            spec_ids: table.metadata().partition_specs_iter().map(|s| s.spec_id()).collect(),
            keyed: false,
            added_data: added,
            added_deletes: Vec::new(),
            removed_deletes: Vec::new(),
            removed_data: Vec::new(),
            touched: touch_set(&pending, &[], &[]),
            base_snapshot_id: 9_001,
            indexes: Vec::new(),
            summary: Vec::new(),
            rows: 1,
        };
        (seed, path)
    }

    #[tokio::test]
    async fn try_rebase_does_not_run_when_attempts_are_exhausted() {
        let fx = setup().await;
        let (seed, path) = pending_seed(&fx).await;
        let mutator = RowMutator::new(fx.catalog.clone(), Arc::new(CatalogSwapCommitter::new(fx.catalog.clone())));
        let mut attempt = mutator.max_attempts;
        let out = mutator.try_rebase(&fx.ident, &mut attempt, 1, Some(Box::new(seed))).await.unwrap();
        assert!(out.is_none());
        assert_eq!(attempt, mutator.max_attempts);
        assert!(!live_paths(&fx).await.iter().any(|live| live == &path));
    }

    #[tokio::test]
    async fn try_rebase_mutation_does_not_run_when_attempts_are_exhausted() {
        let fx = setup().await;
        let (seed, path) = pending_seed(&fx).await;
        let mutator = RowMutator::new(fx.catalog.clone(), Arc::new(CatalogSwapCommitter::new(fx.catalog.clone())));
        let mut attempt = mutator.max_attempts;
        let out = mutator.try_rebase_mutation(&fx.ident, &mut attempt, Some(Box::new(seed))).await.unwrap();
        assert!(out.is_none());
        assert_eq!(attempt, mutator.max_attempts);
        assert!(!live_paths(&fx).await.iter().any(|live| live == &path));
    }

    #[derive(Debug)]
    struct FailUnexpected;

    impl crate::commit::private::Sealed for FailUnexpected {}

    #[async_trait::async_trait]
    impl TableCommitter for FailUnexpected {
        async fn commit(&self, _changes: Vec<TableChange>) -> iceberg::Result<()> {
            Err(iceberg::Error::new(iceberg::ErrorKind::Unexpected, "first commit boom"))
        }

        fn atomic_multi_table(&self) -> bool {
            false
        }
    }

    #[tokio::test]
    async fn commit_seeded_omits_seed_on_a_non_conflict_error() {
        let fx = setup().await;
        append_rows(&fx, &[1, 2]).await;
        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let files = write_rows(&fx, &[3]).await;
        let mut snap = SnapshotBuilder::new(&table);
        snap.add_data_files(table.metadata().default_partition_spec_id(), files.clone());
        let err = commit_seeded(
            fx.catalog.as_ref(),
            &FailUnexpected,
            &table,
            IndexSync::At(table.metadata().current_snapshot_id().unwrap()),
            &BTreeMap::new(),
            snap,
            &files,
            None,
            1,
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(err.error.kind(), iceberg::ErrorKind::Unexpected, "{}", err.error);
        assert!(err.seed.is_none(), "a non-conflict commit error must not carry a rebase seed");
    }
}
