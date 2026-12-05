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
//!    base-table commit. Deleted rows need no index change: their pointers are filtered by
//!    the delete files at lookup time and purged by index compaction. Indexes that lag
//!    behind are left alone; lookups serve the new files through catch-up.
//!
//! Commit order with a non-atomic committer: index tables first, base table last. If the
//! base commit fails, the index tables only hold pointers into files that never became live,
//! which lookups drop as stale. Conflicts (concurrent commits) are retried from step 1.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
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
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};

use crate::arrow_util::{conform, field_id, to_string_array};
use crate::commit::{TableChange, TableCommitter, is_conflict};
use crate::delete_writer::{FileDeletes, write_deletes};
use crate::error::{ext, feature, invalid, unexpected};
use crate::manager::IndexEntryWriter;
use crate::query::{CoveredCache, IndexCombine, IndexProbe, OUT_FILE, OUT_POS, lookup_impl, normalize_file_col};
use crate::registry::{self, IndexDefinition};
use crate::schema::check_indexable;
use crate::snapshot::{DeleteFileKey, SnapshotBuilder};

/// How [`RowMutator::write_rows`] applies a batch of full rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteOutcome {
    /// Incoming row count. Zero when nothing was committed.
    pub rows: u64,
    /// New base snapshot, if a commit ran.
    pub snapshot_id: Option<i64>,
    /// Index entries written for the new files, summed over every index this commit advanced.
    pub index_entries: u64,
    /// Commit attempts used. Zero when no commit ran. Greater than one after a conflict retry.
    pub attempts: u32,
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
pub struct RowMutator {
    catalog: Arc<dyn Catalog>,
    committer: Arc<dyn TableCommitter>,
    cache: CoveredCache,
    max_attempts: u32,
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
    pub fn new(catalog: Arc<dyn Catalog>, committer: Arc<dyn TableCommitter>) -> Self {
        Self {
            catalog,
            committer,
            cache: CoveredCache::default(),
            max_attempts: 4,
        }
    }

    pub fn with_max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = n.max(1);
        self
    }

    pub fn catalog(&self) -> &Arc<dyn Catalog> {
        &self.catalog
    }

    /// DELETE. With a `filter`, rows passed to it carry all table columns; use
    /// [`Self::delete_with_filter_columns`] to read only the columns the filter needs.
    pub async fn delete(&self, ident: &TableIdent, selection: Selection, filter: Option<RowFilter>) -> Result<MutationOutcome> {
        let cols = if filter.is_some() { None } else { Some(vec![]) };
        self.run(ident, &selection, filter.as_ref(), None, cols.as_deref()).await
    }

    /// DELETE reading only `filter_columns` (in table schema order, followed by `_file`,
    /// `_pos`) for the rows passed to `filter`. Nothing but positions is kept in memory.
    pub async fn delete_with_filter_columns(
        &self,
        ident: &TableIdent,
        selection: Selection,
        filter: Option<RowFilter>,
        filter_columns: &[String],
    ) -> Result<MutationOutcome> {
        self.run(ident, &selection, filter.as_ref(), None, Some(filter_columns)).await
    }

    pub async fn update(&self, ident: &TableIdent, selection: Selection, filter: Option<RowFilter>, transform: UpdateFn) -> Result<MutationOutcome> {
        self.run(ident, &selection, filter.as_ref(), Some(&transform), None).await
    }

    /// Insert `batches` (table schema). [`WriteMode::Append`] adds them.
    /// [`WriteMode::MergeOnRead`] position-deletes live rows with the same primary key, then
    /// appends every incoming row. [`WriteMode::MergeOnWrite`] rewrites the data files that
    /// hold those keys and appends keys that were not present, without a new delete file.
    ///
    /// Merge modes need one primitive indexed column. An empty batch does not commit.
    /// Conflicts are re-planned; an uncertain commit that already landed is not applied again.
    pub async fn write_rows(&self, ident: &TableIdent, mode: WriteMode, primary_key: Option<&str>, batches: Vec<RecordBatch>) -> Result<WriteOutcome> {
        let batches: Vec<RecordBatch> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        let rows = batches.iter().map(|b| b.num_rows() as u64).sum();
        if rows == 0 {
            return Ok(WriteOutcome {
                rows: 0,
                snapshot_id: None,
                index_entries: 0,
                attempts: 0,
            });
        }
        let mut attempt = 0;
        loop {
            attempt += 1;
            match self.write_attempt(ident, mode, primary_key, batches.clone(), rows).await {
                Ok(mut o) => {
                    o.attempts = attempt;
                    return Ok(o);
                }
                Err(e) if is_conflict(&e) && attempt < self.max_attempts => continue,
                Err(e) => return Err(e),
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
    ) -> Result<WriteOutcome> {
        let table = self.catalog.load_table(ident).await?;
        let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
        let batches = batches.iter().map(|b| conform(b, &arrow)).collect::<Result<Vec<_>>>()?;
        let indexes = registry::list_indexes(table.metadata())?;
        let current = table.metadata().current_snapshot().map(|s| s.snapshot_id());

        let pk = primary_key.filter(|s| !s.is_empty());
        if mode == WriteMode::Append {
            return self.commit_appended(&table, current, &indexes, batches, rows).await;
        }
        let pk = pk.ok_or_else(|| invalid("primary_key is required"))?;
        let field = table
            .metadata()
            .current_schema()
            .field_by_name(pk)
            .ok_or_else(|| invalid(format!("column {pk} not found")))?
            .clone();
        let Type::Primitive(_) = field.field_type.as_ref() else {
            return Err(invalid(format!("column {pk} is not a primitive")));
        };
        check_indexable(&field.field_type)?;
        if registry::find_index_for_column(table.metadata(), pk)?.is_none() {
            return Err(invalid("index_required"));
        }
        let key_type = field.field_type.as_ref();
        let keys = collect_keys(&batches, pk, key_type)?;
        let Some(current_id) = current else {
            return self.commit_appended(&table, None, &indexes, batches, rows).await;
        };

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
            .matched_rows(&table, current_id, &selection, &indexes, &[pk.to_string()], &mut sink)
            .await?;
        if by_file.is_empty() {
            return self.commit_appended(&table, Some(current_id), &indexes, batches, rows).await;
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
                let written = write_deletes(&table, deletes).await?;
                let new_files = write_data_files(&table, batches).await?;
                let mut snap = SnapshotBuilder::new(&table);
                let new_id = snap.snapshot_id();
                snap.add_delete_files(written.added)
                    .remove_delete_files(written.removed)
                    .add_data_files(table.metadata().default_partition_spec_id(), new_files.clone());
                let index_entries = commit_with_indexes(
                    self.catalog.as_ref(),
                    self.committer.as_ref(),
                    &table,
                    IndexSync::At(current_id),
                    &indexes,
                    snap,
                    &new_files,
                )
                .await?;
                Ok(WriteOutcome {
                    rows,
                    snapshot_id: Some(new_id),
                    index_entries,
                    attempts: 0,
                })
            }
            WriteMode::MergeOnWrite => {
                self.merge_on_write(&table, current_id, &indexes, &batches, rows, pk, key_type, &keys, &by_file)
                    .await
            }
        }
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
    ) -> Result<WriteOutcome> {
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
            return Err(feature(format!(
                "merge-on-write needs whole-file scan tasks, got a split of {}",
                t.data_file_path()
            )));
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
        let live: Vec<RecordBatch> = ArrowReaderBuilder::new(table.file_io().clone(), Runtime::current())
            .build()
            .read(futures::stream::iter(chosen.into_iter().map(Ok)).boxed())?
            .stream()
            .try_collect()
            .await?;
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
        let new_files = write_data_files(table, out).await?;
        let mut snap = SnapshotBuilder::new(table);
        let new_id = snap.snapshot_id();
        snap.remove_data_files(removed_files)
            .remove_delete_files(removed_deletes)
            .add_data_files(table.metadata().default_partition_spec_id(), new_files.clone());
        let index_entries = commit_with_indexes(
            self.catalog.as_ref(),
            self.committer.as_ref(),
            table,
            IndexSync::At(current_id),
            indexes,
            snap,
            &new_files,
        )
        .await?;
        Ok(WriteOutcome {
            rows,
            snapshot_id: Some(new_id),
            index_entries,
            attempts: 0,
        })
    }

    async fn commit_appended(
        &self,
        table: &Table,
        current: Option<i64>,
        indexes: &BTreeMap<String, IndexDefinition>,
        batches: Vec<RecordBatch>,
        rows: u64,
    ) -> Result<WriteOutcome> {
        let new_files = write_data_files(table, batches).await?;
        let mut snap = SnapshotBuilder::new(table);
        let new_id = snap.snapshot_id();
        snap.add_data_files(table.metadata().default_partition_spec_id(), new_files.clone());
        // Indexing `synced_snapshot_id == None` is safe only when this commit creates the
        // first snapshot: those indexes cover no earlier files. A later lag stays on catch-up.
        let sync = match current {
            Some(id) => IndexSync::At(id),
            None if !indexes.is_empty() && indexes.values().all(|d| d.synced_snapshot_id.is_none()) => IndexSync::First,
            None => IndexSync::At(i64::MIN),
        };
        let index_entries = commit_with_indexes(self.catalog.as_ref(), self.committer.as_ref(), table, sync, indexes, snap, &new_files).await?;
        Ok(WriteOutcome {
            rows,
            snapshot_id: Some(new_id),
            index_entries,
            attempts: 0,
        })
    }

    async fn run(
        &self,
        ident: &TableIdent,
        selection: &Selection,
        filter: Option<&RowFilter>,
        transform: Option<&UpdateFn>,
        columns: Option<&[String]>,
    ) -> Result<MutationOutcome> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            match self.attempt(ident, selection, filter, transform, columns).await {
                Ok(mut o) => {
                    o.attempts = attempt;
                    return Ok(o);
                }
                // Only definite conflicts are re-planned; an unknown commit state is surfaced.
                Err(e) if is_conflict(&e) && attempt < self.max_attempts => continue,
                Err(e) => return Err(e),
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
    ) -> Result<MutationOutcome> {
        let table = self.catalog.load_table(ident).await?;
        let Some(current) = table.metadata().current_snapshot().cloned() else {
            return Ok(MutationOutcome::default());
        };
        let indexes = registry::list_indexes(table.metadata())?;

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
        let mut rows: Vec<RecordBatch> = Vec::new();
        let mut count = 0u64;
        let mut sink = |b: RecordBatch| -> Result<()> {
            let b = match filter {
                None => b,
                Some(f) => {
                    let mask = f(&b)?;
                    // NULL = no match (SQL semantics).
                    let mask: BooleanArray = mask.iter().map(|v| Some(v == Some(true))).collect();
                    arrow_select::filter::filter_record_batch(&b, &mask).map_err(ext("apply row filter"))?
                }
            };
            let files = to_string_array(b.column_by_name(OUT_FILE).ok_or_else(|| unexpected("_file"))?)?;
            let pos = b
                .column_by_name(OUT_POS)
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>().cloned())
                .ok_or_else(|| unexpected("_pos"))?;
            for i in 0..b.num_rows() {
                if by_file.entry(files.value(i).to_string()).or_default().insert(pos.value(i)) {
                    count += 1;
                }
            }
            if transform.is_some() && b.num_rows() > 0 {
                rows.push(b);
            }
            Ok(())
        };
        let tasks = self
            .matched_rows(&table, current.snapshot_id(), selection, &indexes, &read_cols, &mut sink)
            .await?;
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
        let written = write_deletes(&table, deletes).await?;

        let mut snap = SnapshotBuilder::new(&table);
        snap.add_delete_files(written.added).remove_delete_files(written.removed);

        // 3. New rows.
        let mut new_files = Vec::new();
        if let Some(t) = transform {
            let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
            let mut updated = Vec::with_capacity(rows.len());
            for b in &rows {
                let input = conform(b, &arrow)?;
                let out = t(&input)?;
                if out.num_rows() != input.num_rows() {
                    return Err(invalid("update transform must return one row per input row"));
                }
                updated.push(conform(&out, &arrow)?);
            }
            new_files = write_data_files(&table, updated).await?;
            snap.add_data_files(table.metadata().default_partition_spec_id(), new_files.clone());
        }

        // 4. Index maintenance + commit.
        let new_id = snap.snapshot_id();
        let index_entries = commit_with_indexes(
            self.catalog.as_ref(),
            self.committer.as_ref(),
            &table,
            IndexSync::At(current.snapshot_id()),
            &indexes,
            snap,
            &new_files,
        )
        .await?;
        Ok(MutationOutcome {
            rows: count,
            snapshot_id: Some(new_id),
            index_entries,
            attempts: 0,
        })
    }

    /// Feed rows of the selection (`cols` + `_file` + `_pos`) to `sink`; return the planned
    /// live tasks of the files they may live in.
    async fn matched_rows(
        &self,
        table: &Table,
        snapshot_id: i64,
        selection: &Selection,
        indexes: &BTreeMap<String, IndexDefinition>,
        cols: &[String],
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
                };
                let r = lookup_impl(self.catalog.as_ref(), &self.cache, table, &[probe], IndexCombine::And, Some(&proj), true, None).await?;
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
pub(crate) async fn commit_with_indexes(
    catalog: &dyn Catalog,
    committer: &dyn TableCommitter,
    table: &Table,
    sync: IndexSync,
    indexes: &BTreeMap<String, IndexDefinition>,
    mut snap: SnapshotBuilder<'_>,
    new_files: &[DataFile],
) -> Result<u64> {
    let new_seq = snap.sequence_number();
    let new_id = snap.snapshot_id();
    let advancing: Vec<IndexDefinition> = indexes
        .values()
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
            catalog.load_table(&ident).await
        }))
        .await?;
        let written = index_new_files_all(table, &advancing, &tables, new_files, new_seq).await?;
        tables.into_iter().zip(written).collect::<Vec<_>>()
    };
    let mut index_changes = Vec::new();
    let mut index_entries = 0;
    let mut produced = produced.into_iter();
    for mut def in advancing {
        if let Some((index_table, (files, n))) = produced.next() {
            index_entries += n;
            if !files.is_empty() {
                let mut isnap = SnapshotBuilder::new(&index_table);
                isnap.add_data_files(index_table.metadata().default_partition_spec_id(), files);
                index_changes.push(isnap.build().await?);
            }
        }
        def.synced_snapshot_id = Some(new_id);
        def.synced_sequence_number = new_seq;
        snap.add_update(TableUpdate::SetProperties {
            updates: HashMap::from([(def.property_key(), def.to_property_value()?)]),
        });
    }
    let base_change = snap.build().await?;
    match commit_changes(committer, index_changes, base_change).await {
        Ok(()) => Ok(index_entries),
        // The commit may have been applied although we got an error (lost response,
        // retried request answered with 409): check for our snapshot id first.
        Err(_) if snapshot_landed(catalog, table.identifier(), new_id).await => Ok(index_entries),
        Err(e) => Err(e),
    }
}

/// Whether snapshot `id` is in the table's `main` history (= our commit was applied).
pub(crate) async fn snapshot_landed(catalog: &dyn Catalog, ident: &TableIdent, id: i64) -> bool {
    let Ok(t) = catalog.load_table(ident).await else { return false };
    let Some(cur) = t.metadata().current_snapshot_id() else { return false };
    iceberg::util::snapshot::ancestors_of(&t.metadata_ref(), cur).any(|s| s.snapshot_id() == id)
}

async fn commit_changes(committer: &dyn TableCommitter, index_changes: Vec<TableChange>, base: TableChange) -> Result<()> {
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
pub(crate) async fn write_data_files(table: &Table, batches: Vec<RecordBatch>) -> Result<Vec<DataFile>> {
    let schema = table.metadata().current_schema().clone();
    let spec = table.metadata().default_partition_spec().clone();
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(WriterProperties::builder().build(), schema.clone()),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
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

/// Index entries for freshly written data files. Each file is opened once and every indexed
/// key column is projected from that read. The row ordinal in the file is the position.
async fn index_new_files_all(
    base: &Table,
    defs: &[IndexDefinition],
    index_tables: &[Table],
    files: &[DataFile],
    seq: i64,
) -> Result<Vec<(Vec<DataFile>, u64)>> {
    let mut writers = Vec::with_capacity(defs.len());
    for index_table in index_tables {
        writers.push(IndexEntryWriter::new(index_table)?);
    }
    for f in files {
        let input = base.file_io().new_input(f.file_path())?;
        let reader = ArrowFileReader::new(FileMetadata { size: f.file_size_in_bytes() }, input.reader().await?);
        let builder = ParquetRecordBatchStreamBuilder::new(reader).await.map_err(ext("open new data file"))?;
        let mut roots = Vec::with_capacity(defs.len());
        for def in defs {
            let root = builder
                .schema()
                .fields()
                .iter()
                .position(|x| field_id(x) == Some(def.column_field_id))
                .ok_or_else(|| unexpected("indexed column missing in new data file"))?;
            if !roots.contains(&root) {
                roots.push(root);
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
            let paths: ArrayRef = Arc::new(StringArray::from(vec![f.file_path(); n]));
            let positions: ArrayRef = Arc::new(Int64Array::from_iter_values(pos..pos + n as i64));
            let seqs: ArrayRef = Arc::new(Int64Array::from(vec![seq; n]));
            for (writer, def) in writers.iter_mut().zip(defs) {
                let key = batch
                    .columns()
                    .iter()
                    .zip(batch.schema().fields())
                    .find(|(_, field)| field_id(field) == Some(def.column_field_id))
                    .map(|(col, _)| col.clone())
                    .ok_or_else(|| unexpected("indexed column missing in new data file"))?;
                writer.write(&key, paths.clone(), positions.clone(), seqs.clone()).await?;
            }
            pos += n as i64;
        }
    }
    let mut out = Vec::with_capacity(writers.len());
    for writer in writers {
        out.push(writer.close().await?);
    }
    Ok(out)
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
