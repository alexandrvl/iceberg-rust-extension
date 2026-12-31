//! Phase 4: maintenance of base tables and their index tables.
//!
//! * [`Maintenance::compact_index`] — file-count fold. Rewrites buckets with more than
//!   [`INDEX_BUCKET_FILE_LIMIT`] files and drops dead pointers inside those buckets.
//!   Thinner buckets are not opened. Writer commits only append new index files.
//! * [`Maintenance::compact_index_dead`] — dead-pointer sweep. Reads `(file_path, pos, seq)`
//!   from every bucket, then rewrites only buckets that contain a dead row. The post-write
//!   hook does not call this.
//!   Pointers are immutable, so an entry dead at the synced snapshot stays dead (a rollback
//!   past it makes the index non-ancestral, which forces a rebuild anyway).
//! * [`Maintenance::compact_data_files`] — rewrites base data files that carry deletes (and
//!   optionally small files) into new files with the deletes applied, removing the old files
//!   and their file-scoped delete files (DVs) in one `replace` snapshot. *Pointer remap*:
//!   every index synced to the current snapshot gets entries for the new files and its
//!   `synced_snapshot_id` advanced in the same base commit, exactly like an UPDATE. The old
//!   pointers become stale (dropped at lookup) and are purged by `compact_index`.
//! * [`Maintenance::expire_snapshots`] — refreshes all indexes first (so no index stays
//!   synced to a snapshot that is about to be expired), then expires snapshots of the base
//!   table and of every index table.
//!
//! * [`Maintenance::remove_orphan_files`] — deletes files under the table locations of the
//!   base table and its index tables that no snapshot, manifest or metadata file references
//!   (left by failed or uncertain commits, no-op compactions, expired snapshots), once they
//!   are older than a safety window. `FileIO` cannot list in iceberg 0.11, so listing goes
//!   through a [`FileLister`] ([`LocalFileLister`] for local paths).
//!
//! All commits that remove files go through a [`TableCommitter`] with
//! `assert-ref-snapshot-id`, so concurrent writers turn into conflicts that are re-planned.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch};
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::{ArrowReaderBuilder, schema_to_arrow_schema};
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataContentType, Datum, Literal, Struct, Transform};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::transform::create_transform_function;
use iceberg::{Catalog, Result, Runtime, TableIdent};
use roaring::RoaringTreemap;

use crate::arrow_util::{ParquetWriterConfig, conform, to_string_array};
use crate::commit::{TableCommitter, is_conflict};
use crate::deletes::{DeleteResolver, DvCache};
use crate::error::{ext, feature, invalid, unexpected};
use crate::manager::{IndexEntryWriter, IndexManager, RefreshOutcome, synced_is_ancestor};
use crate::mutate::{IndexSync, commit_with_indexes, write_data_files_with_config};
use crate::registry::{self, IndexDefinition, PartitionStrategy};
use crate::schema::{COL_FILE, COL_KEY, COL_POS, COL_SEQ, task_partition_key};
use crate::snapshot::{DeleteFileKey, MANIFEST_BINPACK_MIN_MANIFESTS, SnapshotBuilder};

/// Files whose delete sets are resolved concurrently.
const DELETE_RESOLVE_CONCURRENCY: usize = 16;

/// Sibling index compactions and expirations polled at once. Each touches its own table.
const INDEX_MAINT_CONCURRENCY: usize = 4;

pub use crate::manager::INDEX_BUCKET_FILE_LIMIT;

/// Result of [`Maintenance::compact_index`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexCompaction {
    pub entries_before: u64,
    pub entries_after: u64,
    pub files_before: usize,
    pub files_after: usize,
    /// Buckets rewritten by this call. A bucket at or under the file limit, or with no dead
    /// row on a sweep, is not counted.
    pub buckets_rewritten: usize,
    /// Index files left on their existing paths.
    pub files_kept: usize,
    /// Index files removed because their bucket was rewritten.
    pub files_rewritten: usize,
    /// `false` when this call made no commit.
    pub committed: bool,
}

/// How many leading files stay strictly under `target`. A file at the target is
/// not an input. The running sum stops before the next file would pass it.
fn take_under_target(sizes: impl IntoIterator<Item = u64>, target: u64) -> usize {
    if target == 0 {
        return 0;
    }
    let mut used = 0u64;
    let mut n = 0usize;
    for size in sizes {
        if size >= target || (n > 0 && used.saturating_add(size) > target) {
            break;
        }
        used = used.saturating_add(size);
        n += 1;
    }
    n
}

/// How many leading files fit in `max_bytes`. `None` and `Some(0)` are no cap.
/// The first file is kept even when it is larger than the cap, so one oversized
/// file with deletes is still rewritten.
fn take_within_bytes(sizes: impl IntoIterator<Item = u64>, max_bytes: Option<u64>) -> usize {
    let Some(cap) = max_bytes.filter(|n| *n > 0) else {
        return sizes.into_iter().count();
    };
    let mut used = 0u64;
    let mut n = 0usize;
    for size in sizes {
        if n > 0 && used.saturating_add(size) > cap {
            break;
        }
        used = used.saturating_add(size);
        n += 1;
    }
    n
}

/// How [`DataCompactionOptions::max_files`] picks among eligible files.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RewriteOrder {
    /// Most attached delete files first, then smallest data file.
    #[default]
    DeletesDesc,
    /// Smallest data file first, then most deletes.
    SizeAsc,
}

/// Options for [`Maintenance::compact_data_files`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataCompactionOptions {
    /// Rewrite files that have position deletes / DVs / equality deletes.
    pub rewrite_files_with_deletes: bool,
    /// `Some` turns on a size pack. The cutoff is the table's `write.target-file-size-bytes`
    /// (512 MiB when the property is absent), not this number. `None` disables the pack.
    /// Files added by the current snapshot are not inputs. A group stops before the next
    /// file would pass the target.
    pub small_file_bytes: Option<u64>,
    /// Cap files rewritten in this commit. `None` rewrites every eligible file.
    pub max_files: Option<usize>,
    /// Cap input bytes in this commit. `None` and `Some(0)` are no cap.
    /// The first eligible file is kept even when it is larger than the cap.
    pub max_bytes: Option<u64>,
    /// Order used when [`Self::max_files`] truncates the eligible set.
    pub rewrite_order: RewriteOrder,
    /// Always include these data-file paths (a dominant file with no page index).
    pub force_paths: Vec<String>,
}

impl Default for DataCompactionOptions {
    fn default() -> Self {
        Self {
            rewrite_files_with_deletes: true,
            small_file_bytes: None,
            max_files: None,
            max_bytes: None,
            rewrite_order: RewriteOrder::DeletesDesc,
            force_paths: Vec::new(),
        }
    }
}

/// Result of [`Maintenance::compact_data_files`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DataCompaction {
    pub files_removed: usize,
    pub files_added: usize,
    pub delete_files_removed: usize,
    /// Live rows rewritten.
    pub rows: u64,
    /// Index entries written for the new files (pointer remap), over all synced indexes.
    pub index_entries: u64,
    pub snapshot_id: Option<i64>,
    /// The new data file was built by copying Parquet columns. Deletes stay on the decode path.
    pub zero_copy: bool,
}

/// Result of [`Maintenance::rewrite_manifests`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ManifestRewrite {
    pub manifests_before: usize,
    pub manifests_after: usize,
    pub committed: bool,
}

/// Options for [`Maintenance::expire_snapshots`]; unset fields use the table properties
/// (`history.expire.*`), like `Transaction::expire_snapshots`.
#[derive(Debug, Clone, Default)]
pub struct ExpireOptions {
    pub older_than_ms: Option<i64>,
    pub retain_last: Option<usize>,
}

/// Result of [`Maintenance::drop_partition`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartitionDrop {
    pub base_files_removed: usize,
    pub index_files_removed: usize,
}

/// Result of [`Maintenance::expire_snapshots`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExpireOutcome {
    pub base_expired: usize,
    pub index_expired: usize,
    pub refreshed: Vec<(String, RefreshOutcome)>,
}

/// Maintenance operations on tables of one catalog.
pub struct Maintenance {
    catalog: Arc<dyn Catalog>,
    committer: Arc<dyn TableCommitter>,
    max_attempts: u32,
    index_ring_depth: usize,
    parquet_configs: HashMap<TableIdent, ParquetWriterConfig>,
}

impl std::fmt::Debug for Maintenance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Maintenance").field("committer", &self.committer).finish()
    }
}

impl Maintenance {
    /// Maintenance helper that commits through `committer`.
    pub fn new(catalog: Arc<dyn Catalog>, committer: Arc<dyn TableCommitter>) -> Self {
        Self {
            catalog,
            committer,
            max_attempts: 4,
            index_ring_depth: crate::manager::DEFAULT_INDEX_RING_DEPTH,
            parquet_configs: HashMap::new(),
        }
    }

    pub fn with_max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = n.max(1);
        self
    }

    /// Index Parquet uploads in flight during compaction and the index rewrite inside data
    /// compaction. Clamped to `1..=MAX_INDEX_RING_DEPTH`.
    pub fn with_index_ring_depth(mut self, depth: usize) -> Self {
        self.index_ring_depth = crate::manager::clamp_index_ring_depth(depth);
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

    /// Remove one base partition and the aligned index files for that partition value.
    ///
    /// Matches files by partition tuple (not column min/max bounds), so every file in the
    /// partition is removed even when timestamps within that day differ from `value`.
    /// Requires `column` to be a partition source on the default spec with an exact-drop
    /// transform (`identity`, `year`, `month`, `day`, or `hour`).
    ///
    /// Writes no Parquet. Global indexes are left in place; their dead pointers wait for
    /// [`Self::compact_index_dead`]. Base is ordered before aligned indexes so a crash
    /// mid-commit on a non-atomic committer leaves stale pointers (safely ignored at read
    /// time) rather than missing pointers for live base files. `RestCommitter` sends all
    /// table changes in one atomic request.
    ///
    /// # Errors
    ///
    /// Returns an error when `column` is not an exact-drop partition source, a catalog read
    /// fails, or the commit conflicts after retries or leaves the commit state unknown.
    pub async fn drop_partition(&self, base: &TableIdent, column: &str, value: Datum) -> Result<PartitionDrop> {
        self.retry(|| self.drop_partition_once(base, column, &value)).await
    }

    async fn drop_partition_once(&self, base: &TableIdent, column: &str, value: &Datum) -> Result<PartitionDrop> {
        let table = self.catalog.load_table(base).await?;
        let schema = table.metadata().current_schema();
        let field = schema
            .field_by_name(column)
            .ok_or_else(|| invalid(format!("partition column {column} not found on {base}")))?;
        let spec = table.metadata().default_partition_spec();
        let mut targets: Vec<(i32, Transform, Option<Literal>)> = Vec::new();
        for pf in spec.fields() {
            if pf.source_id != field.id || pf.transform == Transform::Void {
                continue;
            }
            match pf.transform {
                Transform::Identity | Transform::Year | Transform::Month | Transform::Day | Transform::Hour => {}
                other => {
                    return Err(invalid(format!("drop_partition does not support transform {other} on column {column}")));
                }
            }
            let transformed = create_transform_function(&pf.transform)?
                .transform_literal(value)?
                .map(|d| Literal::Primitive(d.literal().clone()));
            targets.push((pf.source_id, pf.transform, transformed));
        }
        if targets.is_empty() {
            return Err(invalid(format!("column {column} is not a partition source of {base}")));
        }

        let base_tasks: Vec<FileScanTask> = if let Some(current) = table.metadata().current_snapshot() {
            table
                .scan()
                .snapshot_id(current.snapshot_id())
                .select_empty()
                .build()?
                .plan_files()
                .await?
                .try_collect()
                .await?
        } else {
            Vec::new()
        };
        let mut base_paths = Vec::new();
        for task in &base_tasks {
            let mut matched = true;
            for (source_id, transform, expected) in &targets {
                if !partition_field_matches(task, *source_id, *transform, expected.as_ref())? {
                    matched = false;
                    break;
                }
            }
            if matched {
                base_paths.push(task.data_file_path().to_string());
            }
        }
        base_paths.sort();
        base_paths.dedup();
        let mut changes = Vec::new();
        let mut landed = Vec::new();
        if !base_paths.is_empty() {
            let mut snap = SnapshotBuilder::new(&table);
            let id = snap.snapshot_id();
            snap.remove_data_files(base_paths.iter().cloned());
            changes.push(snap.build().await?);
            landed.push((base.clone(), id));
        }
        let mut index_files_removed = 0usize;
        for def in registry::list_indexes(table.metadata())?.into_values() {
            if def.strategy != PartitionStrategy::Aligned || !def.is_maintained() {
                continue;
            }
            let idx_targets: Vec<(i32, Transform, Option<Literal>)> = targets
                .iter()
                .filter_map(|(_, transform, expected)| {
                    def.partition_sources
                        .iter()
                        .find(|s| s.field_id == field.id && s.transform == *transform)
                        .map(|s| (s.index_field_id, s.transform, expected.clone()))
                })
                .collect();
            if idx_targets.is_empty() {
                continue;
            }
            let idx_ident = def.index_ident()?;
            let idx = self.catalog.load_table(&idx_ident).await?;
            let Some(idx_snap) = idx.metadata().current_snapshot() else {
                continue;
            };
            let tasks: Vec<FileScanTask> = idx
                .scan()
                .snapshot_id(idx_snap.snapshot_id())
                .select_empty()
                .build()?
                .plan_files()
                .await?
                .try_collect()
                .await?;
            let mut paths = Vec::new();
            for task in &tasks {
                let mut matched = true;
                for (source_id, transform, expected) in &idx_targets {
                    if !partition_field_matches(task, *source_id, *transform, expected.as_ref())? {
                        matched = false;
                        break;
                    }
                }
                if matched {
                    paths.push(task.data_file_path().to_string());
                }
            }
            paths.sort();
            paths.dedup();
            if paths.is_empty() {
                continue;
            }
            index_files_removed += paths.len();
            let mut snap = SnapshotBuilder::new(&idx);
            let id = snap.snapshot_id();
            snap.remove_data_files(paths);
            changes.push(snap.build().await?);
            landed.push((idx_ident, id));
        }
        if changes.is_empty() {
            return Ok(PartitionDrop {
                base_files_removed: 0,
                index_files_removed: 0,
            });
        }
        match self.committer.commit(changes).await {
            Ok(()) => {}
            Err(e) => {
                let mut all_landed = true;
                for (ident, id) in &landed {
                    if !crate::mutate::snapshot_landed(self.catalog.as_ref(), ident, *id).await {
                        all_landed = false;
                        break;
                    }
                }
                if !all_landed {
                    return Err(e);
                }
            }
        }
        Ok(PartitionDrop {
            base_files_removed: base_paths.len(),
            index_files_removed,
        })
    }

    async fn retry<T, F, Fut>(&self, mut f: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let mut attempt = 0;
        loop {
            attempt += 1;
            match f().await {
                Err(e) if is_conflict(&e) && attempt < self.max_attempts => continue,
                r => return r,
            }
        }
    }

    // ---------------------------------------------------------------- index compaction

    /// Rewrite every index of `base`, up to [`INDEX_MAINT_CONCURRENCY`] at a time.
    /// Each index commits on its own; a conflict retries that index only.
    ///
    /// # Errors
    ///
    /// Returns an error when indexes cannot be listed or an index rewrite fails.
    pub async fn compact_indexes(&self, base: &TableIdent) -> Result<BTreeMap<String, IndexCompaction>> {
        let names: Vec<String> = IndexManager::new(self.catalog.clone())
            .list_indexes(base)
            .await?
            .into_iter()
            .map(|d| d.name)
            .collect();
        let results = futures::stream::iter(names)
            .map(|name| async move {
                let stats = self.compact_index(base, &name).await?;
                Ok::<_, iceberg::Error>((name, stats))
            })
            .buffer_unordered(INDEX_MAINT_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;
        Ok(results.into_iter().collect())
    }

    /// Rewrite buckets of index `name` that already have more than [`INDEX_BUCKET_FILE_LIMIT`]
    /// files. Dead pointers in those buckets are dropped. Other buckets keep their paths.
    /// No commit when every bucket is at or under the limit.
    ///
    /// # Errors
    ///
    /// Returns an error when the index is missing, a file read fails, or the commit
    /// conflicts after retries or leaves the commit state unknown.
    pub async fn compact_index(&self, base: &TableIdent, name: &str) -> Result<IndexCompaction> {
        self.retry(|| self.compact_index_once(base, name, IndexRewrite::FatBuckets)).await
    }

    /// Rewrite buckets of index `name` that contain a pointer dead at the synced snapshot.
    /// Pass 1 reads `(file_path, pos, seq)` and does not keep the batches. Pass 2 rewrites
    /// only the dirty buckets. No commit when every pointer is live or newer than the sync point.
    ///
    /// # Errors
    ///
    /// Returns an error when the index is missing, a file read fails, or the commit
    /// conflicts after retries or leaves the commit state unknown.
    pub async fn compact_index_dead(&self, base: &TableIdent, name: &str) -> Result<IndexCompaction> {
        self.retry(|| self.compact_index_once(base, name, IndexRewrite::DeadSweep)).await
    }

    async fn compact_index_once(&self, base: &TableIdent, name: &str, mode: IndexRewrite) -> Result<IndexCompaction> {
        let table = self.catalog.load_table(base).await?;
        let def = registry::get_index(table.metadata(), name)?.ok_or_else(|| invalid(format!("index {name} not found on {base}")))?;
        let index_table = crate::manager::ensure_index_v3(self.catalog.as_ref(), self.catalog.load_table(&def.index_ident()?).await?).await?;
        let Some(index_snapshot) = index_table.metadata().current_snapshot().cloned() else {
            return Ok(IndexCompaction::default());
        };
        let live = live_positions(&table, &def).await?;
        let snapshot_id = index_snapshot.snapshot_id();
        let mut wide_cols = vec![COL_KEY, COL_FILE, COL_POS, COL_SEQ];
        wide_cols.extend(def.included.iter().map(|c| c.name.as_str()));
        wide_cols.extend(crate::schema::extra_partition_sources(&def).into_iter().map(|s| s.name.as_str()));

        let selected = match mode {
            IndexRewrite::FatBuckets => {
                let tasks = plan_index_files(&index_table, snapshot_id, &wide_cols).await?;
                let groups = group_index_buckets(tasks);
                let stats = index_file_stats(&groups);
                let ids: HashSet<Option<Struct>> = groups
                    .iter()
                    .filter(|(_, g)| g.paths.len() > INDEX_BUCKET_FILE_LIMIT)
                    .map(|(id, _)| id.clone())
                    .collect();
                if ids.is_empty() {
                    return Ok(idle_compaction(stats));
                }
                (groups, ids, stats)
            }
            IndexRewrite::DeadSweep => {
                let narrow = plan_index_files(&index_table, snapshot_id, &[COL_FILE, COL_POS, COL_SEQ]).await?;
                let groups = group_index_buckets(narrow);
                let stats = index_file_stats(&groups);
                let mut dirty = HashSet::new();
                for (id, group) in &groups {
                    if bucket_has_dead_row(&index_table, &group.tasks, def.synced_sequence_number, &live, table.metadata().location()).await? {
                        dirty.insert(id.clone());
                    }
                }
                if dirty.is_empty() {
                    return Ok(idle_compaction(stats));
                }
                let wide = plan_index_files(&index_table, snapshot_id, &wide_cols).await?;
                (group_index_buckets(wide), dirty, stats)
            }
        };
        let (groups, ids, file_stats) = selected;
        self.rewrite_index_buckets(&index_table, &def, &live, groups, ids, file_stats, table.metadata().location())
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn rewrite_index_buckets(
        &self,
        index_table: &Table,
        def: &IndexDefinition,
        live: &LivePositions,
        groups: HashMap<Option<Struct>, IndexBucket>,
        selected: HashSet<Option<Struct>>,
        file_stats: IndexFileStats,
        base_location: &str,
    ) -> Result<IndexCompaction> {
        let mut tasks = Vec::new();
        let mut removed = Vec::new();
        for (id, group) in groups {
            if selected.contains(&id) {
                removed.extend(group.paths);
                tasks.extend(group.tasks);
            }
        }
        removed.sort();
        removed.dedup();
        let synced_seq = def.synced_sequence_number;
        let mut writer = IndexEntryWriter::new(index_table)?
            .with_ring_depth(self.index_ring_depth)
            .with_base_location(base_location);
        let mut stream = ArrowReaderBuilder::new(index_table.file_io().clone(), Runtime::current())
            .with_data_file_concurrency_limit(INDEX_BUCKET_FILE_LIMIT)
            .build()
            .read(futures::stream::iter(tasks.into_iter().map(Ok)).boxed())?
            .stream();
        let mut entries_before = 0u64;
        let mut dead = 0u64;
        while let Some(b) = stream.try_next().await? {
            entries_before += b.num_rows() as u64;
            let keep = keep_index_rows(&b, synced_seq, live, base_location)?;
            dead += keep.iter().filter(|k| *k != Some(true)).count() as u64;
            let b = arrow_select::filter::filter_record_batch(&b, &keep).map_err(ext("filter index entries"))?;
            if b.num_rows() == 0 {
                continue;
            }
            let col = |n: &str| b.column_by_name(n).cloned().ok_or_else(|| unexpected(n.to_string()));
            let files = Arc::new(to_string_array(&col(COL_FILE)?)?);
            let mut includes: Vec<ArrayRef> = def
                .included
                .iter()
                .map(|c| b.column_by_name(&c.name).cloned().ok_or_else(|| unexpected(c.name.clone())))
                .collect::<Result<_>>()?;
            for src in crate::schema::extra_partition_sources(def) {
                includes.push(b.column_by_name(&src.name).cloned().ok_or_else(|| unexpected(src.name.clone()))?);
            }
            writer.write_with(&col(COL_KEY)?, files, col(COL_POS)?, col(COL_SEQ)?, &includes).await?;
        }
        let (new_files, entries_after) = writer.close().await?;
        if entries_after + dead != entries_before {
            return Err(unexpected(format!(
                "index compaction of {}: {entries_before} entries read, {dead} dead, {entries_after} written",
                def.name
            )));
        }
        let mut stats = IndexCompaction {
            entries_before,
            entries_after,
            files_before: file_stats.files,
            files_after: file_stats.files - removed.len() + new_files.len(),
            buckets_rewritten: selected.len(),
            files_kept: file_stats.files - removed.len(),
            files_rewritten: removed.len(),
            committed: false,
        };
        let mut snap = SnapshotBuilder::new(index_table);
        snap.remove_data_files(removed)
            .add_data_files(index_table.metadata().default_partition_spec_id(), new_files)
            .set_summary_property("ext.index.compaction", "true");
        let id = snap.snapshot_id();
        let change = snap.build().await?;
        match self.committer.commit(vec![change]).await {
            Ok(()) => {}
            Err(_) if crate::mutate::snapshot_landed(self.catalog.as_ref(), index_table.identifier(), id).await => {}
            Err(e) => return Err(e),
        }
        stats.committed = true;
        Ok(stats)
    }

    // ---------------------------------------------------------------- data compaction

    /// Rewrite data files with deletes (and optionally small files) of `base`, remapping
    /// synced indexes to the new files.
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded, a rewrite fails, or the commit
    /// conflicts after retries or leaves the commit state unknown.
    pub async fn compact_data_files(&self, base: &TableIdent, opts: DataCompactionOptions) -> Result<DataCompaction> {
        self.retry(|| self.compact_data_once(base, &opts)).await
    }

    /// Pack small manifests of `base` into fewer list entries. No data-file rewrite.
    /// No-op when the list is at most [`MANIFEST_BINPACK_MIN_MANIFESTS`] long.
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded, manifests cannot be rewritten, or
    /// the commit conflicts after retries or leaves the commit state unknown.
    pub async fn rewrite_manifests(&self, base: &TableIdent) -> Result<ManifestRewrite> {
        self.retry(|| self.rewrite_manifests_once(base)).await
    }

    async fn rewrite_manifests_once(&self, base: &TableIdent) -> Result<ManifestRewrite> {
        let table = self.catalog.load_table(base).await?;
        let Some(current) = table.metadata().current_snapshot().cloned() else {
            return Ok(ManifestRewrite::default());
        };
        let before = table.manifest_list_reader(&current).load().await?.entries().len();
        if before <= MANIFEST_BINPACK_MIN_MANIFESTS {
            return Ok(ManifestRewrite {
                manifests_before: before,
                manifests_after: before,
                committed: false,
            });
        }
        let mut snap = SnapshotBuilder::new(&table);
        snap.with_manifest_binpack(true);
        snap.set_summary_property("ext.manifest.rewrite", "true");
        let id = snap.snapshot_id();
        let change = snap.build().await?;
        match self.committer.commit(vec![change]).await {
            Ok(()) => {}
            Err(_) if crate::mutate::snapshot_landed(self.catalog.as_ref(), base, id).await => {}
            Err(e) => return Err(e),
        }
        let table = self.catalog.load_table(base).await?;
        let after = match table.metadata().current_snapshot() {
            Some(s) => table.manifest_list_reader(s).load().await?.entries().len(),
            None => 0,
        };
        Ok(ManifestRewrite {
            manifests_before: before,
            manifests_after: after,
            committed: true,
        })
    }

    async fn compact_data_once(&self, base: &TableIdent, opts: &DataCompactionOptions) -> Result<DataCompaction> {
        let table = self.catalog.load_table(base).await?;
        let Some(current) = table.metadata().current_snapshot().cloned() else {
            return Ok(DataCompaction::default());
        };
        let schema = table.metadata().current_schema().clone();
        let cols: Vec<String> = schema.as_struct().fields().iter().map(|f| f.name.clone()).collect();
        let tasks: Vec<FileScanTask> = table
            .scan()
            .snapshot_id(current.snapshot_id())
            .select(cols.iter().map(String::as_str))
            .build()?
            .plan_files()
            .await?
            .try_collect()
            .await?;

        // Delete file -> live data files it applies to (for partition-scoped v2 deletes).
        let mut applies_to: HashMap<DeleteFileKey, HashSet<String>> = HashMap::new();
        for t in &tasks {
            for d in t.deletes() {
                applies_to
                    .entry((d.file_path.clone(), d.referenced_data_file.clone()))
                    .or_default()
                    .insert(t.data_file_path().to_string());
            }
        }
        let target = crate::arrow_util::target_file_size_bytes(&table, None);
        let current_seq = current.sequence_number();
        let force: HashSet<&str> = opts.force_paths.iter().map(String::as_str).collect();
        let mut chosen: Vec<FileScanTask> = Vec::new();
        let mut small: Vec<FileScanTask> = Vec::new();
        for t in tasks {
            if force.contains(t.data_file_path()) {
                chosen.push(t);
            } else if opts.rewrite_files_with_deletes && !t.deletes().is_empty() {
                // Size does not gate a delete pass. The file this pass writes has no
                // deletes, so the next tick does not select it.
                chosen.push(t);
            } else if opts.small_file_bytes.is_some() && t.file_size_in_bytes() < target && t.data_sequence_number() != Some(current_seq) {
                // Size pack: strictly under the target, and not a file this snapshot just added.
                small.push(t);
            }
        }
        small.sort_by_key(|t| t.file_size_in_bytes());
        let fit = take_under_target(small.iter().map(|t| t.file_size_in_bytes()), target);
        small.truncate(fit);
        if small.len() >= 2 || (!small.is_empty() && !chosen.is_empty()) {
            chosen.append(&mut small);
        }
        match opts.rewrite_order {
            RewriteOrder::DeletesDesc => {
                chosen.sort_by(|a, b| {
                    b.deletes()
                        .len()
                        .cmp(&a.deletes().len())
                        .then(a.file_size_in_bytes().cmp(&b.file_size_in_bytes()))
                });
            }
            RewriteOrder::SizeAsc => {
                chosen.sort_by(|a, b| {
                    a.file_size_in_bytes()
                        .cmp(&b.file_size_in_bytes())
                        .then(b.deletes().len().cmp(&a.deletes().len()))
                });
            }
        }
        chosen = keep_one_partition(chosen, opts.max_files, !opts.force_paths.is_empty(), opts.rewrite_order);
        let keep = take_within_bytes(chosen.iter().map(|t| t.file_size_in_bytes()), opts.max_bytes);
        chosen.truncate(keep);
        // Removing a file requires reading all of it: refuse split tasks (byte ranges)
        // instead of silently losing the rows outside the planned range.
        if let Some(t) = chosen.iter().find(|t| t.start() != 0 || t.length() != t.file_size_in_bytes()) {
            return Err(feature(format!(
                "data compaction needs whole-file scan tasks, got a split of {}",
                t.data_file_path()
            )));
        }
        let mut seen = HashSet::new();
        chosen.retain(|t| seen.insert(t.data_file_path().to_string()));
        if chosen.is_empty() {
            return Ok(DataCompaction::default());
        }

        if chosen.iter().all(|t| t.deletes().is_empty())
            && let Some(packed) = crate::splice::try_pack(&table, &chosen).await?
        {
            let removed_files: Vec<String> = chosen.iter().map(|t| t.data_file_path().to_string()).collect();
            let rows = packed.rows;
            let new_files = vec![packed.file];
            let mut snap = SnapshotBuilder::new(&table);
            let snapshot_id = snap.snapshot_id();
            snap.remove_data_files(removed_files)
                .add_data_files(packed.spec_id, new_files.clone())
                .set_summary_property("ext.data.compaction", "true");
            let indexes = registry::list_indexes(table.metadata())?;
            let index_entries = commit_with_indexes(
                self.catalog.as_ref(),
                self.committer.as_ref(),
                &table,
                IndexSync::At(current.snapshot_id()),
                &indexes,
                snap,
                &new_files,
                None,
                self.index_ring_depth,
                Some(crate::mutate::PointerRemap {
                    offsets: &packed.offsets,
                    new_path: new_files[0].file_path(),
                }),
            )
            .await?;
            return Ok(DataCompaction {
                files_removed: chosen.len(),
                files_added: new_files.len(),
                delete_files_removed: 0,
                rows,
                index_entries,
                snapshot_id: Some(snapshot_id),
                zero_copy: true,
            });
        }

        let expected_live = path_scoped_live_rows(&table, &chosen).await?;
        let removed_files: Vec<String> = chosen.iter().map(|t| t.data_file_path().to_string()).collect();
        // Position delete files (DVs, file-scoped or partition-scoped) all of whose live data
        // files are rewritten become useless and are removed. Equality deletes stay: they
        // may apply to files written later by the same sequence ordering rules.
        let removed_set: HashSet<&str> = removed_files.iter().map(String::as_str).collect();
        let removed_deletes: HashSet<DeleteFileKey> = chosen
            .iter()
            .flat_map(|t| t.deletes().iter())
            .filter(|d| d.file_type == DataContentType::PositionDeletes)
            .map(|d| (d.file_path.clone(), d.referenced_data_file.clone()))
            .filter(|k| applies_to.get(k).is_some_and(|files| files.iter().all(|f| removed_set.contains(f.as_str()))))
            .collect();

        // Read live rows (the reader applies all deletes, incl. equality deletes).
        let arrow = Arc::new(schema_to_arrow_schema(&schema)?);
        let batches: Vec<RecordBatch> = ArrowReaderBuilder::new(table.file_io().clone(), Runtime::current())
            .build()
            .read(futures::stream::iter(chosen.into_iter().map(Ok)).boxed())?
            .stream()
            .try_collect()
            .await?;
        let batches = batches
            .iter()
            .filter(|b| b.num_rows() > 0)
            .map(|b| conform(b, &arrow))
            .collect::<Result<Vec<_>>>()?;
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        // The Arrow reader is what gets committed. Our resolver counts by file path inside
        // each delete file. A shorter Arrow read means a same-snapshot position delete was
        // applied to a replacement row; committing that would store the loss.
        if let Some(expected) = expected_live
            && rows < expected
        {
            return Err(unexpected(format!(
                "data compaction read {rows} live rows, path-scoped deletes leave {expected}; refusing to commit the loss"
            )));
        }
        let new_files = if batches.is_empty() {
            vec![]
        } else {
            // Decode path only. Zero-copy packs copy the source codec and do not re-encode.
            let parquet_cfg = self.parquet_configs.get(base);
            write_data_files_with_config(&table, batches, true, None, parquet_cfg, true).await?
        };
        crate::sidecar::write_new_files(&table, &new_files).await?;

        let mut snap = SnapshotBuilder::new(&table);
        let snapshot_id = snap.snapshot_id();
        snap.remove_data_files(removed_files.clone())
            .remove_delete_files(removed_deletes.iter().cloned())
            .add_data_files(table.metadata().default_partition_spec_id(), new_files.clone())
            .set_summary_property("ext.data.compaction", "true");
        let indexes = registry::list_indexes(table.metadata())?;
        let index_entries = commit_with_indexes(
            self.catalog.as_ref(),
            self.committer.as_ref(),
            &table,
            IndexSync::At(current.snapshot_id()),
            &indexes,
            snap,
            &new_files,
            None,
            self.index_ring_depth,
            None,
        )
        .await?;
        Ok(DataCompaction {
            files_removed: removed_files.len(),
            files_added: new_files.len(),
            delete_files_removed: removed_deletes.len(),
            rows,
            index_entries,
            snapshot_id: Some(snapshot_id),
            zero_copy: false,
        })
    }

    // ---------------------------------------------------------------- snapshot expiry

    /// Refresh every index of `base`, then expire old snapshots of `base` and its index tables.
    ///
    /// # Errors
    ///
    /// Returns an error when an index refresh, catalog read, or snapshot expiry fails.
    pub async fn expire_snapshots(&self, base: &TableIdent, opts: ExpireOptions) -> Result<ExpireOutcome> {
        let mut out = ExpireOutcome::default();
        let mgr = IndexManager::new(self.catalog.clone());
        for def in mgr.list_indexes(base).await? {
            let r = mgr.refresh_index(base, &def.name).await?;
            out.refreshed.push((def.name.clone(), r));
        }
        out.base_expired = expire(self.catalog.as_ref(), base, &opts).await?;
        let index_idents = mgr.list_indexes(base).await?.into_iter().map(|d| d.index_ident()).collect::<Result<Vec<_>>>()?;
        let catalog = self.catalog.as_ref();
        let opts = &opts;
        out.index_expired = futures::stream::iter(index_idents)
            .map(|ident| async move { expire(catalog, &ident, opts).await })
            .buffer_unordered(INDEX_MAINT_CONCURRENCY)
            .try_fold(0usize, |acc, n| async move { Ok(acc + n) })
            .await?;
        // Defensive: an index whose synced snapshot vanished anyway (concurrent writer)
        // would only be served by scans; rebuild it now.
        let table = self.catalog.load_table(base).await?;
        if let Some(cur) = table.metadata().current_snapshot_id() {
            for def in registry::list_indexes(table.metadata())?.into_values() {
                if !synced_is_ancestor(&table, &def, cur) {
                    let r = mgr.refresh_index(base, &def.name).await?;
                    out.refreshed.push((def.name.clone(), r));
                }
            }
        }
        Ok(out)
    }
}

// ---------------------------------------------------------------- orphan files

/// One listed file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedFile {
    /// Full path as `FileIO` accepts it (same scheme as the table location).
    pub path: String,
    /// Last modification time (ms since epoch); `None` = unknown, never deleted.
    pub modified_ms: Option<i64>,
}

/// Recursive file listing under a location (`FileIO` has no list operation in iceberg 0.11).
#[async_trait::async_trait]
pub trait FileLister: Send + Sync + std::fmt::Debug {
    /// List files under `location`.
    ///
    /// # Errors
    ///
    /// Returns an error when `location` cannot be listed.
    async fn list(&self, location: &str) -> Result<Vec<ListedFile>>;
}

/// [`FileLister`] for `file:` and plain absolute paths.
#[derive(Debug, Default, Clone)]
pub struct LocalFileLister;

#[async_trait::async_trait]
impl FileLister for LocalFileLister {
    async fn list(&self, location: &str) -> Result<Vec<ListedFile>> {
        let (scheme, root) = split_local(location).ok_or_else(|| feature(format!("LocalFileLister cannot list {location}")))?;
        let root = std::path::PathBuf::from(root);
        tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            let mut stack = vec![root];
            while let Some(dir) = stack.pop() {
                let entries = match std::fs::read_dir(&dir) {
                    Ok(e) => e,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(iceberg::Error::new(iceberg::ErrorKind::Unexpected, format!("list {}", dir.display())).with_source(e)),
                };
                for e in entries {
                    let e = e.map_err(ext("list directory"))?;
                    let meta = e.metadata().map_err(ext("stat file"))?;
                    if meta.is_dir() {
                        stack.push(e.path());
                    } else if meta.is_file() {
                        let modified_ms = meta
                            .modified()
                            .ok()
                            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                            .map(|d| d.as_millis() as i64);
                        out.push(ListedFile {
                            path: format!("{scheme}{}", e.path().display()),
                            modified_ms,
                        });
                    }
                }
            }
            Ok(out)
        })
        .await
        .map_err(ext("list task"))?
    }
}

/// Concurrency limit for deleting orphan files from storage.
const ORPHAN_DELETE_CONCURRENCY: usize = 32;

/// [`FileLister`] powered by OpenDAL, supporting S3, MinIO, SeaweedFS, in-memory, and other storage services.
#[cfg(any(feature = "server", feature = "opendal-s3"))]
#[derive(Debug, Clone)]
pub struct OpendalFileLister {
    op: opendal::Operator,
    scheme: String,
    bucket: Option<String>,
}

#[cfg(any(feature = "server", feature = "opendal-s3"))]
impl OpendalFileLister {
    /// Create a new lister for the given operator and URI scheme (e.g. `"s3"`, `"memory"`).
    pub fn new(op: opendal::Operator, scheme: impl Into<String>) -> Self {
        Self {
            op,
            scheme: scheme.into(),
            bucket: None,
        }
    }

    /// Constrain the lister to a specific bucket name.
    pub fn with_bucket(mut self, bucket: impl Into<String>) -> Self {
        self.bucket = Some(bucket.into());
        self
    }

    /// Convenience constructor for S3 storage.
    pub fn s3(op: opendal::Operator, bucket: impl Into<String>) -> Self {
        Self::new(op, "s3").with_bucket(bucket)
    }

    /// Convenience constructor for in-memory testing.
    pub fn memory(op: opendal::Operator) -> Self {
        Self::new(op, "memory")
    }
}

#[cfg(any(feature = "server", feature = "opendal-s3"))]
#[async_trait::async_trait]
impl FileLister for OpendalFileLister {
    async fn list(&self, location: &str) -> Result<Vec<ListedFile>> {
        let (location_scheme, authority, rel_path) = if let Some(parts) = crate::pointer_path::split_uri(location) {
            (parts.scheme, parts.authority, parts.path.trim_start_matches('/'))
        } else if location.starts_with('/') {
            ("file", "", location.trim_start_matches('/'))
        } else {
            return Err(invalid(format!("OpendalFileLister requires a valid URI or absolute path, got {location}")));
        };

        let scheme = if self.scheme.is_empty() { location_scheme } else { &self.scheme };

        if let Some(expected_bucket) = &self.bucket
            && !authority.is_empty()
            && authority != expected_bucket
        {
            return Err(invalid(format!(
                "location bucket '{authority}' does not match lister bucket '{expected_bucket}'"
            )));
        }

        let list_path = if rel_path.is_empty() || rel_path.ends_with('/') {
            rel_path.to_string()
        } else {
            format!("{rel_path}/")
        };

        let mut lister = self
            .op
            .lister_with(&list_path)
            .recursive(true)
            .await
            .map_err(|e| unexpected(format!("failed to list location {location}")).with_source(e))?;

        let is_bare = !location.contains("://");
        let mut out = Vec::new();
        while let Some(entry) = lister
            .try_next()
            .await
            .map_err(|e| unexpected(format!("iteration error listing {location}")).with_source(e))?
        {
            let path = entry.path();
            if path.ends_with('/') || entry.metadata().mode().is_dir() {
                continue;
            }

            let meta = entry.metadata();
            let modified_ms = if let Some(t) = meta.last_modified() {
                std::time::SystemTime::from(t)
                    .duration_since(std::time::UNIX_EPOCH)
                    .ok()
                    .map(|d| d.as_millis() as i64)
            } else {
                match self.op.stat(path).await {
                    Ok(m) => m
                        .last_modified()
                        .map(std::time::SystemTime::from)
                        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                        .map(|d| d.as_millis() as i64),
                    Err(_) => None,
                }
            };

            let clean_path = path.trim_start_matches('/');
            let full_path = if is_bare && (scheme == "file" || scheme.is_empty()) {
                format!("/{clean_path}")
            } else if authority.is_empty() {
                format!("{scheme}:///{clean_path}")
            } else {
                format!("{scheme}://{authority}/{clean_path}")
            };

            out.push(ListedFile { path: full_path, modified_ms });
        }

        Ok(out)
    }
}

/// `(scheme prefix to re-attach, absolute path)` of a local location.
fn split_local(location: &str) -> Option<(&'static str, &str)> {
    if let Some(p) = location.strip_prefix("file://") {
        p.starts_with('/').then_some(("file://", p))
    } else if let Some(p) = location.strip_prefix("file:") {
        p.starts_with('/').then_some(("file:", p))
    } else {
        location.starts_with('/').then_some(("", location))
    }
}

/// Comparable form of a path: local scheme variants collapse to the bare path and
/// redundant slashes are collapsed (matching POSIX filesystem semantics). S3 scheme
/// variants (`s3`, `s3a`, `s3n`) collapse to `s3` while preserving the exact cloud
/// object key path so distinct object keys are never masked or conflated.
pub(crate) fn normalize_path(p: &str) -> String {
    if let Some((_, path)) = split_local(p) {
        return collapse_slashes(path);
    }
    if let Some(parts) = crate::pointer_path::split_uri(p) {
        let scheme = match parts.scheme {
            "s3a" | "s3n" => "s3",
            s => s,
        };
        let path = parts.path;
        if path.is_empty() {
            return format!("{scheme}://{}", parts.authority);
        }
        if !path.starts_with('/') {
            return format!("{scheme}://{}/{path}", parts.authority);
        }
        return format!("{scheme}://{}{path}", parts.authority);
    }
    collapse_slashes(p)
}

fn collapse_slashes(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut prev_slash = false;
    for c in s.chars() {
        if c == '/' {
            if !prev_slash {
                out.push(c);
                prev_slash = true;
            }
        } else {
            out.push(c);
            prev_slash = false;
        }
    }
    out
}

/// Options for [`Maintenance::remove_orphan_files`].
#[derive(Debug, Clone)]
pub struct OrphanOptions {
    /// Only files modified before this time (ms since epoch) are deleted. Must leave room
    /// for in-flight writers: their files are unreferenced until they commit.
    pub older_than_ms: i64,
    /// Report candidates without deleting them.
    pub dry_run: bool,
}

impl Default for OrphanOptions {
    /// Three days ago, not a dry run (same window as iceberg-java's `deleteOrphanFiles`).
    fn default() -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        Self {
            older_than_ms: now - 3 * 24 * 3600 * 1000,
            dry_run: false,
        }
    }
}

/// Result of [`Maintenance::remove_orphan_files`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrphanOutcome {
    /// Orphan files found (deleted unless `dry_run`), over base and index tables.
    pub orphans: Vec<String>,
    /// Files referenced by table metadata.
    pub referenced: usize,
}

impl Maintenance {
    /// Delete unreferenced files under the locations of `base` and of every index table.
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded, listing fails, or a delete fails.
    pub async fn remove_orphan_files(&self, base: &TableIdent, lister: &(impl FileLister + ?Sized), opts: OrphanOptions) -> Result<OrphanOutcome> {
        let table = self.catalog.load_table(base).await?;
        let mut tables = vec![table.clone()];
        for def in registry::list_indexes(table.metadata())?.values() {
            match self.catalog.load_table(&def.index_ident()?).await {
                Ok(t) => tables.push(t),
                Err(e) if e.kind() == iceberg::ErrorKind::TableNotFound => {}
                Err(e) => return Err(e),
            }
        }
        let mut out = OrphanOutcome::default();
        for t in &tables {
            let referenced = referenced_files(t).await?;
            out.referenced += referenced.len();
            let location = t.metadata().location().trim_end_matches('/');
            // Never descend into another table nested under this location (e.g. index tables
            // created below the base table's directory).
            let nested: Vec<String> = tables
                .iter()
                .map(|o| normalize_path(o.metadata().location().trim_end_matches('/')))
                .filter(|l| *l != normalize_path(location) && l.starts_with(&format!("{}/", normalize_path(location))))
                .collect();
            let mut orphans: Vec<String> = lister
                .list(location)
                .await?
                .into_iter()
                .filter(|f| f.modified_ms.is_some_and(|m| m < opts.older_than_ms))
                .filter(|f| {
                    let n = normalize_path(&f.path);
                    !referenced.contains(&n) && !n.ends_with("/version-hint.text") && !nested.iter().any(|l| n.starts_with(&format!("{l}/")))
                })
                .map(|f| f.path)
                .collect();
            orphans.sort();
            if !opts.dry_run && !orphans.is_empty() {
                futures::stream::iter(orphans.clone())
                    .map(|p| {
                        let io = t.file_io();
                        async move { io.delete(&p).await }
                    })
                    .buffer_unordered(ORPHAN_DELETE_CONCURRENCY)
                    .try_collect::<Vec<_>>()
                    .await?;
            }
            out.orphans.extend(orphans);
        }
        Ok(out)
    }
}

/// Every file reachable from `table`'s metadata: metadata files (current + log), statistics,
/// and for every snapshot its manifest list, manifests and all their entries (also
/// `DELETED` entries, conservatively). Paths are normalized with [`normalize_path`].
async fn referenced_files(table: &Table) -> Result<HashSet<String>> {
    let meta = table.metadata();
    let mut out: HashSet<String> = HashSet::new();
    if let Some(l) = table.metadata_location() {
        out.insert(normalize_path(l));
    }
    out.extend(meta.metadata_log().iter().map(|m| normalize_path(&m.metadata_file)));
    out.extend(meta.statistics_iter().map(|s| normalize_path(&s.statistics_path)));
    out.extend(meta.partition_statistics_iter().map(|s| normalize_path(&s.statistics_path)));
    let mut manifests: HashMap<String, iceberg::spec::ManifestFile> = HashMap::new();
    for snap in meta.snapshots() {
        out.insert(normalize_path(snap.manifest_list()));
        let list = table.manifest_list_reader(snap).load().await?;
        for mf in list.entries() {
            manifests.entry(mf.manifest_path.clone()).or_insert_with(|| mf.clone());
        }
    }
    let entries = futures::stream::iter(manifests.into_values())
        .map(|mf| {
            let reader = table.manifest_reader();
            async move {
                let m = reader.read(&mf).await?;
                let mut v: Vec<String> = m.entries().iter().map(|e| normalize_path(e.file_path())).collect();
                v.push(normalize_path(&mf.manifest_path));
                Ok::<_, iceberg::Error>(v)
            }
        })
        .buffer_unordered(DELETE_RESOLVE_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    let data_paths: Vec<String> = entries.iter().flatten().cloned().collect();
    out.extend(entries.into_iter().flatten());
    out.extend(crate::sidecar::referenced_sidecar_paths(data_paths).into_iter().map(|p| normalize_path(&p)));
    Ok(out)
}

/// When `max_files` caps a pass, rewrite files of one partition only so output stays
/// partition-aligned. `force` (layout rewrite of a named path) skips grouping.
/// When `order` is `DeletesDesc`, a 50/50 quota between files with deletes and pure
/// small files prevents starvation of pure small files during write storms.
fn keep_one_partition(mut chosen: Vec<FileScanTask>, max: Option<usize>, force: bool, order: RewriteOrder) -> Vec<FileScanTask> {
    if !force && max.is_some() {
        let mut groups: BTreeMap<String, Vec<FileScanTask>> = BTreeMap::new();
        for t in chosen {
            groups.entry(partition_key(&t)).or_default().push(t);
        }
        chosen = groups
            .into_values()
            .max_by(|a, b| {
                a.len().cmp(&b.len()).then_with(|| {
                    let da: usize = a.iter().map(|t| t.deletes().len()).sum();
                    let db: usize = b.iter().map(|t| t.deletes().len()).sum();
                    da.cmp(&db)
                })
            })
            .unwrap_or_default();
    }
    let Some(n) = max else {
        return chosen;
    };
    if force || order == RewriteOrder::SizeAsc {
        chosen.truncate(n);
        return chosen;
    }

    // RewriteOrder::DeletesDesc: reserve a 50/50 quota between files with deletes
    // and pure small files (without deletes) to prevent starvation during write storms.
    let (mut with_deletes, mut pure_small): (Vec<_>, Vec<_>) = chosen.into_iter().partition(|t| !t.deletes().is_empty());

    with_deletes.sort_by(|a, b| {
        b.deletes()
            .len()
            .cmp(&a.deletes().len())
            .then(a.file_size_in_bytes().cmp(&b.file_size_in_bytes()))
    });
    pure_small.sort_by(|a, b| {
        a.file_size_in_bytes()
            .cmp(&b.file_size_in_bytes())
            .then(b.deletes().len().cmp(&a.deletes().len()))
    });

    let (take_del, take_small) = quota_split_counts(with_deletes.len(), pure_small.len(), n);
    if take_del == 0 && take_small == 0 {
        return Vec::new();
    }

    let mut out = Vec::with_capacity(take_del + take_small);
    out.extend(with_deletes.into_iter().take(take_del));
    out.extend(pure_small.into_iter().take(take_small));
    out
}

/// Calculate how many files with deletes and pure small files to select under `max` budget.
/// Reserves 50% for files with deletes and 50% for pure small files, with mutual rollover.
fn quota_split_counts(with_deletes_len: usize, pure_small_len: usize, max: usize) -> (usize, usize) {
    let half = max / 2;
    let target_del = max.saturating_sub(half);
    let take_del = with_deletes_len.min(target_del);
    let take_small = pure_small_len.min(max.saturating_sub(take_del));
    let take_del = with_deletes_len.min(max.saturating_sub(take_small));
    if take_del == 0 && take_small < 2 { (0, 0) } else { (take_del, take_small) }
}

fn partition_key(task: &FileScanTask) -> String {
    match task.partition() {
        None => String::new(),
        Some(s) => format!("{s:?}"),
    }
}

async fn expire(catalog: &dyn Catalog, ident: &TableIdent, opts: &ExpireOptions) -> Result<usize> {
    let table = catalog.load_table(ident).await?;
    let before = table.metadata().snapshots().count();
    let tx = Transaction::new(&table);
    let mut action = tx.expire_snapshots();
    if let Some(t) = opts.older_than_ms {
        action = action.expire_older_than_ms(t);
    }
    if let Some(n) = opts.retain_last {
        action = action.retain_last(n);
    }
    let tx = action.apply(tx)?;
    let table = tx.commit(catalog).await?;
    Ok(before.saturating_sub(table.metadata().snapshots().count()))
}

/// Which index buckets [`Maintenance::compact_index`] and [`Maintenance::compact_index_dead`] rewrite.
#[derive(Clone, Copy)]
enum IndexRewrite {
    FatBuckets,
    DeadSweep,
}

struct IndexBucket {
    tasks: Vec<FileScanTask>,
    paths: BTreeSet<String>,
}

struct IndexFileStats {
    files: usize,
}

fn idle_compaction(stats: IndexFileStats) -> IndexCompaction {
    IndexCompaction {
        files_before: stats.files,
        files_after: stats.files,
        files_kept: stats.files,
        ..Default::default()
    }
}

fn partition_field_matches(task: &FileScanTask, source_id: i32, transform: Transform, expected: Option<&Literal>) -> Result<bool> {
    let Some(spec) = task.partition_spec() else {
        return Err(invalid("data file has no partition spec; cannot drop partition"));
    };
    let Some(idx) = spec.fields().iter().position(|f| f.source_id == source_id && f.transform == transform) else {
        return Err(invalid(format!(
            "data file {} uses partition spec {} without matching transform {transform}",
            task.data_file_path(),
            spec.spec_id()
        )));
    };
    let actual = task.partition().and_then(|p| p.fields().get(idx)).and_then(|v| v.as_ref());
    Ok(actual == expected)
}

fn index_file_stats(groups: &HashMap<Option<Struct>, IndexBucket>) -> IndexFileStats {
    IndexFileStats {
        files: groups.values().map(|g| g.paths.len()).sum(),
    }
}

/// One group per partition-bucket tuple. Tasks with no `index_key_bucket` field share one
/// unscoped group, and that group is eligible for both the file-count fold and the dead sweep.
fn group_index_buckets(tasks: Vec<FileScanTask>) -> HashMap<Option<Struct>, IndexBucket> {
    let mut groups: HashMap<Option<Struct>, IndexBucket> = HashMap::new();
    for task in tasks {
        let group = groups.entry(task_partition_key(&task)).or_insert_with(|| IndexBucket {
            tasks: Vec::new(),
            paths: BTreeSet::new(),
        });
        group.paths.insert(task.data_file_path().to_string());
        group.tasks.push(task);
    }
    groups
}

async fn plan_index_files(index_table: &Table, snapshot_id: i64, cols: &[&str]) -> Result<Vec<FileScanTask>> {
    index_table
        .scan()
        .snapshot_id(snapshot_id)
        .select(cols.iter().copied())
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await
}

/// True when any row in `tasks` is dead at the synced snapshot. Batches are dropped.
async fn bucket_has_dead_row(index_table: &Table, tasks: &[FileScanTask], synced_seq: i64, live: &LivePositions, base_location: &str) -> Result<bool> {
    if tasks.is_empty() {
        return Ok(false);
    }
    let owned = tasks.to_vec();
    let mut stream = ArrowReaderBuilder::new(index_table.file_io().clone(), Runtime::current())
        .with_data_file_concurrency_limit(INDEX_BUCKET_FILE_LIMIT)
        .build()
        .read(futures::stream::iter(owned.into_iter().map(Ok)).boxed())?
        .stream();
    while let Some(batch) = stream.try_next().await? {
        let keep = keep_index_rows(&batch, synced_seq, live, base_location)?;
        if keep.iter().any(|k| k != Some(true)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Rows newer than the synced sequence are kept. Equality-delete files keep every pointer
/// (`LivePositions::is_live`). A missing file or a position delete drops the row.
fn keep_index_rows(batch: &RecordBatch, synced_seq: i64, live: &LivePositions, base_location: &str) -> Result<BooleanArray> {
    let files = to_string_array(batch.column_by_name(COL_FILE).ok_or_else(|| unexpected(COL_FILE))?)?;
    let i64_col = |n: &str| {
        batch
            .column_by_name(n)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>().cloned())
            .ok_or_else(|| unexpected(n.to_string()))
    };
    let (pos, seq) = (i64_col(COL_POS)?, i64_col(COL_SEQ)?);
    Ok((0..batch.num_rows())
        .map(|i| {
            let path = if files.is_valid(i) {
                crate::pointer_path::resolve_pointer_path(base_location, files.value(i))
            } else {
                String::new()
            };
            Some(files.is_valid(i) && (seq.value(i) > synced_seq || live.is_live(&path, pos.value(i))))
        })
        .collect())
}

/// Live rows of `tasks` using path-scoped position deletes. `None` when a task has equality
/// deletes (not countable by position) or a position delete that does not resolve.
async fn path_scoped_live_rows(table: &Table, tasks: &[FileScanTask]) -> Result<Option<u64>> {
    if tasks
        .iter()
        .any(|t| t.deletes().iter().any(|d| d.file_type == DataContentType::EqualityDeletes))
    {
        return Ok(None);
    }
    let wanted: BTreeSet<String> = tasks.iter().map(|t| t.data_file_path().to_string()).collect();
    let resolver = DeleteResolver::new(table.file_io().clone(), wanted, Arc::new(DvCache::default()));
    let mut seen = HashSet::new();
    let mut live = 0u64;
    for task in tasks {
        if !seen.insert(task.data_file_path().to_string()) {
            continue;
        }
        let (Some(deleted), Some(total)) = (resolver.all_deleted_positions(task).await?, task.record_count()) else {
            return Ok(None);
        };
        let dropped = deleted.iter().filter(|pos| *pos < total).count() as u64;
        live += total.saturating_sub(dropped);
    }
    Ok(Some(live))
}

/// Live positions of the files covered by an index at its synced snapshot.
struct LivePositions {
    /// data file -> deleted positions (`None` = equality deletes, keep every entry).
    files: HashMap<String, Option<RoaringTreemap>>,
}

impl LivePositions {
    fn is_live(&self, file: &str, pos: i64) -> bool {
        match self.files.get(file) {
            None => false,
            Some(None) => true,
            Some(Some(deleted)) => pos < 0 || !deleted.contains(pos as u64),
        }
    }
}

async fn live_positions(table: &Table, def: &IndexDefinition) -> Result<LivePositions> {
    let Some(synced) = def.synced_snapshot_id else {
        return Ok(LivePositions { files: HashMap::new() });
    };
    if table.metadata().snapshot_by_id(synced).is_none() {
        return Err(invalid(format!(
            "synced snapshot {synced} of index {} is gone; refresh (rebuild) the index first",
            def.name
        )));
    }
    let tasks: Vec<FileScanTask> = table
        .scan()
        .snapshot_id(synced)
        .select_empty()
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await?;
    let wanted: BTreeSet<String> = tasks.iter().map(|t| t.data_file_path().to_string()).collect();
    let resolver = DeleteResolver::new(table.file_io().clone(), wanted, Arc::new(crate::deletes::DvCache::default()));
    let files = futures::stream::iter(tasks)
        .map(|t| {
            let resolver = &resolver;
            async move { Ok::<_, iceberg::Error>((t.data_file_path().to_string(), resolver.all_deleted_positions(&t).await?)) }
        })
        .buffer_unordered(DELETE_RESOLVE_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    // Several tasks of one file resolve to the same set; merging keeps it correct either way.
    let mut map: HashMap<String, Option<RoaringTreemap>> = HashMap::new();
    for (path, del) in files {
        map.insert(path, del);
    }
    Ok(LivePositions { files: map })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_cap_keeps_the_first_file_and_stops_before_the_next() {
        assert_eq!(take_within_bytes([100, 50, 50], None), 3);
        assert_eq!(take_within_bytes([100, 50, 50], Some(0)), 3);
        assert_eq!(take_within_bytes([100, 50, 50], Some(120)), 1);
        assert_eq!(take_within_bytes([100, 50, 50], Some(150)), 2);
        assert_eq!(take_within_bytes([400_000_000], Some(32 << 20)), 1);
        assert_eq!(take_within_bytes(std::iter::empty(), Some(10)), 0);
    }

    #[test]
    fn size_pack_stops_before_the_group_passes_the_target() {
        assert_eq!(take_under_target([10_000, 10_000, 10_000], 25_000), 2);
        assert_eq!(take_under_target([25_000, 1], 25_000), 0);
        assert_eq!(take_under_target([10_000, 10_000], 20_000), 2);
        assert_eq!(take_under_target([10_000, 10_001], 20_000), 1);
        assert_eq!(take_under_target([10_000], 0), 0);
    }

    #[test]
    fn quota_split_counts_reserves_half_and_rolls_over() {
        // Both have plenty: exactly 50/50 split
        assert_eq!(quota_split_counts(20, 40, 16), (8, 8));
        assert_eq!(quota_split_counts(4, 4, 4), (2, 2));

        // Delete deficit: pure small files take leftover budget
        assert_eq!(quota_split_counts(3, 40, 16), (3, 13));
        assert_eq!(quota_split_counts(0, 20, 16), (0, 16));

        // Small file deficit: files with deletes take leftover budget
        assert_eq!(quota_split_counts(20, 2, 16), (14, 2));
        assert_eq!(quota_split_counts(20, 0, 16), (16, 0));

        // Small budgets (1 or 2 files)
        assert_eq!(quota_split_counts(3, 0, 1), (1, 0));
        assert_eq!(quota_split_counts(3, 3, 1), (1, 0)); // deletes prioritized for max=1
        assert_eq!(quota_split_counts(0, 5, 1), (0, 0)); // 1 pure small file is not compacted
        assert_eq!(quota_split_counts(1, 1, 2), (1, 1));
        assert_eq!(quota_split_counts(0, 2, 2), (0, 2));
    }

    #[test]
    fn normalize_path_handles_local_and_cloud_schemes() {
        assert_eq!(normalize_path("file:///var/data/t.parquet"), "/var/data/t.parquet");
        assert_eq!(normalize_path("/var/data/t.parquet"), "/var/data/t.parquet");
        assert_eq!(normalize_path("file:///var//data///t.parquet"), "/var/data/t.parquet");
        assert_eq!(normalize_path("/var//data///t.parquet"), "/var/data/t.parquet");

        assert_eq!(normalize_path("s3://bucket/data/t.parquet"), "s3://bucket/data/t.parquet");
        assert_eq!(normalize_path("s3a://bucket/data/t.parquet"), "s3://bucket/data/t.parquet");
        assert_eq!(normalize_path("s3n://bucket/data/t.parquet"), "s3://bucket/data/t.parquet");
        assert_eq!(normalize_path("s3a://bucket//data///t.parquet"), "s3://bucket//data///t.parquet");
    }

    #[cfg(any(feature = "server", feature = "opendal-s3"))]
    #[tokio::test]
    async fn opendal_file_lister_memory() {
        use opendal::Operator;
        use opendal::services::Memory;

        let op = Operator::new(Memory::default()).unwrap();
        op.write("warehouse/db/tbl/data/part1.parquet", bytes::Bytes::from("data1")).await.unwrap();
        op.write("warehouse/db/tbl/data/part2.parquet", bytes::Bytes::from("data2")).await.unwrap();
        op.write("warehouse/db/tbl/metadata/snap1.avro", bytes::Bytes::from("snap1")).await.unwrap();
        // Directory marker created via create_dir
        op.create_dir("warehouse/db/tbl/data/").await.unwrap();

        let lister = OpendalFileLister::memory(op.clone());
        let files = lister.list("memory:///warehouse/db/tbl").await.unwrap();
        assert_eq!(files.len(), 3, "directory marker should be excluded: {files:?}");
        assert!(files.iter().any(|f| f.path == "memory:///warehouse/db/tbl/data/part1.parquet"));
        assert!(files.iter().any(|f| f.path == "memory:///warehouse/db/tbl/data/part2.parquet"));
        assert!(files.iter().any(|f| f.path == "memory:///warehouse/db/tbl/metadata/snap1.avro"));
    }

    #[cfg(any(feature = "server", feature = "opendal-s3"))]
    #[tokio::test]
    async fn opendal_file_lister_bucket_mismatch() {
        use opendal::Operator;
        use opendal::services::Memory;

        let op = Operator::new(Memory::default()).unwrap();
        let lister = OpendalFileLister::s3(op, "my-bucket");
        let err = lister.list("s3://other-bucket/warehouse/db/tbl").await.unwrap_err();
        assert!(err.to_string().contains("does not match lister bucket"));
    }
}
