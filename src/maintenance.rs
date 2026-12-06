//! Phase 4: maintenance of base tables and their index tables.
//!
//! * [`Maintenance::compact_index`] — rewrites an index table keeping only *live* entries:
//!   pointers into files still live at the index's synced snapshot and not deleted there.
//!   A bucket with more than [`INDEX_BUCKET_FILE_LIMIT`] files is rewritten even when every
//!   entry is live. Writer commits only append new index files. This pass drops dead entries
//!   and rewrites buckets that grew past the file limit.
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
use iceberg::spec::DataContentType;
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, Result, Runtime, TableIdent};
use roaring::RoaringTreemap;

use crate::arrow_util::{conform, to_string_array};
use crate::commit::{TableCommitter, is_conflict};
use crate::deletes::{DeleteResolver, DvCache};
use crate::error::{ext, feature, invalid, unexpected};
use crate::manager::{IndexEntryWriter, IndexManager, RefreshOutcome, synced_is_ancestor};
use crate::mutate::{IndexSync, commit_with_indexes, write_data_files_with};
use crate::query::max_files_in_one_bucket;
use crate::registry::{self, IndexDefinition};
use crate::schema::{COL_FILE, COL_KEY, COL_POS, COL_SEQ};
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
    /// `false` when nothing was dead, no bucket exceeded [`INDEX_BUCKET_FILE_LIMIT`] files,
    /// and no commit was made.
    pub committed: bool,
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
    /// Also rewrite files smaller than this (only when at least two are found).
    pub small_file_bytes: Option<u64>,
    /// Cap files rewritten in this commit. `None` rewrites every eligible file.
    pub max_files: Option<usize>,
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
}

impl std::fmt::Debug for Maintenance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Maintenance").field("committer", &self.committer).finish()
    }
}

impl Maintenance {
    pub fn new(catalog: Arc<dyn Catalog>, committer: Arc<dyn TableCommitter>) -> Self {
        Self {
            catalog,
            committer,
            max_attempts: 4,
        }
    }

    pub fn with_max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = n.max(1);
        self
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

    /// Rewrite index `name` of `base`, dropping entries that are dead at its synced snapshot.
    pub async fn compact_index(&self, base: &TableIdent, name: &str) -> Result<IndexCompaction> {
        self.retry(|| self.compact_index_once(base, name)).await
    }

    async fn compact_index_once(&self, base: &TableIdent, name: &str) -> Result<IndexCompaction> {
        let table = self.catalog.load_table(base).await?;
        let def = registry::get_index(table.metadata(), name)?.ok_or_else(|| invalid(format!("index {name} not found on {base}")))?;
        let index_table = crate::manager::ensure_index_v3(self.catalog.as_ref(), self.catalog.load_table(&def.index_ident()?).await?).await?;
        let Some(index_snapshot) = index_table.metadata().current_snapshot().cloned() else {
            return Ok(IndexCompaction::default());
        };
        let live = live_positions(&table, &def).await?;

        let mut index_cols = vec![COL_KEY, COL_FILE, COL_POS, COL_SEQ];
        index_cols.extend(def.included.iter().map(|c| c.name.as_str()));
        let tasks: Vec<FileScanTask> = index_table
            .scan()
            .snapshot_id(index_snapshot.snapshot_id())
            .select(index_cols)
            .build()?
            .plan_files()
            .await?
            .try_collect()
            .await?;
        let old_files: Vec<String> = tasks.iter().map(|t| t.data_file_path().to_string()).collect();
        let mut stats = IndexCompaction {
            files_before: old_files.len(),
            ..Default::default()
        };
        // Entries newer than the synced snapshot (written by a refresh / mutation whose base
        // commit or definition update is still in flight) are never judged: always kept.
        let synced_seq = def.synced_sequence_number;
        let keep_mask = |b: &RecordBatch| -> Result<BooleanArray> {
            let files = to_string_array(b.column_by_name(COL_FILE).ok_or_else(|| unexpected(COL_FILE))?)?;
            let i64_col = |n: &str| {
                b.column_by_name(n)
                    .and_then(|c| c.as_any().downcast_ref::<Int64Array>().cloned())
                    .ok_or_else(|| unexpected(n.to_string()))
            };
            let (pos, seq) = (i64_col(COL_POS)?, i64_col(COL_SEQ)?);
            Ok((0..b.num_rows())
                .map(|i| Some(files.is_valid(i) && (seq.value(i) > synced_seq || live.is_live(files.value(i), pos.value(i)))))
                .collect())
        };
        let read = |cols: &[&str]| -> Result<_> {
            index_table
                .scan()
                .snapshot_id(index_snapshot.snapshot_id())
                .select(cols.iter().copied())
                .with_row_selection_enabled(false)
                .with_data_file_concurrency_limit(INDEX_BUCKET_FILE_LIMIT)
                .build()
        };

        // Pass 1: count dead entries reading only (file, pos, seq). Skip the rewrite when
        // nothing is dead and no bucket is over the file limit.
        let mut stream = read(&[COL_FILE, COL_POS, COL_SEQ])?.to_arrow().await?;
        let mut dead = 0u64;
        while let Some(b) = stream.try_next().await? {
            stats.entries_before += b.num_rows() as u64;
            dead += keep_mask(&b)?.iter().filter(|k| *k != Some(true)).count() as u64;
        }
        if dead == 0 && max_files_in_one_bucket(&tasks) <= INDEX_BUCKET_FILE_LIMIT {
            stats.entries_after = stats.entries_before;
            stats.files_after = stats.files_before;
            return Ok(stats);
        }

        // Pass 2: rewrite the live entries. Reads the same snapshot, so counts match pass 1.
        let mut writer = IndexEntryWriter::new(&index_table)?;
        let mut stream = ArrowReaderBuilder::new(index_table.file_io().clone(), Runtime::current())
            .with_data_file_concurrency_limit(INDEX_BUCKET_FILE_LIMIT)
            .build()
            .read(futures::stream::iter(tasks.into_iter().map(Ok)).boxed())?
            .stream();
        while let Some(b) = stream.try_next().await? {
            let keep = keep_mask(&b)?;
            let b = arrow_select::filter::filter_record_batch(&b, &keep).map_err(ext("filter index entries"))?;
            if b.num_rows() == 0 {
                continue;
            }
            let col = |n: &str| b.column_by_name(n).cloned().ok_or_else(|| unexpected(n.to_string()));
            let files = Arc::new(to_string_array(&col(COL_FILE)?)?);
            let includes: Vec<ArrayRef> = def
                .included
                .iter()
                .map(|c| b.column_by_name(&c.name).cloned().ok_or_else(|| unexpected(c.name.clone())))
                .collect::<Result<_>>()?;
            writer.write_with(&col(COL_KEY)?, files, col(COL_POS)?, col(COL_SEQ)?, &includes).await?;
        }
        let (new_files, entries_after) = writer.close().await?;
        stats.entries_after = entries_after;
        stats.files_after = new_files.len();
        if entries_after + dead != stats.entries_before {
            return Err(unexpected(format!(
                "index compaction of {name}: {} entries read, {dead} dead, {entries_after} written",
                stats.entries_before
            )));
        }
        let mut snap = SnapshotBuilder::new(&index_table);
        snap.remove_data_files(old_files)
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
    pub async fn compact_data_files(&self, base: &TableIdent, opts: DataCompactionOptions) -> Result<DataCompaction> {
        self.retry(|| self.compact_data_once(base, &opts)).await
    }

    /// Pack small manifests of `base` into fewer list entries. No data-file rewrite.
    /// No-op when the list is at most [`MANIFEST_BINPACK_MIN_MANIFESTS`] long.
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
        let force: HashSet<&str> = opts.force_paths.iter().map(String::as_str).collect();
        let mut chosen: Vec<FileScanTask> = Vec::new();
        let mut small: Vec<FileScanTask> = Vec::new();
        for t in tasks {
            if force.contains(t.data_file_path()) || (opts.rewrite_files_with_deletes && !t.deletes().is_empty()) {
                chosen.push(t);
            } else if opts.small_file_bytes.is_some_and(|lim| t.file_size_in_bytes() < lim) {
                small.push(t);
            }
        }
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
        chosen = keep_one_partition(chosen, opts.max_files, !opts.force_paths.is_empty());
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
            write_data_files_with(&table, batches, true).await?
        };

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
        )
        .await?;
        Ok(DataCompaction {
            files_removed: removed_files.len(),
            files_added: new_files.len(),
            delete_files_removed: removed_deletes.len(),
            rows,
            index_entries,
            snapshot_id: Some(snapshot_id),
        })
    }

    // ---------------------------------------------------------------- snapshot expiry

    /// Refresh every index of `base`, then expire old snapshots of `base` and its index tables.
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

/// Comparable form of a path: local scheme variants collapse to the bare path.
fn normalize_path(p: &str) -> String {
    match split_local(p) {
        Some((_, path)) => path.to_string(),
        None => p.to_string(),
    }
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
    pub async fn remove_orphan_files(&self, base: &TableIdent, lister: &dyn FileLister, opts: OrphanOptions) -> Result<OrphanOutcome> {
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
            if !opts.dry_run {
                for p in &orphans {
                    t.file_io().delete(p).await?;
                }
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
    out.extend(entries.into_iter().flatten());
    Ok(out)
}

/// When `max_files` caps a pass, rewrite files of one partition only so output stays
/// partition-aligned. `force` (layout rewrite of a named path) skips grouping.
fn keep_one_partition(mut chosen: Vec<FileScanTask>, max: Option<usize>, force: bool) -> Vec<FileScanTask> {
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
    if let Some(n) = max {
        chosen.truncate(n);
    }
    chosen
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
