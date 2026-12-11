//! Producing a new snapshot (manifests + manifest list + `AddSnapshot`/`SetSnapshotRef`)
//! outside of `iceberg::transaction`, which in 0.11 can only append data files.
//!
//! A [`SnapshotBuilder`] adds data files and delete files and can *remove delete files*
//! (needed to replace a data file's deletion vector by a merged one: the v3 spec allows at
//! most one DV per data file). Manifests containing removed delete files are rewritten with
//! the entry marked `DELETED`; all other manifests are carried over unchanged.
//!
//! The result is a [`TableChange`] with `assert-table-uuid`, `assert-ref-snapshot-id(main)`,
//! `assert-current-schema-id`, and `assert-default-spec-id`. The schema and spec ids are the
//! ones this builder was opened with. Restage overrides them with the binding admitted
//! before planning. A concurrent commit to `main`, or a schema or default-spec change,
//! fails the commit with a conflict.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use iceberg::spec::{
    DataContentType, DataFile, FormatVersion, MAIN_BRANCH, Manifest, ManifestContentType, ManifestFile, ManifestListWriter, ManifestStatus, ManifestWriter,
    ManifestWriterBuilder, Operation, Snapshot, SnapshotReference, SnapshotRetention, SnapshotSummaryCollector, Summary,
};
use iceberg::table::Table;
use iceberg::{Result, TableRequirement, TableUpdate};
use uuid::Uuid;

use crate::commit::TableChange;
use crate::error::{feature, invalid};

/// Bin-pack only when the manifest list is longer than this.
pub const MANIFEST_BINPACK_MIN_MANIFESTS: usize = 30;
/// Merge only manifests with fewer entries than this, and only in groups of two or more.
pub const MANIFEST_BINPACK_MAX_ENTRIES: u32 = 1_000;

/// Builder of one snapshot on the `main` branch of a table.
pub struct SnapshotBuilder<'a> {
    table: &'a Table,
    snapshot_id: i64,
    commit_uuid: Uuid,
    added_data: Vec<(DataFile, i32)>,
    added_deletes: Vec<(DataFile, i32)>,
    removed_deletes: HashSet<DeleteFileKey>,
    removed_data: HashSet<String>,
    extra_updates: Vec<TableUpdate>,
    summary_props: HashMap<String, String>,
    manifest_counter: usize,
    binpack: bool,
    read_counter: Option<Arc<AtomicU64>>,
    asserted_schema_id: i32,
    asserted_spec_id: i32,
    asserted_uuid: uuid::Uuid,
    keyed: bool,
}

impl<'a> SnapshotBuilder<'a> {
    pub fn new(table: &'a Table) -> Self {
        let meta = table.metadata();
        Self {
            table,
            snapshot_id: new_snapshot_id(table),
            commit_uuid: Uuid::new_v4(),
            added_data: vec![],
            added_deletes: vec![],
            removed_deletes: HashSet::new(),
            removed_data: HashSet::new(),
            extra_updates: vec![],
            summary_props: HashMap::new(),
            manifest_counter: 0,
            binpack: false,
            read_counter: None,
            asserted_schema_id: meta.current_schema_id(),
            asserted_spec_id: meta.default_partition_spec_id(),
            asserted_uuid: meta.uuid(),
            keyed: false,
        }
    }

    /// Assert these ids instead of the metadata this builder was opened on.
    /// Restage uses the binding captured when the change was planned.
    pub(crate) fn with_asserted_binding(&mut self, schema_id: i32, spec_id: i32) -> &mut Self {
        self.asserted_schema_id = schema_id;
        self.asserted_spec_id = spec_id;
        self
    }

    pub(crate) fn with_asserted_uuid(&mut self, uuid: uuid::Uuid) -> &mut Self {
        self.asserted_uuid = uuid;
        self
    }

    /// File-disjoint restage does not prove a primary key is untouched.
    pub(crate) fn mark_keyed(&mut self, keyed: bool) -> &mut Self {
        self.keyed = keyed;
        self
    }

    pub(crate) fn asserted_schema_id(&self) -> i32 {
        self.asserted_schema_id
    }

    pub(crate) fn asserted_spec_id(&self) -> i32 {
        self.asserted_spec_id
    }

    pub(crate) fn asserted_uuid(&self) -> uuid::Uuid {
        self.asserted_uuid
    }

    pub(crate) fn is_keyed(&self) -> bool {
        self.keyed
    }

    /// Merge small manifests that share content type and partition spec. Off by default:
    /// one append under the threshold does not rewrite existing manifests.
    pub fn with_manifest_binpack(&mut self, enabled: bool) -> &mut Self {
        self.binpack = enabled;
        self
    }

    /// Count every manifest body this builder reads. Tests use it to prove a rewrite is one pass.
    pub fn with_manifest_read_counter(&mut self, counter: Arc<AtomicU64>) -> &mut Self {
        self.read_counter = Some(counter);
        self
    }

    /// Id the snapshot will get (known up-front so that index definitions committed in the
    /// same change can reference it).
    pub fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }

    /// Sequence number the snapshot will get.
    pub fn sequence_number(&self) -> i64 {
        self.table.metadata().next_sequence_number()
    }

    /// Add data files written with partition spec `spec_id` (`DataFile::partition_spec_id`
    /// is not public in iceberg 0.11, so the caller passes it).
    pub fn add_data_files(&mut self, spec_id: i32, files: impl IntoIterator<Item = DataFile>) -> &mut Self {
        self.added_data.extend(files.into_iter().map(|f| (f, spec_id)));
        self
    }

    /// Add delete files (position deletes, deletion vectors, equality deletes) as
    /// `(file, partition spec id)`.
    pub fn add_delete_files(&mut self, files: impl IntoIterator<Item = (DataFile, i32)>) -> &mut Self {
        self.added_deletes.extend(files);
        self
    }

    /// Remove live delete files from the table. A Puffin file holds the DVs of many data
    /// files as separate manifest entries, so entries are identified by
    /// `(path, referenced_data_file)`.
    pub fn remove_delete_files(&mut self, keys: impl IntoIterator<Item = DeleteFileKey>) -> &mut Self {
        self.removed_deletes.extend(keys);
        self
    }

    /// Remove live data files (compaction / rewrite). The snapshot becomes a `replace` when
    /// it only rewrites files, `overwrite` otherwise.
    pub fn remove_data_files(&mut self, paths: impl IntoIterator<Item = String>) -> &mut Self {
        self.removed_data.extend(paths);
        self
    }

    /// Extra metadata updates committed atomically with the snapshot (e.g. `SetProperties`).
    pub fn add_update(&mut self, update: TableUpdate) -> &mut Self {
        self.extra_updates.push(update);
        self
    }

    pub(crate) fn added_data(&self) -> &[(DataFile, i32)] {
        &self.added_data
    }

    pub(crate) fn added_deletes(&self) -> &[(DataFile, i32)] {
        &self.added_deletes
    }

    pub(crate) fn removed_deletes(&self) -> &HashSet<DeleteFileKey> {
        &self.removed_deletes
    }

    pub(crate) fn removed_data(&self) -> &HashSet<String> {
        &self.removed_data
    }

    pub fn set_summary_property(&mut self, key: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.summary_props.insert(key.into(), value.into());
        self
    }

    /// Write manifests and the manifest list; return the change to commit.
    pub async fn build(mut self) -> Result<TableChange> {
        let meta = self.table.metadata();
        let version = meta.format_version();
        if version == FormatVersion::V1 {
            return Err(feature("row-level deletes need format version 2 or 3"));
        }
        if self.table.encryption_manager().is_some() {
            return Err(feature("snapshot producer does not support encrypted tables"));
        }
        for (d, _) in &self.added_data {
            if d.content_type() != DataContentType::Data {
                return Err(invalid("add_data_files got a delete file"));
            }
        }
        for (d, _) in &self.added_deletes {
            if d.content_type() == DataContentType::Data {
                return Err(invalid("add_delete_files got a data file"));
            }
        }
        let no_files = self.added_data.is_empty() && self.added_deletes.is_empty() && self.removed_deletes.is_empty() && self.removed_data.is_empty();
        let operation = if self.binpack && no_files {
            // Manifest rewrite only: same live files, packed list.
            Operation::Replace
        } else {
            match (
                self.added_data.is_empty(),
                self.added_deletes.is_empty() && self.removed_deletes.is_empty(),
                self.removed_data.is_empty(),
            ) {
                (false, true, true) => Operation::Append,
                // Rewrite: data (and possibly the DVs of removed files) replaced, no rows changed.
                (false, _, false) if self.added_deletes.is_empty() => Operation::Replace,
                (true, _, true) => Operation::Delete,
                (true, _, false) if self.added_deletes.is_empty() => Operation::Delete,
                _ => Operation::Overwrite,
            }
        };

        let parent = meta.current_snapshot().cloned();
        let seq = meta.next_sequence_number();
        let mut collector = SnapshotSummaryCollector::default();
        let mut manifests: Vec<ManifestFile> = Vec::new();

        // Carry over / rewrite existing manifests. A manifest that might contain a removed
        // file is read once; that same body is the one rewritten.
        let mut removed_found: Vec<(DataFile, i32)> = Vec::new();
        if let Some(parent) = &parent {
            let list = self.table.manifest_list_reader(parent).load().await?;
            for mf in list.entries() {
                let maybe = match mf.content {
                    ManifestContentType::Deletes => !self.removed_deletes.is_empty(),
                    ManifestContentType::Data => !self.removed_data.is_empty(),
                };
                if !maybe {
                    manifests.push(mf.clone());
                    continue;
                }
                let body = self.read_manifest(mf).await?;
                let hit = body.entries().iter().any(|e| {
                    if !e.is_alive() {
                        return false;
                    }
                    match mf.content {
                        ManifestContentType::Deletes => self.removed_deletes.contains(&key_of(e.data_file())),
                        ManifestContentType::Data => self.removed_data.contains(e.file_path()),
                    }
                });
                if hit {
                    manifests.push(self.rewrite_manifest(mf, body, &mut removed_found).await?);
                } else {
                    manifests.push(mf.clone());
                }
            }
        }
        let expected = self.removed_deletes.len() + self.removed_data.len();
        if removed_found.len() != expected {
            // A file vanished concurrently (or the caller passed a wrong path).
            return Err(invalid(format!(
                "{} of {} files to remove are not live in the current snapshot",
                expected.saturating_sub(removed_found.len()),
                expected
            )));
        }

        let schema = meta.current_schema().clone();
        let spec_of = |id: i32| meta.partition_spec_by_id(id).cloned().unwrap_or_else(|| meta.default_partition_spec().clone());
        for (f, spec_id) in &removed_found {
            collector.remove_file(f, schema.clone(), spec_of(*spec_id));
        }

        // New manifests, one per (content, partition spec).
        let mut groups: BTreeMap<(bool, i32), Vec<DataFile>> = BTreeMap::new();
        for (f, spec_id) in std::mem::take(&mut self.added_data) {
            collector.add_file(&f, schema.clone(), spec_of(spec_id));
            groups.entry((false, spec_id)).or_default().push(f);
        }
        for (f, spec_id) in std::mem::take(&mut self.added_deletes) {
            collector.add_file(&f, schema.clone(), spec_of(spec_id));
            groups.entry((true, spec_id)).or_default().push(f);
        }
        // Added manifests first (like iceberg-java), then the carried-over ones.
        let mut new_manifests = Vec::new();
        for ((deletes, spec_id), files) in groups {
            let content = if deletes { ManifestContentType::Deletes } else { ManifestContentType::Data };
            let mut w = self.manifest_writer(content, spec_id)?;
            for f in files {
                w.add_file(f, seq)?;
            }
            new_manifests.push(w.write_manifest_file().await?);
        }
        new_manifests.extend(manifests);
        if self.binpack && new_manifests.len() > MANIFEST_BINPACK_MIN_MANIFESTS {
            new_manifests = self.binpack_manifests(new_manifests).await?;
        }

        // Manifest list.
        let list_path = format!("{}/snap-{}-0-{}.avro", meta.metadata_location()?, self.snapshot_id, self.commit_uuid);
        let writer = self.table.file_io().new_output(&list_path)?.writer().await?;
        let parent_id = parent.as_ref().map(|s| s.snapshot_id());
        let first_row_id = meta.next_row_id();
        let mut list = match version {
            FormatVersion::V2 => ManifestListWriter::v2(writer, self.snapshot_id, parent_id, seq),
            _ => ManifestListWriter::v3(writer, self.snapshot_id, parent_id, seq, Some(first_row_id)),
        };
        list.add_manifests(new_manifests.into_iter())?;
        let next_row_id = list.next_row_id();
        list.close().await?;

        let mut props = collector.build();
        update_totals(&mut props, parent.as_ref().map(|s| s.summary()));
        for (k, v) in std::mem::take(&mut self.summary_props) {
            props.entry(k).or_insert(v);
        }
        let builder = Snapshot::builder()
            .with_manifest_list(list_path)
            .with_snapshot_id(self.snapshot_id)
            .with_parent_snapshot_id(parent_id)
            .with_sequence_number(seq)
            .with_summary(Summary {
                operation,
                additional_properties: props,
            })
            .with_schema_id(self.asserted_schema_id)
            .with_timestamp_ms(chrono_now_ms());
        let snapshot = match next_row_id {
            Some(next) => builder.with_row_range(first_row_id, next - first_row_id).build(),
            None => builder.build(),
        };

        let mut updates = vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: SnapshotReference::new(self.snapshot_id, SnapshotRetention::branch(None, None, None)),
            },
        ];
        updates.append(&mut self.extra_updates);
        Ok(TableChange {
            ident: self.table.identifier().clone(),
            requirements: vec![
                TableRequirement::UuidMatch { uuid: self.asserted_uuid },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: MAIN_BRANCH.to_string(),
                    snapshot_id: parent_id,
                },
                TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: self.asserted_schema_id,
                },
                TableRequirement::DefaultSpecIdMatch {
                    default_spec_id: self.asserted_spec_id,
                },
            ],
            updates,
        })
    }

    async fn read_manifest(&self, mf: &ManifestFile) -> Result<Manifest> {
        if let Some(counter) = &self.read_counter {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        self.table.manifest_reader().read(mf).await
    }

    /// Entry count from the manifest-list summary, or from the body when a count is missing.
    async fn manifest_entry_count(&self, mf: &ManifestFile) -> Result<u32> {
        if let (Some(added), Some(existing), Some(deleted)) = (mf.added_files_count, mf.existing_files_count, mf.deleted_files_count) {
            return Ok(added.saturating_add(existing).saturating_add(deleted));
        }
        Ok(self.read_manifest(mf).await?.entries().len() as u32)
    }

    /// Merge every small manifest in a (content, spec) group into one `EXISTING` manifest.
    /// A group of one stays as it is. Carried entries keep their original sequence numbers.
    async fn binpack_manifests(&mut self, manifests: Vec<ManifestFile>) -> Result<Vec<ManifestFile>> {
        let mut groups: Vec<((ManifestContentType, i32), Vec<usize>)> = Vec::new();
        for (i, mf) in manifests.iter().enumerate() {
            let key = (mf.content, mf.partition_spec_id);
            if let Some((_, idxs)) = groups.iter_mut().find(|(k, _)| *k == key) {
                idxs.push(i);
            } else {
                groups.push((key, vec![i]));
            }
        }
        let mut replace = HashMap::new();
        let mut skip = HashSet::new();
        for ((content, spec_id), idxs) in groups {
            let mut small = Vec::new();
            for i in idxs {
                if self.manifest_entry_count(&manifests[i]).await? < MANIFEST_BINPACK_MAX_ENTRIES {
                    small.push(i);
                }
            }
            if small.len() < 2 {
                continue;
            }
            let mut w = self.manifest_writer(content, spec_id)?;
            for i in &small {
                let body = self.read_manifest(&manifests[*i]).await?;
                for e in body.entries() {
                    if !e.is_alive() {
                        continue;
                    }
                    let (Some(seq), file_seq) = (e.sequence_number(), e.file_sequence_number) else {
                        return Err(invalid(format!("manifest entry {} lacks a sequence number", e.file_path())));
                    };
                    let snap = e.snapshot_id().unwrap_or(manifests[*i].added_snapshot_id);
                    w.add_existing_file(e.data_file().clone(), snap, seq, file_seq.or(Some(seq)))?;
                }
            }
            replace.insert(small[0], w.write_manifest_file().await?);
            skip.extend(small.into_iter().skip(1));
        }
        let mut out = Vec::with_capacity(manifests.len());
        for (i, mf) in manifests.into_iter().enumerate() {
            if skip.contains(&i) {
                continue;
            }
            out.push(replace.remove(&i).unwrap_or(mf));
        }
        Ok(out)
    }

    /// Rewrite a manifest: entries to remove become `DELETED`, other live entries
    /// `EXISTING`; previously deleted entries are dropped. `manifest` was already read.
    async fn rewrite_manifest(&mut self, mf: &ManifestFile, manifest: Manifest, removed: &mut Vec<(DataFile, i32)>) -> Result<ManifestFile> {
        let mut w = self.manifest_writer(mf.content, mf.partition_spec_id)?;
        for e in manifest.entries() {
            if !e.is_alive() {
                continue;
            }
            let (Some(seq), file_seq) = (e.sequence_number(), e.file_sequence_number) else {
                return Err(invalid(format!("manifest entry {} lacks a sequence number", e.file_path())));
            };
            let file_seq = file_seq.or(Some(seq));
            let remove = match mf.content {
                ManifestContentType::Deletes => self.removed_deletes.contains(&key_of(e.data_file())),
                ManifestContentType::Data => self.removed_data.contains(e.file_path()),
            };
            if remove {
                removed.push((e.data_file().clone(), mf.partition_spec_id));
                w.add_delete_file(e.data_file().clone(), seq, file_seq)?;
            } else {
                let snap = e.snapshot_id().unwrap_or(mf.added_snapshot_id);
                debug_assert!(e.status() != ManifestStatus::Deleted);
                w.add_existing_file(e.data_file().clone(), snap, seq, file_seq)?;
            }
        }
        w.write_manifest_file().await
    }

    fn manifest_writer(&mut self, content: ManifestContentType, spec_id: i32) -> Result<ManifestWriter> {
        let meta = self.table.metadata();
        self.manifest_counter += 1;
        let path = format!("{}/{}-m{}.avro", meta.metadata_location()?, self.commit_uuid, self.manifest_counter);
        let spec = meta
            .partition_spec_by_id(spec_id)
            .ok_or_else(|| invalid(format!("unknown partition spec {spec_id}")))?
            .as_ref()
            .clone();
        let b = ManifestWriterBuilder::new(
            self.table.file_io().new_output(path)?,
            Some(self.snapshot_id),
            meta.current_schema().clone(),
            spec,
        );
        Ok(match (meta.format_version(), content) {
            (FormatVersion::V2, ManifestContentType::Data) => b.build_v2_data(),
            (FormatVersion::V2, ManifestContentType::Deletes) => b.build_v2_deletes(),
            (_, ManifestContentType::Data) => b.build_v3_data(),
            (_, ManifestContentType::Deletes) => b.build_v3_deletes(),
        })
    }
}

/// Identity of a delete-file manifest entry: `(file_path, referenced_data_file)`.
pub type DeleteFileKey = (String, Option<String>);

fn key_of(f: &DataFile) -> DeleteFileKey {
    (f.file_path().to_string(), f.referenced_data_file())
}

/// Random positive snapshot id not used by the table.
fn new_snapshot_id(table: &Table) -> i64 {
    loop {
        let (a, b) = Uuid::new_v4().as_u64_pair();
        let id = ((a ^ b) & (i64::MAX as u64)) as i64;
        if id != 0 && table.metadata().snapshot_by_id(id).is_none() {
            return id;
        }
    }
}

fn chrono_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// `total-*` = previous total + added - removed (skipped when the previous total is unknown,
/// matching iceberg-java). Mirrors the crate-private `update_snapshot_summaries`.
fn update_totals(props: &mut HashMap<String, String>, previous: Option<&Summary>) {
    const TOTALS: [(&str, &str, &str); 6] = [
        ("total-data-files", "added-data-files", "deleted-data-files"),
        ("total-delete-files", "added-delete-files", "removed-delete-files"),
        ("total-records", "added-records", "deleted-records"),
        ("total-files-size", "added-files-size", "removed-files-size"),
        ("total-position-deletes", "added-position-deletes", "removed-position-deletes"),
        ("total-equality-deletes", "added-equality-deletes", "removed-equality-deletes"),
    ];
    let get = |m: &HashMap<String, String>, k: &str| m.get(k).map_or(Some(0u64), |v| v.parse().ok());
    for (total, added, removed) in TOTALS {
        let prev = match previous {
            None => Some(0),
            Some(s) => s.additional_properties.get(total).and_then(|v| v.parse::<u64>().ok()),
        };
        if let (Some(p), Some(a), Some(r)) = (prev, get(props, added), get(props, removed)) {
            props.insert(total.to_string(), (p + a).saturating_sub(r).to_string());
        }
    }
}
