//! Disjoint 409 rebase. A failed commit is restaged on the fresh metadata only when every
//! concurrent snapshot left this attempt's data files untouched. Anything else is a full re-plan.
//! The restaged commit is a new snapshot and does not reuse the previous idempotency key.

use std::collections::{BTreeSet, HashMap};

use futures::TryStreamExt;
use iceberg::spec::{DataContentType, DataFile, ManifestContentType, ManifestStatus};
use iceberg::table::Table;
use iceberg::{Catalog, Result, TableIdent, TableUpdate};

use crate::commit::{CommitPhase, TableChange, TableCommitter};
use crate::error::invalid;
use crate::manager::covered_files;
use crate::registry::{self, IndexDefinition};
use crate::snapshot::{DeleteFileKey, SnapshotBuilder};

/// Files a failed attempt already wrote. Manifests are rebuilt against the new parent.
#[derive(Clone)]
pub(crate) struct CommitSeed {
    pub parent_snapshot_id: Option<i64>,
    pub uuid: uuid::Uuid,
    pub schema_id: i32,
    /// Default partition spec id admitted with this plan. Restage asserts this id.
    pub default_spec_id: i32,
    pub spec_ids: BTreeSet<i32>,
    /// Keyed plans are not file-disjoint restaged. A concurrent insert of the same key
    /// can land in a file this attempt never touched.
    pub keyed: bool,
    pub added_data: Vec<(DataFile, i32)>,
    pub added_deletes: Vec<(DataFile, i32)>,
    pub removed_deletes: Vec<DeleteFileKey>,
    pub removed_data: Vec<String>,
    pub touched: BTreeSet<String>,
    pub base_snapshot_id: i64,
    pub indexes: Vec<IndexSeed>,
    pub summary: Vec<(String, String)>,
    pub rows: u64,
}

#[derive(Clone)]
pub(crate) struct IndexSeed {
    pub ident: TableIdent,
    pub snapshot_id: i64,
    pub files: Vec<DataFile>,
    /// Index files folded into `files`. A concurrent add or delete of one of these is not disjoint.
    pub removed: Vec<String>,
    /// New index rows in `files`, not rows copied from `removed`.
    pub entries: u64,
    pub spec_id: i32,
    pub schema_id: i32,
    pub parent_snapshot_id: Option<i64>,
    pub def: IndexDefinition,
}

pub(crate) struct AttemptErr {
    pub error: iceberg::Error,
    pub seed: Option<Box<CommitSeed>>,
}

impl From<iceberg::Error> for AttemptErr {
    fn from(error: iceberg::Error) -> Self {
        Self { error, seed: None }
    }
}

pub(crate) fn touch_set(added: &[DataFile], removed: &[String], deletes: &[(DataFile, i32)]) -> BTreeSet<String> {
    let mut touched: BTreeSet<String> = added.iter().map(|f| f.file_path().to_string()).chain(removed.iter().cloned()).collect();
    for (file, _) in deletes {
        if let Some(path) = file.referenced_data_file() {
            touched.insert(path);
        } else if file.content_type() != DataContentType::Data {
            // A delete file that names no data file can apply to any of them.
            touched.insert(file.file_path().to_string());
        }
    }
    touched
}

/// Schema, partition spec, and every concurrent snapshot leave `seed`'s data files alone.
pub(crate) async fn can_rebase(catalog: &dyn Catalog, ident: &TableIdent, seed: &CommitSeed) -> Result<bool> {
    if seed.keyed || crate::mutate::snapshot_landed(catalog, ident, seed.base_snapshot_id).await {
        return Ok(false);
    }
    let table = catalog.load_table(ident).await?;
    let meta = table.metadata();
    if meta.uuid() != seed.uuid || meta.current_schema_id() != seed.schema_id || meta.default_partition_spec_id() != seed.default_spec_id {
        return Ok(false);
    }
    let specs: BTreeSet<i32> = meta.partition_specs_iter().map(|s| s.spec_id()).collect();
    if specs != seed.spec_ids {
        return Ok(false);
    }
    if !snapshots_are_disjoint(&table, seed.parent_snapshot_id, &seed.touched).await? {
        return Ok(false);
    }
    for index in &seed.indexes {
        if crate::mutate::snapshot_landed(catalog, &index.ident, index.snapshot_id).await {
            continue;
        }
        let Ok(index_table) = catalog.load_table(&index.ident).await else {
            return Ok(false);
        };
        if index_table.metadata().current_schema_id() != index.schema_id || index_table.metadata().default_partition_spec_id() != index.spec_id {
            return Ok(false);
        }
        let mut paths: BTreeSet<String> = index.files.iter().map(|f| f.file_path().to_string()).collect();
        paths.extend(index.removed.iter().cloned());
        if !snapshots_are_disjoint(&index_table, index.parent_snapshot_id, &paths).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Restage `seed`. Index files that already committed are not appended again.
/// `synced_snapshot_id` moves forward only when that index covers the new parent.
pub(crate) async fn rebase(catalog: &dyn Catalog, committer: &dyn TableCommitter, ident: &TableIdent, seed: &mut CommitSeed) -> Result<(i64, u64)> {
    let table = catalog.load_table(ident).await?;
    let meta = table.metadata();
    if meta.uuid() != seed.uuid || meta.current_schema_id() != seed.schema_id || meta.default_partition_spec_id() != seed.default_spec_id {
        return Err(invalid("binding_changed: admitted schema, partition spec, or table uuid no longer matches"));
    }
    let fresh_indexes = registry::list_indexes(meta)?;
    let mut snap = SnapshotBuilder::new(&table);
    snap.with_asserted_binding(seed.schema_id, seed.default_spec_id).with_asserted_uuid(seed.uuid);
    let new_id = snap.snapshot_id();
    let new_seq = snap.sequence_number();
    for (spec, files) in grouped(&seed.added_data) {
        snap.add_data_files(spec, files);
    }
    snap.add_delete_files(seed.added_deletes.iter().cloned());
    snap.remove_delete_files(seed.removed_deletes.iter().cloned());
    snap.remove_data_files(seed.removed_data.iter().cloned());
    for (k, v) in &seed.summary {
        snap.set_summary_property(k, v);
    }

    let mut index_entries = 0u64;
    let mut index_changes = Vec::new();
    for index in &mut seed.indexes {
        let Some(mut def) = fresh_indexes.get(&index.def.name).cloned() else {
            continue;
        };
        if def.column_field_id != index.def.column_field_id || def.generation != index.def.generation {
            continue;
        }
        let landed = crate::mutate::snapshot_landed(catalog, &index.ident, index.snapshot_id).await;
        if !index_covers_parent(&table, &def).await? {
            continue;
        }
        if !landed && (!index.files.is_empty() || !index.removed.is_empty()) {
            let index_table = crate::manager::ensure_index_v3(catalog, catalog.load_table(&index.ident).await?).await?;
            let index_meta = index_table.metadata();
            if index_meta.current_schema_id() != index.schema_id || index_meta.default_partition_spec_id() != index.spec_id {
                return Err(invalid("binding_changed: index schema or partition spec changed"));
            }
            let mut isnap = SnapshotBuilder::new(&index_table);
            isnap.with_asserted_binding(index.schema_id, index.spec_id);
            let new_idx_id = isnap.snapshot_id();
            if !index.files.is_empty() {
                isnap.add_data_files(index.spec_id, index.files.clone());
            }
            if !index.removed.is_empty() {
                isnap.remove_data_files(index.removed.iter().cloned());
            }
            index_changes.push(isnap.build().await?);
            // Track the new index snapshot id so if a non-atomic rebase lands the index
            // change before conflicting on `base`, the next rebase attempt won't re-append it.
            index.snapshot_id = new_idx_id;
            index_entries += index.entries;
        } else if landed {
            index_entries += index.entries;
        }
        def.synced_snapshot_id = Some(new_id);
        def.synced_sequence_number = new_seq;
        snap.add_update(TableUpdate::SetProperties {
            updates: HashMap::from([(def.property_key(), def.to_property_value()?)]),
        });
    }
    seed.base_snapshot_id = new_id;
    let base = snap.build().await?;
    match commit_rebased(committer, index_changes, base).await {
        Ok(()) => Ok((new_id, index_entries)),
        Err(_) if crate::mutate::snapshot_landed(catalog, ident, new_id).await => Ok((new_id, index_entries)),
        Err(e) => Err(e),
    }
}

fn grouped(files: &[(DataFile, i32)]) -> Vec<(i32, Vec<DataFile>)> {
    let mut order = Vec::new();
    let mut by_spec: HashMap<i32, Vec<DataFile>> = HashMap::new();
    for (file, spec) in files {
        if !by_spec.contains_key(spec) {
            order.push(*spec);
        }
        by_spec.entry(*spec).or_default().push(file.clone());
    }
    order.into_iter().filter_map(|spec| by_spec.remove(&spec).map(|files| (spec, files))).collect()
}

async fn commit_rebased(committer: &dyn TableCommitter, index_changes: Vec<TableChange>, base: TableChange) -> Result<()> {
    let _guard = committer.acquire_commit_guard(CommitPhase::Rebase).await;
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

async fn index_covers_parent(base: &Table, def: &IndexDefinition) -> Result<bool> {
    let Some(synced) = def.synced_snapshot_id else {
        return Ok(false);
    };
    let Some(current) = base.metadata().current_snapshot_id() else {
        return Ok(true);
    };
    // Both plans below would enumerate exactly the same snapshot. Don't read its
    // manifests twice per synced index while a rebasing writer holds the commit lock.
    if synced == current {
        return Ok(true);
    }
    let live: Vec<String> = base
        .scan()
        .snapshot_id(current)
        .select_empty()
        .build()?
        .plan_files()
        .await?
        .map_ok(|t| t.data_file_path().to_string())
        .try_collect()
        .await?;
    let covered = covered_files(base, def).await?;
    Ok(live.iter().all(|path| covered.contains(path)))
}

/// Concurrent snapshots may add or delete other data files. They may not touch `touched`,
/// and they may not add an equality delete. A missing parent (rollback) is not disjoint.
pub(crate) async fn snapshots_are_disjoint(table: &Table, parent: Option<i64>, touched: &BTreeSet<String>) -> Result<bool> {
    let Some(current) = table.metadata().current_snapshot_id() else {
        return Ok(parent.is_none());
    };
    if parent == Some(current) {
        return Ok(true);
    }
    let mut saw_parent = parent.is_none();
    for snap in iceberg::util::snapshot::ancestors_of(&table.metadata_ref(), current) {
        if parent == Some(snap.snapshot_id()) {
            saw_parent = true;
            break;
        }
        let list = table.manifest_list_reader(&snap).load().await?;
        for mf in list.entries() {
            let body = table.manifest_reader().read(mf).await?;
            for entry in body.entries() {
                if entry.snapshot_id() != Some(snap.snapshot_id()) {
                    continue;
                }
                let file = entry.data_file();
                match (mf.content, file.content_type(), entry.status()) {
                    (_, DataContentType::EqualityDeletes, ManifestStatus::Added) => return Ok(false),
                    (ManifestContentType::Data, DataContentType::Data, ManifestStatus::Added | ManifestStatus::Deleted)
                        if touched.contains(file.file_path()) =>
                    {
                        return Ok(false);
                    }
                    (ManifestContentType::Deletes, DataContentType::PositionDeletes, ManifestStatus::Added) => match file.referenced_data_file() {
                        Some(referenced) if !touched.contains(&referenced) => {}
                        _ => return Ok(false),
                    },
                    _ => {}
                }
            }
        }
    }
    Ok(saw_parent)
}
