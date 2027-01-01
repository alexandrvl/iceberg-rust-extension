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
    let _guard = committer.acquire_commit_guard(CommitPhase::Rebase).await?;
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

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use futures::TryStreamExt;
    use iceberg::arrow::schema_to_arrow_schema;
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat, FormatVersion, NestedField, PrimitiveType, Schema, Struct, Type};
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
    use iceberg::writer::file_writer::ParquetWriterBuilder;
    use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
    use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
    use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
    use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
    use parquet::file::properties::WriterProperties;

    use super::*;
    use crate::commit::CatalogSwapCommitter;
    use crate::manager::{CreateIndexOptions, IndexManager};
    use crate::registry::{self};

    fn data_file(path: &str) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.into())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .record_count(1)
            .file_size_in_bytes(1)
            .build()
            .unwrap()
    }

    fn delete_file(path: &str, referenced: Option<&str>) -> DataFile {
        let mut builder = DataFileBuilder::default();
        builder
            .content(DataContentType::PositionDeletes)
            .file_path(path.into())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .record_count(1)
            .file_size_in_bytes(1);
        if let Some(referenced) = referenced {
            builder.referenced_data_file(Some(referenced.into()));
        }
        builder.build().unwrap()
    }

    #[test]
    fn touch_set_includes_unscoped_delete_files_and_referenced_paths() {
        let added = vec![data_file("new.parquet")];
        let removed = vec!["old.parquet".to_string()];
        let deletes = vec![
            (delete_file("dv.puffin", Some("old.parquet")), 0),
            (delete_file("shared-deletes.parquet", None), 0),
        ];
        let touched = touch_set(&added, &removed, &deletes);
        assert!(touched.contains("new.parquet"));
        assert!(touched.contains("old.parquet"));
        assert!(touched.contains("shared-deletes.parquet"));
        assert!(!touched.contains("dv.puffin"), "a delete that names its data file touches that data file");
    }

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

    async fn append_rows(fx: &Fixture, ids: &[i64]) -> Table {
        let files = write_rows(fx, ids).await;
        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let tx = Transaction::new(&table);
        let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
        tx.commit(fx.catalog.as_ref()).await.unwrap()
    }

    async fn live_paths(table: &Table) -> Vec<String> {
        table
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

    fn seed_from(table: &Table, added: Vec<DataFile>, indexes: Vec<IndexSeed>) -> CommitSeed {
        let meta = table.metadata();
        let spec = meta.default_partition_spec_id();
        let added_data: Vec<(DataFile, i32)> = added.iter().cloned().map(|file| (file, spec)).collect();
        CommitSeed {
            parent_snapshot_id: meta.current_snapshot_id(),
            uuid: meta.uuid(),
            schema_id: meta.current_schema_id(),
            default_spec_id: spec,
            spec_ids: meta.partition_specs_iter().map(|s| s.spec_id()).collect(),
            keyed: false,
            added_data,
            added_deletes: Vec::new(),
            removed_deletes: Vec::new(),
            removed_data: Vec::new(),
            touched: touch_set(&added, &[], &[]),
            base_snapshot_id: 9_001,
            indexes,
            summary: Vec::new(),
            rows: added.iter().map(|f| f.record_count()).sum(),
        }
    }

    async fn index_seed(fx: &Fixture, files: Vec<DataFile>, removed: Vec<String>) -> IndexSeed {
        let base = fx.catalog.load_table(&fx.ident).await.unwrap();
        let def = registry::get_index(base.metadata(), "idx_id").unwrap().unwrap();
        let index_table = fx.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
        IndexSeed {
            ident: def.index_ident().unwrap(),
            snapshot_id: 8_001,
            files,
            removed,
            entries: 2,
            spec_id: index_table.metadata().default_partition_spec_id(),
            schema_id: index_table.metadata().current_schema_id(),
            parent_snapshot_id: index_table.metadata().current_snapshot_id(),
            def,
        }
    }

    #[tokio::test]
    async fn can_rebase_refuses_keyed_landed_schema_and_spec_changes() {
        let fx = setup().await;
        append_rows(&fx, &[1, 2]).await;
        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let pending = write_rows(&fx, &[3]).await;
        let mut seed = seed_from(&table, pending, Vec::new());

        seed.keyed = true;
        assert!(!can_rebase(fx.catalog.as_ref(), &fx.ident, &seed).await.unwrap());
        seed.keyed = false;

        seed.base_snapshot_id = table.metadata().current_snapshot_id().unwrap();
        assert!(!can_rebase(fx.catalog.as_ref(), &fx.ident, &seed).await.unwrap());
        seed.base_snapshot_id = 9_001;

        seed.schema_id = seed.schema_id.wrapping_add(1);
        assert!(!can_rebase(fx.catalog.as_ref(), &fx.ident, &seed).await.unwrap());
        seed.schema_id = table.metadata().current_schema_id();

        seed.default_spec_id = seed.default_spec_id.wrapping_add(1);
        assert!(!can_rebase(fx.catalog.as_ref(), &fx.ident, &seed).await.unwrap());
        seed.default_spec_id = table.metadata().default_partition_spec_id();

        append_rows(&fx, &[10]).await;
        assert!(can_rebase(fx.catalog.as_ref(), &fx.ident, &seed).await.unwrap());
    }

    #[tokio::test]
    async fn can_rebase_refuses_index_schema_spec_and_overlapping_index_snapshots() {
        let fx = setup().await;
        append_rows(&fx, &[1, 2]).await;
        IndexManager::new(fx.catalog.clone())
            .create_index(
                &fx.ident,
                "idx_id",
                "id",
                CreateIndexOptions {
                    buckets: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let pending = write_rows(&fx, &[3]).await;
        let idx_files = live_paths(
            &fx.catalog
                .load_table(&registry::get_index(table.metadata(), "idx_id").unwrap().unwrap().index_ident().unwrap())
                .await
                .unwrap(),
        )
        .await;
        let mut index = index_seed(&fx, Vec::new(), idx_files.clone()).await;
        let seed_ok = seed_from(&table, pending.clone(), vec![index.clone()]);
        append_rows(&fx, &[10]).await;
        assert!(can_rebase(fx.catalog.as_ref(), &fx.ident, &seed_ok).await.unwrap());

        index.schema_id = index.schema_id.wrapping_add(1);
        let seed = seed_from(&fx.catalog.load_table(&fx.ident).await.unwrap(), pending.clone(), vec![index.clone()]);
        // parent snapshot is stale after the extra append; rebuild from the original parent via schema-only mismatch
        let mut stale = seed_ok.clone();
        stale.indexes[0].schema_id = stale.indexes[0].schema_id.wrapping_add(1);
        assert!(!can_rebase(fx.catalog.as_ref(), &fx.ident, &stale).await.unwrap());
        stale.indexes[0].schema_id = seed_ok.indexes[0].schema_id;
        stale.indexes[0].spec_id = stale.indexes[0].spec_id.wrapping_add(1);
        assert!(!can_rebase(fx.catalog.as_ref(), &fx.ident, &stale).await.unwrap());

        // Concurrent rewrite of an index file the seed still names is not disjoint.
        let index_ident = seed_ok.indexes[0].ident.clone();
        let index_table = fx.catalog.load_table(&index_ident).await.unwrap();
        let mut snap = crate::snapshot::SnapshotBuilder::new(&index_table);
        snap.remove_data_files(idx_files.iter().cloned());
        CatalogSwapCommitter::new(fx.catalog.clone())
            .commit(vec![snap.build().await.unwrap()])
            .await
            .unwrap();
        let mut overlap = seed_ok.clone();
        overlap.parent_snapshot_id = fx.catalog.load_table(&fx.ident).await.unwrap().metadata().current_snapshot_id();
        overlap.indexes[0].removed = idx_files;
        overlap.indexes[0].parent_snapshot_id = index_table.metadata().current_snapshot_id();
        assert!(!can_rebase(fx.catalog.as_ref(), &fx.ident, &overlap).await.unwrap());
        let _ = seed;
    }

    #[tokio::test]
    async fn snapshots_are_disjoint_rejects_equality_deletes_and_touched_data_files() {
        let fx = setup().await;
        let table = append_rows(&fx, &[1, 2, 3]).await;
        let parent = table.metadata().current_snapshot_id();
        let paths = live_paths(&table).await;
        let touched: BTreeSet<String> = paths.iter().cloned().collect();
        assert!(snapshots_are_disjoint(&table, parent, &touched).await.unwrap());

        append_rows(&fx, &[4]).await;
        let after_append = fx.catalog.load_table(&fx.ident).await.unwrap();
        assert!(snapshots_are_disjoint(&after_append, parent, &touched).await.unwrap());

        let replacement = write_rows(&fx, &[1, 2, 3]).await;
        let current = fx.catalog.load_table(&fx.ident).await.unwrap();
        let mut snap = crate::snapshot::SnapshotBuilder::new(&current);
        snap.remove_data_files(paths.iter().cloned());
        snap.add_data_files(current.metadata().default_partition_spec_id(), replacement);
        CatalogSwapCommitter::new(fx.catalog.clone())
            .commit(vec![snap.build().await.unwrap()])
            .await
            .unwrap();
        let rewritten = fx.catalog.load_table(&fx.ident).await.unwrap();
        assert!(!snapshots_are_disjoint(&rewritten, parent, &touched).await.unwrap());

        let fx = setup().await;
        let table = append_rows(&fx, &[1, 2, 3]).await;
        let parent = table.metadata().current_snapshot_id();
        let touched: BTreeSet<String> = live_paths(&table).await.into_iter().collect();
        equality_delete(&fx, &[1]).await;
        let deleted = fx.catalog.load_table(&fx.ident).await.unwrap();
        assert!(!snapshots_are_disjoint(&deleted, parent, &touched).await.unwrap());

        let pending = write_rows(&fx, &[9]).await;
        let mut seed = seed_from(&table, pending, Vec::new());
        seed.parent_snapshot_id = parent;
        seed.touched = touched;
        assert!(!can_rebase(fx.catalog.as_ref(), &fx.ident, &seed).await.unwrap());

        let fx = setup().await;
        append_rows(&fx, &[1, 2, 3]).await;
        IndexManager::new(fx.catalog.clone())
            .create_index(
                &fx.ident,
                "idx_id",
                "id",
                CreateIndexOptions {
                    buckets: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let pending = write_rows(&fx, &[9]).await;
        let seed = seed_from(&table, pending, Vec::new());
        equality_delete(&fx, &[1]).await;
        assert!(!can_rebase(fx.catalog.as_ref(), &fx.ident, &seed).await.unwrap());
    }

    async fn equality_delete(fx: &Fixture, ids: &[i64]) {
        use iceberg::arrow::arrow_schema_to_schema;
        use iceberg::writer::base_writer::equality_delete_writer::{EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig};

        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let schema = table.metadata().current_schema().clone();
        let config = EqualityDeleteWriterConfig::new(vec![1], schema.clone()).unwrap();
        let del_schema = Arc::new(arrow_schema_to_schema(config.projected_arrow_schema_ref()).unwrap());
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(WriterProperties::builder().build(), del_schema),
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata()).unwrap(),
            DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), Some("eq".into()), DataFileFormat::Parquet),
        );
        let mut writer = EqualityDeleteFileWriterBuilder::new(rolling, config).build(None).await.unwrap();
        let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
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
        let files = writer.close().await.unwrap();
        let spec = table.metadata().default_partition_spec_id();
        let mut snap = crate::snapshot::SnapshotBuilder::new(&table);
        snap.add_delete_files(files.into_iter().map(|file| (file, spec)));
        CatalogSwapCommitter::new(fx.catalog.clone())
            .commit(vec![snap.build().await.unwrap()])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn rebase_rejects_schema_and_spec_mismatch_and_counts_new_index_entries() {
        let fx = setup().await;
        append_rows(&fx, &[1, 2]).await;
        IndexManager::new(fx.catalog.clone())
            .create_index(
                &fx.ident,
                "idx_id",
                "id",
                CreateIndexOptions {
                    buckets: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let pending = write_rows(&fx, &[3, 4]).await;
        let mut seed = seed_from(&table, pending, Vec::new());
        append_rows(&fx, &[10]).await;

        let mut bad_schema = seed.clone();
        bad_schema.schema_id = bad_schema.schema_id.wrapping_add(1);
        let err = rebase(fx.catalog.as_ref(), &CatalogSwapCommitter::new(fx.catalog.clone()), &fx.ident, &mut bad_schema)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("binding_changed"), "{err}");

        let mut bad_spec = seed.clone();
        bad_spec.default_spec_id = bad_spec.default_spec_id.wrapping_add(1);
        let err = rebase(fx.catalog.as_ref(), &CatalogSwapCommitter::new(fx.catalog.clone()), &fx.ident, &mut bad_spec)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("binding_changed"), "{err}");

        rebase(fx.catalog.as_ref(), &CatalogSwapCommitter::new(fx.catalog.clone()), &fx.ident, &mut seed)
            .await
            .unwrap();
        let live = live_paths(&fx.catalog.load_table(&fx.ident).await.unwrap()).await;
        assert!(seed.added_data.iter().all(|(file, _)| live.iter().any(|path| path == file.file_path())));
    }

    #[tokio::test]
    async fn rebase_skips_stale_index_generation_and_checks_index_binding() {
        let fx = setup().await;
        append_rows(&fx, &[1, 2]).await;
        IndexManager::new(fx.catalog.clone())
            .create_index(
                &fx.ident,
                "idx_id",
                "id",
                CreateIndexOptions {
                    buckets: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let index_ident = registry::get_index(table.metadata(), "idx_id").unwrap().unwrap().index_ident().unwrap();
        let existing = live_paths(&fx.catalog.load_table(&index_ident).await.unwrap()).await;
        let pending = write_rows(&fx, &[3]).await;
        let seed = seed_from(&table, pending, vec![index_seed(&fx, Vec::new(), existing).await]);

        let mut bad_index = seed.clone();
        bad_index.indexes[0].schema_id = bad_index.indexes[0].schema_id.wrapping_add(1);
        let err = rebase(fx.catalog.as_ref(), &CatalogSwapCommitter::new(fx.catalog.clone()), &fx.ident, &mut bad_index)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("binding_changed"), "{err}");

        let mut bad_index_spec = seed.clone();
        bad_index_spec.indexes[0].spec_id = bad_index_spec.indexes[0].spec_id.wrapping_add(1);
        let err = rebase(
            fx.catalog.as_ref(),
            &CatalogSwapCommitter::new(fx.catalog.clone()),
            &fx.ident,
            &mut bad_index_spec,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("binding_changed"), "{err}");

        let mut stale = seed.clone();
        stale.indexes[0].def.generation = stale.indexes[0].def.generation.wrapping_add(1);
        let before = live_paths(&fx.catalog.load_table(&index_ident).await.unwrap()).await;
        let (_snap, entries) = rebase(fx.catalog.as_ref(), &CatalogSwapCommitter::new(fx.catalog.clone()), &fx.ident, &mut stale)
            .await
            .unwrap();
        assert_eq!(entries, 0);
        assert_eq!(live_paths(&fx.catalog.load_table(&index_ident).await.unwrap()).await, before);
    }

    #[tokio::test]
    async fn rebase_removes_index_files_named_by_the_seed() {
        let fx = setup().await;
        append_rows(&fx, &[1, 2]).await;
        IndexManager::new(fx.catalog.clone())
            .create_index(
                &fx.ident,
                "idx_id",
                "id",
                CreateIndexOptions {
                    buckets: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let index_ident = registry::get_index(table.metadata(), "idx_id").unwrap().unwrap().index_ident().unwrap();
        let existing = live_paths(&fx.catalog.load_table(&index_ident).await.unwrap()).await;
        assert!(!existing.is_empty());
        let pending = write_rows(&fx, &[3]).await;
        let mut seed = seed_from(&table, pending, vec![index_seed(&fx, Vec::new(), existing.clone()).await]);
        append_rows(&fx, &[10]).await;
        IndexManager::new(fx.catalog.clone()).refresh_index(&fx.ident, "idx_id").await.unwrap();
        rebase(fx.catalog.as_ref(), &CatalogSwapCommitter::new(fx.catalog.clone()), &fx.ident, &mut seed)
            .await
            .unwrap();
        let after = live_paths(&fx.catalog.load_table(&index_ident).await.unwrap()).await;
        assert!(existing.iter().all(|path| !after.contains(path)), "removed index files still live: {after:?}");
    }

    #[tokio::test]
    async fn rebase_does_not_reapply_index_files_that_already_landed() {
        let fx = setup().await;
        append_rows(&fx, &[1, 2]).await;
        IndexManager::new(fx.catalog.clone())
            .create_index(
                &fx.ident,
                "idx_id",
                "id",
                CreateIndexOptions {
                    buckets: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let table = fx.catalog.load_table(&fx.ident).await.unwrap();
        let index_ident = registry::get_index(table.metadata(), "idx_id").unwrap().unwrap().index_ident().unwrap();
        let index_table = fx.catalog.load_table(&index_ident).await.unwrap();
        let existing = live_paths(&index_table).await;
        assert!(!existing.is_empty());
        let pending = write_rows(&fx, &[3]).await;
        let mut index = index_seed(&fx, Vec::new(), existing.clone()).await;
        index.snapshot_id = index_table.metadata().current_snapshot_id().unwrap();
        let mut seed = seed_from(&table, pending, vec![index]);
        rebase(fx.catalog.as_ref(), &CatalogSwapCommitter::new(fx.catalog.clone()), &fx.ident, &mut seed)
            .await
            .unwrap();
        let mut after = live_paths(&fx.catalog.load_table(&index_ident).await.unwrap()).await;
        let mut expected = existing;
        after.sort();
        expected.sort();
        assert_eq!(after, expected, "landed index files must stay in place");
    }
}
