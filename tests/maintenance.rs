//! Phase 4: data/index compaction with pointer remap, snapshot expiry.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::Reference;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataFileFormat, Datum, FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_index_ext::commit::CatalogSwapCommitter;
use iceberg_index_ext::mutate::{RowFilter, UpdateFn};
use iceberg_index_ext::{
    CreateIndexOptions, DataCompactionOptions, ExpireOptions, IndexManager, IndexedQuery, Maintenance, RefreshOutcome, RowMutator, Selection,
};
use parquet::file::properties::WriterProperties;

struct Env {
    _dir: tempfile::TempDir,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

async fn setup(version: FormatVersion) -> Env {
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
            Arc::new(NestedField::optional(3, "amount", Type::Primitive(PrimitiveType::Long))),
        ])
        .build()
        .unwrap();
    let creation = TableCreation::builder().name("orders".into()).schema(schema).format_version(version).build();
    catalog.create_table(&ns, creation).await.unwrap();
    Env {
        _dir: dir,
        catalog,
        ident: TableIdent::new(ns, "orders".into()),
    }
}

fn email(i: i64) -> String {
    format!("user{}@example.com", i % 1000)
}

async fn append(env: &Env, ids: std::ops::Range<i64>, chunk: usize) -> Table {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let props = WriterProperties::builder().set_max_row_group_row_count(Some(64)).build();
    let ids: Vec<i64> = ids.collect();
    let mut files = vec![];
    for part in ids.chunks(chunk) {
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(props.clone(), schema.clone()),
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata()).unwrap(),
            DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
        );
        let mut w = DataFileWriterBuilder::new(rolling).build(None).await.unwrap();
        let batch = RecordBatch::try_new(
            arrow.clone(),
            vec![
                Arc::new(Int64Array::from(part.to_vec())) as ArrayRef,
                Arc::new(StringArray::from(part.iter().map(|i| email(*i)).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(part.iter().map(|i| i * 10).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        w.write(batch).await.unwrap();
        files.extend(w.close().await.unwrap());
    }
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap()
}

fn col_i64(b: &RecordBatch, name: &str) -> Int64Array {
    b.column_by_name(name).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().clone()
}

/// Sorted (id, amount) pairs.
fn rows(batches: &[RecordBatch]) -> Vec<(i64, i64)> {
    let mut v: Vec<(i64, i64)> = batches
        .iter()
        .flat_map(|b| {
            let id = col_i64(b, "id");
            let am = col_i64(b, "amount");
            (0..b.num_rows()).map(move |i| (id.value(i), am.value(i))).collect::<Vec<_>>()
        })
        .collect();
    v.sort();
    v
}

async fn scan_rows(env: &Env, keys: Option<&[&str]>) -> Vec<(i64, i64)> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let mut b = table.scan().select(["id", "amount"]);
    if let Some(k) = keys {
        b = b.with_filter(Reference::new("email").is_in(k.iter().map(|k| Datum::string(*k))));
    }
    let batches: Vec<RecordBatch> = b.build().unwrap().to_arrow().await.unwrap().try_collect().await.unwrap();
    rows(&batches)
}

async fn lookup_rows(env: &Env, keys: &[&str]) -> (Vec<(i64, i64)>, iceberg_index_ext::LookupStats) {
    let q = IndexedQuery::new(env.catalog.clone());
    let k: Vec<Datum> = keys.iter().map(|s| Datum::string(*s)).collect();
    let r = q.get_by_keys(&env.ident, "email", &k, Some(&["id", "amount"])).await.unwrap();
    (rows(&r.batches), r.stats)
}

fn mutator(env: &Env) -> RowMutator {
    RowMutator::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())))
}

fn by_email(k: &[&str]) -> Selection {
    Selection::Keys {
        column: "email".into(),
        keys: k.iter().map(|s| Datum::string(*s)).collect(),
    }
}

fn id_filter(f: impl Fn(i64) -> bool + Send + Sync + 'static) -> RowFilter {
    Arc::new(move |b: &RecordBatch| {
        let id = col_i64(b, "id");
        Ok((0..b.num_rows()).map(|i| Some(f(id.value(i)))).collect::<BooleanArray>())
    })
}

fn add_amount(delta: i64) -> UpdateFn {
    Arc::new(move |b: &RecordBatch| {
        let am = col_i64(b, "amount");
        let new: Int64Array = am.iter().map(|v| v.map(|v| v + delta)).collect();
        let mut cols = b.columns().to_vec();
        let i = b.schema().index_of("amount").unwrap();
        cols[i] = Arc::new(new);
        Ok(RecordBatch::try_new(b.schema(), cols).unwrap())
    })
}

fn maint(env: &Env) -> Maintenance {
    Maintenance::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())))
}

async fn create_idx(env: &Env) {
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 4,
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

async fn delete_files(env: &Env) -> usize {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    tasks.iter().map(|t| t.deletes().len()).sum()
}

async fn index_rows(env: &Env) -> u64 {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::registry::get_index(table.metadata(), "idx_email").unwrap().unwrap();
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let b: Vec<RecordBatch> = idx.scan().build().unwrap().to_arrow().await.unwrap().try_collect().await.unwrap();
    b.iter().map(|b| b.num_rows() as u64).sum()
}

async fn check_all(env: &Env) {
    for k in ["user7@example.com", "user8@example.com", "user999@example.com"] {
        let (got, _) = lookup_rows(env, &[k]).await;
        assert_eq!(got, scan_rows(env, Some(&[k])).await, "{k}");
    }
}

async fn compaction_remaps_pointers(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..3000, 1000).await;
    create_idx(&env).await;
    let m = mutator(&env);
    m.delete(&env.ident, Selection::All, Some(id_filter(|id| id % 10 == 7))).await.unwrap();
    m.update(&env.ident, by_email(&["user8@example.com"]), None, add_amount(1)).await.unwrap();
    let before = scan_rows(&env, None).await;
    assert_eq!(index_rows(&env).await, 3000 + 3);
    assert!(delete_files(&env).await > 0);

    let mx = maint(&env);
    let c = mx.compact_data_files(&env.ident, DataCompactionOptions::default()).await.unwrap();
    // v3: DVs are file-scoped, the 3-row file written by the UPDATE has none.
    // v2: the partition-scoped delete file of the UPDATE commit also applies to that file.
    let (files, rows) = if version == FormatVersion::V3 { (3, 2697) } else { (4, 2700) };
    assert_eq!(c.files_removed, files, "{c:?}");
    assert_eq!(c.rows, rows, "{c:?}");
    assert_eq!(c.index_entries, rows, "{c:?}");
    assert!(c.delete_files_removed > 0, "{c:?}");
    assert_eq!(scan_rows(&env, None).await, before);
    assert_eq!(delete_files(&env).await, 0);
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    assert_eq!(
        table.metadata().current_snapshot().unwrap().summary().operation,
        iceberg::spec::Operation::Replace
    );

    // Lookups go through point reads of the new files only; old pointers are stale.
    let (got, stats) = lookup_rows(&env, &["user8@example.com"]).await;
    assert_eq!(got, scan_rows(&env, Some(&["user8@example.com"])).await);
    assert_eq!(stats.catchup_files, 0, "{stats:?}");
    assert!(stats.stale_pointers > 0, "{stats:?}");
    check_all(&env).await;

    // Index compaction purges stale pointers.
    let ic = mx.compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(ic.committed, "{ic:?}");
    assert_eq!(ic.entries_after, 2700, "{ic:?}");
    assert_eq!(index_rows(&env).await, 2700);
    let (_, stats) = lookup_rows(&env, &["user8@example.com"]).await;
    assert_eq!(stats.stale_pointers, 0, "{stats:?}");
    check_all(&env).await;

    // Second index compaction: nothing to do.
    let ic = mx.compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(!ic.committed, "{ic:?}");
    // Nothing left to compact either.
    let c = mx.compact_data_files(&env.ident, DataCompactionOptions::default()).await.unwrap();
    assert_eq!(c.files_removed, 0);
}

#[tokio::test]
async fn compaction_remaps_pointers_v3() {
    compaction_remaps_pointers(FormatVersion::V3).await;
}

#[tokio::test]
async fn compaction_remaps_pointers_v2() {
    compaction_remaps_pointers(FormatVersion::V2).await;
}

#[tokio::test]
async fn index_compaction_drops_deleted_rows_only() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..1000, 500).await;
    create_idx(&env).await;
    mutator(&env).delete(&env.ident, Selection::All, Some(id_filter(|id| id < 100))).await.unwrap();
    let ic = maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    assert_eq!((ic.entries_before, ic.entries_after), (1000, 900), "{ic:?}");
    let (got, stats) = lookup_rows(&env, &["user5@example.com", "user150@example.com"]).await;
    assert_eq!(got, vec![(150, 1500)]);
    assert_eq!(stats.deleted_rows, 0, "{stats:?}");
}

#[tokio::test]
async fn lagging_index_survives_compaction() {
    // An index that lags behind is not remapped by the compaction commit; it must still
    // answer correctly (catch-up) and refresh incrementally afterwards.
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..1000, 500).await;
    create_idx(&env).await;
    append(&env, 1000..1500, 500).await; // index now lags
    mutator(&env)
        .delete(&env.ident, Selection::All, Some(id_filter(|id| id % 2 == 0)))
        .await
        .unwrap();
    maint(&env).compact_data_files(&env.ident, DataCompactionOptions::default()).await.unwrap();
    check_all(&env).await;
    let r = IndexManager::new(env.catalog.clone()).refresh_index(&env.ident, "idx_email").await.unwrap();
    assert!(matches!(r, RefreshOutcome::Incremental { .. }), "{r:?}");
    check_all(&env).await;
    let (_, stats) = lookup_rows(&env, &["user7@example.com"]).await;
    assert_eq!(stats.catchup_files, 0, "{stats:?}");
}

#[tokio::test]
async fn small_file_compaction() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..400, 100).await;
    create_idx(&env).await;
    let c = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                rewrite_files_with_deletes: true,
                small_file_bytes: Some(1 << 30),
            },
        )
        .await
        .unwrap();
    assert_eq!((c.files_removed, c.files_added), (4, 1), "{c:?}");
    assert_eq!(scan_rows(&env, None).await.len(), 400);
    check_all(&env).await;
}

#[tokio::test]
async fn expire_snapshots_keeps_indexes_usable() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..500, 250).await;
    create_idx(&env).await;
    append(&env, 500..1000, 250).await; // lagging index
    let m = mutator(&env);
    m.delete(&env.ident, by_email(&["user7@example.com"]), None).await.unwrap();
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64 + 1;
    let o = maint(&env)
        .expire_snapshots(
            &env.ident,
            ExpireOptions {
                older_than_ms: Some(now),
                retain_last: Some(1),
            },
        )
        .await
        .unwrap();
    assert!(o.base_expired >= 2, "{o:?}");
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    assert_eq!(table.metadata().snapshots().count(), 1);
    check_all(&env).await;
    let (_, stats) = lookup_rows(&env, &["user8@example.com"]).await;
    assert!(stats.used_index && stats.catchup_files == 0, "{stats:?}");
    maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    check_all(&env).await;
}

#[tokio::test]
async fn orphan_files_are_removed() {
    use iceberg_index_ext::{LocalFileLister, OrphanOptions};
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..2000, 500).await;
    create_idx(&env).await;
    mutator(&env).delete(&env.ident, by_email(&["user1@example.com"]), None).await.unwrap();
    maint(&env).compact_data_files(&env.ident, Default::default()).await.unwrap();
    maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    let before = scan_rows(&env, None).await;

    // Leftovers of a failed commit in the base table and in the index table.
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = IndexManager::new(env.catalog.clone()).list_indexes(&env.ident).await.unwrap().remove(0);
    let index = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let junk = [
        format!("{}/data/junk-{}.parquet", base.metadata().location(), uuid::Uuid::new_v4()),
        format!("{}/metadata/junk-m0.avro", index.metadata().location()),
    ];
    for j in &junk {
        base.file_io().new_output(j).unwrap().write(b"x".to_vec().into()).await.unwrap();
    }
    let future = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64 + 60_000;

    // Safety window: nothing newer than `older_than_ms` is touched.
    let o = maint(&env)
        .remove_orphan_files(&env.ident, &LocalFileLister, OrphanOptions::default())
        .await
        .unwrap();
    assert!(o.orphans.is_empty(), "{o:?}");

    let dry = OrphanOptions {
        older_than_ms: future,
        dry_run: true,
    };
    let o = maint(&env).remove_orphan_files(&env.ident, &LocalFileLister, dry).await.unwrap();
    for j in &junk {
        assert!(o.orphans.iter().any(|p| p.ends_with(j.rsplit('/').next().unwrap())), "{j} not in {o:?}");
        assert!(base.file_io().exists(j).await.unwrap());
    }
    // Compaction leftovers (old data files, DVs, old index files) are referenced by older
    // snapshots, so only the junk is orphaned until snapshots expire.
    assert_eq!(o.orphans.len(), 2, "{o:?}");

    let opts = OrphanOptions {
        older_than_ms: future,
        dry_run: false,
    };
    maint(&env).remove_orphan_files(&env.ident, &LocalFileLister, opts.clone()).await.unwrap();
    for j in &junk {
        assert!(!base.file_io().exists(j).await.unwrap());
    }

    // After expiring all but the last snapshot, manifests and manifest lists of the expired
    // snapshots become orphans (rewritten data files stay: the surviving snapshot still
    // lists them as DELETED entries, which count as referenced).
    maint(&env)
        .expire_snapshots(
            &env.ident,
            ExpireOptions {
                older_than_ms: Some(future),
                retain_last: Some(1),
            },
        )
        .await
        .unwrap();
    let o = maint(&env).remove_orphan_files(&env.ident, &LocalFileLister, opts).await.unwrap();
    assert!(o.orphans.iter().any(|p| p.contains("/metadata/snap-")), "{o:?}");
    assert!(o.orphans.iter().all(|p| p.contains("/metadata/")), "{o:?}");
    assert_eq!(scan_rows(&env, None).await, before);
    check_all(&env).await;
    assert!(
        maint(&env)
            .remove_orphan_files(
                &env.ident,
                &LocalFileLister,
                OrphanOptions {
                    older_than_ms: future,
                    dry_run: true
                }
            )
            .await
            .unwrap()
            .orphans
            .is_empty()
    );
}

async fn index_files_per_bucket(env: &Env) -> Vec<usize> {
    use iceberg::spec::{Literal, PrimitiveLiteral};
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::registry::get_index(table.metadata(), "idx_email").unwrap().unwrap();
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let tasks: Vec<iceberg::scan::FileScanTask> = idx.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut counts: HashMap<i32, std::collections::HashSet<String>> = HashMap::new();
    for task in &tasks {
        let Some(partition) = task.partition() else {
            continue;
        };
        let fields = partition.fields();
        let Some(lit) = fields.first().and_then(|f| f.as_ref()).and_then(Literal::as_primitive_literal) else {
            continue;
        };
        let PrimitiveLiteral::Int(id) = lit else {
            continue;
        };
        counts.entry(id).or_default().insert(task.data_file_path().to_string());
    }
    let mut sizes: Vec<usize> = counts.values().map(std::collections::HashSet::len).collect();
    sizes.sort_unstable();
    sizes
}

/// An append-only index with a bucket over 8 files is rewritten even though every entry is live.
#[tokio::test]
async fn live_bucket_over_file_limit_is_rewritten() {
    let env = setup(FormatVersion::V2).await;
    let mgr = IndexManager::new(env.catalog.clone());
    append(&env, 0..40, 40).await;
    mgr.create_index(
        &env.ident,
        "idx_email",
        "email",
        CreateIndexOptions {
            buckets: 4,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for i in 0..12 {
        let start = 40 + i * 30;
        append(&env, start..start + 30, 30).await;
        mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    }
    let before = index_files_per_bucket(&env).await;
    assert!(before.iter().any(|n| *n > 8), "files per bucket before = {before:?}");
    let rows_before = index_rows(&env).await;

    let ic = maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(ic.committed, "{ic:?}");
    assert_eq!(ic.entries_before, rows_before, "{ic:?}");
    assert_eq!(ic.entries_after, ic.entries_before, "{ic:?}");
    assert!(ic.files_after < ic.files_before, "{ic:?}");
    let after = index_files_per_bucket(&env).await;
    assert!(after.iter().all(|n| *n == 1), "files per bucket after = {after:?}");
    assert_eq!(index_rows(&env).await, rows_before);
    check_all(&env).await;

    let again = maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(!again.committed, "{again:?}");
    assert_eq!(index_files_per_bucket(&env).await, after);
}
