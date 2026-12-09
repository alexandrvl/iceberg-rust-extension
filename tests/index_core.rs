use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::Reference;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataFileFormat, Datum, FormatVersion, Literal, NestedField, PrimitiveLiteral, PrimitiveType, Schema, Transform, Type};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::transform::create_transform_function;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, Error, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent};
use iceberg_index_ext::{CreateIndexOptions, IndexManager, IndexOrigin, IndexUse, IndexedQuery, RefreshOutcome};
use parquet::file::properties::WriterProperties;

struct Env {
    _dir: tempfile::TempDir,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

async fn setup() -> Env {
    setup_version(FormatVersion::V2).await
}

async fn setup_version(version: FormatVersion) -> Env {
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

/// Append rows `ids` as one data file per `chunk` rows, small row groups to exercise
/// multi-row-group point reads.
async fn append(env: &Env, ids: std::ops::Range<i64>, chunk: usize) -> Table {
    append_with(env, ids, chunk, WriterProperties::builder().set_max_row_group_row_count(Some(64)).build()).await
}

async fn append_with(env: &Env, ids: std::ops::Range<i64>, chunk: usize, props: WriterProperties) -> Table {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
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

/// Sorted ids of rows from a result.
fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    let mut v: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let c = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().clone();
            (0..c.len()).map(move |i| c.value(i))
        })
        .collect();
    v.sort();
    v
}

/// Ground truth with a plain iceberg scan.
async fn scan_ids(env: &Env, keys: &[&str]) -> Vec<i64> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let batches: Vec<RecordBatch> = table
        .scan()
        .with_filter(Reference::new("email").is_in(keys.iter().map(|k| Datum::string(*k))))
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    ids(&batches)
}

fn keys(k: &[&str]) -> Vec<Datum> {
    k.iter().map(|s| Datum::string(*s)).collect()
}

#[tokio::test]
async fn index_table_is_v3_for_v2_and_v3_base() {
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let env = setup_version(version).await;
        append(&env, 0..10, 10).await;
        let mgr = IndexManager::new(env.catalog.clone());
        let def = mgr.create_index(&env.ident, "idx_email", "email", Default::default()).await.unwrap();
        let base = env.catalog.load_table(&env.ident).await.unwrap();
        let index = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
        assert_eq!(base.metadata().format_version(), version);
        assert_eq!(index.metadata().format_version(), FormatVersion::V3);
        assert!(index.metadata().current_snapshot().is_some());
    }
}

#[tokio::test]
async fn create_lookup_matches_scan() {
    let env = setup().await;
    append(&env, 0..5000, 1000).await;
    let mgr = IndexManager::new(env.catalog.clone());
    let def = mgr
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 8,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(def.synced_snapshot_id.is_some());
    assert!(env.catalog.table_exists(&def.index_ident().unwrap()).await.unwrap());

    let q = IndexedQuery::new(env.catalog.clone());
    let k = ["user7@example.com", "user999@example.com", "nobody@example.com"];
    let r = q.get_by_keys(&env.ident, "email", &keys(&k), None).await.unwrap();
    assert!(r.stats.used_index);
    assert_eq!(r.stats.catchup_files, 0);
    assert_eq!(r.stats.index_hits, 10);
    assert_eq!(ids(&r.batches), scan_ids(&env, &k).await);
    assert_eq!(ids(&r.batches), vec![7, 999, 1007, 1999, 2007, 2999, 3007, 3999, 4007, 4999]);
    // full rows are returned, including non-key columns
    assert_eq!(r.schema.fields().len(), 3);

    // projection without the key column
    let r = q.get_by_keys(&env.ident, "email", &keys(&k[..1]), Some(&["amount", "id"])).await.unwrap();
    assert_eq!(r.schema.field(0).name(), "amount");
    assert_eq!(r.schema.fields().len(), 2);
    assert_eq!(r.num_rows(), 5);
}

/// Point-read vs scan routing never changes results: force every indexed file to the scan,
/// disable routing, and use the default; all must equal the plain scan. Repeated lookups on
/// one `IndexedQuery` exercise the footer and index-table caches.
#[tokio::test]
async fn scan_routing_matches_scan() {
    let env = setup().await;
    append(&env, 0..5000, 1000).await;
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
    let k: Vec<String> = (0..300).map(|i| email(i * 3)).collect();
    let k: Vec<&str> = k.iter().map(String::as_str).collect();
    let expected = scan_ids(&env, &k).await;
    assert_eq!(expected.len(), 1500);

    let always = IndexedQuery::new(env.catalog.clone()).with_scan_routing(Some(i64::MIN / 2));
    let never = IndexedQuery::new(env.catalog.clone()).with_scan_routing(None);
    let default = IndexedQuery::new(env.catalog.clone());
    for _ in 0..2 {
        let r = always.get_by_keys(&env.ident, "email", &keys(&k), None).await.unwrap();
        assert_eq!((r.stats.scan_routed_files, r.stats.point_read_files), (5, 0), "{:?}", r.stats);
        assert_eq!(ids(&r.batches), expected);

        let r = never.get_by_keys(&env.ident, "email", &keys(&k), None).await.unwrap();
        assert_eq!((r.stats.scan_routed_files, r.stats.point_read_files), (0, 5), "{:?}", r.stats);
        assert_eq!(ids(&r.batches), expected);

        let r = default.get_by_keys(&env.ident, "email", &keys(&k), None).await.unwrap();
        assert_eq!(r.stats.scan_routed_files + r.stats.point_read_files, 5, "{:?}", r.stats);
        assert_eq!(ids(&r.batches), expected);
    }
    // a limited lookup never routes
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let def = IndexManager::new(env.catalog.clone()).list_indexes(&env.ident).await.unwrap().remove(0);
    let r = always
        .get_by_keys_on_with_limit(&table, Some(&def), "email", &keys(&k), None, Some(3))
        .await
        .unwrap();
    assert_eq!((r.num_rows(), r.stats.scan_routed_files), (3, 0), "{:?}", r.stats);
}

/// Files without an offset index and without page/chunk stats (like other engines' layouts
/// where min/max cannot prune): a point read costs whole chunks, but so does the scan, so
/// the default routing keeps the point read; results equal the plain scan either way.
#[tokio::test]
async fn routing_without_offset_index_keeps_point_read() {
    use parquet::file::properties::EnabledStatistics;
    let env = setup().await;
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(4096))
        .set_statistics_enabled(EnabledStatistics::None)
        .set_offset_index_disabled(true)
        .build();
    append_with(&env, 0..20_000, 5000, props).await;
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
    let k = [email(7)];
    let k: Vec<&str> = k.iter().map(String::as_str).collect();
    let expected = scan_ids(&env, &k).await;
    assert_eq!(expected.len(), 20);
    let q = IndexedQuery::new(env.catalog.clone()).with_scan_routing(Some(0));
    let r = q.get_by_keys(&env.ident, "email", &keys(&k), None).await.unwrap();
    assert_eq!((r.stats.scan_routed_files, r.stats.point_read_files), (0, 4), "{:?}", r.stats);
    assert_eq!(ids(&r.batches), expected);
}

#[tokio::test]
async fn catch_up_then_refresh() {
    let env = setup().await;
    append(&env, 0..2000, 500).await;
    let mgr = IndexManager::new(env.catalog.clone());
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
    // writer that does not maintain the index (e.g. another engine)
    append(&env, 2000..3000, 500).await;

    let q = IndexedQuery::new(env.catalog.clone());
    let k = ["user42@example.com"];
    let r = q.get_by_keys(&env.ident, "email", &keys(&k), None).await.unwrap();
    assert_eq!(r.stats.catchup_files, 1); // 2 new files, stats-pruned to the one holding 2042
    assert_eq!(ids(&r.batches), vec![42, 1042, 2042]);
    assert_eq!(ids(&r.batches), scan_ids(&env, &k).await);

    let out = mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    assert_eq!(out, RefreshOutcome::Incremental { files: 2, entries: 1000 });
    assert_eq!(mgr.refresh_index(&env.ident, "idx_email").await.unwrap(), RefreshOutcome::UpToDate);

    let r = q.get_by_keys(&env.ident, "email", &keys(&k), None).await.unwrap();
    assert_eq!(r.stats.catchup_files, 0);
    assert_eq!(r.stats.index_hits, 3);
    assert_eq!(ids(&r.batches), vec![42, 1042, 2042]);
}

#[tokio::test]
async fn index_on_empty_table_and_no_index_fallback() {
    let env = setup().await;
    let mgr = IndexManager::new(env.catalog.clone());
    let q = IndexedQuery::new(env.catalog.clone());

    // no index → plain scan
    append(&env, 0..100, 100).await;
    let r = q.get_by_keys(&env.ident, "email", &keys(&["user5@example.com"]), None).await.unwrap();
    assert!(!r.stats.used_index);
    assert_eq!(ids(&r.batches), vec![5]);

    // index on a long column
    mgr.create_index(&env.ident, "idx_id", "id", Default::default()).await.unwrap();
    let r = q.get_by_keys(&env.ident, "id", &[Datum::long(77)], None).await.unwrap();
    assert!(r.stats.used_index);
    assert_eq!(r.stats.index_hits, 1);
    assert_eq!(ids(&r.batches), vec![77]);

    assert_eq!(mgr.list_indexes(&env.ident).await.unwrap().len(), 1);
    assert!(mgr.create_index(&env.ident, "idx_id", "id", Default::default()).await.is_err());
    mgr.drop_index(&env.ident, "idx_id").await.unwrap();
    assert!(mgr.list_indexes(&env.ident).await.unwrap().is_empty());
}

async fn set_prop(env: &Env, ident: &TableIdent, k: String, v: String) {
    let t = env.catalog.load_table(ident).await.unwrap();
    let tx = Transaction::new(&t);
    let tx = tx.update_table_properties().set(k, v).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

/// Refresh appended index entries but failed to save the new synced snapshot:
/// lookups must not return rows twice.
#[tokio::test]
async fn failed_refresh_does_not_duplicate() {
    let env = setup().await;
    append(&env, 0..1000, 500).await;
    let mgr = IndexManager::new(env.catalog.clone());
    let old = mgr.create_index(&env.ident, "idx_email", "email", Default::default()).await.unwrap();
    append(&env, 1000..2000, 500).await;
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    // simulate the lost definition update
    set_prop(&env, &env.ident, old.property_key(), old.to_property_value().unwrap()).await;

    let k = ["user3@example.com"];
    let r = IndexedQuery::new(env.catalog.clone())
        .get_by_keys(&env.ident, "email", &keys(&k), None)
        .await
        .unwrap();
    assert_eq!(r.stats.catchup_files, 1); // predicate-pruned: only the file with id 1003
    assert_eq!(ids(&r.batches), vec![3, 1003]);
    assert_eq!(ids(&r.batches), scan_ids(&env, &k).await);

    let rows_before = index_rows(&env, "idx_email").await;
    // a retried refresh converges, and the covered-snapshot mark keeps the index from growing
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    assert_eq!(index_rows(&env, "idx_email").await, rows_before);
    let r = IndexedQuery::new(env.catalog.clone())
        .get_by_keys(&env.ident, "email", &keys(&k), None)
        .await
        .unwrap();
    assert_eq!(ids(&r.batches), vec![3, 1003]);
}

/// A create that failed after creating the index table can be retried; a foreign table
/// with the same name is never dropped.
#[tokio::test]
async fn orphan_index_table_is_replaced_foreign_is_kept() {
    let env = setup().await;
    append(&env, 0..100, 100).await;
    let mgr = IndexManager::new(env.catalog.clone());
    let ns = env.ident.namespace().clone();
    let mk = |name: &str, props: Vec<(String, String)>| {
        let schema = iceberg_index_ext::schema::index_schema(&Type::Primitive(PrimitiveType::String)).unwrap();
        TableCreation::builder().name(name.into()).schema(schema).properties(props).build()
    };

    // leftover of a failed create
    env.catalog
        .create_table(
            &ns,
            mk(
                "orders__idx_a",
                vec![
                    (iceberg_index_ext::manager::PROP_BASE_TABLE.into(), env.ident.to_string()),
                    (iceberg_index_ext::manager::PROP_INDEX_NAME.into(), "a".into()),
                ],
            ),
        )
        .await
        .unwrap();
    mgr.create_index(&env.ident, "a", "email", Default::default()).await.unwrap();
    let r = IndexedQuery::new(env.catalog.clone())
        .get_by_keys(&env.ident, "email", &keys(&["user9@example.com"]), None)
        .await
        .unwrap();
    assert_eq!((r.stats.index_hits, ids(&r.batches)), (1, vec![9]));

    // unrelated table under the target name
    env.catalog.create_table(&ns, mk("orders__idx_b", vec![])).await.unwrap();
    assert!(mgr.create_index(&env.ident, "b", "email", Default::default()).await.is_err());
    assert!(env.catalog.table_exists(&TableIdent::new(ns, "orders__idx_b".into())).await.unwrap());
}

#[tokio::test]
async fn empty_base_table_index() {
    let env = setup().await;
    let mgr = IndexManager::new(env.catalog.clone());
    let def = mgr.create_index(&env.ident, "idx_email", "email", Default::default()).await.unwrap();
    assert_eq!(def.synced_snapshot_id, None);
    append(&env, 0..300, 100).await;
    let q = IndexedQuery::new(env.catalog.clone());
    let r = q.get_by_keys(&env.ident, "email", &keys(&["user1@example.com"]), None).await.unwrap();
    assert_eq!(r.stats.catchup_files, 1); // 3 new files, stats-pruned to the one holding id 1
    assert_eq!(ids(&r.batches), vec![1]);
    assert_eq!(
        mgr.refresh_index(&env.ident, "idx_email").await.unwrap(),
        RefreshOutcome::Incremental { files: 3, entries: 300 }
    );
    let r = q.get_by_keys(&env.ident, "email", &keys(&["user1@example.com"]), None).await.unwrap();
    assert_eq!((r.stats.catchup_files, r.stats.index_hits), (0, 1));
    assert_eq!(ids(&r.batches), vec![1]);
}

async fn index_data_files(env: &Env, name: &str) -> usize {
    let defs = IndexManager::new(env.catalog.clone()).list_indexes(&env.ident).await.unwrap();
    let def = defs.into_iter().find(|d| d.name == name).unwrap();
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let tasks: Vec<_> = idx.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    tasks
        .iter()
        .map(|t| t.data_file_path().to_string())
        .collect::<std::collections::HashSet<_>>()
        .len()
}

/// Repeated appends leave many index files in each bucket. A multi-key lookup, including a
/// miss, still matches a plain scan. The per-bucket predicate is what keeps that read from
/// cloning the full key set onto every file.
#[tokio::test]
async fn many_uncompacted_index_files_match_scan() {
    let env = setup().await;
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
    let files = index_data_files(&env, "idx_email").await;
    assert!(files > 8, "index files = {files}");
    let q = IndexedQuery::new(env.catalog.clone());
    let k = ["user7@example.com", "user40@example.com", "missing@example.com"];
    let r = q.get_by_keys(&env.ident, "email", &keys(&k), None).await.unwrap();
    assert!(r.stats.used_index, "{:?}", r.stats);
    assert!(r.stats.index_hits > 0, "{:?}", r.stats);
    assert_eq!(ids(&r.batches), scan_ids(&env, &k).await);
}

#[tokio::test]
async fn shadow_index_not_used_by_lookup() {
    let env = setup().await;
    append(&env, 0..500, 250).await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(
        &env.ident,
        "auto_email",
        "email",
        CreateIndexOptions {
            buckets: 4,
            use_state: IndexUse::Shadow,
            origin: IndexOrigin::Auto,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let k = ["user7@example.com"];
    let q = IndexedQuery::new(env.catalog.clone());
    let r = q.get_by_keys(&env.ident, "email", &keys(&k), None).await.unwrap();
    assert!(!r.stats.used_index, "{:?}", r.stats);
    assert_eq!(ids(&r.batches), scan_ids(&env, &k).await);
}

#[tokio::test]
async fn promote_then_lookup_uses_index() {
    let env = setup().await;
    append(&env, 0..500, 250).await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(
        &env.ident,
        "auto_email",
        "email",
        CreateIndexOptions {
            buckets: 4,
            use_state: IndexUse::Shadow,
            origin: IndexOrigin::Auto,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    mgr.set_use_state(&env.ident, "auto_email", IndexUse::Active).await.unwrap();
    let k = ["user7@example.com"];
    let q = IndexedQuery::new(env.catalog.clone());
    let r = q.get_by_keys(&env.ident, "email", &keys(&k), None).await.unwrap();
    assert!(r.stats.used_index, "{:?}", r.stats);
    assert_eq!(ids(&r.batches), scan_ids(&env, &k).await);
}

async fn index_rows(env: &Env, name: &str) -> u64 {
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::registry::get_index(base.metadata(), name).unwrap().unwrap();
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let batches: Vec<RecordBatch> = idx
        .scan()
        .select(["file_path"])
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    batches.iter().map(|b| b.num_rows() as u64).sum()
}

fn snapshot_count(table: &Table) -> usize {
    table.metadata().snapshots().len()
}

async fn clear_prop(env: &Env, ident: &TableIdent, key: &str) {
    let t = env.catalog.load_table(ident).await.unwrap();
    let tx = Transaction::new(&t);
    let tx = tx.update_table_properties().remove(key.to_string()).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

#[tokio::test]
async fn refresh_retry_does_not_append_twice() {
    let env = setup().await;
    append(&env, 0..100, 100).await;
    let mgr = IndexManager::new(env.catalog.clone());
    let old = mgr.create_index(&env.ident, "idx_email", "email", Default::default()).await.unwrap();
    append(&env, 100..200, 100).await;
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    let rows = index_rows(&env, "idx_email").await;
    set_prop(&env, &env.ident, old.property_key(), old.to_property_value().unwrap()).await;

    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    assert_eq!(index_rows(&env, "idx_email").await, rows);
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::registry::get_index(base.metadata(), "idx_email").unwrap().unwrap();
    let current = base.metadata().current_snapshot_id().unwrap();
    assert_eq!(def.synced_snapshot_id, Some(current));
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let covered = idx
        .metadata()
        .properties()
        .get(iceberg_index_ext::manager::COVERED_SNAPSHOT_PROP)
        .and_then(|v| v.parse().ok());
    assert_eq!(covered, Some(current));

    // The mark and the registry are both behind: one append, then a second refresh adds nothing.
    set_prop(&env, &env.ident, def.property_key(), old.to_property_value().unwrap()).await;
    clear_prop(&env, &def.index_ident().unwrap(), iceberg_index_ext::manager::COVERED_SNAPSHOT_PROP).await;
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    let once = index_rows(&env, "idx_email").await;
    assert!(once > rows, "clearing the covered-snapshot mark must append once");
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    assert_eq!(index_rows(&env, "idx_email").await, once);
    let k = ["user3@example.com"];
    let r = IndexedQuery::new(env.catalog.clone())
        .get_by_keys(&env.ident, "email", &keys(&k), None)
        .await
        .unwrap();
    assert_eq!(ids(&r.batches), scan_ids(&env, &k).await);
}

#[tokio::test]
async fn refresh_indexes_commits_the_registry_once() {
    let env = setup().await;
    append(&env, 0..20, 20).await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(&env.ident, "idx_email", "email", Default::default()).await.unwrap();
    mgr.create_index(&env.ident, "idx_id", "id", Default::default()).await.unwrap();
    append(&env, 20..40, 20).await;
    let before_log = env.catalog.load_table(&env.ident).await.unwrap().metadata().metadata_log().len();
    let outcomes = mgr.refresh_indexes(&env.ident).await.unwrap();
    assert_eq!(outcomes.len(), 2);
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    assert_eq!(base.metadata().metadata_log().len(), before_log + 1, "both registry entries land in one commit");
    let current = base.metadata().current_snapshot_id().unwrap();
    for name in ["idx_email", "idx_id"] {
        let def = iceberg_index_ext::registry::get_index(base.metadata(), name).unwrap().unwrap();
        assert_eq!(def.synced_snapshot_id, Some(current));
    }
    let again = env.catalog.load_table(&env.ident).await.unwrap().metadata().metadata_log().len();
    mgr.refresh_indexes(&env.ident).await.unwrap();
    assert_eq!(env.catalog.load_table(&env.ident).await.unwrap().metadata().metadata_log().len(), again);

    mgr.set_use_state(&env.ident, "idx_id", IndexUse::Disabled).await.unwrap();
    let disabled = iceberg_index_ext::registry::get_index(env.catalog.load_table(&env.ident).await.unwrap().metadata(), "idx_id")
        .unwrap()
        .unwrap();
    let disabled_index = env.catalog.load_table(&disabled.index_ident().unwrap()).await.unwrap();
    let disabled_snaps = snapshot_count(&disabled_index);
    append(&env, 40..50, 10).await;
    mgr.refresh_indexes(&env.ident).await.unwrap();
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let email = iceberg_index_ext::registry::get_index(base.metadata(), "idx_email").unwrap().unwrap();
    let id = iceberg_index_ext::registry::get_index(base.metadata(), "idx_id").unwrap().unwrap();
    assert_eq!(email.synced_snapshot_id, base.metadata().current_snapshot_id());
    assert_eq!(id.synced_snapshot_id, disabled.synced_snapshot_id);
    let id_table = env.catalog.load_table(&id.index_ident().unwrap()).await.unwrap();
    assert_eq!(snapshot_count(&id_table), disabled_snaps);
}

#[tokio::test]
async fn refresh_does_not_rewind_synced_snapshot_id() {
    let env = setup().await;
    append(&env, 0..10, 10).await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(&env.ident, "idx_email", "email", Default::default()).await.unwrap();
    let rows = index_rows(&env, "idx_email").await;
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let n = base.metadata().current_snapshot_id().unwrap();
    let idx_ident = iceberg_index_ext::registry::get_index(base.metadata(), "idx_email")
        .unwrap()
        .unwrap()
        .index_ident()
        .unwrap();
    let covered: Option<i64> = env
        .catalog
        .load_table(&idx_ident)
        .await
        .unwrap()
        .metadata()
        .properties()
        .get(iceberg_index_ext::manager::COVERED_SNAPSHOT_PROP)
        .and_then(|v| v.parse().ok());
    assert_eq!(covered, Some(n));

    append(&env, 10..12, 2).await;
    let newer = env.catalog.load_table(&env.ident).await.unwrap();
    let m = newer.metadata().current_snapshot_id().unwrap();
    assert_ne!(m, n);
    let mut def = iceberg_index_ext::registry::get_index(newer.metadata(), "idx_email").unwrap().unwrap();
    def.synced_snapshot_id = Some(m);
    def.synced_sequence_number = newer.metadata().current_snapshot().unwrap().sequence_number();
    set_prop(&env, &env.ident, def.property_key(), def.to_property_value().unwrap()).await;

    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    assert_eq!(index_rows(&env, "idx_email").await, rows);
    let after = env.catalog.load_table(&env.ident).await.unwrap();
    let stored = iceberg_index_ext::registry::get_index(after.metadata(), "idx_email").unwrap().unwrap();
    let synced = stored.synced_snapshot_id.unwrap();
    assert_ne!(synced, n);
    let current = after.metadata().current_snapshot_id().unwrap();
    assert!(iceberg::util::snapshot::ancestors_of(&after.metadata_ref(), current).any(|s| s.snapshot_id() == synced));
    assert!(synced == m || iceberg::util::snapshot::ancestors_of(&after.metadata_ref(), synced).any(|s| s.snapshot_id() == m));
}

/// First `update_table` of the base table conflicts. Index appends go through the same catalog
/// and are not intercepted by [`iceberg_index_ext::CatalogSwapCommitter`].
struct BaseConflictsOnce {
    inner: Arc<dyn Catalog>,
    base: TableIdent,
    armed: AtomicBool,
}

impl std::fmt::Debug for BaseConflictsOnce {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BaseConflictsOnce").finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl Catalog for BaseConflictsOnce {
    async fn list_namespaces(&self, parent: Option<&NamespaceIdent>) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn create_namespace(&self, namespace: &NamespaceIdent, properties: HashMap<String, String>) -> iceberg::Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }
    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }
    async fn update_namespace(&self, namespace: &NamespaceIdent, properties: HashMap<String, String>) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }
    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }
    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }
    async fn create_table(&self, namespace: &NamespaceIdent, creation: TableCreation) -> iceberg::Result<Table> {
        self.inner.create_table(namespace, creation).await
    }
    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        self.inner.load_table(table).await
    }
    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }
    async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(table).await
    }
    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }
    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }
    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> iceberg::Result<Table> {
        self.inner.register_table(table, metadata_location).await
    }
    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        if commit.identifier() == &self.base && self.armed.swap(false, Ordering::SeqCst) {
            return Err(Error::new(ErrorKind::CatalogCommitConflicts, "base commit conflicts once").with_retryable(true));
        }
        self.inner.update_table(commit).await
    }
}

#[tokio::test]
async fn refresh_conflict_retries_the_index_that_lost() {
    let env = setup().await;
    append(&env, 0..30, 30).await;
    let gate = Arc::new(BaseConflictsOnce {
        inner: Arc::clone(&env.catalog),
        base: env.ident.clone(),
        armed: AtomicBool::new(false),
    });
    let mgr = IndexManager::new(gate.clone());
    mgr.create_index(&env.ident, "idx_email", "email", Default::default()).await.unwrap();
    mgr.create_index(&env.ident, "idx_id", "id", Default::default()).await.unwrap();
    append(&env, 30..40, 10).await;
    gate.armed.store(true, Ordering::SeqCst);
    mgr.refresh_indexes(&env.ident).await.unwrap();
    assert!(!gate.armed.load(Ordering::SeqCst), "the base registry commit must have conflicted once");
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let current = base.metadata().current_snapshot_id().unwrap();
    let base_rows = 40u64;
    for name in ["idx_email", "idx_id"] {
        let def = iceberg_index_ext::registry::get_index(base.metadata(), name).unwrap().unwrap();
        assert_eq!(def.synced_snapshot_id, Some(current));
        assert_eq!(index_rows(&env, name).await, base_rows);
    }
}

fn bucket_of(buckets: u32, email: &str) -> i32 {
    let function = create_transform_function(&Transform::Bucket(buckets)).unwrap();
    let datum = function.transform_literal(&Datum::string(email)).unwrap().unwrap();
    let PrimitiveLiteral::Int(id) = datum.literal() else {
        panic!("bucket transform did not return an int");
    };
    *id
}

async fn index_tasks_by_bucket(env: &Env, name: &str) -> BTreeMap<i32, usize> {
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::registry::get_index(base.metadata(), name).unwrap().unwrap();
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let tasks: Vec<iceberg::scan::FileScanTask> = idx.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut counts: BTreeMap<i32, usize> = BTreeMap::new();
    for task in &tasks {
        let Some(partition) = task.partition() else {
            continue;
        };
        let Some(lit) = partition.fields().first().and_then(|f| f.as_ref()).and_then(Literal::as_primitive_literal) else {
            continue;
        };
        let PrimitiveLiteral::Int(id) = lit else {
            continue;
        };
        *counts.entry(id).or_default() += 1;
    }
    counts
}

async fn stored_paths(env: &Env, name: &str) -> Vec<String> {
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::registry::get_index(base.metadata(), name).unwrap().unwrap();
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let batches: Vec<RecordBatch> = idx
        .scan()
        .select(["file_path"])
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut out = Vec::new();
    for batch in &batches {
        let col = batch.column_by_name("file_path").unwrap();
        let utf8 = arrow_cast::cast(col, &arrow_schema::DataType::Utf8).unwrap();
        let arr = utf8.as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..arr.len() {
            out.push(arr.value(i).to_string());
        }
    }
    out
}

fn is_relative_pointer(path: &str) -> bool {
    !path.contains("://") && !path.starts_with('/')
}

async fn set_location(env: &Env, location: String) {
    let t = env.catalog.load_table(&env.ident).await.unwrap();
    let tx = Transaction::new(&t);
    let tx = tx.update_location().set_location(location).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

async fn append_outside(env: &Env, id: i64, dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(WriterProperties::builder().build(), schema),
        table.file_io().clone(),
        DefaultLocationGenerator::with_data_location(dir.to_str().unwrap().to_string()),
        DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
    );
    let mut w = DataFileWriterBuilder::new(rolling).build(None).await.unwrap();
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![id])) as ArrayRef,
            Arc::new(StringArray::from(vec![email(id)])),
            Arc::new(Int64Array::from(vec![id * 10])),
        ],
    )
    .unwrap();
    w.write(batch).await.unwrap();
    let files = w.close().await.unwrap();
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

async fn append_emails(env: &Env, rows: &[(i64, &str)]) {
    let props = WriterProperties::builder().set_max_row_group_row_count(Some(4)).build();
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(props, schema),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).unwrap(),
        DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
    );
    let mut w = DataFileWriterBuilder::new(rolling).build(None).await.unwrap();
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|(id, _)| *id).collect::<Vec<_>>())) as ArrayRef,
            Arc::new(StringArray::from(rows.iter().map(|(_, email)| *email).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|(id, _)| id * 10).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    w.write(batch).await.unwrap();
    let files = w.close().await.unwrap();
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

#[tokio::test]
async fn cold_lookup_plans_one_bucket() {
    const BUCKETS: u32 = 8;
    let env = setup().await;
    // `shared` is in every file of its bucket, so manifest bounds keep every one of those
    // files. `other` is in one fewer file, in a different bucket.
    let shared = "shared@example.com";
    let other = "other@example.com";
    assert_ne!(bucket_of(BUCKETS, shared), bucket_of(BUCKETS, other));
    let mgr = IndexManager::new(env.catalog.clone());
    // First file before the index exists; the rest arrive through one refresh.
    // user7@example.com is row 5, past the first 4-row group.
    append_emails(
        &env,
        &[
            (1, shared),
            (2, other),
            (7, "user7@example.com"),
            (8, "user8@example.com"),
            (9, "user9@example.com"),
        ],
    )
    .await;
    mgr.create_index(
        &env.ident,
        "idx_email",
        "email",
        CreateIndexOptions {
            buckets: BUCKETS,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for n in 0..3 {
        let id = 20 + n * 10;
        append_emails(&env, &[(id, shared), (id + 1, other), (id + 2, &format!("filler{n}@example.com"))]).await;
    }
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    // A separate refresh so `shared`'s bucket gains a file the other bucket does not.
    append_emails(&env, &[(80, shared)]).await;
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();

    let counts = index_tasks_by_bucket(&env, "idx_email").await;
    let total: usize = counts.values().sum();
    let fat = bucket_of(BUCKETS, shared);
    let thin = bucket_of(BUCKETS, other);
    assert!(counts[&fat] > counts[&thin], "{counts:?}");
    assert!(counts[&fat] < total, "{counts:?}");

    let q = IndexedQuery::new(env.catalog.clone());
    let first = q.get_by_keys(&env.ident, "email", &keys(&[shared]), None).await.unwrap();
    assert_eq!(first.stats.index_files_planned, counts[&fat], "{:?}", first.stats);
    assert!(first.stats.index_files_planned < total, "{:?}", first.stats);
    assert!(first.stats.index_files_opened <= first.stats.index_files_planned, "{:?}", first.stats);
    assert_eq!(ids(&first.batches), scan_ids(&env, &[shared]).await);

    let again = q.get_by_keys(&env.ident, "email", &keys(&[shared]), None).await.unwrap();
    assert!(again.stats.index_plan_cached, "{:?}", again.stats);
    assert!(again.stats.index_files_opened <= counts[&fat], "{:?}", again.stats);

    let second = IndexedQuery::new(env.catalog.clone());
    let other_hit = second.get_by_keys(&env.ident, "email", &keys(&[other]), None).await.unwrap();
    assert_eq!(other_hit.stats.index_files_planned, counts[&thin], "{:?}", other_hit.stats);
    assert_ne!(other_hit.stats.index_files_planned, counts[&fat]);
    assert!(other_hit.stats.index_files_opened <= counts[&thin], "{:?}", other_hit.stats);
    assert_eq!(ids(&other_hit.batches), scan_ids(&env, &[other]).await);

    let deep = "user7@example.com";
    let deep_hit = IndexedQuery::new(env.catalog.clone())
        .get_by_keys(&env.ident, "email", &keys(&[deep]), None)
        .await
        .unwrap();
    assert_eq!(ids(&deep_hit.batches), scan_ids(&env, &[deep]).await);
    let deep_bucket = counts.get(&bucket_of(BUCKETS, deep)).copied().unwrap_or(0);
    assert!(
        deep_hit.stats.index_files_planned > 0 && deep_hit.stats.index_files_planned <= deep_bucket,
        "{:?}",
        deep_hit.stats
    );

    let absent = "nobody@example.com";
    let absent_bucket = counts.get(&bucket_of(BUCKETS, absent)).copied().unwrap_or(0);
    let miss = IndexedQuery::new(env.catalog.clone())
        .get_by_keys(&env.ident, "email", &keys(&[absent]), None)
        .await
        .unwrap();
    assert_eq!(miss.stats.index_hits, 0, "{:?}", miss.stats);
    assert!(miss.stats.index_files_planned <= absent_bucket, "{:?}", miss.stats);
    assert!(miss.stats.index_files_opened <= miss.stats.index_files_planned, "{:?}", miss.stats);
    assert_eq!(miss.num_rows(), 0);
    assert!(scan_ids(&env, &[absent]).await.is_empty());
}

#[tokio::test]
async fn relative_pointer_roundtrip() {
    let env = setup().await;
    append(&env, 0..5, 5).await;
    let real = env.catalog.load_table(&env.ident).await.unwrap().metadata().location().to_string();
    let fake = env._dir.path().join("not-a-prefix");
    std::fs::create_dir_all(&fake).unwrap();
    set_location(&env, fake.to_str().unwrap().to_string()).await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(&env.ident, "idx_email", "email", Default::default()).await.unwrap();
    let absolute: Vec<_> = stored_paths(&env, "idx_email").await;
    assert!(!absolute.is_empty());
    assert!(absolute.iter().all(|p| !is_relative_pointer(p)), "{absolute:?}");

    set_location(&env, real).await;
    let outside = env._dir.path().join("other-host");
    append_outside(&env, 50, &outside).await;
    append(&env, 5..10, 5).await;
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();

    let stored = stored_paths(&env, "idx_email").await;
    assert!(stored.iter().any(|p| is_relative_pointer(p)), "{stored:?}");
    let outside_key = email(50);
    let outside_paths: Vec<_> = stored.iter().filter(|p| p.contains("other-host")).cloned().collect();
    assert!(!outside_paths.is_empty(), "{stored:?}");
    assert!(outside_paths.iter().all(|p| !is_relative_pointer(p)), "{outside_paths:?}");

    let keys_both = [email(0), email(7), outside_key.clone()];
    let q = IndexedQuery::new(env.catalog.clone());
    let got = q
        .get_by_keys(&env.ident, "email", &keys(&keys_both.iter().map(String::as_str).collect::<Vec<_>>()), None)
        .await
        .unwrap();
    let expect = scan_ids(&env, &keys_both.iter().map(String::as_str).collect::<Vec<_>>()).await;
    assert_eq!(ids(&got.batches), expect);
    assert_eq!(expect.len(), 3, "each generation is returned once");
}

#[tokio::test]
async fn relocate_table_location() {
    let env = setup().await;
    append(&env, 0..4, 4).await;
    let real = env.catalog.load_table(&env.ident).await.unwrap().metadata().location().to_string();
    let fake = env._dir.path().join("not-a-prefix");
    std::fs::create_dir_all(&fake).unwrap();
    set_location(&env, fake.to_str().unwrap().to_string()).await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(&env.ident, "idx_email", "email", Default::default()).await.unwrap();
    set_location(&env, real).await;
    append(&env, 4..8, 4).await;
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    assert!(stored_paths(&env, "idx_email").await.iter().any(|p| is_relative_pointer(p)));

    let old_root = env._dir.path().to_str().unwrap().to_string();
    let mut new_bytes = old_root.clone().into_bytes();
    let last = new_bytes.len() - 1;
    new_bytes[last] = if new_bytes[last] == b'Z' { b'Y' } else { b'Z' };
    let new_root = String::from_utf8(new_bytes).unwrap();
    assert_eq!(old_root.len(), new_root.len());
    copy_dir(Path::new(&old_root), Path::new(&new_root));
    let mut files = Vec::new();
    walk(Path::new(&new_root), &mut files);
    for path in files {
        if is_index_data_parquet(&path) {
            continue;
        }
        let mut bytes = std::fs::read(&path).unwrap();
        if replace_prefix(&mut bytes, old_root.as_bytes(), new_root.as_bytes()) {
            std::fs::write(&path, bytes).unwrap();
        }
    }

    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load("mem2", HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), new_root.clone())]))
        .await
        .unwrap();
    let catalog: Arc<dyn Catalog> = Arc::new(catalog);
    let ns = env.ident.namespace().clone();
    catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
    let base_meta = latest_metadata(Path::new(&new_root), "orders");
    catalog.register_table(&env.ident, base_meta.to_str().unwrap().to_string()).await.unwrap();
    let index_ident = TableIdent::new(ns, "orders__idx_idx_email".into());
    let index_meta = latest_metadata(Path::new(&new_root), "orders__idx_idx_email");
    catalog.register_table(&index_ident, index_meta.to_str().unwrap().to_string()).await.unwrap();

    let moved = Env {
        _dir: env._dir,
        catalog,
        ident: env.ident.clone(),
    };
    let fresh = "user6@example.com";
    let stale = "user0@example.com";
    let q = IndexedQuery::new(moved.catalog.clone());
    let got = q.get_by_keys(&moved.ident, "email", &keys(&[fresh]), None).await.unwrap();
    assert_eq!(ids(&got.batches), scan_ids(&moved, &[fresh]).await);
    assert!(!scan_ids(&moved, &[stale]).await.is_empty());
    let old = q.get_by_keys(&moved.ident, "email", &keys(&[stale]), None).await.unwrap();
    assert!(old.num_rows() == 0, "absolute pointer to the old location does not resolve, {:?}", old.stats);
}

#[tokio::test]
async fn refresh_after_intermediate_covered_mark_appends_only_delta() {
    let env = setup().await;
    append(&env, 0..10, 10).await;
    let mgr = IndexManager::new(env.catalog.clone());
    let s0_def = mgr.create_index(&env.ident, "idx_email", "email", Default::default()).await.unwrap();

    // Append batch 1 (S1) and refresh so `COVERED_SNAPSHOT_PROP = S1`, then roll back only
    // the base registry to S0 to simulate a lost registry commit before a concurrent append S2.
    append(&env, 10..20, 10).await;
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    assert_eq!(index_rows(&env, "idx_email").await, 20);
    set_prop(&env, &env.ident, s0_def.property_key(), s0_def.to_property_value().unwrap()).await;

    // Base moves forward to S2 while the index already covers S1.
    append(&env, 20..30, 10).await;
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    assert_eq!(
        index_rows(&env, "idx_email").await,
        30,
        "only the S1..S2 delta should be appended, not S0..S1 a second time"
    );
    let k = ["user5@example.com", "user15@example.com", "user25@example.com"];
    let r = IndexedQuery::new(env.catalog.clone())
        .get_by_keys(&env.ident, "email", &keys(&k), None)
        .await
        .unwrap();
    assert_eq!(ids(&r.batches), scan_ids(&env, &k).await);
}

#[tokio::test]
async fn high_cardinality_keys_reuse_bucket_index_plan() {
    const BUCKETS: u32 = 8;
    let env = setup().await;
    let shared = "shared@example.com";
    let other = (0..64)
        .map(|i| format!("other{i}@example.com"))
        .find(|e| bucket_of(BUCKETS, e) != bucket_of(BUCKETS, shared))
        .unwrap();

    let mut initial: Vec<(i64, String)> = (0..100).map(|i| (i, format!("user{i:03}@example.com"))).collect();
    initial.push((1000, shared.to_string()));
    initial.push((1001, other.clone()));
    let refs: Vec<(i64, &str)> = initial.iter().map(|(id, e)| (*id, e.as_str())).collect();
    append_emails(&env, &refs).await;

    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(
        &env.ident,
        "idx_email",
        "email",
        CreateIndexOptions {
            buckets: BUCKETS,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    for n in 0..3 {
        let id = 2000 + n * 10;
        append_emails(&env, &[(id, shared), (id + 1, &other)]).await;
    }
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    append_emails(&env, &[(3000, shared)]).await;
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();

    let counts = index_tasks_by_bucket(&env, "idx_email").await;
    let fat = bucket_of(BUCKETS, shared);
    let thin = bucket_of(BUCKETS, &other);
    assert!(counts[&fat] > counts[&thin], "{counts:?}");

    let q = IndexedQuery::new(env.catalog.clone());
    // First lookup misses and caches the bucket-indexed snapshot plan.
    let first = q.get_by_keys(&env.ident, "email", &keys(&[shared]), None).await.unwrap();
    assert!(!first.stats.index_plan_cached, "{:?}", first.stats);
    assert_eq!(first.stats.index_files_planned, counts[&fat], "{:?}", first.stats);
    assert_eq!(ids(&first.batches), scan_ids(&env, &[shared]).await);

    // Distinct key in a DIFFERENT bucket still hits the cached snapshot plan and prunes to its bucket.
    let second = q.get_by_keys(&env.ident, "email", &keys(&[&other]), None).await.unwrap();
    assert!(second.stats.index_plan_cached, "{:?}", second.stats);
    assert_eq!(second.stats.index_files_planned, counts[&thin], "{:?}", second.stats);
    assert_eq!(ids(&second.batches), scan_ids(&env, &[&other]).await);

    // Key in `fat` whose range only appears in the initial file is pruned by FIELD_KEY bounds
    // to strictly fewer files than `counts[&fat]` while still hitting the cached plan.
    let in_fat_initial = (0..100)
        .map(|i| format!("user{i:03}@example.com"))
        .find(|e| bucket_of(BUCKETS, e) == fat)
        .unwrap();
    let pruned = q.get_by_keys(&env.ident, "email", &keys(&[&in_fat_initial]), None).await.unwrap();
    assert!(pruned.stats.index_plan_cached, "{:?}", pruned.stats);
    assert_eq!(
        pruned.stats.index_files_planned, 1,
        "FIELD_KEY bounds should prune later files: {:?}",
        pruned.stats
    );
    assert_eq!(ids(&pruned.batches), scan_ids(&env, &[&in_fat_initial]).await);

    // Absent key hits cache and returns 0 rows.
    let miss = q.get_by_keys(&env.ident, "email", &keys(&["zzz_absent@example.com"]), None).await.unwrap();
    assert!(miss.stats.index_plan_cached, "{:?}", miss.stats);
    assert_eq!(miss.num_rows(), 0);

    // Over 80 distinct keys (> CoveredCache::MAX_ENTRIES = 64) all hit the single cached plan.
    for i in 0..85 {
        let email = format!("user{i:03}@example.com");
        let r = q.get_by_keys(&env.ident, "email", &keys(&[&email]), None).await.unwrap();
        assert!(r.stats.index_plan_cached, "key {email} should hit cached plan: {:?}", r.stats);
        assert_eq!(ids(&r.batches), scan_ids(&env, &[&email]).await);
    }
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for ent in std::fs::read_dir(src).unwrap() {
        let ent = ent.unwrap();
        let to = dst.join(ent.file_name());
        if ent.path().is_dir() {
            copy_dir(&ent.path(), &to);
        } else {
            std::fs::copy(ent.path(), &to).unwrap();
        }
    }
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    for ent in std::fs::read_dir(dir).unwrap() {
        let ent = ent.unwrap();
        if ent.path().is_dir() {
            walk(&ent.path(), out);
        } else {
            out.push(ent.path());
        }
    }
}

fn is_index_data_parquet(path: &Path) -> bool {
    let text = path.to_string_lossy();
    text.contains("__idx_") && text.contains("/data/") && text.ends_with(".parquet")
}

fn replace_prefix(bytes: &mut [u8], old: &[u8], new: &[u8]) -> bool {
    assert_eq!(old.len(), new.len());
    let mut found = false;
    let mut i = 0;
    while i + old.len() <= bytes.len() {
        if &bytes[i..i + old.len()] == old {
            bytes[i..i + old.len()].copy_from_slice(new);
            found = true;
            i += old.len();
        } else {
            i += 1;
        }
    }
    found
}

fn latest_metadata(root: &Path, table: &str) -> PathBuf {
    let mut files = Vec::new();
    walk(root, &mut files);
    files
        .into_iter()
        .filter(|p| p.to_string_lossy().contains(&format!("/{table}/metadata/")) && p.to_string_lossy().ends_with(".metadata.json"))
        .max()
        .unwrap_or_else(|| panic!("no metadata for {table}"))
}
