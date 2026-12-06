use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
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

    // a retried refresh converges
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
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
