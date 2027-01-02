//! Phase 2: DataFusion SQL layer.
#![cfg(feature = "datafusion-sql")]

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use datafusion::prelude::SessionContext;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataFileFormat, FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_index_ext::sql::IndexedSession;
use iceberg_index_ext::{
    CreateIndexOptions, DEFAULT_INDEX_PAGE_ROW_LIMIT, DEFAULT_INDEX_PAGE_SIZE_BYTES, DEFAULT_INDEX_ROW_GROUP_SIZE_BYTES, IndexDefaults, IndexManager,
    IndexOrigin, IndexUse,
};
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

async fn append(env: &Env, ids: std::ops::Range<i64>, chunk: usize) {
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
                Arc::new(StringArray::from(
                    part.iter().map(|i| format!("user{}@example.com", i % 1000)).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(part.iter().map(|i| i * 10).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        w.write(batch).await.unwrap();
        files.extend(w.close().await.unwrap());
    }
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

async fn session(env: &Env) -> IndexedSession {
    IndexedSession::new(SessionContext::new(), "ice", env.catalog.clone()).await.unwrap()
}

async fn collect(s: &IndexedSession, sql: &str) -> Vec<RecordBatch> {
    s.sql(sql).await.unwrap().collect().await.unwrap()
}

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

async fn explain(s: &IndexedSession, sql: &str) -> String {
    let b = collect(s, &format!("EXPLAIN {sql}")).await;
    arrow_cast::pretty::pretty_format_batches(&b).unwrap().to_string()
}

async fn explain_analyze(s: &IndexedSession, sql: &str) -> String {
    let b = collect(s, &format!("EXPLAIN ANALYZE {sql}")).await;
    arrow_cast::pretty::pretty_format_batches(&b).unwrap().to_string()
}

async fn scan_oracle_ids(s: &IndexedSession, sql: &str, email: &str) -> Vec<i64> {
    let indexed = ids(&collect(s, sql).await);
    let scanned = collect(s, "SELECT id, email FROM ice.ns.orders").await;
    let mut from_scan: Vec<i64> = scanned
        .iter()
        .flat_map(|b| {
            let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let em = b.column_by_name("email").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
            (0..b.num_rows()).filter(|&i| em.value(i) == email).map(|i| id.value(i))
        })
        .collect();
    from_scan.sort();
    assert_eq!(indexed, from_scan, "indexed lookup must match a full scan");
    indexed
}

#[tokio::test]
async fn create_index_sql_and_indexed_select() {
    let env = setup().await;
    append(&env, 0..3000, 1000).await;
    let s = session(&env).await;

    collect(&s, "CREATE INDEX idx_email ON ice.ns.orders (email) WITH (buckets = 4)").await;
    // IF NOT EXISTS is idempotent
    collect(&s, "CREATE INDEX IF NOT EXISTS idx_email ON ns.orders (email)").await;

    let q = "SELECT id, amount FROM ice.ns.orders WHERE email IN ('user7@example.com', 'user42@example.com')";
    let plan = explain(&s, q).await;
    assert!(plan.contains("IndexedIcebergScanExec"), "{plan}");
    let got = ids(&collect(&s, q).await);
    assert_eq!(got, vec![7, 42, 1007, 1042, 2007, 2042]);
    let scanned = collect(&s, "SELECT id, email FROM ice.ns.orders").await;
    let mut from_scan: Vec<i64> = scanned
        .iter()
        .flat_map(|b| {
            let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let em = b.column_by_name("email").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
            (0..b.num_rows())
                .filter(|&i| em.value(i) == "user7@example.com" || em.value(i) == "user42@example.com")
                .map(|i| id.value(i))
        })
        .collect();
    from_scan.sort();
    assert_eq!(got, from_scan);

    // Equality, OR, combined with another predicate (re-applied by DataFusion).
    let q = "SELECT id FROM ice.ns.orders WHERE (email = 'user7@example.com' OR email = 'user8@example.com') AND amount > 10000";
    assert!(explain(&s, q).await.contains("IndexedIcebergScanExec"));
    assert_eq!(ids(&collect(&s, q).await), vec![1007, 1008, 2007, 2008]);

    // Non-indexed predicate uses the normal scan; results match.
    let q = "SELECT id FROM ice.ns.orders WHERE amount = 70";
    let plan = explain(&s, q).await;
    assert!(!plan.contains("IndexedIcebergScanExec"), "{plan}");
    assert_eq!(ids(&collect(&s, q).await), vec![7]);

    // Aggregation on top of the indexed scan.
    let b = collect(&s, "SELECT count(*) AS c FROM ice.ns.orders WHERE email = 'user1@example.com'").await;
    let c = b[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
    assert_eq!(c, 3);

    // Index tables are hidden from SHOW TABLES-style listings.
    let names = s.context().catalog("ice").unwrap().schema("ns").unwrap().table_names();
    assert!(names.iter().all(|n| !n.contains("__idx_")), "{names:?}");
}

#[tokio::test]
async fn catch_up_refresh_and_drop_sql() {
    let env = setup().await;
    append(&env, 0..1000, 500).await;
    let s = session(&env).await;
    collect(&s, "CREATE INDEX idx_email ON ns.orders (email)").await;

    // Not-yet-indexed append is served by catch-up.
    append(&env, 1000..1500, 500).await;
    let q = "SELECT * FROM ice.ns.orders WHERE email = 'user3@example.com'";
    assert_eq!(ids(&collect(&s, q).await), vec![3, 1003]);

    let b = collect(&s, "REFRESH INDEX idx_email ON ns.orders").await;
    let outcome = b[0].column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0).to_string();
    assert_eq!(outcome, "incremental");
    assert_eq!(ids(&collect(&s, q).await), vec![3, 1003]);

    // UDTF lists the index.
    let b = collect(&s, "SELECT name, \"column\", valid FROM iceberg_indexes('ns.orders')").await;
    assert_eq!(b.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let name = b[0].column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(name.value(0), "idx_email");

    collect(&s, "DROP INDEX idx_email ON ns.orders").await;
    collect(&s, "DROP INDEX IF EXISTS idx_email ON ns.orders").await;
    assert!(s.sql("DROP INDEX idx_email ON ns.orders").await.is_err());
    let plan = explain(&s, q).await;
    assert!(!plan.contains("IndexedIcebergScanExec"), "{plan}");
    assert_eq!(ids(&collect(&s, q).await), vec![3, 1003]);
}

#[tokio::test]
async fn sql_errors() {
    let env = setup().await;
    let s = session(&env).await;
    assert!(s.sql("CREATE INDEX i ON ns.orders (email, id)").await.is_err());
    assert!(s.sql("CREATE UNIQUE INDEX i ON ns.orders (email)").await.is_err());
    assert!(s.sql("CREATE INDEX i ON ns.orders (nope)").await.is_err());
    assert!(s.sql("REFRESH INDEX i").await.is_err());
}

fn count(b: &[RecordBatch]) -> u64 {
    b[0].column(0).as_any().downcast_ref::<arrow_array::UInt64Array>().unwrap().value(0)
}

#[tokio::test]
async fn sql_delete_and_update() {
    use iceberg_index_ext::CatalogSwapCommitter;
    let env = setup().await;
    append(&env, 0..2000, 500).await;
    let committer = Arc::new(CatalogSwapCommitter::new(env.catalog.clone()));
    let s = IndexedSession::with_committer(SessionContext::new(), "ice", env.catalog.clone(), committer)
        .await
        .unwrap();
    collect(&s, "CREATE INDEX idx_email ON ice.ns.orders (email)").await;

    // EXPLAIN plans the DML but must not run it.
    let plan = explain(&s, "DELETE FROM ice.ns.orders WHERE id < 100").await;
    assert!(plan.contains("IcebergDmlExec"), "{plan}");
    let plan = explain(&s, "UPDATE ice.ns.orders SET amount = 0 WHERE id < 100").await;
    assert!(plan.contains("IcebergDmlExec"), "{plan}");
    let total = collect(&s, "SELECT count(*), sum(amount) FROM ice.ns.orders").await;
    assert_eq!(total[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 2000);
    assert_eq!(total[0].column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 19_990_000);

    // Indexed DELETE with an extra non-indexed conjunct.
    let n = count(&collect(&s, "DELETE FROM ice.ns.orders WHERE email = 'user5@example.com' AND id > 1000").await);
    assert_eq!(n, 1);
    let q = "SELECT id FROM ice.ns.orders WHERE email = 'user5@example.com'";
    assert_eq!(ids(&collect(&s, q).await), vec![5]);
    assert!(explain(&s, q).await.contains("IndexedIcebergScanExec"));

    // UPDATE by predicate on a non-indexed column, changing the indexed column.
    let n = count(&collect(&s, "UPDATE ice.ns.orders SET email = 'vip@example.com', amount = amount + 1 WHERE id < 3").await);
    assert_eq!(n, 3);
    let b = collect(&s, "SELECT id, amount FROM ice.ns.orders WHERE email = 'vip@example.com' ORDER BY id").await;
    assert_eq!(ids(&b), vec![0, 1, 2]);
    let am: Vec<i64> = b
        .iter()
        .flat_map(|b| b.column(1).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec())
        .collect();
    assert_eq!(am, vec![1, 11, 21]);
    assert!(ids(&collect(&s, "SELECT id FROM ice.ns.orders WHERE email = 'user1@example.com'").await) == vec![1001]);

    let total = collect(&s, "SELECT count(*) FROM ice.ns.orders").await;
    let total = total[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
    assert_eq!(total, 1999);

    // Without a committer DML is rejected.
    let plain = session(&env).await;
    let r = match plain.sql("DELETE FROM ice.ns.orders WHERE id = 1").await {
        Ok(df) => df.collect().await.map(|_| ()),
        Err(e) => Err(e),
    };
    assert!(r.unwrap_err().to_string().contains("with_committer"));
}

#[tokio::test]
async fn limit_is_pushed_into_indexed_scan() {
    let env = setup().await;
    append(&env, 0..3000, 500).await;
    let s = session(&env).await;
    collect(&s, "CREATE INDEX idx_email ON ns.orders (email) WITH (buckets = 4)").await;
    let all = ids(&collect(&s, "SELECT id FROM ice.ns.orders WHERE email IN ('user7@example.com', 'user8@example.com')").await);
    assert_eq!(all.len(), 6);

    let q = "SELECT id FROM ice.ns.orders WHERE email IN ('user7@example.com', 'user8@example.com') LIMIT 2";
    let plan = explain(&s, q).await;
    assert!(plan.contains("IndexedIcebergScanExec") && plan.contains("limit=2"), "{plan}");
    let got = ids(&collect(&s, q).await);
    assert_eq!(got.len(), 2);
    assert!(got.iter().all(|i| all.contains(i)), "{got:?}");

    // A non-key filter stays above the scan: no limit in the leaf, result still exact.
    let q = "SELECT id FROM ice.ns.orders WHERE email IN ('user7@example.com', 'user8@example.com') AND amount > 10000 LIMIT 3";
    let plan = explain(&s, q).await;
    assert!(
        plan.contains("IndexedIcebergScanExec") && !plan.contains("limit=3,") && !plan.contains("limit=3\n"),
        "{plan}"
    );
    let got = ids(&collect(&s, q).await);
    assert_eq!(got.len(), 3);
    assert!(got.iter().all(|i| *i > 1000 && all.contains(i)), "{got:?}");

    // Two indexed key filters are both served in the leaf. The fewer-key side is probed
    // first; a small hit set re-checks the other keys instead of opening the second index.
    collect(&s, "CREATE INDEX idx_id ON ns.orders (id)").await;
    let q = "SELECT id FROM ice.ns.orders WHERE email IN ('user7@example.com', 'user8@example.com') AND id IN (7, 1008, 5) LIMIT 5";
    let plan = explain(&s, q).await;
    assert!(
        plan.contains("IndexedIcebergScanExec")
            && plan.contains("combine=And")
            && plan.contains("limit=5")
            && plan.contains("idx_email")
            && plan.contains("idx_id"),
        "{plan}"
    );
    assert_eq!(ids(&collect(&s, q).await), vec![7, 1008]);
    let q = "SELECT id, amount FROM ice.ns.orders WHERE id = 2007 AND email = 'user8@example.com'";
    assert!(collect(&s, q).await.iter().all(|b| b.num_rows() == 0));

    // Cross-column OR unions both indexes and is Exact, so LIMIT enters the leaf.
    // id 7 is user7, so it is not already in user8 (8, 1008, 2008).
    let q = "SELECT id FROM ice.ns.orders WHERE id = 7 OR email = 'user8@example.com' LIMIT 3";
    let plan = explain(&s, q).await;
    assert!(
        plan.contains("IndexedIcebergScanExec") && plan.contains("combine=Or") && plan.contains("limit=3"),
        "{plan}"
    );
    let got = ids(&collect(&s, q).await);
    assert_eq!(got.len(), 3, "{got:?}");
    assert!(got.iter().all(|i| [7, 8, 1008, 2008].contains(i)), "{got:?}");
    let q = "SELECT id FROM ice.ns.orders WHERE id = 7 OR email = 'user8@example.com'";
    assert_eq!(ids(&collect(&s, q).await), vec![7, 8, 1008, 2008]);
}

#[tokio::test]
async fn multi_partition_scan_matches_one_partition_then_limits() {
    use datafusion::prelude::SessionConfig;

    let env = setup().await;
    append(&env, 0..3000, 500).await;
    let one = IndexedSession::new(
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1)),
        "ice",
        env.catalog.clone(),
    )
    .await
    .unwrap();
    let many = IndexedSession::new(
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4)),
        "ice",
        env.catalog.clone(),
    )
    .await
    .unwrap();
    collect(&one, "CREATE INDEX idx_email ON ns.orders (email) WITH (buckets = 4)").await;
    let q = "SELECT id FROM ice.ns.orders WHERE email IN ('user7@example.com', 'user8@example.com') ORDER BY id";
    let plan = explain(&many, q).await;
    assert!(plan.contains("partitions="), "{plan}");
    assert_eq!(ids(&collect(&one, q).await), ids(&collect(&many, q).await));

    let limited = "SELECT id FROM ice.ns.orders WHERE email IN ('user7@example.com', 'user8@example.com') LIMIT 2";
    let plan = explain(&many, limited).await;
    assert!(plan.contains("limit=2") && plan.contains("partitions="), "{plan}");
    let all = ids(&collect(&many, q).await);
    let got = ids(&collect(&many, limited).await);
    assert_eq!(got.len(), 2);
    assert!(got.iter().all(|i| all.contains(i)), "{got:?} {all:?}");
}

#[tokio::test]
async fn create_index_include_projects_from_the_index() {
    let env = setup().await;
    append(&env, 0..100, 100).await;
    let s = session(&env).await;
    let err = s.sql("CREATE UNIQUE INDEX idx_email ON ns.orders (email)").await.unwrap_err();
    assert!(err.to_string().contains("UNIQUE"), "{err}");
    collect(&s, "CREATE INDEX idx_email ON ns.orders (email) INCLUDE (amount) WITH (buckets = 4)").await;
    let got = ids(&collect(&s, "SELECT id FROM ice.ns.orders WHERE email = 'user7@example.com'").await);
    assert_eq!(got, vec![7]);
    let b = collect(&s, "SELECT amount FROM ice.ns.orders WHERE email = 'user7@example.com'").await;
    let amount = b[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
    assert_eq!(amount, 70);
    let scanned = collect(&s, "SELECT email, amount FROM ice.ns.orders").await;
    let from_scan: Vec<i64> = scanned
        .iter()
        .flat_map(|b| {
            let em = b.column_by_name("email").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
            let am = b.column_by_name("amount").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            (0..b.num_rows()).filter(|&i| em.value(i) == "user7@example.com").map(|i| am.value(i))
        })
        .collect();
    assert_eq!(from_scan, vec![70]);
}

#[tokio::test]
async fn sql_plan_ignores_disabled() {
    let env = setup().await;
    append(&env, 0..300, 100).await;
    let s = session(&env).await;
    collect(&s, "CREATE INDEX idx_email ON ns.orders (email) WITH (buckets = 4)").await;
    let q = "SELECT id FROM ice.ns.orders WHERE email = 'user7@example.com'";
    assert!(explain(&s, q).await.contains("IndexedIcebergScanExec"));
    IndexManager::new(env.catalog.clone())
        .set_use_state(&env.ident, "idx_email", IndexUse::Disabled)
        .await
        .unwrap();
    let plan = explain(&s, q).await;
    assert!(!plan.contains("IndexedIcebergScanExec"), "{plan}");
    assert_eq!(ids(&collect(&s, q).await), vec![7]);
}

#[tokio::test]
async fn create_index_with_page_and_row_group_options() {
    let env = setup().await;
    append(&env, 0..100, 100).await;
    let s = session(&env).await;
    collect(
        &s,
        "CREATE INDEX idx_email ON ns.orders (email) WITH (buckets = 4, page_size_bytes = 65536, page_row_limit = 1000, row_group_size_bytes = 4194304, row_group_row_limit = 50000)",
    )
    .await;

    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::get_index(base.metadata(), "idx_email").unwrap().unwrap();
    let idx_ident = def.index_ident().unwrap();
    let idx_table = env.catalog.load_table(&idx_ident).await.unwrap();
    let props = idx_table.metadata().properties();
    assert_eq!(props.get("write.parquet.page-size-bytes").map(|s| s.as_str()), Some("65536"));
    assert_eq!(props.get("write.parquet.page-row-limit").map(|s| s.as_str()), Some("1000"));
    assert_eq!(props.get("write.parquet.row-group-size-bytes").map(|s| s.as_str()), Some("4194304"));
    assert_eq!(props.get("write.parquet.row-group-row-limit").map(|s| s.as_str()), Some("50000"));
}

#[tokio::test]
async fn create_index_with_invalid_options() {
    let env = setup().await;
    let s = session(&env).await;

    let err = s.sql("CREATE INDEX idx_1 ON ns.orders (email) WITH (page_size_bytes = 0)").await.unwrap_err();
    assert!(err.to_string().contains("page_size_bytes must be greater than 0"), "{err}");

    let err = s.sql("CREATE INDEX idx_2 ON ns.orders (email) WITH (page_row_limit = -5)").await.unwrap_err();
    assert!(err.to_string().contains("invalid page_row_limit"), "{err}");

    let err = s.sql("CREATE INDEX idx_3 ON ns.orders (email) WITH (unknown_option = 10)").await.unwrap_err();
    assert!(err.to_string().contains("unsupported index option"), "{err}");
}

#[tokio::test]
async fn alter_table_set_tblproperties_and_shorthand() {
    let env = setup().await;
    let s = session(&env).await;

    // 1. Standard Iceberg TBLPROPERTIES
    let df = s
        .sql(
            "ALTER TABLE ns.orders SET TBLPROPERTIES (
                'write.parquet.page-size-bytes' = '65536',
                'write.parquet.page-row-limit' = '1000',
                'write.parquet.row-group-size-bytes' = '67108864'
            )",
        )
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    assert_eq!(batches[0].num_rows(), 3);

    let tbl = env.catalog.load_table(&env.ident).await.unwrap();
    let props = tbl.metadata().properties();
    assert_eq!(props.get("write.parquet.page-size-bytes").map(|s| s.as_str()), Some("65536"));
    assert_eq!(props.get("write.parquet.page-row-limit").map(|s| s.as_str()), Some("1000"));
    assert_eq!(props.get("write.parquet.row-group-size-bytes").map(|s| s.as_str()), Some("67108864"));

    // 2. Friendly shorthand PROPERTIES
    let df2 = s
        .sql("ALTER TABLE ns.orders SET PROPERTIES (page_size_bytes = 32768, compression_codec = 'snappy')")
        .await
        .unwrap();
    let batches2 = df2.collect().await.unwrap();
    assert_eq!(batches2[0].num_rows(), 2);

    let tbl2 = env.catalog.load_table(&env.ident).await.unwrap();
    let props2 = tbl2.metadata().properties();
    assert_eq!(props2.get("write.parquet.page-size-bytes").map(|s| s.as_str()), Some("32768"));
    assert_eq!(props2.get("write.parquet.compression-codec").map(|s| s.as_str()), Some("snappy"));
}

#[tokio::test]
async fn alter_table_with_invalid_properties() {
    let env = setup().await;
    let s = session(&env).await;

    let err = s.sql("ALTER TABLE ns.orders SET PROPERTIES (page_size_bytes = 0)").await.unwrap_err();
    assert!(err.to_string().contains("page-size-bytes must be greater than 0"), "{err}");

    let err = s.sql("ALTER TABLE ns.orders SET PROPERTIES (compression_codec = 'bogus')").await.unwrap_err();
    assert!(err.to_string().contains("unsupported compression codec"), "{err}");
}

async fn index_props(env: &Env, name: &str) -> HashMap<String, String> {
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::get_index(base.metadata(), name).unwrap().unwrap();
    env.catalog
        .load_table(&def.index_ident().unwrap())
        .await
        .unwrap()
        .metadata()
        .properties()
        .clone()
}

fn utf8<'a>(batch: &'a RecordBatch, name: &str) -> &'a StringArray {
    batch.column_by_name(name).unwrap().as_any().downcast_ref::<StringArray>().unwrap()
}

fn boolean<'a>(batch: &'a RecordBatch, name: &str) -> &'a BooleanArray {
    batch.column_by_name(name).unwrap().as_any().downcast_ref::<BooleanArray>().unwrap()
}

fn int64<'a>(batch: &'a RecordBatch, name: &str) -> &'a Int64Array {
    batch.column_by_name(name).unwrap().as_any().downcast_ref::<Int64Array>().unwrap()
}

#[tokio::test]
async fn create_index_omitted_with_uses_crate_defaults() {
    let env = setup().await;
    append(&env, 0..100, 50).await;
    let s = session(&env).await;
    collect(&s, "CREATE INDEX idx_email ON ns.orders (email)").await;
    let props = index_props(&env, "idx_email").await;
    assert_eq!(props.get("write.parquet.page-size-bytes"), Some(&DEFAULT_INDEX_PAGE_SIZE_BYTES.to_string()));
    assert_eq!(props.get("write.parquet.page-row-limit"), Some(&DEFAULT_INDEX_PAGE_ROW_LIMIT.to_string()));
    assert_eq!(
        props.get("write.parquet.row-group-size-bytes"),
        Some(&DEFAULT_INDEX_ROW_GROUP_SIZE_BYTES.to_string())
    );
    assert!(!props.contains_key("write.parquet.row-group-row-limit"));

    let q = "SELECT id FROM ice.ns.orders WHERE email = 'user7@example.com'";
    assert!(explain(&s, q).await.contains("IndexedIcebergScanExec"));
    assert_eq!(ids(&collect(&s, q).await), vec![7]);
}

#[tokio::test]
async fn create_index_omitted_with_uses_index_defaults() {
    let env = setup().await;
    append(&env, 0..100, 50).await;
    let s = IndexedSession::new(SessionContext::new(), "ice", env.catalog.clone())
        .await
        .unwrap()
        .with_index_defaults(HashMap::from([(
            "ns.orders".to_string(),
            IndexDefaults {
                page_size_bytes: Some(131072),
                page_row_limit: Some(2000),
                row_group_size_bytes: Some(16777216),
                row_group_row_limit: Some(25000),
            },
        )]));
    collect(&s, "CREATE INDEX idx_email ON ns.orders (email) WITH (buckets = 4)").await;
    let props = index_props(&env, "idx_email").await;
    assert_eq!(props.get("write.parquet.page-size-bytes").map(String::as_str), Some("131072"));
    assert_eq!(props.get("write.parquet.page-row-limit").map(String::as_str), Some("2000"));
    assert_eq!(props.get("write.parquet.row-group-size-bytes").map(String::as_str), Some("16777216"));
    assert_eq!(props.get("write.parquet.row-group-row-limit").map(String::as_str), Some("25000"));

    collect(
        &s,
        "CREATE INDEX idx_id ON ns.orders (id) WITH (page_size_bytes = 65536, page_row_limit = 1000, row_group_size_bytes = 4194304, row_group_row_limit = 10000)",
    )
    .await;
    let props = index_props(&env, "idx_id").await;
    assert_eq!(props.get("write.parquet.page-size-bytes").map(String::as_str), Some("65536"));
    assert_eq!(props.get("write.parquet.page-row-limit").map(String::as_str), Some("1000"));
    assert_eq!(props.get("write.parquet.row-group-size-bytes").map(String::as_str), Some("4194304"));
    assert_eq!(props.get("write.parquet.row-group-row-limit").map(String::as_str), Some("10000"));

    let q = "SELECT id FROM ice.ns.orders WHERE email = 'user7@example.com'";
    assert!(explain(&s, q).await.contains("IndexedIcebergScanExec"));
    assert_eq!(ids(&collect(&s, q).await), vec![7]);
}

#[tokio::test]
async fn iceberg_indexes_lists_state_origin_and_sync() {
    let env = setup().await;
    append(&env, 0..200, 100).await;
    let s = session(&env).await;
    collect(&s, "CREATE INDEX idx_email ON ns.orders (email) WITH (buckets = 4)").await;

    let listed = collect(
        &s,
        "SELECT name, \"column\", use_state, origin, synced_snapshot_id, current_snapshot_id, synced, valid FROM iceberg_indexes('ns.orders')",
    )
    .await;
    assert_eq!(listed.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let row = &listed[0];
    assert_eq!(utf8(row, "name").value(0), "idx_email");
    assert_eq!(utf8(row, "use_state").value(0), "active");
    assert_eq!(utf8(row, "origin").value(0), "user");
    assert!(boolean(row, "valid").value(0));
    assert!(boolean(row, "synced").value(0));
    assert_eq!(int64(row, "synced_snapshot_id").value(0), int64(row, "current_snapshot_id").value(0));

    append(&env, 200..250, 50).await;
    let listed = collect(&s, "SELECT synced, current_snapshot_id, synced_snapshot_id FROM iceberg_indexes('ns.orders')").await;
    assert!(!boolean(&listed[0], "synced").value(0));
    assert_ne!(
        int64(&listed[0], "synced_snapshot_id").value(0),
        int64(&listed[0], "current_snapshot_id").value(0)
    );
    let q = "SELECT id FROM ice.ns.orders WHERE email = 'user7@example.com'";
    assert_eq!(ids(&collect(&s, q).await), vec![7]);

    collect(&s, "REFRESH INDEX idx_email ON ns.orders").await;
    let listed = collect(&s, "SELECT synced FROM iceberg_indexes('ns.orders')").await;
    assert!(boolean(&listed[0], "synced").value(0));
}

#[tokio::test]
async fn shadow_index_is_listed_and_not_planned() {
    let env = setup().await;
    append(&env, 0..300, 100).await;
    let s = session(&env).await;
    IndexManager::new(env.catalog.clone())
        .create_index(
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

    let listed = collect(&s, "SELECT name, use_state, origin FROM iceberg_indexes('ns.orders')").await;
    assert_eq!(listed.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    assert_eq!(utf8(&listed[0], "name").value(0), "auto_email");
    assert_eq!(utf8(&listed[0], "use_state").value(0), "shadow");
    assert_eq!(utf8(&listed[0], "origin").value(0), "auto");

    let q = "SELECT id FROM ice.ns.orders WHERE email = 'user7@example.com'";
    let plan = explain(&s, q).await;
    assert!(!plan.contains("IndexedIcebergScanExec"), "{plan}");
    assert_eq!(ids(&collect(&s, q).await), vec![7]);
}

#[tokio::test]
async fn explain_analyze_reports_used_index_and_stage_stats() {
    let env = setup().await;
    append(&env, 0..300, 100).await;
    let s = session(&env).await;
    collect(&s, "CREATE INDEX idx_email ON ns.orders (email) WITH (buckets = 4)").await;

    let indexed = "SELECT id FROM ice.ns.orders WHERE email = 'user7@example.com'";
    assert_eq!(scan_oracle_ids(&s, indexed, "user7@example.com").await, vec![7]);
    let analyze = explain_analyze(&s, indexed).await;
    assert!(analyze.contains("IndexedIcebergScanExec"), "{analyze}");
    assert!(analyze.contains("used_index=1"), "{analyze}");
    for field in [
        "plan_us=",
        "index_us=",
        "point_read_us=",
        "data_scan_us=",
        "catchup_files=",
        "fallback_files=",
        "layout_scan=",
    ] {
        assert!(analyze.contains(field), "missing {field} in {analyze}");
    }

    let scan = "SELECT id FROM ice.ns.orders WHERE amount = 70";
    let analyze = explain_analyze(&s, scan).await;
    assert!(!analyze.contains("IndexedIcebergScanExec"), "{analyze}");
    assert!(analyze.contains("used_index=0"), "{analyze}");
    assert!(analyze.contains("data_scan_us="), "{analyze}");
    assert_eq!(ids(&collect(&s, scan).await), vec![7]);
}

async fn delete_then_lookup_matches_scan(version: FormatVersion) {
    use iceberg_index_ext::CatalogSwapCommitter;
    let env = setup_version(version).await;
    append(&env, 0..200, 50).await;
    let committer = Arc::new(CatalogSwapCommitter::new(env.catalog.clone()));
    let s = IndexedSession::with_committer(SessionContext::new(), "ice", env.catalog.clone(), committer)
        .await
        .unwrap();
    collect(&s, "CREATE INDEX idx_email ON ice.ns.orders (email)").await;
    collect(&s, "DELETE FROM ice.ns.orders WHERE email = 'user5@example.com' AND id > 50").await;
    let q = "SELECT id FROM ice.ns.orders WHERE email = 'user5@example.com'";
    assert!(explain(&s, q).await.contains("IndexedIcebergScanExec"));
    assert_eq!(scan_oracle_ids(&s, q, "user5@example.com").await, vec![5]);
}

#[tokio::test]
async fn delete_then_lookup_matches_scan_v2() {
    delete_then_lookup_matches_scan(FormatVersion::V2).await;
}

#[tokio::test]
async fn delete_then_lookup_matches_scan_v3() {
    delete_then_lookup_matches_scan(FormatVersion::V3).await;
}
