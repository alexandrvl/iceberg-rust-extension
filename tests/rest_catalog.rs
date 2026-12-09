//! End-to-end test against a real REST catalog (`apache/iceberg-rest-fixture` or Lakekeeper).
//!
//! Skipped unless `ICEBERG_REST_URI` is set. The warehouse must be a local path that this
//! process and the server share (same path on both sides), e.g.:
//!
//! ```sh
//! mkdir -p /tmp/iceberg-rest-wh && chmod 777 /tmp/iceberg-rest-wh
//! docker run -d --name iceberg-rest-test -p 8181:8181 -v /tmp/iceberg-rest-wh:/tmp/iceberg-rest-wh \
//!   -e CATALOG_WAREHOUSE=file:///tmp/iceberg-rest-wh \
//!   -e CATALOG_IO__IMPL=org.apache.iceberg.hadoop.HadoopFileIO apache/iceberg-rest-fixture
//! ICEBERG_REST_URI=http://localhost:8181 cargo test --all-features --test rest_catalog
//! ```
//!
//! Optional: `ICEBERG_REST_WAREHOUSE` (catalog `warehouse` property, Lakekeeper needs it),
//! `ICEBERG_REST_PREFIX` (path prefix from `GET /v1/config`), `ICEBERG_REST_TOKEN`.
#![cfg(feature = "rest-multi-commit")]

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::Reference;
use iceberg::io::LocalFsStorageFactory;
use iceberg::spec::{DataFileFormat, Datum, FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder};
use iceberg_index_ext::commit::TableCommitter;
use iceberg_index_ext::mutate::{RowFilter, UpdateFn};
use iceberg_index_ext::rest_commit::RestCommitter;
use iceberg_index_ext::{CreateIndexOptions, IndexManager, IndexedQuery, Maintenance, RefreshOutcome, RowMutator, Selection};
use parquet::file::properties::WriterProperties;

struct Env {
    catalog: Arc<dyn Catalog>,
    committer: Arc<dyn TableCommitter>,
    ident: TableIdent,
}

async fn setup(version: FormatVersion) -> Option<Env> {
    let Ok(uri) = std::env::var("ICEBERG_REST_URI") else {
        eprintln!("ICEBERG_REST_URI not set: skipping REST catalog test");
        return None;
    };
    let mut props = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), uri.clone())]);
    if let Ok(w) = std::env::var("ICEBERG_REST_WAREHOUSE") {
        props.insert(REST_CATALOG_PROP_WAREHOUSE.to_string(), w);
    }
    if let Ok(t) = std::env::var("ICEBERG_REST_TOKEN") {
        props.insert("token".to_string(), t);
    }
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load("rest", props)
        .await
        .unwrap();
    let catalog: Arc<dyn Catalog> = Arc::new(catalog);
    let mut committer = RestCommitter::new(&uri, std::env::var("ICEBERG_REST_PREFIX").ok().as_deref());
    if let Ok(t) = std::env::var("ICEBERG_REST_TOKEN") {
        committer = committer.with_token(t);
    }
    // Unique namespace per test run: the server outlives the test.
    let ns = NamespaceIdent::new(format!("it_{}", uuid::Uuid::new_v4().simple()));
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
    Some(Env {
        catalog,
        committer: Arc::new(committer),
        ident: TableIdent::new(ns, "orders".into()),
    })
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

async fn end_to_end(version: FormatVersion) {
    let Some(env) = setup(version).await else { return };
    append(&env, 0..3000, 1000).await;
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
    let k = ["user7@example.com", "user8@example.com"];
    let (got, stats) = lookup_rows(&env, &k).await;
    assert_eq!(got, scan_rows(&env, Some(&k)).await);
    assert!(stats.used_index && stats.point_read_files > 0, "{stats:?}");

    // DELETE + UPDATE through the atomic multi-table REST commit (base + index tables).
    let m = RowMutator::new(env.catalog.clone(), env.committer.clone());
    let o = m.delete(&env.ident, by_email(&k), Some(id_filter(|id| id == 7 || id == 1008))).await.unwrap();
    assert_eq!(o.rows, 2);
    let o = m
        .update(&env.ident, by_email(&k), Some(id_filter(|id| id == 2008)), add_amount(1))
        .await
        .unwrap();
    assert_eq!((o.rows, o.index_entries), (1, 1));
    let expected = scan_rows(&env, Some(&k)).await;
    assert_eq!(expected, vec![(8, 80), (1007, 10070), (2007, 20070), (2008, 20081)]);
    let (got, stats) = lookup_rows(&env, &k).await;
    assert_eq!(got, expected);
    assert_eq!(stats.catchup_files, 0, "index advanced in the same REST transaction: {stats:?}");
    assert_eq!(mgr.refresh_index(&env.ident, "idx_email").await.unwrap(), RefreshOutcome::UpToDate);

    // A stale requirement is rejected by the server as a conflict and re-planned.
    append(&env, 3000..3100, 100).await;
    let o = m
        .delete(&env.ident, by_email(&["user8@example.com"]), Some(id_filter(|id| id == 3008)))
        .await
        .unwrap();
    assert_eq!(o.rows, 1);
    assert_eq!(lookup_rows(&env, &k).await.0, scan_rows(&env, Some(&k)).await);

    // Maintenance through the REST committer (refresh first: the append left the index
    // lagging, and compaction only remaps indexes synced to the current snapshot).
    assert!(matches!(
        mgr.refresh_index(&env.ident, "idx_email").await.unwrap(),
        RefreshOutcome::Incremental { .. }
    ));
    let maint = Maintenance::new(env.catalog.clone(), env.committer.clone());
    maint.compact_data_files(&env.ident, Default::default()).await.unwrap();
    maint.compact_index_dead(&env.ident, "idx_email").await.unwrap();
    let (got, stats) = lookup_rows(&env, &k).await;
    assert_eq!(got, scan_rows(&env, Some(&k)).await);
    assert_eq!(stats.stale_pointers, 0, "{stats:?}");
    assert_eq!(scan_rows(&env, None).await.len(), 3100 - 3);

    mgr.drop_index(&env.ident, "idx_email").await.unwrap();
    env.catalog.drop_table(&env.ident).await.unwrap();
    env.catalog.drop_namespace(env.ident.namespace()).await.unwrap();
}

#[tokio::test]
async fn rest_catalog_end_to_end_v2() {
    end_to_end(FormatVersion::V2).await;
}

#[tokio::test]
async fn rest_catalog_end_to_end_v3() {
    end_to_end(FormatVersion::V3).await;
}
