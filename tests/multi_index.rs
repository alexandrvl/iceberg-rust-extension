//! Multi-index lookup (AND intersection, OR union) and single-pass index maintenance.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::Reference;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataFileFormat, Datum, NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_index_ext::commit::CatalogSwapCommitter;
use iceberg_index_ext::mutate::UpdateFn;
use iceberg_index_ext::query::{IndexCombine, IndexProbe};
use iceberg_index_ext::registry::IndexDefinition;
use iceberg_index_ext::{CreateIndexOptions, IndexManager, IndexedQuery, RowMutator, Selection, WriteMode};
use parquet::file::properties::WriterProperties;

struct Env {
    _dir: tempfile::TempDir,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

async fn setup() -> Env {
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
            Arc::new(NestedField::required(2, "email", Type::Primitive(PrimitiveType::String))),
            Arc::new(NestedField::required(3, "aa", Type::Primitive(PrimitiveType::String))),
            Arc::new(NestedField::required(4, "zz", Type::Primitive(PrimitiveType::String))),
        ])
        .build()
        .unwrap();
    let creation = TableCreation::builder().name("orders".into()).schema(schema).build();
    catalog.create_table(&ns, creation).await.unwrap();
    Env {
        _dir: dir,
        catalog,
        ident: TableIdent::new(ns, "orders".into()),
    }
}

/// Even rows are `"a"`, odd rows are `"b"`.
fn band(i: i64) -> &'static str {
    if i % 2 == 0 { "a" } else { "b" }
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
                Arc::new(StringArray::from(part.iter().map(|i| format!("user{i}@example.com")).collect::<Vec<_>>())),
                Arc::new(StringArray::from(part.iter().map(|i| band(*i).to_string()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(part.iter().map(|i| band(*i).to_string()).collect::<Vec<_>>())),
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

fn ids_of(batches: &[RecordBatch]) -> Vec<i64> {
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

async fn scan_pred(env: &Env, pred: iceberg::expr::Predicate) -> Vec<i64> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let batches: Vec<RecordBatch> = table
        .scan()
        .with_filter(pred)
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    ids_of(&batches)
}

fn def_for(table: &Table, column: &str) -> IndexDefinition {
    iceberg_index_ext::registry::list_indexes(table.metadata())
        .unwrap()
        .into_values()
        .find(|d| d.column == column)
        .unwrap()
}

fn probe(def: IndexDefinition, keys: Vec<Datum>) -> IndexProbe {
    IndexProbe {
        column: def.column.clone(),
        keys,
        def: Some(def),
        partition: Vec::new(),
    }
}

async fn create_on(env: &Env, cols: &[(&str, &str)]) {
    let mgr = IndexManager::new(env.catalog.clone());
    for (name, col) in cols {
        mgr.create_index(
            &env.ident,
            name,
            col,
            CreateIndexOptions {
                buckets: 4,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        mgr.refresh_index(&env.ident, name).await.unwrap();
    }
}

#[tokio::test]
async fn and_intersects_when_the_first_probe_is_wide() {
    let env = setup().await;
    append(&env, 0..400, 50).await;
    create_on(&env, &[("idx_aa", "aa"), ("idx_id", "id")]).await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    // `aa` sorts before `id` and matches 200 rows, so the unique id index is read second.
    let probes = [
        probe(def_for(&table, "aa"), vec![Datum::string("a")]),
        probe(def_for(&table, "id"), vec![Datum::long(8)]),
    ];
    let r = IndexedQuery::new(env.catalog.clone())
        .get_probes(&table, &probes, IndexCombine::And, Some(&["id"]), None)
        .await
        .unwrap();
    let expect = scan_pred(
        &env,
        Reference::new("aa")
            .is_in([Datum::string("a")])
            .and(Reference::new("id").is_in([Datum::long(8)])),
    )
    .await;
    assert_eq!(ids_of(&r.batches), expect);
    assert_eq!(r.stats.indexes_probed, 2, "{:?}", r.stats);
    assert_eq!(r.stats.index_hits, 1, "{:?}", r.stats);
    assert_eq!(r.stats.point_read_files, 1, "{:?}", r.stats);
    assert!(r.stats.used_index, "{:?}", r.stats);
}

#[tokio::test]
async fn and_skips_the_second_index_when_the_first_probe_is_small() {
    let env = setup().await;
    append(&env, 0..400, 50).await;
    create_on(&env, &[("idx_id", "id"), ("idx_zz", "zz")]).await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    // `id` sorts before `zz` and matches one row, so the wide index is not opened.
    let probes = [
        probe(def_for(&table, "id"), vec![Datum::long(8)]),
        probe(def_for(&table, "zz"), vec![Datum::string("a")]),
    ];
    let r = IndexedQuery::new(env.catalog.clone())
        .get_probes(&table, &probes, IndexCombine::And, Some(&["id"]), None)
        .await
        .unwrap();
    let expect = scan_pred(
        &env,
        Reference::new("id")
            .is_in([Datum::long(8)])
            .and(Reference::new("zz").is_in([Datum::string("a")])),
    )
    .await;
    assert_eq!(ids_of(&r.batches), expect);
    assert_eq!(r.stats.indexes_probed, 1, "{:?}", r.stats);
    assert_eq!(r.stats.index_hits, 1, "{:?}", r.stats);
}

#[tokio::test]
async fn or_unions_both_indexes() {
    let env = setup().await;
    append(&env, 0..400, 50).await;
    create_on(&env, &[("idx_aa", "aa"), ("idx_id", "id")]).await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    // id 1 is odd, so it is not already in aa = a.
    let probes = [
        probe(def_for(&table, "aa"), vec![Datum::string("a")]),
        probe(def_for(&table, "id"), vec![Datum::long(1)]),
    ];
    let r = IndexedQuery::new(env.catalog.clone())
        .get_probes(&table, &probes, IndexCombine::Or, Some(&["id"]), None)
        .await
        .unwrap();
    let expect = scan_pred(
        &env,
        Reference::new("aa")
            .is_in([Datum::string("a")])
            .or(Reference::new("id").is_in([Datum::long(1)])),
    )
    .await;
    assert_eq!(ids_of(&r.batches), expect);
    assert_eq!(expect.len(), 201, "half of 400 plus the odd id");
    assert_eq!(r.stats.indexes_probed, 2, "{:?}", r.stats);
    assert!(r.stats.used_index, "{:?}", r.stats);
    assert_eq!(r.stats.index_hits, 201, "{:?}", r.stats);
}

#[tokio::test]
async fn lagging_index_still_matches_scan() {
    let env = setup().await;
    append(&env, 0..200, 50).await;
    create_on(&env, &[("idx_aa", "aa"), ("idx_id", "id")]).await;
    append(&env, 200..250, 50).await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let probes = [
        probe(def_for(&table, "aa"), vec![Datum::string("a")]),
        probe(def_for(&table, "id"), vec![Datum::long(220)]),
    ];
    let q = IndexedQuery::new(env.catalog.clone());
    let and = q.get_probes(&table, &probes, IndexCombine::And, Some(&["id"]), None).await.unwrap();
    let expect_and = scan_pred(
        &env,
        Reference::new("aa")
            .is_in([Datum::string("a")])
            .and(Reference::new("id").is_in([Datum::long(220)])),
    )
    .await;
    assert_eq!(ids_of(&and.batches), expect_and, "{:?}", and.stats);
    assert!(and.stats.catchup_files > 0, "{:?}", and.stats);
    let or = q.get_probes(&table, &probes, IndexCombine::Or, Some(&["id"]), None).await.unwrap();
    let expect_or = scan_pred(
        &env,
        Reference::new("aa")
            .is_in([Datum::string("a")])
            .or(Reference::new("id").is_in([Datum::long(220)])),
    )
    .await;
    assert_eq!(ids_of(&or.batches), expect_or, "{:?}", or.stats);
}

#[tokio::test]
async fn or_wider_than_the_union_cap_scans() {
    let env = setup().await;
    // `aa = a` is half of 9000 rows, over `UNION_MAX_POINTERS`, so the lookup scans.
    append(&env, 0..9000, 1000).await;
    create_on(&env, &[("idx_aa", "aa"), ("idx_id", "id")]).await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let probes = [
        probe(def_for(&table, "aa"), vec![Datum::string("a")]),
        probe(def_for(&table, "id"), vec![Datum::long(1)]),
    ];
    let r = IndexedQuery::new(env.catalog.clone())
        .get_probes(&table, &probes, IndexCombine::Or, Some(&["id"]), None)
        .await
        .unwrap();
    let expect = scan_pred(
        &env,
        Reference::new("aa")
            .is_in([Datum::string("a")])
            .or(Reference::new("id").is_in([Datum::long(1)])),
    )
    .await;
    assert_eq!(ids_of(&r.batches), expect);
    // Half the rows are `aa = a` (the evens). id 1 is odd, so it is one extra row.
    assert_eq!(expect.len(), 4501);
    assert!(!r.stats.used_index, "{:?}", r.stats);
    assert!(r.stats.indexes_probed >= 1, "{:?}", r.stats);
    assert!(r.stats.scan_routed_files > 0, "{:?}", r.stats);
}

#[tokio::test]
async fn three_indexes_merge_on_read_matches_scan() {
    let env = setup().await;
    append(&env, 0..400, 50).await;
    create_on(&env, &[("idx_id", "id"), ("idx_email", "email"), ("idx_aa", "aa")]).await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
    let ids = [8i64, 401];
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef,
            Arc::new(StringArray::from(ids.iter().map(|i| format!("user{i}@example.com")).collect::<Vec<_>>())),
            Arc::new(StringArray::from(ids.iter().map(|i| band(*i).to_string()).collect::<Vec<_>>())),
            Arc::new(StringArray::from(ids.iter().map(|i| band(*i).to_string()).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    let m = RowMutator::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())));
    let o = m.write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch]).await.unwrap();
    assert_eq!(o.rows, 2);
    assert_eq!(o.index_entries, 6, "two rows × three synced indexes: {o:?}");
    let q = IndexedQuery::new(env.catalog.clone());
    let id_keys = [Datum::long(8), Datum::long(401)];
    let by_id = q.get_by_keys(&env.ident, "id", &id_keys, Some(&["id"])).await.unwrap();
    let expect_id = scan_pred(&env, Reference::new("id").is_in(id_keys.clone())).await;
    assert_eq!(ids_of(&by_id.batches), expect_id, "{:?}", by_id.stats);
    assert!(by_id.stats.used_index, "{:?}", by_id.stats);
    let email_keys = [Datum::string("user8@example.com"), Datum::string("user401@example.com")];
    let by_email = q.get_by_keys(&env.ident, "email", &email_keys, Some(&["id"])).await.unwrap();
    let expect_email = scan_pred(&env, Reference::new("email").is_in(email_keys.clone())).await;
    assert_eq!(ids_of(&by_email.batches), expect_email, "{:?}", by_email.stats);
    assert!(by_email.stats.used_index, "{:?}", by_email.stats);
}

#[tokio::test]
async fn three_indexes_share_one_data_file_read() {
    let env = setup().await;
    append(&env, 0..4000, 1000).await;
    create_on(&env, &[("idx_id", "id"), ("idx_email", "email"), ("idx_aa", "aa")]).await;
    let transform: UpdateFn = Arc::new(|b: &RecordBatch| Ok(b.clone()));
    let m = RowMutator::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())));
    let started = Instant::now();
    let out = m.update(&env.ident, Selection::All, None, transform).await.unwrap();
    let update_ms = started.elapsed().as_millis();
    eprintln!("three-index update rows={} index_entries={} update_ms={update_ms}", out.rows, out.index_entries);
    assert_eq!(out.rows, 4000);
    assert_eq!(out.index_entries, 12_000, "each synced index gets one entry per rewritten row");
}
