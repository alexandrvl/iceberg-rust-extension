//! Proofs for the performance slices. Each test checks a result against a plain scan
//! or a property the slice is supposed to change. Canceled slices have no test here.

use std::collections::HashMap;
use std::fs::File;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_cast::cast;
use arrow_schema::DataType;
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
use iceberg_index_ext::commit::{CatalogSwapCommitter, TableCommitter};
use iceberg_index_ext::mutate::{RowFilter, UpdateFn};
use iceberg_index_ext::snapshot::SnapshotBuilder;
use iceberg_index_ext::{CreateIndexOptions, IndexManager, IndexedQuery, RowMutator, Selection, WriteMode};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::reader::{FileReader, SerializedFileReader};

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

fn mutator(env: &Env) -> RowMutator {
    RowMutator::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())))
}

async fn append(env: &Env, ids: std::ops::Range<i64>, chunk: usize) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let ids: Vec<i64> = ids.collect();
    let mut files = vec![];
    for part in ids.chunks(chunk) {
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(parquet::file::properties::WriterProperties::builder().build(), schema.clone()),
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

async fn scan_ids(env: &Env, email: &str) -> Vec<i64> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let batches: Vec<RecordBatch> = table
        .scan()
        .with_filter(Reference::new("email").equal_to(Datum::string(email)))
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

fn open_local(path: &str) -> File {
    let p = path.strip_prefix("file://").unwrap_or(path);
    File::open(p).unwrap_or_else(|e| panic!("{path}: {e}"))
}

async fn index_files(env: &Env, name: &str) -> Vec<String> {
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::IndexDefinition::from_property_value(base.metadata().properties().get(&format!("ext.index.{name}")).unwrap()).unwrap();
    let table = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    tasks.iter().map(|t| t.data_file_path().to_string()).collect()
}

async fn for_version(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..40, 20).await;
    let mgr = IndexManager::new(env.catalog.clone());
    let def = mgr
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 4,
                ..Default::default()
            }
            .with_included(["amount"]),
        )
        .await
        .unwrap();
    assert_eq!(def.version, 2);
    assert_eq!(def.included[0].name, "amount");

    let q = IndexedQuery::new(env.catalog.clone());
    let key = [Datum::string("user7@example.com")];
    let covered = q.get_by_keys(&env.ident, "email", &key, Some(&["email", "amount"])).await.unwrap();
    assert_eq!(covered.stats.point_read_files, 0, "{:?}", covered.stats);
    assert_eq!(covered.num_rows(), 1);
    let amount = covered.batches[0]
        .column_by_name("amount")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(amount, 70);

    let base_col = q.get_by_keys(&env.ident, "email", &key, Some(&["id"])).await.unwrap();
    assert!(base_col.stats.point_read_files > 0, "{:?}", base_col.stats);
    assert_eq!(ids_of(&base_col.batches), scan_ids(&env, "user7@example.com").await);

    mutator(&env)
        .delete(
            &env.ident,
            Selection::Keys {
                column: "email".into(),
                keys: key.to_vec(),
            },
            None,
        )
        .await
        .unwrap();
    let after = q.get_by_keys(&env.ident, "email", &key, Some(&["email", "amount"])).await.unwrap();
    assert_eq!(after.num_rows(), 0);
    assert_eq!(after.stats.point_read_files, 0, "{:?}", after.stats);
    assert!(scan_ids(&env, "user7@example.com").await.is_empty());
}

#[tokio::test]
async fn covering_include_skips_the_base_file_on_v2_and_v3() {
    for_version(FormatVersion::V2).await;
    for_version(FormatVersion::V3).await;
}

#[tokio::test]
async fn column_index_is_written_and_keys_in_a_flush_are_sorted() {
    let env = setup(FormatVersion::V2).await;
    append(&env, 0..80, 20).await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(
        &env.ident,
        "idx_email",
        "email",
        CreateIndexOptions {
            buckets: 2,
            page_row_limit: Some(4),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    mgr.create_index(
        &env.ident,
        "idx_plain",
        "id",
        CreateIndexOptions {
            buckets: 2,
            page_index: false,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    for path in index_files(&env, "idx_email").await {
        let reader = SerializedFileReader::new(open_local(&path)).unwrap();
        let rg = reader.metadata().row_group(0);
        let key = (0..rg.num_columns()).find(|i| rg.column(*i).column_descr().name() == "index_key").unwrap();
        assert!(rg.column(key).column_index_offset().is_some(), "{path}");
        let pos = (0..rg.num_columns()).find(|i| rg.column(*i).column_descr().name() == "pos").unwrap();
        assert_eq!(rg.column(pos).column_type(), parquet::basic::Type::INT64);

        let file = ParquetRecordBatchReaderBuilder::try_new(open_local(&path)).unwrap().build().unwrap();
        let mut prev = String::new();
        let mut rows = 0;
        for batch in file {
            let batch = batch.unwrap();
            let keys = cast(batch.column_by_name("index_key").unwrap(), &DataType::Utf8).unwrap();
            let keys = keys.as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..keys.len() {
                let k = keys.value(i).to_string();
                assert!(k >= prev, "{k} after {prev}");
                prev = k;
                rows += 1;
            }
            assert!(batch.column_by_name("pos").unwrap().as_any().downcast_ref::<Int64Array>().is_some());
        }
        assert!(rows > 0);
    }
    for path in index_files(&env, "idx_plain").await {
        let reader = SerializedFileReader::new(open_local(&path)).unwrap();
        let rg = reader.metadata().row_group(0);
        let key = (0..rg.num_columns()).find(|i| rg.column(*i).column_descr().name() == "index_key").unwrap();
        assert!(rg.column(key).column_index_offset().is_none(), "{path}");
    }

    let q = IndexedQuery::new(env.catalog.clone());
    let key = [Datum::string("user3@example.com")];
    let got = q.get_by_keys(&env.ident, "email", &key, None).await.unwrap();
    assert_eq!(ids_of(&got.batches), scan_ids(&env, "user3@example.com").await);
    let id_key = [Datum::long(3)];
    let got = q.get_by_keys(&env.ident, "id", &id_key, Some(&["id"])).await.unwrap();
    assert_eq!(ids_of(&got.batches), vec![3]);
}

#[tokio::test]
async fn dv_cache_decodes_a_blob_once() {
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let env = setup(version).await;
        append(&env, 0..10, 10).await;
        IndexManager::new(env.catalog.clone())
            .create_index(
                &env.ident,
                "idx_email",
                "email",
                CreateIndexOptions {
                    buckets: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for email in ["user1@example.com", "user2@example.com"] {
            mutator(&env)
                .delete(
                    &env.ident,
                    Selection::Keys {
                        column: "email".into(),
                        keys: vec![Datum::string(email)],
                    },
                    None,
                )
                .await
                .unwrap();
        }
        let q = IndexedQuery::new(env.catalog.clone()).with_dv_cache_budget(64 << 20);
        let key = [Datum::string("user1@example.com")];
        let first = q.get_by_keys(&env.ident, "email", &key, None).await.unwrap();
        let loads = q.dv_cache_loads();
        let second = q.get_by_keys(&env.ident, "email", &key, None).await.unwrap();
        assert!(first.batches.iter().all(|b| b.num_rows() == 0));
        assert!(second.batches.iter().all(|b| b.num_rows() == 0));
        assert_eq!(scan_ids(&env, "user1@example.com").await, Vec::<i64>::new());
        assert_eq!(scan_ids(&env, "user2@example.com").await, Vec::<i64>::new());
        if version == FormatVersion::V3 {
            assert_eq!(loads, 1, "version {version:?}");
            assert_eq!(q.dv_cache_loads(), 1);
        }
        let off = IndexedQuery::new(env.catalog.clone()).with_dv_cache_budget(0);
        let missed = off.get_by_keys(&env.ident, "email", &key, None).await.unwrap();
        assert!(missed.batches.iter().all(|b| b.num_rows() == 0));
    }
}

#[tokio::test]
async fn tap_positions_match_a_scan_across_rolled_files() {
    let env = setup(FormatVersion::V2).await;
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
    let batches: Vec<RecordBatch> = (0..3)
        .map(|part| {
            let ids: Vec<i64> = (0..5).map(|i| part * 10 + i).collect();
            RecordBatch::try_new(
                arrow.clone(),
                vec![
                    Arc::new(Int64Array::from(ids.clone())) as ArrayRef,
                    Arc::new(StringArray::from(ids.iter().map(|i| format!("user{i}@example.com")).collect::<Vec<_>>())),
                    Arc::new(Int64Array::from(ids.iter().map(|i| i * 10).collect::<Vec<_>>())),
                ],
            )
            .unwrap()
        })
        .collect();
    let outcome = mutator(&env)
        .with_target_file_size(Some(1))
        .write_rows(&env.ident, WriteMode::Append, None, batches)
        .await
        .unwrap();
    assert!(outcome.index_entries >= 15, "{outcome:?}");
    let q = IndexedQuery::new(env.catalog.clone());
    for id in [0, 11, 22] {
        let email = format!("user{id}@example.com");
        let got = q
            .get_by_keys(&env.ident, "email", &[Datum::string(&email)], Some(&["id", "amount"]))
            .await
            .unwrap();
        assert_eq!(ids_of(&got.batches), scan_ids(&env, &email).await);
        assert_eq!(ids_of(&got.batches), vec![id]);
    }
}

#[tokio::test]
async fn streamed_update_matches_a_scan() {
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let env = setup(version).await;
        append(&env, 0..200, 25).await;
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
        let transform: UpdateFn = Arc::new(|b: &RecordBatch| {
            let am = b.column_by_name("amount").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let new: Int64Array = am.iter().map(|v| v.map(|v| v + 1)).collect();
            let mut cols = b.columns().to_vec();
            let i = b.schema().index_of("amount").unwrap();
            cols[i] = Arc::new(new);
            Ok(RecordBatch::try_new(b.schema(), cols).unwrap())
        });
        let o = mutator(&env).update(&env.ident, Selection::All, None, transform).await.unwrap();
        assert_eq!(o.rows, 200);
        let table = env.catalog.load_table(&env.ident).await.unwrap();
        let batches: Vec<RecordBatch> = table.scan().build().unwrap().to_arrow().await.unwrap().try_collect().await.unwrap();
        let mut pairs = Vec::new();
        for b in &batches {
            let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let amount = b.column_by_name("amount").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..b.num_rows() {
                pairs.push((id.value(i), amount.value(i)));
            }
        }
        pairs.sort();
        assert_eq!(pairs.len(), 200);
        assert!(pairs.iter().all(|(id, amount)| *amount == id * 10 + 1));
        let q = IndexedQuery::new(env.catalog.clone());
        let got = q
            .get_by_keys(&env.ident, "email", &[Datum::string("user7@example.com")], Some(&["id", "amount"]))
            .await
            .unwrap();
        let mut got_pairs = Vec::new();
        for b in &got.batches {
            let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let amount = b.column_by_name("amount").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..b.num_rows() {
                got_pairs.push((id.value(i), amount.value(i)));
            }
        }
        got_pairs.sort();
        assert_eq!(got_pairs, vec![(7, 71)]);
    }
}

async fn manifest_len(table: &Table) -> usize {
    let snap = table.metadata().current_snapshot().unwrap();
    table.manifest_list_reader(snap).load().await.unwrap().entries().len()
}

#[tokio::test]
async fn rewrite_reads_a_manifest_once_and_binpack_is_off_by_default() {
    let env = setup(FormatVersion::V2).await;
    append(&env, 0..5, 5).await;
    let filter: RowFilter = Arc::new(|b: &RecordBatch| {
        let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        Ok((0..b.num_rows()).map(|i| Some(id.value(i) == 1)).collect())
    });
    mutator(&env).delete(&env.ident, Selection::All, Some(filter)).await.unwrap();
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let key = tasks
        .iter()
        .flat_map(|t| t.deletes().iter())
        .map(|d| (d.file_path.clone(), d.referenced_data_file.clone()))
        .next()
        .unwrap();
    let counter = Arc::new(AtomicU64::new(0));
    let mut snap = SnapshotBuilder::new(&table);
    snap.with_manifest_read_counter(Arc::clone(&counter));
    snap.remove_delete_files([key]);
    let change = snap.build().await.unwrap();
    assert_eq!(counter.load(Ordering::Relaxed), 1, "a rewritten manifest is read once");
    CatalogSwapCommitter::new(env.catalog.clone()).commit(vec![change]).await.unwrap();

    let env = setup(FormatVersion::V2).await;
    for i in 0..31 {
        append(&env, i..i + 1, 1).await;
    }
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let before = manifest_len(&table).await;
    assert!(before > 30, "{before}");
    let extra = one_file(&table).await;
    let spec = table.metadata().default_partition_spec_id();
    let counter = Arc::new(AtomicU64::new(0));
    let mut snap = SnapshotBuilder::new(&table);
    snap.with_manifest_read_counter(Arc::clone(&counter));
    snap.add_data_files(spec, [extra]);
    let change = snap.build().await.unwrap();
    assert_eq!(counter.load(Ordering::Relaxed), 0, "bin-pack stays off");
    CatalogSwapCommitter::new(env.catalog.clone()).commit(vec![change]).await.unwrap();
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    assert_eq!(manifest_len(&table).await, before + 1);

    let extra = one_file(&table).await;
    let spec = table.metadata().default_partition_spec_id();
    let mut snap = SnapshotBuilder::new(&table);
    snap.with_manifest_binpack(true);
    snap.add_data_files(spec, [extra]);
    let change = snap.build().await.unwrap();
    CatalogSwapCommitter::new(env.catalog.clone()).commit(vec![change]).await.unwrap();
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    assert!(manifest_len(&table).await < before, "small manifests are packed");
}

async fn one_file(table: &Table) -> iceberg::spec::DataFile {
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(parquet::file::properties::WriterProperties::builder().build(), schema),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).unwrap(),
        DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
    );
    let mut w = DataFileWriterBuilder::new(rolling).build(None).await.unwrap();
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![9_000])) as ArrayRef,
            Arc::new(StringArray::from(vec!["extra@example.com"])),
            Arc::new(Int64Array::from(vec![1])),
        ],
    )
    .unwrap();
    w.write(batch).await.unwrap();
    w.close().await.unwrap().pop().unwrap()
}

#[tokio::test]
async fn equality_deletes_disable_covering() {
    use iceberg::arrow::arrow_schema_to_schema;
    use iceberg::writer::base_writer::equality_delete_writer::{EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig};

    let env = setup(FormatVersion::V2).await;
    append(&env, 0..10, 10).await;
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 2,
                ..Default::default()
            }
            .with_included(["amount"]),
        )
        .await
        .unwrap();
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let config = EqualityDeleteWriterConfig::new(vec![1], schema.clone()).unwrap();
    let del_schema = Arc::new(arrow_schema_to_schema(config.projected_arrow_schema_ref()).unwrap());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(parquet::file::properties::WriterProperties::builder().build(), del_schema),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).unwrap(),
        DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), Some("eq".into()), DataFileFormat::Parquet),
    );
    let mut w = EqualityDeleteFileWriterBuilder::new(rolling, config).build(None).await.unwrap();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![7])) as ArrayRef,
            Arc::new(StringArray::from(vec!["user7@example.com"])),
            Arc::new(Int64Array::from(vec![70])),
        ],
    )
    .unwrap();
    w.write(batch).await.unwrap();
    let files = w.close().await.unwrap();
    let spec = table.metadata().default_partition_spec_id();
    let mut snap = SnapshotBuilder::new(&table);
    snap.add_delete_files(files.into_iter().map(|f| (f, spec)));
    let change = snap.build().await.unwrap();
    CatalogSwapCommitter::new(env.catalog.clone()).commit(vec![change]).await.unwrap();

    let q = IndexedQuery::new(env.catalog.clone());
    let got = q
        .get_by_keys(&env.ident, "email", &[Datum::string("user7@example.com")], Some(&["email", "amount"]))
        .await
        .unwrap();
    assert!(got.stats.point_read_files > 0, "{:?}", got.stats);
    assert_eq!(got.num_rows(), scan_ids(&env, "user7@example.com").await.len());
}
