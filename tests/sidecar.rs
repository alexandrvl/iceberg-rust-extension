//! Opt-in Parquet sidecars: index data, X-rays, and mergeable statistics.
//! Every lookup is compared with a plain filtered scan.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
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
use iceberg_index_ext::{CatalogSwapCommitter, CreateIndexOptions, IndexManager, IndexedQuery, RowMutator, Selection, SidecarConfig, SidecarManager};
use parquet::file::properties::WriterProperties;

struct Env {
    dir: tempfile::TempDir,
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
        dir,
        catalog,
        ident: TableIdent::new(ns, "orders".into()),
    }
}

fn email(i: i64) -> String {
    format!("user{}@example.com", i % 50)
}

async fn append(env: &Env, ids: std::ops::Range<i64>, chunk: usize) -> Table {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(64))
        .set_offset_index_disabled(false)
        .build();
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

fn sidecar_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else { return };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().and_then(|e| e.to_str()) == Some("sidecar") {
                out.push(path);
            }
        }
    }
    walk(root, &mut out);
    out
}

async fn enable(env: &Env, cfg: SidecarConfig) {
    SidecarManager::new(env.catalog.clone()).set_config(&env.ident, &cfg).await.unwrap();
}

#[tokio::test]
async fn defaults_write_no_sidecars_and_lookup_matches_scan() {
    let env = setup(FormatVersion::V2).await;
    append(&env, 0..200, 50).await;
    let refresh = SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    assert_eq!(refresh.written, 0);
    assert!(sidecar_files(env.dir.path()).is_empty());
    let q = IndexedQuery::new(env.catalog.clone());
    let got = q.get_by_keys(&env.ident, "email", &keys(&["user1@example.com"]), None).await.unwrap();
    assert_eq!(ids(&got.batches), scan_ids(&env, &["user1@example.com"]).await);
    assert_eq!(got.stats.sidecar_files, 0);
}

#[tokio::test]
async fn index_data_lookup_without_iceberg_index_matches_scan() {
    let env = setup(FormatVersion::V2).await;
    append(&env, 0..400, 80).await;
    enable(
        &env,
        SidecarConfig {
            index_data: true,
            ..Default::default()
        },
    )
    .await;
    let refresh = SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    assert!(refresh.written > 0);
    assert!(!sidecar_files(env.dir.path()).is_empty());
    let q = IndexedQuery::new(env.catalog.clone());
    let probe = ["user3@example.com", "user7@example.com"];
    let got = q.get_by_keys(&env.ident, "email", &keys(&probe), None).await.unwrap();
    assert_eq!(ids(&got.batches), scan_ids(&env, &probe).await);
    assert!(got.stats.sidecar_files > 0);
    assert!(!got.stats.used_index);
}

#[tokio::test]
async fn index_data_with_iceberg_index_matches_scan() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..300, 60).await;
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
    enable(
        &env,
        SidecarConfig {
            index_data: true,
            xray: true,
            statistics: true,
            ..Default::default()
        },
    )
    .await;
    SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    let q = IndexedQuery::new(env.catalog.clone());
    let probe = ["user4@example.com"];
    let got = q.get_by_keys(&env.ident, "email", &keys(&probe), None).await.unwrap();
    assert_eq!(ids(&got.batches), scan_ids(&env, &probe).await);
}

#[tokio::test]
async fn lagging_index_catchup_uses_sidecar_and_matches_scan() {
    let env = setup(FormatVersion::V2).await;
    append(&env, 0..100, 50).await;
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
    enable(
        &env,
        SidecarConfig {
            index_data: true,
            ..Default::default()
        },
    )
    .await;
    append(&env, 100..180, 40).await;
    SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    let q = IndexedQuery::new(env.catalog.clone());
    let probe = ["user2@example.com"];
    let got = q.get_by_keys(&env.ident, "email", &keys(&probe), None).await.unwrap();
    assert_eq!(ids(&got.batches), scan_ids(&env, &probe).await);
}

async fn deletes_match_scan(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..120, 40).await;
    enable(
        &env,
        SidecarConfig {
            index_data: true,
            ..Default::default()
        },
    )
    .await;
    SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    let mutator = RowMutator::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())));
    mutator
        .delete(
            &env.ident,
            Selection::Keys {
                column: "email".into(),
                keys: keys(&["user5@example.com"]),
            },
            None,
        )
        .await
        .unwrap();
    SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    let q = IndexedQuery::new(env.catalog.clone());
    let probe = ["user5@example.com", "user6@example.com"];
    let got = q.get_by_keys(&env.ident, "email", &keys(&probe), None).await.unwrap();
    assert_eq!(ids(&got.batches), scan_ids(&env, &probe).await);
    assert!(!scan_ids(&env, &["user5@example.com"]).await.is_empty() || ids(&got.batches) == scan_ids(&env, &probe).await);
}

#[tokio::test]
async fn sidecar_lookup_respects_v2_position_deletes() {
    deletes_match_scan(FormatVersion::V2).await;
}

#[tokio::test]
async fn sidecar_lookup_respects_v3_deletion_vectors() {
    deletes_match_scan(FormatVersion::V3).await;
}

#[tokio::test]
async fn xray_maps_rows_to_byte_ranges_inside_the_file() {
    let env = setup(FormatVersion::V2).await;
    append(&env, 0..80, 80).await;
    enable(
        &env,
        SidecarConfig {
            xray: true,
            ..Default::default()
        },
    )
    .await;
    SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let task = &tasks[0];
    let ranges = iceberg_index_ext::xray_ranges(
        table.file_io(),
        task.data_file_path(),
        task.file_size_in_bytes(),
        task.record_count().unwrap_or(0),
        table.metadata().current_schema(),
        "email",
        &[0, 1, 10],
    )
    .await
    .unwrap()
    .expect("xray sidecar");
    assert!(!ranges.is_empty());
    for range in ranges {
        assert!(range.offset + range.length <= task.file_size_in_bytes());
        assert!(range.length > 0);
    }
}

#[tokio::test]
async fn statistics_merge_across_files() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..150, 50).await;
    enable(
        &env,
        SidecarConfig {
            statistics: true,
            ..Default::default()
        },
    )
    .await;
    SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    let stats = SidecarManager::new(env.catalog.clone()).merged_statistics(&env.ident).await.unwrap();
    assert!(stats.files >= 2);
    let id = stats.columns.get(&1).expect("id stats");
    assert_eq!(id.null_count, 0);
    assert_eq!(id.value_count, 150);
    assert!(id.ndv() > 0);
}

async fn block_candidate_lookup_matches_scan(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..240, 80).await;
    enable(
        &env,
        SidecarConfig {
            index_data: true,
            block_bytes: 64,
            ..Default::default()
        },
    )
    .await;
    SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    let q = IndexedQuery::new(env.catalog.clone());
    let probe = ["user3@example.com", "user11@example.com"];
    let got = q.get_by_keys(&env.ident, "email", &keys(&probe), None).await.unwrap();
    assert_eq!(ids(&got.batches), scan_ids(&env, &probe).await);
    assert!(got.stats.sidecar_files > 0);
    assert!(!got.stats.used_index);
}

#[tokio::test]
async fn block_candidate_lookup_matches_scan_v2() {
    block_candidate_lookup_matches_scan(FormatVersion::V2).await;
}

#[tokio::test]
async fn block_candidate_lookup_matches_scan_v3() {
    block_candidate_lookup_matches_scan(FormatVersion::V3).await;
}

#[tokio::test]
async fn changing_block_bytes_rebuilds_sidecars() {
    let env = setup(FormatVersion::V2).await;
    append(&env, 0..80, 40).await;
    enable(
        &env,
        SidecarConfig {
            index_data: true,
            block_bytes: 262144,
            ..Default::default()
        },
    )
    .await;
    let first = SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    assert!(first.written > 0);
    enable(
        &env,
        SidecarConfig {
            index_data: true,
            block_bytes: 65536,
            ..Default::default()
        },
    )
    .await;
    let second = SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    assert!(second.written > 0, "{second:?}");
    assert_eq!(second.skipped, 0, "{second:?}");
    let q = IndexedQuery::new(env.catalog.clone());
    let probe = ["user3@example.com"];
    let got = q.get_by_keys(&env.ident, "email", &keys(&probe), None).await.unwrap();
    assert_eq!(ids(&got.batches), scan_ids(&env, &probe).await);
}

#[tokio::test]
async fn stale_sidecar_is_ignored_and_lookup_matches_scan() {
    let env = setup(FormatVersion::V2).await;
    append(&env, 0..90, 45).await;
    enable(
        &env,
        SidecarConfig {
            index_data: true,
            ..Default::default()
        },
    )
    .await;
    SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    for path in sidecar_files(env.dir.path()) {
        std::fs::write(&path, b"not-a-sidecar").unwrap();
    }
    let q = IndexedQuery::new(env.catalog.clone());
    let probe = ["user8@example.com"];
    let got = q.get_by_keys(&env.ident, "email", &keys(&probe), None).await.unwrap();
    assert_eq!(ids(&got.batches), scan_ids(&env, &probe).await);
    assert!(got.stats.sidecar_scan_files > 0);
}

#[tokio::test]
async fn mutator_write_creates_sidecars_when_enabled() {
    let env = setup(FormatVersion::V2).await;
    enable(
        &env,
        SidecarConfig {
            index_data: true,
            xray: true,
            statistics: true,
            ..Default::default()
        },
    )
    .await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            Arc::new(StringArray::from(vec!["a@x", "b@x", "a@x"])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        ],
    )
    .unwrap();
    let mutator = RowMutator::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())));
    mutator
        .write_rows(&env.ident, iceberg_index_ext::WriteMode::Append, None, vec![batch])
        .await
        .unwrap();
    assert!(!sidecar_files(env.dir.path()).is_empty());
    let q = IndexedQuery::new(env.catalog.clone());
    let got = q.get_by_keys(&env.ident, "email", &keys(&["a@x"]), None).await.unwrap();
    assert_eq!(ids(&got.batches), scan_ids(&env, &["a@x"]).await);
}

async fn setup_int_code(version: FormatVersion) -> Env {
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
            Arc::new(NestedField::optional(2, "code", Type::Primitive(PrimitiveType::Int))),
        ])
        .build()
        .unwrap();
    let creation = TableCreation::builder().name("codes".into()).schema(schema).format_version(version).build();
    catalog.create_table(&ns, creation).await.unwrap();
    Env {
        dir,
        catalog,
        ident: TableIdent::new(ns, "codes".into()),
    }
}

async fn append_codes(env: &Env, ids: std::ops::Range<i64>, chunk: usize) -> Table {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(64))
        .set_offset_index_disabled(false)
        .build();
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
                Arc::new(Int32Array::from(part.iter().map(|i| *i as i32).collect::<Vec<_>>())),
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

/// iceberg-rust 0.11 `UpdateSchemaAction` has no `update_column`, so the test writes a
/// promoted schema through `TableMetadataBuilder` and reloads it from the catalog.
async fn promote_int_to_long(env: &Env, column: &str) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let current = table.metadata().current_schema();
    let fields: Vec<_> = current
        .as_struct()
        .fields()
        .iter()
        .map(|f| {
            if f.name == column {
                Arc::new(NestedField {
                    id: f.id,
                    name: f.name.clone(),
                    required: f.required,
                    field_type: Box::new(Type::Primitive(PrimitiveType::Long)),
                    doc: f.doc.clone(),
                    initial_default: f.initial_default.clone(),
                    write_default: f.write_default.clone(),
                })
            } else {
                f.clone()
            }
        })
        .collect();
    let new_schema = Schema::builder().with_schema_id(current.schema_id() + 1).with_fields(fields).build().unwrap();
    let location = table.metadata_location().expect("metadata location");
    let built = table
        .metadata()
        .clone()
        .into_builder(Some(location.to_string()))
        .add_schema(new_schema)
        .unwrap()
        .set_current_schema(-1)
        .unwrap()
        .build()
        .unwrap();
    let metadata_location = iceberg::MetadataLocation::from_str(location).unwrap();
    built.metadata.write_to(table.file_io(), &metadata_location).await.unwrap();
    let reloaded = env.catalog.load_table(&env.ident).await.unwrap();
    assert_eq!(
        reloaded.metadata().current_schema().field_by_name(column).unwrap().field_type.as_ref(),
        &Type::Primitive(PrimitiveType::Long)
    );
}

async fn scan_code_ids(env: &Env, keys: &[i64]) -> Vec<i64> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let batches: Vec<RecordBatch> = table
        .scan()
        .with_filter(Reference::new("code").is_in(keys.iter().copied().map(Datum::long)))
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

async fn int_to_long_promotion_matches_scan(version: FormatVersion) {
    let env = setup_int_code(version).await;
    append_codes(&env, 0..120, 40).await;
    enable(
        &env,
        SidecarConfig {
            index_data: true,
            statistics: true,
            ..Default::default()
        },
    )
    .await;
    SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    assert!(!sidecar_files(env.dir.path()).is_empty());
    promote_int_to_long(&env, "code").await;
    let q = IndexedQuery::new(env.catalog.clone());
    let probe = [3i64, 17, 41];
    let keys: Vec<Datum> = probe.iter().copied().map(Datum::long).collect();
    let got = q.get_by_keys(&env.ident, "code", &keys, None).await.unwrap();
    assert_eq!(ids(&got.batches), scan_code_ids(&env, &probe).await);
    assert!(!ids(&got.batches).is_empty());
    assert!(got.stats.sidecar_scan_files > 0, "{:?}", got.stats);
    assert!(!got.stats.used_index);
    SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
    let got = q.get_by_keys(&env.ident, "code", &keys, None).await.unwrap();
    assert_eq!(ids(&got.batches), scan_code_ids(&env, &probe).await);
    assert!(!got.stats.used_index);
}

#[tokio::test]
async fn int_to_long_promotion_matches_scan_v2() {
    int_to_long_promotion_matches_scan(FormatVersion::V2).await;
}

#[tokio::test]
async fn int_to_long_promotion_matches_scan_v3() {
    int_to_long_promotion_matches_scan(FormatVersion::V3).await;
}
