//! Integration tests verifying Parquet page and row group properties across base and index tables.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use bytes::Bytes;
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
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
use iceberg_index_ext::arrow_util::writer_properties_for_table;
use iceberg_index_ext::commit::CatalogSwapCommitter;
use iceberg_index_ext::mutate::RowFilter;
use iceberg_index_ext::{
    CreateIndexOptions, DataCompactionOptions, IndexManager, IndexedQuery, Maintenance, ParquetWriterConfig, RowMutator, Selection, WriteMode,
};
use parquet::basic::Compression;
#[allow(deprecated)]
use parquet::file::page_index::index_reader::read_offset_indexes;
use parquet::file::reader::{FileReader, SerializedFileReader};

struct Env {
    _dir: tempfile::TempDir,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

async fn setup_with_properties(version: FormatVersion, properties: HashMap<String, String>) -> Env {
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
    let creation = TableCreation::builder()
        .name("orders".into())
        .schema(schema)
        .format_version(version)
        .properties(properties)
        .build();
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

fn batch_of(ids: &[i64], schema: &Arc<Schema>) -> RecordBatch {
    let arrow = Arc::new(schema_to_arrow_schema(schema).unwrap());
    RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef,
            Arc::new(StringArray::from(ids.iter().map(|i| format!("user{i}@example.com")).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(ids.iter().map(|i| i * 10).collect::<Vec<_>>())),
        ],
    )
    .unwrap()
}

fn id_filter(pred: impl Fn(i64) -> bool + Send + Sync + 'static) -> RowFilter {
    Arc::new(move |b: &RecordBatch| {
        let col = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        Ok(BooleanArray::from_iter((0..b.num_rows()).map(|i| Some(pred(col.value(i))))))
    })
}

async fn append_base_rows(env: &Env, ids: &[i64]) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(writer_properties_for_table(&table, |b| b), schema.clone()),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).unwrap(),
        DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
    );
    let mut writer = DataFileWriterBuilder::new(rolling).build(None).await.unwrap();
    let batch = batch_of(ids, &schema);
    writer.write(batch).await.unwrap();
    let files = writer.close().await.unwrap();
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

async fn set_prop(env: &Env, ident: &TableIdent, k: String, v: String) {
    let t = env.catalog.load_table(ident).await.unwrap();
    let tx = Transaction::new(&t);
    let tx = tx.update_table_properties().set(k, v).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

struct ParquetInspect {
    num_row_groups: usize,
    row_counts: Vec<usize>,
    compression: Compression,
    has_page_index: bool,
    max_page_rows: usize,
}

async fn inspect_file(table: &Table, file_path: &str) -> ParquetInspect {
    let bytes: Bytes = table.file_io().new_input(file_path).unwrap().read().await.unwrap();
    let reader = SerializedFileReader::new(bytes.clone()).unwrap();
    let meta = reader.metadata();
    let mut row_counts = Vec::new();
    let mut compression = Compression::UNCOMPRESSED;
    let mut has_page_index = true;
    let mut max_page_rows = 0;

    for rg in meta.row_groups() {
        row_counts.push(rg.num_rows() as usize);
        let chunks = rg.columns();
        if !chunks.is_empty() {
            compression = chunks[0].compression();
            for chunk in chunks {
                if chunk.offset_index_offset().is_none() || chunk.column_index_offset().is_none() {
                    has_page_index = false;
                }
            }
        }
        #[allow(deprecated)]
        if let Ok(Some(offset_indices)) = read_offset_indexes(&bytes, chunks) {
            for idx in offset_indices {
                let locs = idx.page_locations();
                if locs.len() > 1 {
                    for i in 0..locs.len() - 1 {
                        let rows = (locs[i + 1].first_row_index - locs[i].first_row_index) as usize;
                        max_page_rows = max_page_rows.max(rows);
                    }
                } else if locs.len() == 1 {
                    max_page_rows = max_page_rows.max(rg.num_rows() as usize);
                }
            }
        }
    }

    ParquetInspect {
        num_row_groups: meta.num_row_groups(),
        row_counts,
        compression,
        has_page_index,
        max_page_rows,
    }
}

async fn live_data_file_paths(table: &Table) -> Vec<String> {
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut paths: Vec<_> = tasks.iter().map(|t| t.data_file_path().to_string()).collect();
    paths.sort();
    paths.dedup();
    paths
}

#[tokio::test]
async fn base_table_properties_honored_on_write_and_compaction_v2() {
    base_table_properties_honored_on_write_and_compaction(FormatVersion::V2).await;
}

#[tokio::test]
async fn base_table_properties_honored_on_write_and_compaction_v3() {
    base_table_properties_honored_on_write_and_compaction(FormatVersion::V3).await;
}

async fn base_table_properties_honored_on_write_and_compaction(version: FormatVersion) {
    let mut props = HashMap::new();
    props.insert("write.parquet.row-group-row-limit".to_string(), "50".to_string());
    props.insert("write.parquet.page-row-limit".to_string(), "20".to_string());
    props.insert("write.parquet.compression-codec".to_string(), "snappy".to_string());

    let env = setup_with_properties(version, props).await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();

    // Ingest 150 rows in a single batch
    let ids: Vec<i64> = (0..150).collect();
    let batch = batch_of(&ids, &schema);
    let m = mutator(&env);
    m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let files = live_data_file_paths(&table).await;
    assert_eq!(files.len(), 1);

    let inspect = inspect_file(&table, &files[0]).await;
    assert_eq!(inspect.compression, Compression::SNAPPY);
    assert!(inspect.has_page_index, "page statistics (offset/column index) must be written");
    // With 150 rows and limit of 50 per row group, should produce 3 row groups of 50
    assert_eq!(inspect.num_row_groups, 3);
    for count in &inspect.row_counts {
        assert!(*count <= 50, "row group row count {count} exceeds limit 50");
    }
    assert!(inspect.max_page_rows <= 20, "page row limit 20 exceeded: {}", inspect.max_page_rows);

    // Now delete some rows so compaction has work to do
    m.delete(&env.ident, Selection::All, Some(id_filter(|id| id == 10 || id == 60 || id == 110)))
        .await
        .unwrap();

    // Run base table compaction
    let maint = Maintenance::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())));
    let comp = maint.compact_data_files(&env.ident, DataCompactionOptions::default()).await.unwrap();
    assert_eq!(comp.files_removed, 1);
    assert_eq!(comp.files_added, 1);

    // Verify compacted file also preserved properties
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let new_files = live_data_file_paths(&table).await;
    assert_eq!(new_files.len(), 1);

    let inspect_compacted = inspect_file(&table, &new_files[0]).await;
    assert_eq!(inspect_compacted.compression, Compression::SNAPPY);
    assert!(inspect_compacted.has_page_index, "compacted data file must have page index");
    for count in &inspect_compacted.row_counts {
        assert!(*count <= 50, "compacted row group row count {count} exceeds limit 50");
    }
    assert!(inspect_compacted.max_page_rows <= 20, "compacted page row limit 20 exceeded");
}

#[tokio::test]
async fn index_table_properties_honored_across_create_refresh_rebuild_compaction_v2() {
    index_table_properties_honored_across_create_refresh_rebuild_compaction(FormatVersion::V2).await;
}

#[tokio::test]
async fn index_table_properties_honored_across_create_refresh_rebuild_compaction_v3() {
    index_table_properties_honored_across_create_refresh_rebuild_compaction(FormatVersion::V3).await;
}

async fn index_table_properties_honored_across_create_refresh_rebuild_compaction(version: FormatVersion) {
    let mut base_props = HashMap::new();
    base_props.insert("write.parquet.compression-codec".to_string(), "snappy".to_string());
    let env = setup_with_properties(version, base_props).await;

    let mgr = IndexManager::new(env.catalog.clone());
    let opts = CreateIndexOptions {
        buckets: 2,
        page_size_bytes: Some(32768),
        page_row_limit: Some(15),
        row_group_size_bytes: Some(1048576),
        row_group_row_limit: Some(40),
        ..Default::default()
    };
    let def = mgr.create_index(&env.ident, "idx_email", "email", opts).await.unwrap();

    // 1. Verify index table metadata properties in catalog
    let idx_ident = def.index_ident().unwrap();
    let idx_table = env.catalog.load_table(&idx_ident).await.unwrap();
    let p = idx_table.metadata().properties();
    assert_eq!(p.get("write.parquet.page-size-bytes").map(|s| s.as_str()), Some("32768"));
    assert_eq!(p.get("write.parquet.page-row-limit").map(|s| s.as_str()), Some("15"));
    assert_eq!(p.get("write.parquet.row-group-size-bytes").map(|s| s.as_str()), Some("1048576"));
    assert_eq!(p.get("write.parquet.row-group-row-limit").map(|s| s.as_str()), Some("40"));
    assert_eq!(p.get("write.parquet.compression-codec").map(|s| s.as_str()), Some("snappy"));

    // 2. Ingest rows and verify index files created during ingest
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let ids: Vec<i64> = (0..160).collect();
    let m = mutator(&env);
    m.write_rows(&env.ident, WriteMode::Append, None, vec![batch_of(&ids, &schema)]).await.unwrap();

    let idx_table = env.catalog.load_table(&idx_ident).await.unwrap();
    let idx_files = live_data_file_paths(&idx_table).await;
    assert!(!idx_files.is_empty());
    for f in &idx_files {
        let inspect = inspect_file(&idx_table, f).await;
        assert_eq!(inspect.compression, Compression::SNAPPY);
        assert!(inspect.has_page_index);
        for count in &inspect.row_counts {
            assert!(*count <= 40, "index row group count {count} exceeds limit 40");
        }
        assert!(inspect.max_page_rows <= 15, "index page row limit 15 exceeded: {}", inspect.max_page_rows);
    }

    // 3. Oracle lookup check
    let query = IndexedQuery::new(env.catalog.clone());
    let keys = [Datum::string("user10@example.com"), Datum::string("user50@example.com")];
    let hits = query.get_by_keys(&env.ident, "email", &keys, None).await.unwrap();
    assert!(hits.stats.used_index);
    assert_eq!(hits.batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);

    // 4. Test incremental refresh honors persisted properties
    // Append rows directly to base table without updating index
    let more_ids: Vec<i64> = (160..240).collect();
    append_base_rows(&env, &more_ids).await;

    let outcome = mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    assert!(matches!(outcome, iceberg_index_ext::RefreshOutcome::Incremental { .. }));

    let idx_table = env.catalog.load_table(&idx_ident).await.unwrap();
    let refreshed_files = live_data_file_paths(&idx_table).await;
    for f in &refreshed_files {
        let inspect = inspect_file(&idx_table, f).await;
        assert_eq!(inspect.compression, Compression::SNAPPY);
        assert!(inspect.has_page_index);
        for count in &inspect.row_counts {
            assert!(*count <= 40, "refreshed row group count {count} exceeds limit 40");
        }
    }

    // 5. Test rebuild preserves properties into generation g2
    // Force a rebuild by making synced_snapshot_id a non-existent snapshot
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let mut def = iceberg_index_ext::registry::get_index(base.metadata(), "idx_email").unwrap().unwrap();
    def.synced_snapshot_id = Some(999999);
    set_prop(&env, &env.ident, def.property_key(), def.to_property_value().unwrap()).await;

    let rebuild_outcome = mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    assert!(matches!(rebuild_outcome, iceberg_index_ext::RefreshOutcome::Rebuilt { .. }));

    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def_g2 = iceberg_index_ext::registry::get_index(base.metadata(), "idx_email").unwrap().unwrap();
    assert_eq!(def_g2.generation, 1);
    let idx_ident_g2 = def_g2.index_ident().unwrap();
    let idx_table_g2 = env.catalog.load_table(&idx_ident_g2).await.unwrap();
    let p2 = idx_table_g2.metadata().properties();
    assert_eq!(p2.get("write.parquet.page-size-bytes").map(|s| s.as_str()), Some("32768"));
    assert_eq!(p2.get("write.parquet.page-row-limit").map(|s| s.as_str()), Some("15"));
    assert_eq!(p2.get("write.parquet.row-group-size-bytes").map(|s| s.as_str()), Some("1048576"));
    assert_eq!(p2.get("write.parquet.row-group-row-limit").map(|s| s.as_str()), Some("40"));
    assert_eq!(p2.get("write.parquet.compression-codec").map(|s| s.as_str()), Some("snappy"));

    let g2_files = live_data_file_paths(&idx_table_g2).await;
    for f in &g2_files {
        let inspect = inspect_file(&idx_table_g2, f).await;
        assert_eq!(inspect.compression, Compression::SNAPPY);
        assert!(inspect.has_page_index);
        for count in &inspect.row_counts {
            assert!(*count <= 40, "rebuilt g2 row group count {count} exceeds limit 40");
        }
    }

    // 6. Test index compaction honors persisted properties
    let maint = Maintenance::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())));
    let _comp = maint.compact_index(&env.ident, "idx_email").await.unwrap();
    let idx_table_compacted = env.catalog.load_table(&idx_ident_g2).await.unwrap();
    let compacted_files = live_data_file_paths(&idx_table_compacted).await;
    for f in &compacted_files {
        let inspect = inspect_file(&idx_table_compacted, f).await;
        assert_eq!(inspect.compression, Compression::SNAPPY);
        assert!(inspect.has_page_index);
        for count in &inspect.row_counts {
            assert!(*count <= 40, "compacted index row group count {count} exceeds limit 40");
        }
    }
}

#[tokio::test]
async fn base_table_parquet_writer_config_fallback_and_enforce_v2() {
    base_table_parquet_writer_config_fallback_and_enforce(FormatVersion::V2).await;
}

#[tokio::test]
async fn base_table_parquet_writer_config_fallback_and_enforce_v3() {
    base_table_parquet_writer_config_fallback_and_enforce(FormatVersion::V3).await;
}

async fn base_table_parquet_writer_config_fallback_and_enforce(version: FormatVersion) {
    // Create base table with NO explicit properties
    let env = setup_with_properties(version, HashMap::new()).await;

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();

    // 1. Fallback mode: table has no properties, mutator has ParquetWriterConfig
    let cfg = ParquetWriterConfig::point_lookup_preset()
        .with_row_group_row_limit(40)
        .with_page_row_limit(15)
        .with_compression("snappy", None);

    let m = RowMutator::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone()))).with_parquet_config(env.ident.clone(), cfg);

    let ids1: Vec<i64> = (0..150).collect();
    let batch = batch_of(&ids1, &schema);
    m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let files = live_data_file_paths(&table).await;
    assert_eq!(files.len(), 1);

    let inspect = inspect_file(&table, &files[0]).await;
    assert_eq!(inspect.compression, Compression::SNAPPY);
    assert!(inspect.has_page_index);
    assert_eq!(inspect.num_row_groups, 4); // 150 rows / 40 = 4 row groups
    assert!(inspect.max_page_rows <= 15);

    // 2. Enforce mode: table metadata has zstd, but mutator config enforces snappy
    set_prop(&env, &env.ident, "write.parquet.compression-codec".to_string(), "zstd".to_string()).await;
    let enforce_cfg = ParquetWriterConfig::new().with_compression("snappy", None).with_enforce(true);

    let m_enforce =
        RowMutator::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone()))).with_parquet_config(env.ident.clone(), enforce_cfg);

    let ids2: Vec<i64> = (150..200).collect();
    let batch2 = batch_of(&ids2, &schema);
    m_enforce.write_rows(&env.ident, WriteMode::Append, None, vec![batch2]).await.unwrap();

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let files = live_data_file_paths(&table).await;
    let newest = files.iter().find(|p| *p != &files[0]).unwrap();
    let inspect_enforce = inspect_file(&table, newest).await;
    assert_eq!(inspect_enforce.compression, Compression::SNAPPY, "enforce=true must override table property");

    // 3. Non-enforce mode: table metadata has zstd, mutator config has snappy with enforce: false
    let fallback_cfg = ParquetWriterConfig::new().with_compression("snappy", None).with_enforce(false);

    let m_fallback =
        RowMutator::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone()))).with_parquet_config(env.ident.clone(), fallback_cfg);

    let ids3: Vec<i64> = (200..250).collect();
    let batch3 = batch_of(&ids3, &schema);
    m_fallback.write_rows(&env.ident, WriteMode::Append, None, vec![batch3]).await.unwrap();

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let all_files = live_data_file_paths(&table).await;
    let newest3 = all_files.iter().find(|p| *p != &files[0] && *p != newest).unwrap();
    let inspect_fallback = inspect_file(&table, newest3).await;
    assert_eq!(
        inspect_fallback.compression,
        Compression::ZSTD(Default::default()),
        "enforce=false must yield to table property"
    );
}
