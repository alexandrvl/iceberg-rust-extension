//! Phase 4: data/index compaction with pointer remap, snapshot expiry.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::Reference;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataFileFormat, Datum, FormatVersion, Literal, NestedField, PrimitiveLiteral, PrimitiveType, Schema, Type};
use iceberg::spec::{Transform, UnboundPartitionSpec};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_index_ext::commit::{CatalogSwapCommitter, TableChange, TableCommitter};
use iceberg_index_ext::mutate::{RowFilter, UpdateFn};
use iceberg_index_ext::{
    CreateIndexOptions, DataCompactionOptions, ExpireOptions, FlightWindow, IndexManager, IndexedQuery, Maintenance, ManifestRewrite, OptimizeAction,
    OptimizePolicy, PartitionStrategy, RefreshOutcome, RowMutator, Selection, WriteMode, decide, inspect_table,
};
use parquet::basic::Compression;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties};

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

async fn append_labeled(env: &Env, rows: &[(i64, &str)]) -> Table {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let props = WriterProperties::builder().set_max_row_group_row_count(Some(64)).build();
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(props, schema.clone()),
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
    tx.commit(env.catalog.as_ref()).await.unwrap()
}

fn emails_in_bucket(buckets: u32, bucket: i32, n: usize) -> Vec<String> {
    let function = iceberg::transform::create_transform_function(&Transform::Bucket(buckets)).unwrap();
    let mut out = Vec::new();
    let mut i = 0i64;
    while out.len() < n {
        let email = format!("bucket{bucket}-{i}@example.com");
        let datum = function.transform_literal(&Datum::string(&email)).unwrap().unwrap();
        let PrimitiveLiteral::Int(got) = datum.literal() else {
            panic!("bucket transform");
        };
        if *got == bucket {
            out.push(email);
        }
        i += 1;
        assert!(i < 100_000, "ran out of emails for bucket {bucket}");
    }
    out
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
    // Position deletes and DVs are file-scoped, so the 3-row file written by the
    // UPDATE is not a delete target and is left in place.
    assert_eq!(c.files_removed, 3, "{c:?}");
    assert_eq!(c.rows, 2697, "{c:?}");
    assert_eq!(c.index_entries, c.rows, "{c:?}");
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

    // The dead sweep purges stale pointers. The file-count fold would leave thin buckets.
    let ic = mx.compact_index_dead(&env.ident, "idx_email").await.unwrap();
    assert!(ic.committed, "{ic:?}");
    assert_eq!(ic.entries_after, 2700, "{ic:?}");
    assert_eq!(index_rows(&env).await, 2700);
    let (_, stats) = lookup_rows(&env, &["user8@example.com"]).await;
    assert_eq!(stats.stale_pointers, 0, "{stats:?}");
    check_all(&env).await;

    // Second dead sweep: nothing to do.
    let ic = mx.compact_index_dead(&env.ident, "idx_email").await.unwrap();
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
    let ic = maint(&env).compact_index_dead(&env.ident, "idx_email").await.unwrap();
    assert_eq!(ic.entries_before - ic.entries_after, 100, "{ic:?}");
    assert_eq!(index_rows(&env).await, 900);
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
    close_snapshot(&env).await;
    create_idx(&env).await;
    let c = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                rewrite_files_with_deletes: true,
                small_file_bytes: Some(1 << 30),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!((c.files_removed, c.files_added), (4, 1), "{c:?}");
    assert_eq!(scan_rows(&env, None).await.len(), 400);
    check_all(&env).await;
}

/// Several data files, then a merge-on-read that deletes row 0 of a file and appends a
/// replacement at position 0 of a new file. Small-file compaction must keep that row.
async fn mor_replacement_survives_small_file_compaction(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..20, 5).await;
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_id",
            "id",
            CreateIndexOptions {
                buckets: 4,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batch = id_batch(
        &env,
        &[
            (0, "replaced0@example.com", 1_000),
            (5, "replaced5@example.com", 5_000),
            (100, "new@example.com", 7),
        ],
    )
    .await;
    mutator(&env)
        .write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch])
        .await
        .unwrap();

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let referenced: Vec<_> = tasks
        .iter()
        .flat_map(|t| t.deletes().iter())
        .filter(|d| d.file_type == iceberg::spec::DataContentType::PositionDeletes)
        .map(|d| d.referenced_data_file.clone())
        .collect();
    if version == FormatVersion::V2 {
        assert!(!referenced.is_empty(), "expected position deletes");
        assert!(
            referenced.iter().all(|r| r.is_some()),
            "position deletes must name one data file: {referenced:?}"
        );
    }

    let before = scan_rows(&env, None).await;
    assert!(before.contains(&(0, 1_000)), "{before:?}");
    assert!(before.contains(&(5, 5_000)), "{before:?}");
    assert!(before.contains(&(100, 7)), "{before:?}");
    assert!(!before.contains(&(0, 0)), "deleted predecessor still visible: {before:?}");

    let c = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                rewrite_files_with_deletes: true,
                small_file_bytes: Some(1 << 30),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(c.files_removed > 1, "compaction did not rewrite the replacement file: {c:?}");
    assert_eq!(scan_rows(&env, None).await, before);
}

async fn id_batch(env: &Env, rows_in: &[(i64, &str, i64)]) -> RecordBatch {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
    RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(rows_in.iter().map(|r| r.0).collect::<Vec<_>>())) as ArrayRef,
            Arc::new(StringArray::from(rows_in.iter().map(|r| Some(r.1)).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows_in.iter().map(|r| r.2).collect::<Vec<_>>())),
        ],
    )
    .unwrap()
}

/// Ingest-shaped files (no page index, several rows per file) then many merge-on-read
/// batches that rewrite several keys in one file, interleaved with partial compaction.
/// Every replaced id must keep its latest amount; neighbors must keep theirs.
async fn repeated_mor_keeps_neighbors(version: FormatVersion) {
    let env = setup(version).await;
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_id",
            "id",
            CreateIndexOptions {
                buckets: 4,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    // Same writer path as ingest: no page index, one row group per file, index entries
    // assigned from a full read of each new file. Batch sizes vary the way the load test does.
    let m = mutator(&env);
    let mut expect: std::collections::BTreeMap<i64, i64> = std::collections::BTreeMap::new();
    let mut next = 0i64;
    for size in [1usize, 3, 17, 64, 200, 7, 40, 128, 5, 90] {
        let rows_in: Vec<(i64, &str, i64)> = (0..size)
            .map(|slot| {
                let id = next + slot as i64;
                (id, "user@example.com", id * 10)
            })
            .collect();
        next += size as i64;
        for (id, _, amount) in &rows_in {
            expect.insert(*id, *amount);
        }
        let batch = id_batch(&env, &rows_in).await;
        m.write_rows(&env.ident, WriteMode::Append, Some("id"), vec![batch]).await.unwrap();
    }
    let n = next;
    for round in 0..8 {
        let mut rows_in = Vec::new();
        let base = (round * 30) % n;
        for slot in 0..15 {
            let id = (base + slot) % n;
            let amount = 50_000 + round * 100 + slot;
            rows_in.push((id, "replaced@example.com", amount));
            expect.insert(id, amount);
        }
        // A brand-new key in the same commit, like a successor beside the deactivated rows.
        let id = n + round;
        let amount = 80_000 + round;
        rows_in.push((id, "new@example.com", amount));
        expect.insert(id, amount);
        let batch = id_batch(&env, &rows_in).await;
        m.write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch]).await.unwrap();
        if round % 2 == 0 {
            maint(&env)
                .compact_data_files(
                    &env.ident,
                    DataCompactionOptions {
                        rewrite_files_with_deletes: true,
                        small_file_bytes: Some(1 << 30),
                        max_files: Some(8),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            maint(&env)
                .expire_snapshots(
                    &env.ident,
                    ExpireOptions {
                        older_than_ms: Some(0),
                        retain_last: Some(2),
                    },
                )
                .await
                .unwrap();
        }
        let got = scan_rows(&env, None).await;
        let mut exp: Vec<(i64, i64)> = expect.iter().map(|(id, amount)| (*id, *amount)).collect();
        exp.sort();
        assert_eq!(got, exp, "round {round}");
    }
}

#[tokio::test]
async fn repeated_mor_keeps_neighbors_v2() {
    repeated_mor_keeps_neighbors(FormatVersion::V2).await;
}

#[tokio::test]
async fn repeated_mor_keeps_neighbors_v3() {
    repeated_mor_keeps_neighbors(FormatVersion::V3).await;
}

#[tokio::test]
async fn mor_replacement_survives_small_file_compaction_v2() {
    mor_replacement_survives_small_file_compaction(FormatVersion::V2).await;
}

#[tokio::test]
async fn mor_replacement_survives_small_file_compaction_v3() {
    mor_replacement_survives_small_file_compaction(FormatVersion::V3).await;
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
    assert!(
        o.refreshed
            .iter()
            .any(|(name, outcome)| name == "idx_email" && !matches!(outcome, RefreshOutcome::UpToDate)),
        "expire refreshes the lagging index first: {o:?}"
    );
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

#[tokio::test]
async fn orphan_files_are_removed_with_opendal_lister() {
    use iceberg_index_ext::{OpendalFileLister, OrphanOptions};
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..1000, 500).await;
    create_idx(&env).await;

    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let location = base.metadata().location().to_string();

    let op = opendal::Operator::new(opendal::services::Fs::default().root("/")).unwrap();
    let lister = OpendalFileLister::new(op, "file");

    let junk = format!("{location}/data/junk_opendal_orphan.parquet");
    let out = base.file_io().new_output(&junk).unwrap();
    out.write(bytes::Bytes::from_static(b"junk-opendal")).await.unwrap();
    assert!(base.file_io().exists(&junk).await.unwrap());

    let future = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64 + 60_000;

    let dry = OrphanOptions {
        older_than_ms: future,
        dry_run: true,
    };
    let o = maint(&env).remove_orphan_files(&env.ident, &lister, dry).await.unwrap();
    assert!(o.orphans.iter().any(|p| p.ends_with("junk_opendal_orphan.parquet")), "{o:?}");
    assert!(base.file_io().exists(&junk).await.unwrap());

    let opts = OrphanOptions {
        older_than_ms: future,
        dry_run: false,
    };
    let outcome = maint(&env).remove_orphan_files(&env.ident, &lister, opts).await.unwrap();
    assert!(outcome.orphans.iter().any(|p| p.ends_with("junk_opendal_orphan.parquet")), "{outcome:?}");
    assert!(!base.file_io().exists(&junk).await.unwrap());

    check_all(&env).await;
}

async fn index_paths_by_bucket(env: &Env) -> BTreeMap<i32, BTreeSet<String>> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::registry::get_index(table.metadata(), "idx_email").unwrap().unwrap();
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let tasks: Vec<iceberg::scan::FileScanTask> = idx.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut counts: BTreeMap<i32, BTreeSet<String>> = BTreeMap::new();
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
        counts.entry(id).or_default().insert(task.data_file_path().to_string());
    }
    counts
}

async fn set_prop(env: &Env, ident: &TableIdent, k: String, v: String) {
    let t = env.catalog.load_table(ident).await.unwrap();
    let tx = Transaction::new(&t);
    let tx = tx.update_table_properties().set(k, v).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

/// Commit a snapshot that adds no surviving data file, so earlier files are no longer
/// "added by the current snapshot". A property update does not create a snapshot.
async fn close_snapshot(env: &Env) {
    let before = file_sizes(env).await;
    append(env, 900_000..900_001, 1).await;
    let added: Vec<String> = file_sizes(env).await.into_keys().filter(|path| !before.contains_key(path)).collect();
    assert_eq!(added.len(), 1, "close_snapshot marker file: {added:?}");
    mutator(env)
        .delete(&env.ident, Selection::All, Some(id_filter(|id| id == 900_000)))
        .await
        .unwrap();
    let removed = maint(env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                rewrite_files_with_deletes: false,
                small_file_bytes: None,
                force_paths: added,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!((removed.files_removed, removed.files_added), (1, 0), "marker file must not remain: {removed:?}");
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
    let before = index_paths_by_bucket(&env).await;
    assert!(before.values().any(|p| p.len() > 8), "files per bucket before = {before:?}");
    let rows_before = index_rows(&env).await;
    let fat = before.values().filter(|p| p.len() > 8).count();
    let thin_files: usize = before.values().filter(|p| p.len() <= 8).map(|p| p.len()).sum();

    let ic = maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(ic.committed, "{ic:?}");
    assert_eq!(ic.entries_after, ic.entries_before, "{ic:?}");
    assert_eq!(ic.buckets_rewritten, fat, "{ic:?}");
    assert_eq!(ic.files_kept, thin_files, "{ic:?}");
    assert!(ic.files_after < ic.files_before, "{ic:?}");
    let after = index_paths_by_bucket(&env).await;
    for (id, paths) in &before {
        if paths.len() > 8 {
            assert_eq!(after.get(id).map(|p| p.len()).unwrap_or(0), 1, "bucket {id}");
        } else {
            assert_eq!(after.get(id), Some(paths), "bucket {id}");
        }
    }
    assert_eq!(index_rows(&env).await, rows_before);
    check_all(&env).await;

    let again = maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(!again.committed, "{again:?}");
    assert_eq!(index_paths_by_bucket(&env).await, after);
}

async fn data_files(env: &Env) -> usize {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut paths = std::collections::HashSet::new();
    for t in tasks {
        paths.insert(t.data_file_path().to_string());
    }
    paths.len()
}

async fn compact_data_files_respects_max_files(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..3000, 1000).await;
    create_idx(&env).await;
    mutator(&env)
        .delete(&env.ident, Selection::All, Some(id_filter(|id| id % 10 == 7)))
        .await
        .unwrap();
    assert_eq!(data_files(&env).await, 3);
    assert!(delete_files(&env).await > 0);
    let before = scan_rows(&env, None).await;
    let c = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                max_files: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(c.files_removed, 1, "{c:?}");
    assert_eq!(c.files_added, 1, "{c:?}");
    assert_eq!(data_files(&env).await, 3);
    assert!(delete_files(&env).await > 0, "shared or remaining deletes must stay");
    assert_eq!(scan_rows(&env, None).await, before);
    check_all(&env).await;
}

#[tokio::test]
async fn compact_data_files_respects_max_files_v2() {
    compact_data_files_respects_max_files(FormatVersion::V2).await;
}

#[tokio::test]
async fn compact_data_files_respects_max_files_v3() {
    compact_data_files_respects_max_files(FormatVersion::V3).await;
}

async fn files_with_deletes(env: &Env) -> usize {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    tasks.iter().filter(|t| !t.deletes().is_empty()).count()
}

async fn compact_data_files_does_not_starve_pure_small_files(version: FormatVersion) {
    let env = setup(version).await;
    // 4 files with deletes
    append(&env, 0..4000, 1000).await;
    create_idx(&env).await;
    mutator(&env)
        .delete(&env.ident, Selection::All, Some(id_filter(|id| id % 10 == 7)))
        .await
        .unwrap();
    // 4 pure small files without deletes
    append(&env, 4000..8000, 1000).await;
    close_snapshot(&env).await;

    assert_eq!(data_files(&env).await, 8);
    assert_eq!(files_with_deletes(&env).await, 4);

    let before = scan_rows(&env, None).await;

    // With max_files = 4 and DeletesDesc, 50% (2) are files with deletes,
    // and 50% (2) are pure small files, instead of taking 4 files with deletes.
    let c = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                max_files: Some(4),
                small_file_bytes: Some(1 << 30),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    assert_eq!(c.files_removed, 4, "{c:?}");
    assert_eq!(c.files_added, 1, "{c:?}");
    // 8 - 4 + 1 = 5 data files remaining
    assert_eq!(data_files(&env).await, 5);
    // Exactly 2 of the 4 files with deletes remain (proving 2 were compacted, not all 4)
    assert_eq!(files_with_deletes(&env).await, 2);

    assert_eq!(scan_rows(&env, None).await, before);
    check_all(&env).await;

    // Second pass compacts the remaining 2 files with deletes + remaining 2 pure small files
    let c2 = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                max_files: Some(4),
                small_file_bytes: Some(1 << 30),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    assert_eq!(c2.files_removed, 4, "{c2:?}");
    assert_eq!(c2.files_added, 1, "{c2:?}");
    assert_eq!(files_with_deletes(&env).await, 0);
    assert_eq!(scan_rows(&env, None).await, before);
    check_all(&env).await;
}

#[tokio::test]
async fn compact_data_files_does_not_starve_pure_small_files_v2() {
    compact_data_files_does_not_starve_pure_small_files(FormatVersion::V2).await;
}

#[tokio::test]
async fn compact_data_files_does_not_starve_pure_small_files_v3() {
    compact_data_files_does_not_starve_pure_small_files(FormatVersion::V3).await;
}

async fn compact_data_files_writes_offset_index(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..400, 100).await;
    close_snapshot(&env).await;
    create_idx(&env).await;
    let c = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                rewrite_files_with_deletes: false,
                small_file_bytes: Some(1 << 30),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!((c.files_removed, c.files_added), (4, 1), "{c:?}");
    let (got, stats) = lookup_rows(&env, &["user8@example.com"]).await;
    assert_eq!(got, scan_rows(&env, Some(&["user8@example.com"])).await);
    assert!(!stats.layout_scan, "{stats:?}");
    assert!(stats.used_index, "{stats:?}");
    check_all(&env).await;
}

#[tokio::test]
async fn compact_data_files_writes_offset_index_v2() {
    compact_data_files_writes_offset_index(FormatVersion::V2).await;
}

#[tokio::test]
async fn compact_data_files_writes_offset_index_v3() {
    compact_data_files_writes_offset_index(FormatVersion::V3).await;
}

async fn append_no_page_index(env: &Env, ids: std::ops::Range<i64>) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::None)
        .set_offset_index_disabled(true)
        .set_max_row_group_row_count(Some(ids.end.saturating_sub(ids.start).max(1) as usize))
        .build();
    let ids: Vec<i64> = ids.collect();
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(props, schema.clone()),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).unwrap(),
        DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
    );
    let mut w = DataFileWriterBuilder::new(rolling).build(None).await.unwrap();
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(ids.clone())) as ArrayRef,
            Arc::new(StringArray::from(ids.iter().map(|i| email(*i)).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(ids.iter().map(|i| i * 10).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    w.write(batch).await.unwrap();
    let files = w.close().await.unwrap();
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

async fn layout_scan_rewrite_restores_point_read(version: FormatVersion) {
    let env = setup(version).await;
    append_no_page_index(&env, 0..2000).await;
    create_idx(&env).await;
    let (_, stats) = lookup_rows(&env, &["user8@example.com"]).await;
    assert!(stats.layout_scan, "expected layout_scan on a single file with no offset index: {stats:?}");
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let health = inspect_table(&table, None).await.unwrap();
    assert!(health.dominant_share_high(), "{health:?}");
    assert!(!health.dominant_has_offset_index, "{health:?}");
    let action = decide(&health, &OptimizePolicy::default(), &iceberg_index_ext::FlightWindow::default());
    let iceberg_index_ext::OptimizeAction::CompactData(opts) = action else {
        panic!("expected layout rewrite, got {action:?}");
    };
    assert_eq!(opts.max_files, Some(1));
    maint(&env).compact_data_files(&env.ident, opts).await.unwrap();
    let (got, stats) = lookup_rows(&env, &["user8@example.com"]).await;
    assert_eq!(got, scan_rows(&env, Some(&["user8@example.com"])).await);
    assert!(!stats.layout_scan, "{stats:?}");
    assert!(stats.used_index, "{stats:?}");
    check_all(&env).await;
}

#[tokio::test]
async fn layout_scan_rewrite_restores_point_read_v2() {
    layout_scan_rewrite_restores_point_read(FormatVersion::V2).await;
}

#[tokio::test]
async fn layout_scan_rewrite_restores_point_read_v3() {
    layout_scan_rewrite_restores_point_read(FormatVersion::V3).await;
}

#[tokio::test]
async fn open_partition_is_the_greatest_source_bound() {
    let env = setup_partitioned(FormatVersion::V2).await;
    append_row(&env, 1, "a@example.com").await;
    append_row(&env, 2, "m@example.com").await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let health = inspect_table(&table, None).await.unwrap();
    let open = health.open_partition.expect("partitioned table has an open partition");
    assert!(open.contains("m@example.com"), "{open}");
    assert!(!open.contains("a@example.com"), "{open}");
}

async fn setup_partitioned(version: FormatVersion) -> Env {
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
    let spec = UnboundPartitionSpec::builder()
        .with_spec_id(0)
        .add_partition_field(2, "email", Transform::Identity)
        .unwrap()
        .build();
    let creation = TableCreation::builder()
        .name("orders".into())
        .schema(schema)
        .partition_spec(spec)
        .format_version(version)
        .build();
    catalog.create_table(&ns, creation).await.unwrap();
    Env {
        _dir: dir,
        catalog,
        ident: TableIdent::new(ns, "orders".into()),
    }
}

async fn append_row(env: &Env, id: i64, email: &str) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(StringArray::from(vec![email])),
            Arc::new(Int64Array::from(vec![id])),
        ],
    )
    .unwrap();
    mutator(env).write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
}

async fn partition_file_counts(env: &Env) -> HashMap<String, usize> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut out = HashMap::new();
    let mut seen = HashSet::new();
    for t in tasks {
        if !seen.insert(t.data_file_path().to_string()) {
            continue;
        }
        let key = t.partition().map(|s| format!("{s:?}")).unwrap_or_default();
        *out.entry(key).or_default() += 1;
    }
    out
}

async fn compact_data_files_one_partition(version: FormatVersion) {
    let env = setup_partitioned(version).await;
    for id in 0..3 {
        append_row(&env, id, "a@example.com").await;
    }
    for id in 10..12 {
        append_row(&env, id, "b@example.com").await;
    }
    create_idx(&env).await;
    mutator(&env).delete(&env.ident, Selection::All, Some(id_filter(|_| true))).await.unwrap();
    let before = partition_file_counts(&env).await;
    assert_eq!(before.len(), 2, "{before:?}");
    let a_before = *before.values().max().unwrap();
    let b_before = *before.values().min().unwrap();
    assert!(a_before > b_before, "{before:?}");
    let c = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                max_files: Some(8),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(c.files_removed, a_before, "{c:?} partitions={before:?}");
    let after = partition_file_counts(&env).await;
    assert_eq!(
        after.values().cloned().filter(|n| *n == b_before).count(),
        1,
        "untouched partition kept: {after:?}"
    );
    check_all(&env).await;
}

#[tokio::test]
async fn compact_data_files_one_partition_v2() {
    compact_data_files_one_partition(FormatVersion::V2).await;
}

#[tokio::test]
async fn compact_data_files_one_partition_v3() {
    compact_data_files_one_partition(FormatVersion::V3).await;
}

#[tokio::test]
async fn rewrite_manifests_packs_small_manifests() {
    let env = setup(FormatVersion::V2).await;
    for i in 0..32 {
        append(&env, i..i + 1, 1).await;
    }
    create_idx(&env).await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let snap = table.metadata().current_snapshot().unwrap().clone();
    let before = table.manifest_list_reader(&snap).load().await.unwrap().entries().len();
    assert!(before > iceberg_index_ext::snapshot::MANIFEST_BINPACK_MIN_MANIFESTS, "manifests={before}");
    let r: ManifestRewrite = maint(&env).rewrite_manifests(&env.ident).await.unwrap();
    assert!(r.committed, "{r:?}");
    assert!(r.manifests_after < r.manifests_before, "{r:?}");
    check_all(&env).await;
}

const FIXTURE_BUCKETS: u32 = 4;

async fn refresh_email(env: &Env, id: i64, email: &str) {
    append_labeled(env, &[(id, email)]).await;
    IndexManager::new(env.catalog.clone()).refresh_index(&env.ident, "idx_email").await.unwrap();
}

async fn file_count_fold_leaves_thin_buckets(version: FormatVersion) {
    let env = setup(version).await;
    create_idx(&env).await;
    let fat = emails_in_bucket(FIXTURE_BUCKETS, 0, 1).pop().unwrap();
    let dead = emails_in_bucket(FIXTURE_BUCKETS, 1, 1).pop().unwrap();
    let live = emails_in_bucket(FIXTURE_BUCKETS, 2, 1).pop().unwrap();
    for id in 0..9 {
        refresh_email(&env, id, &fat).await;
    }
    refresh_email(&env, 100, &dead).await;
    refresh_email(&env, 200, &live).await;
    mutator(&env).delete(&env.ident, by_email(&[&dead]), None).await.unwrap();

    let before = index_paths_by_bucket(&env).await;
    assert_eq!(before.get(&0).map(|p| p.len()), Some(9), "{before:?}");
    assert_eq!(before.get(&1).map(|p| p.len()), Some(1), "{before:?}");
    assert_eq!(before.get(&2).map(|p| p.len()), Some(1), "{before:?}");

    let ic = maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(ic.committed, "{ic:?}");
    assert_eq!(ic.buckets_rewritten, 1, "{ic:?}");
    assert_eq!(ic.files_kept, 2, "{ic:?}");
    assert_eq!(ic.entries_before, ic.entries_after, "{ic:?}");
    let after = index_paths_by_bucket(&env).await;
    assert_eq!(after.get(&0).map(|p| p.len()), Some(1), "{after:?}");
    assert!(after.get(&0).unwrap().is_disjoint(before.get(&0).unwrap()));
    assert_eq!(after.get(&1), before.get(&1));
    assert_eq!(after.get(&2), before.get(&2));

    let keys = [fat.as_str(), dead.as_str(), live.as_str()];
    let (got, _) = lookup_rows(&env, &keys).await;
    assert_eq!(got, scan_rows(&env, Some(&keys)).await);
    assert!(scan_rows(&env, Some(&[dead.as_str()])).await.is_empty());

    let again = maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(!again.committed, "{again:?}");
    assert_eq!(index_paths_by_bucket(&env).await, after);
}

#[tokio::test]
async fn file_count_fold_leaves_thin_buckets_v2() {
    file_count_fold_leaves_thin_buckets(FormatVersion::V2).await;
}

#[tokio::test]
async fn file_count_fold_leaves_thin_buckets_v3() {
    file_count_fold_leaves_thin_buckets(FormatVersion::V3).await;
}

async fn dead_sweep_rewrites_only_the_bucket_with_a_dead_pointer(version: FormatVersion) {
    let env = setup(version).await;
    create_idx(&env).await;
    let fat = emails_in_bucket(FIXTURE_BUCKETS, 0, 1).pop().unwrap();
    let dead = emails_in_bucket(FIXTURE_BUCKETS, 1, 1).pop().unwrap();
    let live = emails_in_bucket(FIXTURE_BUCKETS, 2, 1).pop().unwrap();
    for id in 0..9 {
        refresh_email(&env, id, &fat).await;
    }
    refresh_email(&env, 100, &dead).await;
    refresh_email(&env, 200, &live).await;
    mutator(&env).delete(&env.ident, by_email(&[&dead]), None).await.unwrap();
    maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    let before = index_paths_by_bucket(&env).await;
    let clean = before.get(&2).unwrap().clone();

    let ic = maint(&env).compact_index_dead(&env.ident, "idx_email").await.unwrap();
    assert!(ic.committed, "{ic:?}");
    assert_eq!(ic.buckets_rewritten, 1, "{ic:?}");
    let after = index_paths_by_bucket(&env).await;
    assert_ne!(after.get(&1), before.get(&1), "dead bucket should be rewritten");
    assert_eq!(after.get(&2), Some(&clean));
    assert_eq!(index_rows(&env).await, 10, "nine fat rows plus the live row");
    let keys = [fat.as_str(), dead.as_str(), live.as_str()];
    let (got, _) = lookup_rows(&env, &keys).await;
    assert_eq!(got, scan_rows(&env, Some(&keys)).await);

    let again = maint(&env).compact_index_dead(&env.ident, "idx_email").await.unwrap();
    assert!(!again.committed, "{again:?}");
}

#[tokio::test]
async fn dead_sweep_rewrites_only_the_bucket_with_a_dead_pointer_v2() {
    dead_sweep_rewrites_only_the_bucket_with_a_dead_pointer(FormatVersion::V2).await;
}

#[tokio::test]
async fn dead_sweep_rewrites_only_the_bucket_with_a_dead_pointer_v3() {
    dead_sweep_rewrites_only_the_bucket_with_a_dead_pointer(FormatVersion::V3).await;
}

async fn fold_keeps_rows_newer_than_sync(version: FormatVersion) {
    let env = setup(version).await;
    create_idx(&env).await;
    let fat = emails_in_bucket(FIXTURE_BUCKETS, 0, 1).pop().unwrap();
    let fresh = emails_in_bucket(FIXTURE_BUCKETS, 0, 2).pop().unwrap();
    for id in 0..9 {
        refresh_email(&env, id, &fat).await;
    }
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let old = iceberg_index_ext::registry::get_index(table.metadata(), "idx_email").unwrap().unwrap();
    refresh_email(&env, 50, &fresh).await;
    set_prop(&env, &env.ident, old.property_key(), old.to_property_value().unwrap()).await;
    let rows_before = index_rows(&env).await;
    assert_eq!(rows_before, 10);

    let ic = maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(ic.committed, "{ic:?}");
    assert_eq!(index_rows(&env).await, rows_before);
    let (got, stats) = lookup_rows(&env, &[&fresh]).await;
    assert_eq!(got, scan_rows(&env, Some(&[&fresh])).await);
    assert!(stats.catchup_files > 0, "{stats:?}");
}

#[tokio::test]
async fn fold_keeps_rows_newer_than_sync_v2() {
    fold_keeps_rows_newer_than_sync(FormatVersion::V2).await;
}

#[tokio::test]
async fn fold_keeps_rows_newer_than_sync_v3() {
    fold_keeps_rows_newer_than_sync(FormatVersion::V3).await;
}

async fn equality_delete(env: &Env, ids: &[i64]) {
    use iceberg::arrow::arrow_schema_to_schema;
    use iceberg::writer::base_writer::equality_delete_writer::{EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig};
    use iceberg_index_ext::snapshot::SnapshotBuilder;

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let config = EqualityDeleteWriterConfig::new(vec![1], schema.clone()).unwrap();
    let del_schema = Arc::new(arrow_schema_to_schema(config.projected_arrow_schema_ref()).unwrap());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(WriterProperties::builder().build(), del_schema),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).unwrap(),
        DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), Some("eq".into()), DataFileFormat::Parquet),
    );
    let mut w = EqualityDeleteFileWriterBuilder::new(rolling, config).build(None).await.unwrap();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("x"); ids.len()])),
            Arc::new(Int64Array::from(vec![0; ids.len()])),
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
}

async fn equality_deletes_keep_the_file_on_both_paths(version: FormatVersion) {
    let env = setup(version).await;
    create_idx(&env).await;
    let fat = emails_in_bucket(FIXTURE_BUCKETS, 0, 1).pop().unwrap();
    let thin = emails_in_bucket(FIXTURE_BUCKETS, 1, 1).pop().unwrap();
    for id in 0..9 {
        refresh_email(&env, id, &fat).await;
    }
    refresh_email(&env, 100, &thin).await;
    let rows_before = index_rows(&env).await;
    equality_delete(&env, &[0, 100]).await;
    assert_eq!(index_rows(&env).await, rows_before);

    let before = index_paths_by_bucket(&env).await;
    let ic = maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(ic.committed, "{ic:?}");
    assert_eq!(index_rows(&env).await, rows_before, "equality deletes keep fat-bucket pointers");
    let sweep = maint(&env).compact_index_dead(&env.ident, "idx_email").await.unwrap();
    assert!(!sweep.committed, "{sweep:?}");
    let after = index_paths_by_bucket(&env).await;
    assert_eq!(after.get(&1), before.get(&1));
    assert_eq!(index_rows(&env).await, rows_before);
    let keys = [fat.as_str(), thin.as_str()];
    let (got, _) = lookup_rows(&env, &keys).await;
    assert_eq!(got, scan_rows(&env, Some(&keys)).await);
}

#[tokio::test]
async fn equality_deletes_keep_the_file_on_both_paths_v2() {
    equality_deletes_keep_the_file_on_both_paths(FormatVersion::V2).await;
}

#[tokio::test]
async fn equality_deletes_keep_the_file_on_both_paths_v3() {
    equality_deletes_keep_the_file_on_both_paths(FormatVersion::V3).await;
}

#[derive(Debug)]
struct AppendIndex {
    inner: CatalogSwapCommitter,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
    email: String,
    id: i64,
    raced: std::sync::atomic::AtomicBool,
    added: Arc<std::sync::Mutex<BTreeSet<String>>>,
}

#[async_trait::async_trait]
impl TableCommitter for AppendIndex {
    async fn commit(&self, changes: Vec<TableChange>) -> iceberg::Result<()> {
        if !self.raced.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let env = Env {
                _dir: tempfile::tempdir().unwrap(),
                catalog: self.catalog.clone(),
                ident: self.ident.clone(),
            };
            let before = index_paths_by_bucket(&env).await;
            refresh_email(&env, self.id, &self.email).await;
            let after = index_paths_by_bucket(&env).await;
            let mut added = BTreeSet::new();
            for paths in after.values() {
                for path in paths {
                    if !before.values().any(|old| old.contains(path)) {
                        added.insert(path.clone());
                    }
                }
            }
            *self.added.lock().unwrap() = added;
        }
        self.inner.commit(changes).await
    }

    fn atomic_multi_table(&self) -> bool {
        false
    }
}

#[tokio::test]
async fn fold_conflicts_when_an_index_append_lands() {
    let env = setup(FormatVersion::V2).await;
    create_idx(&env).await;
    let fat = emails_in_bucket(FIXTURE_BUCKETS, 0, 1).pop().unwrap();
    let thin = emails_in_bucket(FIXTURE_BUCKETS, 1, 1).pop().unwrap();
    for id in 0..9 {
        refresh_email(&env, id, &fat).await;
    }
    refresh_email(&env, 100, &thin).await;
    let added = Arc::new(std::sync::Mutex::new(BTreeSet::new()));
    let racing = AppendIndex {
        inner: CatalogSwapCommitter::new(env.catalog.clone()),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
        email: thin,
        id: 101,
        raced: false.into(),
        added: Arc::clone(&added),
    };
    let ic = Maintenance::new(env.catalog.clone(), Arc::new(racing))
        .compact_index(&env.ident, "idx_email")
        .await
        .unwrap();
    assert!(ic.committed, "{ic:?}");
    let added = added.lock().unwrap().clone();
    assert!(!added.is_empty(), "the racing refresh did not add an index file");
    let now = index_paths_by_bucket(&env).await;
    assert!(
        added.iter().all(|path| now.values().any(|paths| paths.contains(path))),
        "retry removed the file appended during the fold: added={added:?} now={now:?}"
    );
}

async fn stored_index_paths(env: &Env) -> Vec<String> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::registry::get_index(table.metadata(), "idx_email").unwrap().unwrap();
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

async fn relative_pointer_survives_deletes_and_compaction(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..30, 10).await;
    create_idx(&env).await;
    let before = stored_index_paths(&env).await;
    assert!(before.iter().all(|p| !p.contains("://") && !p.starts_with('/')), "{before:?}");

    mutator(&env).delete(&env.ident, by_email(&["user7@example.com"]), None).await.unwrap();
    let (gone, _) = lookup_rows(&env, &["user7@example.com"]).await;
    assert!(gone.is_empty());

    maint(&env).compact_data_files(&env.ident, DataCompactionOptions::default()).await.unwrap();
    let after = stored_index_paths(&env).await;
    assert!(after.iter().all(|p| !p.contains("://") && !p.starts_with('/')), "{after:?}");
    assert!(!after.is_empty());
    check_all(&env).await;
}

#[tokio::test]
async fn relative_pointer_survives_deletes_and_compaction_v2() {
    relative_pointer_survives_deletes_and_compaction(FormatVersion::V2).await;
}

#[tokio::test]
async fn relative_pointer_survives_deletes_and_compaction_v3() {
    relative_pointer_survives_deletes_and_compaction(FormatVersion::V3).await;
}

const DAY_US: i64 = 86_400 * 1_000_000;

async fn setup_day(version: FormatVersion) -> Env {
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
            Arc::new(NestedField::required(3, "ts", Type::Primitive(PrimitiveType::Timestamp))),
        ])
        .build()
        .unwrap();
    let spec = UnboundPartitionSpec::builder()
        .with_spec_id(0)
        .add_partition_field(3, "ts_day", Transform::Day)
        .unwrap()
        .build();
    let creation = TableCreation::builder()
        .name("orders".into())
        .schema(schema)
        .partition_spec(spec)
        .format_version(version)
        .build();
    catalog.create_table(&ns, creation).await.unwrap();
    Env {
        _dir: dir,
        catalog,
        ident: TableIdent::new(ns, "orders".into()),
    }
}

async fn write_day(env: &Env, id: i64, email: &str, day: i64) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![id])) as ArrayRef,
            Arc::new(StringArray::from(vec![email])),
            Arc::new(TimestampMicrosecondArray::from(vec![day * DAY_US])),
        ],
    )
    .unwrap();
    mutator(env).write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
}

fn day_datum(day: i64) -> Datum {
    Datum::timestamp_micros(day * DAY_US)
}

async fn index_paths(env: &Env, name: &str, filter: Option<(&str, Datum)>) -> BTreeSet<String> {
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::registry::get_index(base.metadata(), name).unwrap().unwrap();
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let mut scan = idx.scan();
    if let Some((column, value)) = filter {
        scan = scan.with_filter(Reference::new(column).equal_to(value));
    }
    let tasks: Vec<_> = scan.build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    tasks.into_iter().map(|t| t.data_file_path().to_string()).collect()
}

#[tokio::test]
async fn aligned_create_rejects_the_wrong_table() {
    let env = setup(FormatVersion::V2).await;
    append(&env, 0..4, 4).await;
    let err = IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                strategy: PartitionStrategy::Aligned,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("partition"), "{err}");
    assert!(
        !env.catalog
            .table_exists(&TableIdent::new(env.ident.namespace().clone(), "orders__idx_idx_email".into()))
            .await
            .unwrap()
    );

    let partitioned = setup_partitioned(FormatVersion::V2).await;
    append_row(&partitioned, 1, "a@example.com").await;
    let mgr = IndexManager::new(partitioned.catalog.clone());
    let def = mgr
        .create_index(
            &partitioned.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 4,
                strategy: PartitionStrategy::Aligned,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let idx = partitioned.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let spec = idx.metadata().default_partition_spec();
    let email = spec.fields().iter().find(|f| f.name == "email").unwrap();
    assert_eq!(email.source_id, 1, "the indexed column is the partition source");
    assert!(spec.fields().iter().any(|f| f.name == "index_key_bucket"));

    let global = mgr
        .create_index(
            &partitioned.ident,
            "idx_amount",
            "amount",
            CreateIndexOptions {
                buckets: 4,
                strategy: PartitionStrategy::Global,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(global.strategy, PartitionStrategy::Global);
    let gidx = partitioned.catalog.load_table(&global.index_ident().unwrap()).await.unwrap();
    let gspec = gidx.metadata().default_partition_spec();
    assert_eq!(gspec.fields().len(), 1);
    assert_eq!(gspec.fields()[0].name, "index_key_bucket");

    let old = r#"{"version":1,"name":"idx_email","column":"email","column_field_id":2,"index_namespace":["ns"],"index_table":"orders__idx_email","buckets":16,"generation":0,"synced_snapshot_id":null,"synced_sequence_number":0}"#;
    let loaded = iceberg_index_ext::IndexDefinition::from_property_value(old).unwrap();
    assert_eq!(loaded.strategy, PartitionStrategy::Global);
}

async fn aligned_lookup_prunes_other_days(version: FormatVersion) {
    let env = setup_day(version).await;
    for day in 0..3 {
        write_day(&env, day, "a@example.com", day).await;
    }
    write_day(&env, 10, "only0@example.com", 0).await;
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 4,
                strategy: PartitionStrategy::Aligned,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    for day in 0..3 {
        write_day(&env, 100 + day, "a@example.com", day).await;
    }
    IndexManager::new(env.catalog.clone()).refresh_index(&env.ident, "idx_email").await.unwrap();

    let idx = {
        let base = env.catalog.load_table(&env.ident).await.unwrap();
        let def = iceberg_index_ext::registry::get_index(base.metadata(), "idx_email").unwrap().unwrap();
        assert!(def.partition_sources.iter().any(|s| s.name == "ts" && s.index_field_id > 4));
        env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap()
    };
    let spec = idx.metadata().default_partition_spec();
    let ts = spec.fields().iter().find(|f| f.name == "ts_day").unwrap();
    assert!(ts.source_id > 4, "partition source field id is not a base id");

    let q = IndexedQuery::new(env.catalog.clone());
    let key = [Datum::string("a@example.com")];
    let day = q
        .get_by_keys_in_partition(&env.ident, "email", &key, Some(&["id", "email"]), &[("ts", day_datum(1))])
        .await
        .unwrap();
    let all = q.get_by_keys(&env.ident, "email", &key, Some(&["id", "email"])).await.unwrap();
    assert!(day.stats.used_index, "{:?}", day.stats);
    assert!(day.stats.index_files_planned > 0, "{:?}", day.stats);
    assert!(
        day.stats.index_files_planned < all.stats.index_files_planned,
        "day {:?} all {:?}",
        day.stats,
        all.stats
    );
    assert_eq!(id_list(&day.batches), scan_ids_day(&env, "a@example.com", 1).await);
    assert_eq!(id_list(&all.batches), scan_ids_email(&env, "a@example.com").await);

    mutator(&env)
        .delete(
            &env.ident,
            Selection::All,
            Some(Arc::new(|b: &RecordBatch| {
                let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().clone();
                Ok((0..b.num_rows()).map(|i| Some(id.value(i) == 1)).collect::<BooleanArray>())
            })),
        )
        .await
        .unwrap();
    let day = q
        .get_by_keys_in_partition(&env.ident, "email", &key, Some(&["id", "email"]), &[("ts", day_datum(1))])
        .await
        .unwrap();
    let all = q.get_by_keys(&env.ident, "email", &key, Some(&["id", "email"])).await.unwrap();
    assert_eq!(id_list(&day.batches), scan_ids_day(&env, "a@example.com", 1).await);
    assert_eq!(id_list(&all.batches), scan_ids_email(&env, "a@example.com").await);
    assert!(!id_list(&all.batches).contains(&1));
}

async fn scan_ids_email(env: &Env, email: &str) -> Vec<i64> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let batches: Vec<RecordBatch> = table
        .scan()
        .select(["id"])
        .with_filter(Reference::new("email").equal_to(Datum::string(email)))
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    id_list(&batches)
}

fn id_list(batches: &[RecordBatch]) -> Vec<i64> {
    let mut v: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().clone();
            (0..id.len()).map(move |i| id.value(i)).collect::<Vec<_>>()
        })
        .collect();
    v.sort();
    v
}

async fn scan_ids_day(env: &Env, email: &str, day: i64) -> Vec<i64> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let pred = Reference::new("email")
        .equal_to(Datum::string(email))
        .and(Reference::new("ts").equal_to(day_datum(day)));
    let batches: Vec<RecordBatch> = table
        .scan()
        .select(["id"])
        .with_filter(pred)
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    id_list(&batches)
}

#[tokio::test]
async fn aligned_lookup_prunes_other_days_v2() {
    aligned_lookup_prunes_other_days(FormatVersion::V2).await;
}

#[tokio::test]
async fn aligned_lookup_prunes_other_days_v3() {
    aligned_lookup_prunes_other_days(FormatVersion::V3).await;
}

#[tokio::test]
async fn aligned_create_accepts_an_old_spec_and_rejects_a_foreign_file() {
    let env = setup_partitioned(FormatVersion::V2).await;
    append_row(&env, 1, "a@example.com").await;
    let accept = Arc::new(SpecInject {
        inner: Arc::clone(&env.catalog),
        base: env.ident.clone(),
        make_default: false,
    });
    let loaded = accept.load_table(&env.ident).await.unwrap();
    let spec = loaded.metadata().default_partition_spec();
    assert!(!spec.is_unpartitioned(), "default spec fields: {:?}", spec.fields());
    IndexManager::new(accept)
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 4,
                strategy: PartitionStrategy::Aligned,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let env = setup_partitioned(FormatVersion::V2).await;
    append_row(&env, 1, "a@example.com").await;
    let reject = Arc::new(SpecInject {
        inner: Arc::clone(&env.catalog),
        base: env.ident.clone(),
        make_default: true,
    });
    let err = IndexManager::new(reject)
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                strategy: PartitionStrategy::Aligned,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("default partition spec"), "{err}");
    assert!(
        !env.catalog
            .table_exists(&TableIdent::new(env.ident.namespace().clone(), "orders__idx_idx_email".into()))
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn aligned_spec_change_refuses_refresh() {
    let env = setup_day(FormatVersion::V2).await;
    write_day(&env, 1, "a@example.com", 0).await;
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 4,
                strategy: PartitionStrategy::Aligned,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::registry::get_index(base.metadata(), "idx_email").unwrap().unwrap();
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let before = idx.metadata().current_snapshot_id();
    let wrapped = Arc::new(SpecInject {
        inner: Arc::clone(&env.catalog),
        base: env.ident.clone(),
        make_default: false,
    });
    let err = IndexManager::new(wrapped).refresh_index(&env.ident, "idx_email").await.unwrap_err();
    assert!(err.to_string().contains("rebuild"), "{err}");
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    assert_eq!(idx.metadata().current_snapshot_id(), before);
    let q = IndexedQuery::new(env.catalog.clone());
    let got = q
        .get_by_keys(&env.ident, "email", &[Datum::string("a@example.com")], Some(&["id"]))
        .await
        .unwrap();
    assert_eq!(id_list(&got.batches), scan_ids_email(&env, "a@example.com").await);
}

async fn drop_partition_removes_aligned_files_without_rewrite(version: FormatVersion) {
    let env = setup_day(version).await;
    for day in 0..3 {
        write_day(&env, day, "a@example.com", day).await;
        write_day(&env, 100 + day, "a@example.com", day).await;
    }
    write_day(&env, 7, "only0@example.com", 0).await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(
        &env.ident,
        "idx_email",
        "email",
        CreateIndexOptions {
            buckets: 4,
            strategy: PartitionStrategy::Aligned,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    mgr.create_index(
        &env.ident,
        "idx_id",
        "id",
        CreateIndexOptions {
            buckets: 4,
            strategy: PartitionStrategy::Global,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let before_day = index_paths(&env, "idx_email", Some(("ts", day_datum(0)))).await;
    let before_all = index_paths(&env, "idx_email", None).await;
    let before_global = index_paths(&env, "idx_id", None).await;
    let spec_before = env.catalog.load_table(&env.ident).await.unwrap().metadata().default_partition_spec().spec_id();
    assert!(!before_day.is_empty());
    let dropped = maint(&env).drop_partition(&env.ident, "ts", day_datum(0)).await.unwrap();
    assert!(dropped.base_files_removed > 0, "{dropped:?}");
    assert!(dropped.index_files_removed > 0, "{dropped:?}");
    let after_day = index_paths(&env, "idx_email", Some(("ts", day_datum(0)))).await;
    let after_all = index_paths(&env, "idx_email", None).await;
    assert!(after_day.is_empty(), "{after_day:?}");
    let kept: BTreeSet<_> = before_all.difference(&before_day).cloned().collect();
    assert_eq!(after_all, kept, "other days were rewritten");
    assert_eq!(index_paths(&env, "idx_id", None).await, before_global);
    let spec_after = env.catalog.load_table(&env.ident).await.unwrap().metadata().default_partition_spec().spec_id();
    assert_eq!(spec_after, spec_before);
    let q = IndexedQuery::new(env.catalog.clone());
    let gone = q
        .get_by_keys(&env.ident, "email", &[Datum::string("only0@example.com")], Some(&["id"]))
        .await
        .unwrap();
    assert_eq!(id_list(&gone.batches), scan_ids_email(&env, "only0@example.com").await);
    assert!(gone.batches.iter().all(|b| b.num_rows() == 0) || id_list(&gone.batches).is_empty());
    let stay = q
        .get_by_keys(&env.ident, "email", &[Datum::string("a@example.com")], Some(&["id"]))
        .await
        .unwrap();
    assert_eq!(id_list(&stay.batches), scan_ids_email(&env, "a@example.com").await);
    assert!(!id_list(&stay.batches).is_empty());
}

#[tokio::test]
async fn drop_partition_removes_aligned_files_without_rewrite_v2() {
    drop_partition_removes_aligned_files_without_rewrite(FormatVersion::V2).await;
}

#[tokio::test]
async fn drop_partition_removes_aligned_files_without_rewrite_v3() {
    drop_partition_removes_aligned_files_without_rewrite(FormatVersion::V3).await;
}

/// A 500 from `POST /transactions/commit` applies neither table change. The body of that one
/// request names both the base table and the aligned index.
#[cfg(feature = "rest-multi-commit")]
#[tokio::test]
async fn drop_partition_rest_commits_both_or_neither() {
    use iceberg::ErrorKind;
    use iceberg_index_ext::rest_commit::RestCommitter;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let env = setup_day(FormatVersion::V2).await;
    write_day(&env, 1, "a@example.com", 0).await;
    write_day(&env, 2, "a@example.com", 1).await;
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 4,
                strategy: PartitionStrategy::Aligned,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let base_before = env.catalog.load_table(&env.ident).await.unwrap().metadata().current_snapshot_id();
    let idx_ident = TableIdent::new(env.ident.namespace().clone(), "orders__idx_idx_email".into());
    let idx_before = env.catalog.load_table(&idx_ident).await.unwrap().metadata().current_snapshot_id();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let mut buf = vec![0u8; 1 << 20];
        let mut n = 0;
        loop {
            n += s.read(&mut buf[n..]).await.unwrap();
            let txt = String::from_utf8_lossy(&buf[..n]);
            if let Some(h) = txt.find("\r\n\r\n") {
                let len: usize = txt
                    .lines()
                    .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse().unwrap()))
                    .unwrap_or(0);
                if n >= h + 4 + len {
                    break;
                }
            }
        }
        let body = String::from_utf8_lossy(&buf[..n]).to_string();
        let resp = "HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
        s.write_all(resp.as_bytes()).await.unwrap();
        body
    });
    let err = Maintenance::new(
        env.catalog.clone(),
        Arc::new(RestCommitter::new(&format!("http://{addr}"), None).with_retries(0)),
    )
    .drop_partition(&env.ident, "ts", day_datum(0))
    .await
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unexpected);
    let seen = server.await.unwrap();
    let json = seen.split("\r\n\r\n").nth(1).unwrap();
    let v: serde_json::Value = serde_json::from_str(json).unwrap();
    let changes = v["table-changes"].as_array().unwrap();
    assert_eq!(changes.len(), 2, "{v}");
    let names: Vec<_> = changes.iter().map(|c| c["identifier"]["name"].as_str().unwrap().to_string()).collect();
    assert!(names.iter().any(|n| n == "orders"), "{names:?}");
    assert!(names.iter().any(|n| n == "orders__idx_idx_email"), "{names:?}");
    assert_eq!(env.catalog.load_table(&env.ident).await.unwrap().metadata().current_snapshot_id(), base_before);
    assert_eq!(env.catalog.load_table(&idx_ident).await.unwrap().metadata().current_snapshot_id(), idx_before);
}

#[tokio::test]
async fn aligned_data_compaction_remaps_inside_the_day() {
    let env = setup_day(FormatVersion::V2).await;
    for day in 0..2 {
        write_day(&env, day, "a@example.com", day).await;
        write_day(&env, 10 + day, "a@example.com", day).await;
    }
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 4,
                strategy: PartitionStrategy::Aligned,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let other = index_paths(&env, "idx_email", Some(("ts", day_datum(1)))).await;
    mutator(&env)
        .delete(
            &env.ident,
            Selection::All,
            Some(Arc::new(|b: &RecordBatch| {
                let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().clone();
                Ok((0..b.num_rows()).map(|i| Some(id.value(i) == 0)).collect::<BooleanArray>())
            })),
        )
        .await
        .unwrap();
    maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                small_file_bytes: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(index_paths(&env, "idx_email", Some(("ts", day_datum(1)))).await, other);
    let day0 = index_paths(&env, "idx_email", Some(("ts", day_datum(0)))).await;
    assert!(!day0.is_empty());
    let q = IndexedQuery::new(env.catalog.clone());
    let got = q
        .get_by_keys(&env.ident, "email", &[Datum::string("a@example.com")], Some(&["id"]))
        .await
        .unwrap();
    assert_eq!(id_list(&got.batches), scan_ids_email(&env, "a@example.com").await);
}

/// `load_table` of the base table reports an extra partition spec.
struct SpecInject {
    inner: Arc<dyn Catalog>,
    base: TableIdent,
    make_default: bool,
}

impl std::fmt::Debug for SpecInject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpecInject").finish_non_exhaustive()
    }
}

fn inject_spec(table: &Table, make_default: bool) -> iceberg::Result<Table> {
    // A second spec with fields. Files written earlier still use the original spec.
    let extra = UnboundPartitionSpec::builder().add_partition_field(1, "id_ident", Transform::Identity)?.build();
    let mut builder = table
        .metadata()
        .clone()
        .into_builder(table.metadata_location().map(str::to_string))
        .add_partition_spec(extra)?;
    if make_default {
        builder = builder.set_default_partition_spec(-1)?;
    }
    let built = builder.build()?;
    let mut out = iceberg::table::Table::builder()
        .identifier(table.identifier().clone())
        .metadata(built.metadata)
        .file_io(table.file_io().clone())
        .runtime(iceberg::Runtime::current());
    if let Some(location) = table.metadata_location() {
        out = out.metadata_location(location);
    }
    out.build()
}

#[async_trait::async_trait]
impl Catalog for SpecInject {
    async fn list_namespaces(&self, parent: Option<&NamespaceIdent>) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn create_namespace(&self, namespace: &NamespaceIdent, properties: HashMap<String, String>) -> iceberg::Result<iceberg::Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }
    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<iceberg::Namespace> {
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
        let loaded = self.inner.load_table(table).await?;
        if table == &self.base {
            inject_spec(&loaded, self.make_default)
        } else {
            Ok(loaded)
        }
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
    async fn update_table(&self, commit: iceberg::TableCommit) -> iceberg::Result<Table> {
        self.inner.update_table(commit).await
    }
}

async fn write_ts(env: &Env, id: i64, email: &str, ts_us: i64) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![id])) as ArrayRef,
            Arc::new(StringArray::from(vec![email])),
            Arc::new(TimestampMicrosecondArray::from(vec![ts_us])),
        ],
    )
    .unwrap();
    mutator(env).write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
}

async fn append_ts_foreign(env: &Env, id: i64, email: &str, ts_us: i64) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![id])) as ArrayRef,
            Arc::new(StringArray::from(vec![email])),
            Arc::new(TimestampMicrosecondArray::from(vec![ts_us])),
        ],
    )
    .unwrap();
    let files = {
        use iceberg::arrow::RecordBatchPartitionSplitter;
        use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
        use iceberg::writer::file_writer::ParquetWriterBuilder;
        use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
        use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
        use iceberg::writer::partitioning::PartitioningWriter;
        use iceberg::writer::partitioning::fanout_writer::FanoutWriter;
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(parquet::file::properties::WriterProperties::builder().build(), schema.clone()),
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata()).unwrap(),
            DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
        );
        let mut fanout = FanoutWriter::new(DataFileWriterBuilder::new(rolling));
        let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(schema, table.metadata().default_partition_spec().clone()).unwrap();
        for (pk, part) in splitter.split(&batch).unwrap() {
            fanout.write(pk, part).await.unwrap();
        }
        fanout.close().await.unwrap()
    };
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

async fn aligned_index_compaction_and_dead_sweep_scope_per_partition(version: FormatVersion) {
    let env = setup_day(version).await;
    // 10 distinct days (> INDEX_BUCKET_FILE_LIMIT = 8), 1 file per (day, bucket).
    for day in 0..10 {
        write_day(&env, day, "a@example.com", day).await;
    }
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 4,
                strategy: PartitionStrategy::Aligned,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // 10 days x 1 file in one bucket id must NOT trigger fat-bucket fold.
    let idle = maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(!idle.committed, "10 days with 1 file each must not be treated as a fat bucket: {idle:?}");
    assert_eq!(idle.buckets_rewritten, 0);

    // Push only day 0's bucket past the file limit (> 8 files).
    let day5_before = index_paths(&env, "idx_email", Some(("ts", day_datum(5)))).await;
    for i in 0..9 {
        write_day(&env, 100 + i, "a@example.com", 0).await;
    }
    let folded = maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(folded.committed, "{folded:?}");
    assert_eq!(folded.buckets_rewritten, 1, "{folded:?}");
    assert_eq!(index_paths(&env, "idx_email", Some(("ts", day_datum(5)))).await, day5_before);

    // Second fold is a no-op (proves no infinite rewrite loop on aligned indexes).
    let second = maint(&env).compact_index(&env.ident, "idx_email").await.unwrap();
    assert!(!second.committed, "{second:?}");

    // Delete one row on day 1; dead sweep rewrites only day 1's bucket, leaving day 0 & day 5 untouched.
    let day0_before_sweep = index_paths(&env, "idx_email", Some(("ts", day_datum(0)))).await;
    mutator(&env)
        .delete(
            &env.ident,
            Selection::All,
            Some(Arc::new(|b: &RecordBatch| {
                let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().clone();
                Ok((0..b.num_rows()).map(|i| Some(id.value(i) == 1)).collect::<BooleanArray>())
            })),
        )
        .await
        .unwrap();
    let swept = maint(&env).compact_index_dead(&env.ident, "idx_email").await.unwrap();
    assert!(swept.committed, "{swept:?}");
    assert_eq!(swept.buckets_rewritten, 1, "{swept:?}");
    assert_eq!(index_paths(&env, "idx_email", Some(("ts", day_datum(0)))).await, day0_before_sweep);
    assert_eq!(index_paths(&env, "idx_email", Some(("ts", day_datum(5)))).await, day5_before);

    let q = IndexedQuery::new(env.catalog.clone());
    let got = q
        .get_by_keys(&env.ident, "email", &[Datum::string("a@example.com")], Some(&["id"]))
        .await
        .unwrap();
    assert_eq!(id_list(&got.batches), scan_ids_email(&env, "a@example.com").await);
}

#[tokio::test]
async fn aligned_index_compaction_and_dead_sweep_scope_per_partition_v2() {
    aligned_index_compaction_and_dead_sweep_scope_per_partition(FormatVersion::V2).await;
}

#[tokio::test]
async fn aligned_index_compaction_and_dead_sweep_scope_per_partition_v3() {
    aligned_index_compaction_and_dead_sweep_scope_per_partition(FormatVersion::V3).await;
}

async fn drop_partition_drops_all_timestamps_in_day_and_rejects_invalid(version: FormatVersion) {
    let env = setup_day(version).await;
    let midnight = 0;
    let afternoon = 14 * 3_600 * 1_000_000;
    write_ts(&env, 1, "a@example.com", midnight).await;
    write_ts(&env, 2, "a@example.com", afternoon).await;
    write_day(&env, 3, "a@example.com", 1).await;
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 4,
                strategy: PartitionStrategy::Aligned,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Non-partition column must be rejected without touching any files.
    let err = maint(&env)
        .drop_partition(&env.ident, "email", Datum::string("a@example.com"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("partition"), "{err}");

    // Dropping day 0 using midnight must remove BOTH the 00:00 and 14:00 files (base and index).
    let dropped = maint(&env).drop_partition(&env.ident, "ts", Datum::timestamp_micros(midnight)).await.unwrap();
    assert_eq!(dropped.base_files_removed, 2, "{dropped:?}");
    assert!(dropped.index_files_removed >= 1, "{dropped:?}");

    let q = IndexedQuery::new(env.catalog.clone());
    let remaining = q
        .get_by_keys(&env.ident, "email", &[Datum::string("a@example.com")], Some(&["id"]))
        .await
        .unwrap();
    assert_eq!(id_list(&remaining.batches), vec![3]);
    assert_eq!(id_list(&remaining.batches), scan_ids_email(&env, "a@example.com").await);
}

#[tokio::test]
async fn drop_partition_drops_all_timestamps_in_day_and_rejects_invalid_v2() {
    drop_partition_drops_all_timestamps_in_day_and_rejects_invalid(FormatVersion::V2).await;
}

#[tokio::test]
async fn drop_partition_drops_all_timestamps_in_day_and_rejects_invalid_v3() {
    drop_partition_drops_all_timestamps_in_day_and_rejects_invalid(FormatVersion::V3).await;
}

async fn aligned_lookup_enforces_partition_predicate_on_same_day_and_catchup(version: FormatVersion) {
    let env = setup_day(version).await;
    let ts1 = 0;
    let ts2 = 12 * 3_600 * 1_000_000;
    let day1_ts = DAY_US;
    write_ts(&env, 1, "a@example.com", ts1).await;
    write_ts(&env, 2, "a@example.com", ts2).await;
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_email",
            "email",
            CreateIndexOptions {
                buckets: 4,
                strategy: PartitionStrategy::Aligned,
                ..Default::default()
            }
            .with_included(["id"]),
        )
        .await
        .unwrap();
    // Uncovered catch-up file on day 1 (not refreshed into the index).
    append_ts_foreign(&env, 3, "a@example.com", day1_ts).await;

    let q = IndexedQuery::new(env.catalog.clone());
    let key = [Datum::string("a@example.com")];
    // Covering projection: `["email", "id"]` skips base point read, must still filter `ts == ts1`
    // and drop both same-day `ts2` and day-1 catch-up row `3`.
    let covered = q
        .get_by_keys_in_partition(&env.ident, "email", &key, Some(&["email", "id"]), &[("ts", Datum::timestamp_micros(ts1))])
        .await
        .unwrap();
    assert_eq!(covered.stats.point_read_files, 0, "{:?}", covered.stats);
    assert_eq!(id_list(&covered.batches), vec![1]);

    // Non-covering projection (`None` includes `ts`): must also match exact `ts == ts1`.
    let full = q
        .get_by_keys_in_partition(&env.ident, "email", &key, None, &[("ts", Datum::timestamp_micros(ts1))])
        .await
        .unwrap();
    assert_eq!(id_list(&full.batches), vec![1]);

    // Delete row 1 and verify both paths return empty while row 2 (`ts2`) stays visible.
    mutator(&env)
        .delete(
            &env.ident,
            Selection::All,
            Some(Arc::new(|b: &RecordBatch| {
                let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().clone();
                Ok((0..b.num_rows()).map(|i| Some(id.value(i) == 1)).collect::<BooleanArray>())
            })),
        )
        .await
        .unwrap();
    let after_del = q
        .get_by_keys_in_partition(&env.ident, "email", &key, Some(&["email", "id"]), &[("ts", Datum::timestamp_micros(ts1))])
        .await
        .unwrap();
    assert!(id_list(&after_del.batches).is_empty());
    let other_ts = q
        .get_by_keys_in_partition(&env.ident, "email", &key, Some(&["email", "id"]), &[("ts", Datum::timestamp_micros(ts2))])
        .await
        .unwrap();
    assert_eq!(id_list(&other_ts.batches), vec![2]);
}

#[tokio::test]
async fn aligned_lookup_enforces_partition_predicate_on_same_day_and_catchup_v2() {
    aligned_lookup_enforces_partition_predicate_on_same_day_and_catchup(FormatVersion::V2).await;
}

#[tokio::test]
async fn aligned_lookup_enforces_partition_predicate_on_same_day_and_catchup_v3() {
    aligned_lookup_enforces_partition_predicate_on_same_day_and_catchup(FormatVersion::V3).await;
}

fn padded_email(i: i64) -> String {
    let mut s = format!("u{i}@e.com|");
    s.reserve(2048);
    while s.len() < 2048 {
        s.push('x');
    }
    s
}

/// One uncompressed file, large enough to sit above the 32 MiB product threshold.
async fn append_one_big(env: &Env, n: i64) -> u64 {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let props = WriterProperties::builder().set_compression(Compression::UNCOMPRESSED).build();
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(props, schema),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).unwrap(),
        DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
    );
    let mut w = DataFileWriterBuilder::new(rolling).build(None).await.unwrap();
    let mut start = 0i64;
    while start < n {
        let end = (start + 2048).min(n);
        let ids: Vec<i64> = (start..end).collect();
        let emails: Vec<String> = ids.iter().copied().map(padded_email).collect();
        let batch = RecordBatch::try_new(
            arrow.clone(),
            vec![
                Arc::new(Int64Array::from(ids.clone())) as ArrayRef,
                Arc::new(StringArray::from(emails)),
                Arc::new(Int64Array::from(ids.iter().map(|i| i * 10).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        w.write(batch).await.unwrap();
        start = end;
    }
    let files = w.close().await.unwrap();
    assert_eq!(files.len(), 1, "padding must stay inside one data file");
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    assert_eq!(tasks.len(), 1);
    tasks[0].file_size_in_bytes()
}

async fn large_file_with_deletes_is_rewritten(version: FormatVersion) {
    let env = setup(version).await;
    let size = append_one_big(&env, 18_000).await;
    assert!(size > 32 << 20, "data file is {size} bytes; the 32 MiB threshold must not hide it");
    create_idx(&env).await;
    mutator(&env).delete(&env.ident, Selection::All, Some(id_filter(|id| id == 0))).await.unwrap();
    let before = scan_rows(&env, None).await;
    assert_eq!(before.len(), 17_999);

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let health = inspect_table(&table, Some(32 << 20)).await.unwrap();
    assert_eq!(health.files_with_deletes, 1, "{health:?}");
    assert_eq!(health.delete_files, 1, "{health:?}");
    // 37 MiB is under the 512 MiB target and the delete snapshot did not add the file,
    // so it is also a size-pack candidate. Deletes still win the decision.
    assert_eq!(health.small_files, 1, "{health:?}");
    assert!(health.dominant_has_offset_index, "layout rewrite must not preempt this delete pass: {health:?}");
    let policy = OptimizePolicy {
        min_files_with_deletes: 1,
        min_delete_files: 1,
        small_file_bytes: Some(32 << 20),
        ..Default::default()
    };
    match decide(&health, &policy, &FlightWindow::default()) {
        OptimizeAction::CompactData(opts) => {
            assert!(opts.rewrite_files_with_deletes);
            assert_eq!(opts.small_file_bytes, None);
            assert_eq!(opts.rewrite_order, iceberg_index_ext::RewriteOrder::DeletesDesc);
        }
        other => panic!("delete pass expected, got {other:?}"),
    }

    // The product threshold is still set on the call. It must not exclude this file.
    let opts = DataCompactionOptions {
        rewrite_files_with_deletes: true,
        small_file_bytes: Some(32 << 20),
        max_bytes: Some(512 << 20),
        ..Default::default()
    };
    let c = maint(&env).compact_data_files(&env.ident, opts.clone()).await.unwrap();
    assert_eq!(c.files_removed, 1, "{c:?}");
    assert!(c.delete_files_removed >= 1, "{c:?}");
    assert_eq!(scan_rows(&env, None).await, before);
    let key = padded_email(7);
    let (got, stats) = lookup_rows(&env, &[key.as_str()]).await;
    assert_eq!(got, scan_rows(&env, Some(&[key.as_str()])).await);
    assert!(stats.used_index, "{stats:?}");

    let again = maint(&env).compact_data_files(&env.ident, opts).await.unwrap();
    assert_eq!(again.files_removed, 0, "rewritten file has no deletes and must be skipped: {again:?}");
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let after = inspect_table(&table, Some(32 << 20)).await.unwrap();
    assert_eq!(after.files_with_deletes, 0, "{after:?}");
    assert!(after.small_files < 2, "{after:?}");
    assert_eq!(decide(&after, &policy, &FlightWindow::default()), OptimizeAction::Skip);
}

#[tokio::test]
async fn large_file_with_deletes_is_rewritten_v2() {
    large_file_with_deletes_is_rewritten(FormatVersion::V2).await;
}

#[tokio::test]
async fn large_file_with_deletes_is_rewritten_v3() {
    large_file_with_deletes_is_rewritten(FormatVersion::V3).await;
}

#[tokio::test]
async fn small_file_bytes_zero_does_not_size_pack() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..200, 100).await;
    assert_eq!(data_files(&env).await, 2);
    let c = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                rewrite_files_with_deletes: false,
                small_file_bytes: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(c.files_removed, 0, "{c:?}");
    assert_eq!(data_files(&env).await, 2);
    close_snapshot(&env).await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let health = inspect_table(&table, Some(32 << 20)).await.unwrap();
    assert!(health.small_files >= 2, "{health:?}");
    assert_eq!(health.files_with_deletes, 0, "{health:?}");
    let policy = OptimizePolicy {
        small_file_bytes: None,
        ..Default::default()
    };
    assert_eq!(decide(&health, &policy, &FlightWindow::default()), OptimizeAction::Skip);
}

async fn byte_cap_rewrites_one_oversized_group(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..300, 100).await;
    create_idx(&env).await;
    mutator(&env)
        .delete(&env.ident, Selection::All, Some(id_filter(|id| id % 100 == 0)))
        .await
        .unwrap();
    assert_eq!(files_with_deletes(&env).await, 3);
    let before = scan_rows(&env, None).await;
    let c = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                max_bytes: Some(1),
                max_files: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(c.files_removed, 1, "{c:?}");
    assert_eq!(scan_rows(&env, None).await, before);
    assert_eq!(files_with_deletes(&env).await, 2);
    check_all(&env).await;
}

#[tokio::test]
async fn byte_cap_rewrites_one_oversized_group_v2() {
    byte_cap_rewrites_one_oversized_group(FormatVersion::V2).await;
}

#[tokio::test]
async fn byte_cap_rewrites_one_oversized_group_v3() {
    byte_cap_rewrites_one_oversized_group(FormatVersion::V3).await;
}

#[tokio::test]
async fn inspect_table_counts_deletes_on_files_above_the_size_threshold() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..100, 100).await;
    mutator(&env).delete(&env.ident, Selection::All, Some(id_filter(|id| id == 5))).await.unwrap();
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let unfiltered = inspect_table(&table, None).await.unwrap();
    assert_eq!(unfiltered.files_with_deletes, 1);
    assert_eq!(unfiltered.delete_files, 1);

    let limited = inspect_table(&table, Some(1)).await.unwrap();
    assert_eq!(limited.files_with_deletes, 1);
    assert_eq!(limited.delete_files, 1);
    // `Some` enables the pack. The cutoff is the table target, not 1 byte, and the
    // delete snapshot did not add this file.
    assert_eq!(limited.small_files, 1);
    let policy = OptimizePolicy {
        min_files_with_deletes: 1,
        min_delete_files: 1,
        small_file_bytes: Some(1),
        ..Default::default()
    };
    match decide(&limited, &policy, &FlightWindow::default()) {
        OptimizeAction::CompactData(opts) => {
            assert!(opts.rewrite_files_with_deletes);
            assert_eq!(opts.small_file_bytes, None);
        }
        other => panic!("{other:?}"),
    }
}

async fn file_sizes(env: &Env) -> HashMap<String, u64> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut out = HashMap::new();
    for t in tasks {
        out.insert(t.data_file_path().to_string(), t.file_size_in_bytes());
    }
    out
}

/// One commit, one uncompressed file per row, so each file's size is the payload plus a footer.
async fn append_separate_files(env: &Env, rows: &[(i64, &str)]) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let props = WriterProperties::builder().set_compression(Compression::UNCOMPRESSED).build();
    let mut files = vec![];
    for (id, email) in rows {
        let rolling = RollingFileWriterBuilder::new(
            ParquetWriterBuilder::new(props.clone(), schema.clone()),
            512 << 20,
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata()).unwrap(),
            DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
        );
        let mut w = DataFileWriterBuilder::new(rolling).build(None).await.unwrap();
        let batch = RecordBatch::try_new(
            arrow.clone(),
            vec![
                Arc::new(Int64Array::from(vec![*id])) as ArrayRef,
                Arc::new(StringArray::from(vec![(*email).to_string()])),
                Arc::new(Int64Array::from(vec![*id * 10])),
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

async fn size_pack_stops_at_the_target_and_skips_the_current_snapshot(version: FormatVersion) {
    let env = setup(version).await;
    let a = "a".repeat(8_000);
    let b = "b".repeat(8_000);
    let c = "c".repeat(8_000);
    let big = "d".repeat(40_000);
    append_separate_files(&env, &[(1, a.as_str()), (2, b.as_str()), (3, c.as_str()), (4, big.as_str())]).await;
    let before = file_sizes(&env).await;
    assert_eq!(before.len(), 4, "{before:?}");
    let mut ordered: Vec<(String, u64)> = before.iter().map(|(p, s)| (p.clone(), *s)).collect();
    ordered.sort_by_key(|(_, size)| *size);
    let target = ordered[0].1 + ordered[1].1;
    assert!(ordered[3].1 >= target, "largest file must sit at or above the target: {ordered:?}");
    set_prop(
        &env,
        &env.ident,
        iceberg::spec::TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES.into(),
        target.to_string(),
    )
    .await;

    let current_email = "now@example.com";
    append_separate_files(&env, &[(5, current_email)]).await;
    let current_paths: Vec<String> = file_sizes(&env).await.keys().filter(|p| !before.contains_key(*p)).cloned().collect();
    assert_eq!(current_paths.len(), 1, "{current_paths:?}");
    create_idx(&env).await;

    let stats = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                rewrite_files_with_deletes: false,
                small_file_bytes: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!((stats.files_removed, stats.files_added), (2, 1), "{stats:?}");

    let after = file_sizes(&env).await;
    assert!(after.contains_key(&ordered[3].0), "a file at or above the target is not an input");
    assert!(after.contains_key(&current_paths[0]), "a file added by the current snapshot is not an input");
    let small_left = ordered.iter().take(3).filter(|(path, _)| after.contains_key(path)).count();
    assert_eq!(small_left, 1, "the group stops before the next file passes the target: {after:?}");
    let packed: Vec<u64> = after
        .iter()
        .filter(|(path, _)| !before.contains_key(*path) && *path != &current_paths[0])
        .map(|(_, size)| *size)
        .collect();
    assert_eq!(packed.len(), 1, "{after:?}");
    assert!(packed[0] <= target, "packed file is {} bytes, target is {target}", packed[0]);

    let (got, lookup) = lookup_rows(&env, &[a.as_str()]).await;
    assert_eq!(got, scan_rows(&env, Some(&[a.as_str()])).await);
    assert!(lookup.used_index, "{lookup:?}");
    let (got, _) = lookup_rows(&env, &[current_email]).await;
    assert_eq!(got, scan_rows(&env, Some(&[current_email])).await);
}

#[tokio::test]
async fn size_pack_stops_at_the_target_and_skips_the_current_snapshot_v2() {
    size_pack_stops_at_the_target_and_skips_the_current_snapshot(FormatVersion::V2).await;
}

#[tokio::test]
async fn size_pack_stops_at_the_target_and_skips_the_current_snapshot_v3() {
    size_pack_stops_at_the_target_and_skips_the_current_snapshot(FormatVersion::V3).await;
}

#[tokio::test]
async fn writer_uses_target_property_unless_overridden() {
    let open = setup(FormatVersion::V3).await;
    let short = id_batch(&open, &[(1, "left", 10), (2, "right", 20)]).await;
    // One batch is never split. Two small batches and no property stay in the 512 MiB default.
    let left = short.slice(0, 1);
    let right = short.slice(1, 1);
    mutator(&open)
        .write_rows(&open.ident, WriteMode::Append, None, vec![left, right])
        .await
        .unwrap();
    assert_eq!(data_files(&open).await, 1);

    let rolled = setup(FormatVersion::V3).await;
    set_prop(
        &rolled,
        &rolled.ident,
        iceberg_index_ext::arrow_util::PROP_PARQUET_COMPRESSION_CODEC.into(),
        "uncompressed".into(),
    )
    .await;
    set_prop(
        &rolled,
        &rolled.ident,
        iceberg::spec::TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES.into(),
        "2048".into(),
    )
    .await;
    let wide = "w".repeat(4_000);
    let b1 = id_batch(&rolled, &[(1, wide.as_str(), 10)]).await;
    let b2 = id_batch(&rolled, &[(2, wide.as_str(), 20)]).await;
    mutator(&rolled).write_rows(&rolled.ident, WriteMode::Append, None, vec![b1, b2]).await.unwrap();
    assert_eq!(data_files(&rolled).await, 2);

    let held = setup(FormatVersion::V3).await;
    set_prop(
        &held,
        &held.ident,
        iceberg::spec::TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES.into(),
        "2048".into(),
    )
    .await;
    let b1 = id_batch(&held, &[(1, wide.as_str(), 10)]).await;
    let b2 = id_batch(&held, &[(2, wide.as_str(), 20)]).await;
    mutator(&held)
        .with_target_file_size(Some(512 << 20))
        .write_rows(&held.ident, WriteMode::Append, None, vec![b1, b2])
        .await
        .unwrap();
    assert_eq!(data_files(&held).await, 1);
}

async fn zero_copy_pack_matches_scan_and_stamps_the_new_sequence(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..400, 100).await;
    close_snapshot(&env).await;
    create_idx(&env).await;
    let stats = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                rewrite_files_with_deletes: false,
                small_file_bytes: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(stats.zero_copy, "{stats:?}");
    assert_eq!((stats.files_removed, stats.files_added), (4, 1), "{stats:?}");
    assert_eq!(stats.index_entries, 400, "{stats:?}");
    let (got, lookup) = lookup_rows(&env, &["user8@example.com"]).await;
    assert_eq!(got, scan_rows(&env, Some(&["user8@example.com"])).await);
    assert!(lookup.used_index, "{lookup:?}");
    assert!(!lookup.layout_scan, "{lookup:?}");
    check_all(&env).await;

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    assert_eq!(tasks.len(), 1, "the pack is one file");
    let bytes = table
        .file_io()
        .new_input(tasks[0].data_file_path())
        .unwrap()
        .reader()
        .await
        .unwrap()
        .read(0..tasks[0].file_size_in_bytes())
        .await
        .unwrap();
    let meta = ParquetMetaDataReader::new()
        .with_offset_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&bytes)
        .unwrap();
    assert!(meta.offset_index().is_some());
    let seq = table.metadata().current_snapshot().unwrap().sequence_number();
    let stamped = index_sequences(&env, tasks[0].data_file_path()).await;
    assert_eq!(stamped.len(), 400, "{stamped:?}");
    assert!(
        stamped.iter().all(|s| *s == seq),
        "index rows must use the compaction sequence {seq}, got {stamped:?}"
    );
}

async fn index_sequences(env: &Env, data_path: &str) -> Vec<i64> {
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let location = base.metadata().location().to_string();
    let def = iceberg_index_ext::registry::get_index(base.metadata(), "idx_email").unwrap().unwrap();
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let batches: Vec<RecordBatch> = idx.scan().build().unwrap().to_arrow().await.unwrap().try_collect().await.unwrap();
    let mut out = Vec::new();
    for batch in batches {
        let files = batch.column_by_name("file_path").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        let seqs = batch
            .column_by_name("data_sequence_number")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            let stored = files.value(i);
            let resolved = if stored.starts_with('/') || stored.contains("://") {
                stored.to_string()
            } else {
                format!("{}/{}", location.trim_end_matches('/'), stored)
            };
            if resolved == data_path {
                out.push(seqs.value(i));
            }
        }
    }
    out
}

#[tokio::test]
async fn zero_copy_pack_matches_scan_and_stamps_the_new_sequence_v2() {
    zero_copy_pack_matches_scan_and_stamps_the_new_sequence(FormatVersion::V2).await;
}

#[tokio::test]
async fn zero_copy_pack_matches_scan_and_stamps_the_new_sequence_v3() {
    zero_copy_pack_matches_scan_and_stamps_the_new_sequence(FormatVersion::V3).await;
}

async fn deletes_stay_on_the_decode_path(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..200, 100).await;
    create_idx(&env).await;
    mutator(&env).delete(&env.ident, Selection::All, Some(id_filter(|id| id == 3))).await.unwrap();
    let before = scan_rows(&env, None).await;
    let stats = maint(&env).compact_data_files(&env.ident, DataCompactionOptions::default()).await.unwrap();
    assert!(!stats.zero_copy, "a file with deletes stays on the decode path: {stats:?}");
    assert!(stats.files_removed >= 1, "{stats:?}");
    assert_eq!(scan_rows(&env, None).await, before);
    check_all(&env).await;
}

#[tokio::test]
async fn deletes_stay_on_the_decode_path_v2() {
    deletes_stay_on_the_decode_path(FormatVersion::V2).await;
}

#[tokio::test]
async fn deletes_stay_on_the_decode_path_v3() {
    deletes_stay_on_the_decode_path(FormatVersion::V3).await;
}

fn zstd_level(props: &WriterProperties) -> i32 {
    match props.compression(&parquet::schema::types::ColumnPath::from("id")) {
        Compression::ZSTD(level) => level.compression_level(),
        other => panic!("expected zstd, got {other:?}"),
    }
}

async fn data_file_codecs(env: &Env) -> HashMap<String, Compression> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<iceberg::scan::FileScanTask> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut out = HashMap::new();
    for task in tasks {
        let bytes = table
            .file_io()
            .new_input(task.data_file_path())
            .unwrap()
            .reader()
            .await
            .unwrap()
            .read(0..task.file_size_in_bytes())
            .await
            .unwrap();
        let meta = ParquetMetaDataReader::new().parse_and_finish(&bytes).unwrap();
        out.insert(task.data_file_path().to_string(), meta.row_group(0).column(0).compression());
    }
    out
}

async fn append_through_writer(env: &Env, ids: std::ops::Range<i64>) {
    let owned: Vec<(i64, String, i64)> = ids.map(|id| (id, email(id), id * 10)).collect();
    let rows: Vec<(i64, &str, i64)> = owned.iter().map(|(id, mail, amount)| (*id, mail.as_str(), *amount)).collect();
    let batch = id_batch(env, &rows).await;
    mutator(env).write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
}

/// Parquet stores the codec and not the level. The level assertion is the
/// [`WriterProperties`] `data_file_writer_properties` builds, which is what the data-file writer uses.
async fn compaction_encodes_zstd_level_3_ingest_keeps_level_1(version: FormatVersion) {
    let env = setup(version).await;
    let bare = env.catalog.load_table(&env.ident).await.unwrap();
    let unset = iceberg_index_ext::data_file_writer_properties(&bare, None, false, false);
    assert_eq!(zstd_level(&unset), 1, "an unset compression level is zstd 1");

    set_prop(&env, &env.ident, iceberg_index_ext::PROP_PARQUET_COMPRESSION_CODEC.into(), "zstd".into()).await;
    set_prop(&env, &env.ident, iceberg_index_ext::PROP_PARQUET_COMPRESSION_LEVEL.into(), "1".into()).await;
    set_prop(&env, &env.ident, iceberg_index_ext::PROP_PARQUET_PAGE_SIZE_BYTES.into(), "65536".into()).await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let ingest = iceberg_index_ext::data_file_writer_properties(&table, None, false, false);
    let compact = iceberg_index_ext::data_file_writer_properties(&table, None, true, true);
    assert_eq!(zstd_level(&ingest), 1);
    assert_eq!(zstd_level(&compact), 3);
    assert_eq!(ingest.data_page_size_limit(), 65_536);
    assert_eq!(compact.data_page_size_limit(), 65_536);

    append_through_writer(&env, 0..40).await;
    append_through_writer(&env, 40..80).await;
    create_idx(&env).await;
    let before_paths: HashSet<String> = data_file_codecs(&env).await.into_keys().collect();
    assert_eq!(before_paths.len(), 2);
    for codec in data_file_codecs(&env).await.values() {
        assert!(matches!(codec, Compression::ZSTD(_)), "ingest file codec {codec:?}");
    }

    mutator(&env).delete(&env.ident, Selection::All, Some(id_filter(|id| id == 3))).await.unwrap();
    let before = scan_rows(&env, None).await;
    let stats = maint(&env)
        .compact_data_files(
            &env.ident,
            DataCompactionOptions {
                small_file_bytes: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!stats.zero_copy, "deletes stay on the encode path: {stats:?}");
    assert_eq!((stats.files_removed, stats.files_added), (1, 1), "{stats:?}");
    let after = data_file_codecs(&env).await;
    let kept: Vec<_> = before_paths.iter().filter(|path| after.contains_key(path.as_str())).collect();
    let added: Vec<_> = after.keys().filter(|path| !before_paths.contains(path.as_str())).collect();
    assert_eq!(kept.len(), 1, "the file without deletes stays at the ingest codec: {after:?}");
    assert_eq!(added.len(), 1, "{after:?}");
    assert!(matches!(after[kept[0]], Compression::ZSTD(_)));
    assert!(matches!(after[added[0]], Compression::ZSTD(_)));
    assert_eq!(scan_rows(&env, None).await, before);
    check_all(&env).await;
}

#[tokio::test]
async fn compaction_encodes_zstd_level_3_ingest_keeps_level_1_v2() {
    compaction_encodes_zstd_level_3_ingest_keeps_level_1(FormatVersion::V2).await;
}

#[tokio::test]
async fn compaction_encodes_zstd_level_3_ingest_keeps_level_1_v3() {
    compaction_encodes_zstd_level_3_ingest_keeps_level_1(FormatVersion::V3).await;
}
