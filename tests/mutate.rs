//! Phase 3: MoR DELETE / UPDATE with deletion vectors (v3) and position delete files (v2),
//! index maintenance, stale pointers, conflicts.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::Reference;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataContentType, DataFileFormat, Datum, FormatVersion, Literal, NestedField, PrimitiveLiteral, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, ErrorKind, NamespaceIdent, TableCreation, TableIdent};
use iceberg_index_ext::{CatalogSwapCommitter, CommitInterceptor, InterceptingCommitter, RowFilter, TableChange, TableCommitter, UpdateFn};
use iceberg_index_ext::{
    CreateIndexOptions, DataCompactionOptions, IndexManager, IndexOrigin, IndexUse, IndexedQuery, Maintenance, RefreshOutcome, RowMutator, Selection, WriteMode,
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

async fn delete_file_formats(env: &Env) -> Vec<DataFileFormat> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    tasks
        .iter()
        .flat_map(|t| {
            t.deletes()
                .iter()
                .filter(|d| d.file_type == DataContentType::PositionDeletes)
                .map(|d| d.file_format)
        })
        .collect()
}

async fn delete_via_index_and_merge(version: FormatVersion, fmt: DataFileFormat) {
    let env = setup(version).await;
    append(&env, 0..3000, 1000).await;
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
    let m = mutator(&env);
    let k = ["user7@example.com", "user8@example.com"];

    // Delete id 7 and 1008 through the index.
    let o = m.delete(&env.ident, by_email(&k), Some(id_filter(|id| id == 7 || id == 1008))).await.unwrap();
    assert_eq!(o.rows, 2);
    assert_eq!(scan_rows(&env, Some(&k)).await, vec![(8, 80), (1007, 10070), (2007, 20070), (2008, 20080)]);
    let (got, stats) = lookup_rows(&env, &k).await;
    assert_eq!(got, scan_rows(&env, Some(&k)).await);
    assert_eq!(stats.deleted_rows, 2, "{stats:?}");
    assert_eq!(stats.catchup_files, 0, "index synced in the same commit: {stats:?}");

    // Second delete in the same file: DVs are merged (still one per data file).
    m.delete(&env.ident, by_email(&k), Some(id_filter(|id| id == 1007))).await.unwrap();
    assert_eq!(scan_rows(&env, Some(&k)).await, vec![(8, 80), (2007, 20070), (2008, 20080)]);
    assert_eq!(lookup_rows(&env, &k).await.0, scan_rows(&env, Some(&k)).await);
    let formats = delete_file_formats(&env).await;
    assert!(formats.iter().all(|f| *f == fmt), "{formats:?}");
    if fmt == DataFileFormat::Puffin {
        // files 1 and 2 each have exactly one DV
        assert_eq!(formats.len(), 2, "{formats:?}");
    }
    // Total rows.
    assert_eq!(scan_rows(&env, None).await.len(), 3000 - 3);

    // Refresh after our own commits is a no-op.
    let r = IndexManager::new(env.catalog.clone()).refresh_index(&env.ident, "idx_email").await.unwrap();
    assert_eq!(r, RefreshOutcome::UpToDate);
}

#[tokio::test]
async fn delete_v3_deletion_vectors() {
    delete_via_index_and_merge(FormatVersion::V3, DataFileFormat::Puffin).await;
}

#[tokio::test]
async fn delete_v2_position_deletes() {
    delete_via_index_and_merge(FormatVersion::V2, DataFileFormat::Parquet).await;
}

async fn update_maintains_index(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..2000, 500).await;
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
    let m = mutator(&env);
    let k = ["user3@example.com"];
    let o = m.update(&env.ident, by_email(&k), None, add_amount(1)).await.unwrap();
    assert_eq!(o.rows, 2);
    assert_eq!(o.index_entries, 2);
    assert_eq!(scan_rows(&env, Some(&k)).await, vec![(3, 31), (1003, 10031)]);
    let (got, stats) = lookup_rows(&env, &k).await;
    assert_eq!(got, vec![(3, 31), (1003, 10031)]);
    assert_eq!(stats.catchup_files, 0, "{stats:?}");
    assert_eq!(stats.deleted_rows, 2, "old versions filtered: {stats:?}");

    // Update of the indexed column itself: new key findable, old key gone.
    let set_email: UpdateFn = Arc::new(|b: &RecordBatch| {
        let mut cols = b.columns().to_vec();
        let i = b.schema().index_of("email").unwrap();
        cols[i] = Arc::new(StringArray::from(vec!["moved@example.com"; b.num_rows()]));
        Ok(RecordBatch::try_new(b.schema(), cols).unwrap())
    });
    m.update(&env.ident, by_email(&k), Some(id_filter(|id| id == 1003)), set_email).await.unwrap();
    assert_eq!(lookup_rows(&env, &k).await.0, vec![(3, 31)]);
    assert_eq!(lookup_rows(&env, &["moved@example.com"]).await.0, vec![(1003, 10031)]);
    assert_eq!(scan_rows(&env, Some(&["moved@example.com"])).await, vec![(1003, 10031)]);
    assert_eq!(scan_rows(&env, None).await.len(), 2000);
}

#[tokio::test]
async fn update_v3_maintains_index() {
    update_maintains_index(FormatVersion::V3).await;
}

#[tokio::test]
async fn update_v2_maintains_index() {
    update_maintains_index(FormatVersion::V2).await;
}

#[tokio::test]
async fn predicate_delete_without_index_and_lagging_index() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..1000, 250).await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(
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
    // Unindexed append → index lags; mutation must not advance it.
    append(&env, 1000..1200, 200).await;
    let m = mutator(&env);
    let o = m
        .delete(&env.ident, Selection::Predicate(Reference::new("amount").less_than(Datum::long(50))), None)
        .await
        .unwrap();
    assert_eq!(o.rows, 5);
    let k = ["user1@example.com", "user4@example.com", "user5@example.com"];
    assert_eq!(scan_rows(&env, Some(&k)).await, vec![(5, 50), (1001, 10010), (1004, 10040), (1005, 10050)]);
    let (got, stats) = lookup_rows(&env, &k).await;
    assert_eq!(got, scan_rows(&env, Some(&k)).await);
    assert_eq!(stats.catchup_files, 1, "{stats:?}");
    // Refresh still works incrementally (the delete snapshot is a descendant).
    let r = mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    assert!(matches!(r, RefreshOutcome::Incremental { .. }), "{r:?}");
    assert_eq!(lookup_rows(&env, &k).await.0, scan_rows(&env, Some(&k)).await);

    // Delete everything.
    let o = m.delete(&env.ident, Selection::All, None).await.unwrap();
    assert_eq!(o.rows, 1200 - 5);
    assert!(scan_rows(&env, None).await.is_empty());
    assert!(lookup_rows(&env, &k).await.0.is_empty());
    // Nothing left to delete.
    assert_eq!(m.delete(&env.ident, Selection::All, None).await.unwrap().rows, 0);
}

fn hooked(catalog: Arc<dyn Catalog>, hook: impl CommitInterceptor + 'static) -> Arc<dyn TableCommitter> {
    Arc::new(InterceptingCommitter::new(Arc::new(CatalogSwapCommitter::new(catalog)), Arc::new(hook)))
}

/// Commits an unrelated append before the first real commit, forcing one conflict + retry.
#[derive(Debug)]
struct Racing {
    raced: std::sync::atomic::AtomicBool,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

#[async_trait::async_trait]
impl CommitInterceptor for Racing {
    async fn before_commit(&self, _changes: &[TableChange]) -> iceberg::Result<()> {
        if !self.raced.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let env_like = Env {
                _dir: tempfile::tempdir().unwrap(),
                catalog: self.catalog.clone(),
                ident: self.ident.clone(),
            };
            append(&env_like, 5100..5110, 10).await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn conflict_is_retried() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..100, 100).await;
    let files_before = warehouse_table_files(&env);
    let racing = Racing {
        raced: false.into(),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let o = m.delete(&env.ident, by_email(&["user1@example.com"]), None).await.unwrap();
    assert_eq!(o.attempts, 2);
    assert_eq!(o.rows, 1);
    assert!(o.snapshot_id.is_some(), "{o:?}");
    assert_eq!(scan_rows(&env, Some(&["user1@example.com"])).await, vec![]);
    assert_eq!(scan_rows(&env, None).await.len(), 99 + 10);
    // Concurrent append plus the reused deletion vector. A replan would write the delete again.
    assert_eq!(warehouse_table_files(&env), files_before + 2);

    // With retries disabled the conflict surfaces.
    let racing = Racing {
        raced: false.into(),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing)).with_max_attempts(1);
    let e = m.delete(&env.ident, by_email(&["user2@example.com"]), None).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::CatalogCommitConflicts);
}

/// A concurrent rewrite of the same data files is not disjoint, so the delete is re-planned.
/// The deleted key stays gone. A rebase of the first delete onto the removed files would leave it.
#[tokio::test]
async fn overlapping_conflict_is_replanned() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..20, 20).await;
    let racing = Rewriting {
        raced: false.into(),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let o = m.delete(&env.ident, Selection::All, Some(id_filter(|id| id == 1))).await.unwrap();
    assert_eq!(o.attempts, 2);
    assert_eq!(o.rows, 1);
    assert!(o.snapshot_id.is_some(), "{o:?}");
    assert!(scan_rows(&env, Some(&["user1@example.com"])).await.is_empty());
    assert_eq!(scan_rows(&env, None).await.len(), 19);
}

/// Rewrites every current data file before the caller's commit, so the caller's files are gone.
#[derive(Debug)]
struct Rewriting {
    raced: std::sync::atomic::AtomicBool,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

#[async_trait::async_trait]
impl CommitInterceptor for Rewriting {
    async fn before_commit(&self, _changes: &[TableChange]) -> iceberg::Result<()> {
        if !self.raced.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let inner = RowMutator::new(self.catalog.clone(), Arc::new(CatalogSwapCommitter::new(self.catalog.clone())));
            inner.update(&self.ident, Selection::All, None, add_amount(0)).await?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn stale_pointers_after_rewrite_are_dropped() {
    // Simulate compaction: rewrite all rows into new files and delete the old ones with a
    // DV covering every row; the index still points at the old files.
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..500, 250).await;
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
    let m = mutator(&env);
    let o = m.update(&env.ident, Selection::All, None, add_amount(0)).await.unwrap();
    assert_eq!(o.rows, 500);
    let k = ["user42@example.com"];
    let (got, stats) = lookup_rows(&env, &k).await;
    assert_eq!(got, vec![(42, 420)]);
    assert_eq!(stats.deleted_rows, 1, "{stats:?}");
    assert_eq!(scan_rows(&env, None).await.len(), 500);
}

#[cfg(feature = "rest-multi-commit")]
#[tokio::test]
async fn rest_commit_request_shape_and_status_mapping() {
    use iceberg::{TableRequirement, TableUpdate};
    use iceberg_index_ext::RestCommitter;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let change = TableChange {
        ident: TableIdent::new(NamespaceIdent::new("ns".into()), "t".into()),
        requirements: vec![TableRequirement::RefSnapshotIdMatch {
            r#ref: "main".into(),
            snapshot_id: Some(5),
        }],
        updates: vec![TableUpdate::SetProperties {
            updates: HashMap::from([("a".into(), "b".into())]),
        }],
    };
    let body = RestCommitter::request_body(std::slice::from_ref(&change)).unwrap();
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["table-changes"][0]["identifier"]["namespace"][0], "ns");
    assert_eq!(v["table-changes"][0]["requirements"][0]["type"], "assert-ref-snapshot-id");
    assert_eq!(v["table-changes"][0]["requirements"][0]["snapshot-id"], 5);
    assert_eq!(v["table-changes"][0]["updates"][0]["action"], "set-properties");

    // Minimal HTTP server: first request 204, second 409.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let mut seen = vec![];
        for status in ["204 No Content", "409 Conflict"] {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 65536];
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
            seen.push(String::from_utf8_lossy(&buf[..n]).to_string());
            let resp = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
            s.write_all(resp.as_bytes()).await.unwrap();
        }
        seen
    });
    let c = RestCommitter::new(&format!("http://{addr}"), Some("wh")).with_token("tok").with_retries(0);
    assert!(c.url().ends_with("/v1/wh/transactions/commit"));
    c.commit(vec![change.clone()]).await.unwrap();
    let e = c.commit(vec![change]).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::CatalogCommitConflicts);
    let seen = server.await.unwrap();
    assert!(seen[0].starts_with("POST /v1/wh/transactions/commit"), "{}", seen[0]);
    let lower = seen[0].to_ascii_lowercase();
    assert!(lower.contains("idempotency-key:"));
    assert!(lower.contains("authorization: bearer tok"));
}

/// Applies the commit and then reports a failure (lost response).
#[derive(Debug)]
struct LostResponse {
    conflict: bool,
}

#[async_trait::async_trait]
impl CommitInterceptor for LostResponse {
    async fn after_commit(&self, _changes: &[TableChange], result: iceberg::Result<()>) -> iceberg::Result<()> {
        result?;
        let kind = if self.conflict {
            ErrorKind::CatalogCommitConflicts
        } else {
            ErrorKind::Unexpected
        };
        Err(iceberg::Error::new(kind, "response lost"))
    }
}

#[tokio::test]
async fn applied_commit_with_error_is_not_reapplied() {
    for conflict in [true, false] {
        let env = setup(FormatVersion::V3).await;
        append(&env, 0..100, 100).await;
        let c = LostResponse { conflict };
        let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), c));
        let o = m.update(&env.ident, by_email(&["user1@example.com"]), None, add_amount(1)).await.unwrap();
        assert_eq!((o.rows, o.attempts), (1, 1));
        // Exactly one increment despite the error.
        assert_eq!(scan_rows(&env, Some(&["user1@example.com"])).await, vec![(1, 11)]);
    }
}

#[tokio::test]
async fn swap_committer_detects_concurrent_transaction() {
    let env = setup(FormatVersion::V3).await;
    let t = append(&env, 0..10, 10).await;
    let mut snap = iceberg_index_ext::SnapshotBuilder::new(&t);
    snap.set_summary_property("x", "y");
    let change = snap.build().await.unwrap();
    // A normal Transaction commits in between (moves the metadata location, not `main`).
    let tx = Transaction::new(&t);
    let tx = tx.update_table_properties().set("k".into(), "v".into()).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
    let e = CatalogSwapCommitter::new(env.catalog.clone()).commit(vec![change.clone()]).await;
    // The change is staged on fresh metadata, so it applies cleanly and keeps the property.
    e.unwrap();
    let t = env.catalog.load_table(&env.ident).await.unwrap();
    assert_eq!(t.metadata().properties().get("k").map(String::as_str), Some("v"));
    // Replaying the same change now fails its ref requirement.
    let e = CatalogSwapCommitter::new(env.catalog.clone()).commit(vec![change]).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::CatalogCommitConflicts);
}

/// Commit an equality delete file on `id` deleting `ids` (not through the index path).
async fn equality_delete(env: &Env, ids: &[i64]) {
    use iceberg::arrow::arrow_schema_to_schema;
    use iceberg::writer::base_writer::equality_delete_writer::{EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig};
    use iceberg_index_ext::SnapshotBuilder;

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

async fn equality_deletes_on_index_path(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..3000, 1000).await;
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
    let k = ["user7@example.com", "user8@example.com", "user9@example.com"];
    // Another engine writes equality deletes on `id` (the index is not told).
    equality_delete(&env, &[7, 2008, 999_999]).await;
    let expected = scan_rows(&env, Some(&k)).await;
    assert_eq!(expected.len(), 9 - 2);

    // Lookup: point reads apply the equality deletes (no scan fallback).
    let (got, stats) = lookup_rows(&env, &k).await;
    assert_eq!(got, expected);
    assert_eq!(stats.fallback_files, 0, "{stats:?}");
    assert_eq!(stats.catchup_files, 0, "{stats:?}");
    assert_eq!(stats.deleted_rows, 2, "{stats:?}");
    assert!(stats.point_read_files >= 3, "{stats:?}");

    // Mutation through the index: rows already removed by equality deletes are not targets.
    let m = mutator(&env);
    let o = m.delete(&env.ident, by_email(&k), Some(id_filter(|id| id < 2000))).await.unwrap();
    assert_eq!(o.rows, 5, "ids 8, 9, 1007, 1008, 1009 (7 is already eq-deleted): {o:?}");
    let o = m.update(&env.ident, by_email(&k), None, add_amount(1)).await.unwrap();
    assert_eq!(o.rows, 2, "{o:?}"); // 2007, 2009 (2008 eq-deleted)
    let expected = scan_rows(&env, Some(&k)).await;
    assert_eq!(expected, vec![(2007, 20071), (2009, 20091)]);
    assert_eq!(lookup_rows(&env, &k).await.0, expected);
    assert_eq!(scan_rows(&env, None).await.len(), 3000 - 2 - 5);
}

#[tokio::test]
async fn equality_deletes_on_index_path_v2() {
    equality_deletes_on_index_path(FormatVersion::V2).await;
}

#[tokio::test]
async fn equality_deletes_on_index_path_v3() {
    equality_deletes_on_index_path(FormatVersion::V3).await;
}

/// The per-snapshot plan cache: the base plan hits across keys on one snapshot, the index
/// plan hits when the keys hash to the same buckets, a new snapshot misses, and file-bounds
/// pruning only skips files that cannot match.
async fn plan_cache_matches_scan(version: FormatVersion) {
    let env = setup(version).await;
    // ids 0..3000 in files of 1000 rows; emails are user{id % 1000}, so every file spans
    // user0..user999 and stats cannot prune by email. Prune by id instead (see below).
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
    let q = IndexedQuery::new(env.catalog.clone());
    let get = |k: Vec<&'static str>, proj: Option<&'static [&'static str]>| {
        let q = &q;
        let env = &env;
        async move {
            let d: Vec<Datum> = k.iter().map(|s| Datum::string(*s)).collect();
            q.get_by_keys(&env.ident, "email", &d, proj).await.unwrap()
        }
    };

    let r = get(vec!["user7@example.com"], Some(&["id", "amount"])).await;
    assert!(!r.stats.plan_cached && !r.stats.index_plan_cached, "{:?}", r.stats);
    // One hit per file, not the whole bucket: the index predicate and bucket prune both applied.
    assert_eq!(r.stats.index_hits, 3, "{:?}", r.stats);
    assert_eq!(rows(&r.batches), scan_rows(&env, Some(&["user7@example.com"])).await);
    let again = get(vec!["user7@example.com"], Some(&["id"])).await;
    assert!(again.stats.plan_cached && again.stats.index_plan_cached, "same buckets: {:?}", again.stats);
    let r = get(vec!["user8@example.com", "user9@example.com"], None).await;
    assert!(r.stats.plan_cached, "same snapshot: {:?}", r.stats);
    assert_eq!(r.schema.fields().len(), 3);
    assert_eq!(rows(&r.batches), scan_rows(&env, Some(&["user8@example.com", "user9@example.com"])).await);

    // Append (index lags): new snapshot misses, new rows are found by catch-up.
    append(&env, 3000..4000, 1000).await;
    // The plan is built incrementally from the cached parent plan (append-only chain).
    let r = get(vec!["user7@example.com"], Some(&["id", "amount"])).await;
    assert!(!r.stats.plan_cached && r.stats.plan_incremental, "{:?}", r.stats);
    assert_eq!(r.stats.catchup_files, 1, "{:?}", r.stats);
    assert_eq!(rows(&r.batches), scan_rows(&env, Some(&["user7@example.com"])).await);
    assert_eq!(rows(&r.batches).len(), 4);

    // Delete through the mutator: new snapshot, deleted rows absent.
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    let o = mutator(&env)
        .delete(&env.ident, by_email(&["user7@example.com"]), Some(id_filter(|id| id == 1007)))
        .await
        .unwrap();
    assert_eq!(o.rows, 1);
    // A delete is applied onto the cached plan: only the manifests that snapshot added are read.
    let r = get(vec!["user7@example.com"], Some(&["id", "amount"])).await;
    assert!(!r.stats.plan_cached && r.stats.plan_incremental, "{:?}", r.stats);
    assert_eq!(r.stats.stale_pointers, 0, "{:?}", r.stats);
    assert_eq!(rows(&r.batches), vec![(7, 70), (2007, 20070), (3007, 30070)]);
    assert_eq!(rows(&r.batches), scan_rows(&env, Some(&["user7@example.com"])).await);
    let r = get(vec!["user7@example.com"], Some(&["id", "amount"])).await;
    assert!(r.stats.plan_cached, "{:?}", r.stats);
    assert_eq!(rows(&r.batches), vec![(7, 70), (2007, 20070), (3007, 30070)]);

    // A second delete replaces the v3 deletion vector and adds another v2 position delete.
    let o = mutator(&env)
        .delete(&env.ident, by_email(&["user7@example.com"]), Some(id_filter(|id| id == 7)))
        .await
        .unwrap();
    assert_eq!(o.rows, 1);
    let r = get(vec!["user7@example.com"], Some(&["id", "amount"])).await;
    assert!(r.stats.plan_incremental, "{:?}", r.stats);
    assert_eq!(rows(&r.batches), vec![(2007, 20070), (3007, 30070)]);
    assert_eq!(rows(&r.batches), scan_rows(&env, Some(&["user7@example.com"])).await);

    // Two appends after a cached plan whose key bounds were loaded: the incremental plan
    // keeps the deletes of old files, carries the bounds over, and prunes catch-up by them.
    append(&env, 4000..5000, 1000).await;
    let r = get(vec!["user7@example.com"], Some(&["id", "amount"])).await; // loads bounds
    assert!(r.stats.plan_incremental, "{:?}", r.stats);
    append(&env, 5000..6000, 1000).await;
    append(&env, 6000..7000, 1000).await;
    let r = get(vec!["user7@example.com", "user8@example.com"], None).await;
    assert!(r.stats.plan_incremental, "{:?}", r.stats);
    assert_eq!(r.stats.catchup_files, 3, "{:?}", r.stats);
    assert_eq!(rows(&r.batches), scan_rows(&env, Some(&["user7@example.com", "user8@example.com"])).await);
    assert!(!rows(&r.batches).contains(&(1007, 10070)));
    // Full plan of the same snapshot on a fresh engine returns the same rows.
    let fresh = IndexedQuery::new(env.catalog.clone());
    let d = [Datum::string("user7@example.com"), Datum::string("user8@example.com")];
    let f = fresh.get_by_keys(&env.ident, "email", &d, None).await.unwrap();
    assert!(!f.stats.plan_incremental, "{:?}", f.stats);
    assert_eq!(rows(&f.batches), rows(&r.batches));
}

#[tokio::test]
async fn plan_cache_matches_scan_v2() {
    plan_cache_matches_scan(FormatVersion::V2).await;
}

#[tokio::test]
async fn plan_cache_matches_scan_v3() {
    plan_cache_matches_scan(FormatVersion::V3).await;
}

/// File-bounds pruning of catch-up files on the cached plan: an index on `id` (whose files
/// have disjoint id ranges), with uncovered files. Keys outside a file's bounds skip it; keys
/// exactly on a bound are found.
async fn plan_cache_bounds_pruning(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..1000, 1000).await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(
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
    // Three uncovered files: ids 1000..1999, 2000..2999, 3000..3999.
    append(&env, 1000..4000, 1000).await;
    let q = IndexedQuery::new(env.catalog.clone());
    let scan = |keys: Vec<i64>| {
        let env = &env;
        async move {
            let table = env.catalog.load_table(&env.ident).await.unwrap();
            let batches: Vec<RecordBatch> = table
                .scan()
                .select(["id", "amount"])
                .with_filter(Reference::new("id").is_in(keys.into_iter().map(Datum::long)))
                .build()
                .unwrap()
                .to_arrow()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            rows(&batches)
        }
    };
    let cases: [(Vec<i64>, usize); 5] = [
        (vec![5], 0),              // covered file only
        (vec![1000], 1),           // lower bound of file 2
        (vec![2999, 3000], 2),     // upper bound of file 3, lower bound of file 4
        (vec![3999, 5000, -1], 1), // upper bound of file 4, keys outside every file
        (vec![999_999], 0),        // beyond every file
    ];
    for (keys, catchup) in cases {
        let d: Vec<Datum> = keys.iter().map(|k| Datum::long(*k)).collect();
        let r = q.get_by_keys(&env.ident, "id", &d, Some(&["id", "amount"])).await.unwrap();
        assert!(r.stats.used_index, "{:?}", r.stats);
        assert_eq!(r.stats.catchup_files, catchup, "{keys:?}: {:?}", r.stats);
        assert_eq!(rows(&r.batches), scan(keys.clone()).await, "{keys:?}");
    }
}

#[tokio::test]
async fn plan_cache_bounds_pruning_v2() {
    plan_cache_bounds_pruning(FormatVersion::V2).await;
}

#[tokio::test]
async fn plan_cache_bounds_pruning_v3() {
    plan_cache_bounds_pruning(FormatVersion::V3).await;
}

/// `_file`/`_pos` from the cached plan: several mutations through one `RowMutator` (which
/// keeps its plan cache) delete exactly the targeted rows, including after a catch-up read.
async fn plan_cache_positions_for_dml(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..2000, 500).await;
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
    append(&env, 2000..3000, 500).await; // uncovered: `_pos` comes from the scan reader
    let m = mutator(&env);
    let k = ["user5@example.com", "user6@example.com"];
    let o = m.delete(&env.ident, by_email(&k), Some(id_filter(|id| id == 5 || id == 2006))).await.unwrap();
    assert_eq!(o.rows, 2);
    let o = m
        .update(&env.ident, by_email(&k), Some(id_filter(|id| id == 1005 || id == 2005)), add_amount(1))
        .await
        .unwrap();
    assert_eq!(o.rows, 2);
    let expected = vec![(6, 60), (1005, 10051), (1006, 10060), (2005, 20051)];
    assert_eq!(scan_rows(&env, Some(&k)).await, expected);
    assert_eq!(lookup_rows(&env, &k).await.0, expected);
    assert_eq!(scan_rows(&env, None).await.len(), 3000 - 2);
}

#[tokio::test]
async fn plan_cache_positions_for_dml_v2() {
    plan_cache_positions_for_dml(FormatVersion::V2).await;
}

#[tokio::test]
async fn plan_cache_positions_for_dml_v3() {
    plan_cache_positions_for_dml(FormatVersion::V3).await;
}

/// A cached plan extended across an equality delete, then across a delete plus compaction
/// (`replace`) with no lookup in between. Both results match a filtered scan, including on a
/// fresh engine that plans the snapshot in full.
async fn plan_cache_delete_and_replace(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..2000, 1000).await;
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
    let q = IndexedQuery::new(env.catalog.clone());
    let one = [Datum::string("user4@example.com")];
    let r = q.get_by_keys(&env.ident, "email", &one, Some(&["id", "amount"])).await.unwrap();
    assert!(!r.stats.plan_cached, "{:?}", r.stats);

    equality_delete(&env, &[4, 1004]).await;
    let r = q.get_by_keys(&env.ident, "email", &one, Some(&["id", "amount"])).await.unwrap();
    assert!(r.stats.plan_incremental, "equality delete: {:?}", r.stats);
    assert_eq!(rows(&r.batches), scan_rows(&env, Some(&["user4@example.com"])).await);
    assert!(rows(&r.batches).is_empty(), "{:?}", rows(&r.batches));

    mutator(&env).delete(&env.ident, by_email(&["user5@example.com"]), None).await.unwrap();
    Maintenance::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())))
        .compact_data_files(&env.ident, DataCompactionOptions::default())
        .await
        .unwrap();
    let keys = [Datum::string("user5@example.com"), Datum::string("user6@example.com")];
    let r = q.get_by_keys(&env.ident, "email", &keys, Some(&["id", "amount"])).await.unwrap();
    assert!(r.stats.plan_incremental, "delete+replace: {:?}", r.stats);
    assert_eq!(rows(&r.batches), scan_rows(&env, Some(&["user5@example.com", "user6@example.com"])).await);
    assert!(rows(&r.batches).iter().all(|(id, _)| *id != 5 && *id != 1005), "{:?}", rows(&r.batches));
    let fresh = IndexedQuery::new(env.catalog.clone());
    let full = fresh.get_by_keys(&env.ident, "email", &keys, Some(&["id", "amount"])).await.unwrap();
    assert!(!full.stats.plan_incremental, "{:?}", full.stats);
    assert_eq!(rows(&full.batches), rows(&r.batches));
}

#[tokio::test]
async fn plan_cache_delete_and_replace_v2() {
    plan_cache_delete_and_replace(FormatVersion::V2).await;
}

#[tokio::test]
async fn plan_cache_delete_and_replace_v3() {
    plan_cache_delete_and_replace(FormatVersion::V3).await;
}

/// Adding a column does not make a snapshot. The next append's snapshot carries the new schema,
/// and the cached plan is rebound to it instead of being planned from scratch.
async fn plan_cache_schema_append(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..1000, 1000).await;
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
    let q = IndexedQuery::new(env.catalog.clone());
    let keys = [Datum::string("user3@example.com")];
    let r = q.get_by_keys(&env.ident, "email", &keys, Some(&["id", "amount"])).await.unwrap();
    assert!(!r.stats.plan_cached, "{:?}", r.stats);

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tx = Transaction::new(&table);
    let tx = tx
        .update_schema()
        .add_column(iceberg::transaction::AddColumn::optional("note", Type::Primitive(PrimitiveType::String)))
        .apply(tx)
        .unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
    append_with_note(&env, 1000..1500, "fresh").await;

    let r = q.get_by_keys(&env.ident, "email", &keys, Some(&["id", "amount", "note"])).await.unwrap();
    assert!(r.stats.plan_incremental, "{:?}", r.stats);
    assert_eq!(r.stats.catchup_files, 1, "{:?}", r.stats);
    assert_eq!(note_rows(&r.batches), scan_notes(&env, &["user3@example.com"]).await);
}

#[tokio::test]
async fn plan_cache_schema_append_v2() {
    plan_cache_schema_append(FormatVersion::V2).await;
}

#[tokio::test]
async fn plan_cache_schema_append_v3() {
    plan_cache_schema_append(FormatVersion::V3).await;
}

async fn append_with_note(env: &Env, ids: std::ops::Range<i64>, note: &str) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let ids: Vec<i64> = ids.collect();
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
            Arc::new(Int64Array::from(ids.clone())) as ArrayRef,
            Arc::new(StringArray::from(ids.iter().map(|i| email(*i)).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(ids.iter().map(|i| i * 10).collect::<Vec<_>>())),
            Arc::new(StringArray::from(vec![note.to_string(); ids.len()])),
        ],
    )
    .unwrap();
    w.write(batch).await.unwrap();
    let files = w.close().await.unwrap();
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

fn note_rows(batches: &[RecordBatch]) -> Vec<(i64, i64, Option<String>)> {
    let mut v = Vec::new();
    for b in batches {
        let id = col_i64(b, "id");
        let amount = col_i64(b, "amount");
        let note = b.column_by_name("note").unwrap().as_any().downcast_ref::<StringArray>().unwrap().clone();
        for i in 0..b.num_rows() {
            v.push((id.value(i), amount.value(i), note.is_valid(i).then(|| note.value(i).to_string())));
        }
    }
    v.sort();
    v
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

async fn index_id(env: &Env) {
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
}

async fn scan_ids(env: &Env, keys: Option<&[i64]>) -> Vec<(i64, i64)> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let mut b = table.scan().select(["id", "amount"]);
    if let Some(k) = keys {
        b = b.with_filter(Reference::new("id").is_in(k.iter().copied().map(Datum::long)));
    }
    let batches: Vec<RecordBatch> = b.build().unwrap().to_arrow().await.unwrap().try_collect().await.unwrap();
    rows(&batches)
}

async fn lookup_ids(env: &Env, keys: &[i64]) -> Vec<(i64, i64)> {
    let q = IndexedQuery::new(env.catalog.clone());
    let k: Vec<Datum> = keys.iter().copied().map(Datum::long).collect();
    let r = q.get_by_keys(&env.ident, "id", &k, Some(&["id", "amount"])).await.unwrap();
    rows(&r.batches)
}

async fn live_data_paths(env: &Env) -> Vec<String> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut paths: Vec<_> = tasks.iter().map(|t| t.data_file_path().to_string()).collect();
    paths.sort();
    paths.dedup();
    paths
}

async fn delete_count(env: &Env) -> usize {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut paths = std::collections::BTreeSet::new();
    for t in &tasks {
        for d in t.deletes() {
            paths.insert(d.file_path.clone());
        }
    }
    paths.len()
}

async fn write_rows_append_matches_scan(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..4, 10).await;
    index_id(&env).await;
    let m = mutator(&env);
    let batch = id_batch(&env, &[(4, "user4@example.com", 40), (5, "user5@example.com", 50)]).await;
    let o = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
    assert!(o.index_entries > 0, "{o:?}");
    assert_eq!(o.rows, 2);
    assert!(o.snapshot_id.is_some(), "{o:?}");
    assert_eq!(scan_ids(&env, None).await, vec![(0, 0), (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)]);
    assert_eq!(lookup_ids(&env, &[4, 5]).await, scan_ids(&env, Some(&[4, 5])).await);
}

async fn write_rows_merge_on_read(version: FormatVersion, fmt: DataFileFormat) {
    let env = setup(version).await;
    append(&env, 0..4, 10).await;
    index_id(&env).await;
    let m = mutator(&env);
    let batch = id_batch(&env, &[(1, "replaced@example.com", 999), (9, "new@example.com", 90)]).await;
    let o = m.write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch]).await.unwrap();
    assert!(o.index_entries > 0, "{o:?}");
    assert_eq!(o.rows, 2);
    assert!(o.snapshot_id.is_some(), "{o:?}");
    let expect = vec![(0, 0), (1, 999), (2, 20), (3, 30), (9, 90)];
    assert_eq!(scan_ids(&env, None).await, expect);
    assert_eq!(lookup_ids(&env, &[0, 1, 2, 3, 9]).await, scan_ids(&env, Some(&[0, 1, 2, 3, 9])).await);
    let formats = delete_file_formats(&env).await;
    assert!(!formats.is_empty());
    assert!(formats.iter().all(|f| *f == fmt), "{formats:?}");
}

async fn write_rows_merge_on_read_insert_only_matches_scan(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..4, 10).await;
    index_id(&env).await;
    let m = mutator(&env);
    let batch = id_batch(&env, &[(8, "user8@example.com", 80), (9, "user9@example.com", 90)]).await;
    let o = m.write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch]).await.unwrap();
    assert!(o.index_entries > 0, "{o:?}");
    assert_eq!(o.rows, 2);
    let expect = vec![(0, 0), (1, 10), (2, 20), (3, 30), (8, 80), (9, 90)];
    assert_eq!(scan_ids(&env, None).await, expect);
    assert_eq!(lookup_ids(&env, &[0, 1, 2, 3, 8, 9]).await, scan_ids(&env, Some(&[0, 1, 2, 3, 8, 9])).await);
}

async fn write_rows_merge_on_write(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..4, 10).await;
    index_id(&env).await;
    let before = live_data_paths(&env).await;
    assert_eq!(before.len(), 1, "{before:?}");
    let m = mutator(&env);
    let batch = id_batch(&env, &[(1, "replaced@example.com", 999), (9, "new@example.com", 90)]).await;
    let o = m.write_rows(&env.ident, WriteMode::MergeOnWrite, Some("id"), vec![batch]).await.unwrap();
    assert!(o.index_entries > 0, "{o:?}");
    assert_eq!(o.rows, 2);
    assert!(o.snapshot_id.is_some(), "{o:?}");
    let expect = vec![(0, 0), (1, 999), (2, 20), (3, 30), (9, 90)];
    assert_eq!(scan_ids(&env, None).await, expect);
    assert_eq!(lookup_ids(&env, &[0, 1, 2, 3, 9]).await, scan_ids(&env, Some(&[0, 1, 2, 3, 9])).await);
    let after = live_data_paths(&env).await;
    assert!(
        after.iter().all(|p| !before.contains(p)),
        "old path still live: before={before:?} after={after:?}"
    );
    assert_eq!(delete_count(&env).await, 0);
}

async fn write_rows_mor_across_two_files_keeps_replacements(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..4, 10).await;
    append(&env, 4..8, 10).await;
    index_id(&env).await;
    assert_eq!(live_data_paths(&env).await.len(), 2);
    let m = mutator(&env);
    let batch = id_batch(
        &env,
        &[
            (1, "replaced-a@example.com", 111),
            (5, "replaced-b@example.com", 555),
            (9, "new@example.com", 90),
        ],
    )
    .await;
    m.write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch]).await.unwrap();
    let expect = vec![(0, 0), (1, 111), (2, 20), (3, 30), (4, 40), (5, 555), (6, 60), (7, 70), (9, 90)];
    assert_eq!(scan_ids(&env, None).await, expect);
    assert_eq!(lookup_ids(&env, &[1, 5, 9]).await, scan_ids(&env, Some(&[1, 5, 9])).await);
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut referenced = Vec::new();
    for t in &tasks {
        for d in t.deletes() {
            if d.file_type == iceberg::spec::DataContentType::PositionDeletes {
                referenced.push(d.referenced_data_file.clone());
            }
        }
    }
    if version == FormatVersion::V2 {
        assert!(!referenced.is_empty(), "expected position deletes");
        assert!(
            referenced.iter().all(|r| r.is_some()),
            "position deletes must name one data file: {referenced:?}"
        );
    }
}

async fn write_rows_lagging_index_is_not_advanced(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..4, 10).await;
    index_id(&env).await;
    append(&env, 4..6, 10).await;
    let m = mutator(&env);
    let batch = id_batch(&env, &[(6, "user6@example.com", 60)]).await;
    let o = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
    assert_eq!(o.index_entries, 0, "{o:?}");
    assert_eq!(lookup_ids(&env, &[6]).await, scan_ids(&env, Some(&[6])).await);
    assert_eq!(lookup_ids(&env, &[0, 4]).await, scan_ids(&env, Some(&[0, 4])).await);
}

/// Merge-on-write with no scratch ceiling rewrites the key and keeps scan equal to lookup.
async fn i09_char_mow_without_ceiling(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..4, 10).await;
    index_id(&env).await;
    let m = mutator(&env);
    let batch = id_batch(&env, &[(1, "replaced@example.com", 999)]).await;
    let o = m.write_rows(&env.ident, WriteMode::MergeOnWrite, Some("id"), vec![batch]).await.unwrap();
    assert_eq!(o.attempts, 1, "{o:?}");
    let expect = vec![(0, 0), (1, 999), (2, 20), (3, 30)];
    assert_eq!(scan_ids(&env, None).await, expect);
    assert_eq!(lookup_ids(&env, &[0, 1, 2, 3]).await, scan_ids(&env, Some(&[0, 1, 2, 3])).await);
}

#[tokio::test]
async fn i09_char_mow_without_ceiling_v2() {
    i09_char_mow_without_ceiling(FormatVersion::V2).await;
}

#[tokio::test]
async fn i09_char_mow_without_ceiling_v3() {
    i09_char_mow_without_ceiling(FormatVersion::V3).await;
}

#[tokio::test]
async fn write_rows_v2() {
    write_rows_append_matches_scan(FormatVersion::V2).await;
    write_rows_merge_on_read(FormatVersion::V2, DataFileFormat::Parquet).await;
    write_rows_merge_on_read_insert_only_matches_scan(FormatVersion::V2).await;
    write_rows_merge_on_write(FormatVersion::V2).await;
    write_rows_lagging_index_is_not_advanced(FormatVersion::V2).await;
    write_rows_mor_across_two_files_keeps_replacements(FormatVersion::V2).await;
}

#[tokio::test]
async fn write_rows_v3() {
    write_rows_append_matches_scan(FormatVersion::V3).await;
    write_rows_merge_on_read(FormatVersion::V3, DataFileFormat::Puffin).await;
    write_rows_merge_on_read_insert_only_matches_scan(FormatVersion::V3).await;
    write_rows_merge_on_write(FormatVersion::V3).await;
    write_rows_lagging_index_is_not_advanced(FormatVersion::V3).await;
    write_rows_mor_across_two_files_keeps_replacements(FormatVersion::V3).await;
}

#[tokio::test]
async fn write_rows_first_snapshot_indexes_empty_table() {
    let env = setup(FormatVersion::V3).await;
    index_id(&env).await;
    let m = mutator(&env);
    let batch = id_batch(&env, &[(1, "a@example.com", 10)]).await;
    let o = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
    assert!(o.index_entries > 0, "{o:?}");
    assert_eq!(o.attempts, 1);
    assert_eq!(lookup_ids(&env, &[1]).await, scan_ids(&env, Some(&[1])).await);
}

#[tokio::test]
async fn write_rows_empty_input_does_not_commit() {
    let env = setup(FormatVersion::V2).await;
    let o = mutator(&env).write_rows(&env.ident, WriteMode::Append, None, vec![]).await.unwrap();
    assert_eq!(o.rows, 0);
    assert_eq!(o.snapshot_id, None);
    assert_eq!(o.attempts, 0);
    assert!(env.catalog.load_table(&env.ident).await.unwrap().metadata().current_snapshot().is_none());
}

#[tokio::test]
async fn write_rows_merge_requires_an_index() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..2, 10).await;
    let batch = id_batch(&env, &[(0, "a@example.com", 1)]).await;
    let err = mutator(&env)
        .write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("index_required"), "{err}");
}

#[tokio::test]
async fn write_rows_rejects_duplicate_primary_key() {
    let env = setup(FormatVersion::V2).await;
    append(&env, 0..2, 10).await;
    index_id(&env).await;
    let batch = id_batch(&env, &[(1, "a@example.com", 1), (1, "b@example.com", 2)]).await;
    let err = mutator(&env)
        .write_rows(&env.ident, WriteMode::MergeOnWrite, Some("id"), vec![batch])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("duplicate primary key"), "{err}");
}

#[tokio::test]
async fn write_rows_conflict_is_retried() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..10, 10).await;
    let parquet_before = warehouse_table_files(&env);
    let racing = Racing {
        raced: false.into(),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let batch = id_batch(&env, &[(20, "n@example.com", 1)]).await;
    let o = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
    assert_eq!(o.attempts, 2);
    assert_eq!(o.rows, 1);
    assert!(o.snapshot_id.is_some(), "{o:?}");
    let all = scan_ids(&env, None).await;
    assert_eq!(all.iter().filter(|r| r.0 == 20).count(), 1);
    assert_eq!(all.len(), 21);
    // Concurrent append plus the reused seed file. A replan would write the seed a second time.
    assert_eq!(warehouse_table_files(&env), parquet_before + 2);
}

/// Inserts one more row for `id` into a new data file on the first commit call.
#[derive(Debug)]
struct SameKeyInsert {
    raced: std::sync::atomic::AtomicBool,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
    id: i64,
}

#[async_trait::async_trait]
impl CommitInterceptor for SameKeyInsert {
    async fn before_commit(&self, _changes: &[TableChange]) -> iceberg::Result<()> {
        if !self.raced.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let env_like = Env {
                _dir: tempfile::tempdir().unwrap(),
                catalog: self.catalog.clone(),
                ident: self.ident.clone(),
            };
            append(&env_like, self.id..self.id + 1, 1).await;
        }
        Ok(())
    }
}

fn same_key_insert(env: &Env, id: i64) -> Arc<dyn TableCommitter> {
    hooked(
        env.catalog.clone(),
        SameKeyInsert {
            raced: false.into(),
            catalog: env.catalog.clone(),
            ident: env.ident.clone(),
            id,
        },
    )
}

/// A same-key insert in another file is file-disjoint, so it must be planned again.
/// The concurrent row does not stay live, and the index matches the scan.
async fn i08_char_keyed_file_disjoint(version: FormatVersion) {
    let env = setup(version).await;
    append(&env, 0..4, 10).await;
    index_id(&env).await;

    let m = RowMutator::new(env.catalog.clone(), same_key_insert(&env, 1));
    let batch = id_batch(&env, &[(1, "replaced@example.com", 999)]).await;
    let o = m.write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch]).await.unwrap();
    assert_eq!(o.attempts, 2, "{o:?}");
    assert_eq!(scan_ids(&env, None).await, vec![(0, 0), (1, 999), (2, 20), (3, 30)]);
    assert_eq!(lookup_ids(&env, &[0, 1, 2, 3]).await, scan_ids(&env, Some(&[0, 1, 2, 3])).await);

    let env = setup(version).await;
    append(&env, 0..4, 10).await;
    index_id(&env).await;
    let m = RowMutator::new(env.catalog.clone(), same_key_insert(&env, 9));
    let batch = id_batch(&env, &[(9, "new@example.com", 90)]).await;
    let o = m.write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch]).await.unwrap();
    assert_eq!(o.attempts, 2, "{o:?}");
    assert_eq!(scan_ids(&env, Some(&[9])).await, vec![(9, 90)]);
    assert_eq!(lookup_ids(&env, &[9]).await, scan_ids(&env, Some(&[9])).await);

    let env = setup(version).await;
    append(&env, 0..4, 10).await;
    index_id(&env).await;
    let m = RowMutator::new(env.catalog.clone(), same_key_insert(&env, 1));
    let batch = id_batch(&env, &[(1, "replaced@example.com", 999)]).await;
    let o = m.write_rows(&env.ident, WriteMode::MergeOnWrite, Some("id"), vec![batch]).await.unwrap();
    assert_eq!(o.attempts, 2, "{o:?}");
    assert_eq!(scan_ids(&env, None).await, vec![(0, 0), (1, 999), (2, 20), (3, 30)]);
    assert_eq!(lookup_ids(&env, &[0, 1, 2, 3]).await, scan_ids(&env, Some(&[0, 1, 2, 3])).await);
    assert_eq!(delete_count(&env).await, 0);
}

#[tokio::test]
async fn i08_char_keyed_file_disjoint_v2() {
    i08_char_keyed_file_disjoint(FormatVersion::V2).await;
}

#[tokio::test]
async fn i08_char_keyed_file_disjoint_v3() {
    i08_char_keyed_file_disjoint(FormatVersion::V3).await;
}

/// A snapshot asserts the table uuid, `main`, the current schema id, and the default spec id.
#[tokio::test]
async fn i08_char_snapshot_requirements_are_uuid_and_ref() {
    use iceberg::TableRequirement;

    let env = setup(FormatVersion::V2).await;
    let table = append(&env, 0..2, 2).await;
    let schema_id = table.metadata().current_schema_id();
    let spec_id = table.metadata().default_partition_spec_id();
    let mut snap = iceberg_index_ext::SnapshotBuilder::new(&table);
    snap.set_summary_property("probe", "1");
    let change = snap.build().await.unwrap();
    assert_eq!(change.requirements.len(), 4, "{:?}", change.requirements);
    assert!(matches!(change.requirements[0], TableRequirement::UuidMatch { .. }));
    assert!(matches!(change.requirements[1], TableRequirement::RefSnapshotIdMatch { .. }));
    assert!(matches!(
        change.requirements[2],
        TableRequirement::CurrentSchemaIdMatch { current_schema_id } if current_schema_id == schema_id
    ));
    assert!(matches!(
        change.requirements[3],
        TableRequirement::DefaultSpecIdMatch { default_spec_id } if default_spec_id == spec_id
    ));
    let body = serde_json::to_value(&change.requirements).unwrap();
    assert_eq!(body[2]["type"], "assert-current-schema-id");
    assert_eq!(body[2]["current-schema-id"], schema_id);
    assert_eq!(body[3]["type"], "assert-default-spec-id");
    assert_eq!(body[3]["default-spec-id"], spec_id);
}

/// Records base-table requirements, and appends unrelated rows on the first commit.
#[derive(Debug)]
struct RecordRestage {
    base: TableIdent,
    catalog: Arc<dyn Catalog>,
    raced: std::sync::atomic::AtomicBool,
    seen: Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
}

#[async_trait::async_trait]
impl CommitInterceptor for RecordRestage {
    async fn before_commit(&self, changes: &[TableChange]) -> iceberg::Result<()> {
        if let Some(change) = changes.iter().find(|change| change.ident == self.base) {
            self.seen.lock().unwrap().push(serde_json::to_value(&change.requirements).unwrap());
        }
        if !self.raced.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let env_like = Env {
                _dir: tempfile::tempdir().unwrap(),
                catalog: self.catalog.clone(),
                ident: self.base.clone(),
            };
            append(&env_like, 5100..5110, 10).await;
        }
        Ok(())
    }
}

/// A file-disjoint append is restaged, and both the failed attempt and the restage
/// carry the schema and spec ids from the plan.
#[tokio::test]
async fn i08_append_restage_keeps_admitted_schema_requirement() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..4, 10).await;
    index_id(&env).await;
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema_id = table.metadata().current_schema_id();
    let spec_id = table.metadata().default_partition_spec_id();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let racing = RecordRestage {
        base: env.ident.clone(),
        catalog: env.catalog.clone(),
        raced: false.into(),
        seen: seen.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let batch = id_batch(&env, &[(20, "n@example.com", 1)]).await;
    let o = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
    assert_eq!(o.attempts, 2, "{o:?}");
    let seen = seen.lock().unwrap().clone();
    assert!(seen.len() >= 2, "expected the failed base commit and its restage, got {seen:?}");
    for body in &seen {
        let reqs = body.as_array().unwrap();
        assert!(
            reqs.iter()
                .any(|req| req["type"] == "assert-current-schema-id" && req["current-schema-id"] == schema_id),
            "{body}"
        );
        assert!(
            reqs.iter()
                .any(|req| req["type"] == "assert-default-spec-id" && req["default-spec-id"] == spec_id),
            "{body}"
        );
    }
    assert_eq!(scan_ids(&env, Some(&[20])).await, vec![(20, 1)]);
}

/// Adds an optional column on the first commit, which assigns a new current schema id
/// without touching data files. The in-flight merge no longer matches its admitted schema.
#[derive(Debug)]
struct SchemaChange {
    raced: std::sync::atomic::AtomicBool,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

#[async_trait::async_trait]
impl CommitInterceptor for SchemaChange {
    async fn before_commit(&self, _changes: &[TableChange]) -> iceberg::Result<()> {
        if !self.raced.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let table = self.catalog.load_table(&self.ident).await?;
            let tx = Transaction::new(&table);
            let tx = tx
                .update_schema()
                .add_column(iceberg::transaction::AddColumn::optional("note", Type::Primitive(PrimitiveType::String)))
                .apply(tx)?;
            tx.commit(self.catalog.as_ref()).await?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn i08_schema_change_is_binding_changed() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..4, 10).await;
    index_id(&env).await;
    let before = env.catalog.load_table(&env.ident).await.unwrap().metadata().current_schema_id();
    let racing = SchemaChange {
        raced: false.into(),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let batch = id_batch(&env, &[(1, "replaced@example.com", 999)]).await;
    let err = m.write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch]).await.unwrap_err();
    assert!(err.to_string().contains("binding_changed"), "{err}");
    assert!(!iceberg_index_ext::is_conflict(&err), "{err}");
    assert_eq!(scan_ids(&env, Some(&[1])).await, vec![(1, 10)]);
    assert_eq!(lookup_ids(&env, &[1]).await, scan_ids(&env, Some(&[1])).await);
    let after = env.catalog.load_table(&env.ident).await.unwrap().metadata().current_schema_id();
    assert!(after > before, "schema id {before} -> {after}");
}

/// Applies every commit, then reports a lost response only for the base table. The index
/// commit stays a normal success. The base snapshot is already on `main`, so the error is
/// success and the merge is not planned again.
#[derive(Debug)]
struct LostBase {
    base: TableIdent,
    conflict: bool,
}

#[async_trait::async_trait]
impl CommitInterceptor for LostBase {
    async fn after_commit(&self, changes: &[TableChange], result: iceberg::Result<()>) -> iceberg::Result<()> {
        result?;
        if changes.iter().any(|change| change.ident == self.base) {
            let kind = if self.conflict {
                ErrorKind::CatalogCommitConflicts
            } else {
                ErrorKind::Unexpected
            };
            return Err(iceberg::Error::new(kind, "response lost"));
        }
        Ok(())
    }
}

/// The base commit is applied, then the response is lost. `write_rows` reports that snapshot.
#[tokio::test]
async fn i08_char_lost_response_is_not_replanned() {
    for version in [FormatVersion::V2, FormatVersion::V3] {
        for conflict in [true, false] {
            let env = setup(version).await;
            append(&env, 0..4, 10).await;
            index_id(&env).await;
            let m = RowMutator::new(
                env.catalog.clone(),
                hooked(
                    env.catalog.clone(),
                    LostBase {
                        base: env.ident.clone(),
                        conflict,
                    },
                ),
            );
            let batch = id_batch(&env, &[(1, "replaced@example.com", 999)]).await;
            let o = m.write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch]).await.unwrap();
            assert_eq!(o.attempts, 1, "{version:?} conflict={conflict} {o:?}");
            assert_eq!(scan_ids(&env, Some(&[1])).await, vec![(1, 999)]);
            assert_eq!(lookup_ids(&env, &[1]).await, scan_ids(&env, Some(&[1])).await);
        }
    }
}

/// A 409 whose commit state is unknown is not a definite conflict, so it is not planned again.
#[derive(Debug)]
struct UnknownCommit;

#[async_trait::async_trait]
impl CommitInterceptor for UnknownCommit {
    async fn before_commit(&self, _changes: &[TableChange]) -> iceberg::Result<()> {
        Err(iceberg::Error::new(ErrorKind::CatalogCommitConflicts, "response lost").with_context(iceberg_index_ext::COMMIT_STATE_UNKNOWN, "true"))
    }
}

#[tokio::test]
async fn i08_char_unknown_commit_is_not_retried() {
    let env = setup(FormatVersion::V2).await;
    append(&env, 0..4, 10).await;
    index_id(&env).await;
    let before = env.catalog.load_table(&env.ident).await.unwrap().metadata().current_snapshot_id();
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), UnknownCommit));
    let batch = id_batch(&env, &[(1, "replaced@example.com", 999)]).await;
    let err = m.write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch]).await.unwrap_err();
    assert!(err.to_string().contains(iceberg_index_ext::COMMIT_STATE_UNKNOWN), "{err}");
    assert!(!iceberg_index_ext::is_conflict(&err));
    let after = env.catalog.load_table(&env.ident).await.unwrap().metadata().current_snapshot_id();
    assert_eq!(after, before);
    assert_eq!(scan_ids(&env, Some(&[1])).await, vec![(1, 10)]);
}

async fn index_id_with(env: &Env, buckets: u32) {
    IndexManager::new(env.catalog.clone())
        .create_index(&env.ident, "idx_id", "id", CreateIndexOptions { buckets, ..Default::default() })
        .await
        .unwrap();
}

async fn append_one(env: &Env, id: i64) -> iceberg_index_ext::WriteOutcome {
    let email = format!("user{id}@example.com");
    let batch = id_batch(env, &[(id, &email, id * 10)]).await;
    mutator(env).write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap()
}

async fn idx_id_table(env: &Env) -> Table {
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::get_index(base.metadata(), "idx_id").unwrap().unwrap();
    env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap()
}

fn warehouse_table_files(env: &Env) -> usize {
    fn walk(path: &std::path::Path, n: &mut usize) {
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, n);
            } else if matches!(path.extension().and_then(|ext| ext.to_str()), Some("parquet" | "puffin")) {
                *n += 1;
            }
        }
    }
    let mut n = 0;
    walk(env._dir.path(), &mut n);
    n
}

async fn index_data_files(env: &Env) -> BTreeSet<String> {
    let idx = idx_id_table(env).await;
    let tasks: Vec<_> = idx.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    tasks.iter().map(|t| t.data_file_path().to_string()).collect()
}

async fn index_files_by_bucket(env: &Env) -> BTreeMap<i32, BTreeSet<String>> {
    let idx = idx_id_table(env).await;
    let tasks: Vec<_> = idx.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut counts: BTreeMap<i32, BTreeSet<String>> = BTreeMap::new();
    for task in &tasks {
        let Some(partition) = task.partition() else { continue };
        let Some(lit) = partition.fields().first().and_then(|f| f.as_ref()).and_then(Literal::as_primitive_literal) else {
            continue;
        };
        let PrimitiveLiteral::Int(id) = lit else { continue };
        counts.entry(id).or_default().insert(task.data_file_path().to_string());
    }
    counts
}

struct IndexSnap {
    count: usize,
    current: i64,
}

async fn index_snap(env: &Env) -> IndexSnap {
    let idx = idx_id_table(env).await;
    let meta = idx.metadata();
    IndexSnap {
        count: meta.snapshots().count(),
        current: meta.current_snapshot_id().unwrap(),
    }
}

async fn index_pointers(env: &Env) -> Vec<(String, i64)> {
    let idx = idx_id_table(env).await;
    let batches: Vec<RecordBatch> = idx
        .scan()
        .select(["file_path", "pos"])
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut v = Vec::new();
    for b in &batches {
        let files = b.column_by_name("file_path").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        let pos = b.column_by_name("pos").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..b.num_rows() {
            v.push((files.value(i).to_string(), pos.value(i)));
        }
    }
    v.sort();
    v
}

async fn assert_indexed_ids(env: &Env, ids: &[i64]) {
    let q = IndexedQuery::new(env.catalog.clone());
    let keys: Vec<Datum> = ids.iter().copied().map(Datum::long).collect();
    let r = q.get_by_keys(&env.ident, "id", &keys, Some(&["id", "amount"])).await.unwrap();
    assert!(r.stats.used_index, "{:?}", r.stats);
    assert!(!r.stats.layout_scan, "{:?}", r.stats);
    assert!(r.stats.point_read_files > 0, "{:?}", r.stats);
    assert_eq!(r.stats.stale_pointers, 0, "{:?}", r.stats);
    assert_eq!(rows(&r.batches), scan_ids(env, Some(ids)).await);
}

fn ids_in_bucket(buckets: u32, bucket: i32, n: usize) -> Vec<i64> {
    let function = iceberg::transform::create_transform_function(&iceberg::spec::Transform::Bucket(buckets)).unwrap();
    let mut out = Vec::new();
    let mut id = 0i64;
    while out.len() < n {
        let datum = function.transform_literal(&Datum::long(id)).unwrap().unwrap();
        let PrimitiveLiteral::Int(got) = datum.literal() else {
            panic!("bucket transform");
        };
        if *got == bucket {
            out.push(id);
        }
        id += 1;
        assert!(id < 10_000, "ran out of ids for bucket {bucket}");
    }
    out
}

/// Writer commits append index files and do not fold a bucket that is already over the file
/// limit. Index compaction does that rewrite. A merge-on-read past the limit still applies deletes.
async fn writer_commit_does_not_fold_over_limit_bucket(version: FormatVersion, fmt: DataFileFormat) {
    let env = setup(version).await;
    index_id_with(&env, 1).await;
    for id in 0..8 {
        let o = append_one(&env, id).await;
        assert_eq!(o.index_entries, 1, "id {id}: {o:?}");
    }
    let files8 = index_data_files(&env).await;
    assert_eq!(files8.len(), 8, "{files8:?}");

    let o = append_one(&env, 8).await;
    assert_eq!(o.index_entries, 1, "{o:?}");
    let files9 = index_data_files(&env).await;
    assert_eq!(files9.len(), 9, "{files9:?}");
    assert!(files8.iter().all(|p| files9.contains(p)), "8-file bucket was rewritten: {files9:?}");
    let pointers9 = index_pointers(&env).await;
    assert_eq!(pointers9.len(), 9, "{pointers9:?}");
    let snap9 = index_snap(&env).await;
    assert_eq!(snap9.count, 9);

    let o = append_one(&env, 9).await;
    assert_eq!(o.index_entries, 1, "{o:?}");
    assert_eq!(o.attempts, 1, "{o:?}");
    let files10 = index_data_files(&env).await;
    assert_eq!(files10.len(), 10, "writer commit folded the bucket: {files10:?}");
    assert!(files9.iter().all(|p| files10.contains(p)), "writer commit removed an index file: {files10:?}");
    let pointers10 = index_pointers(&env).await;
    assert_eq!(pointers10.len(), pointers9.len() + 1, "{pointers10:?}");
    for pointer in &pointers9 {
        assert!(pointers10.contains(pointer), "missing {pointer:?}");
    }
    let ids: Vec<i64> = (0..10).collect();
    assert_indexed_ids(&env, &ids).await;
    assert_eq!(scan_ids(&env, None).await.len(), 10);

    for id in 10..18 {
        append_one(&env, id).await;
    }
    let before_mor = index_data_files(&env).await;
    assert_eq!(before_mor.len(), 18, "{before_mor:?}");
    let pointers = index_pointers(&env).await;

    let batch = id_batch(&env, &[(0, "replaced@example.com", 999)]).await;
    let o = mutator(&env)
        .write_rows(&env.ident, WriteMode::MergeOnRead, Some("id"), vec![batch])
        .await
        .unwrap();
    assert_eq!(o.index_entries, 1, "{o:?}");
    assert_eq!(o.attempts, 1, "{o:?}");
    let after_mor = index_data_files(&env).await;
    assert_eq!(after_mor.len(), before_mor.len() + 1, "{after_mor:?}");
    assert!(
        before_mor.iter().all(|p| after_mor.contains(p)),
        "merge-on-read folded the index: {after_mor:?}"
    );
    let pointers_after = index_pointers(&env).await;
    assert_eq!(pointers_after.len(), pointers.len() + 1, "{pointers_after:?}");
    for pointer in &pointers {
        assert!(pointers_after.contains(pointer), "missing {pointer:?}");
    }
    let ids: Vec<i64> = (0..18).collect();
    assert_indexed_ids(&env, &ids).await;
    assert_eq!(scan_ids(&env, Some(&[0])).await, vec![(0, 999)]);
    assert_eq!(scan_ids(&env, None).await.len(), 18);
    let formats = delete_file_formats(&env).await;
    assert!(!formats.is_empty());
    assert!(formats.iter().all(|f| *f == fmt), "{formats:?}");

    let ic = Maintenance::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())))
        .compact_index(&env.ident, "idx_id")
        .await
        .unwrap();
    assert!(ic.committed, "{ic:?}");
    assert!(
        index_data_files(&env).await.len() < after_mor.len(),
        "index compaction did not rewrite the bucket"
    );
    assert_indexed_ids(&env, &ids).await;
    assert_eq!(scan_ids(&env, Some(&[0])).await, vec![(0, 999)]);
}

#[tokio::test]
async fn writer_commit_does_not_fold_over_limit_bucket_v2() {
    writer_commit_does_not_fold_over_limit_bucket(FormatVersion::V2, DataFileFormat::Parquet).await;
}

#[tokio::test]
async fn writer_commit_does_not_fold_over_limit_bucket_v3() {
    writer_commit_does_not_fold_over_limit_bucket(FormatVersion::V3, DataFileFormat::Puffin).await;
}

/// A write into a fat bucket adds one index file and does not rewrite a small bucket.
async fn small_bucket_is_left_alone(version: FormatVersion) {
    let env = setup(version).await;
    index_id_with(&env, 2).await;
    let fat: Vec<i64> = ids_in_bucket(2, 0, 10);
    let small: Vec<i64> = ids_in_bucket(2, 1, 2);
    for id in &small {
        append_one(&env, *id).await;
    }
    for id in &fat[..9] {
        append_one(&env, *id).await;
    }
    let before = index_files_by_bucket(&env).await;
    assert_eq!(before.get(&0).map(BTreeSet::len), Some(9), "{before:?}");
    assert_eq!(before.get(&1).map(BTreeSet::len), Some(2), "{before:?}");
    let small_files = before.get(&1).cloned().unwrap();
    let snap = index_snap(&env).await;
    let pointers = index_pointers(&env).await;

    let o = append_one(&env, fat[9]).await;
    assert_eq!(o.index_entries, 1, "{o:?}");
    assert_eq!(o.attempts, 1, "{o:?}");
    let after = index_files_by_bucket(&env).await;
    assert_eq!(after.get(&1).cloned().unwrap(), small_files, "small bucket was rewritten: {after:?}");
    let fat_after = after.get(&0).cloned().unwrap_or_default();
    assert_eq!(fat_after.len(), 10, "{after:?}");
    assert!(before.get(&0).unwrap().is_subset(&fat_after), "write removed a fat-bucket file: {after:?}");
    let idx = idx_id_table(&env).await;
    let current = idx.metadata().current_snapshot().unwrap();
    assert_eq!(idx.metadata().snapshots().count(), snap.count + 1);
    assert_eq!(current.parent_snapshot_id(), Some(snap.current));
    let pointers_after = index_pointers(&env).await;
    assert_eq!(pointers_after.len(), pointers.len() + 1);
    for pointer in &pointers {
        assert!(pointers_after.contains(pointer), "missing {pointer:?}");
    }
    let mut ids = fat.clone();
    ids.extend_from_slice(&small);
    ids.sort();
    assert_indexed_ids(&env, &ids).await;
    assert_eq!(scan_ids(&env, None).await.len(), ids.len());
}

#[tokio::test]
async fn small_bucket_is_left_alone_v2() {
    small_bucket_is_left_alone(FormatVersion::V2).await;
}

#[tokio::test]
async fn small_bucket_is_left_alone_v3() {
    small_bucket_is_left_alone(FormatVersion::V3).await;
}

#[tokio::test]
async fn shadow_index_is_maintained() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..20, 20).await;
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
    let o = append_one(&env, 99).await;
    assert!(o.index_entries > 0, "{o:?}");
    let q = IndexedQuery::new(env.catalog.clone());
    let k = [Datum::string("user99@example.com")];
    let r = q.get_by_keys(&env.ident, "email", &k, None).await.unwrap();
    assert!(!r.stats.used_index, "{:?}", r.stats);
    assert_eq!(r.num_rows(), 1);
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::get_index(table.metadata(), "auto_email").unwrap().unwrap();
    let forced = q.get_by_keys_on(&table, Some(&def), "email", &k, None).await.unwrap();
    assert!(forced.stats.used_index, "{:?}", forced.stats);
    assert_eq!(forced.num_rows(), 1);
}

#[tokio::test]
async fn disabled_index_skipped_by_writers() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..10, 10).await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(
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
    mgr.create_index(
        &env.ident,
        "auto_email",
        "email",
        CreateIndexOptions {
            buckets: 4,
            use_state: IndexUse::Active,
            origin: IndexOrigin::Auto,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    mgr.set_use_state(&env.ident, "auto_email", IndexUse::Disabled).await.unwrap();
    let before_email = named_index_data_files(&env, "auto_email").await;
    let o = append_one(&env, 99).await;
    // One row, only the PK index is maintained. A second writer would have produced 2 entries.
    assert_eq!(o.index_entries, 1, "{o:?}");
    assert_eq!(named_index_data_files(&env, "auto_email").await, before_email);
}

/// Committer that injects `remaining` concurrent base appends whenever the base table commits,
/// forcing repeated rebase conflicts on the same `CommitSeed`.
#[derive(Debug)]
struct MultiRacing {
    remaining: std::sync::atomic::AtomicI64,
    next_id: std::sync::atomic::AtomicI64,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

#[async_trait::async_trait]
impl CommitInterceptor for MultiRacing {
    async fn before_commit(&self, changes: &[TableChange]) -> iceberg::Result<()> {
        let touches_base = changes.iter().any(|c| c.ident == self.ident);
        if touches_base && self.remaining.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) > 0 {
            let base_id = self.next_id.fetch_add(10, std::sync::atomic::Ordering::SeqCst);
            let env_like = Env {
                _dir: tempfile::tempdir().unwrap(),
                catalog: self.catalog.clone(),
                ident: self.ident.clone(),
            };
            append(&env_like, base_id..(base_id + 5), 5).await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn rebase_retries_on_repeated_conflict_reusing_seed() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..10, 10).await;
    index_id_with(&env, 4).await;
    let idx_files_before = index_data_files(&env).await.len();
    let parquet_before = warehouse_table_files(&env);

    let racing = MultiRacing {
        remaining: std::sync::atomic::AtomicI64::new(2),
        next_id: std::sync::atomic::AtomicI64::new(5000),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let batch = id_batch(&env, &[(20, "n@example.com", 200)]).await;
    let o = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
    // Initial attempt conflicted -> rebase 1 conflicted -> rebase 2 committed with the same seed.
    assert_eq!(o.attempts, 3, "{o:?}");
    assert_eq!(o.rows, 1, "{o:?}");
    assert!(o.snapshot_id.is_some(), "{o:?}");
    // Concurrent appends leave the index behind the new parent, so rebase does not count those entries.
    // Non-atomic index commit from attempt 1 landed once and was NOT duplicated across rebases.
    assert_eq!(index_data_files(&env).await.len(), idx_files_before + 1);
    let all = scan_ids(&env, None).await;
    assert_eq!(all.iter().filter(|r| r.0 == 20).count(), 1);
    assert_eq!(all.len(), 21);
    // Concurrent disjoint appends from the racing committer stay visible after rebase.
    assert!(all.iter().any(|r| r.0 == 5000), "{all:?}");
    assert!(all.iter().any(|r| r.0 == 5010), "{all:?}");

    let q = IndexedQuery::new(env.catalog.clone());
    let got = q.get_by_keys(&env.ident, "id", &[Datum::long(20)], None).await.unwrap();
    assert_eq!(rows(&got.batches), scan_ids(&env, Some(&[20])).await);
    assert_eq!(lookup_ids(&env, &[5000]).await, scan_ids(&env, Some(&[5000])).await);
    assert_eq!(lookup_ids(&env, &[5010]).await, scan_ids(&env, Some(&[5010])).await);
    // Seed data, seed index, and two concurrent append files. A replan would write the seed again.
    assert_eq!(warehouse_table_files(&env), parquet_before + 4);
}

async fn named_index_data_files(env: &Env, name: &str) -> usize {
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::get_index(base.metadata(), name).unwrap().unwrap();
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let tasks: Vec<_> = idx.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    tasks.iter().map(|t| t.data_file_path().to_string()).collect::<BTreeSet<_>>().len()
}

async fn scan_notes(env: &Env, keys: &[&str]) -> Vec<(i64, i64, Option<String>)> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let batches: Vec<RecordBatch> = table
        .scan()
        .select(["id", "amount", "note"])
        .with_filter(Reference::new("email").is_in(keys.iter().map(|k| Datum::string(*k))))
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    note_rows(&batches)
}

/// Two revisions of rows that share one data file. v3 merges the second delete into the
/// existing deletion vector. Each interval keeps one `active=true` row, and the inactive
/// predecessor stays. A point lookup matches a scan.
#[tokio::test]
async fn two_revisions_of_one_file_leave_one_deletion_vector() {
    let env = setup_readings().await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(&env.ident, "idx_surrogate_key", "surrogate_key", Default::default())
        .await
        .unwrap();
    mgr.create_index(&env.ident, "idx_interval_id", "interval_id", Default::default())
        .await
        .unwrap();
    let m = mutator(&env);
    let original = readings_batch(&env, &[("s1", "i1", true), ("s2", "i2", true)]).await;
    m.write_rows(&env.ident, WriteMode::Append, None, vec![original]).await.unwrap();
    let before = live_data_paths(&env).await;
    assert_eq!(before.len(), 1, "both intervals start in one file: {before:?}");

    let rev1 = readings_batch(&env, &[("s1", "i1", false), ("s1b", "i1", true)]).await;
    m.write_rows(&env.ident, WriteMode::MergeOnRead, Some("surrogate_key"), vec![rev1])
        .await
        .unwrap();
    let rev2 = readings_batch(&env, &[("s2", "i2", false), ("s2b", "i2", true)]).await;
    m.write_rows(&env.ident, WriteMode::MergeOnRead, Some("surrogate_key"), vec![rev2])
        .await
        .unwrap();

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut delete_paths = BTreeSet::new();
    let mut touched = BTreeSet::new();
    for task in &tasks {
        if task.deletes().is_empty() {
            continue;
        }
        touched.insert(task.data_file_path().to_string());
        for d in task.deletes() {
            assert_eq!(d.file_type, DataContentType::PositionDeletes);
            assert_eq!(d.file_format, DataFileFormat::Puffin, "{d:?}");
            delete_paths.insert(d.file_path.clone());
        }
    }
    assert_eq!(delete_paths.len(), 1, "two revisions merge into one DV: {delete_paths:?}");
    assert_eq!(
        touched,
        before.iter().cloned().collect::<BTreeSet<_>>(),
        "only the original file is deleted: {touched:?}"
    );

    let scanned = scan_readings(&env).await;
    let expect = vec![
        ("i1".to_string(), "s1".to_string(), false),
        ("i1".to_string(), "s1b".to_string(), true),
        ("i2".to_string(), "s2".to_string(), false),
        ("i2".to_string(), "s2b".to_string(), true),
    ];
    assert_eq!(scanned, expect);
    assert_eq!(lookup_readings(&env, &["i1", "i2"]).await, expect);
    for interval in ["i1", "i2"] {
        let active = scanned.iter().filter(|row| row.0 == interval && row.2).count();
        assert_eq!(active, 1, "{interval}: {scanned:?}");
    }
}

async fn setup_readings() -> Env {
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
            Arc::new(NestedField::required(1, "surrogate_key", Type::Primitive(PrimitiveType::String))),
            Arc::new(NestedField::required(2, "interval_id", Type::Primitive(PrimitiveType::String))),
            Arc::new(NestedField::required(3, "active", Type::Primitive(PrimitiveType::Boolean))),
        ])
        .build()
        .unwrap();
    let creation = TableCreation::builder()
        .name("meter_readings".into())
        .schema(schema)
        .format_version(FormatVersion::V3)
        .build();
    catalog.create_table(&ns, creation).await.unwrap();
    Env {
        _dir: dir,
        catalog,
        ident: TableIdent::new(ns, "meter_readings".into()),
    }
}

async fn readings_batch(env: &Env, rows_in: &[(&str, &str, bool)]) -> RecordBatch {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
    RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(StringArray::from(rows_in.iter().map(|r| r.0).collect::<Vec<_>>())) as ArrayRef,
            Arc::new(StringArray::from(rows_in.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(BooleanArray::from(rows_in.iter().map(|r| r.2).collect::<Vec<_>>())),
        ],
    )
    .unwrap()
}

async fn scan_readings(env: &Env) -> Vec<(String, String, bool)> {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let batches: Vec<RecordBatch> = table
        .scan()
        .select(["interval_id", "surrogate_key", "active"])
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    reading_rows(&batches)
}

async fn lookup_readings(env: &Env, keys: &[&str]) -> Vec<(String, String, bool)> {
    let q = IndexedQuery::new(env.catalog.clone());
    let d: Vec<Datum> = keys.iter().map(|k| Datum::string(*k)).collect();
    let r = q
        .get_by_keys(&env.ident, "interval_id", &d, Some(&["interval_id", "surrogate_key", "active"]))
        .await
        .unwrap();
    reading_rows(&r.batches)
}

/// A conflict with retries disabled must surface. Raising the attempt cap lets rebase finish.
#[tokio::test]
async fn rebase_stops_when_max_attempts_is_exhausted() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..10, 10).await;
    index_id_with(&env, 4).await;
    let racing = MultiRacing {
        remaining: std::sync::atomic::AtomicI64::new(8),
        next_id: std::sync::atomic::AtomicI64::new(8000),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing)).with_max_attempts(1);
    let batch = id_batch(&env, &[(30, "m@example.com", 300)]).await;
    let err = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::CatalogCommitConflicts);
    assert!(scan_ids(&env, Some(&[30])).await.is_empty());
}

/// An append that loses to a concurrent disjoint delete still rebases, and the index stays usable.
#[tokio::test]
async fn append_rebases_after_a_disjoint_delete_and_keeps_the_index_current() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..20, 20).await;
    index_id_with(&env, 4).await;
    let idx_files_before = index_data_files(&env).await.len();
    let racing = DisjointDelete {
        raced: false.into(),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let batch = id_batch(&env, &[(40, "p@example.com", 400)]).await;
    let o = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
    assert_eq!(o.attempts, 2, "{o:?}");
    assert_eq!(o.rows, 1, "{o:?}");
    assert!(o.snapshot_id.is_some(), "{o:?}");
    assert!(o.index_entries > 0, "{o:?}");
    assert!(scan_ids(&env, Some(&[1])).await.is_empty());
    assert_eq!(lookup_ids(&env, &[40]).await, scan_ids(&env, Some(&[40])).await);
    assert_eq!(lookup_ids(&env, &[2]).await, scan_ids(&env, Some(&[2])).await);
    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::get_index(base.metadata(), "idx_id").unwrap().unwrap();
    assert_eq!(def.synced_snapshot_id, base.metadata().current_snapshot_id());
    // Rebase reuses the index file that already landed. A full replan would append another.
    assert_eq!(index_data_files(&env).await.len(), idx_files_before + 1);
}

/// Committer that deletes one unrelated row before the first real commit.
#[derive(Debug)]
struct DisjointDelete {
    raced: std::sync::atomic::AtomicBool,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

#[async_trait::async_trait]
impl CommitInterceptor for DisjointDelete {
    async fn before_commit(&self, _changes: &[TableChange]) -> iceberg::Result<()> {
        if !self.raced.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let inner = RowMutator::new(self.catalog.clone(), Arc::new(CatalogSwapCommitter::new(self.catalog.clone())));
            inner.delete(&self.ident, by_email(&["user1@example.com"]), None).await?;
        }
        Ok(())
    }
}

/// A schema change during an append is not rebased. The retry reports `binding_changed`.
#[tokio::test]
async fn append_schema_change_is_binding_changed() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..4, 10).await;
    index_id_with(&env, 4).await;
    let racing = SchemaChange {
        raced: false.into(),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let batch = id_batch(&env, &[(9, "s@example.com", 9)]).await;
    let err = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap_err();
    assert!(err.to_string().contains("binding_changed"), "{err}");
    assert!(scan_ids(&env, Some(&[9])).await.is_empty());
}

/// A concurrent equality delete is not disjoint, so the append is planned again.
#[tokio::test]
async fn append_replans_after_a_concurrent_equality_delete() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..20, 20).await;
    index_id_with(&env, 4).await;
    let racing = EqualityRace {
        raced: false.into(),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let batch = id_batch(&env, &[(40, "p@example.com", 400)]).await;
    let files_before = warehouse_table_files(&env);
    let o = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
    assert_eq!(o.attempts, 2, "{o:?}");
    assert!(scan_ids(&env, Some(&[7])).await.is_empty());
    assert_eq!(lookup_ids(&env, &[40]).await, scan_ids(&env, Some(&[40])).await);
    assert_eq!(lookup_ids(&env, &[8]).await, scan_ids(&env, Some(&[8])).await);
    // Equality delete, first-attempt data and index, and the replanned data file. A rebase would reuse the seed.
    assert_eq!(warehouse_table_files(&env), files_before + 4);
}

/// Committer that writes an equality delete before the first real commit.
#[derive(Debug)]
struct EqualityRace {
    raced: std::sync::atomic::AtomicBool,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

#[async_trait::async_trait]
impl CommitInterceptor for EqualityRace {
    async fn before_commit(&self, _changes: &[TableChange]) -> iceberg::Result<()> {
        if !self.raced.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let env_like = Env {
                _dir: tempfile::tempdir().unwrap(),
                catalog: self.catalog.clone(),
                ident: self.ident.clone(),
            };
            equality_delete(&env_like, &[7]).await;
        }
        Ok(())
    }
}

/// After a conflict, a delete rebases onto a concurrent disjoint append and still removes the key.
#[tokio::test]
async fn delete_rebases_after_a_disjoint_append() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..20, 20).await;
    let parquet_before = warehouse_table_files(&env);
    let racing = Racing {
        raced: false.into(),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let o = m.delete(&env.ident, by_email(&["user1@example.com"]), None).await.unwrap();
    assert_eq!(o.attempts, 2, "{o:?}");
    assert_eq!(o.rows, 1, "{o:?}");
    assert!(o.snapshot_id.is_some(), "{o:?}");
    assert!(scan_rows(&env, Some(&["user1@example.com"])).await.is_empty());
    assert_eq!(scan_rows(&env, None).await.len(), 19 + 10);
    // Concurrent append plus the reused deletion vector. A replan would write the delete again.
    assert_eq!(warehouse_table_files(&env), parquet_before + 2);
}

/// Four disjoint conflicts exhaust the default attempt cap. One extra rebase would commit.
#[tokio::test]
async fn append_rebase_stops_at_max_attempts() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..10, 10).await;
    index_id_with(&env, 4).await;
    let racing = MultiRacing {
        remaining: std::sync::atomic::AtomicI64::new(4),
        next_id: std::sync::atomic::AtomicI64::new(9000),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let batch = id_batch(&env, &[(20, "n@example.com", 200)]).await;
    let err = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::CatalogCommitConflicts);
    assert!(scan_ids(&env, Some(&[20])).await.is_empty());
}

/// Same attempt cap on the delete rebase loop.
#[tokio::test]
async fn delete_rebase_stops_at_max_attempts() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..20, 20).await;
    let racing = MultiRacing {
        remaining: std::sync::atomic::AtomicI64::new(4),
        next_id: std::sync::atomic::AtomicI64::new(9000),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let err = m.delete(&env.ident, by_email(&["user1@example.com"]), None).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::CatalogCommitConflicts);
    assert_eq!(scan_ids(&env, Some(&[1])).await, vec![(1, 10)]);
}

/// A delete that loses two disjoint races still rebases the second time.
#[tokio::test]
async fn delete_rebases_twice_after_repeated_disjoint_appends() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..20, 20).await;
    let racing = MultiRacing {
        remaining: std::sync::atomic::AtomicI64::new(2),
        next_id: std::sync::atomic::AtomicI64::new(6000),
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let o = m.delete(&env.ident, by_email(&["user1@example.com"]), None).await.unwrap();
    assert_eq!(o.attempts, 3, "{o:?}");
    assert!(scan_ids(&env, Some(&[1])).await.is_empty());
    assert_eq!(scan_ids(&env, Some(&[6000])).await, vec![(6000, 60000)]);
    assert_eq!(scan_ids(&env, Some(&[6010])).await, vec![(6010, 60100)]);
}

/// Committer that conflicts the first base commit, then returns a non-conflict error.
#[derive(Debug)]
struct FailAfterConflict {
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
    base_calls: std::sync::atomic::AtomicU32,
    fail_on: u32,
}

#[async_trait::async_trait]
impl CommitInterceptor for FailAfterConflict {
    async fn before_commit(&self, changes: &[TableChange]) -> iceberg::Result<()> {
        let touches_base = changes.iter().any(|c| c.ident == self.ident);
        if touches_base {
            let n = self.base_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                let env_like = Env {
                    _dir: tempfile::tempdir().unwrap(),
                    catalog: self.catalog.clone(),
                    ident: self.ident.clone(),
                };
                append(&env_like, 5100..5110, 10).await;
                return Ok(());
            }
            if n == self.fail_on {
                return Err(iceberg::Error::new(ErrorKind::Unexpected, "rebase boom"));
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn append_rebase_surfaces_a_non_conflict_error() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..10, 10).await;
    let racing = FailAfterConflict {
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
        base_calls: std::sync::atomic::AtomicU32::new(0),
        fail_on: 1,
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let batch = id_batch(&env, &[(20, "n@example.com", 200)]).await;
    let err = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unexpected, "{err}");
    assert!(err.to_string().contains("rebase boom"), "{err}");
    assert!(scan_ids(&env, Some(&[20])).await.is_empty());
}

#[tokio::test]
async fn delete_rebase_surfaces_a_non_conflict_error() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..20, 20).await;
    let racing = FailAfterConflict {
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
        base_calls: std::sync::atomic::AtomicU32::new(0),
        fail_on: 1,
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let err = m.delete(&env.ident, by_email(&["user1@example.com"]), None).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unexpected, "{err}");
    assert!(err.to_string().contains("rebase boom"), "{err}");
    assert_eq!(scan_rows(&env, Some(&["user1@example.com"])).await.len(), 1);
}

/// A non-conflict error on the first commit is returned. Retrying would hide it.
#[derive(Debug)]
struct FailFirstBase {
    ident: TableIdent,
    failed: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl CommitInterceptor for FailFirstBase {
    async fn before_commit(&self, changes: &[TableChange]) -> iceberg::Result<()> {
        if changes.iter().any(|c| c.ident == self.ident) && !self.failed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return Err(iceberg::Error::new(ErrorKind::Unexpected, "first commit boom"));
        }
        Ok(())
    }
}

#[tokio::test]
async fn append_does_not_retry_a_non_conflict_commit_error() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..10, 10).await;
    let racing = FailFirstBase {
        ident: env.ident.clone(),
        failed: false.into(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let batch = id_batch(&env, &[(20, "n@example.com", 200)]).await;
    let err = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unexpected, "{err}");
    assert!(scan_ids(&env, Some(&[20])).await.is_empty());
}

#[tokio::test]
async fn delete_does_not_retry_a_non_conflict_commit_error() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..20, 20).await;
    let racing = FailFirstBase {
        ident: env.ident.clone(),
        failed: false.into(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let err = m.delete(&env.ident, by_email(&["user1@example.com"]), None).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unexpected, "{err}");
    assert_eq!(scan_rows(&env, Some(&["user1@example.com"])).await.len(), 1);
}

/// First commit reports a conflict and applies nothing, so rebase must write the index files.
#[derive(Debug)]
struct ConflictOnce {
    failed: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl CommitInterceptor for ConflictOnce {
    async fn before_commit(&self, _changes: &[TableChange]) -> iceberg::Result<()> {
        if !self.failed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return Err(iceberg::Error::new(ErrorKind::CatalogCommitConflicts, "injected").with_retryable(true));
        }
        Ok(())
    }
}

#[tokio::test]
async fn append_rebase_writes_index_files_when_the_first_commit_lands_nothing() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..10, 10).await;
    index_id_with(&env, 4).await;
    let idx_files_before = index_data_files(&env).await.len();
    let racing = ConflictOnce { failed: false.into() };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let batch = id_batch(&env, &[(20, "n@example.com", 200)]).await;
    let o = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
    assert_eq!(o.attempts, 2, "{o:?}");
    assert!(o.index_entries > 0, "{o:?}");
    assert_eq!(lookup_ids(&env, &[20]).await, scan_ids(&env, Some(&[20])).await);
    assert_eq!(index_data_files(&env).await.len(), idx_files_before + 1);
}

/// Rebase commit applies, then reports a lost response. The landed snapshot is success.
#[derive(Debug)]
struct LoseRebaseResponse {
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
    base_calls: std::sync::atomic::AtomicU32,
    lose_response: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl CommitInterceptor for LoseRebaseResponse {
    async fn before_commit(&self, changes: &[TableChange]) -> iceberg::Result<()> {
        let touches_base = changes.iter().any(|c| c.ident == self.ident);
        if touches_base {
            let n = self.base_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                let env_like = Env {
                    _dir: tempfile::tempdir().unwrap(),
                    catalog: self.catalog.clone(),
                    ident: self.ident.clone(),
                };
                append(&env_like, 5100..5110, 10).await;
            } else {
                self.lose_response.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        Ok(())
    }

    async fn after_commit(&self, _changes: &[TableChange], result: iceberg::Result<()>) -> iceberg::Result<()> {
        result?;
        if self.lose_response.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(iceberg::Error::new(ErrorKind::Unexpected, "response lost"));
        }
        Ok(())
    }
}

#[tokio::test]
async fn append_rebase_treats_a_landed_snapshot_as_success() {
    let env = setup(FormatVersion::V3).await;
    append(&env, 0..10, 10).await;
    index_id_with(&env, 4).await;
    let racing = LoseRebaseResponse {
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
        base_calls: std::sync::atomic::AtomicU32::new(0),
        lose_response: false.into(),
    };
    let m = RowMutator::new(env.catalog.clone(), hooked(env.catalog.clone(), racing));
    let batch = id_batch(&env, &[(20, "n@example.com", 200)]).await;
    let o = m.write_rows(&env.ident, WriteMode::Append, None, vec![batch]).await.unwrap();
    assert_eq!(o.attempts, 2, "{o:?}");
    assert_eq!(scan_ids(&env, Some(&[20])).await, vec![(20, 200)]);
    assert_eq!(lookup_ids(&env, &[20]).await, scan_ids(&env, Some(&[20])).await);
}

fn reading_rows(batches: &[RecordBatch]) -> Vec<(String, String, bool)> {
    let mut v = Vec::new();
    for b in batches {
        let interval = b.column_by_name("interval_id").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        let surrogate = b.column_by_name("surrogate_key").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        let active = b.column_by_name("active").unwrap().as_any().downcast_ref::<BooleanArray>().unwrap();
        for i in 0..b.num_rows() {
            v.push((interval.value(i).to_string(), surrogate.value(i).to_string(), active.value(i)));
        }
    }
    v.sort();
    v
}
