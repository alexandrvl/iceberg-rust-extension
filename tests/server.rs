//! In-process HTTP checks for the optional server. No socket.

#![cfg(feature = "server")]

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures::TryStreamExt;
use http_body_util::BodyExt;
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
use iceberg_index_ext::commit::CatalogSwapCommitter;
use iceberg_index_ext::server::{AppState, ServerConfig, router};
use iceberg_index_ext::{CreateIndexOptions, IndexManager};
use parquet::file::properties::WriterProperties;
use serde_json::{Value, json};
use tower::ServiceExt;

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
            Arc::new(NestedField::optional(2, "email", Type::Primitive(PrimitiveType::String))),
            Arc::new(NestedField::optional(3, "amount", Type::Primitive(PrimitiveType::Long))),
        ])
        .build()
        .unwrap();
    let creation = TableCreation::builder()
        .name("orders".into())
        .schema(schema)
        .format_version(FormatVersion::V3)
        .build();
    catalog.create_table(&ns, creation).await.unwrap();
    Env {
        _dir: dir,
        catalog,
        ident: TableIdent::new(ns, "orders".into()),
    }
}

async fn append(env: &Env, ids: &[i64]) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let props = WriterProperties::builder().build();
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
            Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef,
            Arc::new(StringArray::from(ids.iter().map(|i| format!("user{i}@example.com")).collect::<Vec<_>>())),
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

fn config() -> ServerConfig {
    ServerConfig::from_yaml(
        r#"
server:
  listen: "127.0.0.1:8080"
  request_timeout_secs: 30
  max_json_bytes: 8388608
  max_rows: 10000
catalog:
  type: rest
  uri: "http://127.0.0.1:9"
  warehouse: "wh"
  prefix: ""
  storage:
    type: local
admin_tokens: ["admin-token"]
tables:
  "ns.orders":
    write_mode: append
    allow_mode_override: false
    read_tokens: ["read-token"]
    write_tokens: ["write-token"]
"#,
    )
    .unwrap()
}

fn app(env: &Env) -> axum::Router {
    let state = Arc::new(AppState::new(
        env.catalog.clone(),
        Arc::new(CatalogSwapCommitter::new(env.catalog.clone())),
        config(),
    ));
    router(state)
}

async fn call(env: &Env, method: &str, path: &str, token: Option<&str>, body: Option<Value>) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(path);
    if let Some(token) = token {
        req = req.header("authorization", format!("Bearer {token}"));
    }
    let req = req
        .header("content-type", "application/json")
        .body(Body::from(body.map(|v| v.to_string()).unwrap_or_default()))
        .unwrap();
    let res = app(env).oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::String(String::from_utf8_lossy(&bytes).into_owned()))
    };
    (status, json)
}

async fn scan_ids(env: &Env, keys: &[i64]) -> Vec<(i64, i64)> {
    let table: Table = env.catalog.load_table(&env.ident).await.unwrap();
    let batches: Vec<RecordBatch> = table
        .scan()
        .select(["id", "amount"])
        .with_filter(Reference::new("id").is_in(keys.iter().copied().map(Datum::long)))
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
        let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let amount = b.column_by_name("amount").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..b.num_rows() {
            v.push((id.value(i), amount.value(i)));
        }
    }
    v.sort();
    v
}

fn query_pairs(body: &Value) -> Vec<(i64, i64)> {
    let mut v = Vec::new();
    for row in body["rows"].as_array().unwrap() {
        v.push((row["id"].as_i64().unwrap(), row["amount"].as_i64().unwrap()));
    }
    v.sort();
    v
}

#[tokio::test]
async fn http_auth_and_query_match_scan() {
    let env = setup().await;
    append(&env, &[0, 1, 2]).await;
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_id",
            "id",
            CreateIndexOptions {
                buckets: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let (status, body) = call(&env, "GET", "/health", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ok");

    let (status, body) = call(&env, "POST", "/v1/tables/ns/orders/query", None, Some(json!({"column":"id","keys":[0]}))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["error"], "missing_bearer_token");

    let (status, body) = call(&env, "POST", "/v1/tables/ns/orders/query", Some(""), Some(json!({"column":"id","keys":[0]}))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["error"], "missing_bearer_token");

    let (status, body) = call(
        &env,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("nope"),
        Some(json!({"column":"id","keys":[0]})),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["error"], "invalid_token");

    let (status, body) = call(&env, "POST", "/v1/tables/ns/orders/write", Some("read-token"), Some(json!({"records":[]}))).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "forbidden");

    let (status, body) = call(
        &env,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("write-token"),
        Some(json!({"column":"id","keys":[0]})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "forbidden");
    assert_eq!(body["action"], "read");

    let (status, body) = call(
        &env,
        "POST",
        "/v1/tables/ns/other/query",
        Some("admin-token"),
        Some(json!({"column":"id","keys":[0]})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "table_not_exposed");

    let query = json!({"column":"id","keys":[0,2],"select":["id","amount"]});
    let (status, body) = call(&env, "POST", "/v1/tables/ns/orders/query", Some("admin-token"), Some(query.clone())).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), scan_ids(&env, &[0, 2]).await);
    assert_eq!(body["stats"]["used_index"], true);

    let (status, body) = call(&env, "POST", "/v1/tables/ns/orders/query", Some("read-token"), Some(query)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), vec![(0, 0), (2, 20)]);

    let (status, body) = call(&env, "GET", "/v1/tables/ns/orders/indexes", Some("read-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["indexes"][0]["name"], "idx_id");
    assert_eq!(body["indexes"][0]["synced"], true);

    let (status, body) = call(
        &env,
        "POST",
        "/v1/tables/ns/orders/write",
        Some("write-token"),
        Some(json!({"mode":"merge_on_read","records":[{"id":9,"email":"n@example.com","amount":1}]})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "invalid_request");

    let (status, body) = call(
        &env,
        "POST",
        "/v1/tables/ns/orders/write",
        Some("write-token"),
        Some(json!({"records":[{"id":9,"email":"n@example.com","amount":1}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "committed");
    assert_eq!(body["mode"], "append");
    assert_eq!(body["rows_affected"], 1);
    assert!(body["index_entries_written"].as_u64().unwrap() > 0);

    let (status, body) = call(
        &env,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("admin-token"),
        Some(json!({"column":"id","keys":[9],"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), scan_ids(&env, &[9]).await);
    assert_eq!(query_pairs(&body), vec![(9, 1)]);
}

fn config_with(extra_server: &str, table: &str) -> ServerConfig {
    ServerConfig::from_yaml(&format!(
        r#"
server:
  listen: "127.0.0.1:8080"
  request_timeout_secs: 30
  max_json_bytes: 8388608
  max_rows: 10000
  {extra_server}
catalog:
  type: rest
  uri: "http://127.0.0.1:9"
  warehouse: "wh"
  prefix: ""
  storage:
    type: local
admin_tokens: ["admin-token"]
tables:
  "ns.orders":
    {table}
"#
    ))
    .unwrap()
}

fn shared_app(env: &Env, cfg: ServerConfig) -> axum::Router {
    let state = Arc::new(AppState::new(
        env.catalog.clone(),
        Arc::new(CatalogSwapCommitter::new(env.catalog.clone())),
        cfg,
    ));
    router(state)
}

async fn post(app: &axum::Router, body: Value) -> Value {
    let req = Request::builder()
        .method("POST")
        .uri("/v1/tables/ns/orders/write")
        .header("authorization", "Bearer write-token")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status, StatusCode::OK, "{json}");
    json
}

async fn snapshots(env: &Env) -> usize {
    env.catalog.load_table(&env.ident).await.unwrap().metadata().snapshots().len()
}

#[tokio::test]
async fn appends_share_one_snapshot_when_linger_is_set() {
    let env = setup().await;
    let app = shared_app(
        &env,
        config_with(
            "group_commit_linger_ms: 20\n  group_commit_max_batch_rows: 50000",
            "write_mode: append\n    allow_mode_override: false\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
    );
    let before = snapshots(&env).await;
    let (a, b) = tokio::join!(
        post(&app, json!({"records":[{"id":1,"email":"a@example.com","amount":1}]})),
        post(&app, json!({"records":[{"id":2,"email":"b@example.com","amount":2}]})),
    );
    assert_eq!(a["snapshot_id"], b["snapshot_id"]);
    assert_eq!(a["rows_affected"], 1);
    assert_eq!(b["rows_affected"], 1);
    assert_eq!(snapshots(&env).await, before + 1);
    assert_eq!(scan_ids(&env, &[1, 2]).await, vec![(1, 1), (2, 2)]);
}

#[tokio::test]
async fn merge_on_read_share_one_snapshot_when_linger_is_set() {
    let env = setup().await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(
        &env.ident,
        "idx_id",
        "id",
        CreateIndexOptions {
            buckets: 2,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    append(&env, &[1]).await;
    mgr.refresh_index(&env.ident, "idx_id").await.unwrap();
    let app = shared_app(
        &env,
        config_with(
            "group_commit_linger_ms: 20\n  group_commit_max_batch_rows: 50000",
            "write_mode: merge_on_read\n    allow_mode_override: false\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
    );
    let before = snapshots(&env).await;
    let (a, b) = tokio::join!(
        post(&app, json!({"records":[{"id":1,"email":"a@example.com","amount":9}]})),
        post(&app, json!({"records":[{"id":2,"email":"b@example.com","amount":2}]})),
    );
    assert_eq!(a["snapshot_id"], b["snapshot_id"], "{a} {b}");
    assert_eq!(a["rows_affected"], 1);
    assert_eq!(b["rows_affected"], 1);
    assert_eq!(snapshots(&env).await, before + 1);
    let got = scan_ids(&env, &[1, 2]).await;
    assert_eq!(got, vec![(1, 9), (2, 2)], "{got:?}");
}

#[tokio::test]
async fn linger_zero_appends_commit_separately() {
    let env = setup().await;
    let app = shared_app(
        &env,
        config_with(
            "group_commit_linger_ms: 0\n  group_commit_max_batch_rows: 50000",
            "write_mode: append\n    allow_mode_override: false\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
    );
    let a = post(&app, json!({"records":[{"id":1,"email":"a@example.com","amount":1}]})).await;
    let b = post(&app, json!({"records":[{"id":2,"email":"b@example.com","amount":2}]})).await;
    assert_ne!(a["snapshot_id"], b["snapshot_id"]);
    assert_eq!(scan_ids(&env, &[1, 2]).await, vec![(1, 1), (2, 2)]);
}

#[tokio::test]
async fn merge_is_not_grouped_with_append() {
    let env = setup().await;
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_id",
            "id",
            CreateIndexOptions {
                buckets: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    append(&env, &[1]).await;
    let app = shared_app(
        &env,
        config_with(
            "group_commit_linger_ms: 20\n  group_commit_max_batch_rows: 50000",
            "write_mode: append\n    allow_mode_override: true\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
    );
    let (append_body, merge_body) = tokio::join!(
        post(&app, json!({"records":[{"id":2,"email":"b@example.com","amount":2}]})),
        post(&app, json!({"mode":"merge_on_read","records":[{"id":1,"email":"a@example.com","amount":9}]}),),
    );
    assert_eq!(append_body["mode"], "append");
    assert_eq!(merge_body["mode"], "merge_on_read");
    assert_ne!(append_body["snapshot_id"], merge_body["snapshot_id"]);
    let rows = scan_ids(&env, &[1, 2]).await;
    assert!(rows.contains(&(2, 2)), "{rows:?}");
    assert!(rows.iter().any(|(id, amount)| *id == 1 && *amount == 9), "{rows:?}");
}

fn is_index_compaction(changes: &[iceberg_index_ext::TableChange]) -> bool {
    changes.iter().any(|change| {
        change.updates.iter().any(|update| match update {
            iceberg::TableUpdate::AddSnapshot { snapshot } => snapshot
                .summary()
                .additional_properties
                .get("ext.index.compaction")
                .is_some_and(|value| value == "true"),
            _ => false,
        })
    })
}

/// Blocks index-compaction commits until `gate` is set. Other commits pass through.
struct HoldCommitter {
    inner: CatalogSwapCommitter,
    gate: tokio::sync::watch::Receiver<bool>,
    inflight: tokio::sync::watch::Sender<usize>,
    inflight_count: Arc<std::sync::atomic::AtomicUsize>,
    started: Arc<std::sync::atomic::AtomicUsize>,
}

impl std::fmt::Debug for HoldCommitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HoldCommitter").finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl iceberg_index_ext::TableCommitter for HoldCommitter {
    async fn commit(&self, changes: Vec<iceberg_index_ext::TableChange>) -> iceberg::Result<()> {
        if !is_index_compaction(&changes) {
            return self.inner.commit(changes).await;
        }
        use std::sync::atomic::Ordering;
        self.started.fetch_add(1, Ordering::SeqCst);
        let now = self.inflight_count.fetch_add(1, Ordering::SeqCst) + 1;
        self.inflight.send(now).ok();
        let mut gate = self.gate.clone();
        while !*gate.borrow() {
            if gate.changed().await.is_err() {
                break;
            }
        }
        let result = self.inner.commit(changes).await;
        let now = self.inflight_count.fetch_sub(1, Ordering::SeqCst) - 1;
        self.inflight.send(now).ok();
        result
    }

    fn atomic_multi_table(&self) -> bool {
        self.inner.atomic_multi_table()
    }
}

async fn index_files_per_bucket(env: &Env) -> Vec<usize> {
    use iceberg::spec::{Literal, PrimitiveLiteral};
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::registry::get_index(table.metadata(), "idx_id").unwrap().unwrap();
    let idx = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let tasks: Vec<iceberg::scan::FileScanTask> = idx.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut counts: HashMap<i32, std::collections::HashSet<String>> = HashMap::new();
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
    let mut sizes: Vec<usize> = counts.values().map(std::collections::HashSet::len).collect();
    sizes.sort_unstable();
    sizes
}

/// A fat index the writer does not fold still schedules one compaction. A second commit
/// while it runs does not start another, and a lookup in that window matches a scan.
#[tokio::test]
async fn background_compaction_is_one_at_a_time() {
    use std::sync::atomic::Ordering;

    let env = setup().await;
    let mgr = IndexManager::new(env.catalog.clone());
    append(&env, &[0]).await;
    mgr.create_index(
        &env.ident,
        "idx_id",
        "id",
        CreateIndexOptions {
            buckets: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for id in 1..=10 {
        append(&env, &[id]).await;
        mgr.refresh_index(&env.ident, "idx_id").await.unwrap();
    }
    // The index lags this file, so the writes below do not fold the bucket themselves.
    // Background compaction is what rewrites it.
    append(&env, &[11]).await;
    let before = index_files_per_bucket(&env).await;
    assert!(before.iter().any(|n| *n > 8), "files per bucket = {before:?}");

    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let (inflight_tx, inflight_rx) = tokio::sync::watch::channel(0usize);
    let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let committer = HoldCommitter {
        inner: CatalogSwapCommitter::new(env.catalog.clone()),
        gate: gate_rx,
        inflight: inflight_tx,
        inflight_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        started: Arc::clone(&started),
    };
    let state = Arc::new(AppState::new(
        env.catalog.clone(),
        Arc::new(committer),
        config_with(
            "",
            "write_mode: merge_on_read\n    allow_mode_override: false\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
    ));
    let app = router(state);
    let mut inflight = inflight_rx;

    let first = post(&app, json!({"records":[{"id":100,"email":"n@example.com","amount":100}]})).await;
    assert_eq!(first["status"], "committed");
    while *inflight.borrow() == 0 {
        inflight.changed().await.expect("compaction commit");
    }
    assert_eq!(started.load(Ordering::SeqCst), 1);
    assert_eq!(*inflight.borrow(), 1);

    let second = post(&app, json!({"records":[{"id":101,"email":"m@example.com","amount":101}]})).await;
    assert_eq!(second["status"], "committed");
    assert_eq!(started.load(Ordering::SeqCst), 1, "a second commit must not start another compaction");
    assert_eq!(*inflight.borrow(), 1);

    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":[0, 100, 999],"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), scan_ids(&env, &[0, 100, 999]).await);

    gate_tx.send(true).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let files = index_files_per_bucket(&env).await;
        if files == [1] && *inflight.borrow() == 0 {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "compaction did not finish, files={files:?}");
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), inflight.changed()).await;
    }
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":[1, 101],"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), scan_ids(&env, &[1, 101]).await);
}

async fn call_on(app: &axum::Router, method: &str, path: &str, token: Option<&str>, body: Option<Value>) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(path);
    if let Some(token) = token {
        req = req.header("authorization", format!("Bearer {token}"));
    }
    let req = req
        .header("content-type", "application/json")
        .body(Body::from(body.map(|v| v.to_string()).unwrap_or_default()))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::String(String::from_utf8_lossy(&bytes).into_owned()))
    };
    (status, json)
}
