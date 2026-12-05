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
