//! In-process HTTP checks for the optional server. No socket.

#![cfg(feature = "server")]

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures::TryStreamExt;
use http_body_util::BodyExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::Reference;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataContentType, DataFileFormat, Datum, FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_index_ext::server::{AppState, ProcessRole, ServerConfig, expire_once, optimize_once, router};
use iceberg_index_ext::{CatalogSwapCommitter, CommitInterceptor, InterceptingCommitter, TableChange, TableCommitter};
use iceberg_index_ext::{CreateIndexOptions, IndexManager, IndexOrigin, IndexUse};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use serde_json::{Value, json};
use tokio::sync::watch;
use tower::ServiceExt;

struct Env {
    _dir: tempfile::TempDir,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

async fn setup() -> Env {
    setup_version(FormatVersion::V3).await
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
    let state = Arc::new(AppState::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())), config()).unwrap());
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

#[tokio::test]
async fn write_body_above_two_mebibytes_uses_configured_limit() {
    let env = setup().await;
    let padding = " ".repeat(2_097_152);
    let raw = format!("{padding}{{\"records\":[]}}");
    assert!(raw.len() > 2_097_152 && raw.len() < 8_388_608, "len {}", raw.len());
    let (status, body) = post_raw(&env, raw).await;
    assert_ne!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
    assert_eq!(status, StatusCode::OK, "{body}");

    let over = " ".repeat(8_388_609);
    let (status, body) = post_raw(&env, over).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
}

async fn post_raw(env: &Env, raw: String) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri("/v1/tables/ns/orders/write")
        .header("authorization", "Bearer write-token")
        .header("content-type", "application/json")
        .body(Body::from(raw))
        .unwrap();
    let res = app(env).oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::String(String::from_utf8_lossy(&bytes).into_owned()));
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
    assert_eq!(body["indexes"][0]["use_state"], "active");
    assert_eq!(body["indexes"][0]["origin"], "user");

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

#[tokio::test]
async fn http_create_index_then_query_matches_scan() {
    let env = setup().await;
    append(&env, &[0, 1, 2]).await;

    let (status, body) = call(
        &env,
        "POST",
        "/v1/tables/ns/orders/indexes",
        Some("read-token"),
        Some(json!({"name": "idx_id", "column": "id", "buckets": 2})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["error"], "forbidden");

    let (status, body) = call(
        &env,
        "POST",
        "/v1/tables/ns/orders/indexes",
        Some("write-token"),
        Some(json!({"name": "idx_id", "column": "id", "buckets": 2})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["name"], "idx_id");
    assert_eq!(body["column"], "id");
    assert_eq!(body["buckets"], 2);
    assert_eq!(body["origin"], "user");
    assert_eq!(body["use_state"], "active");
    assert_eq!(body["included"], json!([]));

    let query = json!({"column":"id","keys":[0,2],"select":["id","amount"]});
    let (status, body) = call(&env, "POST", "/v1/tables/ns/orders/query", Some("admin-token"), Some(query)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), scan_ids(&env, &[0, 2]).await);
    assert_eq!(body["stats"]["used_index"], true);

    let (status, body) = call(
        &env,
        "POST",
        "/v1/tables/ns/orders/indexes",
        Some("admin-token"),
        Some(json!({
            "name": "idx_email",
            "column": "email",
            "buckets": 4,
            "included": ["id", "amount"]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["included"], json!(["id", "amount"]));

    let (status, body) = call(&env, "GET", "/v1/tables/ns/orders/indexes", Some("read-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let names: Vec<&str> = body["indexes"].as_array().unwrap().iter().map(|idx| idx["name"].as_str().unwrap()).collect();
    assert!(names.contains(&"idx_id"), "{body}");
    assert!(names.contains(&"idx_email"), "{body}");

    let (status, body) = call(
        &env,
        "POST",
        "/v1/tables/ns/orders/indexes",
        Some("write-token"),
        Some(json!({"name": "idx_id", "column": "id", "buckets": 2})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

#[tokio::test]
async fn http_create_index_with_parquet_options_and_defaults() {
    let cfg = ServerConfig::from_yaml(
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
    index_defaults:
      page_size_bytes: 131072
      page_row_limit: 2000
      row_group_size_bytes: 16777216
      row_group_row_limit: 25000
"#,
    )
    .unwrap();
    let env = setup().await;
    let app = shared_app(&env, cfg);
    append(&env, &[0, 1, 2]).await;

    // 1. Explicit options override index_defaults
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/indexes",
        Some("write-token"),
        Some(json!({
            "name": "idx_explicit",
            "column": "id",
            "buckets": 2,
            "page_size_bytes": 65536,
            "page_row_limit": 1000,
            "row_group_size_bytes": 4194304,
            "row_group_row_limit": 10000
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::get_index(base.metadata(), "idx_explicit").unwrap().unwrap();
    let idx_table = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let props = idx_table.metadata().properties();
    assert_eq!(props.get("write.parquet.page-size-bytes").map(|s| s.as_str()), Some("65536"));
    assert_eq!(props.get("write.parquet.page-row-limit").map(|s| s.as_str()), Some("1000"));
    assert_eq!(props.get("write.parquet.row-group-size-bytes").map(|s| s.as_str()), Some("4194304"));
    assert_eq!(props.get("write.parquet.row-group-row-limit").map(|s| s.as_str()), Some("10000"));

    // 2. Omitted options fallback to index_defaults
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/indexes",
        Some("write-token"),
        Some(json!({
            "name": "idx_fallback",
            "column": "email",
            "buckets": 2
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let base = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::get_index(base.metadata(), "idx_fallback").unwrap().unwrap();
    let idx_table = env.catalog.load_table(&def.index_ident().unwrap()).await.unwrap();
    let props = idx_table.metadata().properties();
    assert_eq!(props.get("write.parquet.page-size-bytes").map(|s| s.as_str()), Some("131072"));
    assert_eq!(props.get("write.parquet.page-row-limit").map(|s| s.as_str()), Some("2000"));
    assert_eq!(props.get("write.parquet.row-group-size-bytes").map(|s| s.as_str()), Some("16777216"));
    assert_eq!(props.get("write.parquet.row-group-row-limit").map(|s| s.as_str()), Some("25000"));

    // 3. 0 values rejected
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/indexes",
        Some("write-token"),
        Some(json!({
            "name": "idx_bad",
            "column": "amount",
            "page_size_bytes": 0
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

#[tokio::test]
async fn http_get_and_patch_table_properties() {
    let cfg = ServerConfig::from_yaml(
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
    parquet:
      page_size_bytes: 65536
      page_row_limit: 1000
      row_group_size_bytes: 67108864
      row_group_row_limit: 100000
      dict_size_bytes: 2097152
      compression_codec: zstd
      compression_level: 3
"#,
    )
    .unwrap();
    let env = setup().await;
    let app = shared_app(&env, cfg);

    // 1. Missing token -> 401
    let (status, _) = call_on(&app, "GET", "/v1/tables/ns/orders/properties", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // 2. GET with read-token -> 200 OK
    let (status, body) = call_on(&app, "GET", "/v1/tables/ns/orders/properties", Some("read-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["table"], "ns.orders");
    let eff = &body["effective_writer_properties"];
    assert_eq!(eff["page_size_bytes"], 65536);
    assert_eq!(eff["page_row_limit"], 1000);
    assert_eq!(eff["row_group_size_bytes"], 67108864);
    assert_eq!(eff["compression_codec"], "zstd");

    // 3. PATCH with read-token -> 403 Forbidden
    let (status, _) = call_on(
        &app,
        "PATCH",
        "/v1/tables/ns/orders/properties",
        Some("read-token"),
        Some(json!({"properties": {"write.parquet.page-size-bytes": "32768"}})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 4. PATCH with 0 value -> 400 Bad Request
    let (status, body) = call_on(
        &app,
        "PATCH",
        "/v1/tables/ns/orders/properties",
        Some("write-token"),
        Some(json!({"properties": {"write.parquet.page-size-bytes": "0"}})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // 5. PATCH with invalid codec -> 400 Bad Request
    let (status, body) = call_on(
        &app,
        "PATCH",
        "/v1/tables/ns/orders/properties",
        Some("write-token"),
        Some(json!({"properties": {"write.parquet.compression-codec": "unknown_codec"}})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // 6. PATCH valid properties -> 200 OK and updates table
    let (status, body) = call_on(
        &app,
        "PATCH",
        "/v1/tables/ns/orders/properties",
        Some("write-token"),
        Some(json!({
            "properties": {
                "write.parquet.page-size-bytes": "32768",
                "write.parquet.compression-codec": "snappy"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let props = table.metadata().properties();
    assert_eq!(props.get("write.parquet.page-size-bytes").map(|s| s.as_str()), Some("32768"));
    assert_eq!(props.get("write.parquet.compression-codec").map(|s| s.as_str()), Some("snappy"));

    // 7. GET reflects updated properties
    let (status, body) = call_on(&app, "GET", "/v1/tables/ns/orders/properties", Some("read-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let eff = &body["effective_writer_properties"];
    assert_eq!(eff["page_size_bytes"], 32768);
    assert_eq!(eff["compression_codec"], "snappy");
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
    let state = Arc::new(AppState::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())), cfg).unwrap());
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

fn hooked(catalog: Arc<dyn Catalog>, hook: impl CommitInterceptor + 'static) -> Arc<dyn TableCommitter> {
    Arc::new(InterceptingCommitter::new(Arc::new(CatalogSwapCommitter::new(catalog)), Arc::new(hook)))
}

/// Blocks data-compaction commits until `gate` is set. Other commits pass through.
struct HoldDataCommitter {
    gate: tokio::sync::watch::Receiver<bool>,
    inflight: tokio::sync::watch::Sender<usize>,
    inflight_count: Arc<std::sync::atomic::AtomicUsize>,
    started: Arc<std::sync::atomic::AtomicUsize>,
}

impl std::fmt::Debug for HoldDataCommitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HoldDataCommitter").finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl CommitInterceptor for HoldDataCommitter {
    async fn before_commit(&self, changes: &[TableChange]) -> iceberg::Result<()> {
        if !is_data_compaction(changes) {
            return Ok(());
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
        Ok(())
    }

    async fn after_commit(&self, changes: &[TableChange], result: iceberg::Result<()>) -> iceberg::Result<()> {
        if is_data_compaction(changes) {
            use std::sync::atomic::Ordering;
            let now = self.inflight_count.fetch_sub(1, Ordering::SeqCst) - 1;
            self.inflight.send(now).ok();
        }
        result
    }
}

/// Blocks index-compaction commits until `gate` is set. Other commits pass through.
struct HoldCommitter {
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
impl CommitInterceptor for HoldCommitter {
    async fn before_commit(&self, changes: &[TableChange]) -> iceberg::Result<()> {
        if !is_index_compaction(changes) {
            return Ok(());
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
        Ok(())
    }

    async fn after_commit(&self, changes: &[TableChange], result: iceberg::Result<()>) -> iceberg::Result<()> {
        if is_index_compaction(changes) {
            use std::sync::atomic::Ordering;
            let now = self.inflight_count.fetch_sub(1, Ordering::SeqCst) - 1;
            self.inflight.send(now).ok();
        }
        result
    }
}

async fn index_files_per_bucket(env: &Env) -> Vec<usize> {
    use iceberg::spec::{Literal, PrimitiveLiteral};
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let def = iceberg_index_ext::get_index(table.metadata(), "idx_id").unwrap().unwrap();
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

/// A fat index the writer does not fold still schedules one compaction. That job holds the
/// table write lock, so a second write waits and does not start another. A lookup in that
/// window matches a scan.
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
        gate: gate_rx,
        inflight: inflight_tx,
        inflight_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        started: Arc::clone(&started),
    };
    let state = Arc::new(AppState::new(
        env.catalog.clone(),
        hooked(env.catalog.clone(), committer),
        config_with(
            "",
            "write_mode: merge_on_read\n    allow_mode_override: false\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
    ).unwrap());
    let app = router(state);
    let mut inflight = inflight_rx;

    let first = post(&app, json!({"records":[{"id":100,"email":"n@example.com","amount":100}]})).await;
    assert_eq!(first["status"], "committed");
    while *inflight.borrow() == 0 {
        inflight.changed().await.expect("compaction commit");
    }
    assert_eq!(started.load(Ordering::SeqCst), 1);
    assert_eq!(*inflight.borrow(), 1);

    let second = tokio::spawn({
        let app = app.clone();
        async move { post(&app, json!({"records":[{"id":101,"email":"m@example.com","amount":101}]})).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(started.load(Ordering::SeqCst), 1, "a waiting write must not start another compaction");
    assert_eq!(*inflight.borrow(), 1);
    assert!(!second.is_finished(), "the second write must wait for the compaction lock");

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
    let second = second.await.unwrap();
    assert_eq!(second["status"], "committed");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let files = index_files_per_bucket(&env).await;
        // The index lags the unrefreshed append, so these writes do not add index files.
        // Compaction is what rewrites the fat bucket down to one file.
        if files == [1] && *inflight.borrow() == 0 && started.load(Ordering::SeqCst) == 1 {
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

fn is_data_compaction(changes: &[iceberg_index_ext::TableChange]) -> bool {
    changes.iter().any(|change| {
        change.updates.iter().any(|update| match update {
            iceberg::TableUpdate::AddSnapshot { snapshot } => snapshot
                .summary()
                .additional_properties
                .get("ext.data.compaction")
                .is_some_and(|value| value == "true"),
            _ => false,
        })
    })
}

async fn delete_file_count(env: &Env) -> usize {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<_> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut paths = std::collections::HashSet::new();
    for t in &tasks {
        for d in t.deletes() {
            paths.insert(d.file_path.clone());
        }
    }
    paths.len()
}

fn optimize_cfg() -> ServerConfig {
    config_with(
        "group_commit_linger_ms: 0\n  group_commit_max_batch_rows: 50000\n  optimize:\n    enabled: false\n    cooldown_ms: 0\n    interval_ms: 60000\n    min_files_with_deletes: 4\n    min_delete_files: 4\n    max_files_per_pass: 4\n    small_file_bytes: 0\n    layout_scan_rate: 0.0\n    backoff_conflicts: 99",
        "write_mode: merge_on_read\n    allow_mode_override: false\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
    )
}

async fn optimizer_compacts_mor_deletes(version: FormatVersion) {
    let env = setup_version(version).await;
    for id in 0..20 {
        append(&env, &[id]).await;
    }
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
    let state = Arc::new(AppState::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())), optimize_cfg()).unwrap());
    let app = router(Arc::clone(&state));
    for id in 0..12 {
        let body = post(&app, json!({"records":[{"id":id,"email":format!("u{id}@example.com"),"amount":id * 10 + 1}]})).await;
        assert_eq!(body["status"], "committed");
    }
    let before = delete_file_count(&env).await;
    assert!(before >= 4, "delete files before optimize = {before}");
    let action = optimize_once(&state, &env.ident).await.unwrap();
    assert!(matches!(action, iceberg_index_ext::OptimizeAction::CompactData(_)), "{action:?}");
    let after = delete_file_count(&env).await;
    assert!(after < before, "delete files {before} -> {after}");
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":[0, 5, 11, 19],"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), scan_ids(&env, &[0, 5, 11, 19]).await);
}

#[tokio::test]
async fn optimizer_compacts_mor_deletes_v2() {
    optimizer_compacts_mor_deletes(FormatVersion::V2).await;
}

#[tokio::test]
async fn optimizer_compacts_mor_deletes_v3() {
    optimizer_compacts_mor_deletes(FormatVersion::V3).await;
}

#[tokio::test]
async fn optimizer_skipped_when_disabled() {
    let env = setup().await;
    append(&env, &[1, 2, 3]).await;
    IndexManager::new(env.catalog.clone())
        .create_index(&env.ident, "idx_id", "id", Default::default())
        .await
        .unwrap();
    let cfg = config_with(
        "optimize:\n    enabled: false\n    cooldown_ms: 0\n    min_files_with_deletes: 1\n    min_delete_files: 1\n    max_files_per_pass: 8\n    small_file_bytes: 0",
        "write_mode: merge_on_read\n    allow_mode_override: false\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
    );
    assert!(!cfg.server.optimize.enabled);
    let app = shared_app(&env, cfg);
    for id in 1..=6 {
        post(&app, json!({"records":[{"id":id,"email":"a@example.com","amount":id}]})).await;
    }
    assert!(delete_file_count(&env).await > 0);
}

#[tokio::test]
async fn optimizer_holds_write_mutex() {
    use std::sync::atomic::Ordering;
    let env = setup().await;
    for id in 0..8 {
        append(&env, &[id]).await;
    }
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
    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let (inflight_tx, inflight_rx) = tokio::sync::watch::channel(0usize);
    let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let committer = HoldDataCommitter {
        gate: gate_rx,
        inflight: inflight_tx,
        inflight_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        started: Arc::clone(&started),
    };
    let state = Arc::new(AppState::new(env.catalog.clone(), hooked(env.catalog.clone(), committer), optimize_cfg()).unwrap());
    let app = router(Arc::clone(&state));
    for id in 0..6 {
        post(&app, json!({"records":[{"id":id,"email":"n@example.com","amount":id}]})).await;
    }
    let mut inflight = inflight_rx;
    let tick = tokio::spawn({
        let state = Arc::clone(&state);
        let ident = env.ident.clone();
        async move { optimize_once(&state, &ident).await }
    });
    while *inflight.borrow() == 0 {
        inflight.changed().await.expect("data compaction commit");
    }
    assert_eq!(started.load(Ordering::SeqCst), 1);
    let snaps = snapshots(&env).await;
    let write = tokio::spawn({
        let app = app.clone();
        async move { post(&app, json!({"records":[{"id":99,"email":"z@example.com","amount":99}]})).await }
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(!write.is_finished(), "write must wait on the optimize mutex");
    assert_eq!(snapshots(&env).await, snaps, "write must not commit while optimize holds the lock");
    gate_tx.send(true).unwrap();
    tick.await.unwrap().unwrap();
    let body = write.await.unwrap();
    assert_eq!(body["status"], "committed");
    assert_eq!(*inflight.borrow(), 0);
}

/// Blocks every catalog commit until `gate` is set.
struct HoldAllCommitter {
    gate: tokio::sync::watch::Receiver<bool>,
    inflight: tokio::sync::watch::Sender<usize>,
    inflight_count: Arc<std::sync::atomic::AtomicUsize>,
}

impl std::fmt::Debug for HoldAllCommitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HoldAllCommitter").finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl CommitInterceptor for HoldAllCommitter {
    async fn before_commit(&self, _changes: &[TableChange]) -> iceberg::Result<()> {
        use std::sync::atomic::Ordering;
        let now = self.inflight_count.fetch_add(1, Ordering::SeqCst) + 1;
        self.inflight.send(now).ok();
        let mut gate = self.gate.clone();
        while !*gate.borrow() {
            if gate.changed().await.is_err() {
                break;
            }
        }
        Ok(())
    }

    async fn after_commit(&self, _changes: &[TableChange], result: iceberg::Result<()>) -> iceberg::Result<()> {
        use std::sync::atomic::Ordering;
        let now = self.inflight_count.fetch_sub(1, Ordering::SeqCst) - 1;
        self.inflight.send(now).ok();
        result
    }
}

#[tokio::test]
async fn optimizer_skip_does_not_hold_write_mutex() {
    let env = setup().await;
    append(&env, &[1, 2, 3]).await;
    IndexManager::new(env.catalog.clone())
        .create_index(&env.ident, "idx_id", "id", Default::default())
        .await
        .unwrap();
    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let (inflight_tx, inflight_rx) = tokio::sync::watch::channel(0usize);
    let committer = HoldAllCommitter {
        gate: gate_rx,
        inflight: inflight_tx,
        inflight_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let state = Arc::new(AppState::new(env.catalog.clone(), hooked(env.catalog.clone(), committer), optimize_cfg()).unwrap());
    let app = router(Arc::clone(&state));
    let write = tokio::spawn({
        let app = app.clone();
        async move { post(&app, json!({"records":[{"id":99,"email":"z@example.com","amount":99}]})).await }
    });
    let mut inflight = inflight_rx;
    while *inflight.borrow() == 0 {
        inflight.changed().await.expect("write commit");
    }
    let skip = tokio::time::timeout(std::time::Duration::from_secs(8), optimize_once(&state, &env.ident))
        .await
        .expect("Skip tick must not wait on the write lock");
    assert!(matches!(skip.unwrap(), iceberg_index_ext::OptimizeAction::Skip));
    assert!(!write.is_finished(), "write still holds the lock");
    gate_tx.send(true).unwrap();
    let body = write.await.unwrap();
    assert_eq!(body["status"], "committed");
}

#[tokio::test]
async fn expire_once_drops_old_snapshots() {
    let env = setup().await;
    for id in 0..6 {
        append(&env, &[id]).await;
    }
    IndexManager::new(env.catalog.clone())
        .create_index(&env.ident, "idx_id", "id", Default::default())
        .await
        .unwrap();
    let before = snapshots(&env).await;
    assert!(before >= 6, "{before}");
    let cfg = config_with(
        "optimize:\n    enabled: false\n    expire_max_age_ms: 0\n    expire_retain_last: 1",
        "write_mode: append\n    allow_mode_override: false\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
    );
    let state = Arc::new(AppState::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())), cfg).unwrap());
    expire_once(&state, &env.ident).await.unwrap();
    let after = snapshots(&env).await;
    assert_eq!(after, 1, "before={before} after={after}");
}

#[tokio::test]
async fn optimize_once_expires_when_snapshot_count_is_high() {
    let env = setup().await;
    for id in 0..6 {
        append(&env, &[id]).await;
    }
    IndexManager::new(env.catalog.clone())
        .create_index(&env.ident, "idx_id", "id", Default::default())
        .await
        .unwrap();
    let before = snapshots(&env).await;
    assert!(before > 1, "{before}");
    let cfg = config_with(
        "optimize:\n    enabled: true\n    cooldown_ms: 0\n    interval_ms: 60000\n    min_files_with_deletes: 99\n    min_delete_files: 99\n    max_files_per_pass: 8\n    small_file_bytes: 0\n    layout_scan_rate: 0.0\n    expire_max_age_ms: 0\n    expire_retain_last: 1",
        "write_mode: append\n    allow_mode_override: false\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
    );
    let state = Arc::new(AppState::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())), cfg).unwrap());
    optimize_once(&state, &env.ident).await.unwrap();
    let after = snapshots(&env).await;
    assert_eq!(after, 1, "before={before} after={after}");
}

fn auto_index_cfg(extra: &str) -> ServerConfig {
    config_with(
        &format!(
            "optimize:\n    enabled: false\n    cooldown_ms: 0\n    interval_ms: 60000\n    min_files_with_deletes: 99\n    min_delete_files: 99\n    max_files_per_pass: 8\n    small_file_bytes: 0\n    layout_scan_rate: 0.0\n    backoff_conflicts: 99\n    auto_index: true\n    min_query_samples: 8\n    shadow_samples: 4\n    disable_windows: 1\n    index_margin_bytes: 0\n    {extra}"
        ),
        "write_mode: append\n    allow_mode_override: false\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
    )
}

async fn query_email(app: &axum::Router, email: &str) -> Value {
    let (status, body) = call_on(
        app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"email","keys":[email],"select":["id","email"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

async fn load_index(env: &Env, name: &str) -> iceberg_index_ext::IndexDefinition {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    iceberg_index_ext::get_index(table.metadata(), name).unwrap().unwrap()
}

#[tokio::test]
async fn auto_index_from_query_history() {
    let env = setup().await;
    append(&env, &(0..200).collect::<Vec<_>>()).await;
    IndexManager::new(env.catalog.clone())
        .create_index(&env.ident, "idx_id", "id", Default::default())
        .await
        .unwrap();
    let cfg = auto_index_cfg("promote_factor: 0.0");
    let state = Arc::new(AppState::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())), cfg).unwrap());
    let app = router(Arc::clone(&state));
    for i in 0..8 {
        let body = query_email(&app, &format!("user{i}@example.com")).await;
        assert_eq!(body["stats"]["used_index"], false, "{body}");
    }
    optimize_once(&state, &env.ident).await.unwrap();
    let shadow = load_index(&env, "auto_email").await;
    assert_eq!(shadow.use_state, IndexUse::Shadow);
    assert_eq!(shadow.origin, IndexOrigin::Auto);
    let after_create = query_email(&app, "user7@example.com").await;
    assert_eq!(after_create["stats"]["used_index"], false);
    optimize_once(&state, &env.ident).await.unwrap();
    let active = load_index(&env, "auto_email").await;
    assert_eq!(active.use_state, IndexUse::Active);
    let body = query_email(&app, "user7@example.com").await;
    assert_eq!(body["stats"]["used_index"], true, "{body}");
    assert_eq!(body["stats"]["matched_rows"], 1);
}

#[tokio::test]
async fn disable_when_index_path_slower() {
    let env = setup().await;
    append(&env, &(0..80).collect::<Vec<_>>()).await;
    let mgr = IndexManager::new(env.catalog.clone());
    mgr.create_index(&env.ident, "idx_id", "id", Default::default()).await.unwrap();
    mgr.create_index(
        &env.ident,
        "auto_email",
        "email",
        CreateIndexOptions {
            use_state: IndexUse::Active,
            origin: IndexOrigin::Auto,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let cfg = auto_index_cfg("promote_factor: 1000.0");
    let state = Arc::new(AppState::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())), cfg).unwrap());
    let app = router(Arc::clone(&state));
    for i in 0..8 {
        query_email(&app, &format!("user{i}@example.com")).await;
    }
    optimize_once(&state, &env.ident).await.unwrap();
    assert_eq!(load_index(&env, "auto_email").await.use_state, IndexUse::Disabled);
    assert_eq!(load_index(&env, "idx_id").await.use_state, IndexUse::Active);
    let body = query_email(&app, "user7@example.com").await;
    assert_eq!(body["stats"]["used_index"], false, "{body}");
    assert_eq!(body["stats"]["matched_rows"], 1);
}

#[tokio::test]
async fn pk_index_never_auto_disabled() {
    let env = setup().await;
    append(&env, &(0..40).collect::<Vec<_>>()).await;
    IndexManager::new(env.catalog.clone())
        .create_index(
            &env.ident,
            "idx_id",
            "id",
            CreateIndexOptions {
                origin: IndexOrigin::User,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let cfg = auto_index_cfg("promote_factor: 1000.0");
    let state = Arc::new(AppState::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())), cfg).unwrap());
    let app = router(Arc::clone(&state));
    for i in 0..8 {
        let (status, body) = call_on(
            &app,
            "POST",
            "/v1/tables/ns/orders/query",
            Some("read-token"),
            Some(json!({"column":"id","keys":[i],"select":["id"]})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    optimize_once(&state, &env.ident).await.unwrap();
    assert_eq!(load_index(&env, "idx_id").await.use_state, IndexUse::Active);
}

#[tokio::test]
async fn http_metrics_prometheus_text() {
    let env = setup().await;
    append(&env, &[0, 1]).await;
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
    let app = app(&env);

    let (status, body) = call_on(&app, "GET", "/metrics", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["error"], "missing_bearer_token");

    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/write",
        Some("write-token"),
        Some(json!({"records":[{"id":9,"email":"n@example.com","amount":1}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":[9],"select":["id"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["stats"]["plan_us"].is_number(), "{body}");
    assert!(body["stats"]["index_us"].is_number(), "{body}");

    let (status, body) = call_on(&app, "GET", "/metrics", Some("admin-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let text = body.as_str().expect("prometheus text");
    assert!(text.contains("# TYPE iceberg_index_write_stage_duration_seconds histogram"), "{text}");
    assert!(text.contains("# TYPE iceberg_index_write_requests_total counter"), "{text}");
    assert!(text.contains("iceberg_index_write_requests_total{table=\"ns.orders\"} 1"), "{text}");
    assert!(text.contains("stage=\"lock_wait\""), "{text}");
    assert!(text.contains("stage=\"mutate\""), "{text}");
    assert!(text.contains("iceberg_index_query_requests_total{table=\"ns.orders\"} 1"), "{text}");
    assert!(text.contains("# TYPE iceberg_index_query_stage_duration_seconds histogram"), "{text}");

    let (status, body) = call_on(&app, "GET", "/v1/metrics", Some("read-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.as_str().unwrap().contains("iceberg_index_write_requests_total"), "{body}");
}

fn refresh_cfg(enabled: bool, max_files: usize) -> ServerConfig {
    config_with(
        &format!(
            "group_commit_linger_ms: 0\n  optimize:\n    enabled: {enabled}\n    cooldown_ms: 0\n    interval_ms: 60000\n    min_files_with_deletes: 99\n    min_delete_files: 99\n    max_files_per_pass: 4\n    small_file_bytes: 0\n    layout_scan_rate: 0.0\n    backoff_conflicts: 99\n    rewrite_manifests_plan_us: 0\n    max_refresh_files: {max_files}"
        ),
        "write_mode: append\n    allow_mode_override: false\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
    )
}

/// One data file with a page index, so the optimizer does not rewrite it for layout.
async fn append_foreign(env: &Env, ids: &[i64]) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let props = WriterProperties::builder().set_statistics_enabled(EnabledStatistics::Page).build();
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

async fn query_catchup(app: &axum::Router, key: i64) -> u64 {
    let (status, body) = call_on(
        app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":[key],"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["stats"]["catchup_files"].as_u64().unwrap()
}

#[tokio::test]
async fn optimizer_refreshes_on_catchup_without_compaction() {
    let env = setup().await;
    append_foreign(&env, &[1, 2, 3]).await;
    IndexManager::new(env.catalog.clone())
        .create_index(&env.ident, "idx_id", "id", Default::default())
        .await
        .unwrap();
    append_foreign(&env, &[9]).await;

    let state = Arc::new(
        AppState::new(
            env.catalog.clone(),
            Arc::new(CatalogSwapCommitter::new(env.catalog.clone())),
            refresh_cfg(true, 32),
        )
        .unwrap(),
    );
    let app = router(Arc::clone(&state));
    assert!(query_catchup(&app, 9).await > 0);
    let action = optimize_once(&state, &env.ident).await.unwrap();
    assert!(matches!(action, iceberg_index_ext::OptimizeAction::Skip), "{action:?}");
    assert_eq!(query_catchup(&app, 9).await, 0);
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":[9],"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), scan_ids(&env, &[9]).await);

    let lagged = setup().await;
    append_foreign(&lagged, &[1]).await;
    IndexManager::new(lagged.catalog.clone())
        .create_index(&lagged.ident, "idx_id", "id", Default::default())
        .await
        .unwrap();
    for id in 10..13 {
        append_foreign(&lagged, &[id]).await;
    }
    let state = Arc::new(
        AppState::new(
            lagged.catalog.clone(),
            Arc::new(CatalogSwapCommitter::new(lagged.catalog.clone())),
            refresh_cfg(true, 2),
        )
        .unwrap(),
    );
    let app = router(Arc::clone(&state));
    assert!(query_catchup(&app, 12).await > 0);
    let action = optimize_once(&state, &lagged.ident).await.unwrap();
    assert!(matches!(action, iceberg_index_ext::OptimizeAction::Skip), "{action:?}");
    assert!(query_catchup(&app, 12).await > 0);
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":[12],"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), scan_ids(&lagged, &[12]).await);

    let idle = setup().await;
    append_foreign(&idle, &[1]).await;
    IndexManager::new(idle.catalog.clone())
        .create_index(&idle.ident, "idx_id", "id", Default::default())
        .await
        .unwrap();
    append_foreign(&idle, &[4]).await;
    let mut cfg = refresh_cfg(true, 32);
    cfg.apply_optimize_env();
    cfg.server.optimize.enabled = false;
    let state = Arc::new(AppState::new(idle.catalog.clone(), Arc::new(CatalogSwapCommitter::new(idle.catalog.clone())), cfg).unwrap());
    let app = router(Arc::clone(&state));
    assert!(query_catchup(&app, 4).await > 0);
    optimize_once(&state, &idle.ident).await.unwrap();
    assert!(query_catchup(&app, 4).await > 0);
}

#[tokio::test]
async fn six_concurrent_mor_flights_do_not_retry_each_other() {
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let env = setup_version(version).await;
        let ids = (1..=6).collect::<Vec<i64>>();
        append(&env, &ids).await; // All six revisions touch the same base file.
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
        let app = shared_app(
            &env,
            config_with(
                "group_commit_linger_ms: 0\n  group_commit_max_batch_rows: 1",
                "write_mode: merge_on_read\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
            ),
        );
        let writes = ids.iter().map(|id| post(&app, json!({"records":[{"id":id,"amount":id * 11}]})));
        let responses = futures::future::join_all(writes).await;
        assert!(responses.iter().all(|body| body["rows_affected"] == 1));
        let (_, metrics) = call_on(&app, "GET", "/metrics", Some("admin-token"), None).await;
        let attempts = metrics
            .as_str()
            .unwrap()
            .lines()
            .find(|line| line.starts_with("iceberg_index_write_attempts_sum{"));
        assert_eq!(attempts, Some("iceberg_index_write_attempts_sum{table=\"ns.orders\"} 6"));
        let (status, body) = call_on(
            &app,
            "POST",
            "/v1/tables/ns/orders/query",
            Some("read-token"),
            Some(json!({"column":"id","keys":ids,"select":["id","amount"]})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let scanned = scan_ids(&env, &ids).await;
        assert_eq!(scanned, ids.iter().map(|id| (*id, id * 11)).collect::<Vec<_>>());
        assert_eq!(query_pairs(&body), scanned);
    }
}

#[tokio::test]
async fn concurrent_mow_writes_serialize_rebase_under_locking_committer() {
    let cfg = config_with(
        "group_commit_linger_ms: 0\n  group_commit_max_batch_rows: 50000",
        "write_mode: merge_on_write\n    allow_mode_override: true\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
    );
    let env = setup().await;
    let initial: Vec<i64> = (0..10).collect();
    append(&env, &initial).await;
    IndexManager::new(env.catalog.clone())
        .create_index(&env.ident, "idx_id", "id", Default::default())
        .await
        .unwrap();
    let state = Arc::new(AppState::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())), cfg).unwrap());
    let app = router(state);

    // Four concurrent MergeOnWrite requests bypass WriteGroups, plan in parallel against the
    // same snapshot, and serialize their commit/rebase through LockingCommitter + CommitGuard.
    let futs = (100..104).map(|id| {
        let app = app.clone();
        async move {
            call_on(
                &app,
                "POST",
                "/v1/tables/ns/orders/write",
                Some("write-token"),
                Some(json!({"records":[{"id":id,"email":format!("u{id}@example.com"),"amount":id * 10}]})),
            )
            .await
        }
    });
    let results = futures::future::join_all(futs).await;
    for (status, body) in results {
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    let keys: Vec<i64> = (100..104).collect();
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":keys,"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let mut got = query_pairs(&body);
    got.sort();
    assert_eq!(got, scan_ids(&env, &keys).await);
    assert_eq!(got.len(), 4);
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

#[tokio::test]
async fn server_s3_storage_config_builds_lister() {
    use iceberg_index_ext::FileLister;
    let yaml = r#"
server:
  listen: "127.0.0.1:8080"
catalog:
  type: rest
  uri: "http://127.0.0.1:9"
  storage:
    type: s3
    endpoint: "http://127.0.0.1:9000"
    access_key_id: "test-key"
    secret_access_key: "test-secret"
    region: "us-east-1"
    path_style_access: true
admin_tokens: ["admin-token"]
tables:
  "ns.orders":
    write_mode: append
"#;
    let cfg: ServerConfig = serde_saphyr::from_str(yaml).unwrap();
    let lister = cfg.catalog.storage.build_s3_lister("s3://my-bucket/warehouse/ns/orders").unwrap();
    let err = lister.list("s3://other-bucket/path").await.unwrap_err();
    assert!(err.to_string().contains("does not match lister bucket"));
}

/// Counts catalog submissions. `release` starts false to hold the response after submission.
struct GatedCommitter {
    events: Arc<Mutex<Vec<CommitLog>>>,
    release: watch::Receiver<bool>,
    submitted: watch::Sender<usize>,
    submitted_count: Arc<AtomicUsize>,
}

#[derive(Debug, Clone)]
struct CommitLog {
    tables: Vec<String>,
}

impl std::fmt::Debug for GatedCommitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatedCommitter").finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl CommitInterceptor for GatedCommitter {
    async fn before_commit(&self, changes: &[TableChange]) -> iceberg::Result<()> {
        let tables = changes.iter().map(|change| ident_key(&change.ident)).collect();
        self.events.lock().unwrap().push(CommitLog { tables });
        let now = self.submitted_count.fetch_add(1, Ordering::SeqCst) + 1;
        self.submitted.send(now).ok();
        let mut release = self.release.clone();
        while !*release.borrow() {
            if release.changed().await.is_err() {
                break;
            }
        }
        Ok(())
    }
}

fn ident_key(ident: &TableIdent) -> String {
    let mut parts = ident.namespace().clone().inner();
    parts.push(ident.name().to_string());
    parts.join(".")
}

fn is_base_key(key: &str) -> bool {
    let name = key.rsplit('.').next().unwrap_or(key);
    !name.contains("__idx_")
}

fn base_commit_count(events: &[CommitLog], table: &str) -> usize {
    events
        .iter()
        .filter(|event| event.tables.iter().any(|key| key == table && is_base_key(key)))
        .count()
}

struct PairEnv {
    _dir: tempfile::TempDir,
    catalog: Arc<dyn Catalog>,
    orders: TableIdent,
    alerts: TableIdent,
}

async fn setup_pair() -> PairEnv {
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
    let orders_schema = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))),
            Arc::new(NestedField::optional(2, "email", Type::Primitive(PrimitiveType::String))),
            Arc::new(NestedField::optional(3, "amount", Type::Primitive(PrimitiveType::Long))),
        ])
        .build()
        .unwrap();
    let alerts_schema = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))),
            Arc::new(NestedField::optional(2, "text", Type::Primitive(PrimitiveType::String))),
        ])
        .build()
        .unwrap();
    catalog
        .create_table(
            &ns,
            TableCreation::builder()
                .name("orders".into())
                .schema(orders_schema)
                .format_version(FormatVersion::V3)
                .build(),
        )
        .await
        .unwrap();
    catalog
        .create_table(
            &ns,
            TableCreation::builder()
                .name("alerts".into())
                .schema(alerts_schema)
                .format_version(FormatVersion::V3)
                .build(),
        )
        .await
        .unwrap();
    PairEnv {
        _dir: dir,
        catalog,
        orders: TableIdent::new(ns.clone(), "orders".into()),
        alerts: TableIdent::new(ns, "alerts".into()),
    }
}

fn pair_config(extra_server: &str) -> ServerConfig {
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
    write_mode: append
    allow_mode_override: false
    read_tokens: ["orders-read"]
    write_tokens: ["orders-write"]
  "ns.alerts":
    write_mode: append
    allow_mode_override: false
    read_tokens: ["alerts-read"]
    write_tokens: ["alerts-write"]
"#
    ))
    .unwrap()
}

fn gated_app(
    catalog: Arc<dyn Catalog>,
    cfg: ServerConfig,
    release: watch::Receiver<bool>,
) -> (axum::Router, Arc<Mutex<Vec<CommitLog>>>, watch::Receiver<usize>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let (submitted_tx, submitted_rx) = watch::channel(0usize);
    let committer = GatedCommitter {
        events: Arc::clone(&events),
        release,
        submitted: submitted_tx,
        submitted_count: Arc::new(AtomicUsize::new(0)),
    };
    let state = Arc::new(AppState::new(catalog.clone(), hooked(catalog, committer), cfg).unwrap());
    (router(state), events, submitted_rx)
}

async fn base_data_paths(catalog: &dyn Catalog, ident: &TableIdent) -> Vec<String> {
    let table = catalog.load_table(ident).await.unwrap();
    if table.metadata().current_snapshot().is_none() {
        return Vec::new();
    }
    let tasks: Vec<iceberg::scan::FileScanTask> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let mut paths: Vec<String> = tasks.iter().map(|task| task.data_file_path().to_string()).collect();
    paths.sort();
    paths.dedup();
    paths
}

async fn snapshot_ids(catalog: &dyn Catalog, ident: &TableIdent) -> Vec<i64> {
    let table = catalog.load_table(ident).await.unwrap();
    let mut ids: Vec<i64> = table.metadata().snapshots().map(|snapshot| snapshot.snapshot_id()).collect();
    ids.sort_unstable();
    ids
}

fn added_paths(before: &[String], after: &[String]) -> Vec<String> {
    let seen: HashSet<&str> = before.iter().map(String::as_str).collect();
    after.iter().filter(|path| !seen.contains(path.as_str())).cloned().collect()
}

async fn scan_id_amount(catalog: &dyn Catalog, ident: &TableIdent, keys: &[i64]) -> Vec<(i64, i64)> {
    let table = catalog.load_table(ident).await.unwrap();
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
    let mut rows = Vec::new();
    for batch in &batches {
        let id = batch.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let amount = batch.column_by_name("amount").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..batch.num_rows() {
            rows.push((id.value(i), amount.value(i)));
        }
    }
    rows.sort();
    rows
}

async fn post_to(app: &axum::Router, path: &str, token: &str, body: Value) -> Value {
    let (status, json) = call_on(app, "POST", path, Some(token), Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{json}");
    json
}

async fn create_id_index(catalog: Arc<dyn Catalog>, ident: &TableIdent) {
    IndexManager::new(catalog)
        .create_index(
            ident,
            "idx_id",
            "id",
            CreateIndexOptions {
                buckets: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn baseline_eight_ungrouped_appends_are_eight_base_files() {
    let env = setup().await;
    create_id_index(env.catalog.clone(), &env.ident).await;
    let (release_tx, release_rx) = watch::channel(true);
    let _release_tx = release_tx;
    let (app, events, _) = gated_app(
        env.catalog.clone(),
        config_with(
            "group_commit_linger_ms: 0\n  group_commit_max_batch_rows: 50000",
            "write_mode: append\n    allow_mode_override: false\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
        release_rx,
    );
    let before_files = base_data_paths(env.catalog.as_ref(), &env.ident).await;
    let before_snaps = snapshot_ids(env.catalog.as_ref(), &env.ident).await;
    let mut responses = Vec::new();
    for id in 1..=8 {
        responses.push(
            post_to(
                &app,
                "/v1/tables/ns/orders/write",
                "write-token",
                json!({"records":[{"id":id,"email":format!("u{id}@example.com"),"amount":id}]}),
            )
            .await,
        );
    }
    let ids: Vec<i64> = responses.iter().map(|body| body["snapshot_id"].as_i64().unwrap()).collect();
    let unique: HashSet<i64> = ids.iter().copied().collect();
    assert_eq!(unique.len(), 8, "{ids:?}");
    assert!(
        responses
            .iter()
            .all(|body| body["rows_affected"] == 1 && body["index_entries_written"].as_u64().unwrap() > 0)
    );
    let added = added_paths(&before_files, &base_data_paths(env.catalog.as_ref(), &env.ident).await);
    assert_eq!(added.len(), 8, "{added:?}");
    assert!(added.iter().all(|path| !path.contains("__idx_")), "{added:?}");
    let new_snaps: Vec<i64> = snapshot_ids(env.catalog.as_ref(), &env.ident)
        .await
        .into_iter()
        .filter(|id| !before_snaps.contains(id))
        .collect();
    assert_eq!(new_snaps.len(), 8, "{new_snaps:?}");
    assert_eq!(base_commit_count(&events.lock().unwrap(), "ns.orders"), 8);
    let keys: Vec<i64> = (1..=8).collect();
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":keys,"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let scanned = scan_id_amount(env.catalog.as_ref(), &env.ident, &keys).await;
    assert_eq!(query_pairs(&body), scanned);
    assert_eq!(scanned, keys.iter().map(|id| (*id, *id)).collect::<Vec<_>>());
    assert_eq!(body["stats"]["used_index"], true);
}

#[tokio::test]
async fn baseline_grouped_appends_are_one_base_file() {
    let env = setup().await;
    create_id_index(env.catalog.clone(), &env.ident).await;
    let (release_tx, release_rx) = watch::channel(true);
    let _release_tx = release_tx;
    let (app, events, _) = gated_app(
        env.catalog.clone(),
        config_with(
            "group_commit_linger_ms: 1000\n  group_commit_max_batch_rows: 50000",
            "write_mode: append\n    allow_mode_override: false\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
        release_rx,
    );
    let before_files = base_data_paths(env.catalog.as_ref(), &env.ident).await;
    let before_snaps = snapshot_ids(env.catalog.as_ref(), &env.ident).await;
    let writes = (1..=8).map(|id| {
        let app = app.clone();
        async move {
            post_to(
                &app,
                "/v1/tables/ns/orders/write",
                "write-token",
                json!({"records":[{"id":id,"email":format!("u{id}@example.com"),"amount":id}]}),
            )
            .await
        }
    });
    let responses = futures::future::join_all(writes).await;
    let snapshot = responses[0]["snapshot_id"].clone();
    assert!(
        responses.iter().all(|body| body["snapshot_id"] == snapshot && body["rows_affected"] == 1),
        "{responses:?}"
    );
    let added = added_paths(&before_files, &base_data_paths(env.catalog.as_ref(), &env.ident).await);
    assert_eq!(added.len(), 1, "{added:?}");
    let new_snaps: Vec<i64> = snapshot_ids(env.catalog.as_ref(), &env.ident)
        .await
        .into_iter()
        .filter(|id| !before_snaps.contains(id))
        .collect();
    assert_eq!(new_snaps.len(), 1, "{new_snaps:?}");
    assert_eq!(base_commit_count(&events.lock().unwrap(), "ns.orders"), 1);
    let keys: Vec<i64> = (1..=8).collect();
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":keys,"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), scan_id_amount(env.catalog.as_ref(), &env.ident, &keys).await);
    assert_eq!(body["stats"]["used_index"], true);
}

#[tokio::test]
async fn baseline_catalog_barrier_hides_rows_until_response() {
    let env = setup().await;
    let (release_tx, release_rx) = watch::channel(false);
    let (app, events, mut submitted) = gated_app(
        env.catalog.clone(),
        config_with(
            "group_commit_linger_ms: 0",
            "write_mode: append\n    allow_mode_override: false\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
        release_rx,
    );
    let before = snapshot_ids(env.catalog.as_ref(), &env.ident).await;
    let app_for_write = app.clone();
    let write = tokio::spawn(async move {
        post_to(
            &app_for_write,
            "/v1/tables/ns/orders/write",
            "write-token",
            json!({"records":[{"id":7,"email":"held@example.com","amount":70}]}),
        )
        .await
    });
    while *submitted.borrow() == 0 {
        submitted.changed().await.unwrap();
    }
    assert!(!write.is_finished());
    assert_eq!(events.lock().unwrap().len(), 1);
    assert_eq!(base_commit_count(&events.lock().unwrap(), "ns.orders"), 1);
    assert_eq!(snapshot_ids(env.catalog.as_ref(), &env.ident).await, before);
    assert!(base_data_paths(env.catalog.as_ref(), &env.ident).await.is_empty());
    release_tx.send(true).unwrap();
    let body = write.await.unwrap();
    assert_eq!(body["rows_affected"], 1);
    assert!(body["snapshot_id"].as_i64().is_some());
    assert_eq!(scan_id_amount(env.catalog.as_ref(), &env.ident, &[7]).await, vec![(7, 70)]);
    let after = snapshot_ids(env.catalog.as_ref(), &env.ident).await;
    assert_eq!(after.len(), before.len() + 1);
}

#[tokio::test]
async fn baseline_two_destinations_commit_separately() {
    let env = setup_pair().await;
    create_id_index(env.catalog.clone(), &env.orders).await;
    create_id_index(env.catalog.clone(), &env.alerts).await;
    let (release_tx, release_rx) = watch::channel(true);
    let _release_tx = release_tx;
    let (app, events, _) = gated_app(env.catalog.clone(), pair_config("group_commit_linger_ms: 0"), release_rx);

    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/write",
        Some("alerts-write"),
        Some(json!({"records":[{"id":1,"email":"a@example.com","amount":1}]})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/alerts/write",
        Some("orders-write"),
        Some(json!({"records":[{"id":1,"text":"high"}]})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/alerts/write",
        Some("alerts-write"),
        Some(json!({"records":[{"id":1,"email":"a@example.com","amount":1}]})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(events.lock().unwrap().is_empty(), "a rejected body must not reach the catalog");

    let orders_before = base_data_paths(env.catalog.as_ref(), &env.orders).await;
    let alerts_before = base_data_paths(env.catalog.as_ref(), &env.alerts).await;
    let orders = post_to(
        &app,
        "/v1/tables/ns/orders/write",
        "orders-write",
        json!({"records":[{"id":7,"email":"m@example.com","amount":230}]}),
    )
    .await;
    let alerts = post_to(&app, "/v1/tables/ns/alerts/write", "alerts-write", json!({"records":[{"id":7,"text":"high"}]})).await;
    assert_ne!(orders["snapshot_id"], Value::Null);
    assert_ne!(alerts["snapshot_id"], Value::Null);
    let logged = events.lock().unwrap().clone();
    assert_eq!(base_commit_count(&logged, "ns.orders"), 1);
    assert_eq!(base_commit_count(&logged, "ns.alerts"), 1);
    assert!(
        logged.iter().all(|event| {
            let bases: Vec<&str> = event.tables.iter().map(String::as_str).filter(|key| is_base_key(key)).collect();
            bases.len() <= 1
        }),
        "one catalog call must not commit both destinations: {logged:?}"
    );
    assert_eq!(added_paths(&orders_before, &base_data_paths(env.catalog.as_ref(), &env.orders).await).len(), 1);
    assert_eq!(added_paths(&alerts_before, &base_data_paths(env.catalog.as_ref(), &env.alerts).await).len(), 1);

    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("orders-read"),
        Some(json!({"column":"id","keys":[7],"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), scan_id_amount(env.catalog.as_ref(), &env.orders, &[7]).await);
    assert_eq!(body["stats"]["used_index"], true);

    let (status, alerts_body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/alerts/query",
        Some("alerts-read"),
        Some(json!({"column":"id","keys":[7],"select":["id","text"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{alerts_body}");
    assert_eq!(alerts_body["rows"][0]["text"], "high");
    assert_eq!(alerts_body["stats"]["used_index"], true);
    let orders_again = scan_id_amount(env.catalog.as_ref(), &env.orders, &[7]).await;
    assert_eq!(orders_again, vec![(7, 230)]);
}

async fn zero_linger_mor_case(version: FormatVersion) {
    let env = setup_version(version).await;
    append(&env, &[1, 2]).await;
    create_id_index(env.catalog.clone(), &env.ident).await;
    let (release_tx, release_rx) = watch::channel(true);
    let _release_tx = release_tx;
    let (app, events, _) = gated_app(
        env.catalog.clone(),
        config_with(
            "group_commit_linger_ms: 0\n  group_commit_max_batch_rows: 50000",
            "write_mode: merge_on_read\n    allow_mode_override: false\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
        release_rx,
    );
    let before_files = base_data_paths(env.catalog.as_ref(), &env.ident).await;
    let before_snaps = snapshot_ids(env.catalog.as_ref(), &env.ident).await;
    let first = post_to(
        &app,
        "/v1/tables/ns/orders/write",
        "write-token",
        json!({"records":[{"id":1,"email":"a@example.com","amount":100}]}),
    )
    .await;
    let second = post_to(
        &app,
        "/v1/tables/ns/orders/write",
        "write-token",
        json!({"records":[{"id":2,"email":"b@example.com","amount":200}]}),
    )
    .await;
    assert_ne!(first["snapshot_id"], second["snapshot_id"]);
    let added = added_paths(&before_files, &base_data_paths(env.catalog.as_ref(), &env.ident).await);
    assert_eq!(added.len(), 2, "{added:?}");
    assert!(added.iter().all(|path| !path.contains("__idx_")), "{added:?}");
    let new_snaps: Vec<i64> = snapshot_ids(env.catalog.as_ref(), &env.ident)
        .await
        .into_iter()
        .filter(|id| !before_snaps.contains(id))
        .collect();
    assert_eq!(new_snaps.len(), 2, "{new_snaps:?}");
    assert_eq!(base_commit_count(&events.lock().unwrap(), "ns.orders"), 2);

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<iceberg::scan::FileScanTask> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    let delete_paths: HashSet<String> = tasks
        .iter()
        .flat_map(|task| task.deletes())
        .filter(|delete| delete.file_type == DataContentType::PositionDeletes)
        .map(|delete| delete.file_path.clone())
        .collect();
    assert!(!delete_paths.is_empty(), "merge-on-read must write a delete file");
    assert!(added.iter().all(|path| !delete_paths.contains(path)), "{added:?} {delete_paths:?}");

    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":[1,2],"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let scanned = scan_id_amount(env.catalog.as_ref(), &env.ident, &[1, 2]).await;
    assert_eq!(scanned, vec![(1, 100), (2, 200)]);
    assert_eq!(query_pairs(&body), scanned);
    assert_eq!(body["stats"]["used_index"], true);
}

#[tokio::test]
async fn baseline_zero_linger_mor_commits_are_separate_v2() {
    zero_linger_mor_case(FormatVersion::V2).await;
}

#[tokio::test]
async fn baseline_zero_linger_mor_commits_are_separate_v3() {
    zero_linger_mor_case(FormatVersion::V3).await;
}

/// Linger 0 commits each awaited append on its own. The second request starts only after the
/// first window has closed, so a ring window does not merge them either.
#[tokio::test]
async fn sequential_zero_linger_appends_stay_separate() {
    let env = setup().await;
    let app = shared_app(
        &env,
        config_with(
            "group_commit_linger_ms: 0\n  ingest_buffer:\n    enabled: true\n    window_ms: 30",
            "write_mode: append\n    allow_mode_override: false\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
    );
    let before = snapshots(&env).await;
    let first = post(&app, json!({"records":[{"id":1,"email":"a@example.com","amount":1}]})).await;
    let second = post(&app, json!({"records":[{"id":2,"email":"b@example.com","amount":2}]})).await;
    assert_ne!(first["snapshot_id"], second["snapshot_id"]);
    assert_eq!(snapshots(&env).await, before + 2);
    assert_eq!(scan_ids(&env, &[1, 2]).await, vec![(1, 1), (2, 2)]);
}

#[tokio::test]
async fn ring_appends_share_one_base_file_and_match_scan() {
    let env = setup().await;
    create_id_index(env.catalog.clone(), &env.ident).await;
    let app = shared_app(
        &env,
        config_with(
            "group_commit_linger_ms: 0\n  ingest_buffer:\n    enabled: true\n    window_ms: 400\n    bucket_max_rows: 100",
            "write_mode: append\n    allow_mode_override: false\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
    );
    let before = base_data_paths(env.catalog.as_ref(), &env.ident).await;
    let writes = (1..=8).map(|id| {
        let app = app.clone();
        async move { post(&app, json!({"records":[{"id":id,"email":format!("u{id}@example.com"),"amount":id}]})).await }
    });
    let responses = futures::future::join_all(writes).await;
    let snapshot = responses[0]["snapshot_id"].clone();
    assert!(
        responses.iter().all(|body| body["snapshot_id"] == snapshot && body["rows_affected"] == 1),
        "{responses:?}"
    );
    let added = added_paths(&before, &base_data_paths(env.catalog.as_ref(), &env.ident).await);
    assert_eq!(added.len(), 1, "{added:?}");
    let keys: Vec<i64> = (1..=8).collect();
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":keys,"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), scan_id_amount(env.catalog.as_ref(), &env.ident, &keys).await);
    assert_eq!(body["stats"]["used_index"], true);
}

/// Overlapping ring admits and flushes, plus a lookup on the same server. Admission holds
/// the ring mutex and then the scheduler mutex. A driver that locks those in the other
/// order wedges every worker thread: writes stay in flight, lookups stop, and nothing
/// returns an error. The stress runs on its own runtime so a wedge fails this test
/// instead of parking the suite.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_ring_writes_and_lookups_do_not_wedge() {
    let env = setup().await;
    let ids: Vec<i64> = (1..=24).collect();
    append(&env, &ids).await;
    create_id_index(env.catalog.clone(), &env.ident).await;
    let app = shared_app(
        &env,
        config_with(
            "group_commit_linger_ms: 0\n  ingest_buffer:\n    enabled: true\n    window_ms: 50\n    bucket_max_rows: 32\n    ring_depth: 8\n    max_decoders: 32\n    max_concurrent_flushes: 4",
            "write_mode: merge_on_read\n    allow_mode_override: false\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
    );
    let (tx, rx) = std::sync::mpsc::channel();
    let stress_app = app.clone();
    let stress_ids = ids.clone();
    let stress = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
        let result = rt.block_on(async move {
            let mut waves = Vec::new();
            for _ in 0..3 {
                let writes = stress_ids.iter().copied().map(|id| {
                    let app = stress_app.clone();
                    async move {
                        call_on(
                            &app,
                            "POST",
                            "/v1/tables/ns/orders/write",
                            Some("write-token"),
                            Some(json!({"records":[{"id":id,"email":format!("user{id}@example.com"),"amount":id * 10 + 1}]})),
                        )
                        .await
                    }
                });
                let lookup = call_on(
                    &stress_app,
                    "POST",
                    "/v1/tables/ns/orders/query",
                    Some("read-token"),
                    Some(json!({"column":"id","keys":[1,2,3],"select":["id","amount"]})),
                );
                let (writes, lookup) = tokio::join!(futures::future::join_all(writes), lookup);
                waves.push((writes, lookup));
            }
            waves
        });
        let _ = tx.send(result);
    });
    let waves = match rx.recv_timeout(std::time::Duration::from_secs(25)) {
        Ok(waves) => {
            stress.join().unwrap();
            waves
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("ring writes and lookups wedged; scheduler and ring mutexes are locked in opposite orders")
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => match stress.join() {
            Err(payload) => std::panic::resume_unwind(payload),
            Ok(()) => panic!("ring stress exited without a result"),
        },
    };
    for (writes, lookup) in &waves {
        for (status, body) in writes {
            assert_eq!(*status, StatusCode::OK, "{body}");
            assert!(body["snapshot_id"].as_i64().is_some(), "{body}");
        }
        assert_eq!(lookup.0, StatusCode::OK, "{}", lookup.1);
    }
    let expected: Vec<(i64, i64)> = ids.iter().copied().map(|id| (id, id * 10 + 1)).collect();
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":ids,"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let scanned = scan_ids(&env, &ids).await;
    assert_eq!(scanned, expected);
    assert_eq!(query_pairs(&body), scanned);
    assert_eq!(body["stats"]["used_index"], true);
}

#[tokio::test]
async fn strict_off_appends_do_not_share_a_snapshot() {
    let env = setup().await;
    let app = shared_app(
        &env,
        config_with(
            "group_commit_linger_ms: 1000\n  ingest_buffer:\n    enabled: false",
            "write_mode: append\n    allow_mode_override: false\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
    );
    let (first, second) = tokio::join!(
        post(&app, json!({"records":[{"id":1,"email":"a@example.com","amount":1}]})),
        post(&app, json!({"records":[{"id":2,"email":"b@example.com","amount":2}]})),
    );
    assert_ne!(first["snapshot_id"], second["snapshot_id"], "{first} {second}");
    assert_eq!(scan_ids(&env, &[1, 2]).await, vec![(1, 1), (2, 2)]);
}

fn shared_app_catalog(catalog: &Arc<dyn Catalog>, cfg: ServerConfig) -> axum::Router {
    let state = Arc::new(AppState::new(catalog.clone(), Arc::new(CatalogSwapCommitter::new(catalog.clone())), cfg).unwrap());
    router(state)
}

#[tokio::test]
async fn shared_ring_writes_one_file_per_table() {
    let env = setup_pair().await;
    create_id_index(env.catalog.clone(), &env.orders).await;
    create_id_index(env.catalog.clone(), &env.alerts).await;
    let cfg = ServerConfig::from_yaml(
        r#"
server:
  listen: "127.0.0.1:8080"
  request_timeout_secs: 30
  max_json_bytes: 8388608
  max_rows: 10000
  group_commit_linger_ms: 0
  ingest_buffer:
    enabled: true
    window_ms: 400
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
    read_tokens: ["orders-read"]
    write_tokens: ["orders-write"]
    ingest_buffer:
      shared_group: telemetry
  "ns.alerts":
    write_mode: append
    allow_mode_override: false
    read_tokens: ["alerts-read"]
    write_tokens: ["alerts-write"]
    ingest_buffer:
      shared_group: telemetry
"#,
    )
    .unwrap();
    let app = shared_app_catalog(&env.catalog, cfg);
    let orders_before = base_data_paths(env.catalog.as_ref(), &env.orders).await;
    let alerts_before = base_data_paths(env.catalog.as_ref(), &env.alerts).await;
    let (orders, alerts) = tokio::join!(
        post_to(
            &app,
            "/v1/tables/ns/orders/write",
            "orders-write",
            json!({"records":[{"id":7,"email":"m@example.com","amount":230}]})
        ),
        post_to(&app, "/v1/tables/ns/alerts/write", "alerts-write", json!({"records":[{"id":7,"text":"high"}]})),
    );
    assert!(orders["snapshot_id"].as_i64().is_some(), "{orders}");
    assert!(alerts["snapshot_id"].as_i64().is_some(), "{alerts}");
    assert_eq!(added_paths(&orders_before, &base_data_paths(env.catalog.as_ref(), &env.orders).await).len(), 1);
    assert_eq!(added_paths(&alerts_before, &base_data_paths(env.catalog.as_ref(), &env.alerts).await).len(), 1);
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("orders-read"),
        Some(json!({"column":"id","keys":[7],"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(query_pairs(&body), vec![(7, 230)]);
    assert_eq!(body["stats"]["used_index"], true);
}

async fn ring_merge_matches_scan(version: FormatVersion) {
    let env = setup_version(version).await;
    append(&env, &[1, 2]).await;
    create_id_index(env.catalog.clone(), &env.ident).await;
    let app = shared_app(
        &env,
        config_with(
            "group_commit_linger_ms: 0\n  ingest_buffer:\n    enabled: true\n    window_ms: 40",
            "write_mode: merge_on_read\n    allow_mode_override: false\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
    );
    let body = post(&app, json!({"records":[{"id":1,"email":"a@example.com","amount":100}]})).await;
    assert!(body["snapshot_id"].as_i64().is_some(), "{body}");
    let (status, queried) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/query",
        Some("read-token"),
        Some(json!({"column":"id","keys":[1,2],"select":["id","amount"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{queried}");
    let scanned = scan_ids(&env, &[1, 2]).await;
    assert_eq!(scanned, vec![(1, 100), (2, 20)]);
    assert_eq!(query_pairs(&queried), scanned);
    assert_eq!(queried["stats"]["used_index"], true);
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let tasks: Vec<iceberg::scan::FileScanTask> = table.scan().build().unwrap().plan_files().await.unwrap().try_collect().await.unwrap();
    assert!(tasks.iter().any(|task| {
        task.deletes()
            .iter()
            .any(|delete| delete.file_type == iceberg::spec::DataContentType::PositionDeletes)
    }));
}

#[tokio::test]
async fn ring_merge_matches_scan_v2() {
    ring_merge_matches_scan(FormatVersion::V2).await;
}

#[tokio::test]
async fn ring_merge_matches_scan_v3() {
    ring_merge_matches_scan(FormatVersion::V3).await;
}

#[tokio::test]
async fn ring_duplicate_uses_the_existing_error_path() {
    let env = setup().await;
    create_id_index(env.catalog.clone(), &env.ident).await;
    let app = shared_app(
        &env,
        config_with(
            "group_commit_linger_ms: 0\n  ingest_buffer:\n    enabled: true\n    window_ms: 40\n    on_duplicate: reject_request",
            "write_mode: merge_on_read\n    allow_mode_override: false\n    primary_key: [\"id\"]\n    read_tokens: [\"read-token\"]\n    write_tokens: [\"write-token\"]",
        ),
    );
    let before = snapshots(&env).await;
    let (status, body) = call_on(
        &app,
        "POST",
        "/v1/tables/ns/orders/write",
        Some("write-token"),
        Some(json!({"records":[{"id":7,"email":"a@example.com","amount":1},{"id":7,"email":"b@example.com","amount":2}]})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"], "duplicate_key");
    assert_eq!(body["scope"], "request");
    assert_eq!(body["row_index"], 1);
    assert_eq!(snapshots(&env).await, before);
}

fn gauge(text: &str, name: &str, table: &str) -> i64 {
    let needle = format!("{name}{{table=\"{table}\"}} ");
    let line = text
        .lines()
        .find(|line| line.starts_with(&needle))
        .unwrap_or_else(|| panic!("{needle} missing in {text}"));
    line.split_whitespace().last().unwrap().parse().unwrap()
}

#[tokio::test]
async fn maintainer_rewrites_a_long_manifest_list_without_compacting() {
    let env = setup().await;
    for id in 0..51 {
        append(&env, &[id]).await;
    }
    let mut cfg = optimize_cfg();
    cfg.server.optimize.min_files_with_deletes = 99;
    cfg.server.optimize.min_delete_files = 99;
    cfg.server.optimize.small_file_bytes = Some(0);
    cfg.server.optimize.rewrite_manifests_plan_us = 0;
    cfg.server.optimize.layout_scan_rate = 0.0;
    cfg.server.optimize.backoff_conflicts = 99;
    cfg.server.optimize.cooldown_ms = 0;
    cfg.apply_role(ProcessRole::Maintain);
    let state = Arc::new(AppState::new(env.catalog.clone(), Arc::new(CatalogSwapCommitter::new(env.catalog.clone())), cfg).unwrap());
    let app = router(Arc::clone(&state));

    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let health = iceberg_index_ext::inspect_table(&table, None).await.unwrap();
    assert!(health.manifests > iceberg_index_ext::MAINTAINER_MANIFEST_REWRITE_MIN, "{}", health.manifests);
    assert!(health.open_partition.is_none(), "unpartitioned open partition is the whole table");
    let files_before = health.data_files;

    let action = optimize_once(&state, &env.ident).await.unwrap();
    assert!(matches!(action, iceberg_index_ext::OptimizeAction::RewriteManifests), "{action:?}");
    let after = env.catalog.load_table(&env.ident).await.unwrap();
    let after_health = iceberg_index_ext::inspect_table(&after, None).await.unwrap();
    assert_eq!(after_health.data_files, files_before, "the tick must not compact");
    assert!(after_health.manifests < health.manifests, "{} -> {}", health.manifests, after_health.manifests);

    let (status, body) = call_on(&app, "GET", "/metrics", Some("admin-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let text = body.as_str().expect("prometheus text");
    let table_name = "ns.orders";
    assert_eq!(gauge(text, "iceberg_index_table_data_files", table_name), health.data_files as i64);
    assert_eq!(gauge(text, "iceberg_index_table_mean_file_bytes", table_name), health.mean_file_bytes as i64);
    assert_eq!(gauge(text, "iceberg_index_table_manifests", table_name), health.manifests as i64);
    assert_eq!(gauge(text, "iceberg_index_table_snapshots", table_name), health.snapshot_count as i64);
    assert_eq!(gauge(text, "iceberg_index_table_delete_files", table_name), health.delete_files as i64);
    assert_eq!(
        gauge(text, "iceberg_index_table_data_files_threshold", table_name),
        iceberg_index_ext::HEALTH_DATA_FILES_THRESHOLD as i64
    );
    assert_eq!(
        gauge(text, "iceberg_index_table_manifests_threshold", table_name),
        iceberg_index_ext::HEALTH_MANIFESTS_THRESHOLD as i64
    );
    assert_eq!(gauge(text, "iceberg_index_table_delete_files_threshold", table_name), 99);
    assert!(
        text.contains("iceberg_index_table_open_partition{partition=\"table\",table=\"ns.orders\"} 1"),
        "{text}"
    );
}

#[test]
fn memory_catalog_yaml_parses() {
    let cfg = config();
    assert_eq!(cfg.server.listen, "127.0.0.1:8080");
    assert_eq!(cfg.catalog.kind, iceberg_index_ext::CatalogKind::Rest);
}

fn scrape_config(producers_yaml: &str) -> ServerConfig {
    ServerConfig::from_yaml(&format!(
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
metrics:
  scrape_token: "scrape-token"
  producers:
{producers_yaml}
admin_tokens: ["admin-token"]
tables:
  "ns.orders":
    write_mode: append
    allow_mode_override: false
    read_tokens: ["read-token"]
    write_tokens: ["write-token"]
"#
    ))
    .unwrap()
}

#[tokio::test]
async fn dedicated_scrape_token_and_health() {
    let env = setup().await;
    let app = shared_app(&env, scrape_config("    []\n"));
    let (status, body) = call_on(&app, "GET", "/health", None, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "ok");

    let (status, body) = call_on(&app, "GET", "/metrics", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    assert_eq!(body["error"], "missing_bearer_token");

    let (status, body) = call_on(&app, "GET", "/metrics", Some("admin-token"), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    assert_eq!(body["error"], "invalid_token");

    let (status, body) = call_on(&app, "GET", "/v1/metrics", Some("read-token"), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    let (status, body) = call_on(&app, "GET", "/metrics", Some("scrape-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let text = body.as_str().expect("prometheus text");
    assert!(text.contains("iceberg_index_metrics_process_up"), "{text}");
    assert!(text.lines().any(|line| !line.is_empty() && !line.starts_with('#')), "{text}");

    let (status, body) = call_on(&app, "GET", "/v1/metrics", Some("scrape-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let text = body.as_str().expect("prometheus text");
    assert!(text.contains("iceberg_index_metrics_process_up"), "{text}");
}

async fn spawn_prom_stub(body: &'static str) -> u16 {
    spawn_prom_stub_with_token(body, "scrape-token").await
}

async fn spawn_prom_stub_with_token(body: &'static str, token: &'static str) -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let app = axum::Router::new().route(
            "/metrics",
            axum::routing::get(move |headers: axum::http::HeaderMap| async move {
                let expected = format!("Bearer {token}");
                let got = headers.get(axum::http::header::AUTHORIZATION).and_then(|v| v.to_str().ok());
                if got != Some(expected.as_str()) {
                    return (
                        StatusCode::UNAUTHORIZED,
                        [(axum::http::header::CONTENT_TYPE, "text/plain; version=0.0.4")],
                        "unauthorized".to_string(),
                    );
                }
                (
                    StatusCode::OK,
                    [(axum::http::header::CONTENT_TYPE, "text/plain; version=0.0.4")],
                    body.to_string(),
                )
            }),
        );
        axum::serve(listener, app).await.unwrap();
    });
    port
}

async fn wait_tcp(port: u16) {
    for _ in 0..50 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("listener on {port} did not start");
}

#[tokio::test]
async fn rest_aggregates_producer_series() {
    let env = setup().await;
    let writer_port = spawn_prom_stub("# TYPE iceberg_index_write_requests_total counter\niceberg_index_write_requests_total{table=\"ns.orders\"} 4\n").await;
    let query_port = spawn_prom_stub("# TYPE iceberg_index_query_requests_total counter\niceberg_index_query_requests_total{table=\"ns.orders\"} 5\n").await;
    wait_tcp(writer_port).await;
    wait_tcp(query_port).await;
    let yaml = format!(
        "    - role: writer\n      url: \"http://127.0.0.1:{writer_port}\"\n      instance: writer-1\n    - role: query\n      url: \"http://127.0.0.1:{query_port}\"\n      instance: query-1"
    );
    let app = shared_app(&env, scrape_config(&yaml));
    let (status, body) = call_on(&app, "GET", "/metrics", Some("scrape-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let text = body.as_str().expect("prometheus text");
    assert!(
        text.contains("iceberg_index_write_requests_total{role=\"writer\",table=\"ns.orders\"} 4"),
        "{text}"
    );
    assert!(
        text.contains("iceberg_index_query_requests_total{role=\"query\",table=\"ns.orders\"} 5"),
        "{text}"
    );
    assert!(
        text.contains("iceberg_index_metrics_scrape_up{instance=\"writer-1\",role=\"writer\"} 1"),
        "{text}"
    );
    assert!(
        text.contains("iceberg_index_metrics_scrape_duration_seconds{instance=\"writer-1\",role=\"writer\"}"),
        "{text}"
    );
    assert!(text.contains("iceberg_index_metrics_process_up"), "{text}");

    let (status, body) = call_on(&app, "GET", "/v1/metrics", Some("scrape-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let text = body.as_str().expect("prometheus text");
    assert!(
        text.contains("iceberg_index_write_requests_total{role=\"writer\",table=\"ns.orders\"} 4"),
        "{text}"
    );
}

#[tokio::test]
async fn rest_keeps_series_when_one_producer_is_down() {
    let env = setup().await;
    let writer_port = spawn_prom_stub("# TYPE iceberg_index_write_requests_total counter\niceberg_index_write_requests_total{table=\"ns.orders\"} 4\n").await;
    wait_tcp(writer_port).await;
    let yaml = format!(
        "    - role: writer\n      url: \"http://127.0.0.1:{writer_port}\"\n      instance: writer-1\n    - role: query\n      url: \"http://127.0.0.1:1\"\n      instance: query-down"
    );
    let app = shared_app(&env, scrape_config(&yaml));
    let (status, body) = call_on(&app, "GET", "/metrics", Some("scrape-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let text = body.as_str().expect("prometheus text");
    assert!(
        text.contains("iceberg_index_write_requests_total{role=\"writer\",table=\"ns.orders\"} 4"),
        "{text}"
    );
    assert!(
        text.contains("iceberg_index_metrics_scrape_up{instance=\"writer-1\",role=\"writer\"} 1"),
        "{text}"
    );
    assert!(
        text.contains("iceberg_index_metrics_scrape_up{instance=\"query-down\",role=\"query\"} 0"),
        "{text}"
    );
}

#[tokio::test]
async fn rest_sends_producer_token_when_configured() {
    let env = setup().await;
    let writer_port = spawn_prom_stub_with_token(
        "# TYPE iceberg_index_write_requests_total counter\niceberg_index_write_requests_total{table=\"ns.orders\"} 7\n",
        "producer-token",
    )
    .await;
    wait_tcp(writer_port).await;
    let mut cfg = scrape_config(&format!(
        "    - role: writer\n      url: \"http://127.0.0.1:{writer_port}\"\n      instance: writer-1"
    ));
    cfg.metrics.producer_token = Some("producer-token".into());
    let app = shared_app(&env, cfg);
    let (status, body) = call_on(&app, "GET", "/metrics", Some("scrape-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let text = body.as_str().expect("prometheus text");
    assert!(
        text.contains("iceberg_index_write_requests_total{role=\"writer\",table=\"ns.orders\"} 7"),
        "{text}"
    );
}

#[cfg(feature = "pg")]
#[tokio::test]
async fn rest_aggregates_live_pg_producer_with_scrape_token() {
    let env = setup().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let metrics = iceberg_index_ext::pg::ProducerMetrics::new("writer", "pg-writer").unwrap();
    tokio::spawn(async move {
        if let Err(err) = iceberg_index_ext::pg::serve_metrics_on(listener, metrics, "scrape-token".into()).await {
            eprintln!("metrics: {err}");
        }
    });
    wait_tcp(port).await;
    let yaml = format!("    - role: writer\n      url: \"http://127.0.0.1:{port}\"\n      instance: pg-writer");
    let app = shared_app(&env, scrape_config(&yaml));
    let (status, body) = call_on(&app, "GET", "/metrics", Some("scrape-token"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let text = body.as_str().expect("prometheus text");
    assert!(text.contains("iceberg_index_metrics_process_up{role=\"writer\"} 1"), "{text}");
    assert!(
        text.contains("iceberg_index_metrics_scrape_up{instance=\"pg-writer\",role=\"writer\"} 1"),
        "{text}"
    );
    assert!(!text.contains("iceberg_index_metrics_process_up{instance=\"pg-writer\""), "{text}");
}

#[tokio::test]
async fn rest_metrics_503_when_no_producer_answers() {
    let env = setup().await;
    let app = shared_app(
        &env,
        scrape_config("    - role: writer\n      url: \"http://127.0.0.1:1\"\n      instance: writer-down"),
    );
    let (status, body) = call_on(&app, "GET", "/metrics", Some("scrape-token"), None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let text = body.as_str().expect("prometheus text");
    assert!(
        text.contains("iceberg_index_metrics_scrape_up{instance=\"writer-down\",role=\"writer\"} 0"),
        "{text}"
    );
    assert!(
        text.contains("iceberg_index_metrics_scrape_duration_seconds{instance=\"writer-down\",role=\"writer\"}"),
        "{text}"
    );
}
