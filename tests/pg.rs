//! Postgres wire frontend: CRUD through `tokio-postgres`, against a memory catalog.
#![cfg(feature = "pg")]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::FormatVersion;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};
use iceberg_index_ext::pg::{PgConfig, PgSection, PgTableSection, ProducerMetrics, serve_metrics_on, serve_on};
use iceberg_index_ext::{
    CatalogKind, CatalogSection, CatalogSwapCommitter, CommitInterceptor, IndexDefaults, InterceptingCommitter, PartitionStrategy, StorageKind, StorageSection,
    TableChange,
};
use tokio::net::TcpListener;
use tokio_postgres::{Client, NoTls};

struct Boot {
    _dir: tempfile::TempDir,
    port: u16,
    catalog: Arc<dyn Catalog>,
    commits: Arc<AtomicUsize>,
    conflicts: Arc<AtomicUsize>,
}

#[derive(Debug)]
struct Observe {
    commits: Arc<AtomicUsize>,
    conflicts: Arc<AtomicUsize>,
}

#[async_trait]
impl CommitInterceptor for Observe {
    async fn before_commit(&self, _changes: &[TableChange]) -> iceberg::Result<()> {
        self.commits.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn after_commit(&self, _changes: &[TableChange], result: iceberg::Result<()>) -> iceberg::Result<()> {
        match result {
            Ok(()) => Ok(()),
            Err(err) if iceberg_index_ext::is_conflict(&err) => {
                self.conflicts.fetch_add(1, Ordering::SeqCst);
                Err(err)
            }
            Err(err) => Err(err),
        }
    }
}

async fn boot() -> Boot {
    boot_with(0, 50_000).await
}

async fn boot_with(linger_ms: u64, max_rows: u64) -> Boot {
    boot_with_tables(linger_ms, max_rows, BTreeMap::new()).await
}

async fn boot_with_tables(linger_ms: u64, max_rows: u64, tables: BTreeMap<String, PgTableSection>) -> Boot {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load("mem", HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), path.clone())]))
        .await
        .unwrap();
    let catalog: Arc<dyn Catalog> = Arc::new(catalog);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let config = PgConfig {
        pg: PgSection {
            listen: format!("127.0.0.1:{port}"),
            catalog_name: "ice".to_string(),
            schema: "ns".to_string(),
            group_commit_linger_ms: linger_ms,
            group_commit_max_batch_rows: max_rows,
        },
        catalog: CatalogSection {
            kind: CatalogKind::Memory,
            uri: None,
            warehouse: None,
            prefix: None,
            token: None,
            storage: StorageSection {
                kind: StorageKind::Local,
                endpoint: None,
                access_key_id: None,
                secret_access_key: None,
                region: None,
                path_style_access: true,
                warehouse_path: Some(path),
            },
        },
        metrics: Default::default(),
        read_tokens: vec!["read-secret".to_string()],
        write_tokens: vec![],
        admin_tokens: vec!["secret".to_string()],
        tables,
    };
    let served = Arc::clone(&catalog);
    let commits = Arc::new(AtomicUsize::new(0));
    let conflicts = Arc::new(AtomicUsize::new(0));
    let committer = Arc::new(InterceptingCommitter::new(
        Arc::new(CatalogSwapCommitter::new(Arc::clone(&catalog))),
        Arc::new(Observe {
            commits: Arc::clone(&commits),
            conflicts: Arc::clone(&conflicts),
        }),
    ));
    tokio::spawn(async move {
        if let Err(err) = serve_on(listener, config, served, committer).await {
            eprintln!("pg server: {err}");
        }
    });
    Boot {
        _dir: dir,
        port,
        catalog,
        commits,
        conflicts,
    }
}

async fn connect(port: u16, password: &str) -> Client {
    let config = format!("host=127.0.0.1 port={port} user=alice password={password} dbname=ice");
    let mut last = None;
    for _ in 0..50 {
        match tokio_postgres::connect(&config, NoTls).await {
            Ok((client, conn)) => {
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                return client;
            }
            Err(err) => {
                last = Some(err);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    panic!("connect: {}", last.unwrap());
}

async fn exec(client: &Client, sql: &str) {
    client.batch_execute(sql).await.unwrap_or_else(|err| {
        let detail = err
            .as_db_error()
            .map(|db| format!("{} {}", db.code().code(), db.message()))
            .unwrap_or_else(|| err.to_string());
        panic!("{sql}: {detail}");
    });
}

fn triples(rows: &[tokio_postgres::Row]) -> Vec<(i64, String, i64)> {
    let mut out: Vec<_> = rows.iter().map(|row| (row.get(0), row.get(1), row.get(2))).collect();
    out.sort();
    out
}

fn db_code(err: &tokio_postgres::Error) -> Option<String> {
    err.code().map(|code| code.code().to_string())
}

async fn exec_err(client: &Client, sql: &str) -> tokio_postgres::Error {
    client.batch_execute(sql).await.expect_err(sql)
}

async fn snapshot_count(catalog: &Arc<dyn Catalog>, table: &str) -> usize {
    let ident = TableIdent::new(NamespaceIdent::new("ns".to_string()), table.to_string());
    catalog.load_table(&ident).await.unwrap().metadata().snapshots().count()
}

async fn setup_orders(client: &Client, version: FormatVersion) {
    let ver = match version {
        FormatVersion::V2 => "2",
        FormatVersion::V3 => "3",
        FormatVersion::V1 => panic!("this frontend creates format version 2 or 3"),
    };
    exec(client, "CREATE SCHEMA ns").await;
    exec(
        client,
        &format!(
            "CREATE TABLE ns.orders (id bigint not null, email varchar, amount bigint) WITH (format_version = {ver}, primary_key = 'id', write_mode = 'merge_on_read')"
        ),
    )
    .await;
    exec(client, "CREATE INDEX idx_id ON ns.orders (id) WITH (buckets = 4)").await;
    exec(client, "CREATE INDEX idx_email ON ns.orders (email) WITH (buckets = 4)").await;
}

async fn scan_oracle(client: &Client, email: &str) -> Vec<(i64, String, i64)> {
    let indexed = triples(
        &client
            .query("SELECT id, email, amount FROM ns.orders WHERE email = $1", &[&email])
            .await
            .unwrap(),
    );
    let scanned = triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap())
        .into_iter()
        .filter(|row| row.1 == email)
        .collect::<Vec<_>>();
    assert_eq!(indexed, scanned, "indexed lookup must match a full scan");
    indexed
}

async fn case(version: FormatVersion) {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    let ver = match version {
        FormatVersion::V2 => "2",
        FormatVersion::V3 => "3",
        FormatVersion::V1 => panic!("this frontend creates format version 2 or 3"),
    };
    exec(&client, "CREATE SCHEMA ns").await;
    exec(
        &client,
        &format!(
            "CREATE TABLE ns.orders (id bigint not null, email varchar, amount bigint) WITH (format_version = {ver}, primary_key = 'id', write_mode = 'merge_on_read')"
        ),
    )
    .await;
    exec(&client, "CREATE INDEX idx_id ON ns.orders (id) WITH (buckets = 4)").await;
    exec(&client, "CREATE INDEX idx_email ON ns.orders (email) WITH (buckets = 4)").await;
    exec(&client, "BEGIN").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10), (2, 'b@x', 20)").await;
    exec(&client, "COMMIT").await;

    let plan_rows = client.query("EXPLAIN SELECT id FROM ns.orders WHERE email = 'a@x'", &[]).await.unwrap();
    let plan = plan_rows.iter().map(|row| row.get::<_, String>(1)).collect::<Vec<_>>().join("\n");
    assert!(plan.contains("IndexedIcebergScanExec"), "{plan}");

    let indexed = triples(&client.query("SELECT id, email, amount FROM ns.orders WHERE email = 'a@x'", &[]).await.unwrap());
    let scanned = triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap())
        .into_iter()
        .filter(|row| row.1 == "a@x")
        .collect::<Vec<_>>();
    assert_eq!(indexed, scanned);
    assert_eq!(indexed, vec![(1, "a@x".to_string(), 10)]);

    exec(&client, "UPDATE ns.orders SET amount = 11 WHERE email = 'a@x'").await;
    exec(&client, "DELETE FROM ns.orders WHERE id = 2").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (3, 'c@x', 30)").await;

    let indexed = triples(&client.query("SELECT id, email, amount FROM ns.orders WHERE email = 'c@x'", &[]).await.unwrap());
    let scanned = triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap());
    let from_scan = scanned.iter().filter(|row| row.1 == "c@x").cloned().collect::<Vec<_>>();
    assert_eq!(indexed, from_scan);
    assert_eq!(indexed, vec![(3, "c@x".to_string(), 30)]);
    assert_eq!(scanned, vec![(1, "a@x".to_string(), 11), (3, "c@x".to_string(), 30)]);

    let bound = client.query("SELECT id FROM ns.orders WHERE email = $1", &[&"c@x"]).await.unwrap();
    assert_eq!(bound.len(), 1);
    assert_eq!(bound[0].get::<_, i64>(0), 3);

    exec(&client, "SET iceberg.write_mode = append").await;
    let mode: String = client.query_one("SHOW iceberg.write_mode", &[]).await.unwrap().get(0);
    assert_eq!(mode, "append");

    let refreshed = client.query("REFRESH INDEX idx_email ON ns.orders", &[]).await.unwrap();
    assert_eq!(refreshed.len(), 1);

    let version_text: String = client.query_one("SELECT version()", &[]).await.unwrap().get(0);
    assert!(version_text.contains("iceberg-index-ext"), "{version_text}");
    let database: String = client.query_one("SELECT current_database()", &[]).await.unwrap().get(0);
    assert_eq!(database, "ice");
    let schemas: Vec<String> = client
        .query("SELECT nspname FROM pg_catalog.pg_namespace", &[])
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert!(schemas.iter().any(|name| name == "ns"), "{schemas:?}");

    let reader = connect(boot.port, "read-secret").await;
    let rows = reader.query("SELECT id FROM ns.orders", &[]).await.unwrap();
    assert_eq!(rows.len(), 2);
    let denied = reader
        .batch_execute("INSERT INTO ns.orders (id, email, amount) VALUES (9, 'z@x', 1)")
        .await
        .unwrap_err();
    assert_eq!(denied.code().map(|code| code.code()), Some("42501"));
}

#[tokio::test]
async fn pg_client_disconnect_closes_the_socket() {
    let boot = boot().await;
    let config = format!("host=127.0.0.1 port={} user=alice password=secret dbname=ice", boot.port);
    let mut last = None;
    let (client, conn) = 'connect: {
        for _ in 0..50 {
            match tokio_postgres::connect(&config, NoTls).await {
                Ok(pair) => break 'connect pair,
                Err(err) => {
                    last = Some(err);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        panic!("connect: {}", last.unwrap());
    };
    let conn = tokio::spawn(conn);
    let version: String = client.query_one("SELECT version()", &[]).await.unwrap().get(0);
    assert!(version.contains("iceberg-index-ext"), "{version}");
    drop(client);
    let finished = tokio::time::timeout(Duration::from_secs(2), conn).await;
    assert!(finished.is_ok(), "server left the socket open after the client disconnected");
    finished.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn pg_crud_v2() {
    case(FormatVersion::V2).await;
}

#[tokio::test]
async fn pg_crud_v3() {
    case(FormatVersion::V3).await;
}

#[tokio::test]
async fn pg_aligned_index_drop_and_expire() {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    exec(&client, "CREATE SCHEMA ns").await;
    exec(
        &client,
        "CREATE TABLE ns.events (id bigint not null, email varchar) WITH (format_version = 2, partition_by = 'identity(id)', primary_key = 'id')",
    )
    .await;
    exec(&client, "INSERT INTO ns.events (id, email) VALUES (1, 'a@x')").await;
    exec(&client, "CREATE INDEX idx_email ON ns.events (email) WITH (strategy = aligned, buckets = 4)").await;

    let ident = TableIdent::new(NamespaceIdent::new("ns".to_string()), "events".to_string());
    let table = boot.catalog.load_table(&ident).await.unwrap();
    let def = iceberg_index_ext::get_index(table.metadata(), "idx_email").unwrap().unwrap();
    assert_eq!(def.strategy, PartitionStrategy::Aligned);
    let index_ident = TableIdent::new(ident.namespace().clone(), def.index_table.clone());

    let expired = client
        .query_one("SELECT base_expired, index_expired FROM iceberg_expire_snapshots('ns.events')", &[])
        .await
        .unwrap();
    let _base: i64 = expired.get(0);
    let _index: i64 = expired.get(1);

    exec(&client, "DROP TABLE ns.events").await;
    assert!(!boot.catalog.table_exists(&ident).await.unwrap());
    assert!(!boot.catalog.table_exists(&index_ident).await.unwrap());
}

async fn concurrent_mor_inserts(version: FormatVersion) {
    // One row per group, so the two statements cannot share a snapshot. The table lock
    // makes the second plan against the snapshot the first just committed.
    let boot = boot_with(0, 1).await;
    let client = connect(boot.port, "secret").await;
    let ver = match version {
        FormatVersion::V2 => "2",
        FormatVersion::V3 => "3",
        FormatVersion::V1 => panic!("this frontend creates format version 2 or 3"),
    };
    exec(&client, "CREATE SCHEMA ns").await;
    exec(
        &client,
        &format!(
            "CREATE TABLE ns.orders (id bigint not null, email varchar, amount bigint) WITH (format_version = {ver}, primary_key = 'id', write_mode = 'merge_on_read')"
        ),
    )
    .await;
    exec(&client, "CREATE INDEX idx_id ON ns.orders (id) WITH (buckets = 4)").await;
    let before = boot.commits.load(Ordering::SeqCst);
    let left = connect(boot.port, "secret").await;
    let right = connect(boot.port, "secret").await;
    let (a, b) = tokio::join!(
        left.batch_execute("INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10)"),
        right.batch_execute("INSERT INTO ns.orders (id, email, amount) VALUES (2, 'b@x', 20)"),
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(boot.conflicts.load(Ordering::SeqCst), 0, "stale plans must not reach the catalog");
    let wrote = boot.commits.load(Ordering::SeqCst) - before;
    assert!(wrote > 0, "both inserts commit");
    let rows = triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap());
    assert_eq!(rows, vec![(1, "a@x".to_string(), 10), (2, "b@x".to_string(), 20)]);
}

#[tokio::test]
async fn concurrent_merge_inserts_do_not_conflict_v2() {
    concurrent_mor_inserts(FormatVersion::V2).await;
}

#[tokio::test]
async fn concurrent_merge_inserts_do_not_conflict_v3() {
    concurrent_mor_inserts(FormatVersion::V3).await;
}

#[test]
fn pg_yaml_file_loads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pg.yaml");
    std::fs::write(
        &path,
        r#"
pg:
  listen: "127.0.0.1:5432"
  catalog_name: ice
  schema: ns
catalog:
  type: memory
  storage:
    type: local
    warehouse_path: "/tmp/iceberg-pg-yaml"
read_tokens: ["read-secret"]
admin_tokens: ["secret"]
"#,
    )
    .unwrap();
    let cfg = PgConfig::from_path(&path).unwrap();
    assert_eq!(cfg.pg.listen, "127.0.0.1:5432");
    assert_eq!(cfg.pg.schema, "ns");
    assert_eq!(cfg.catalog.kind, CatalogKind::Memory);
    assert_eq!(cfg.read_tokens, vec!["read-secret".to_string()]);
}

#[tokio::test]
async fn concurrent_inserts_share_one_snapshot() {
    let boot = boot_with(400, 50_000).await;
    let client = connect(boot.port, "secret").await;
    exec(&client, "CREATE SCHEMA ns").await;
    exec(
        &client,
        "CREATE TABLE ns.orders (id bigint not null, email varchar, amount bigint) WITH (format_version = 2)",
    )
    .await;
    let ident = TableIdent::new(NamespaceIdent::new("ns".to_string()), "orders".to_string());
    let before = boot.catalog.load_table(&ident).await.unwrap().metadata().snapshots().count();
    let commits_before = boot.commits.load(Ordering::SeqCst);
    let left = connect(boot.port, "secret").await;
    let right = connect(boot.port, "secret").await;
    let (a, b) = tokio::join!(
        left.batch_execute("INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10)"),
        right.batch_execute("INSERT INTO ns.orders (id, email, amount) VALUES (2, 'b@x', 20)"),
    );
    a.unwrap();
    b.unwrap();
    let snaps = boot.catalog.load_table(&ident).await.unwrap().metadata().snapshots().count();
    assert_eq!(snaps, before + 1, "peers inside the linger window share a snapshot");
    assert_eq!(boot.commits.load(Ordering::SeqCst) - commits_before, 1);
    let rows = triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap());
    assert_eq!(rows, vec![(1, "a@x".to_string(), 10), (2, "b@x".to_string(), 20)]);

    let holder = connect(boot.port, "secret").await;
    exec(&holder, "BEGIN").await;
    exec(&holder, "INSERT INTO ns.orders (id, email, amount) VALUES (3, 'c@x', 30)").await;
    let snaps_during = boot.catalog.load_table(&ident).await.unwrap().metadata().snapshots().count();
    assert_eq!(snaps_during, snaps, "an open transaction does not join the autocommit snapshot");
    let visible = triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap());
    assert_eq!(visible, vec![(1, "a@x".to_string(), 10), (2, "b@x".to_string(), 20)]);
    exec(&holder, "ROLLBACK").await;
}

async fn rollback_undoes_insert(version: FormatVersion) {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, version).await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10)").await;
    let before = snapshot_count(&boot.catalog, "orders").await;
    exec(&client, "BEGIN").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (2, 'b@x', 20)").await;
    let seen = scan_oracle(&client, "b@x").await;
    assert_eq!(seen, vec![(2, "b@x".to_string(), 20)]);
    exec(&client, "ROLLBACK").await;
    assert_eq!(snapshot_count(&boot.catalog, "orders").await, before);
    let gone = scan_oracle(&client, "b@x").await;
    assert!(gone.is_empty(), "{gone:?}");
    let kept = scan_oracle(&client, "a@x").await;
    assert_eq!(kept, vec![(1, "a@x".to_string(), 10)]);
}

#[tokio::test]
async fn rollback_undoes_insert_v2() {
    rollback_undoes_insert(FormatVersion::V2).await;
}

#[tokio::test]
async fn rollback_undoes_insert_v3() {
    rollback_undoes_insert(FormatVersion::V3).await;
}

async fn commit_publishes_one_snapshot(version: FormatVersion) {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, version).await;
    let before = snapshot_count(&boot.catalog, "orders").await;
    exec(&client, "BEGIN").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10)").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (2, 'b@x', 20)").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (3, 'c@x', 30)").await;
    assert_eq!(snapshot_count(&boot.catalog, "orders").await, before, "buffered inserts are not committed yet");
    exec(&client, "COMMIT").await;
    assert_eq!(snapshot_count(&boot.catalog, "orders").await, before + 1);
    let rows = triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap());
    assert_eq!(rows, vec![(1, "a@x".to_string(), 10), (2, "b@x".to_string(), 20), (3, "c@x".to_string(), 30)]);
    assert_eq!(scan_oracle(&client, "b@x").await, vec![(2, "b@x".to_string(), 20)]);
}

#[tokio::test]
async fn commit_publishes_one_snapshot_v2() {
    commit_publishes_one_snapshot(FormatVersion::V2).await;
}

#[tokio::test]
async fn commit_publishes_one_snapshot_v3() {
    commit_publishes_one_snapshot(FormatVersion::V3).await;
}

async fn isolation_and_session_buffers(version: FormatVersion) {
    let boot = boot().await;
    let setup = connect(boot.port, "secret").await;
    setup_orders(&setup, version).await;
    exec(&setup, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10)").await;

    let a = connect(boot.port, "secret").await;
    let b = connect(boot.port, "secret").await;
    exec(&a, "BEGIN").await;
    exec(&b, "BEGIN").await;
    exec(&a, "INSERT INTO ns.orders (id, email, amount) VALUES (2, 'b@x', 20)").await;
    exec(&b, "INSERT INTO ns.orders (id, email, amount) VALUES (3, 'c@x', 30)").await;

    assert_eq!(scan_oracle(&a, "b@x").await, vec![(2, "b@x".to_string(), 20)]);
    assert!(scan_oracle(&a, "c@x").await.is_empty());
    assert_eq!(scan_oracle(&b, "c@x").await, vec![(3, "c@x".to_string(), 30)]);
    assert!(scan_oracle(&b, "b@x").await.is_empty());
    assert!(scan_oracle(&setup, "b@x").await.is_empty());
    assert!(scan_oracle(&setup, "c@x").await.is_empty());

    exec(&a, "COMMIT").await;
    assert_eq!(scan_oracle(&setup, "b@x").await, vec![(2, "b@x".to_string(), 20)]);
    assert!(scan_oracle(&setup, "c@x").await.is_empty());
    assert_eq!(scan_oracle(&b, "b@x").await, vec![(2, "b@x".to_string(), 20)]);
    assert_eq!(scan_oracle(&b, "c@x").await, vec![(3, "c@x".to_string(), 30)]);
    exec(&b, "ROLLBACK").await;
    assert!(scan_oracle(&setup, "c@x").await.is_empty());
}

#[tokio::test]
async fn isolation_and_session_buffers_v2() {
    isolation_and_session_buffers(FormatVersion::V2).await;
}

#[tokio::test]
async fn isolation_and_session_buffers_v3() {
    isolation_and_session_buffers(FormatVersion::V3).await;
}

async fn mixed_dml_is_atomic(version: FormatVersion) {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, version).await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10)").await;
    let before = snapshot_count(&boot.catalog, "orders").await;

    exec(&client, "BEGIN").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (2, 'b@x', 20)").await;
    exec(&client, "UPDATE ns.orders SET amount = 21 WHERE id = 2").await;
    exec(&client, "DELETE FROM ns.orders WHERE id = 1").await;
    let inside = triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap());
    assert_eq!(inside, vec![(2, "b@x".to_string(), 21)]);
    assert_eq!(scan_oracle(&client, "b@x").await, vec![(2, "b@x".to_string(), 21)]);
    exec(&client, "ROLLBACK").await;
    assert_eq!(snapshot_count(&boot.catalog, "orders").await, before);
    assert_eq!(
        triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap()),
        vec![(1, "a@x".to_string(), 10)]
    );

    exec(&client, "BEGIN").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (2, 'b@x', 20)").await;
    exec(&client, "UPDATE ns.orders SET amount = 21 WHERE id = 2").await;
    exec(&client, "DELETE FROM ns.orders WHERE id = 1").await;
    exec(&client, "COMMIT").await;
    assert_eq!(snapshot_count(&boot.catalog, "orders").await, before + 1);
    let after = triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap());
    assert_eq!(after, vec![(2, "b@x".to_string(), 21)]);
    assert_eq!(scan_oracle(&client, "b@x").await, vec![(2, "b@x".to_string(), 21)]);
    assert!(scan_oracle(&client, "a@x").await.is_empty());
}

#[tokio::test]
async fn mixed_dml_is_atomic_v2() {
    mixed_dml_is_atomic(FormatVersion::V2).await;
}

#[tokio::test]
async fn mixed_dml_is_atomic_v3() {
    mixed_dml_is_atomic(FormatVersion::V3).await;
}

#[tokio::test]
async fn ddl_is_rejected_while_a_transaction_is_open() {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, FormatVersion::V2).await;
    exec(&client, "BEGIN").await;
    for sql in [
        "CREATE TABLE ns.other (id bigint)",
        "CREATE INDEX idx_amount ON ns.orders (amount) WITH (buckets = 4)",
        "ALTER TABLE ns.orders SET TBLPROPERTIES ('ext.write-mode' = 'append')",
        "DROP TABLE ns.orders",
        "DROP INDEX idx_email ON ns.orders",
        "REFRESH INDEX idx_id ON ns.orders",
        "SELECT * FROM iceberg_expire_snapshots('ns.orders')",
        "SELECT * FROM iceberg_compact_data('ns.orders')",
    ] {
        let err = exec_err(&client, sql).await;
        assert_eq!(db_code(&err).as_deref(), Some("0A000"), "{sql}: {err}");
        exec(&client, "ROLLBACK").await;
        exec(&client, "BEGIN").await;
    }
    exec(&client, "ROLLBACK").await;
    exec(&client, "CREATE TABLE ns.other (id bigint)").await;
}

#[tokio::test]
async fn failed_transaction_requires_rollback() {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, FormatVersion::V2).await;
    exec(&client, "BEGIN").await;
    let err = exec_err(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10), (1, 'b@x', 20)").await;
    assert!(db_code(&err).is_some(), "{err}");
    let aborted = exec_err(&client, "SELECT id FROM ns.orders").await;
    assert_eq!(db_code(&aborted).as_deref(), Some("25P02"));
    let commit = exec_err(&client, "COMMIT").await;
    assert_eq!(db_code(&commit).as_deref(), Some("25P02"));
    exec(&client, "ROLLBACK").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10)").await;
}

#[tokio::test]
async fn buffer_cap_fails_the_transaction() {
    let boot = boot_with(0, 2).await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, FormatVersion::V2).await;
    exec(&client, "BEGIN").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10)").await;
    let err = exec_err(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (2, 'b@x', 20), (3, 'c@x', 30)").await;
    assert_eq!(db_code(&err).as_deref(), Some("54000"), "{err}");
    exec(&client, "ROLLBACK").await;
    assert!(triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap()).is_empty());
}

async fn transactional_update_delete_committed(version: FormatVersion) {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, version).await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10), (2, 'b@x', 20)").await;
    let before = snapshot_count(&boot.catalog, "orders").await;

    exec(&client, "BEGIN").await;
    exec(&client, "UPDATE ns.orders SET amount = 11 WHERE email = 'a@x'").await;
    exec(&client, "DELETE FROM ns.orders WHERE id = 2").await;
    assert_eq!(scan_oracle(&client, "a@x").await, vec![(1, "a@x".to_string(), 11)]);
    assert!(scan_oracle(&client, "b@x").await.is_empty());
    let other = connect(boot.port, "secret").await;
    assert_eq!(scan_oracle(&other, "a@x").await, vec![(1, "a@x".to_string(), 10)]);
    assert_eq!(scan_oracle(&other, "b@x").await, vec![(2, "b@x".to_string(), 20)]);
    exec(&client, "ROLLBACK").await;
    assert_eq!(snapshot_count(&boot.catalog, "orders").await, before);
    assert_eq!(scan_oracle(&client, "a@x").await, vec![(1, "a@x".to_string(), 10)]);

    exec(&client, "BEGIN").await;
    exec(&client, "UPDATE ns.orders SET amount = 11 WHERE email = 'a@x'").await;
    exec(&client, "DELETE FROM ns.orders WHERE id = 2").await;
    exec(&client, "COMMIT").await;
    assert_eq!(snapshot_count(&boot.catalog, "orders").await, before + 1);
    assert_eq!(scan_oracle(&client, "a@x").await, vec![(1, "a@x".to_string(), 11)]);
    assert!(scan_oracle(&client, "b@x").await.is_empty());
    assert_eq!(
        triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap()),
        vec![(1, "a@x".to_string(), 11)]
    );
}

#[tokio::test]
async fn transactional_update_delete_committed_v2() {
    transactional_update_delete_committed(FormatVersion::V2).await;
}

#[tokio::test]
async fn transactional_update_delete_committed_v3() {
    transactional_update_delete_committed(FormatVersion::V3).await;
}

async fn merge_insert_replaces_committed_key(version: FormatVersion) {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, version).await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10)").await;
    let before = snapshot_count(&boot.catalog, "orders").await;
    exec(&client, "BEGIN").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 99)").await;
    assert_eq!(scan_oracle(&client, "a@x").await, vec![(1, "a@x".to_string(), 99)]);
    exec(&client, "COMMIT").await;
    assert_eq!(snapshot_count(&boot.catalog, "orders").await, before + 1);
    assert_eq!(scan_oracle(&client, "a@x").await, vec![(1, "a@x".to_string(), 99)]);
    assert_eq!(
        triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap()),
        vec![(1, "a@x".to_string(), 99)]
    );
}

#[tokio::test]
async fn merge_insert_replaces_committed_key_v2() {
    merge_insert_replaces_committed_key(FormatVersion::V2).await;
}

#[tokio::test]
async fn merge_insert_replaces_committed_key_v3() {
    merge_insert_replaces_committed_key(FormatVersion::V3).await;
}

#[tokio::test]
async fn transaction_rejects_a_second_table() {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, FormatVersion::V2).await;
    exec(
        &client,
        "CREATE TABLE ns.other (id bigint not null, email varchar, amount bigint) WITH (format_version = 2, primary_key = 'id', write_mode = 'merge_on_read')",
    )
    .await;
    exec(&client, "CREATE INDEX idx_other_id ON ns.other (id) WITH (buckets = 4)").await;
    exec(&client, "BEGIN").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10)").await;
    let err = exec_err(&client, "INSERT INTO ns.other (id, email, amount) VALUES (1, 'z@x', 1)").await;
    assert_eq!(db_code(&err).as_deref(), Some("0A000"), "{err}");
    exec(&client, "ROLLBACK").await;
    assert!(triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap()).is_empty());
}

async fn merge_last_insert_wins(version: FormatVersion) {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, version).await;
    let before = snapshot_count(&boot.catalog, "orders").await;
    exec(&client, "BEGIN").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10)").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 20)").await;
    assert_eq!(scan_oracle(&client, "a@x").await, vec![(1, "a@x".to_string(), 20)]);
    exec(&client, "COMMIT").await;
    assert_eq!(snapshot_count(&boot.catalog, "orders").await, before + 1);
    assert_eq!(scan_oracle(&client, "a@x").await, vec![(1, "a@x".to_string(), 20)]);
    assert_eq!(
        triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap()),
        vec![(1, "a@x".to_string(), 20)]
    );
}

#[tokio::test]
async fn merge_last_insert_wins_v2() {
    merge_last_insert_wins(FormatVersion::V2).await;
}

#[tokio::test]
async fn merge_last_insert_wins_v3() {
    merge_last_insert_wins(FormatVersion::V3).await;
}

async fn append_then_merge_replaces_one_key(version: FormatVersion) {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, version).await;
    exec(&client, "SET iceberg.write_mode = append").await;
    exec(&client, "BEGIN").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10), (2, 'b@x', 20)").await;
    exec(&client, "SET iceberg.write_mode = merge_on_read").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (2, 'b@x', 99)").await;
    assert_eq!(scan_oracle(&client, "a@x").await, vec![(1, "a@x".to_string(), 10)]);
    assert_eq!(scan_oracle(&client, "b@x").await, vec![(2, "b@x".to_string(), 99)]);
    exec(&client, "COMMIT").await;
    assert_eq!(
        triples(&client.query("SELECT id, email, amount FROM ns.orders", &[]).await.unwrap()),
        vec![(1, "a@x".to_string(), 10), (2, "b@x".to_string(), 99)]
    );
    assert_eq!(scan_oracle(&client, "b@x").await, vec![(2, "b@x".to_string(), 99)]);
}

#[tokio::test]
async fn append_then_merge_replaces_one_key_v2() {
    append_then_merge_replaces_one_key(FormatVersion::V2).await;
}

#[tokio::test]
async fn append_then_merge_replaces_one_key_v3() {
    append_then_merge_replaces_one_key(FormatVersion::V3).await;
}

#[tokio::test]
async fn begin_while_open_is_rejected() {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, FormatVersion::V2).await;
    exec(&client, "BEGIN").await;
    let err = exec_err(&client, "BEGIN").await;
    assert_eq!(db_code(&err).as_deref(), Some("25001"), "{err}");
    exec(&client, "ROLLBACK").await;
    exec(&client, "COMMIT").await;
}

#[tokio::test]
async fn pg_metrics_scrape_auth_and_non_empty_registry() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let metrics = ProducerMetrics::new("writer", "pg-writer").unwrap();
    tokio::spawn(async move {
        if let Err(err) = serve_metrics_on(listener, metrics, "scrape-token".into()).await {
            eprintln!("metrics: {err}");
        }
    });
    let client = reqwest::Client::new();
    let health = wait_get(&client, &format!("http://127.0.0.1:{port}/health"), None).await;
    assert_eq!(health.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = health.json().await.unwrap();
    assert_eq!(body["status"], "ok");

    let missing = wait_get(&client, &format!("http://127.0.0.1:{port}/metrics"), None).await;
    assert_eq!(missing.status(), reqwest::StatusCode::UNAUTHORIZED);

    let wrong = wait_get(&client, &format!("http://127.0.0.1:{port}/metrics"), Some("admin-token")).await;
    assert_eq!(wrong.status(), reqwest::StatusCode::UNAUTHORIZED);

    let ok = wait_get(&client, &format!("http://127.0.0.1:{port}/metrics"), Some("scrape-token")).await;
    assert_eq!(ok.status(), reqwest::StatusCode::OK);
    let text = ok.text().await.unwrap();
    assert!(text.contains("iceberg_index_metrics_process_up"), "{text}");
    assert!(text.lines().any(|line| !line.is_empty() && !line.starts_with('#')), "empty registry: {text}");
    assert!(text.contains("role=\"writer\""), "{text}");

    let v1_missing = wait_get(&client, &format!("http://127.0.0.1:{port}/v1/metrics"), None).await;
    assert_eq!(v1_missing.status(), reqwest::StatusCode::UNAUTHORIZED);
    let v1 = wait_get(&client, &format!("http://127.0.0.1:{port}/v1/metrics"), Some("scrape-token")).await;
    assert_eq!(v1.status(), reqwest::StatusCode::OK);
    let v1_text = v1.text().await.unwrap();
    assert!(v1_text.contains("iceberg_index_metrics_process_up"), "{v1_text}");

    let flight_missing = wait_get(&client, &format!("http://127.0.0.1:{port}/v1/flight"), None).await;
    assert_eq!(flight_missing.status(), reqwest::StatusCode::UNAUTHORIZED);
    let flight = wait_get(&client, &format!("http://127.0.0.1:{port}/v1/flight"), Some("scrape-token")).await;
    assert_eq!(flight.status(), reqwest::StatusCode::OK);
    let flight_body: serde_json::Value = flight.json().await.unwrap();
    assert!(flight_body["tables"].is_object(), "{flight_body}");
}

fn values_sql(start: i64, n: i64) -> String {
    let mut sql = String::from("INSERT INTO ns.orders (id, email, amount) VALUES ");
    for i in 0..n {
        if i > 0 {
            sql.push_str(", ");
        }
        let id = start + i;
        sql.push_str(&format!("({id}, 'k{id}@x', {id})"));
    }
    sql
}

async fn copy_bytes(client: &Client, sql: &str, data: &[u8]) -> u64 {
    use futures::SinkExt;
    let sink = client.copy_in(sql).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
    futures::pin_mut!(sink);
    sink.send(bytes::Bytes::copy_from_slice(data)).await.unwrap();
    sink.finish().await.unwrap()
}

async fn count_rows(client: &Client) -> i64 {
    client.query_one("SELECT count(*) FROM ns.orders", &[]).await.unwrap().get(0)
}

async fn lookup_equals_scan(client: &Client, email: &str) {
    let _ = scan_oracle(client, email).await;
}

async fn multi_row_insert_case(version: FormatVersion, rows: i64) {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, version).await;
    exec(&client, &values_sql(1, rows)).await;
    assert_eq!(count_rows(&client).await, rows);
    lookup_equals_scan(&client, "k1@x").await;
    lookup_equals_scan(&client, &format!("k{rows}@x")).await;
}

#[tokio::test]
async fn multi_row_insert_4000_v2() {
    multi_row_insert_case(FormatVersion::V2, 4000).await;
}

#[tokio::test]
async fn multi_row_insert_8000_v3() {
    multi_row_insert_case(FormatVersion::V3, 8000).await;
}

async fn copy_text_and_csv_case(version: FormatVersion) {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, version).await;
    let n = copy_bytes(&client, "COPY ns.orders (id, email, amount) FROM STDIN", b"1\ta@x\t10\n2\tb@x\t20\n").await;
    assert_eq!(n, 2);
    lookup_equals_scan(&client, "a@x").await;
    let n = copy_bytes(
        &client,
        "COPY ns.orders (id, email, amount) FROM STDIN WITH (FORMAT csv, HEADER true)",
        b"id,email,amount\n3,c@x,30\n",
    )
    .await;
    assert_eq!(n, 1);
    lookup_equals_scan(&client, "c@x").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 99)").await;
    lookup_equals_scan(&client, "a@x").await;
    let replaced = client.query("SELECT amount FROM ns.orders WHERE id = 1", &[]).await.unwrap();
    assert_eq!(replaced[0].get::<_, i64>(0), 99);
}

#[tokio::test]
async fn copy_text_and_csv_v2() {
    copy_text_and_csv_case(FormatVersion::V2).await;
}

#[tokio::test]
async fn copy_text_and_csv_v3() {
    copy_text_and_csv_case(FormatVersion::V3).await;
}

#[tokio::test]
async fn copy_8000_rows_matches_scan() {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, FormatVersion::V2).await;
    let mut payload = String::new();
    for id in 1..=8000 {
        payload.push_str(&format!("{id}\tk{id}@x\t{id}\n"));
    }
    let n = copy_bytes(&client, "COPY ns.orders (id, email, amount) FROM STDIN", payload.as_bytes()).await;
    assert_eq!(n, 8000);
    assert_eq!(count_rows(&client).await, 8000);
    lookup_equals_scan(&client, "k8000@x").await;
}

async fn copy_in_transaction_case(version: FormatVersion) {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, version).await;
    exec(&client, "BEGIN").await;
    let n = copy_bytes(&client, "COPY ns.orders (id, email, amount) FROM STDIN", b"1\ta@x\t10\n").await;
    assert_eq!(n, 1);
    lookup_equals_scan(&client, "a@x").await;
    exec(&client, "ROLLBACK").await;
    assert_eq!(count_rows(&client).await, 0);

    exec(&client, "BEGIN").await;
    copy_bytes(&client, "COPY ns.orders (id, email, amount) FROM STDIN", b"2\tb@x\t20\n").await;
    exec(&client, "COMMIT").await;
    assert_eq!(count_rows(&client).await, 1);
    lookup_equals_scan(&client, "b@x").await;
}

#[tokio::test]
async fn copy_in_transaction_v2() {
    copy_in_transaction_case(FormatVersion::V2).await;
}

#[tokio::test]
async fn copy_in_transaction_v3() {
    copy_in_transaction_case(FormatVersion::V3).await;
}

#[tokio::test]
async fn open_transaction_copy_does_not_join_insert_groups() {
    let boot = boot_with(80, 50_000).await;
    let setup = connect(boot.port, "secret").await;
    setup_orders(&setup, FormatVersion::V2).await;
    let before = snapshot_count(&boot.catalog, "orders").await;

    let holder = connect(boot.port, "secret").await;
    exec(&holder, "BEGIN").await;
    copy_bytes(&holder, "COPY ns.orders (id, email, amount) FROM STDIN", b"1\ta@x\t10\n").await;

    let peer = connect(boot.port, "secret").await;
    exec(&peer, "INSERT INTO ns.orders (id, email, amount) VALUES (2, 'b@x', 20)").await;
    assert_eq!(count_rows(&peer).await, 1);
    lookup_equals_scan(&peer, "b@x").await;
    assert_eq!(snapshot_count(&boot.catalog, "orders").await, before + 1);

    exec(&holder, "COMMIT").await;
    assert_eq!(count_rows(&peer).await, 2);
    lookup_equals_scan(&peer, "a@x").await;
}

#[tokio::test]
async fn read_login_cannot_copy() {
    let boot = boot().await;
    let admin = connect(boot.port, "secret").await;
    setup_orders(&admin, FormatVersion::V2).await;
    let reader = connect(boot.port, "read-secret").await;
    let err = match reader.copy_in::<_, bytes::Bytes>("COPY ns.orders (id, email, amount) FROM STDIN").await {
        Ok(_) => panic!("read login COPY must be rejected"),
        Err(err) => err,
    };
    assert_eq!(db_code(&err).as_deref(), Some("42501"), "{err}");
}

#[tokio::test]
async fn pg_insert_records_write_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load("mem", HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), path.clone())]))
        .await
        .unwrap();
    let catalog: Arc<dyn Catalog> = Arc::new(catalog);
    let pg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pg_port = pg_listener.local_addr().unwrap().port();
    let metrics_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metrics_port = metrics_listener.local_addr().unwrap().port();
    drop(metrics_listener);
    let config = PgConfig {
        pg: PgSection {
            listen: format!("127.0.0.1:{pg_port}"),
            catalog_name: "ice".to_string(),
            schema: "ns".to_string(),
            group_commit_linger_ms: 0,
            group_commit_max_batch_rows: 50_000,
        },
        catalog: CatalogSection {
            kind: CatalogKind::Memory,
            uri: None,
            warehouse: None,
            prefix: None,
            token: None,
            storage: StorageSection {
                kind: StorageKind::Local,
                endpoint: None,
                access_key_id: None,
                secret_access_key: None,
                region: None,
                path_style_access: true,
                warehouse_path: Some(path),
            },
        },
        metrics: iceberg_index_ext::pg::MetricsSection {
            listen: Some(format!("127.0.0.1:{metrics_port}")),
            scrape_token: Some("scrape-token".to_string()),
            role: "writer".to_string(),
            instance: Some("pg-writer".to_string()),
        },
        read_tokens: vec!["read-secret".to_string()],
        write_tokens: vec![],
        admin_tokens: vec!["secret".to_string()],
        tables: BTreeMap::new(),
    };
    let served = Arc::clone(&catalog);
    let committer = Arc::new(CatalogSwapCommitter::new(Arc::clone(&catalog)));
    tokio::spawn(async move {
        if let Err(err) = serve_on(pg_listener, config, served, committer).await {
            eprintln!("pg server: {err}");
        }
    });
    let client = connect(pg_port, "secret").await;
    setup_orders(&client, FormatVersion::V2).await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10), (2, 'b@x', 20)").await;
    lookup_equals_scan(&client, "a@x").await;

    let http = reqwest::Client::new();
    let metrics = wait_get(&http, &format!("http://127.0.0.1:{metrics_port}/metrics"), Some("scrape-token")).await;
    assert_eq!(metrics.status(), reqwest::StatusCode::OK);
    let text = metrics.text().await.unwrap();
    assert!(text.contains("iceberg_index_write_requests_total"), "{text}");
    assert!(text.contains("iceberg_index_write_rows_total"), "{text}");
    assert!(
        text.lines()
            .any(|line| line.starts_with("iceberg_index_write_requests_total") && line.contains("ns.orders")),
        "{text}"
    );
}

async fn wait_get(client: &reqwest::Client, url: &str, token: Option<&str>) -> reqwest::Response {
    let mut last = None;
    for _ in 0..50 {
        let mut req = client.get(url);
        if let Some(token) = token {
            req = req.bearer_auth(token);
        }
        match req.send().await {
            Ok(response) => return response,
            Err(err) => {
                last = Some(err);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    panic!("GET {url}: {}", last.unwrap());
}

async fn index_table_props(catalog: &Arc<dyn Catalog>, index: &str) -> HashMap<String, String> {
    let ident = TableIdent::new(NamespaceIdent::new("ns".to_string()), "orders".to_string());
    let base = catalog.load_table(&ident).await.unwrap();
    let def = iceberg_index_ext::get_index(base.metadata(), index).unwrap().unwrap();
    catalog.load_table(&def.index_ident().unwrap()).await.unwrap().metadata().properties().clone()
}

fn yaml_index_defaults() -> BTreeMap<String, PgTableSection> {
    BTreeMap::from([(
        "ns.orders".to_string(),
        PgTableSection {
            index_defaults: Some(IndexDefaults {
                page_size_bytes: Some(131072),
                page_row_limit: Some(2000),
                row_group_size_bytes: Some(16777216),
                row_group_row_limit: Some(25000),
            }),
        },
    )])
}

#[tokio::test]
async fn pg_create_index_omitted_with_uses_yaml_defaults() {
    let boot = boot_with_tables(0, 50_000, yaml_index_defaults()).await;
    let client = connect(boot.port, "secret").await;
    exec(&client, "CREATE SCHEMA ns").await;
    exec(
        &client,
        "CREATE TABLE ns.orders (id bigint not null, email varchar, amount bigint) WITH (format_version = 2, primary_key = 'id', write_mode = 'merge_on_read')",
    )
    .await;
    exec(&client, "CREATE INDEX idx_id ON ns.orders (id)").await;
    exec(&client, "CREATE INDEX idx_email ON ns.orders (email) WITH (buckets = 4)").await;
    let props = index_table_props(&boot.catalog, "idx_email").await;
    assert_eq!(props.get("write.parquet.page-size-bytes").map(String::as_str), Some("131072"));
    assert_eq!(props.get("write.parquet.page-row-limit").map(String::as_str), Some("2000"));
    assert_eq!(props.get("write.parquet.row-group-size-bytes").map(String::as_str), Some("16777216"));
    assert_eq!(props.get("write.parquet.row-group-row-limit").map(String::as_str), Some("25000"));

    exec(
        &client,
        "CREATE INDEX idx_amount ON ns.orders (amount) WITH (page_size_bytes = 65536, page_row_limit = 1000, row_group_size_bytes = 4194304, row_group_row_limit = 10000)",
    )
    .await;
    let props = index_table_props(&boot.catalog, "idx_amount").await;
    assert_eq!(props.get("write.parquet.page-size-bytes").map(String::as_str), Some("65536"));
    assert_eq!(props.get("write.parquet.page-row-limit").map(String::as_str), Some("1000"));
    assert_eq!(props.get("write.parquet.row-group-size-bytes").map(String::as_str), Some("4194304"));
    assert_eq!(props.get("write.parquet.row-group-row-limit").map(String::as_str), Some("10000"));
}

async fn pg_omitted_with_lookup_matches_scan(version: FormatVersion) {
    let boot = boot_with_tables(0, 50_000, yaml_index_defaults()).await;
    let client = connect(boot.port, "secret").await;
    let ver = match version {
        FormatVersion::V2 => "2",
        FormatVersion::V3 => "3",
        FormatVersion::V1 => panic!("this frontend creates format version 2 or 3"),
    };
    exec(&client, "CREATE SCHEMA ns").await;
    exec(
        &client,
        &format!(
            "CREATE TABLE ns.orders (id bigint not null, email varchar, amount bigint) WITH (format_version = {ver}, primary_key = 'id', write_mode = 'merge_on_read')"
        ),
    )
    .await;
    exec(&client, "CREATE INDEX idx_id ON ns.orders (id)").await;
    exec(&client, "CREATE INDEX idx_email ON ns.orders (email)").await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10), (2, 'b@x', 20)").await;
    assert_eq!(scan_oracle(&client, "a@x").await, vec![(1, "a@x".to_string(), 10)]);
    exec(&client, "DELETE FROM ns.orders WHERE id = 2").await;
    assert!(scan_oracle(&client, "b@x").await.is_empty());
    assert_eq!(scan_oracle(&client, "a@x").await, vec![(1, "a@x".to_string(), 10)]);

    let listed = client
        .query(
            "SELECT name, use_state, origin, synced, current_snapshot_id FROM iceberg_indexes('ns.orders') WHERE name = 'idx_email'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].get::<_, String>("use_state"), "active");
    assert_eq!(listed[0].get::<_, String>("origin"), "user");
    assert!(listed[0].get::<_, bool>("synced"));
    assert!(listed[0].get::<_, Option<i64>>("current_snapshot_id").is_some());
}

#[tokio::test]
async fn pg_omitted_with_lookup_matches_scan_v2() {
    pg_omitted_with_lookup_matches_scan(FormatVersion::V2).await;
}

#[tokio::test]
async fn pg_omitted_with_lookup_matches_scan_v3() {
    pg_omitted_with_lookup_matches_scan(FormatVersion::V3).await;
}

#[tokio::test]
async fn pg_read_login_lists_indexes_and_cannot_change_them() {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    setup_orders(&client, FormatVersion::V2).await;
    exec(&client, "INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10)").await;

    let reader = connect(boot.port, "read-secret").await;
    let listed = reader
        .query("SELECT name, use_state, origin, synced FROM iceberg_indexes('ns.orders')", &[])
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);
    for sql in [
        "CREATE INDEX idx_amount ON ns.orders (amount) WITH (buckets = 4)",
        "DROP INDEX idx_email ON ns.orders",
        "REFRESH INDEX idx_email ON ns.orders",
    ] {
        let err = exec_err(&reader, sql).await;
        assert_eq!(db_code(&err).as_deref(), Some("42501"), "{sql}: {err}");
    }
}
