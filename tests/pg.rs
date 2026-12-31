//! Postgres wire frontend: CRUD through `tokio-postgres`, against a memory catalog.
#![cfg(feature = "pg")]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::FormatVersion;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};
use iceberg_index_ext::pg::{PgConfig, PgSection, serve_on};
use iceberg_index_ext::{
    CatalogKind, CatalogSection, CatalogSwapCommitter, CommitInterceptor, InterceptingCommitter, PartitionStrategy, StorageKind, StorageSection, TableChange,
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
        read_tokens: vec!["read-secret".to_string()],
        write_tokens: vec![],
        admin_tokens: vec!["secret".to_string()],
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

async fn case(version: FormatVersion) {
    let boot = boot().await;
    let client = connect(boot.port, "secret").await;
    let ver = match version {
        FormatVersion::V2 => "2",
        FormatVersion::V3 => "3",
        FormatVersion::V1 => panic!("this frontend creates format version 2 or 3"),
    };
    exec(&client, "BEGIN").await;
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
}
