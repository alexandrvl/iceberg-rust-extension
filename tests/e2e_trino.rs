//! End-to-end test: SeaweedFS (S3) + Apache Polaris (REST catalog) + Trino.
//!
//! Skipped unless `E2E_POLARIS_URI` and `E2E_TRINO_URI` are set. Start the stack with
//! `e2e/docker-compose.yml` (see `e2e/README.md`), then:
//!
//! ```sh
//! E2E_POLARIS_URI=http://localhost:18181/api/catalog E2E_TRINO_URI=http://localhost:18080 \
//!   cargo test --release --all-features --test e2e_trino -- --nocapture --test-threads=1
//! ```
//!
//! Flow per format version: Faker pre-generates customers (an in-memory oracle) -> the rows are
//! written to an Iceberg table on S3 through Polaris -> Trino validates the ingest -> an index is
//! created on `email` -> indexed lookups are compared with plain scans and Trino -> DELETE and
//! UPDATE run through `RowMutator` + `RestCommitter` -> Trino must see exactly the oracle state
//! (it reads our DVs / position deletes) -> a Trino-side write is picked up by the index
//! catch-up -> lookup latency with and without the index is measured.
//!
//! Optional: `E2E_ROWS` (default 2000000), `E2E_FILES` (default 40), `E2E_S3_ENDPOINT`
//! (default `http://localhost:18333`), `E2E_CATALOG` (default `e2e`), `E2E_CREDENTIAL`
//! (default `root:s3cr3t`), `E2E_MIN_BYTE_RATIO` (default 5, set 0 to only report): a cold
//! single-key indexed lookup on the layout this test writes must read at least this many
//! times fewer S3 bytes than the filtered full scan (checked when `E2E_ROWS >= 200000`).
//! `E2E_MIN_FOREIGN_BYTE_RATIO` (default 1, set 0 to only report) is the cold byte check after
//! Trino `optimize`. A single-row-group file with no offset index is scanned from the cached
//! plan (the index cannot read less data than that scan); the cold lookup may also read one
//! footer, so it must stay within 128 KiB of the scan. Warm lookups must read strictly fewer
//! bytes than a scan that re-plans. Timings are printed with the phase breakdown.
//!
//! Also covered: Trino UPDATE (non-key and key column), `$files` delete-file checks,
//! `ALTER TABLE ... EXECUTE optimize` and `expire_snapshots` against a lagging index. All
//! tables and the namespace are dropped even when the test fails.
#![cfg(feature = "rest-multi-commit")]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use fake::Fake;
use fake::faker::address::en::{CityName, CountryName};
use fake::faker::internet::en::SafeEmail;
use fake::faker::name::en::Name;
use fake::rand::rngs::StdRng;
use fake::rand::seq::SliceRandom;
use fake::rand::{Rng, SeedableRng};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::Reference;
use iceberg::io::{FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig, StorageFactory};
use iceberg::spec::{DataFileFormat, Datum, FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder};
use iceberg_index_ext::mutate::UpdateFn;
use iceberg_index_ext::rest_commit::RestCommitter;
use iceberg_index_ext::{CreateIndexOptions, IndexManager, IndexedQuery, RefreshOutcome, RowMutator, Selection};
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::file::properties::WriterProperties;
use serde_json::Value;

const TABLE: &str = "customers";
const COLS: [&str; 7] = ["id", "email", "name", "city", "country", "balance", "status"];

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

// ---------------------------------------------------------------------------------------------
// Data model / oracle
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Customer {
    id: i64,
    email: String,
    name: String,
    city: String,
    country: String,
    balance: i64,
    status: String,
}

/// Deterministic Faker data. Emails are unique (id prefix); rows are shuffled so every file and
/// row group spans the whole key range and Parquet min/max statistics cannot prune a point
/// lookup: only the index can.
fn generate(rows: usize, seed: u64) -> Vec<Customer> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut v: Vec<Customer> = (0..rows as i64)
        .map(|id| {
            let mail: String = SafeEmail().fake_with_rng(&mut rng);
            Customer {
                id,
                email: format!("{id}.{mail}"),
                name: Name().fake_with_rng(&mut rng),
                city: CityName().fake_with_rng(&mut rng),
                country: CountryName().fake_with_rng(&mut rng),
                balance: rng.random_range(0..1_000_000),
                status: "active".into(),
            }
        })
        .collect();
    v.shuffle(&mut rng);
    v
}

fn to_batch(schema: &arrow_schema::SchemaRef, rows: &[Customer]) -> RecordBatch {
    let s = |f: fn(&Customer) -> &str| Arc::new(StringArray::from_iter_values(rows.iter().map(f))) as ArrayRef;
    RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|c| c.id))),
            s(|c| &c.email),
            s(|c| &c.name),
            s(|c| &c.city),
            s(|c| &c.country),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|c| c.balance))),
            s(|c| &c.status),
        ],
    )
    .unwrap()
}

fn from_batches(batches: &[RecordBatch]) -> Vec<Customer> {
    let mut out = vec![];
    for b in batches {
        let i = |n: &str| b.column_by_name(n).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().clone();
        let s = |n: &str| b.column_by_name(n).unwrap().as_any().downcast_ref::<StringArray>().unwrap().clone();
        let (id, email, name, city, country, balance, status) = (i("id"), s("email"), s("name"), s("city"), s("country"), i("balance"), s("status"));
        for r in 0..b.num_rows() {
            out.push(Customer {
                id: id.value(r),
                email: email.value(r).into(),
                name: name.value(r).into(),
                city: city.value(r).into(),
                country: country.value(r).into(),
                balance: balance.value(r),
                status: status.value(r).into(),
            });
        }
    }
    out.sort();
    out
}

// ---------------------------------------------------------------------------------------------
// Trino HTTP client (statement protocol, no extra dependency)
// ---------------------------------------------------------------------------------------------

struct Trino {
    http: reqwest::Client,
    uri: String,
}

impl Trino {
    /// Runs `sql`; returns the rows and the DML `updateCount` (if Trino reported one), or
    /// Trino's error message.
    async fn run(&self, sql: &str) -> Result<(Vec<Vec<Value>>, Option<i64>), String> {
        let mut resp: Value = self
            .http
            .post(format!("{}/v1/statement", self.uri))
            .header("X-Trino-User", "e2e")
            .header("X-Trino-Catalog", "iceberg")
            .body(sql.to_string())
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let mut rows = vec![];
        let mut count = None;
        loop {
            if let Some(err) = resp.get("error") {
                return Err(err["message"].to_string());
            }
            if let Some(data) = resp.get("data").and_then(Value::as_array) {
                rows.extend(data.iter().map(|r| r.as_array().unwrap().clone()));
            }
            if let Some(n) = resp.get("updateCount").and_then(Value::as_i64) {
                count = Some(n);
            }
            let Some(next) = resp.get("nextUri").and_then(Value::as_str).map(str::to_string) else {
                break;
            };
            resp = self.http.get(next).header("X-Trino-User", "e2e").send().await.unwrap().json().await.unwrap();
        }
        Ok((rows, count))
    }

    async fn query(&self, sql: &str) -> Vec<Vec<Value>> {
        match self.run(sql).await {
            Ok((rows, _)) => rows,
            Err(e) => panic!("Trino query failed: {e}\nSQL: {}", &sql[..sql.len().min(500)]),
        }
    }

    /// DML statement; returns Trino's row count.
    async fn execute(&self, sql: &str) -> i64 {
        match self.run(sql).await {
            Ok((_, Some(n))) => n,
            Ok((_, None)) => panic!("Trino reported no updateCount\nSQL: {}", &sql[..sql.len().min(500)]),
            Err(e) => panic!("Trino statement failed: {e}\nSQL: {}", &sql[..sql.len().min(500)]),
        }
    }

    async fn scalar_i64(&self, sql: &str) -> i64 {
        self.query(sql).await[0][0].as_i64().unwrap()
    }

    async fn customers(&self, table: &str, where_: &str) -> Vec<Customer> {
        let rows = self.query(&format!("SELECT {} FROM {table} WHERE {where_}", COLS.join(", "))).await;
        let mut v: Vec<Customer> = rows
            .into_iter()
            .map(|r| Customer {
                id: r[0].as_i64().unwrap(),
                email: r[1].as_str().unwrap().into(),
                name: r[2].as_str().unwrap().into(),
                city: r[3].as_str().unwrap().into(),
                country: r[4].as_str().unwrap().into(),
                balance: r[5].as_i64().unwrap(),
                status: r[6].as_str().unwrap().into(),
            })
            .collect();
        v.sort();
        v
    }
}

// ---------------------------------------------------------------------------------------------
// Byte-counting storage: wraps the S3 storage and adds up the bytes returned by reads, so the
// perf check compares I/O volume (deterministic) instead of wall-clock time.
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct CountingStorageFactory {
    inner: OpenDalStorageFactory,
    #[serde(skip)]
    bytes: Arc<AtomicU64>,
    #[serde(skip)]
    reads: Arc<AtomicU64>,
}

#[typetag::serde]
impl StorageFactory for CountingStorageFactory {
    fn build(&self, config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        Ok(Arc::new(CountingStorage {
            inner: Some(self.inner.build(config)?),
            bytes: self.bytes.clone(),
            reads: self.reads.clone(),
        }))
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct CountingStorage {
    #[serde(skip)]
    inner: Option<Arc<dyn Storage>>,
    #[serde(skip)]
    bytes: Arc<AtomicU64>,
    #[serde(skip)]
    reads: Arc<AtomicU64>,
}

impl CountingStorage {
    fn inner(&self) -> &Arc<dyn Storage> {
        self.inner.as_ref().expect("CountingStorage is not deserializable")
    }
}

struct CountingRead {
    inner: Box<dyn FileRead>,
    bytes: Arc<AtomicU64>,
    reads: Arc<AtomicU64>,
}

#[async_trait::async_trait]
impl FileRead for CountingRead {
    async fn read(&self, range: std::ops::Range<u64>) -> iceberg::Result<bytes::Bytes> {
        let b = self.inner.read(range).await?;
        self.bytes.fetch_add(b.len() as u64, Ordering::Relaxed);
        self.reads.fetch_add(1, Ordering::Relaxed);
        Ok(b)
    }
}

#[async_trait::async_trait]
#[typetag::serde]
impl Storage for CountingStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        self.inner().exists(path).await
    }
    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        self.inner().metadata(path).await
    }
    async fn read(&self, path: &str) -> iceberg::Result<bytes::Bytes> {
        let b = self.inner().read(path).await?;
        self.bytes.fetch_add(b.len() as u64, Ordering::Relaxed);
        self.reads.fetch_add(1, Ordering::Relaxed);
        Ok(b)
    }
    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        Ok(Box::new(CountingRead {
            inner: self.inner().reader(path).await?,
            bytes: self.bytes.clone(),
            reads: self.reads.clone(),
        }))
    }
    async fn write(&self, path: &str, bs: bytes::Bytes) -> iceberg::Result<()> {
        self.inner().write(path, bs).await
    }
    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        self.inner().writer(path).await
    }
    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        self.inner().delete(path).await
    }
    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        self.inner().delete_prefix(path).await
    }
    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        self.inner().delete_stream(paths).await
    }
    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        // The input file must read through this wrapper, not the inner storage.
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }
    fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
        self.inner().new_output(path)
    }
}

fn sql_in(keys: &[String]) -> String {
    keys.iter().map(|k| format!("'{}'", k.replace('\'', "''"))).collect::<Vec<_>>().join(", ")
}

// ---------------------------------------------------------------------------------------------
// Environment
// ---------------------------------------------------------------------------------------------

struct Env {
    catalog: Arc<dyn Catalog>,
    committer: Arc<RestCommitter>,
    trino: Trino,
    ident: TableIdent,
    /// Fully qualified Trino name.
    trino_table: String,
    /// Bytes read from S3 by this process (all `FileIO`s of `catalog`).
    bytes_read: Arc<AtomicU64>,
    /// Range and whole-file reads from S3. One count is one `FileRead::read` or `Storage::read`.
    reads: Arc<AtomicU64>,
}

/// Drops the index tables, the base table (purge) and the namespace when the test ends,
/// including on panic, so a failed run does not leak namespaces. Errors are ignored.
struct Cleanup {
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        let (catalog, ident) = (self.catalog.clone(), self.ident.clone());
        // Runs on a separate thread with its own runtime: `Drop` cannot await, and blocking the
        // test's runtime thread from inside it is not allowed.
        let _ = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(async move {
                let ns = ident.namespace().clone();
                // Index tables live in the same namespace: drop them first.
                if let Ok(tables) = catalog.list_tables(&ns).await {
                    for t in tables.iter().filter(|t| *t != &ident) {
                        let _ = catalog.purge_table(t).await;
                    }
                }
                let _ = catalog.purge_table(&ident).await;
                let _ = catalog.drop_namespace(&ns).await;
            });
        })
        .join();
    }
}

async fn polaris_token(uri: &str, credential: &str) -> String {
    let (id, secret) = credential.split_once(':').expect("E2E_CREDENTIAL = id:secret");
    let resp: Value = reqwest::Client::new()
        .post(format!("{uri}/v1/oauth/tokens"))
        .form(&[
            ("grant_type", "client_credentials"),
            ("client_id", id),
            ("client_secret", secret),
            ("scope", "PRINCIPAL_ROLE:ALL"),
        ])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    resp["access_token"].as_str().expect("Polaris token").to_string()
}

async fn setup(version: FormatVersion) -> Option<Env> {
    let (Ok(uri), Ok(trino_uri)) = (std::env::var("E2E_POLARIS_URI"), std::env::var("E2E_TRINO_URI")) else {
        eprintln!("E2E_POLARIS_URI / E2E_TRINO_URI not set: skipping e2e test");
        return None;
    };
    let warehouse = env_or("E2E_CATALOG", "e2e");
    let credential = env_or("E2E_CREDENTIAL", "root:s3cr3t");
    let token = polaris_token(&uri, &credential).await;
    let props = HashMap::from([
        (REST_CATALOG_PROP_URI.to_string(), uri.clone()),
        (REST_CATALOG_PROP_WAREHOUSE.to_string(), warehouse.clone()),
        ("token".to_string(), token.clone()),
        // SeaweedFS as seen from the test process (Polaris does not vend credentials here).
        ("s3.endpoint".to_string(), env_or("E2E_S3_ENDPOINT", "http://localhost:18333")),
        ("s3.access-key-id".to_string(), env_or("E2E_S3_ACCESS_KEY", "admin")),
        ("s3.secret-access-key".to_string(), env_or("E2E_S3_SECRET_KEY", "secret")),
        ("s3.region".to_string(), "us-east-1".to_string()),
        ("s3.path-style-access".to_string(), "true".to_string()),
    ]);
    let bytes_read = Arc::new(AtomicU64::new(0));
    let reads = Arc::new(AtomicU64::new(0));
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(CountingStorageFactory {
            inner: OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            },
            bytes: bytes_read.clone(),
            reads: reads.clone(),
        }))
        .load("polaris", props)
        .await
        .unwrap();
    let catalog: Arc<dyn Catalog> = Arc::new(catalog);
    // Polaris' `GET /v1/config` prefix is the catalog name.
    let committer = Arc::new(RestCommitter::new(&uri, Some(&warehouse)).with_token(token));

    let ns = NamespaceIdent::new(format!("e2e_{}_{}", format!("{version}").to_lowercase(), uuid::Uuid::new_v4().simple()));
    catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
    let str_field = |id, name: &str| Arc::new(NestedField::optional(id, name, Type::Primitive(PrimitiveType::String)));
    let schema = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))),
            str_field(2, "email"),
            str_field(3, "name"),
            str_field(4, "city"),
            str_field(5, "country"),
            Arc::new(NestedField::optional(6, "balance", Type::Primitive(PrimitiveType::Long))),
            str_field(7, "status"),
        ])
        .build()
        .unwrap();
    // The REST create request has no format-version field: pass it as the reserved
    // `format-version` property, otherwise Polaris creates a V2 table.
    let creation = TableCreation::builder()
        .name(TABLE.into())
        .schema(schema)
        .format_version(version)
        .properties([("format-version".to_string(), (version as u8).to_string())])
        .build();
    let created = catalog.create_table(&ns, creation).await.unwrap();
    assert_eq!(
        created.metadata().format_version(),
        version,
        "catalog created the table with another format version"
    );
    let trino_table = format!("iceberg.\"{}\".{TABLE}", ns.as_ref()[0]);
    Some(Env {
        catalog,
        committer,
        trino: Trino {
            http: reqwest::Client::builder().timeout(Duration::from_secs(600)).build().unwrap(),
            uri: trino_uri.trim_end_matches('/').to_string(),
        },
        ident: TableIdent::new(ns, TABLE.into()),
        trino_table,
        bytes_read,
        reads,
    })
}

/// Writes `data` as `files` data files (one fast-append commit through Polaris).
async fn ingest(env: &Env, data: &[Customer], files: usize) {
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let schema = table.metadata().current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    // Small pages (with an offset index) so a point read fetches a few KB per column instead
    // of a whole column chunk. The page row limit is checked per write batch, hence the
    // matching batch size.
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(65536))
        .set_data_page_row_count_limit(1000)
        .set_write_batch_size(1000)
        .build();
    let mut out = vec![];
    for part in data.chunks(data.len().div_ceil(files)) {
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(props.clone(), schema.clone()),
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata()).unwrap(),
            DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
        );
        let mut w = DataFileWriterBuilder::new(rolling).build(None).await.unwrap();
        for chunk in part.chunks(65536) {
            w.write(to_batch(&arrow, chunk)).await.unwrap();
        }
        out.extend(w.close().await.unwrap());
    }
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(out).apply(tx).unwrap();
    tx.commit(env.catalog.as_ref()).await.unwrap();
}

fn datums(keys: &[String]) -> Vec<Datum> {
    keys.iter().map(|k| Datum::string(k.as_str())).collect()
}

/// Indexed lookup (`use_index`) or the plain filtered Iceberg scan, returning sorted rows.
async fn lookup(env: &Env, q: &IndexedQuery, keys: &[String], use_index: bool) -> (Vec<Customer>, iceberg_index_ext::LookupStats) {
    let r = if use_index {
        q.get_by_keys(&env.ident, "email", &datums(keys), None).await.unwrap()
    } else {
        let table = env.catalog.load_table(&env.ident).await.unwrap();
        q.get_by_keys_on(&table, None, "email", &datums(keys), None).await.unwrap()
    };
    (from_batches(&r.batches), r.stats)
}

/// Oracle rows for `keys`.
fn expected(oracle: &BTreeMap<String, Customer>, keys: &[String]) -> Vec<Customer> {
    let mut v: Vec<Customer> = keys.iter().filter_map(|k| oracle.get(k).cloned()).collect();
    v.sort();
    v
}

fn sample_keys(rng: &mut StdRng, oracle: &BTreeMap<String, Customer>, n: usize) -> Vec<String> {
    let all: Vec<&String> = oracle.keys().collect();
    fake::rand::seq::index::sample(rng, all.len(), n).into_iter().map(|i| all[i].clone()).collect()
}

/// Per-country `(count, sum(balance), sum(id), count(status = 'updated'))`: a column-level
/// fingerprint of the whole table, cheap to compute in Trino and in the oracle.
type Fingerprint = BTreeMap<String, (i64, i64, i64, i64)>;

fn oracle_fingerprint(oracle: &BTreeMap<String, Customer>) -> Fingerprint {
    let mut f = Fingerprint::new();
    for c in oracle.values() {
        let e = f.entry(c.country.clone()).or_default();
        *e = (e.0 + 1, e.1 + c.balance, e.2 + c.id, e.3 + i64::from(c.status == "updated"));
    }
    f
}

async fn trino_fingerprint(t: &Trino, tt: &str) -> Fingerprint {
    let sql = format!("SELECT country, count(*), sum(balance), sum(id), count_if(status = 'updated') FROM {tt} GROUP BY country");
    t.query(&sql)
        .await
        .into_iter()
        .map(|r| {
            (
                r[0].as_str().unwrap().to_string(),
                (r[1].as_i64().unwrap(), r[2].as_i64().unwrap(), r[3].as_i64().unwrap(), r[4].as_i64().unwrap()),
            )
        })
        .collect()
}

fn by_email(keys: &[String]) -> Selection {
    Selection::Keys {
        column: "email".into(),
        keys: datums(keys),
    }
}

fn median(mut v: Vec<Duration>) -> Duration {
    v.sort();
    v[v.len() / 2]
}

// ---------------------------------------------------------------------------------------------
// Test
// ---------------------------------------------------------------------------------------------

async fn end_to_end(version: FormatVersion) {
    let Some(env) = setup(version).await else { return };
    let _cleanup = Cleanup {
        catalog: env.catalog.clone(),
        ident: env.ident.clone(),
    };
    let rows: usize = env_or("E2E_ROWS", "2000000").parse().unwrap();
    let files: usize = env_or("E2E_FILES", "40").parse().unwrap();
    let t = &env.trino;
    let tt = env.trino_table.clone();
    let mut rng = StdRng::seed_from_u64(42);
    println!("== {version}: {} ({rows} rows, {files} files)", env.trino_table);

    // 1. Faker data -> Iceberg (S3 via Polaris).
    let start = Instant::now();
    let data = generate(rows, 7);
    println!("generated {rows} rows in {:?}", start.elapsed());
    let start = Instant::now();
    ingest(&env, &data, files).await;
    println!("ingested in {:?}", start.elapsed());
    let mut oracle: BTreeMap<String, Customer> = data.into_iter().map(|c| (c.email.clone(), c)).collect();
    let oracle_sum = |o: &BTreeMap<String, Customer>| o.values().map(|c| c.balance).sum::<i64>();

    // 2. Trino sees the ingested table.
    assert_eq!(t.scalar_i64(&format!("SELECT count(*) FROM {tt}")).await, rows as i64);
    assert_eq!(t.scalar_i64(&format!("SELECT sum(balance) FROM {tt}")).await, oracle_sum(&oracle));
    assert_eq!(t.scalar_i64(&format!("SELECT count(DISTINCT email) FROM {tt}")).await, rows as i64);
    assert_eq!(trino_fingerprint(t, &tt).await, oracle_fingerprint(&oracle));

    // 3. Index on email; indexed lookup == plain scan == Trino == oracle.
    let mgr = IndexManager::new(env.catalog.clone());
    let start = Instant::now();
    mgr.create_index(
        &env.ident,
        "idx_email",
        "email",
        CreateIndexOptions {
            buckets: 16,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    println!("index built in {:?}", start.elapsed());
    let q = IndexedQuery::new(env.catalog.clone());
    let probe = sample_keys(&mut rng, &oracle, 50);
    let (got, stats) = lookup(&env, &q, &probe, true).await;
    assert!(stats.used_index && stats.fallback_files == 0, "{stats:?}");
    assert_eq!(got, expected(&oracle, &probe));
    assert_eq!(got, lookup(&env, &q, &probe, false).await.0);
    assert_eq!(got, t.customers(&tt, &format!("email IN ({})", sql_in(&probe))).await);

    // 4. DELETE and UPDATE through the extension (atomic REST commit of base + index table).
    let m = RowMutator::new(env.catalog.clone(), env.committer.clone());
    let to_delete = sample_keys(&mut rng, &oracle, 500);
    let o = m.delete(&env.ident, by_email(&to_delete), None).await.unwrap();
    assert_eq!(o.rows, 500);
    for k in &to_delete {
        oracle.remove(k);
    }
    let to_update = sample_keys(&mut rng, &oracle, 500);
    let bump: UpdateFn = Arc::new(|b: &RecordBatch| {
        let s = b.schema();
        let mut cols = b.columns().to_vec();
        let bal = b.column_by_name("balance").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        cols[s.index_of("balance").unwrap()] = Arc::new(bal.iter().map(|v| v.map(|v| v + 1_000_000)).collect::<Int64Array>());
        cols[s.index_of("status").unwrap()] = Arc::new(StringArray::from(vec!["updated"; b.num_rows()]));
        Ok(RecordBatch::try_new(s, cols).unwrap())
    });
    let o = m.update(&env.ident, by_email(&to_update), None, bump).await.unwrap();
    assert_eq!((o.rows, o.index_entries), (500, 500));
    for k in &to_update {
        let c = oracle.get_mut(k).unwrap();
        c.balance += 1_000_000;
        c.status = "updated".into();
    }
    // UPDATE of the indexed column itself: the index must drop the old key and add the new one.
    let rekey = sample_keys(&mut rng, &oracle, 100);
    let rename: UpdateFn = Arc::new(|b: &RecordBatch| {
        let s = b.schema();
        let mut cols = b.columns().to_vec();
        let em = b.column_by_name("email").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        cols[s.index_of("email").unwrap()] = Arc::new(em.iter().map(|v| v.map(|v| format!("new.{v}"))).collect::<StringArray>());
        Ok(RecordBatch::try_new(s, cols).unwrap())
    });
    let o = m.update(&env.ident, by_email(&rekey), None, rename).await.unwrap();
    assert_eq!((o.rows, o.index_entries), (100, 100));
    let renamed: Vec<String> = rekey.iter().map(|k| format!("new.{k}")).collect();
    for (old, new) in rekey.iter().zip(&renamed) {
        let mut c = oracle.remove(old).unwrap();
        c.email = new.clone();
        oracle.insert(new.clone(), c);
    }
    let both: Vec<String> = rekey.iter().chain(&renamed).cloned().collect();
    let (got, stats) = lookup(&env, &q, &both, true).await;
    assert!(stats.used_index && stats.catchup_files == 0, "{stats:?}");
    assert_eq!(got, expected(&oracle, &both));
    assert_eq!(got.len(), 100);
    assert_eq!(mgr.refresh_index(&env.ident, "idx_email").await.unwrap(), RefreshOutcome::UpToDate);

    // 5. The extension sees its own writes.
    let mixed: Vec<String> = to_delete[..50].iter().chain(&to_update[..50]).chain(&probe).cloned().collect();
    let (got, stats) = lookup(&env, &q, &mixed, true).await;
    assert_eq!(stats.catchup_files, 0, "{stats:?}");
    assert_eq!(got, expected(&oracle, &mixed));
    assert_eq!(got, lookup(&env, &q, &mixed, false).await.0);

    // 6. Trino sees the same state (reads our DVs / position deletes and rewritten rows).
    assert_eq!(t.scalar_i64(&format!("SELECT count(*) FROM {tt}")).await, oracle.len() as i64);
    assert_eq!(t.scalar_i64(&format!("SELECT sum(balance) FROM {tt}")).await, oracle_sum(&oracle));
    assert_eq!(
        t.scalar_i64(&format!("SELECT count(*) FROM {tt} WHERE email IN ({})", sql_in(&to_delete)))
            .await,
        0
    );
    assert_eq!(t.scalar_i64(&format!("SELECT count(*) FROM {tt} WHERE status = 'updated'")).await, 500);
    assert_eq!(
        t.customers(&tt, &format!("email IN ({})", sql_in(&to_update))).await,
        expected(&oracle, &to_update)
    );
    assert_eq!(t.customers(&tt, &format!("email IN ({})", sql_in(&mixed))).await, expected(&oracle, &mixed));
    assert_eq!(t.scalar_i64(&format!("SELECT count(*) - count(DISTINCT id) FROM {tt}")).await, 0);
    assert_eq!(t.customers(&tt, &format!("email IN ({})", sql_in(&both))).await, expected(&oracle, &both));
    assert_eq!(trino_fingerprint(t, &tt).await, oracle_fingerprint(&oracle));

    // 7. Reverse direction: Trino writes, the extension reads them (catch-up, then refresh).
    let trino_key = format!("{rows}.trino@example.com");
    let n = t
        .execute(&format!(
            "INSERT INTO {tt} VALUES ({rows}, '{trino_key}', 'Trino Row', 'Berlin', 'Germany', 5, 'trino')"
        ))
        .await;
    assert_eq!(n, 1);
    let gone = to_update[0].clone();
    let del = format!("DELETE FROM {tt} WHERE email IN ({})", sql_in(std::slice::from_ref(&gone)));
    assert_eq!(t.execute(&del).await, 1);
    assert_eq!(t.execute(&del).await, 0, "already deleted");
    oracle.remove(&gone);
    let c = Customer {
        id: rows as i64,
        email: trino_key.clone(),
        name: "Trino Row".into(),
        city: "Berlin".into(),
        country: "Germany".into(),
        balance: 5,
        status: "trino".into(),
    };
    oracle.insert(trino_key.clone(), c);
    let keys = vec![trino_key.clone(), gone.clone(), to_update[1].clone()];
    let (got, stats) = lookup(&env, &q, &keys, true).await;
    assert!(stats.catchup_files > 0, "Trino's insert is not indexed yet: {stats:?}");
    assert_eq!(got, expected(&oracle, &keys));
    assert!(matches!(
        mgr.refresh_index(&env.ident, "idx_email").await.unwrap(),
        RefreshOutcome::Incremental { .. }
    ));
    let (got, stats) = lookup(&env, &q, &keys, true).await;
    assert_eq!(stats.catchup_files, 0, "{stats:?}");
    assert_eq!(got, expected(&oracle, &keys));

    // 7b. The extension mutates again on top of Trino's deletes (V3: merges Trino's DV) and
    // deletes the Trino-written row; Trino must agree.
    let after = sample_keys(&mut rng, &oracle, 200);
    let o = m.delete(&env.ident, by_email(&after), None).await.unwrap();
    assert_eq!(o.rows, 200);
    for k in &after {
        oracle.remove(k);
    }
    if oracle.contains_key(&trino_key) {
        let o = m.delete(&env.ident, by_email(std::slice::from_ref(&trino_key)), None).await.unwrap();
        assert_eq!(o.rows, 1);
        oracle.remove(&trino_key);
    }
    assert!(
        t.query(&format!("SELECT 1 FROM {tt} WHERE email IN ({})", sql_in(&[gone.clone(), trino_key.clone()])))
            .await
            .is_empty()
    );
    assert_eq!(t.scalar_i64(&format!("SELECT count(*) FROM {tt}")).await, oracle.len() as i64);
    assert_eq!(trino_fingerprint(t, &tt).await, oracle_fingerprint(&oracle));
    let (got, _) = lookup(&env, &q, &after, true).await;
    assert!(got.is_empty());

    // 7b'. I/O volume of a cold single-key lookup on the layout this test wrote (small pages
    // with an offset index), before Trino's `optimize` rewrites the files with its own layout.
    // Bytes read from S3 are deterministic, unlike wall-clock time.
    // Measured ~8.8x at the defaults (2M rows, 40 files): a cold lookup pays fixed metadata
    // costs (manifests, index table, one footer + page index) that do not shrink with keys.
    let min_ratio: f64 = env_or("E2E_MIN_BYTE_RATIO", "5").parse().unwrap();
    let (scan_bytes, idx_bytes, _) = cold_bytes(&env, &oracle, &mut rng).await;
    println!("1-key cold lookup bytes: full scan {scan_bytes}, indexed {idx_bytes}");
    if rows >= 200_000 && min_ratio > 0.0 {
        assert!(
            idx_bytes as f64 * min_ratio <= scan_bytes as f64,
            "indexed lookup read {idx_bytes} B, full scan {scan_bytes} B: ratio below E2E_MIN_BYTE_RATIO {min_ratio}"
        );
    }

    // 7c. `$files`: the extension's and Trino's deletes are position deletes (V3: one DV per
    // data file, Puffin; V2: Parquet), never equality deletes, and they account for exactly
    // the rows missing from the data files (no compaction has run yet).
    let ft = files_table(&env);
    let files = trino_files(t, &ft).await;
    let deletes: Vec<&FileRow> = files.iter().filter(|f| f.content != 0).collect();
    assert!(!deletes.is_empty(), "{files:?}");
    assert!(deletes.iter().all(|f| f.content == 1), "no equality deletes: {deletes:?}");
    let want_fmt = if version == FormatVersion::V3 { "PUFFIN" } else { "PARQUET" };
    assert!(deletes.iter().all(|f| f.format == want_fmt), "{deletes:?}");
    if version == FormatVersion::V3 {
        match t
            .run(&format!(
                "SELECT referenced_data_file, count(*) FROM {ft} WHERE content = 1 GROUP BY referenced_data_file HAVING count(*) > 1"
            ))
            .await
        {
            Ok((dup, _)) => assert!(dup.is_empty(), "more than one DV per data file: {dup:?}"),
            Err(e) => println!("$files has no referenced_data_file column ({e}); DV uniqueness not checked"),
        }
    }
    let data_rows: i64 = files.iter().filter(|f| f.content == 0).map(|f| f.records).sum();
    let deleted_rows: i64 = deletes.iter().map(|f| f.records).sum();
    assert_eq!(data_rows - oracle.len() as i64, deleted_rows, "{files:?}");

    // 7d. Trino UPDATE of a non-key column and of the key column; the index lags until refresh.
    let upd = sample_keys(&mut rng, &oracle, 20);
    let n = t
        .execute(&format!(
            "UPDATE {tt} SET balance = balance + 7, status = 'trino-upd' WHERE email IN ({})",
            sql_in(&upd)
        ))
        .await;
    assert_eq!(n, 20);
    for k in &upd {
        let c = oracle.get_mut(k).unwrap();
        c.balance += 7;
        c.status = "trino-upd".into();
    }
    let rekey_t: Vec<String> = sample_keys(&mut rng, &oracle, 10);
    let n = t
        .execute(&format!("UPDATE {tt} SET email = 'trino.new.' || email WHERE email IN ({})", sql_in(&rekey_t)))
        .await;
    assert_eq!(n, 10);
    let renamed_t: Vec<String> = rekey_t.iter().map(|k| format!("trino.new.{k}")).collect();
    for (old, new) in rekey_t.iter().zip(&renamed_t) {
        let mut c = oracle.remove(old).unwrap();
        c.email = new.clone();
        oracle.insert(new.clone(), c);
    }
    let untouched = sample_keys(&mut rng, &oracle, 20);
    let keys: Vec<String> = upd.iter().chain(&rekey_t).chain(&renamed_t).chain(&untouched).cloned().collect();
    let (got, stats) = lookup(&env, &q, &keys, true).await;
    assert!(
        stats.used_index && stats.catchup_files > 0,
        "Trino's rewritten rows are not indexed yet: {stats:?}"
    );
    assert_eq!(got, expected(&oracle, &keys));
    assert_eq!(got, lookup(&env, &q, &keys, false).await.0);
    assert!(matches!(
        mgr.refresh_index(&env.ident, "idx_email").await.unwrap(),
        RefreshOutcome::Incremental { .. }
    ));
    let (got, stats) = lookup(&env, &q, &keys, true).await;
    assert_eq!(stats.catchup_files, 0, "{stats:?}");
    assert_eq!(got, expected(&oracle, &keys));
    assert_eq!(got, t.customers(&tt, &format!("email IN ({})", sql_in(&keys))).await);
    assert_eq!(trino_fingerprint(t, &tt).await, oracle_fingerprint(&oracle));

    // 7e. Trino `optimize` rewrites every data file: all index pointers go stale, lookups stay
    // correct (catch-up over the new files) until a refresh indexes them.
    let probe2 = sample_keys(&mut rng, &oracle, 30);
    let mut optimized = false;
    match t.run(&format!("ALTER TABLE {tt} EXECUTE optimize")).await {
        Err(e) if version == FormatVersion::V3 => println!("Trino optimize on V3 failed, step skipped: {e}"),
        Err(e) => panic!("Trino optimize failed: {e}"),
        Ok(_) => {
            optimized = true;
            let (got, stats) = lookup(&env, &q, &probe2, true).await;
            // A layout scan reads the new files from the plan. Otherwise the stale index
            // shows up as stale pointers or as catch-up over the rewritten files.
            if !stats.layout_scan {
                assert!(stats.stale_pointers > 0 || stats.catchup_files > 0, "{stats:?}");
            }
            assert_eq!(got, expected(&oracle, &probe2));
            mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
            let (got, stats) = lookup(&env, &q, &probe2, true).await;
            // A dominant file with no offset index is scanned from the plan instead of the index.
            if stats.layout_scan {
                assert!(!stats.used_index, "{stats:?}");
            } else {
                assert!(stats.used_index && stats.catchup_files == 0, "{stats:?}");
            }
            assert_eq!(got, expected(&oracle, &probe2));
            let files = trino_files(t, &ft).await;
            assert!(files.iter().all(|f| f.content == 0), "optimize leaves no delete files: {files:?}");
            assert_eq!(files.iter().map(|f| f.records).sum::<i64>(), oracle.len() as i64);
        }
    }

    // 7f. `expire_snapshots` while the index lags: the synced snapshot may disappear from the
    // history. Lookups must stay correct (possibly without the index); a refresh recovers.
    let exp_key = format!("{}.expire@example.com", rows + 1);
    let n = t
        .execute(&format!(
            "INSERT INTO {tt} VALUES ({}, '{exp_key}', 'Expire Row', 'Paris', 'France', 9, 'trino')",
            rows + 1
        ))
        .await;
    assert_eq!(n, 1);
    oracle.insert(
        exp_key.clone(),
        Customer {
            id: rows as i64 + 1,
            email: exp_key.clone(),
            name: "Expire Row".into(),
            city: "Paris".into(),
            country: "France".into(),
            balance: 9,
            status: "trino".into(),
        },
    );
    t.query(&format!("ALTER TABLE {tt} EXECUTE expire_snapshots(retention_threshold => '0s')"))
        .await;
    let keys: Vec<String> = probe2.iter().cloned().chain([exp_key.clone()]).collect();
    let (got, stats) = lookup(&env, &q, &keys, true).await;
    assert_eq!(got, expected(&oracle, &keys), "{stats:?}");
    println!("after expire_snapshots: used_index = {}", stats.used_index);
    mgr.refresh_index(&env.ident, "idx_email").await.unwrap();
    let (got, stats) = lookup(&env, &q, &keys, true).await;
    if stats.layout_scan {
        assert!(!stats.used_index, "{stats:?}");
    } else {
        assert!(stats.used_index && stats.catchup_files == 0, "{stats:?}");
    }
    assert_eq!(got, expected(&oracle, &keys));
    assert_eq!(t.scalar_i64(&format!("SELECT count(*) FROM {tt}")).await, oracle.len() as i64);
    assert_eq!(trino_fingerprint(t, &tt).await, oracle_fingerprint(&oracle));

    // 8. Performance: point lookups with vs. without the index, Trino as a reference.
    // This is Trino's layout (after `optimize`), not the small-page files the test wrote.
    let (scan_bytes, idx_bytes, cold_stats) = cold_bytes(&env, &oracle, &mut rng).await;
    println!("1-key cold lookup bytes after Trino optimize (Trino's file layout): full scan {scan_bytes}, indexed {idx_bytes}");
    let foreign_ratio: f64 = env_or("E2E_MIN_FOREIGN_BYTE_RATIO", "1").parse().unwrap();
    if optimized && rows >= 200_000 && foreign_ratio > 0.0 && scan_bytes > 0 {
        if cold_stats.layout_scan {
            // One footer tail read on top of the same data the scan reads.
            let slack = 128 * 1024;
            assert!(
                idx_bytes <= scan_bytes + slack,
                "layout scan read {idx_bytes} B, full scan {scan_bytes} B (slack {slack})"
            );
        } else {
            assert!(
                idx_bytes as f64 * foreign_ratio <= scan_bytes as f64,
                "after Trino optimize, indexed lookup read {idx_bytes} B, full scan {scan_bytes} B: ratio below E2E_MIN_FOREIGN_BYTE_RATIO {foreign_ratio}"
            );
        }
    }

    println!("{:>6} | {:>12} | {:>12} | {:>12} | {:>8}", "keys", "full scan", "indexed", "trino", "speedup");
    // Warm-up (connection pools, footer reads, JIT on the Trino side); not measured.
    let warm = sample_keys(&mut rng, &oracle, 10);
    lookup(&env, &q, &warm, false).await;
    lookup(&env, &q, &warm, true).await;
    t.customers(&tt, &format!("email IN ({})", sql_in(&warm))).await;
    // One warm 1-key lookup on the engine that already planned this snapshot. Bytes and range
    // reads are what the wall-clock numbers are made of: index manifests, index pages, footers.
    let warm_key = sample_keys(&mut rng, &oracle, 1);
    let (warm_scan_bytes, warm_scan_reads) = {
        let before = (env.bytes_read.load(Ordering::Relaxed), env.reads.load(Ordering::Relaxed));
        lookup(&env, &q, &warm_key, false).await;
        (env.bytes_read.load(Ordering::Relaxed) - before.0, env.reads.load(Ordering::Relaxed) - before.1)
    };
    let (warm_idx, warm_idx_bytes, warm_idx_reads) = {
        let before = (env.bytes_read.load(Ordering::Relaxed), env.reads.load(Ordering::Relaxed));
        let (_, stats) = lookup(&env, &q, &warm_key, true).await;
        (
            stats,
            env.bytes_read.load(Ordering::Relaxed) - before.0,
            env.reads.load(Ordering::Relaxed) - before.1,
        )
    };
    println!(
        "1-key warm after Trino optimize: scan {warm_scan_bytes} B / {warm_scan_reads} reads, indexed {warm_idx_bytes} B / {warm_idx_reads} reads, stats {warm_idx:?}"
    );
    if optimized && rows >= 200_000 && foreign_ratio > 0.0 && warm_scan_bytes > 0 {
        assert!(
            warm_idx_bytes < warm_scan_bytes,
            "warm indexed lookup read {warm_idx_bytes} B ({warm_idx_reads} reads), scan read {warm_scan_bytes} B ({warm_scan_reads} reads)"
        );
    }
    for n in [1usize, 10, 100] {
        let (mut scan, mut idx, mut tri) = (vec![], vec![], vec![]);
        for _ in 0..5 {
            let keys = sample_keys(&mut rng, &oracle, n);
            let s = Instant::now();
            let a = lookup(&env, &q, &keys, false).await.0;
            scan.push(s.elapsed());
            let s = Instant::now();
            let (b, stats) = lookup(&env, &q, &keys, true).await;
            idx.push(s.elapsed());
            let s = Instant::now();
            let c = t.customers(&tt, &format!("email IN ({})", sql_in(&keys))).await;
            tri.push(s.elapsed());
            assert!(stats.used_index || stats.layout_scan, "{stats:?}");
            if stats.used_index {
                assert_eq!(stats.fallback_files, 0, "{stats:?}");
            }
            assert_eq!(a, b);
            assert_eq!(b, c);
            assert_eq!(b, expected(&oracle, &keys));
        }
        let (scan, idx, tri) = (median(scan), median(idx), median(tri));
        let speedup = scan.as_secs_f64() / idx.as_secs_f64();
        println!("{n:>6} | {scan:>12.2?} | {idx:>12.2?} | {tri:>12.2?} | {speedup:>7.1}x");
    }
    // Plain iceberg scan with a predicate, to make sure the baseline really is a filtered scan.
    let table = env.catalog.load_table(&env.ident).await.unwrap();
    let probe_count = table
        .scan()
        .with_filter(Reference::new("email").equal_to(Datum::string(probe[0].as_str())))
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .iter()
        .map(|b| b.num_rows())
        .sum::<usize>();
    assert_eq!(probe_count, usize::from(oracle.contains_key(&probe[0])));

    // Explicit drop of the index (exercises `drop_index`); the `Cleanup` guard removes the
    // rest. Trino's DROP TABLE is rejected by Polaris here, so cleanup goes through the catalog.
    mgr.drop_index(&env.ident, "idx_email").await.unwrap();
}

/// S3 bytes read by a cold 1-key lookup: `(filtered full scan, indexed)`. Each side uses a
/// fresh `IndexedQuery`, so no footer, plan or index-table cache is warm.
async fn cold_bytes(env: &Env, oracle: &BTreeMap<String, Customer>, rng: &mut StdRng) -> (u64, u64, iceberg_index_ext::LookupStats) {
    let one = sample_keys(rng, oracle, 1);
    let mut out = [0u64; 2];
    let mut rows = vec![];
    let mut indexed = iceberg_index_ext::LookupStats::default();
    for (i, use_index) in [false, true].into_iter().enumerate() {
        let fresh = IndexedQuery::new(env.catalog.clone());
        let before = env.bytes_read.load(Ordering::Relaxed);
        let (got, stats) = lookup(env, &fresh, &one, use_index).await;
        out[i] = env.bytes_read.load(Ordering::Relaxed) - before;
        if use_index {
            assert!(stats.used_index || stats.layout_scan, "{stats:?}");
            println!("cold indexed lookup stats: {stats:?}");
            indexed = stats;
        } else {
            assert!(!stats.used_index, "{stats:?}");
        }
        rows.push(got);
    }
    assert_eq!(rows[0], rows[1]);
    assert_eq!(rows[1], expected(oracle, &one));
    (out[0], out[1], indexed)
}

/// One `$files` row of the base table.
#[derive(Debug)]
struct FileRow {
    content: i64,
    format: String,
    records: i64,
    #[allow(dead_code)]
    path: String,
}

fn files_table(env: &Env) -> String {
    format!("iceberg.\"{}\".\"{TABLE}$files\"", env.ident.namespace().as_ref()[0])
}

async fn trino_files(t: &Trino, files_table: &str) -> Vec<FileRow> {
    t.query(&format!("SELECT content, file_format, record_count, file_path FROM {files_table}"))
        .await
        .into_iter()
        .map(|r| FileRow {
            content: r[0].as_i64().unwrap(),
            format: r[1].as_str().unwrap().to_uppercase(),
            records: r[2].as_i64().unwrap(),
            path: r[3].as_str().unwrap().to_string(),
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn e2e_trino_polaris_seaweedfs_v2() {
    end_to_end(FormatVersion::V2).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn e2e_trino_polaris_seaweedfs_v3() {
    end_to_end(FormatVersion::V3).await;
}
