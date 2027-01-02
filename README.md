# iceberg-index-ext

**Use a covering Iceberg index for point lookups. Leave sidecar flags off.** On the 1 Jan 2027
Docker-host query soak, the covering index reached 29.06 queries per second with p95 latency
806.7 ms. A scan without that index reached 4.04 qps, p95 3,712.2 ms. Sidecar index-data without
the covering index reached 5.83 qps, p95 3,202.6 ms. Full numbers are in
[docs/load-test-results.md](docs/load-test-results.md).

Secondary indexes, indexed SQL, and fast merge-on-read point updates for
[`apache/iceberg-rust`](https://github.com/apache/iceberg-rust). The crate needs **no fork**: it
builds on the published `iceberg 0.11` crate, and each index is an ordinary Iceberg table.

A covering index is a secondary Iceberg table. It stores the lookup key together with the extra
columns a query needs (`INCLUDE`), so a matching lookup can answer from the index without reading
every base-table row. A sidecar is optional metadata written next to each Parquet data file. A
block candidate is one slice of that data file: the sidecar stores the slice’s first and last
row, its minimum and maximum key, and a bloom filter. A lookup that uses sidecars skips slices
that cannot contain the key, then scans the remaining slices and re-checks each row. A query
soak is a timed run of repeated queries after ingest has stopped.

- **Point lookups.** You get `WHERE col = x` and `col IN (..)` from an index table that is
  bucketed and sorted by key. The index returns `(file_path, pos)` pointers, and only the matching
  Parquet rows are read.
- **Always correct.** Stale pointers are dropped by checking them against the live files.
  Deleted rows are filtered with deletion vectors and position deletes. When the index lags the
  table, files written after the last sync are scanned normally (catch-up).
- **SQL on DataFusion 54.** Indexed `SELECT` is transparent. The crate adds
  `CREATE / DROP / REFRESH INDEX`, the `iceberg_indexes()` table function, and `DELETE` / `UPDATE`.
- **Merge-on-read writes.** Deletes are written as v3 deletion vectors (Puffin) or v2 position
  deletes. Indexes are maintained in the same commit.
- **Commits.** REST multi-table commits go to `POST /v1/{prefix}/transactions/commit` with an
  `Idempotency-Key` and conflict retry.
- **Maintenance.** Covers data compaction with pointer remapping, index compaction, snapshot
  expiry, and orphan-file cleanup.
- **Optional Parquet sidecars.** Off by default. When enabled, each data file can carry
  `*.sidecar` metadata: block-candidate index data, X-ray maps, and mergeable column
  statistics. Index-data sidecars store per-block min/max and bloom filters, not lists of
  matching row positions. Lookups still match a plain scan. X-ray maps are stored and used
  for layout routing. Lookups do not read X-ray byte ranges.

## Install

```toml
[dependencies]
iceberg-index-ext = { path = "...", features = ["full"] }
```

| Feature | Adds |
|---|---|
| `index-core` (default) | Rust API: indexes, lookups, MoR mutations, maintenance, `CatalogSwapCommitter` |
| `datafusion-sql` | `IndexedSession`, catalog/table providers, `IndexedIcebergScanExec` |
| `rest-multi-commit` | `RestCommitter` (atomic multi-table commit over REST) |
| `server` | `iceberg-rest-server`: key lookup, full-row writes, index list/refresh, static bearer tokens. Does not include DataFusion |
| `pg` | `iceberg-pg-server`: Postgres wire (`psql`, JDBC). Separate from `server`, so the HTTP binary stays free of DataFusion |
| `full` | `datafusion-sql` and `rest-multi-commit` |

Toolchain: Rust 1.95+ (edition 2024), arrow/parquet 58.4, DataFusion 54. The crate is MIT-licensed.

## Usage

### Rust API

```rust
use iceberg_index_ext::*;

let mgr = IndexManager::new(catalog.clone());
mgr.create_index(&ident, "idx_email", "email", CreateIndexOptions { buckets: 16, ..Default::default() }).await?;

// Uses the index if one exists on `email`; otherwise does a filtered scan.
let q = IndexedQuery::new(catalog.clone());
let res = q.get_by_keys(&ident, "email", &[Datum::string("a@x.com")], None).await?;

mgr.refresh_index(&ident, "idx_email").await?; // incremental; rebuilds after rollback/expiry
mgr.refresh_indexes(&ident).await?; // every maintained index, one registry commit

// Opt-in: partition the index the way the base table is partitioned, then prune by that equality.
mgr.create_index(&ident, "idx_day", "email", CreateIndexOptions {
    buckets: 16,
    strategy: PartitionStrategy::Aligned,
    ..Default::default()
}).await?;
let day = Datum::timestamp_micros(0);
let _ = q.get_by_keys_in_partition(&ident, "email", &[Datum::string("a@x.com")], None, &[("ts", day.clone())]).await?;

// MoR delete/update. Indexes stay in sync.
let m = RowMutator::new(catalog.clone(), committer.clone());
m.delete(&ident, Selection::Keys { column: "email".into(), keys }, None).await?;

let maint = Maintenance::new(catalog.clone(), committer);
maint.compact_data_files(&ident, DataCompactionOptions::default()).await?;
maint.rewrite_manifests(&ident).await?;
// The REST server can run this in the background (`server.optimize.enabled`). Clients do not call it.
// Optional `optimize.auto_index` may create `auto_<column>` indexes from `/query` history.
// `expire_interval_ms` expires snapshots (and local orphans) on the process that runs maintenance.
maint.compact_index(&ident, "idx_email").await?;
maint.drop_partition(&ident, "ts", day).await?; // aligned index files for that equality; no Parquet rewrite
// Unreferenced files older than 3 days, in the base and index tables (local paths; implement
// `FileLister` for object stores, since `FileIO` cannot list in iceberg 0.11).
maint.remove_orphan_files(&ident, &LocalFileLister, OrphanOptions::default()).await?;

// Opt-in sidecars. All flags default to false, so existing tables keep the current path.
let sidecars = SidecarManager::new(catalog.clone());
sidecars.set_config(&ident, &SidecarConfig {
    index_data: true,
    xray: true,
    statistics: true,
    ..Default::default()
}).await?;
sidecars.refresh(&ident).await?;
let _ = sidecars.merged_statistics(&ident).await?;
```

Committers:
- `TableCommitter` is sealed. Pass `RestCommitter` or `CatalogSwapCommitter` as
  `Arc<dyn TableCommitter>`. Wrap one with `InterceptingCommitter` to observe a commit or inject
  a fault.
- `RestCommitter::new(url, prefix).with_token(..)` is the production choice. It commits the base
  table and its index tables atomically.
- `CatalogSwapCommitter` is for tests and single-writer setups only.
- Native Postgres, Glue, and Hive Metastore committers will ship in this crate.

### SQL

```rust
let s = IndexedSession::with_committer(SessionContext::new(), "cat", catalog, committer).await?;
s.sql("CREATE INDEX IF NOT EXISTS idx_email ON ns.orders (email) INCLUDE (amount) WITH (buckets = 16)").await?;
s.sql("SELECT * FROM cat.ns.orders WHERE email IN ('a@x', 'b@x')").await?.show().await?;
s.sql("UPDATE cat.ns.orders SET amount = 0 WHERE email = 'a@x'").await?;
s.sql("REFRESH INDEX idx_email ON ns.orders").await?;
s.sql("SELECT name, use_state, origin, synced FROM iceberg_indexes('ns.orders')").await?;
s.sql("DROP INDEX IF EXISTS idx_email ON ns.orders").await?;
```

`INSERT` goes through `RowMutator`, so indexes advance in the same commit. `CREATE TABLE` /
`DROP TABLE` and `CREATE SCHEMA` / `DROP SCHEMA` are intercepted before DataFusion and applied
to the Iceberg catalog. On the Postgres frontend, `BEGIN` / `COMMIT` / `ROLLBACK` own a
session-local DML buffer: `COMMIT` writes one snapshot, `ROLLBACK` drops the buffer, and
`SELECT` inside the transaction sees the latest `main` snapshot plus that buffer. DDL is
rejected while a transaction is open. See [docs/PG_WIRE.md](docs/PG_WIRE.md) for the statement list.

```sh
psql "host=127.0.0.1 port=5432 user=alice password=$ADMIN dbname=ice"
```

```sql
CREATE SCHEMA ns;
CREATE TABLE ns.orders (id bigint not null, email varchar, amount bigint)
  WITH (format_version = 2, primary_key = 'id', write_mode = 'merge_on_read');
CREATE INDEX idx_id ON ns.orders (id) WITH (buckets = 16);
INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10);
SELECT * FROM ns.orders WHERE email = 'a@x';
```

If you run `EXPLAIN` on an indexed query, the plan shows `IndexedIcebergScanExec` with
`partitions=N` (`N` is `min(file count, target_partitions)`, at least 1). Key filters on indexed
columns are pushed down `Exact`, so a `LIMIT` is visible as `limit=N`. One partition applies that
limit inside the lookup. Several partitions each read their full match set, and one global limit
keeps `N` rows. `INCLUDE` columns are definition version 2; a projection of only the key and those
columns is answered from the index. An `AND` of several indexed equalities probes the smaller side
first and intersects when that side is wide. One `OR` across indexed columns unions those indexes
(`combine=Or` in the plan). `EXPLAIN ANALYZE` runs the lookup and prints `used_index`
plus `plan_us`, `index_us`, `point_read_us`, `data_scan_us`, `catchup_files`,
`fallback_files`, and `layout_scan`. A scan reports `used_index=0`.

### HTTP server

`iceberg-rest-server` (feature `server`) answers key lookups and full-row writes for tables named
in a YAML file. It does not create the table. `server.log_level` (default `info`, or
`ICEBERG_LOG_LEVEL`) sets this process's log level. Other crates stay at `warn`, and `RUST_LOG`
is not read. Indexes are created with
`POST /v1/tables/{ns}/{table}/indexes`, or with `IndexManager` / SQL. Appends and merge-on-read writes to one
table can share a commit when `group_commit_linger_ms` is non-zero (default 0).
`group_commit_max_batch_rows` defaults to 50000. `server.ingest_buffer.enabled: true` groups HTTP writes through a time window (one data file per destination when they fit); `enabled: false` commits each request alone; omitting `enabled` keeps the linger grouper. On that managed path a duplicate key is `409 duplicate_key` (`scope`, `row_index`), a changed table binding is `409 binding_changed`, and a plan that cannot fit the scratch allowance is `422 write_working_set_too_large`. A full buffer is `429 buffer_full`. A worker deadline before submission is `504 flush_not_committed`; shutdown before submission is `503 drain_aborted` (new admissions are `503 draining`). A lost commit whose snapshot cannot be found on `main` is `500 commit_unknown`. Old YAML keeps the previous `400 invalid_request` / `409 conflict` mapping. See the windowed HTTP ingestion section of [docs/DESIGN.md](docs/DESIGN.md). `index_ring_depth` (default 4, max 32) is how many
index Parquet uploads run at once; slots are reused, so this is not one writer per bucket.
Merge-on-write stays one request per commit. See
[docs/REST_SERVICE_GUIDE.md](docs/REST_SERVICE_GUIDE.md) and [config.example.yaml](config.example.yaml).

```sh
docker build -t iceberg-rest-server .
docker run --rm -p 8080:8080 \
  -e CATALOG_TOKEN -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e ADMIN_TOKEN \
  -v "$PWD/config.yaml:/etc/iceberg-rest/config.yaml:ro" \
  iceberg-rest-server
```

```sh
curl -s localhost:8080/health

curl -s -H "Authorization: Bearer $METRICS_TOKEN" localhost:8080/metrics
# Ingest series on that scrape: iceberg_index_ingest_admissions_total,
# iceberg_index_ingest_rejections_total, iceberg_index_ingest_seals_total,
# iceberg_index_ingest_flushes_total, iceberg_index_ingest_catalog_attempts_total,
# iceberg_index_ingest_flush_rows_total, iceberg_index_ingest_flush_index_entries_total,
# iceberg_index_ingest_pool_high_water_bytes (ledger peaks, not process RSS).

curl -s -H "Authorization: Bearer $READ" -H 'content-type: application/json' \
  -d '{"column":"id","keys":[1,2],"select":["id","amount"]}' \
  localhost:8080/v1/tables/analytics/clickstream/query

curl -s -H "Authorization: Bearer $WRITE" -H 'content-type: application/json' \
  -d '{"records":[{"id":9,"email":"n@example.com","amount":1}]}' \
  localhost:8080/v1/tables/analytics/clickstream/write

curl -s -H "Authorization: Bearer $WRITE" -H 'content-type: application/json' \
  -d '{"mode":"merge_on_read","records":[{"id":9,"email":"n@example.com","amount":2}]}' \
  localhost:8080/v1/tables/analytics/clickstream/write

curl -s -H "Authorization: Bearer $WRITE" -H 'content-type: application/json' \
  -d '{"mode":"merge_on_write","records":[{"id":9,"email":"n@example.com","amount":3}]}' \
  localhost:8080/v1/tables/analytics/clickstream/write

curl -s -H "Authorization: Bearer $WRITE" -H 'content-type: application/json' \
  -d '{"name":"idx_id","column":"id","buckets":16}' \
  localhost:8080/v1/tables/analytics/clickstream/indexes
```

A read token cannot write, and a write token cannot query. Admin tokens apply only to tables
listed in the file.

## How it works

An index on `t.col` is stored in the table `<ns>.t__idx_<name>`, with the columns
`index_key, file_path, pos, data_sequence_number`. It is partitioned by `bucket(N, index_key)` and
sorted by `index_key`. Its definition (including `synced_snapshot_id`) lives in the base-table
property `ext.index.<name>`.

Data files never change, so a pointer is never *wrong*, only *dead*. Dead pointers are dropped at
read time and removed by compaction. This means no tombstones are needed.

When one file holds almost all of the snapshot and that file has no Parquet offset index, a
lookup scans the cached plan instead of reading the index. A point read cannot fetch less than
that file, so the index would only add bytes. A current X-ray sidecar counts as a leaf for that
check when `ext.sidecar.xray` is on. Lookups do not use X-ray byte ranges for point-read I/O.

Sidecar flags live on the base table and default to off. Index-data sidecars use the
block-candidate format: each data file is split into blocks of about `block-bytes`. Each block
stores its first and last row, the minimum and maximum encoded key in that block, and a bloom
filter. The sidecar does not store a list of row positions for every key. A lookup skips blocks
whose min/max or bloom cannot contain the key, scans the remaining blocks, and re-checks each
row against the key. If the sidecar is missing, stale, or unreadable, the lookup scans the
whole data file.

| Property | Default | Effect |
|---|---|---|
| `ext.sidecar.index-data` | `false` | Write and probe per-file block min/max/bloom. Matching blocks are scanned and re-checked. Used when no Iceberg index is usable, and for catch-up files. |
| `ext.sidecar.xray` | `false` | Write X-ray maps. Layout routing treats a current X-ray as a leaf. Lookups do not read those byte ranges. |
| `ext.sidecar.statistics` | `false` | Write mergeable per-column sketches. `SidecarManager::merged_statistics` unions them. |
| `ext.sidecar.block-bytes` | `262144` | Target size of one index-data block. |

A sidecar sits next to its data file as `<data-file>.sidecar`. A missing, stale, or unreadable
sidecar is ignored. A schema or `type_tag` mismatch, including an `int` to `long` promotion, is
also treated as stale. Bloom hits are re-checked against the key. Iceberg index tables stay the
default secondary-index store. A sidecar lookup does not set `used_index`. Writers store the
sidecar before the Iceberg commit; a failed commit leaves an unreferenced `.sidecar` until
orphan cleanup. `SidecarManager::refresh` rebuilds a sidecar when `block-bytes`, `file_id`, or
the current schema no longer matches. The 30-minute load test was rerun on 1 Jan 2027 on the
block-candidate sidecar format after the sidecar currency and range fixes. The earlier matrix
used a format that stored matching row positions.

For the full design, the upstream facts it relies on, and the phase status, see
[docs/DESIGN.md](docs/DESIGN.md).

## Status and limitations

Phases 1–4, the REST server with on-the-fly table optimization, and black-box load testing are
implemented. Integration tests run on `MemoryCatalog` with local storage; `tests/rest_catalog.rs`
runs against an active Iceberg REST catalog when `ICEBERG_REST_URI` is set. Lookups and point mutations
support format versions 2 and 3, including deletion vectors (Puffin DVs), position deletes, and
equality deletes. Indexed scans in DataFusion run multi-partitioned (`target_partitions`), pushing
down early-exit limits. Parquet writer properties (`write.parquet.*`) are configurable across
both base and index tables (see [docs/DESIGN.md](docs/DESIGN.md)).

Still open:
- Cross-checking generated Puffin deletion vectors directly against Apache Spark and `iceberg-java` readers.
- Native multi-table committers for PostgreSQL (`SqlCatalog`), AWS Glue (`GlueCatalog`), and Hive Metastore (`HmsCatalog`), implemented in this crate; production multi-table transactions currently require an Iceberg REST catalog (see [docs/CATALOG_SUPPORT_IMPROVEMENTS.md](docs/CATALOG_SUPPORT_IMPROVEMENTS.md)).
- Automatic lockstep partition spec evolution across base and aligned index tables (a changed partition spec currently requires an index rebuild).

Encrypted tables are rejected across snapshot generation, delete writing, and point reads.

Some internals will be replaced by upstream APIs when they land in `apache/iceberg-rust`: #3134 (`TransactionAction`),
#2678 / #2203 (RowDelta, DV writer), and #2784 (multi-table commit).

## Development

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo clippy --locked --all-features --all-targets -- -D warnings
cargo deny --all-features check
cargo test --locked --all-features
cargo test --locked --doc --all-features
ICEBERG_REST_URI=http://localhost:8181 cargo test --locked --all-features --test rest_catalog
cargo check --locked --all-features --all-targets   # MSRV job uses Rust 1.95
```

Each feature must compile alone:

```sh
cargo check --locked --no-default-features --features index-core
cargo check --locked --no-default-features --features datafusion-sql
cargo check --locked --no-default-features --features rest-multi-commit
cargo check --locked --no-default-features --features opendal-s3
cargo check --locked --no-default-features --features catalog-io
cargo check --locked --no-default-features --features server
cargo check --locked --no-default-features --features pg
cargo check --locked --no-default-features --features full
```

`Cargo.toml` denies `unsafe_code`. Release builds keep `overflow-checks` on. `deny.toml` is the license, advisory, ban, and source policy (`cargo deny`). `TableCommitter` is sealed; pass a committer from this crate. Sidecar flags default to off. An index lookup, including a sidecar probe, must match a plain scan.

See [AGENTS.md](AGENTS.md) for the repository layout, conventions, and the sandbox workflow. The design rules are at the start of [docs/DESIGN.md](docs/DESIGN.md).

## License

MIT. Dependency licenses accepted by this crate are listed in `deny.toml`.
