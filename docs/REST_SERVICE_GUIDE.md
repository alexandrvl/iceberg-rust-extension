# REST service

`iceberg-rest-server` is a small HTTP API in front of tables that already exist. It is not the
Iceberg REST catalog protocol. The binary is built with `--features server` and does not include
DataFusion.

The table must already exist in the catalog. A merge write needs an index on the primary key.
Create that index with `POST /v1/tables/{ns}/{table}/indexes`, `IndexManager::create_index`, or
SQL `CREATE INDEX`. Name the table in `tables`. The server does not create tables.

## Config

`--config PATH` wins, then `CONFIG_PATH`, then `/etc/iceberg-rest/config.yaml` when that file
exists, then `./config.yaml`. A missing file fails startup.

`${NAME}` is replaced from the environment after YAML parse. There is no shell and no
`${NAME:-default}`. An unknown name fails startup.

`catalog.uri` is the catalog root without a trailing `/v1`, for example
`http://polaris:8181/api/catalog`. `catalog.prefix` is required for `type: rest`. On Polaris set
it to the catalog name (the same value `tests/e2e_trino.rs` uses as the warehouse). A catalog
with no prefix must set `prefix: ""`, which commits to `/v1/transactions/commit`. The same string
is passed to `RestCatalog` and to `RestCommitter`. `catalog.token` is a static bearer. It is not
refreshed when a Polaris access token expires.

`catalog.storage.type: s3` maps onto `s3.endpoint`, `s3.access-key-id`, `s3.secret-access-key`,
`s3.region`, and `s3.path-style-access`. SeaweedFS and MinIO need `path_style_access: true`.
When access keys are set, the server also sets `s3.disable-config-load` and
`s3.disable-ec2-metadata` so a container does not block on IMDS. `type: memory` uses local
storage, `warehouse_path`, and `CatalogSwapCommitter`.

`tables` keys are `namespace.table` with one dot. `primary_key` is one column. It is required
for `merge_on_read` and `merge_on_write`, and also when `allow_mode_override` is true.

`server.log_level` is `error`, `warn`, `info` (the default), `debug`, or `trace`.
`ICEBERG_LOG_LEVEL` overrides the file. `RUST_LOG` is ignored. The level applies to this
process and to HTTP access lines. Every other crate stays at `warn`, so Iceberg, OpenDAL,
hyper, and reqwest stay quiet. The access line is method, path, status, and latency at
`info`. Request start and end-of-stream are `trace`. Failures are `error`. `warn` and
`error` drop the access line.

## Tokens

Compare is constant time. Health (`GET /health`, `GET /v1/health`) skips auth. Other unknown
paths are left to the router.

1. Missing or empty bearer: `401 {"error":"missing_bearer_token"}`.
2. Table not in `tables`: `403 {"error":"table_not_exposed","table":"ns.tbl"}`. Admin tokens
   are included. An admin token is not a catalog-wide grant.
3. Token on no list: `401 {"error":"invalid_token"}`.
4. Admin: read and write on every listed table.
5. Read token on a read route, or write token on a write route.
6. Otherwise `403 {"error":"forbidden","table":"...","action":"read"|"write"}`.

A write token does not grant read. Logs record method, path, and status. They do not record
the `Authorization` header or request bodies. Tokens stay in the config file and in process
memory.

| Route | Action |
|---|---|
| `POST /v1/tables/{ns}/{table}/query` | read |
| `GET /v1/tables/{ns}/{table}/indexes` | read |
| `POST /v1/tables/{ns}/{table}/write` | write |
| `POST /v1/tables/{ns}/{table}/indexes` | write |
| `POST /v1/tables/{ns}/{table}/indexes/refresh` | write |
| `GET /metrics` and `GET /v1/metrics` | dedicated `metrics.scrape_token` when set; otherwise any known token |

Query body: `column`, `keys`, optional `select`, optional `limit`, and optional `partition`
(`{ column: literal }`, equality on an aligned index's partition sources). Create-index body
accepts optional `strategy`: `global` (default) or `aligned`. The response `rows` array is
capped at `min(limit, max_rows)`. `stats.matched_rows` is the lookup row count,
`files_scanned` is point-read plus fallback plus scan-routed plus catch-up files, and
`duration_ms` is those stages' microseconds converted to milliseconds. `used_index` is true
only when an Iceberg index table was used. A sidecar probe leaves `used_index` false.
Additive `stats` fields split that duration:
`plan_us`, `index_us`, `point_read_us`, `data_scan_us`, plus `plan_cached`, `catchup_files`,
`layout_scan`, `footer_hits`, `footer_misses`, `index_files_planned`, `index_files_opened`,
`fallback_files`, `sidecar_files`, `sidecar_scan_files`, and `xray_files`. `data_scan_us` is
set on a no-index scan as well as on fallback and catch-up scans.

`GET /metrics` is Prometheus text format (`text/plain; version=0.0.4`). Histograms use seconds
and a `table` label (`ns.table`). Write stages are `prepare`, `lock_wait`, `mutate`, and `total`
on `iceberg_index_write_stage_duration_seconds`. Query stages are `plan`, `index`, `point_read`,
`data_scan`, and `total` on `iceberg_index_query_stage_duration_seconds`. Counters cover
conflicts, layout scans, footer cache hits/misses, optimizer runs/skips/failures, and index
compaction. When `metrics.producers` is set, REST fetches each producer `/metrics` with
`metrics.producer_token`, or `metrics.scrape_token` when that is unset, and merges the series.
Counters and histograms sum after dropping `instance`. Table-health gauges come from the
maintain producer. Ingest pool gauges come from the writer. A scrape that reached no producer
returns 503 with `iceberg_index_metrics_scrape_up` at 0. If some producers answer, REST returns
200, keeps their series, and sets `scrape_up` to 0 for the failed targets. Health stays
unauthenticated. Scrape with the dedicated token when `metrics.scrape_token` is set:

```yaml
scrape_configs:
  - job_name: iceberg-index
    metrics_path: /metrics
    bearer_token_file: /etc/prometheus/iceberg_token
    static_configs:
      - targets: ["iceberg-rest-server:8080"]
```

Write body: optional `mode`, required `records` (a JSON array of objects). `rows_affected` is
the incoming row count. `snapshot_id` is null when nothing was committed. An empty `records`
array does not commit.

Create-index body: required `name` and `column`, optional `buckets` (default 16), optional
`included` (covering columns). The new index is `origin=user` and `use_state=active`. A name
that already exists is `400`. The call holds the per-table write lock. Drop is not exposed.

`POST /write` has no client idempotency store. Sending the same append again writes it again.
The catalog commit still sends `RestCommitter`'s `Idempotency-Key` on its own retries.

Appends and merge-on-read writes to the same table can share one commit.
`group_commit_linger_ms` defaults to 0, which commits the request on its own unless another
request of the same mode is already queued. Set it to 20 to wait that long for more of that
mode. `group_commit_max_batch_rows` defaults to 50000. `index_ring_depth` defaults to 4 and
must be from 1 to 32. That many index bucket files upload at once; the slot is closed before
it is reused. Each response keeps its own
`rows_affected` and the shared `snapshot_id`. One bad batch fails the whole group.
`merge_on_write` is never grouped. Different tables, and append vs merge-on-read, are not
grouped together. A merge-on-read group stays open while waiting for the per-table lock,
then holds it from primary-key lookup through commit. This avoids redoing delete files
when concurrent local requests revise different keys in the same file. Append and
merge-on-write can prepare in parallel; their catalog commits still take the lock.
Auth and `allow_mode_override` are decided per request.

Background data compaction (`server.optimize`) is off unless `enabled: true`. It inspects
file and delete counts (and recent `/query` `layout_scan` rate) **without** the write lock.
When a compact or refresh is due, it takes the per-table lock for plan + rewrite + commit
(at most `max_files_per_pass` data files and `max_bytes_per_pass` input bytes, of **one partition**; a delete pass includes a file of any size, and a size pack takes files under `write.target-file-size-bytes` except those added by the current snapshot). Skip ticks do not block ingest.
`rewrite_manifests_plan_us` packs a long manifest list when cold `plan_us` is high. A maintain-role tick also rewrites when the list is longer than 50, as its own commit. A maintain role that is not the soak sets `expire_interval_ms`, `orphan_max_age_ms` to 3 days, and retention longer than the longest reader; indexes are refreshed before expiry. The soak keeps its 2-hour settings.
`expire_interval_ms` (default 0) refreshes indexes, expires old snapshots, and on local
storage deletes orphans. Query replicas that share the writer YAML must set
`ICEBERG_OPTIMIZE=false` and `ICEBERG_EXPIRE=false`. `/write` and `/query` JSON do not
change. A write may wait on the lock while a compact pass commits. `optimize.auto_index`
(default false) can create `auto_<column>` equality indexes from `/query` history as Shadow,
promote them after a replay, and disable (not drop) them on regression. Primary-key indexes
are never auto-created or auto-disabled.

Binary column values in `records` follow arrow-json and are hexadecimal strings.

## Write modes

`append` adds every row. `merge_on_read` position-deletes live rows with the same primary key
and appends every incoming row, including new keys. That is a delete file plus a new data
file. `merge_on_write` rewrites each data file that holds a matching key, drops those keys,
and writes the survivors together with the incoming rows. It does not add a delete file.
Both merge modes need one indexed primitive column. A null or a duplicate primary key in one
request is rejected. There is no last-write-wins.

An index that is already synced to the current snapshot is advanced in the same commit.
An index that lags is left alone; catch-up still returns the new rows, and
`POST .../indexes/refresh` brings it forward. The one exception is the first snapshot of an
empty table: indexes created before any data (`synced_snapshot_id` null) are filled by that
commit.

Merge-on-write reads the live rows of every affected file into memory. A large file can run
past `request_timeout_secs` (default 30). Raise the timeout for that table's files. The JSON
caps do not bound the Parquet read.

## What a lookup costs

Measured cold S3 bytes from [DESIGN.md](DESIGN.md) §5.2, on SeaweedFS with an offset index:
85.2 MB scanned vs 9.7 MB indexed at 2M rows / 40 files, and 24.4 MB vs 1.94 MB at 200k rows /
40 files.

That does not hold for a single-row-group file with no offset index. After Trino 484
`optimize`, a cold 1-key read is 5.83 MB indexed vs 5.76 MB scanned (`layout_scan` in the
design status). The point read cannot fetch less than the file, so the server skips the index
and scans the cached plan.
