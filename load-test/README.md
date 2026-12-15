# 1M Smart Meter Black-Box Ingestion Load Test

This is a self-contained, black-box end-to-end load test simulating **1,000,000 electricity customers** whose smart meters measure consumption every 15 minutes. Readings are ingested into an Apache Iceberg table using `iceberg-rest-server`, maintaining secondary covering indexes, testing Merge-on-Read deduplication and revisions, and verifying 100% data integrity with dual-engine validation.

The soak harness is **Python only** (catalog init, index create, ingest, oracle). Schema and indexes live in `config/loadtest.yaml`. The product under test (`iceberg-rest-server`) stays Rust.

**Notice:** This testing suite is strictly black-box. It does not touch or modify any repository project files.

---

## Architecture & Data Flow

```
+---------------------------------------------------------------------------------+
|                                Docker Compose Stack                             |
|                                                                                 |
|  +------------------+      +------------------+      +-----------------------+  |
|  |    seaweedfs     | <--- |     polaris      | <--- |     polaris-setup     |  |
|  |  (S3 on :8333)   |      |  (REST Catalog)  |      |   (Warehouse & Role)  |  |
|  +------------------+      +------------------+      +-----------------------+  |
|           ^                         ^                            |              |
|           |                         |                            v              |
|           |                +------------------+      +-----------------------+  |
|           +--------------- |      trino       |      |      init-table       |  |
|           |                |   (Trino 484)    |      | (Python: PolarIS tbl) |  |
|           |                +------------------+      +-----------------------+  |
|           |                         ^                            |              |
|           v                         |                            v              |
|  +--------------------------------------------+      +-----------------------+  |
|  |            iceberg-rest-server             | <--- |   load-test-runner    |  |
|  |    (REST ingest, indexes, MoR)             |      | (Python soak+oracle)  |  |
|  +--------------------------------------------+      +-----------------------+  |
|  Default `./run.sh`: nginx in front of one ingest process (`iceberg-rest-server`), |
|  one maintenance process (`iceberg-rest-maint`), and N query replicas. Writes stay |
|  on ingest; `POST /query` is load-balanced. Maintenance is not on the client path. |
|  Host port REST_PORT is nginx. `./run.sh --single` is one process for all of it.   |
|                                                                  |              |
|                                                                  v              |
|                                                      +-----------------------+  |
|                                                      | ./reports/load_test_* |  |
|                                                      |  (Host-Mounted Volume)|  |
|                                                      +-----------------------+  |
+---------------------------------------------------------------------------------+
```

---

## Key Features & Semantics

1. **Surrogate Key & Deduplication:**
   * Primary key: `surrogate_key = sha256(eic_code + interval_start + reading_type + value + status)`.
   * Secondary index: `idx_surrogate_key` on `surrogate_key` (8 buckets, `strategy=aligned`).
   * Exact retransmissions (same EIC, interval, type, value, **and** status) reuse that key and are suppressed by `MergeOnRead`.
   * The writer config enables windowed ingestion on this table (`ingest_buffer.enabled: true`, 1000 ms window, `on_duplicate: reject_request`). The runner retries only managed `409 conflict` and `429 buffer_full`. A lost response is not sent again.
   * A value change or a status flip (`ESTIMATED` ↔ `VALIDATED`) is a **new** surrogate key. MoR cannot find the previous row by the new key.
2. **Revisions & Deactivation with Secondary Covering Index:**
   * Business key: `interval_id = eic_code + "#" + interval_start + "#" + reading_type` (no value, no status).
   * Secondary covering index: `idx_interval_id` on `interval_id` with `INCLUDE (surrogate_key, value, status, active)` (8 buckets, `strategy=aligned`).
   * A successor (value and/or status) looks up `POST /query` by **`interval_id`**, never by the new surrogate key. The value is bumped until the surrogate is one this worker has not emitted: returning to an earlier value and status is the same primary key, and MoR would replace the inactive row. Then it emits:
     - Deactivation: previous `surrogate_key`, previous value/status, `active: false` (MoR updates that PK).
     - Successor: new `surrogate_key`, new value and/or status, `active: true`.
   * If the lookup misses (lagging replica, no covering index yet), the worker still deactivates the last surrogate key it wrote for that interval.
   * Both keys stay in Iceberg; exactly one `active=true` row per `interval_id`.
3. **Day-partitioned base table (format v3 for a new table):**
   * A new `meter_readings` is Iceberg format-version **3**, partitioned by `days(interval_start)` (`interval_start_day`). Init leaves a table that already has a v2 snapshot; format v3 is irreversible.
   * Aligned indexes copy that partition layout so compact/rewrite stay partition-scoped.
4. **Dynamic Random Batching:**
   * Ingestion batch sizes vary dynamically between **4,000 and 8,000** records per HTTP request.
5. **Post-Test Verification:**
   * Data files are rewritten during ingest by `iceberg-rest-maint` (`ICEBERG_ROLE=maintain`). The ingest process does not compact. `./run.sh --single` still compacts in the one REST process. The runner does not call Trino `EXECUTE optimize` (it races that loop and writes files with no page index).
   * Compares Trino SQL results against the accounting oracle to ensure zero data loss.
   * Cross-checks point lookups between the REST server secondary index and Trino SQL for bit-for-bit parity.
   * Exports an exhaustive Markdown test report to `./reports/load_test_report_<timestamp>.md`.

---

## Configuration

Table schema and index definitions: edit `load-test/config/loadtest.yaml`. Soak knobs can stay in
that file or be overridden by `load-test/loadtest.env` / the environment.

| YAML path | Env override | Default | Description |
|---|---|---|---|
| `table.*` / `indexes` | — | see YAML | Namespace, schema (new table is v3), `days(interval_start)` partition, aligned indexes |
| `soak.duration` | `LOAD_TEST_DURATION` | `3h` | Test run duration (`30s`, `15m`, `1h`, `3h`) |
| `soak.customers` | `SIMULATED_CUSTOMERS` | `1000000` | Size of the smart meter customer pool |
| `soak.concurrency` | `CONCURRENCY` | `8` | Concurrent async HTTP ingestion workers |
| `soak.min_batch_size` | `MIN_BATCH_SIZE` | `4000` | Minimum batch size per HTTP POST |
| `soak.max_batch_size` | `MAX_BATCH_SIZE` | `8000` | Maximum batch size per HTTP POST |
| `soak.duplicate_rate` | `DUPLICATE_RATE` | `0` | Exact duplicate re-transmissions |
| `soak.revision_rate` | `REVISION_RATE` | `0` | Value revisions / status updates |
| — | `REST_QUERY_REPLICAS` | `3` | Query replicas behind nginx (default `./run.sh`) |
| — | `MAINT_SERVER_URL` | unset | Set by the query-scale overlay to `http://iceberg-rest-maint:8080`. The runner adds that process's `/metrics` to the ingest scrape. |
| — | `DYNAMIC_INDEXES` | `0` | `1` skips covering indexes with `skip_if_dynamic: true` and turns on writer auto-index. MoR still creates PK `idx_surrogate_key` (never auto-created). Forces single REST. `./run.sh --dynamic-indexes` |

Copy `loadtest.env.example` to `loadtest.env` for tokens and duration. Schema/index changes go in YAML only.

---

## Running the Test

### Automated AI Watcher (Continuous Monitoring & Auto-Remediation)
A self-healing watcher script (`watch.sh`) attaches to and monitors the externally started test stack every 10 minutes using **Gemini CLI** (`gemini-3.8-flash`) and the custom **`loadtest-monitor` skill**:
```bash
cd load-test
./watch.sh
```
* **Passive Watcher (No Self-Start):** The watcher never runs `docker compose up` on its own. You start the test stack on the host (e.g. `./run.sh` or `docker compose up`), and `watch.sh` attaches to and monitors the running containers.
* **Host Docker Compose Stack:** Default `./run.sh` runs `seaweedfs`, `polaris`, `trino`, `iceberg-rest-server` (ingest), `iceberg-rest-maint` (compaction, index folding, snapshot expiry, orphan removal), `nginx`, `iceberg-rest-query` replicas, and `load-test-runner`. Use `./run.sh --single` for one REST process.
* **Multipass Remediation Sandbox:** If any failure occurs, the AI watcher executes all diagnostic builds, cargo checks, and code-fixing commands inside the **Multipass VM (`agent-sandbox`)** via `mp-env`, strictly adhering to repo guidelines by not compiling on the host. Once verified in the VM, the container is rebuilt/restarted on the host.
* **Every 10 minutes:** Gemini checks container states, memory usage, and throughput logs on the host. If any service fails, it automatically diagnoses and repairs the failure.
* **Upon completion:** Gemini validates all Trino SQL invariants, 15-minute contiguity, and index health.
* **Teardown:** If all assertions pass, Gemini reports the final summary and optionally cleans up the host containers.

### Full 3-Hour Run (Manual)
Default `./run.sh` splits roles: one ingest process, one maintenance process, nginx, and
`REST_QUERY_REPLICAS` (default 3) query replicas. Host `REST_PORT` (18088) is nginx.

```bash
cd load-test
./run.sh
```
or with Docker Compose directly:
```bash
cd load-test
docker compose --env-file loadtest.env \
  -f docker-compose.yml -f docker-compose.query-scale.yml \
  up --build --scale iceberg-rest-query=3
```

One ingest process keeps the windowed writer. Nginx sends `POST /write` and
index create/refresh to `iceberg-rest-server`, and load-balances `POST /query` across
`iceberg-rest-query`. Needs Docker Compose 2.24+ (`ports: !override`).
`iceberg-rest-server` is `ICEBERG_ROLE=ingest` (no compaction). `iceberg-rest-query` is
`ICEBERG_ROLE=query`. `iceberg-rest-maint` checks data health every 5 minutes and rewrites at
most 4 files with delete debt. It does not binpack the open day. Fat index buckets are folded
every 10 minutes with 2 upload slots, on a tick that does not also rewrite data. Snapshots
older than 2h expire every 30 minutes (newest 100 kept). Unreferenced files older than 2h are
removed on that same tick. The process uses one worker thread.
Auto-index is off unless `DYNAMIC_INDEXES=1`, which forces the single process.

### Dynamic indexes soak
Skips operator covering index `idx_interval_id` (`skip_if_dynamic: true` in YAML). The runner
still creates PK `idx_surrogate_key` because merge-on-read `index_required` never auto-creates
a primary-key index. The writer sets `ICEBERG_AUTO_INDEX=1` and query-scale is off so `/query`
history lands in the same process that ticks auto-index. After ingest the runner waits up to
600s for `auto_interval_id`.

```bash
cd load-test
LOAD_TEST_DURATION=15m ./run.sh --dynamic-indexes
# or DYNAMIC_INDEXES=1 ./run.sh --single
```

Single REST process (no nginx):

```bash
cd load-test
./run.sh --single
# or QUERY_SCALE=0 ./run.sh
```

### Quick Smoke Test (e.g. 1 minute)
To run a fast verification before launching a full 3-hour soak test:
```bash
cd load-test
LOAD_TEST_DURATION=1m SIMULATED_CUSTOMERS=10000 ./run.sh
```

### Postgres wire soak (independent)

`./run-pg.sh` starts a second compose project, `iceberg-pg-loadtest`. It does not start
`iceberg-rest-server`. SeaweedFS, Polaris, Trino, and the runner use different host ports
(`pg.env.example`), so this can run while the REST soak is up. Reports go to `reports-pg/`.

The runner speaks Postgres: `ALTER TABLE` sets `ext.write-mode` and `ext.primary-key`,
`CREATE INDEX` builds the YAML indexes, and each batch is one `INSERT` (one Iceberg snapshot).
Revisions use `SELECT ... WHERE interval_id IN (...)`. A side connection calls
`iceberg_compact_data`, `iceberg_compact_index`, and `iceberg_expire_snapshots`.
`iceberg-pg-server` has no `/metrics`. Verification is still Trino plus a read-login `SELECT`.

```bash
cd load-test
./run-pg.sh
# smoke:
LOAD_TEST_DURATION=1m SIMULATED_CUSTOMERS=10000 MIN_BATCH_SIZE=200 MAX_BATCH_SIZE=500 ./run-pg.sh
```

Teardown:

```bash
cd load-test
docker compose --env-file pg.env.example -f docker-compose.pg.yml down -v
```

`DYNAMIC_INDEXES` is refused here. Auto-index reads the HTTP query history, which this server does not have.

### Teardown
```bash
cd load-test
docker compose --env-file loadtest.env -f docker-compose.yml -f docker-compose.query-scale.yml down -v
```
Single-process run:

```bash
cd load-test
docker compose --env-file loadtest.env -f docker-compose.yml down -v
```

---

## Test Reports

Each soak writes a run directory on the host-mounted `./reports` volume:

```
reports/load_test_<timestamp>/
  method.md              how the soak was driven (endpoints, batching, verification)
  run.json               config (no tokens), start/end, verdict
  metrics.jsonl          one JSON object every 10s (client oracle + GET /metrics)
  metrics.csv            the same series for spreadsheets
  prometheus_final.txt   last raw Prometheus scrape
  report.md              full markdown report (also copied to load_test_report_<timestamp>.md)
```

The progress line prints client write p50/p95/p99 plus server stage averages (`prepare`, `lock_wait`, `mutate`, query) so lock wait vs compact vs mutate is visible while the soak runs. Histogram `interval_*` columns in the CSV are the mean of the last 10-second window, not the process lifetime.
