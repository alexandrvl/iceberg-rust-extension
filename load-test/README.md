# 1M Smart Meter Black-Box Ingestion Load Test

This is a self-contained, black-box end-to-end load test simulating **1,000,000 electricity customers** whose smart meters measure consumption every 15 minutes. Readings are ingested into an Apache Iceberg table using `iceberg-rest-server`, maintaining secondary covering indexes, testing Merge-on-Read deduplication and revisions, optimizing the table via Trino, and verifying 100% data integrity with dual-engine validation.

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
|           |                |   (Trino 484)    |      | (Creates Table & Idx) |  |
|           |                +------------------+      +-----------------------+  |
|           |                         ^                            |              |
|           v                         |                            v              |
|  +--------------------------------------------+      +-----------------------+  |
|  |            iceberg-rest-server             | <--- |   load-test-runner    |  |
|  |    (REST Ingestion & Secondary Indexes)    |      | (Simulator & Oracle)  |  |
|  +--------------------------------------------+      +-----------------------+  |
|                                                                  |              |
|                                                                  v              |
|                                                      +-----------------------+  |
|                                                      |   ./reports/*.md      |  |
|                                                      |  (Host-Mounted Volume)|  |
|                                                      +-----------------------+  |
+---------------------------------------------------------------------------------+
```

---

## Key Features & Semantics

1. **Surrogate Key & Deduplication:**
   * Primary key: `surrogate_key = sha256(eic_code + interval_start + reading_type + value)`.
   * Secondary index: `idx_surrogate_key` on `surrogate_key` (64 buckets).
   * Identical interval retransmissions (same EIC, interval, type, value) have the exact same surrogate key and are 100% suppressed by `MergeOnRead` position deletes.
2. **Revisions & Deactivation with Secondary Covering Index:**
   * Business key: `interval_id = eic_code + "#" + interval_start + "#" + reading_type`.
   * Secondary covering index: `idx_interval_id` on `interval_id` with `INCLUDE (surrogate_key, value, status, active)`.
   * When a provider sends a revised value (e.g., status changing from `ESTIMATED` to `VALIDATED`), it often arrives in a *different batch*. The runner queries `POST /v1/tables/.../query` by `interval_id` to lookup the previous value directly from the index, then emits:
     - Deactivation record: old `surrogate_key`, `active: false`.
     - Revised record: new `surrogate_key`, new `value`, `status: VALIDATED`, `active: true`.
   * Both records stay in Iceberg history, while maintaining exactly one active record per interval.
3. **Dynamic Random Batching:**
   * Ingestion batch sizes vary dynamically between **1 and 5,000 records** per HTTP request.
4. **Post-Test Trino Compaction & Verification:**
   * Runs `ALTER TABLE iceberg.metering.meter_readings EXECUTE optimize` in Trino 484 to rewrite data files and purge position deletes.
   * Compares Trino SQL results against the accounting oracle to ensure zero data loss.
   * Cross-checks point lookups between the REST server secondary index and Trino SQL for bit-for-bit parity.
   * Exports an exhaustive Markdown test report to `./reports/load_test_report_<timestamp>.md`.

---

## Configuration (`loadtest.env`)

Edit `load-test/loadtest.env` (or override via environment variables):

| Variable | Default | Description |
|---|---|---|
| `LOAD_TEST_DURATION` | `3h` | Test run duration (e.g. `30s`, `15m`, `1h`, `3h`) |
| `SIMULATED_CUSTOMERS` | `1000000` | Size of the smart meter customer pool |
| `CONCURRENCY` | `8` | Concurrent async HTTP ingestion workers |
| `MIN_BATCH_SIZE` | `1` | Minimum batch size per HTTP POST request |
| `MAX_BATCH_SIZE` | `5000` | Maximum batch size per HTTP POST request |
| `DUPLICATE_RATE` | `0.05` | Frequency of exact duplicate re-transmissions (5%) |
| `REVISION_RATE` | `0.03` | Frequency of value revisions / status updates (3%) |

---

## Running the Test

### Automated AI Watcher (Continuous Monitoring & Auto-Remediation)
A self-healing watcher script (`watch.sh`) attaches to and monitors the externally started test stack every 10 minutes using **Gemini CLI** (`gemini-3.8-flash`) and the custom **`loadtest-monitor` skill**:
```bash
cd load-test
./watch.sh
```
* **Passive Watcher (No Self-Start):** The watcher never runs `docker compose up` on its own. You start the test stack on the host (e.g. `./run.sh` or `docker compose up`), and `watch.sh` attaches to and monitors the running containers.
* **Host Docker Compose Stack:** Docker Compose services (`seaweedfs`, `polaris`, `trino`, `iceberg-rest-server`, `load-test-runner`) run on the host machine.
* **Multipass Remediation Sandbox:** If any failure occurs, the AI watcher executes all diagnostic builds, cargo checks, and code-fixing commands inside the **Multipass VM (`agent-sandbox`)** via `mp-env`, strictly adhering to repo guidelines by not compiling on the host. Once verified in the VM, the container is rebuilt/restarted on the host.
* **Every 10 minutes:** Gemini checks container states, memory usage, and throughput logs on the host. If any service fails, it automatically diagnoses and repairs the failure.
* **Upon completion:** Gemini validates all Trino SQL invariants, 15-minute contiguity, and index health.
* **Teardown:** If all assertions pass, Gemini reports the final summary and optionally cleans up the host containers.

### Full 3-Hour Run (Manual)
```bash
cd load-test
./run.sh
```
or with Docker Compose directly:
```bash
cd load-test
docker compose --env-file loadtest.env up --build
```

### Quick Smoke Test (e.g. 1 minute)
To run a fast verification before launching a full 3-hour soak test:
```bash
cd load-test
LOAD_TEST_DURATION=1m SIMULATED_CUSTOMERS=10000 ./run.sh
```

### Teardown
To shut down the stack and remove data volumes:
```bash
cd load-test
docker compose down -v
```

---

## Test Reports

Test reports are written to `./reports/load_test_report_<timestamp>.md` upon test completion and can be inspected directly on your host machine.
