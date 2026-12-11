---
name: loadtest-monitor
description: Monitor, diagnose, auto-repair, and validate the black-box smart meter load test stack (SeaweedFS, Polaris, Trino, iceberg-rest-server, and load-test-runner). Use when checking load test progress, diagnosing errors, fixing failures, validating final test reports, or tearing down the test environment.
---

# Loadtest Monitor

Automated procedure for monitoring, error diagnosis, remediation, and report validation for the smart meter Iceberg load test.

## Environment Architecture

1. **Docker Compose Stack (Host Machine):**
   - The test containers (`seaweedfs`, `polaris`, `trino`, `iceberg-rest-server`, and `load-test-runner`) run directly on the **host**.
   - Default `./run.sh` uses the query-scale overlay (`-f load-test/docker-compose.query-scale.yml`): `nginx`, `iceberg-rest-query` (N replicas), and `iceberg-rest-maint`. Writes stay on `iceberg-rest-server` (`ICEBERG_ROLE=ingest`); lookups go through nginx; compaction, index folding, snapshot expiry, and orphan removal run on `iceberg-rest-maint`. Use both compose files for `ps` / `logs` / `up` / `down` unless the run was `./run.sh --single`.
   - Container inspection (`docker compose ps`, `docker compose logs`, `docker stats`) and container lifecycle actions (`docker compose up`, `docker compose restart`, `docker compose down`) run on the **host**.

2. **Remediation & Issue Fixing Sandbox (Multipass VM):**
   - **MANDATE:** NEVER execute build, cargo, compilation, or test commands directly on the host machine.
   - All code fixes, cargo checks, clippy runs, formatting, unit tests, and diagnostic scripts MUST execute inside the **Multipass VM (`agent-sandbox`)** via:
     ```sh
     mp-env -c "cd ~/iceberg-rust-extension && <cmd>"
     ```
   - Always set `CARGO_TARGET_DIR=~/target/iceberg-index-ext` inside the VM for fast VM-local compilation.
   - Once a fix is verified in the VM, restart or rebuild the affected container on the host:
     ```sh
     docker compose -f load-test/docker-compose.yml up -d --build <service-name>
     ```

---

## Workflow Decision Tree

1. **Is the stack running?**
   - Check container status on host:
     ```sh
     docker compose -f load-test/docker-compose.yml ps
     ```
   - If `load-test-runner` is active (`running`) -> **Execute Routine Health & Progress Check**.
   - If `load-test-runner` has exited (`exited`) -> **Execute Final Validation & Teardown**.
   - If services are initializing (`created` / `starting`) -> Wait and recheck.
   - If all containers are stopped/missing -> Report status.

---

## 1. Routine Health & Progress Check (Every 10 Minutes)

### Step 1.1: Container Status & Health (Host)
```sh
docker compose -f load-test/docker-compose.yml ps
```
- Ensure `seaweedfs`, `polaris`, `trino`, and `iceberg-rest-server` are healthy.
- If nginx is present, it must be healthy too. `iceberg-rest-query` replicas and `iceberg-rest-maint` must be healthy. Writes must not be load-balanced onto query replicas or the maintenance process.
- If any service exited (e.g. exit 137 OOM or crash), check host container logs immediately:
  ```sh
  docker compose -f load-test/docker-compose.yml logs --tail 100 <service-name>
  ```

### Step 1.2: Resource Consumption (Host)
```sh
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"
```
- Verify memory limits: Polaris should stay under 2GB, Trino under 3GB, REST server under 4GB.

### Step 1.3: Ingestion Progress & Latency (Host)
```sh
docker compose -f load-test/docker-compose.yml logs --tail 40 load-test-runner
```
- Verify:
  - Throughput (rows/s, req/s).
  - Error counts (must be 0, or a transient managed `conflict` / `buffer_full` handled by backoff). `duplicate_key` is terminal and is not replayed.
  - Latencies (p50, p95).

---

## 2. Issue Diagnosis & Auto-Remediation

When a failure occurs, separate inspection (host) from remediation (Multipass VM):

| Symptom | Root Cause | Automated Remediation |
|---|---|---|
| **Exit code 137 (OOM)** | Memory starvation from JVM or unconstrained buffer | Adjust `JAVA_OPTS: "-Xmx2g"` in Polaris or `JAVA_TOOL_OPTIONS: "-Xmx3g"` in Trino. Restart container on host: `docker compose -f load-test/docker-compose.yml restart <service>`. |
| **Connection Refused / Service Crash** | Container died | Inspect logs (`docker compose -f load-test/docker-compose.yml logs --tail 100 <service>`). Restart container on host. |
| **Rust Code Bug / Panic** | Logic bug in `iceberg-rest-server` | **Fix in Multipass:**<br>1. Apply code fix.<br>2. Run `mp-env -c "cd ~/iceberg-rust-extension && CARGO_TARGET_DIR=~/target/iceberg-index-ext cargo check --all-features"` in the VM.<br>3. Run `mp-env -c "cd ~/iceberg-rust-extension && CARGO_TARGET_DIR=~/target/iceberg-index-ext cargo test --all-features"` in the VM.<br>4. Rebuild on host: `docker compose -f load-test/docker-compose.yml up -d --build iceberg-rest-server`. |
| **Python soak / init failure** | Bug in `load-test/runner` (catalog init, index create, ingest) | Fix the Python files. Rebuild on host: `docker compose -f load-test/docker-compose.yml up -d --build init-table load-test-runner`. Schema/index changes are `load-test/config/loadtest.yaml` (no image rebuild if the file is bind-mounted). |
| **Catalog 409 Conflict storm** | Too many concurrent workers committing simultaneously | Check `CONCURRENCY` in `loadtest.env`; maintain at 4 workers with exponential backoff. Restart runner on host. |
| **Interval gaps detected** | Inconsistent reading type or non-contiguous interval emission | Verify `r_type = READING_TYPES[cid % len(READING_TYPES)]` in `generator.py`. |
| **Duplicate Surrogate Keys** | Multiple workers emitting same customer simultaneously | Ensure customer pool is strictly sharded across workers (`cust_start` to `cust_end`). |

---

## 3. Final Validation & Teardown

When `load-test-runner` exits:

### Step 3.1: Locate the Latest Report (Host)
```sh
LATEST_REPORT=$(ls -t load-test/reports/load_test_report_*.md 2>/dev/null | head -n 1)
cat "$LATEST_REPORT"
```

### Step 3.2: Verify Invariants
Check that the report contains:
1. `Overall Verdict: PASSED`
2. `Zero Data Loss (Total Rows): ✅ PASS`
3. `Active Readings Count: ✅ PASS`
4. `Inactive Historical Readings: ✅ PASS`
5. `Duplicate Surrogate Keys: ✅ PASS` (`0` actual)
6. `Multiple Active per Interval: ✅ PASS` (`0` actual)
7. `Zero 15-Minute Interval Gaps: ✅ PASS` (`0` actual)
8. `Secondary Index Health: ✅ ALL INDEXES SYNCED & HEALTHY`
9. `Cross-Engine Verification Parity: ✅ 100% BIT-FOR-BIT MATCH`

### Step 3.3: Teardown (Host)
If all checks are **PASSED**:
```sh
echo "All validation assertions PASSED. Tearing down test environment on host..."
docker compose -f load-test/docker-compose.yml down -v
echo "Environment cleaned up successfully. Report preserved at $LATEST_REPORT"
```
If any check is **FAILED**:
- Do **NOT** remove the volumes yet.
- Diagnose failure from Trino tables (`SELECT * FROM iceberg.metering.meter_readings ...`).
- If code fixes are required, build/test them in the Multipass VM via `mp-env -c '<command>'`.
- Apply the fix and notify the user.
