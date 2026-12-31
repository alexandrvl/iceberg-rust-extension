# Load-test results: C0–C6 indexes and Parquet sidecars

Measured 30–31 Dec 2026 on the Docker host. Times below are Europe/Tallinn (EET, UTC+2).

Stated requirement, unchanged: **30 minutes**, **1,000,000** smart-meter customers, **15-minute** intervals, real-time ingest **1,111.1 rows/s**. Closest measurable setup: identity pool of 1,000,000 customers, 8 write workers, 8 query clients, paced ingest at 1,111 rows/s. That is not 1,000,000 concurrent HTTP users.

Raw artifacts: `load-test/matrix-reports/matrix/` in the checkout.

## 1. Requirement vs what ran

| Item | Stated | What ran |
|---|---|---|
| Duration | 30 min write and 30 min query | 1,800 s write + 1,800 s query per config |
| Population | 1,000,000 customers | `SIMULATED_CUSTOMERS=1000000` identity pool |
| Interval | 15 min | generator slot = 900 s; 30 min ≈ 2 slots |
| Ingest rate | 1,111.1 rows/s | `TARGET_RATE_ROWS_PER_SEC=1111` |
| Concurrent users | 1,000,000 | **8** write workers / **8** query clients |
| Query rate | 1,111 lookups/s if every meter is read once per interval | closed-loop 8 clients; achieved 2–48 qps |
| Host | — | Docker host, 4 CPU, ~20–23 GiB RAM, 249 GiB free after the matrix |
| Sandbox | — | `agent-sandbox` stopped during the resume; matrix ran on the Docker host |

Every 30-minute write soak **PASSED** Trino invariants (zero data loss, 0 duplicate keys, 0 multi-active intervals, 0 interval gaps) and REST vs Trino parity on 200 keys. Every query soak had **0 failed queries** and parity pass.

No config reached 1,111.1 ingest rows/s. Achieved write rates were **1,080–1,093 rows/s** (about 0.97–0.98×). Fresh rows were **1.91–1.94 million** versus the 2.00 million paced target.

No config reached 1,111 query/s. Best query soak: **C5 at 48.08 qps**.

## 2. Crash, resume, and resource trim

The first matrix driver (terminal 519668, pid 554561) died with the Cursor/agent session. The host did **not** reboot (`uptime` boot 2026-12-30 12:22 EET). Disk stayed ~246 GiB free. Kernel `dmesg` OOM grep was empty. Containers had `RestartCount=0` and `OOMKilled=false`.

Evidence of the actual kill, from `journalctl` at **03:32:59–03:33:26 EET**:

- `systemd-oomd` killed `app-gnome-cursor-9711.scope` (8 processes) because user-slice memory pressure was **93.61% > 50%** for >20 s with reclaim.
- 18 s later it killed `app-cursor-9711.scope` (23 processes) at **93.87%** pressure.
- C2 write artifacts landed at **03:33:48 EET** (`run.json` verdict PASSED). The matrix log stopped during C2 post-write index revalidation. Layout and query for C2 never started.
- Docker stack stayed up ~7 hours on the C2 warehouse. Matrix process was gone. So this was a **host memory-pressure kill of the Cursor/agent cgroup**, not a harness assertion failure and not a stack crash. The driver died with the worker; Docker kept running.

C0 and C1 had already finished write + layout + query. C2 write had finished. C2 layout/query and C3–C6 had not started.

Resume changes in `load-test/run-matrix.sh`:

- Skip a config whose 30-minute write, layout, and query artifacts are complete.
- If write passed and the live table still matches that config, keep the warehouse and continue layout/query.
- Durable log, lock file, and `status.json`.
- Sidecar listing via the SeaweedFS filer HTTP API. A container `find /data` only sees volume `.dat` files, so C0/C1 `sidecars.txt` from the first pass are empty even though sidecars were off.
- Driver ran as user systemd unit `iceberg-load-matrix.service`, outside the Cursor scope.

C2 resume kept the live C2 table. Maintenance had been running for ~6 hours after the write, so the C2 layout dump is **post-compaction**, not immediately after ingest: 160 data files / 111 delete files versus ~310 / ~300 on configs dumped right after write.

Resource trim while C2 query was running (soak was not stopped):

- Before trim: load average ~20 on 4 CPUs; RAM 18/19 GiB used; swap full; `agent-sandbox` qemu RSS ~4.9 GiB at 83% CPU.
- Guest had no cargo/test process. Two host `multipass exec` sessions had been stuck 12–18 h. Stopped `agent-sandbox` (VM not deleted).
- Stopped crash-looping `lab-act-runner` (1,252 restarts, Gitea `10.114.66.211:443` unreachable). Left `lab-dns` (816 KiB) and the load-test stack.
- After trim: available RAM rose from ~1.4 GiB to ~6 GiB. C2 query continued and finished cleanly.

## 3. Hardware and stack

| Resource | Value |
|---|---|
| CPUs | 4 |
| RAM | ~20–23 GiB visible; 8 GiB swap |
| Disk | 503 GiB filesystem, ~249 GiB free after teardown |
| Compose | `load-test/docker-compose.yml` + `docker-compose.query-scale.yml` |
| Topology | nginx, ingest `iceberg-rest-server`, `iceberg-rest-maint`, 3 query replicas, Polaris, Trino, SeaweedFS |
| Format | Iceberg v3, MoR, PK `surrogate_key`, partition `days(interval_start)` |
| Ingest | buffer on, `window_ms=500`, `bucket_max_rows=50000`, `ring_depth=6` |
| Writer | ZSTD level 1, 1 MiB pages, 64 MiB / 100,000-row row groups, target file 128 MiB |
| Git | `d639952` on `main`, dirty tree with uncommitted sidecar crate code |

```text
load-test-runner --write/index--> nginx --> iceberg-rest-server (ingest)
                 --query-------> nginx --> iceberg-rest-query ×3
iceberg-rest-maint --> compact / expire / orphans
Polaris catalog + SeaweedFS S3
Trino oracle (verification only)
```

## 4. Configuration cards

Fixed: v3, MoR, day partition, ingest buffer, 8 write workers, 8 query clients, `revision_rate=0.01`, covering indexes use `bucket(8)` aligned.

| ID | Indexes | Sidecars | Role |
|---|---|---|---|
| C0 | PK + covering `idx_interval_id` | all off | stock baseline |
| C1 | PK only | all off | covering-index write cost; interval queries scan |
| C2 | stock | index-data + xray + statistics, 262144 | stock + default sidecars |
| C3 | PK only | index-data only, 262144 | sidecar lookup without covering index |
| C4 | stock | xray only | X-ray maps while Iceberg indexes answer keys |
| C5 | stock | all three, 65536 | smaller index-data blocks |
| C6 | stock | all three, 1048576 | larger index-data blocks |

## 5. Write results

All seven 30-minute writes passed. Failed writes = 0. Interval gaps = 0.

| Config | Rows tx | Fresh rows | rows/s | vs 1,111.1 | Write p50 ms | Write p95 ms | Write p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| C0 | 1,968,043 | 1,937,591 | 1,093.4 | 0.98× | 3,827 | 9,433 | 16,573 |
| C1 | 1,946,999 | 1,916,955 | 1,081.7 | 0.97× | 3,643 | 9,586 | 13,516 |
| C2 | 1,952,279 | 1,921,548 | 1,084.6 | 0.98× | 3,824 | 18,697 | 26,125 |
| C3 | 1,957,092 | 1,927,404 | 1,087.3 | 0.98× | 3,684 | 12,244 | 17,307 |
| C4 | 1,944,479 | 1,913,633 | 1,080.3 | 0.97× | 3,619 | 8,956 | 11,739 |
| C5 | 1,953,817 | 1,923,261 | 1,085.5 | 0.98× | 3,675 | 11,817 | 26,125 |
| C6 | 1,951,349 | 1,920,460 | 1,084.1 | 0.98× | 3,705 | 15,279 | 20,399 |

Paced ingest held near the target on every config. Sidecar-on configs paid write-tail latency: C2 p95 18.7 s and C6 p95 15.3 s versus C0 9.4 s and C4 9.0 s. Mutate stayed the server bottleneck (`lock_wait` ~0).

C1 (no covering index) did **not** write faster than C0 in this paced run; both were limiter-bound near 1,111 rows/s. The covering index showed up as query cost, not as a paced-write throughput gap.

## 6. Query results

Dedicated 30-minute soak after ingest stopped. 8 clients. Shapes rotate: `interval_1`, `interval_50`, `pk_1`, `cover_1`, `part_1`.

| Config | qps | vs 1,111 | OK | Fail | p50 ms | p95 ms | p99 ms | Parity |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| C0 | 47.90 | 0.043× | 86,224 | 0 | 125.3 | 386.4 | 486.7 | pass |
| C1 | 5.22 | 0.005× | 9,405 | 0 | 1,744.8 | 2,541.5 | 2,857.1 | pass |
| C2 | 28.89 | 0.026× | 52,016 | 0 | 166.9 | 770.2 | 1,202.5 | pass |
| C3 | 2.13 | 0.002× | 3,842 | 0 | 4,478.5 | 5,573.0 | 5,911.9 | pass |
| C4 | 43.96 | 0.040× | 79,144 | 0 | 125.8 | 466.4 | 597.2 | pass |
| C5 | 48.08 | 0.043× | 86,546 | 0 | 122.8 | 398.4 | 508.0 | pass |
| C6 | 42.05 | 0.038× | 75,705 | 0 | 131.9 | 467.7 | 812.6 | pass |

Per-shape p95 (ms) and `used_index` counts:

| Config | interval_1 | interval_50 | pk_1 | cover_1 | part_1 | interval path |
|---|---|---|---|---|---|---|
| C0 | 182 / all index | 481 / all index | 285 / all index | 183 / all index | 180 / all index | covering index |
| C1 | 2,491 / index 0 | 2,754 / index 0 | 241 / all index | 2,499 / index 0 | 2,513 / index 0 | scan |
| C2 | 356 / all index | 1,162 / all index | 442 / all index | 354 / all index | 354 / all index | covering index |
| C3 | 5,615 / used_index=all | 5,629 / all | 174 / all index | 5,612 / all | 5,621 / all | sidecar (`used_index` set) |
| C4 | 190 / all index | 590 / all index | 289 / all index | 191 / all index | 188 / all index | covering index |
| C5 | 184 / all index | 503 / all index | 263 / all index | 184 / all index | 184 / all index | covering index |
| C6 | 197 / all index | 798 / all index | 434 / all index | 197 / all index | 193 / all index | covering index |

```text
POST /query
  -> usable Iceberg index on column?
        yes -> index buckets -> pointers -> point read (X-ray may supply byte ranges)
        no  -> ext.sidecar.index-data?
                 yes -> probe sidecar blocks -> re-check keys -> point read
                 no  -> filtered scan
  -> live-file intersection + DV / position deletes
```

Findings:

- Covering `idx_interval_id` is the lookup path that keeps interval queries near 180–200 ms p95 (C0/C4/C5/C6).
- Without the covering index, C1 scan p95 is ~2.5 s and qps drops to 5.22.
- C3 sidecar index-data answered interval queries (`used_index` = all successes) and still lost to C1 scan: 2.13 qps, p95 ~5.6 s. On this host and table size, sidecar probe was slower than the covering-index path and slower than C1 scan.
- C5 (64 KiB blocks) was the best query soak, slightly above C0. C2 query is **not** comparable one-for-one: it ran on a table that maint had compacted for ~6 hours after the crash.
- X-ray alone (C4) did not beat C0 on this mix; PK p95 289 ms vs C0 285 ms.

## 7. Correctness

Write reports for C0–C6: Overall Verdict PASSED, 0 failed writes, 0 gaps, indexes synced, 200/200 REST vs Trino match.

Query reports: `fail=0`, `cross_validation.pass=true`, 200 keys, 0 mismatches, for every config.

## 8. Physical layouts

One day partition (`2026-12-05`) on every config. Data files stayed well under the 128 MiB target (median ~310–400 KiB). Codec ZSTD. Page size 1 MiB, row-group 64 MiB as configured.

```text
warehouse/.../meter_readings/
  data/interval_start_day=2026-12-05/*.parquet
  data/interval_start_day=2026-12-05/*.parquet.sidecar     # when flags on
  metadata/*.metadata.json, snap-*.avro, manifests
meter_readings__idx_surrogate_key/   bucket(8) + day
meter_readings__idx_interval_id/     bucket(8) + day, covering columns
```

| Config | Dump time (UTC) | Data files | Delete files | Snapshots | Manifests | Data bytes | Mean data file | Sidecar objects | PK index files | Covering index files |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| C0 | 2026-12-30 23:28:56 | 313 | 303 | 325 | 636 | 102,317,981 | 326,895 | 0 | 471 | 495 |
| C1 | 2026-12-31 00:30:24 | 314 | 304 | 326 | 631 | 101,178,002 | 322,223 | 0 | 470 | — |
| C2 | 2026-12-31 07:44:42 | 160 | 111 | 101 | 639 | 103,334,574 | 645,841 | 348 | 38 | 41 |
| C3 | 2026-12-31 08:46:31 | 309 | 299 | 321 | 626 | 101,897,901 | 329,767 | 324 | 454 | — |
| C4 | 2026-12-31 09:47:54 | 318 | 306 | 330 | 642 | 101,017,498 | 317,665 | 332 | 506 | 523 |
| C5 | 2026-12-31 10:49:11 | 303 | 294 | 315 | 614 | 101,661,281 | 335,516 | 319 | 413 | 432 |
| C6 | 2026-12-31 11:50:40 | 298 | 290 | 310 | 604 | 101,633,730 | 341,053 | 312 | 1,200 | 1,200 |

C2 layout is post-idle compaction (fewer, larger data files; compacted index tables). Other configs were dumped immediately after the write soak.

Sidecar object counts are warehouse `.sidecar` files, including leftovers from rewritten data files, so they can exceed live data-file counts.

C6 index tables had 1,200 data files each versus ~400–500 on C0/C4/C5. That matches the higher C6 query p99 (813 ms) and lower qps (42.05).

## 9. Bottlenecks

- **Write:** paced client waits on mutate. Sidecar builds that rescan new Parquet files raise write p95/p99 (C2, C5, C6) without raising achieved rows/s, because the pacer is the ceiling.
- **Query without covering index:** C1 scan ~2.5 s p95; C3 sidecar ~5.6 s p95.
- **Query with covering index:** ~48 qps at 8 clients on this 4-CPU host. CPU, not the 1,111 qps target, is the limit.
- **C2 query** mixed sidecar flags with a compacted layout after a 6-hour idle maint window.
- **Host memory:** ingest RSS ~5.1 GiB plus sandbox qemu ~4.9 GiB filled RAM and swap and triggered systemd-oomd against Cursor. After the VM stop, the remaining matrix ran without another oomd kill.

## 10. Unmet requirements

1. **1,000,000 concurrent users** did not run. Hardware, `somaxconn`, nginx connections, and REST workers cannot host that. Measured concurrency is 8.
2. **1,111.1 ingest rows/s** was not held. Achieved 1,080–1,093 rows/s. Fresh rows short of 2,000,000.
3. **1,111 query/s** was not held. Best 48.08 qps (C5).
4. **C2 query/layout immediately after write** did not happen. Crash at 03:33 EET; layout dumped at 09:44 EET after maint compaction.
5. **HTTP sidecar counters** are still absent (`sidecar_files` is not in the query response). Sidecar use is inferred from layout listings and `used_index`.
6. **Per-container `docker stats` every 10–30 s** was not recorded as a time series. Snapshots were taken during diagnosis and trim.
7. **Closed-loop capacity soak** (pacing off) was optional in the plan and was not run.
8. **24-client query pass** was optional and was not run.

## 11. Config status

| Config | Write 30 min | Layout | Query 30 min | Notes |
|---|---|---|---|---|
| C0 | PASSED | yes, immediate | PASSED 47.90 qps | first pass, kept |
| C1 | PASSED | yes, immediate | PASSED 5.22 qps | first pass, kept |
| C2 | PASSED | yes, delayed/compacted | PASSED 28.89 qps | write kept; layout+query after resume |
| C3 | PASSED | yes | PASSED 2.13 qps | resume |
| C4 | PASSED | yes | PASSED 43.96 qps | resume |
| C5 | PASSED | yes | PASSED 48.08 qps | resume |
| C6 | PASSED | yes | PASSED 42.05 qps | resume |

Matrix finished at **14:21 EET** on 31 Dec 2026. Stack torn down with `compose down -v`. Reports remain under `load-test/matrix-reports/matrix/`.
