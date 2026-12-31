# Load-test results: C0–C6 indexes and Parquet sidecars

Measured 30–31 Dec 2026 on the Docker host (Europe/Tallinn, EET). Raw artifacts: `load-test/matrix-reports/matrix/`.

**Use the covering Iceberg index. Leave sidecar flags off.** C0 (covering `idx_interval_id`, sidecars off) query soak: **47.90 qps**, p95 **386.4 ms**. C1 scan without that index: **5.22 qps**, p95 **2,541.5 ms**. C3 sidecar index-data without the covering index: **2.13 qps**, p95 **5,573.0 ms**. Best query soak was C5 at **48.08 qps**, with sidecars on and 64 KiB blocks. That is not a reason to enable sidecars by default: C2 write p95 rose from C0 **9,433 ms** to **18,697 ms**.

All seven 30-minute writes **PASSED** (0 failed writes, 0 gaps, 200/200 REST vs Trino). All query soaks had **0 failed queries** and parity pass.

## What ran

30 min write + 30 min query per config. Identity pool of 1,000,000 customers, paced ingest `TARGET_RATE_ROWS_PER_SEC=1111`, 8 write workers, 8 query clients. That is not 1,000,000 concurrent HTTP users.

Host: 4 CPU, ~20–23 GiB RAM. Stack: nginx, ingest, maint, 3 query replicas, Polaris, Trino, SeaweedFS. Iceberg v3, merge-on-read, day partition, covering indexes `bucket(8)` aligned. `revision_rate=0.01`.

| ID | Indexes | Sidecars | Role |
|---|---|---|---|
| C0 | PK + covering `idx_interval_id` | off | stock baseline |
| C1 | PK only | off | interval queries scan |
| C2 | stock | all three, 262144 | default sidecars |
| C3 | PK only | index-data, 262144 | sidecar lookup, no covering index |
| C4 | stock | xray only | X-ray with covering indexes |
| C5 | stock | all three, 65536 | smaller index-data blocks |
| C6 | stock | all three, 1048576 | larger index-data blocks |

## Write

Paced ingest stayed limiter-bound. Achieved **1,080–1,093 rows/s** (target 1,111.1). Fresh rows **1.91–1.94 million**. Covering index did not change paced write throughput (C0 1,093.4 vs C1 1,081.7 rows/s). Sidecars raised write-tail latency.

| Config | rows/s | Write p50 ms | Write p95 ms | Write p99 ms |
|---|---:|---:|---:|---:|
| C0 | 1,093.4 | 3,827 | 9,433 | 16,573 |
| C1 | 1,081.7 | 3,643 | 9,586 | 13,516 |
| C2 | 1,084.6 | 3,824 | 18,697 | 26,125 |
| C3 | 1,087.3 | 3,684 | 12,244 | 17,307 |
| C4 | 1,080.3 | 3,619 | 8,956 | 11,739 |
| C5 | 1,085.5 | 3,675 | 11,817 | 26,125 |
| C6 | 1,084.1 | 3,705 | 15,279 | 20,399 |

## Query

30-minute soak after ingest stopped. 8 clients. Shapes: `interval_1`, `interval_50`, `pk_1`, `cover_1`, `part_1`. Target 1,111 qps was not reached. Limit on this host was CPU, about 48 qps at 8 clients.

| Config | qps | p50 ms | p95 ms | p99 ms | interval_1 p95 ms | Path |
|---|---:|---:|---:|---:|---:|---|
| C0 | 47.90 | 125.3 | 386.4 | 486.7 | 182 | covering index |
| C1 | 5.22 | 1,744.8 | 2,541.5 | 2,857.1 | 2,491 | scan |
| C2 | 28.89 | 166.9 | 770.2 | 1,202.5 | 356 | covering index; compacted layout |
| C3 | 2.13 | 4,478.5 | 5,573.0 | 5,911.9 | 5,615 | sidecar |
| C4 | 43.96 | 125.8 | 466.4 | 597.2 | 190 | covering index |
| C5 | 48.08 | 122.8 | 398.4 | 508.0 | 184 | covering index |
| C6 | 42.05 | 131.9 | 467.7 | 812.6 | 197 | covering index |

C4 X-ray alone did not beat C0 (PK p95 289 ms vs 285 ms). C6 index tables had 1,200 data files each versus ~400–500 on C0/C4/C5, matching C6 p99 812.6 ms.

**C2 query is not comparable one-for-one.** The first driver died at 03:33 EET when `systemd-oomd` killed the Cursor cgroup under host memory pressure. C2 write had already passed. Resume kept the live table; layout was dumped ~6 hours later after maintenance compaction (160 data files / 111 delete files vs ~310 / ~300 on dumps taken immediately after write).

## Layout after write

One day partition. Data files well under the 128 MiB target. Other configs dumped immediately after write.

| Config | Data files | Delete files | Sidecar objects | PK index files | Covering index files |
|---|---:|---:|---:|---:|---:|
| C0 | 313 | 303 | 0 | 471 | 495 |
| C1 | 314 | 304 | 0 | 470 | — |
| C2 | 160 | 111 | 348 | 38 | 41 |
| C3 | 309 | 299 | 324 | 454 | — |
| C4 | 318 | 306 | 332 | 506 | 523 |
| C5 | 303 | 294 | 319 | 413 | 432 |
| C6 | 298 | 290 | 312 | 1,200 | 1,200 |

Sidecar object counts include leftovers from rewritten data files, so they can exceed live data-file counts.

## Not measured

- 1,000,000 concurrent users (ran 8 write / 8 query clients).
- 1,111.1 ingest rows/s (achieved 1,080–1,093).
- 1,111 query/s (best 48.08).
- C2 layout immediately after write.
- Query-response sidecar counters (`sidecar_files` is absent; sidecar use is inferred from layout and `used_index`).
- Closed-loop capacity soak and 24-client query pass (optional, not run).

Do not run `agent-sandbox` (~4.9 GiB qemu RSS) beside this stack on the same host. After that VM was stopped, the remaining matrix finished without another oomd kill. Matrix finished 14:21 EET on 31 Dec 2026.
