# Load-test results: covering indexes and Parquet sidecars

**Use the covering Iceberg index for interval lookups. Leave sidecar flags off.**

A covering index is a secondary Iceberg table. It stores the lookup key together with the extra columns a query needs, so a matching lookup can answer from the index without reading every base-table row. A sidecar is optional metadata written next to each Parquet data file. A block candidate is one slice of that data file: the sidecar stores the slice’s first and last row, its minimum and maximum key, and a bloom filter. A lookup that uses sidecars skips slices that cannot contain the key, then scans the remaining slices and re-checks each row. A query soak is a timed run of repeated queries after ingest has stopped.

On the 30–31 Dec 2026 Docker-host run, the covering-index query soak reached **47.90 queries per second**, with p95 latency **386.4 ms**. Scanning without that covering index reached **5.22 qps**, p95 **2,541.5 ms**. Using sidecar index-data without the covering index reached **2.13 qps**, p95 **5,573.0 ms**. Turning sidecars on together with the covering index reached **48.08 qps** at 64 KiB blocks, p95 **398.4 ms**. That 0.18 qps gap versus the covering-index baseline is noise, and the sidecar-on p95 was worse. Sidecars also raised write-tail latency: write p95 rose from **9,433 ms** to **18,697 ms** when all three sidecar flags were on at the default 256 KiB block size.

These numbers come from the earlier sidecar index-data format, which stored a list of matching row positions for each key. The current format stores only block candidates. The 30-minute matrix has not been rerun since that format change.

Measured 30–31 Dec 2026 on the Docker host (Europe/Tallinn, EET). Raw artifacts: `load-test/matrix-reports/matrix/`.

All seven 30-minute writes **PASSED** (0 failed writes, 0 gaps, 200/200 REST vs Trino). All query soaks had **0 failed queries** and parity pass.

## What ran

Each configuration ran a 30-minute paced write, then a 30-minute query soak. The identity pool was 1,000,000 customers. Ingest was paced at `TARGET_RATE_ROWS_PER_SEC=1111`, with 8 write workers and 8 query clients. That is not 1,000,000 concurrent HTTP users.

Host: 4 CPU, about 20–23 GiB RAM. Stack: nginx, ingest, maint, 3 query replicas, Polaris, Trino, SeaweedFS. Iceberg v3, merge-on-read, day partition, covering indexes `bucket(8)` aligned. `revision_rate=0.01`.

| ID | Indexes | Sidecars | Role |
|---|---|---|---|
| C0 | Primary key plus covering `idx_interval_id` | off | stock baseline |
| C1 | Primary key only | off | interval queries scan |
| C2 | Same as C0 | all three flags, 262144-byte blocks | default sidecars with the covering index |
| C3 | Primary key only | index-data, 262144-byte blocks | sidecar lookup, no covering index |
| C4 | Same as C0 | X-ray only | X-ray maps with covering indexes |
| C5 | Same as C0 | all three flags, 65536-byte blocks | smaller index-data blocks |
| C6 | Same as C0 | all three flags, 1048576-byte blocks | larger index-data blocks |

Sidecar flags are `ext.sidecar.index-data`, `ext.sidecar.xray`, and `ext.sidecar.statistics`. Index-data is the per-file block min/max/bloom metadata. X-ray maps record Parquet page byte ranges. Statistics are mergeable per-column sketches.

## Write

Paced ingest stayed limiter-bound. Achieved **1,080–1,093 rows/s** (target 1,111.1). Fresh rows **1.91–1.94 million**. The covering index did not change paced write throughput (C0 1,093.4 vs C1 1,081.7 rows/s). Sidecars raised write-tail latency.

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

The query soak ran for 30 minutes after ingest stopped, with 8 clients. Query shapes were `interval_1`, `interval_50`, `pk_1`, `cover_1`, and `part_1`. The target of 1,111 qps was not reached. The limit on this host was CPU, about 48 qps at 8 clients.

| Config | qps | p50 ms | p95 ms | p99 ms | interval_1 p95 ms | Path |
|---|---:|---:|---:|---:|---:|---|
| C0 | 47.90 | 125.3 | 386.4 | 486.7 | 182 | covering index |
| C1 | 5.22 | 1,744.8 | 2,541.5 | 2,857.1 | 2,491 | scan |
| C2 | 28.89 | 166.9 | 770.2 | 1,202.5 | 356 | covering index; compacted layout |
| C3 | 2.13 | 4,478.5 | 5,573.0 | 5,911.9 | 5,615 | sidecar |
| C4 | 43.96 | 125.8 | 466.4 | 597.2 | 190 | covering index |
| C5 | 48.08 | 122.8 | 398.4 | 508.0 | 184 | covering index |
| C6 | 42.05 | 131.9 | 467.7 | 812.6 | 197 | covering index |

C4, with X-ray maps alone, did not beat C0 (primary-key p95 289 ms vs 285 ms). C6 index tables had 1,200 data files each versus about 400–500 on C0/C4/C5, matching C6 p99 812.6 ms.

**C2 query is not comparable one-for-one.** The C2 write passed. Layout was dumped about 6 hours later, after maintenance compaction (160 data files / 111 delete files vs about 310 / 300 on dumps taken immediately after write).

## Layout after write

One day partition. Data files were well under the 128 MiB target. Other configs dumped immediately after write.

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
- Query-response sidecar counters on this matrix (`sidecar_files` was absent then; sidecar use was inferred from layout and `used_index`). Later query responses include `sidecar_files`, `sidecar_scan_files`, and `xray_files`, and sidecar lookups leave `used_index` false.
- Query soak keys sampled with `ORDER BY random()` rather than the first 2000 Trino rows. `data_scan=0` is not treated as proof that a scan did not run.
- Closed-loop capacity soak and 24-client query pass (optional, not run).
- The current block-candidate sidecar format. This matrix used the earlier format that stored matching row positions.

Matrix finished 14:21 EET on 31 Dec 2026.
