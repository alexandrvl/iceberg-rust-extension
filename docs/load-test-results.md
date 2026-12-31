# Load-test results: covering indexes and Parquet sidecars

**Use the covering Iceberg index for interval lookups. Leave sidecar flags off.**

A covering index is a secondary Iceberg table. It stores the lookup key together with the extra columns a query needs, so a matching lookup can answer from the index without reading every base-table row. A sidecar is optional metadata written next to each Parquet data file. A block candidate is one slice of that data file: the sidecar stores the slice’s first and last row, its minimum and maximum key, and a bloom filter. A lookup that uses sidecars skips slices that cannot contain the key, then scans the remaining slices and re-checks each row. A query soak is a timed run of repeated queries after ingest has stopped.

On the 31 Dec 2026 Docker-host rerun, the covering-index query soak reached **28.99 queries per second**, with p95 latency **871.2 ms**. Scanning without that covering index reached **4.05 qps**, p95 **3,728.1 ms**. Using sidecar index-data without the covering index reached **6.01 qps**, p95 **3,128.9 ms**. Turning sidecars on together with the covering index reached **29.91 qps** at the default 256 KiB blocks, p95 **830.7 ms**, and **29.53 qps** at 64 KiB blocks, p95 **845.2 ms**. Those sidecar-on gaps versus the covering-index baseline are small, and sidecar index-data is still far slower than the covering index. Write p95 with all three sidecar flags on at the default 256 KiB block size was **10,448 ms**, close to the covering-index baseline **10,851 ms**.

This rerun used the current block-candidate sidecar format. The earlier 30–31 Dec matrix used a sidecar format that stored a list of matching row positions for each key. Query soak keys on this rerun were sampled with `ORDER BY random()`. Layout was dumped immediately after every write, including C2.

Measured 31 Dec 2026 on the Docker host (Europe/Tallinn, EET). Raw artifacts: `load-test/matrix-reports/matrix/`. The earlier matrix is archived under `load-test/matrix-reports/matrix-row-positions-2026-12-31/`.

All seven 30-minute writes **PASSED** (0 failed writes, 0 gaps, 200/200 REST vs Trino). All query soaks had **0 failed queries** and parity pass.

## What ran

Each configuration ran a 30-minute paced write, then a 30-minute query soak. The identity pool was 1,000,000 customers. Ingest was paced at `TARGET_RATE_ROWS_PER_SEC=1111`, with 8 write workers and 8 query clients. That is not 1,000,000 concurrent HTTP users.

Host: 4 CPU, about 22 GiB RAM. Stack: nginx, ingest, maint, 3 query replicas, Polaris, Trino, SeaweedFS. Iceberg v3, merge-on-read, day partition, covering indexes `bucket(8)` aligned. `revision_rate=0.01`.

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

Paced ingest stayed limiter-bound. Achieved **1,074–1,089 rows/s** (target 1,111.1). Fresh rows **1.90–1.93 million**. The covering index did not change paced write throughput (C0 1,084.5 vs C1 1,083.7 rows/s).

| Config | rows/s | Write p50 ms | Write p95 ms | Write p99 ms |
|---|---:|---:|---:|---:|
| C0 | 1,084.5 | 3,686 | 10,851 | 19,494 |
| C1 | 1,083.7 | 3,642 | 9,558 | 13,986 |
| C2 | 1,076.9 | 3,766 | 10,448 | 20,529 |
| C3 | 1,089.0 | 3,732 | 8,085 | 10,200 |
| C4 | 1,086.5 | 3,768 | 17,089 | 20,512 |
| C5 | 1,080.0 | 3,787 | 11,365 | 26,421 |
| C6 | 1,074.2 | 4,121 | 11,498 | 18,792 |

## Query

The query soak ran for 30 minutes after ingest stopped, with 8 clients. Query shapes were `interval_1`, `interval_50`, `pk_1`, `cover_1`, and `part_1`. Sample keys came from `ORDER BY random()`. The target of 1,111 qps was not reached. The covering-index soaks stayed near 28–30 qps at 8 clients.

| Config | qps | p50 ms | p95 ms | p99 ms | interval_1 p95 ms | Path |
|---|---:|---:|---:|---:|---:|---|
| C0 | 28.99 | 154.9 | 871.2 | 1,212.4 | 236 | covering index |
| C1 | 4.05 | 2,122.0 | 3,728.1 | 4,269.7 | 3,061 | scan |
| C2 | 29.91 | 154.7 | 830.7 | 1,131.5 | 239 | covering index |
| C3 | 6.01 | 1,189.6 | 3,128.9 | 3,636.6 | 1,872 | sidecar |
| C4 | 28.40 | 158.8 | 843.0 | 1,429.6 | 238 | covering index |
| C5 | 29.53 | 155.1 | 845.2 | 1,169.5 | 235 | covering index |
| C6 | 27.51 | 158.3 | 962.0 | 1,215.4 | 238 | covering index |

C0, C2, C4, C5, and C6 interval lookups set `used_index` on every success. C1 and C3 interval lookups left `used_index` false. C3 sidecar lookups still reported `data_scan` on every interval success. `data_scan=0` is not treated as proof that a scan did not run.

C4, with X-ray maps alone, did not beat C0 (primary-key p95 497 ms vs 363 ms). C4 index tables had 1,159 data files each versus about 440–500 on C0/C5/C6, matching C4 p99 1,429.6 ms.

## Layout after write

One day partition. Data files were well under the 128 MiB target. Every config dumped layout immediately after write.

| Config | Data files | Delete files | Sidecar objects | PK index files | Covering index files |
|---|---:|---:|---:|---:|---:|
| C0 | 314 | 308 | 0 | 481 | 501 |
| C1 | 315 | 305 | 0 | 495 | — |
| C2 | 315 | 305 | 330 | 482 | 502 |
| C3 | 320 | 309 | 334 | 496 | — |
| C4 | 300 | 292 | 315 | 1,159 | 1,159 |
| C5 | 309 | 300 | 323 | 440 | 462 |
| C6 | 308 | 299 | 321 | 456 | 454 |

Sidecar object counts include leftovers from rewritten data files, so they can exceed live data-file counts. C2 layout is now comparable with C0: 315 data files / 305 delete files versus 314 / 308.

## What changed from the earlier matrix

The earlier matrix used the row-position sidecar format. This rerun used block candidates. Two harness changes also affect the comparison: query soak keys are now sampled with `ORDER BY random()`, and C2 layout was dumped immediately after write instead of about 6 hours later.

Covering-index query soak on C0 fell from **47.90 qps / p95 386.4 ms** to **28.99 qps / p95 871.2 ms**. C0 had sidecars off, so that drop is a covering-index soak change on this rerun. Scan without the covering index fell from **5.22 qps / p95 2,541.5 ms** to **4.05 qps / p95 3,728.1 ms**.

Sidecar index-data without the covering index improved from **2.13 qps / p95 5,573.0 ms** to **6.01 qps / p95 3,128.9 ms**. On this rerun that sidecar path was faster than the C1 scan. It was still much slower than the covering index.

C2 write p95 on the earlier matrix rose from C0 **9,433 ms** to **18,697 ms**. On this rerun C2 write p95 was **10,448 ms**, close to C0 **10,851 ms**. C2 query on the earlier matrix was **28.89 qps** after a compacted layout dump. On this rerun C2 query was **29.91 qps** on a post-write layout similar to C0.

C5 stayed close to C0 (**29.53 qps / p95 845.2 ms** versus **28.99 / 871.2**). C6 stayed a bit slower (**27.51 qps / p95 962.0 ms**). The recommendation is unchanged: keep the covering index, leave sidecar flags off.

## Not measured

- 1,000,000 concurrent users (ran 8 write / 8 query clients).
- 1,111.1 ingest rows/s (achieved 1,074–1,089).
- 1,111 query/s (best 29.91).
- Query-response sidecar counters on this matrix. The soak report still lists `used_index` and `data_scan`. Later query responses include `sidecar_files`, `sidecar_scan_files`, and `xray_files`.
- Closed-loop capacity soak and 24-client query pass (optional, not run).

Matrix finished 23:14 EET on 31 Dec 2026.
