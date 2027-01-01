# Load-test results: covering indexes and Parquet sidecars

**Use the covering Iceberg index for interval lookups. Leave sidecar flags off.**

A covering index is a secondary Iceberg table. It stores the lookup key together with the extra columns a query needs, so a matching lookup can answer from the index without reading every base-table row. A sidecar is optional metadata written next to each Parquet data file. A block candidate is one slice of that data file: the sidecar stores the slice’s first and last row, its minimum and maximum key, and a bloom filter. A lookup that uses sidecars skips slices that cannot contain the key, then scans the remaining slices and re-checks each row. A query soak is a timed run of repeated queries after ingest has stopped.

On the 1 Jan 2027 Docker-host rerun, the covering-index query soak reached **29.06 queries per second**, with p95 latency **806.7 ms**. Scanning without that covering index reached **4.04 qps**, p95 **3,712.2 ms**. Using sidecar index-data without the covering index reached **5.83 qps**, p95 **3,202.6 ms**. Turning sidecars on together with the covering index reached **28.96 qps** at the default 256 KiB blocks, p95 **821.1 ms**, and **28.47 qps** at 64 KiB blocks, p95 **819.9 ms**. Those sidecar-on gaps versus the covering-index baseline are small, and sidecar index-data is still far slower than the covering index. Write p95 with all three sidecar flags on at the default 256 KiB block size was **16,693 ms**, close to the covering-index baseline **17,048 ms**.

This rerun used the current block-candidate sidecar format after the sidecar currency and range fixes. Query soak keys were sampled with `ORDER BY random()`. Layout was dumped immediately after every write.

Measured 1 Jan 2027 on the Docker host (Europe/Tallinn, EET). Raw artifacts: `load-test/matrix-reports/matrix/`. The 31 Dec 2026 block-candidate matrix is archived under `load-test/matrix-reports/matrix-block-candidates-2026-12-31/`. The earlier row-position matrix is archived under `load-test/matrix-reports/matrix-row-positions-2026-12-31/`.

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

Paced ingest stayed limiter-bound. Achieved **1,069–1,085 rows/s** (target 1,111.1). Fresh rows **1.90–1.92 million**. The covering index did not change paced write throughput (C0 1,075.0 vs C1 1,073.3 rows/s).

| Config | rows/s | Write p50 ms | Write p95 ms | Write p99 ms |
|---|---:|---:|---:|---:|
| C0 | 1,075.0 | 3,862 | 17,048 | 20,416 |
| C1 | 1,073.3 | 3,770 | 9,822 | 12,609 |
| C2 | 1,076.6 | 3,705 | 16,693 | 21,158 |
| C3 | 1,081.4 | 3,653 | 9,579 | 12,274 |
| C4 | 1,085.3 | 3,662 | 18,614 | 24,025 |
| C5 | 1,069.2 | 3,792 | 14,470 | 22,263 |
| C6 | 1,080.0 | 3,815 | 9,976 | 17,965 |

## Query

The query soak ran for 30 minutes after ingest stopped, with 8 clients. Query shapes were `interval_1`, `interval_50`, `pk_1`, `cover_1`, and `part_1`. Sample keys came from `ORDER BY random()`. The target of 1,111 qps was not reached. The covering-index soaks stayed near 28–29 qps at 8 clients.

| Config | qps | p50 ms | p95 ms | p99 ms | interval_1 p95 ms | Path |
|---|---:|---:|---:|---:|---:|---|
| C0 | 29.06 | 157.9 | 806.7 | 1,525.0 | 237 | covering index |
| C1 | 4.04 | 2,144.5 | 3,712.2 | 4,274.8 | 3,104 | scan |
| C2 | 28.96 | 156.7 | 821.1 | 1,493.5 | 237 | covering index |
| C3 | 5.83 | 1,245.3 | 3,202.6 | 3,712.2 | 1,847 | sidecar |
| C4 | 29.17 | 157.2 | 795.5 | 1,582.2 | 241 | covering index |
| C5 | 28.47 | 160.0 | 819.9 | 1,587.5 | 243 | covering index |
| C6 | 29.09 | 155.0 | 873.8 | 1,210.6 | 234 | covering index |

C0, C2, C4, C5, and C6 interval lookups set `used_index` on every success. C1 and C3 interval lookups left `used_index` false. C3 sidecar lookups still reported `data_scan` on every interval success. `data_scan=0` is not treated as proof that a scan did not run.

C4, with X-ray maps alone, stayed close to C0 (29.17 qps / p95 795.5 ms versus 29.06 / 806.7). C4 primary-key p95 was 466 ms versus C0 499 ms. C4 index tables had 1,112 data files each. C0, C2, and C5 index tables had about 1,168–1,224 data files each. C6 index tables had 497–515 data files.

## Layout after write

One day partition. Data files were well under the 128 MiB target. Every config dumped layout immediately after write.

| Config | Data files | Delete files | Sidecar objects | PK index files | Covering index files |
|---|---:|---:|---:|---:|---:|
| C0 | 296 | 291 | 0 | 1,168 | 1,168 |
| C1 | 318 | 305 | 0 | 501 | — |
| C2 | 294 | 289 | 308 | 1,176 | 1,176 |
| C3 | 316 | 306 | 330 | 497 | — |
| C4 | 293 | 284 | 309 | 1,112 | 1,112 |
| C5 | 303 | 295 | 318 | 1,224 | 1,224 |
| C6 | 308 | 297 | 324 | 497 | 515 |

Sidecar object counts include leftovers from rewritten data files, so they can exceed live data-file counts. C2 layout stayed comparable with C0: 294 data files / 289 delete files versus 296 / 291.

## What changed from the 31 Dec 2026 block-candidate matrix

The 31 Dec 2026 matrix used the same block-candidate sidecar format, the same 30-minute write and query soaks, and the same `ORDER BY random()` query keys. This rerun followed the sidecar currency and range fixes.

Covering-index query soak on C0 moved from **28.99 qps / p95 871.2 ms** to **29.06 qps / p95 806.7 ms**. Scan without the covering index stayed near the earlier scan: **4.04 qps / p95 3,712.2 ms** versus **4.05 / 3,728.1**. Sidecar index-data without the covering index moved from **6.01 qps / p95 3,128.9 ms** to **5.83 qps / p95 3,202.6 ms**. On this rerun that sidecar path was still faster than the C1 scan and still much slower than the covering index.

C0 write p95 rose from **10,851 ms** to **17,048 ms**. C2 write p95 rose from **10,448 ms** to **16,693 ms**. Paced ingest stayed near 1,070–1,085 rows/s. Covering-index tables on C0, C2, and C5 held about 1,168–1,224 index data files, versus about 440–500 on the 31 Dec rerun. C6 index tables stayed near 500 files, and C6 query soak was **29.09 qps / p95 873.8 ms**.

C2 query soak was **28.96 qps**, close to C0 **29.06**. C5 stayed close to C0 (**28.47 qps / p95 819.9 ms**). The recommendation is unchanged: keep the covering index, leave sidecar flags off.

## Not measured

- 1,000,000 concurrent users (ran 8 write / 8 query clients).
- 1,111.1 ingest rows/s (achieved 1,069–1,085).
- 1,111 query/s (best 29.17).
- Query-response sidecar counters on this matrix. The soak report still lists `used_index` and `data_scan`. Later query responses include `sidecar_files`, `sidecar_scan_files`, and `xray_files`.
- Closed-loop capacity soak and 24-client query pass (optional, not run).

Matrix finished 09:37 EET on 1 Jan 2027.
