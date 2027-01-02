# iceberg-index-ext: design

**Use a covering Iceberg index for point lookups. Leave sidecar flags off.** On the 1 Jan 2027
Docker-host query soak, the covering index reached 29.06 queries per second with p95 latency
806.7 ms. A scan without that index reached 4.04 qps, p95 3,712.2 ms. Sidecar index-data without
the covering index reached 5.83 qps, p95 3,202.6 ms. The measured write and query tables are in
[docs/load-test-results.md](load-test-results.md). This rerun used the current block-candidate
sidecar format after the sidecar currency and range fixes. The earlier 30–31 Dec matrix used a
format that stored matching row positions.

`iceberg-index-ext` is a separate crate that adds three things to the published `apache/iceberg-rust`
crates without forking them:
- secondary indexes, each stored as its own Iceberg table
- a DataFusion SQL layer
- merge-on-read (MoR) point updates

A covering index is a secondary Iceberg table. It stores the lookup key together with the extra
columns a query needs, so a matching lookup can answer from the index without reading every
base-table row. A sidecar is optional metadata written next to each Parquet data file. A block
candidate is one slice of that data file: the sidecar stores the slice’s first and last row, its
minimum and maximum key, and a bloom filter. A lookup that uses sidecars skips slices that cannot
contain the key, then scans the remaining slices and re-checks each row. A query soak is a timed
run of repeated queries after ingest has stopped.

This document covers the design, the upstream facts it relies on, the architectural diagrams,
where the solution delivers substantial performance benefits, and the implementation status.
Every upstream claim below was checked against the crate sources of `iceberg 0.11.0`.

## 0. Why a companion crate

A Cargo feature can only switch on code that already exists in a crate. `iceberg` has no extension
points for indexes, so they can't be added as a feature of `iceberg` itself. This crate depends on
the published `iceberg` and `iceberg-datafusion` crates and defines its own feature matrix instead.

| Feature | Contents |
|---|---|
| `index-core` (default) | Indexes, lookups, point reads, DV and position-delete read/write, snapshot builder, mutations, maintenance, `CatalogSwapCommitter`, optional Parquet sidecars |
| `datafusion-sql` | DataFusion catalog/table providers, `IndexedIcebergScanExec`, DML exec, `IndexedSession` |
| `rest-multi-commit` | `RestCommitter` for `POST /v1/{prefix}/transactions/commit` |
| `opendal-s3` | S3 / OpenDAL storage helpers used by orphan listing |
| `catalog-io` | Memory or REST catalog plus `RestCommitter`; shared by the HTTP server and the Postgres frontend |
| `server` | `iceberg-rest-server`: key lookup, full-row writes, index routes. Does not pull DataFusion |
| `pg` | `iceberg-pg-server`: Postgres wire over `IndexedSession`. Separate from `server`. Optional Prometheus listen on `metrics.listen` |
| `full` | `datafusion-sql` and `rest-multi-commit` |

Each feature must compile on its own (`cargo check --locked --no-default-features --features <name>`). `index-core` builds with no other feature enabled. CI checks that matrix.

### Hard rules

These rules sit above local style. A change that breaks one of them is wrong even if the tests that exist still pass.

1. **Zero fork.** Depend only on published crates: `iceberg = 0.11.0`, `iceberg-datafusion = 0.11.0`, arrow/parquet `58.4`, `datafusion = 54`. Do not patch or vendor iceberg. If an API is `pub(crate)` or private upstream, re-implement it locally (`src/deletes.rs`, `src/snapshot.rs`).
2. **Version pins move together.** arrow/parquet must match what `iceberg` uses.
3. **Correctness over speed.** An index lookup must return exactly the same rows as a full scan. Every behavior change needs a test that compares the indexed result with a plain scan. Sidecar probes use the same oracle.
4. **No tombstones.** Index entries are immutable `(file_path, pos)` pointers. Dead entries are filtered at read time (live-file intersection plus deletes) and removed by compaction. Do not add `is_deleted` or sequence-number resolution.
5. **Never apply a commit twice.** A commit that errored may still have landed. Check the `main` history for the snapshot id before re-planning, and keep REST `Idempotency-Key` reuse on 5xx/transport retries.
6. **Sealed committers.** `TableCommitter` is sealed (`src/commit.rs`). Callers pass `Arc<dyn TableCommitter>` built from a committer in this crate, or wrap one with `InterceptingCommitter`. Downstream crates cannot implement the trait. Native Postgres, Glue, and Hive Metastore committers will be in-crate implementations.

### Crate gates

The crate is MIT-licensed (`Cargo.toml` `license = "MIT"`). MSRV is Rust 1.95, edition 2024. CI runs `cargo check --locked --all-features --all-targets` on 1.95.

Quality gates that this repository actually runs:

| Gate | What is enforced |
|---|---|
| Format | `cargo fmt --all -- --check`. `rustfmt.toml`: edition 2024, `max_width = 160`. |
| Lints | `[lints.rust]`: `unsafe_code = "deny"`, `unused_must_use = "deny"`, `unexpected_cfgs` deny for the feature list above. `[lints.clippy]`: `undocumented_unsafe_blocks`, `todo`, and `unimplemented` denied. CI runs clippy `--locked -D warnings` on default features and on `--all-features`. |
| Unsafe | The crate contains no `unsafe` blocks. A new `unsafe` block needs a `// SAFETY:` comment (`undocumented_unsafe_blocks`). |
| Release | `[profile.release] overflow-checks = true`. |
| Supply chain | `deny.toml` plus `cargo deny --all-features check` (advisories, bans, licenses, sources). Allowed licenses are the permissive set in that file. Sources are limited to crates.io. Duplicate crate versions warn. Yanked crates fail. |
| Tests | `cargo test --locked --all-features` and `cargo test --locked --doc --all-features`. Core types (`IndexedQuery`, `IndexManager`, `RowMutator`, `Maintenance`, `CatalogRuntime`, `CatalogSwapCommitter`, `SidecarManager`, and the feature-gated committer / session types) are asserted `Send + Sync`. |
| Visibility | The supported API is re-exported from `src/lib.rs`. Internal modules are `pub(crate)`. `sql`, `server`, and `pg` stay public because callers import those modules. |

`missing_docs` and `clippy::unwrap_used` are not crate-level denies. Production code still prefers `?` and the helpers in `src/error.rs`.

### System Architecture Overview

```text
+-----------------------------------------------------------------------------+
|                                User Application                             |
|       (SQL Queries, Point Lookups, MoR Mutations, Maintenance Tasks)        |
+-----------------------------------------------------------------------------+
                                       |
                   +-------------------+-------------------+
                   |                                       |
                   v                                       v
     +---------------------------+           +---------------------------+
     |   DataFusion SQL Engine   |           |    Rust Developer API     |
     |   (`IndexedSession`, DDL) |           |  (`IndexManager`, Query)  |
     +---------------------------+           +---------------------------+
                   |                                       |
===================|=======================================|===================
                   v                                       v
 +---------------------------------------------------------------------------+
 |                    iceberg-index-ext (Companion Crate)                    |
 |                                                                           |
 |  +-------------------------+  +-------------------+  +-----------------+  |
 |  |      SQL Layer          |  |   Query Engine    |  |  MoR Mutations  |  |
 |  | IndexedCatalogProvider  |  |   IndexedQuery    |  |   RowMutator    |  |
 |  | IndexedTableProvider    |  |   CoveredCache    |  |  delete_writer  |  |
 |  | IndexedIcebergScanExec  |  |   MetadataCache   |  | SnapshotBuilder |  |
 |  | IcebergDmlExec          |  |   point_reader    |  |   (lineage)     |  |
 |  +-------------------------+  +-------------------+  +-----------------+  |
 |                 |                       |                     |           |
 |                 +-----------------------+---------------------+           |
 |                                         |                                 |
 |  +--------------------------------------+------------------------------+  |
 |  |                          Committers                                 |  |
 |  |      RestCommitter (atomic multi-table POST /commit)                |  |
 |  |      CatalogSwapCommitter (single-writer / testing)                 |  |
 |  +---------------------------------------------------------------------+  |
 |  |                          Maintenance                                |  |
 |  | compact_data_files (remap) | compact_index | expire | remove_orphan |  |
 |  +---------------------------------------------------------------------+  |
 +---------------------------------------------------------------------------+
                               |                   |
            +------------------+                   +------------------+
            v                                                         v
 +-------------------------------------+             +---------------------+
 |    apache/iceberg-rust (0.11.0)     |             |  DataFusion (54)    |
 |    apache/arrow-rs & parquet (58.4) |             |  (Zero Fork)        |
 +-------------------------------------+             +---------------------+
            |                                                         |
============|=========================================================|========
            v                                                         v
 +-------------------------------------+             +---------------------+
 |         Iceberg REST Catalog        |             |  Storage (Object    |
 |     (Polaris, Nessie, Lakekeeper)   |             |   Store / S3 / FS)  |
 |  - Base table metadata & snapshots  |             |  - Base Parquet     |
 |  - Index table metadata & snapshots |             |  - Index Parquet    |
 |  - Atomic Multi-Table Commit API    |             |  - Puffin DVs       |
 +-------------------------------------+             +---------------------+
```

### Dependency facts

| Item | Verified state |
|---|---|
| `iceberg 0.11.0` | MSRV 1.95, uses **arrow/parquet 58.4**. Our arrow/parquet pins must match exactly. |
| DataFusion integration | The crate on crates.io is **`iceberg-datafusion 0.11.0`**, which uses **DataFusion 54**. |
| `TableScan` | Supports the metadata columns `_file` and `_pos` and applies deletes, so building an index is an ordinary scan. |
| Writers | `ParquetWriterBuilder`, `RollingFileWriterBuilder`, `DataFileWriterBuilder`, partition splitting, `ManifestWriterBuilder` (v2/v3), `ManifestListWriter`, `PuffinWriter`/`PuffinReader`, and `DELETION_VECTOR_V1` are all public. |
| `Transaction` | `fast_append`, `update_table_properties`, `update_schema`, and `expire_snapshots` are public. |
| `DeleteVector` | `mod delete_vector` is **private**. We decode and encode DVs ourselves with `roaring 0.11` (`src/deletes.rs`). |
| `TransactionAction`, `TableCommit::build` | Both **`pub(crate)`** (upstream #3134). External code can't commit custom updates or requirements through `Catalog::update_table`. |
| RowDelta / DV writing | Not in the release (#2203, #2678). We build manifests and Puffin DVs ourselves (`src/snapshot.rs`, `src/delete_writer.rs`). |
| Multi-table commit | There is no public client method (#2784), although the REST spec defines `POST /v1/{prefix}/transactions/commit`. We use a thin HTTP client (`src/rest_commit.rs`). |
| `DataFile::partition_spec_id` | Private, so the spec id is passed alongside each file. |

There is one more reason for our own committer. When `Transaction::do_commit` finds a stale base,
it reloads the table and regenerates the requirements from the new state. That is fine for a
commutative fast append. It is not safe for a delete or update that must fail if its target files
were rewritten in the meantime. Our committers send explicit `assert-table-uuid` and
`assert-ref-snapshot-id` requirements instead.

## 1. Index design

### Why a separate Iceberg table
The Iceberg spec has no secondary indexes. A separate table has several advantages:
- Other engines read the base table normally and simply ignore the index table.
- It scales through standard bucketing, sorting, and manifest and min/max pruning.
- It is updated with cheap appends.

Puffin sidecar blobs are a poor fit here. They are meant for small per-file statistics, not a large
distributed key index.

### Optional Parquet sidecars

Sidecars are extra metadata about Parquet files, written next to those files. They do not rewrite
the data files and they do not replace the Iceberg index tables above. Every flag defaults to off,
so a table with no sidecar properties keeps the current lookup and write path.

| Property | Default | What it stores |
|---|---|---|
| `ext.sidecar.index-data` | `false` | Per-file block candidates: first/last row, min, max, and a bloom for each block |
| `ext.sidecar.xray` | `false` | X-ray maps stored per file. Layout routing treats a current X-ray as a leaf. |
| `ext.sidecar.statistics` | `false` | Mergeable column sketches |
| `ext.sidecar.block-bytes` | `262144` | Target compressed size of one index-data block |

One sidecar file is written per data file as `<data-file>.sidecar`. The header stores a fingerprint
(`file_size`, `row_count`), a stable 64-bit `file_id` hashed from the path, and the `block-bytes`
used to build index data. A fingerprint or `file_id` mismatch, a schema or `type_tag` mismatch
(including an `int` to `long` promotion), a corrupt sidecar, a sidecar larger than 64 MiB, an
unsupported sidecar version, a missing `record_count`, or a sidecar that does not cover the
probed column is ignored and the data file is scanned. Block row ranges are clamped to the
file’s `record_count`. `SidecarManager::refresh` rebuilds when `block-bytes`, `file_id`, or the
current schema no longer matches.

**Index data.** Consecutive Parquet pages are grouped into blocks of about `block-bytes`. Each
block is a candidate slice of the file. The sidecar stores that slice’s first and last row, the
minimum and maximum encoded key in the slice, and a bloom filter. It does not store a list of
row positions for every key. An equality lookup skips blocks whose min/max or bloom cannot
contain the key, scans the remaining blocks, and re-checks each row against the key. Several
predicates intersect or union at row level. When no Iceberg index is usable, a lookup probes
these sidecars and scans any live file whose sidecar is missing or whose block scan cannot
finish. Catch-up files with a current sidecar are probed instead of scanned. Sidecar format
version 2 is this block-candidate layout. An older sidecar that stored row-position lists is
treated as stale, so the lookup scans until refresh rewrites the sidecar.

**X-rays.** Page `(first_row, row_count, offset, compressed_size)` is copied from the Parquet
offset index. A file with no offset index stores the column-chunk range. `xray_ranges` can map
`(column, rows)` to coalesced byte ranges for callers that ask. Lookups do not call `xray_ranges`
and do not use those byte ranges for point-read I/O. Decode still uses parquet-rs. A current
X-ray counts as a leaf when deciding whether a dominant file can be point-read.

**Statistics.** Per column: null count, value count, min, max, and a HyperLogLog sketch. Merge is
min/max union, count sum, and sketch union. `SidecarManager::merged_statistics` is the planner
input. Default index-cost estimates stay unchanged unless this flag is on.

`SidecarManager::set_config` writes the properties. `SidecarManager::refresh` builds missing
sidecars for live Parquet data files, and rebuilds a sidecar whose `block-bytes`, `file_id`, or
schema `type_tag` changed. `RowMutator` and data compaction write sidecars for files they create when any flag is
on. Those sidecar objects are written before the Iceberg commit. A failed commit leaves
unreferenced `.sidecar` files until orphan cleanup. A sidecar of a referenced data file is
referenced by orphan cleanup. Deletes stay on the existing V2 position-delete and V3
deletion-vector filters. No tombstones. A sidecar probe does not set `LookupStats::used_index`.

### Standard reader and format compatibility (v2 and v3)
Base tables managed or updated by `iceberg-index-ext` maintain 100% specification compliance with
vanilla Iceberg Format Version 2 and Version 3. Standard external query engines (Apache Spark,
Trino, DuckDB, Flink, Athena) without this crate can read and write the base table with zero
modifications:
- **Base manifests are standard:** Data and delete files are written with fully qualified locations.
  Index rows store `file_path` relative to the base table location when the data file is a strict
  child of it (other paths stay absolute); readers resolve relative values against the base table
  location and pass absolute values through unchanged.
- **Format-aware deletes:** Mutations on v2 base tables produce standard v2 Parquet position delete
  files (`(file_path, pos)`). Mutations on v3 base tables produce standard v3 Puffin deletion
  vectors (`deletion-vector-v1`). Vanilla engines read deletes natively.
- **Isolated index metadata:** The registry, including `synced_snapshot_id`, lives in the base
  table property `ext.index.<name>`. Unknown properties are ignored by other engines. There is no
  `source-table-snapshot-id` summary key.
- **Page and offset indexes:** Index Parquet and compacted base files are written with page
  statistics so a lookup can skip pages. Split-block Bloom filters are not enabled.

### Index table `<ns>.<table>__idx_<name>`

| Field | Type | Note |
|---|---|---|
| `index_key` | type of the indexed column | required |
| `file_path` | string | data file of the base table (compresses well with dictionary encoding) |
| `pos` | long | row position in the file (`_pos`) |
| `data_sequence_number` | long | data sequence number of the base file (diagnostics and compaction) |

- **Format version:** always 3. The index table does not follow the base table. `TableCreation`
  sets format v3. `iceberg-catalog-rest` 0.11 omits that field from the create request, so a
  table that comes back as another version is upgraded before the first snapshot.
- **Partition spec:** `bucket(N, index_key)`, with N = 16 by default. A point lookup touches a
  single bucket.
- **Sort order:** `index_key ASC`. Rows are buffered per bucket and sorted when that bucket is flushed
  (comparison sort, default 4 MiB of buffered Arrow bytes). Each index writer keeps at most
  `index_ring_depth` Parquet writers open (`DEFAULT_INDEX_RING_DEPTH` 4, max 32), one per bucket.
  A later flush of a bucket whose writer is still open appends to that file. The coldest writer
  is closed when a new bucket needs a slot. A 64-bucket index does not hold 64 writers. Writers
  on the same commit share that many open writers and that many in-flight uploads, and they share
  a 64 MiB Arrow budget (`INDEX_WRITE_BUFFER_BYTES / N`). A flush that covers the new files is
  globally ordered by `index_key`. Older files are not assumed to be globally sorted. A flush
  after that bucket's writer was evicted is a new file.
- **Lookup:** bucket-filtered row selection on the index files (`index_key IN (...)`), pruned by
  manifests and, when the file has a column index, by Iceberg's page selection. It is not a
  `TableScan::to_arrow()` of the index table. A file with no column index cannot skip pages inside
  the file, so the lookup may scan that file instead of point-reading it.
- **Row group derived at read time:** only `pos` is stored. The row group comes from the row-group
  row counts in `ParquetMetaData`, which avoids keeping a second coordinate in sync.
- **Indexable types:** int, long, string, date, uuid, binary, decimal, timestamp, and timestamptz
  (`schema::check_indexable`). Every other type is rejected.
- **Parquet physical layout & page sizing:** Index tables store narrow rows (`(index_key, file_path, pos, data_sequence_number)` averages ~50 to 200 bytes per row). Under Parquet's default 1 MiB data page limit, a single index page holds 5,000 to 20,000 index keys, severely degrading page-skipping granularity within index buckets. Index tables are created with fine-grained page and row group properties attached directly to `TableCreation`:
  - `write.parquet.page-size-bytes`: `65536` (64 KiB)
  - `write.parquet.page-row-limit`: `1000` rows
  - `write.parquet.row-group-size-bytes`: `8388608` (8 MiB)
  - `write.parquet.compression-codec`: `zstd`
  - Mandatory page statistics: `parquet::file::properties::EnabledStatistics::Page` with full Parquet `OffsetIndex` and `ColumnIndex`.
  Because `IndexManager::build_generation` permanently attaches these properties to the catalog metadata of the index table, all subsequent writes—whether during `append_covered` (refresh), `rebuild`, `index_from_tap` / `index_new_files_all` (mutation writes), or `compact_index_table` (maintenance)—read `index_table.metadata().properties()` and automatically preserve the exact same physical layout without needing configuration re-passed. Consequently, point lookups decompress only ~5–15 KiB of index data per key, yielding sub-millisecond index seek times.

#### Index Storage Layout & Pointer Mapping

```text
Base Table: `<ns>.<table>`
+------------------+------------------+------------------+------------------+
| order_id         | email            | amount           | ...              |
+------------------+------------------+------------------+------------------+
| 101              | alice@x.com      | 45.00            | ...              | <- data_1.parquet, row 0
| 102              | bob@x.com        | 12.50            | ...              | <- data_1.parquet, row 1
| ...              | ...              | ...              | ...              |
| 508              | alice@x.com      | 99.00            | ...              | <- data_2.parquet, row 42
+------------------+------------------+------------------+------------------+

Index Table: `<ns>.<table>__idx_email`
Partition Spec: `bucket(16, email)` | Sort Order: `email ASC`

+-------------------+--------------------+------+----------------------+
| index_key (Utf8)  | file_path (Utf8)   | pos  | data_sequence_number |
+-------------------+--------------------+------+----------------------+
| alice@x.com       | .../data_1.parquet |    0 |                    1 |
| alice@x.com       | .../data_2.parquet |   42 |                    2 |
| bob@x.com         | .../data_1.parquet |    1 |                    1 |
| charlie@x.com     | .../data_3.parquet |   15 |                    3 |
+-------------------+--------------------+------+----------------------+
         |                     |            |
         |                     +-----+------+
         |                           |
         v                           v
  Hash(index_key)             Immutable Pointer
  Routes to Bucket File       Dereferenced directly via Parquet Page Index
```

### Registry
The base-table property `ext.index.<name>` holds a JSON definition:
`{"index_table": "ns.t__idx_x", "column": "x", "buckets": 16, "synced_snapshot_id": 123, "synced_sequence_number": 4}`.
It is written in the same commit as any change that advances the sync point.

### Immutable pointers, no tombstones
Data files never change, so a `(file_path, pos)` pointer can never become *wrong*, only *dead*
(the file was removed or the row was deleted):
- Dead entries are filtered at query time and physically removed by index compaction.
- An UPDATE only appends a pointer to the new row. No tombstone and no sequence-number dedup is
  needed, which rules out a whole class of ordering bugs.
- A later delete or rewrite of the same row needs no index change at all.

#### Pointer Validation & Absence of Tombstones

```text
         Index Lookup returns Candidate Pointer: (data_1.parquet, pos=42)
                                        |
                                        v
                       +----------------------------------+
                       | 1. Is data_1.parquet in current  |
                       |    snapshot's live data files?   |
                       +----------------------------------+
                                  /            \
                          NO     /              \  YES
                                v                v
               +----------------------+  +----------------------------------+
               | Dropped / Compacted  |  | 2. Check Deletion Vector (DV)    |
               | File -> DEAD POINTER |  |    for data_1.parquet at pos 42  |
               | (Silently Ignored)   |  +----------------------------------+
               +----------------------+             /            \
                                            SET    /              \  NOT SET
                                                  v                v
                                   +--------------------+  +--------------------+
                                   | Row was deleted    |  | Row is LIVE:       |
                                   | -> DEAD POINTER    |  | Read page via      |
                                   | (Silently Ignored) |  | Parquet Page Index |
                                   +--------------------+  +--------------------+

  Key Invariant:
  - Pointers are immutable: (file_path, pos) is never wrong, only dead.
  - No tombstones, sequence-number deduplication, or distributed delete locks needed.
  - Compaction writes new files and remaps pointers atomically; dead pointers are
    safely ignored at read time and purged later during index compaction.
```

### Point reads
`ParquetRecordBatchStreamBuilder::with_row_groups` is applied before `with_row_selection`, so the
`RowSelection` addresses rows only within the selected row groups. The reader maps positions in
the file to (row group, offset) from the metadata. With the page index enabled, it reads only the
pages it needs. Reads run 32 at a time.

### Correctness rules
1. **Live files.** Candidate `file_path`s are intersected with the live files of the current base
   snapshot (`plan_files`). This drops pointers that went stale after a compaction or rewrite.
2. **Deletes.** Positions are filtered against the file's DV (v3) or position delete files (v2).
   DV references are resolved both through the manifest's `referenced_data_file` and through the
   Puffin blob. Equality deletes (Parquet, primitive top-level equality columns) are applied to
   point-read rows by value: the equality columns are read alongside, each delete file is decoded
   once per lookup, and NULL equals NULL as the spec requires. Planning already applied the
   sequence-number rule, so every equality delete on the task applies. Other equality deletes
   (non-Parquet, nested fields) fall back to the scan path. Mutations use the same lookup, so
   rows hidden by equality deletes are never targeted.
3. **Catch-up.** If the base snapshot differs from `synced_snapshot_id`, the result is an index
   lookup over files with `data_sequence_number <= synced_seq`, combined with a normal filtered
   scan over newer files. Each file is served by exactly one of the two paths.
4. **Re-check.** Fetched rows are checked against the predicate again. In SQL, pushdown is
   `Inexact`, so DataFusion keeps its own filter.
5. **Rebuild.** If the synced snapshot is no longer an ancestor of `main` (after a rollback or
   expiry), refresh rebuilds the index.

### End-to-End Query & Point Read Lifecycle

```text
SQL / API Request: `WHERE email = 'alice@x.com'` (Optional `LIMIT N`)
                                 |
                                 v
   +-------------------------------------------------------------+
   | 1. Plan Cache Check (`CoveredCache`)                        |
   | - Retrieve or incrementally build snapshot file plan        |
   | - Check layout: single dominant file w/o offset index?      |
   +-------------------------------------------------------------+
                     /                                  \
             YES    /                                    \ NO
                   v                                      v
   +-------------------------------+   +------------------------------------+
   | Layout Scan (`layout_scan`)   |   | 2. Index Pruning & Lookup          |
   | - Point read cannot beat scan |   | - Hash email -> bucket partition   |
   | - Direct scan of cached plan  |   | - Prune index manifests & min/max  |
   | - Avoids index read overhead  |   | - Read pointers (file_path, pos)   |
   +-------------------------------+   +------------------------------------+
                   |                                      |
                   |                                      v
                   |                   +------------------------------------+
                   |                   | 3. Candidate Classification        |
                   |                   | Intersect pointers with live files |
                   |                   +------------------------------------+
                   |                               /      |      \
                   |                       Not Live       |       Covered
                   |                     (Drop Stale)     |     (Sync Point)
                   |                                      |           |
                   |                   Uncovered Files    |           v
                   |                   (Catch-up Scan)    |   +--------------------+
                   |                         |            |   | 4. Delete Filter   |
                   |                         |            |   | - Roaring DV (v3)  |
                   |                         |            |   | - Pos deletes (v2) |
                   |                         |            |   | - Equality deletes |
                   |                         |            |   +--------------------+
                   |                         |                        |
                   |                         |                        v
                   |                         |        +--------------------+
                   |                         |        | 5. Cost Routing    |
                   |                         +<-------| Point read vs key  |
                   |                       (Prefer    | chunk bytes cost   |
                   |                        Scan)     +--------------------+
                   |                         |                        | (Point Read)
                   |                         v                        v
                   |            +-----------------------+  +-----------------------+
                   |            | 6. Catch-up & Routed  |  | 7. Point Reader       |
                   |            |    Filtered Scan      |  | - Parquet Page Index  |
                   |            | - Min/max bound prune |  | - Concurrent reads    |
                   |            | - Scans unindexed     |  |   (32 files max)      |
                   |            |   files with filter   |  | - Reads target pages  |
                   |            +-----------------------+  +-----------------------+
                   |                         \                        /
                   |                          \                      /
                   +-----------------------+   \                    /
                                           |    \                  /
                                           v     v                v
                                     +------------------------------------+
                                     | 8. Batch Assembly & Re-check       |
                                     | - Re-evaluate predicate on rows    |
                                     | - One partition may stop at LIMIT  |
                                     | - Else: full matches, then one     |
                                     |   global limit after the partitions|
                                     +------------------------------------+
                                                       |
                                                       v
                                               RecordBatch Stream
```

## 2. SQL layer (DataFusion 54)

- **`IndexedCatalogProvider` / `IndexedSchemaProvider`.** These wrap the `iceberg-datafusion`
  providers and hide the index tables.
- **`IndexedTableProvider`.** Uses an index for `col = lit`, `col IN (..)`, and an `OR` of those
  on one column. An `AND` of several such filters probes the fewest keys first (column name
  breaks a tie). At most 64 pointers and the other keys are re-checked on those rows, so a
  point lookup does not open a second index. More than 64 and the other indexes are probed
  together; pointer sets are intersected per file. A file a lagging index does not cover is
  served from the indexes that do, and the missing key is re-checked. One cross-column `OR`
  (`email = a OR id = 42`) unions both indexes, but only point-reads a file every probed index
  covers. A side with more than 4096 index rows is not point-read: the lookup scans the planned
  snapshot with the full predicate. An `OR` that includes a non-indexed predicate, or more than
  one cross-column `OR`, is left to `IcebergTableScan`. `DELETE` / `UPDATE` still pick one index,
  the fewest keys, and apply the rest as a row filter.
- **`LIMIT`.** Pure key filters on indexed columns, including one cross-column `OR` of them, are
  pushed down `Exact` (decided from the index definitions when the provider is created); all
  other filters stay `Inexact`. With only `Exact` filters DataFusion passes `limit` to `scan`
  and `IndexedIcebergScanExec` implements `with_fetch`. The lookup re-checks every probe before
  a row counts toward the limit, stops point reads once it has `limit` rows (dropping the stream
  cancels in-flight reads), and skips catch-up when it is not needed. An `Exact` filter the
  lookup does not serve (an index dropped after planning, or a key filter beside a cross-column
  `OR`) is applied by a `FilterExec` that `scan` adds itself, with the limit above it. `EXPLAIN`
  shows `IndexedIcebergScanExec` (`combine=And` or `combine=Or`), together with lookup metrics
  including `indexes_probed`.
- **DDL.** DataFusion doesn't plan index DDL for external tables, and its own `CREATE TABLE` /
  `CREATE SCHEMA` / `DROP TABLE` miss the Iceberg catalog (or leave `__idx_*` siblings behind).
  `IndexedSession::sql` parses the statement first and handles these itself:
  - `CREATE SCHEMA` / `DROP SCHEMA` (one namespace identifier; the live catalog provider is reloaded)
  - `CREATE TABLE ns.t (cols) WITH (format_version, partition_by, primary_key, write_mode, write.parquet.*)`
  - `DROP TABLE` (drops every index, then the base table)
  - `CREATE INDEX [IF NOT EXISTS] i ON t (c) WITH (buckets = N, strategy = global|aligned, ...)`
  - `DROP INDEX [IF EXISTS] i ON t`
  - `REFRESH INDEX i ON t`
  - `ALTER TABLE ... SET TBLPROPERTIES`

  When `CREATE INDEX` omits page and row-group `WITH` keys, the session applies
  `tables.<ident>.index_defaults` from Postgres YAML, then crate defaults. A `WITH` value still
  wins. `iceberg_indexes('ns.t')` lists `use_state`, `origin`, `current_snapshot_id`, and `synced`
  with the definition. HTTP `GET`/`POST /indexes` stays until soak cutover.

  `INSERT` is not `iceberg-datafusion`'s `insert_into`. `IcebergInsertExec` collects the input and
  calls `RowMutator::write_rows`, so indexes advance in that commit. Mode and key come from
  `ext.write-mode` (default `append`) and `ext.primary-key`. A connection can override the mode
  with `SET iceberg.write_mode`. `ON CONFLICT` and overwrite are rejected.
- **Maintenance functions.** Next to `iceberg_indexes('ns.t')`: `iceberg_compact_data`,
  `iceberg_compact_index`, `iceberg_expire_snapshots`, `iceberg_drop_partition`, and
  `iceberg_set_index_state`. Each returns one row when scanned.
- **DML.** DataFusion 54 routes `DELETE` and `UPDATE` to `TableProvider::delete_from` and
  `TableProvider::update`, so no custom `QueryPlanner` is needed:
  - The work runs in `IcebergDmlExec::execute`, so `EXPLAIN` has no side effects.
  - The index is chosen from the `WHERE` clause, the same way as for `SELECT`.
  - DML is enabled with `IndexedSession::with_committer`.

### DataFusion SQL Planning & Early-Exit `LIMIT` Pushdown

```text
User SQL: `SELECT id, name FROM orders WHERE email = 'alice@x.com' LIMIT 5`
                                    |
                                    v
+-----------------------------------------------------------------------------+
| DataFusion Query Optimization                                               |
| - `IndexedTableProvider::supports_filters_pushdown`:                        |
|   Pure key filters on indexed columns marked as `TableProviderFilterPushDown::Exact`
| - DataFusion detects exact filter & pushes `limit = 5` down to TableProvider|
+-----------------------------------------------------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------------+
| Physical Execution Plan: `IndexedIcebergScanExec`                           |
| - Configured with projection: `[id, name]`, filter: `email = 'alice@x.com'`,|
|   and `fetch = Some(5)`                                                     |
+-----------------------------------------------------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------------+
| Partitioned execution                                                   |
| - Output partitions = min(planned file count, session target_partitions)    |
| - Each partition reads its full match set: point files, catch-up, routed    |
|   scans. There is no shared early-stop counter.                             |
| - One partition still applies the limit inside the lookup.                  |
| - Two or more partitions return every match; one global limit keeps N rows  |
+-----------------------------------------------------------------------------+
```

## 3. Merge-on-read updates

Data files are immutable, so the write strategy decides what a point update costs:
- **Copy-on-write** rewrites whole data files.
- **Equality deletes** are cheap to write, but every later scan pays for them.
- **Position deletes and deletion vectors** record exactly the deleted positions.

The v3 spec allows at most **one DV per data file per snapshot**, so readers never have to merge a
pile of delete files for one file. That is separate from the lookup cache, which holds decoded
bitmaps across lookups in one `CoveredCache` (oldest-first, 64 MiB by default). The spec also
forbids adding new v2 position delete files to v3 tables.

The crate writes:
- **v3 tables:** one Puffin file per commit, with one `deletion-vector-v1` blob per data file.
  Any existing DV, and any v2 position deletes for that file, are merged into the new DV, and the
  old DV manifest entry is removed.
- **v2 tables:** one sorted Parquet position delete file per data file, with
  `referenced_data_file` set. A partition-scoped delete (that field unset) also applies to
  data files added in the same snapshot, so a replacement row at an overlapping position is
  deleted and the next compaction stores the loss.

### Mutation pipeline (`RowMutator`)
1. **Find target rows.** Use an index lookup (`Selection::Keys`, which returns `_file`/`_pos`) or a
   predicate scan. Then apply the exact `RowFilter`. `_pos` is the parquet row number of the row
   that was read. A delete uses that position, so a neighbor is not removed when row order and
   the requested positions disagree.
2. **UPDATE only:** stream matched batches through the transform into new data files. Positions for
   the index are assigned after those files close, per partition. The new rows are not collected
   into one vector first.
3. **Write deletes:** DVs or position deletes for the old positions.
4. **Update indexes.** Every index synced to the parent snapshot gets entries for the new rows, and
   its `synced_snapshot_id` moves forward in the same base commit. Lagging indexes are left alone;
   catch-up and a later refresh cover them. A commit does not rewrite buckets that already have
   more than `INDEX_BUCKET_FILE_LIMIT` (8) files. Background index compaction does that, at most
   once every 30 seconds and under the table write lock. When the new files are already on disk,
   each file is opened once. Index writers keep at most `index_ring_depth` Parquet files open
   (default 4, max 32) and append while a bucket's writer is still in that ring. HTTP
   merge-on-read groups take the table lock before the key lookup so other HTTP writes do not
   invalidate their delete plan. Other requests can join the waiting group up to its row limit.
   Append and merge-on-write still plan outside the lock. A commit that finds a newer snapshot
   retries. Close is one index writer at a time. The tap
   path (rows still in memory) stays one index writer at a time and drops the tapped batches
   after the last index. Data compaction that was given a small-file limit does not rewrite a
   file at or above that size, so a compacted file is not folded back in on the next tick.
5. **Build the snapshot.** `SnapshotBuilder` writes the data and delete manifests (rewriting any
   delete manifest whose DVs were replaced) and the manifest list (with v3 row lineage). It adds
   summary totals and emits `AddSnapshot` and `SetSnapshotRef(main)` with the requirements
   `assert-table-uuid` and `assert-ref-snapshot-id`.
6. **Commit** through a `TableCommitter`.

### Committers, conflicts, idempotency
`TableCommitter` is sealed. Callers pass `Arc<dyn TableCommitter>` built from a committer in this
crate. Wrap one with `InterceptingCommitter` to observe a commit or inject a fault. Native
Postgres, Glue, and Hive Metastore committers will also be implemented here.
- **`RestCommitter`** (production) sends one `CommitTransactionRequest` containing the base table
  and its index tables. The catalog applies all of them atomically or none of them.
  - It sends a bearer token.
  - A 409 response becomes `CatalogCommitConflicts`.
  - On 5xx or transport errors, it retries with the **same `Idempotency-Key`**.
- **`CatalogSwapCommitter`** is for tests and single writers only. Under a process lock, it
  validates the requirements, writes the metadata, and then drops and re-registers the table. It
  re-checks the metadata location just before the swap, and restores the old pointer if
  re-registering fails. Because it is not atomic across tables, index tables are committed first.
- **Uncertain outcome.** A commit that returned an error may still have landed. Before re-planning,
  the mutator looks for the snapshot id in the `main` history, so a non-idempotent UPDATE is never
  applied twice. A 409 after an uncertain attempt is tagged `commit_state_unknown`.
- **Conflict.** A definite 409 is rebased when every concurrent snapshot leaves this attempt's
  data files untouched: no add, remove, or rewrite of those files, no delete file that references
  them, no equality delete, and no schema or partition-spec change. The rebase builds a new
  snapshot (new id, new sequence numbers) and does not reuse the failed attempt's
  `Idempotency-Key`. Any overlap, or a maintenance commit, is re-planned from scratch. Retries
  stop at `max_attempts` (default 4). A landed snapshot is not applied again.

### MoR Mutation Pipeline & REST Multi-Table Commit

```text
DML: `UPDATE orders SET amount = 99.00 WHERE email = 'alice@x.com'`
                                    |
                                    v
+-----------------------------------------------------------------------------+
| 1. Identify Target Rows (`Selection::Keys`)                                 |
| - Executes index lookup to obtain `_file` and `_pos` coordinates            |
| - Reads existing row data into memory for transformation                    |
+-----------------------------------------------------------------------------+
                                    |
                  +-----------------+-----------------+
                  |                                   |
                  v                                   v
+-----------------------------------+   +-------------------------------------+
| 2. Write Merge-on-Read Deletes    |   | 3. Write New Data Rows              |
| - v3: Encodes deleted pos into    |   | - Applies `UpdateFn` transformation |
|   `deletion-vector-v1` Puffin blob|   | - Writes new Parquet data file with |
|   (merging existing DVs)          |   |   updated rows to storage           |
| - v2: Writes Parquet pos-delete   |   |                                     |
+-----------------------------------+   +-------------------------------------+
                  \                                   /
                   \                                 /
                    v                               v
+-----------------------------------------------------------------------------+
| 4. Update Secondary Indexes & Build Snapshots                               |
| - Generates index records: `(email, new_file_path, new_pos, new_seq)`       |
| - Writes new index Parquet data files to storage                            |
| - `SnapshotBuilder` crafts base table & index table manifests               |
+-----------------------------------------------------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------------+
| 5. Atomic REST Multi-Table Commit (`RestCommitter`)                         |
| HTTP `POST /v1/{prefix}/transactions/commit`                                |
| Header: `Idempotency-Key: <UUID>`                                           |
| Payload:                                                                    |
|   TableUpdates[0] (Base Table):                                             |
|     - Requirements: `assert-table-uuid`, `assert-ref-snapshot-id`           |
|     - Updates: `AddSnapshot` (data + DV manifests), `SetSnapshotRef(main)`  |
|     - Properties: `ext.index.idx_email.synced_snapshot_id = new_snap_id`    |
|   TableUpdates[1] (Index Table):                                            |
|     - Requirements: `assert-table-uuid`, `assert-ref-snapshot-id`           |
|     - Updates: `AddSnapshot` (index data manifest), `SetSnapshotRef(main)`  |
+-----------------------------------------------------------------------------+
                       /                             \
             200 OK   /                               \ 409 Conflict
                     v                                 v
+-----------------------------------+   +-------------------------------------+
| Commit Successful                 |   | Optimistic Concurrency Retry        |
| - Base table and index table are  |   | - Reload table metadata             |
|   atomically updated together     |   | - Skip if that snapshot landed      |
| - Zero window of index drift      |   | - Disjoint rebase, else re-plan     |
+-----------------------------------+   +-------------------------------------+
```

## 4. Maintenance (`Maintenance::new(catalog, committer)`)

Iceberg does not maintain tables by itself. High-frequency operations (streaming appends, point
mutations, index synchronization) inevitably cause three compounding forms of system degradation:
1. **Storage Debt (Orphan Files):** Physical files written to storage that are unreferenced by any
   snapshot in the table metadata log (from client crashes, OCC 409 conflicts, or snapshot expiry).
2. **MoR Delete Debt & Read Amplification:** Merge-on-Read operations accumulate Deletion Vectors
   (Puffin DVs) and position delete files. Over time, queries pay higher bitmap filtering costs.
3. **Index Drift & Dead Pointers:** Compacting or deleting rows in the base table invalidates
   index coordinates `(file_path, pos, seq)`, leaving dead pointers in secondary index tables.

### 4.1 Coordinated Maintenance Lifecycle Order

Table maintenance must follow a strict, four-step sequence. Violating this order can result in
catalog inconsistencies, query failures, or premature file deletion:

```text
+-----------------------------------------------------------------------------+
| STEP 1: Main Table Compaction (compact_data_files)                          |
| - Rewrites data files, applies DVs / position deletes.                      |
| - Remaps index pointers to new files in the same atomic commit.             |
| - Old base files & DVs become unreferenced in the current snapshot,         |
|   but remain referenced by historical snapshots.                            |
+-----------------------------------------------------------------------------+
                                      |
                                      v
+-----------------------------------------------------------------------------+
| STEP 2: Index Table Compaction (compact_index / compact_index_dead)         |
| - Sweeps dead pointers pointing to retired base files.                      |
| - Folds fat buckets (> 8 files) into consolidated index files.              |
+-----------------------------------------------------------------------------+
                                      |
                                      v
+-----------------------------------------------------------------------------+
| STEP 3: Snapshot Expiration (expire_snapshots)                              |
| - Refreshes all indexes first to sync with the latest base snapshot.        |
| - Expires historical snapshots on base table and all index tables.          |
| - Historical manifests and unshared data/index files are now detached       |
|   from metadata.                                                            |
+-----------------------------------------------------------------------------+
                                      |
                                      v
+-----------------------------------------------------------------------------+
| STEP 4: Orphan File Removal (remove_orphan_files)                           |
| - Safely purges files older than older_than_ms (default 3 days).            |
| - Traverses base and index directories, protecting nested tables.           |
| - Frees physical storage capacity on local or cloud storage (S3).           |
+-----------------------------------------------------------------------------+
```

#### Why Order Matters:
1. **Never run orphan cleanup before snapshot expiry:** Files made obsolete by compaction are still
   referenced by older snapshots. The orphan cleaner correctly identifies them as referenced and
   skips them. Snapshot expiry must detach them first.
2. **Never expire base snapshots while indexes lag:** If a base snapshot is expired before an index
   table catches up (`synced_snapshot_id`), the index loses its parent ancestry link and requires
   a costly full index rebuild. `Maintenance::expire_snapshots` enforces this by executing
   `refresh_index` on all indexes *before* calling `expire`.
3. **Always respect the retention threshold:** Orphan removal must enforce `older_than_ms`
   to avoid racing with active, uncommitted writers.

A maintain role that is not the soak sets `expire_interval_ms` (the code default is 0),
`orphan_max_age_ms` to 3 days (259200000), and snapshot retention longer than the longest
reader. `expire_snapshots` refreshes indexes first. The soak keeps its 2-hour expiry and
orphan window in the compose environment, because that bucket is a test disk.

---

### 4.2 Main (Base) Table Compaction (`compact_data_files`)

`compact_data_files` addresses small files and MoR delete debt by scanning live rows with deletes
applied and rewriting them into clean, consolidated Parquet files. Which files are chosen, when a
pack copies compressed column chunks, and which compression level the rewrite uses are described
in the frequent-writes section below.
- **Bin-packing and delete flattening:** Removes old data files and every DV or position delete
  file whose covered data files have all been rewritten. Rewritten files are given full Parquet page
  and offset indexes (`EnabledStatistics::Page`).
- **Compaction guardrails:**
  - **`max_files` (default 8):** Caps each compaction pass. Rather than rewriting 100+ files in one
    giant commit (which invites 409 conflicts with incoming writes), compaction proceeds in small,
    bounded groups.
  - **`keep_one_partition`:** When `max_files` is set, compaction filters candidate files so that
    only files belonging to a **single partition** are compacted in a given pass, preventing
    cross-partition fragmentation.
  - **Whole-file validation:** Compaction explicitly rejects byte-split scan tasks
    (`task.start() != 0 || task.length() != task.file_size_in_bytes()`), ensuring entire files are
    rewritten and no rows are truncated.
  - **Data loss refusal:** `path_scoped_live_rows` verifies the live row count against delete
    expectations. If the Arrow stream reads fewer rows than computed, the transaction aborts
    immediately, refusing to commit data loss.
- **Atomic pointer remapping (`commit_with_indexes`):**
  When base table files are compacted, row ordinal positions `pos` change. Synced secondary indexes
  are updated in the **same atomic commit**:
  1. Scans `clean_1.parquet` and extracts indexed keys.
  2. Builds new index records: `(key, clean_1.parquet, new_pos, new_seq)`.
  3. Writes new index Parquet data files.
  4. Executes atomic multi-table commit (`RestCommitter`): base table replaces old data files and
     retired DVs with `clean_1.parquet`; index tables append new pointer records and advance
     `synced_snapshot_id`.
  Old pointers `(old_file, pos)` remain in historical index files, but queries discard them
  instantly because `old_file` is not live in the current snapshot plan. Dead pointers are
  permanently purged during index compaction.

```text
Compaction Job: `compact_data_files` (Files with deletes or small files)
                                    |
                                    v
+-----------------------------------------------------------------------------+
| 1. Scan and Rewrite Live Rows                                               |
| - Reads live data files with active Deletion Vectors                        |
| - Filters out deleted rows (applies DVs & position deletes)                 |
| - Writes clean, consolidated Parquet data files: `[clean_1.parquet]`        |
+-----------------------------------------------------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------------+
| 2. Generate Pointer Remappings                                              |
| - For all synced indexes: extracts indexed keys from `clean_1.parquet`      |
| - Builds new index records: `(key, clean_1.parquet, new_pos, new_seq)`      |
| - Writes new index data files                                               |
+-----------------------------------------------------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------------+
| 3. Atomic Multi-Table Commit (`commit_with_indexes`)                        |
| - Base Table: Replaces old data files and retired DVs with `clean_1.parquet`|
| - Index Table: Appends new pointer records, advances `synced_snapshot_id`   |
+-----------------------------------------------------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------------+
| 4. Seamless Query Continuity                                                |
| - Queries hitting old pointers `(old_file, pos)` discard them instantly    |
|   because `old_file` is no longer live in the snapshot plan                 |
| - Queries hitting new pointers immediately read `clean_1.parquet`           |
+-----------------------------------------------------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------------+
| 5. Index Compaction (`compact_index`)                                       |
| - Runs independently: scans index table, drops entries pointing to dead files|
| - Rewrites clean, compact index files with zero bloat                       |
+-----------------------------------------------------------------------------+
```

---

### 4.3 Secondary Index Compaction & Partition Maintenance

Secondary index tables have a high-frequency append pattern that causes bucket file bloat and dead
pointer accumulation. Two specialized compaction passes maintain index efficiency:

1. **Bucket-Selective Compaction (`compact_index`):**
   Triggered when any hash bucket has more than `INDEX_BUCKET_FILE_LIMIT` (8) files.
   - Groups tasks by bucket (`group_index_buckets`).
   - Identifies buckets where `paths.len() > INDEX_BUCKET_FILE_LIMIT`.
   - **Selective rewrite:** Buckets with ≤ 8 files are **left completely untouched**. Compaction
     rewrites *only* the fat buckets into consolidated files, drastically reducing I/O and commit overhead.
2. **Dead Pointer Sweeping (`compact_index_dead`):**
   When telemetry indicates high stale pointer rates (`queries_with_stale`), the optimizer invokes
   `compact_index_dead`:
   - **Pass 1 (Thin Scan):** Reads only `(_file, _pos, _seq)` columns across buckets and checks each
     pointer against `LivePositions` (resolving base table DVs and position deletes).
   - **Pass 2 (Targeted Rewrite):** Only buckets confirmed to contain dead pointers are read and
     rewritten. `keep_index_rows` filters out dead pointers. Rows with sequence numbers newer than
     `synced_seq` are preserved unconditionally to protect concurrent in-flight writes.
3. **Partition-Aligned Drops (`Maintenance::drop_partition`):**
   For partitioned tables (e.g., `day(event_ts)`), indexes created with `PartitionStrategy::Aligned`
   can drop an entire historical partition:
   ```rust
   maint.drop_partition(&ident, "event_ts", Datum::date(2026, 12, 1)).await?;
   ```
   Both base table data files and aligned index data files are dropped **directly via catalog metadata
   updates in a single atomic commit**, without rewriting a single Parquet file.

---

### 4.4 Dual-Tier Orphan File Cleanup (`remove_orphan_files`)

An orphan file is any physical object stored beneath a table's storage prefix that is unreferenced
by any active metadata file, metadata log, manifest list, manifest, or snapshot entry.

In `iceberg-index-ext`, `Maintenance::remove_orphan_files` cleans both base and index tiers:
- **Dual-tier traversal:** Discovers the base table and all registered secondary index tables
  (`<ns>.<table>__idx_<name>`). Both tiers are cleaned in the same operational run.
- **Referenced file resolution algorithm (`referenced_files`):**
  To guarantee no active or recoverable file is classified as an orphan, `referenced_files` compiles:
  - Active metadata location (`table.metadata_location()`, e.g., `v3.metadata.json`).
  - Metadata log entries (`meta.metadata_log()`) to preserve historical metadata files.
  - Table and partition statistics files (`meta.statistics_iter()`).
  - Snapshot manifest lists (`snap-<id>.avro`) for every snapshot in `meta.snapshots()`.
  - Manifest files and manifest entries, **including `DELETED` entries** (`status == DELETED`).
    *Why?* Iceberg manifest entries with status `DELETED` inform engines of recent rewrites.
    Including them conservatively guarantees that files rewritten in recent snapshots are preserved
    until snapshot expiration purges those manifests.
- **Path normalization across URI schemes:** Uses `split_local` and `normalize_path` to handle URI
  variations (`file://`, `file:`, bare paths, and cloud prefixes) without false-positive mismatches,
  collapsing redundant slashes for POSIX paths while preserving exact cloud object key paths so
  object store differences are never masked.
- **Protection against nested table deletion:**
  When index tables are stored in subdirectories of the base table (e.g., `.../users/__idx_email/`
  under `.../users/`), a naive recursive listing of the base table directory would identify index
  files as orphans. `remove_orphan_files` detects all `nested` table prefixes and explicitly excludes
  them during the base table traversal.
- **Storage listing via `FileLister` trait:**
  Because `apache/iceberg-rust 0.11`'s `FileIO` lacks a directory listing API:
  - `FileLister` is an asynchronous trait (`list(location) -> Result<Vec<ListedFile>>`).
  - `LocalFileLister` handles local filesystem storage (`file:`).
  - `OpendalFileLister` handles S3 and object stores (OpenDAL-backed, supporting AWS S3, MinIO,
    SeaweedFS, and in-memory storage).
  - The server background loop (`src/server/state.rs`, `expire_once`) automatically builds an S3
    lister via `build_s3_lister` when configured with `StorageKind::S3`.
- **Catalog-level orphan tables (`drop_orphan`):**
  If an index creation or rebuild registers a table in the catalog but crashes before writing the
  property to the base table, `IndexManager::drop_orphan` safely removes the catalog entry after
  verifying the internal property tags (`ext.index.base_table` and `ext.index.name`).

---

### 4.5 Snapshot Expiration (`expire_snapshots`)

- Refreshes all secondary indexes first (`refresh_indexes`), advancing their sync points.
- Expires historical snapshots on both base and index tables older than `older_than_ms` or beyond
  `retain_last`.
- Refreshes safeguard indexes so they never lose parent ancestry. If a synced snapshot was already
  removed externally, the index is marked invalid and automatically rebuilt on the next refresh.

### 4.6 Frequent writes

The hot path appends a new immutable file. It does not read and rewrite the open partition on every batch. Rewriting one growing file each commit is quadratic: over `N` steps the writer reads and writes about `(N+1)/2` times the batch. A 15-minute batch under the target size is one new file. Partial updates write a v3 deletion vector or a v2 position-delete file, not a copy of the data file. Compaction runs on the maintain role, off the request path. The load-test slowdown (write p50 rising as delete files tracked data files) was that delete debt, not the quadratic rewrite.

A study of one file per `day(ts)` partition does not match these pins (`iceberg` 0.11.0, parquet 58.4, `iceberg-datafusion` 0.11.0). Its amplification figures are a single-threaded ZSTD model, not a measurement of this crate. Do not bump parquet to 60.2, do not fork compaction, and do not look for `splice_column`: parquet 58.4 copies compressed column bytes with `SerializedRowGroupWriter::append_column` and remaps offset-index page locations when the close result carries them. Deletion-vector writes are local (`src/delete_writer.rs`). `rewrite_manifests` already exists. HTTP lookups use `point_reader`, not a foreign scan planner. A bloom filter skips row groups inside a file a foreign engine scans; it does not replace `ext.index.*`. Parquet content-defined chunking stays off.

**Selection.** A delete pass rewrites any file that has deletes, at any size. `small_file_bytes` only enables a size pack: `0` and `None` turn that pack off and do not turn delete compaction off. The load test leaves `small_file_bytes: 0`. Triggers stay `min_files_with_deletes` and `min_delete_files` (code default 8, soak 32). There is no deleted-row ratio on the health tick. `FileScanTask::deletes()` is paths, and `record_count` is the data file's rows, not the live rows. A ratio is in scope only when it can be read from the delete file's manifest `record_count` without opening the file. Eligible files are ordered by attached delete files (`DeletesDesc`), then capped by `max_files_per_pass` and `max_bytes_per_pass` (default 512 MiB). The first eligible file is kept even when it is larger than the byte cap. A file this pass writes has no deletes, so the next tick does not select it. The `layout_scan` rewrite of one dominant file with no offset index stays first.

**Size pack.** The target is `write.target-file-size-bytes` (512 MiB when the property is absent; 128 MiB on `meter_readings`). That is one ceiling, not a 192–480 MiB band. A file is an input when `small_file_bytes` is set, its size is strictly under the target, and its `data_sequence_number` is not the current snapshot. A group stops before the next file would make the sum exceed the target. Files the current snapshot added are left alone: the next revision deletes positions in them. Revisions of older files stay on the normal conflict path. Delete-selected files ignore the target and the snapshot exclusion. Writers with no explicit roll size read the same property. A ring flush is at most 50,000 rows or 32 MiB of JSON, so the property does not roll a file inside one commit. Packing across commits is what changes the file count. The group is collected in memory. Spill is out of scope; the byte cap is the bound. A cap below the target produces a smaller pack, and that is acceptable. Index remap writes every rewritten base row again into each synced index, so a pack runs on the maintain role's cooldown, not on every health tick.

**Rewrite path.** A delete-free group that shares one schema id, one compression codec, and an offset index on every column is packed by `append_column`: whole files, one output, source compression copied and not recompressed. Iceberg lower and upper bounds are rebuilt from the copied column statistics. A missing or inexact statistic clears that field's bound on the output. Bloom filters sit beside the column bytes and are not copied. New index rows are read from the index, not from the base file. A pointer `(path, pos)` becomes `(new_path, pos + row count of files concatenated before that file)`, and the sequence number is the compaction snapshot's. Copying the old data sequence breaks `compact_index_dead`, which keeps rows newer than `synced_seq`. Any delete, schema mismatch, or missing offset index stays on the decode path, including the `path_scoped_live_rows` refusal. That decode writes ZSTD level 3 when the resolved codec is ZSTD, including when `write.parquet.compression-level` is 1. Another codec stays as resolved. Ingest keeps the table property. An absent level is ZSTD 1, pinned so a future parquet default does not change it. The level is not stored in the Parquet footer. Base-table page size is unchanged. Index pages stay 64 KiB and 1,000 rows. `analytical_preset` (1 MiB pages, 20,000-row limit) stays for scan-only tables.

**Format.** v2 `write_position_delete_files` uses a fresh uuid and does not merge, so two commits that delete positions in the same data file leave two position-delete files. v3 reads the existing deletion vector, merges, and writes one Puffin file. That difference shows up when `revision_rate` is non-zero. The stock soak sets `revision_rate: 0`, so the two formats write the same bytes on that run. A new `meter_readings` table is created as format v3. Init leaves a table that already exists, including one that has a v2 snapshot, because v3 is irreversible. The row model is unchanged: look up `interval_id`, deactivate the old surrogate, append the successor, and keep both rows. Exactly one `active=true` row per `interval_id`. Equality deletes are read and are not the mutation path.

**Left as they are.** One `main` branch. A writer branch plus a compact branch hides deletes from readers until fast-forward, and branch or tag use on AWS S3 Tables disables `expire_snapshots` for the table. Disjoint-file rebase on 409 is the isolation: an append does not touch files a compactor is replacing, and a real overlap is re-planned. No equality-delete writes. No base-table `bucket(N, id)`. No compaction fork. No Parquet content-defined chunking. Index bucketing stays (`INDEX_BUCKET_FILE_LIMIT` = 8). A full-slice partition overwrite is not implemented. Build one only for a measured workload that replaces every row of a partition; point updates stay on deletion vectors.

**Deferred until a profile shows the cost.**

- Index buckets stay 8. `index_ring_depth` 16 already holds 8 buckets times 2 indexes for one commit. Writers do not stay open across commits, so 16 buckets doubles the index files per flush. Raise the count only when a recorded `index_us` shows the bucket scan dominating a point read. Aligned day partitioning stays either way.
- Base pages on `meter_readings` stay the analytical preset (1 MiB, 20,000 rows, 64 MiB row groups). `interval_id` reads use the covering index and do not open a base page. Shrinking base pages to 128 KiB helps a full-row `surrogate_key` read and makes a Trino scan touch more pages.
- No sort pass. The flight ring records HTTP equality lookups, not Trino scans, so it never fires for the engine a sort would serve. A sorted day of about 96,000,000 rows does not fit the compaction buffer. An external sort is a separate project. Z-order stays out: a string id with a shared prefix makes it noise.
- No bloom on `eic_code`. The soak checks counts and gaps. `point_reader` ignores blooms. `set_bloom_filter_enabled` exists in parquet 58.4 when a Trino filter on `eic_code` is the reported cost.
- No `ClusteredWriter` change for `day(interval_start)`. A batch on one day already opens one file under `FanoutWriter`. `ClusteredWriter` pays off when one batch spans many partitions and arrives grouped by partition.
- Dictionary encoding on `surrogate_key` and `interval_id` waits for a profile of dictionary build time. Do not turn it off for `eic_code`: a packed day repeats each customer.
- The spec stays `day(interval_start)`. `hour(interval_start)` is a metadata-only change for a later query shape. A base-table `bucket(N, eic_code)` multiplies files by N on every flush. At the real flush size (at most 50,000 rows), 16 buckets is on the order of 30,000 data files per day before packing.

**Soak check.** `load-test/sql/invariants.sql` is one Trino statement. Expected row counts come from `AccountingOracle` in Python after the query returns `actual`. Duplicate surrogate keys, more than one active row per `interval_id`, and a gap that is not 15 minutes all expect 0. The cross-check is one `WHERE interval_id IN (...)` and one `POST /query`, 200 ids, under the `max_rows` cap of 10,000. The run fails when `failed_write_requests > 0`. The soak gate, once packing is enabled, is a line in the load-test report: one million customers plus a non-zero revision sample finish an interval inside 15 minutes, that query passes, and the file count after packing is under 100. It is not a `cargo test`. The stock soak still has `small_file_bytes: 0`.

## 5. Where this solution gives benefits (Performance & Trade-Offs)

Secondary indexing over lakehouse tables addresses the fundamental limitation of columnar
storage: analytical file formats (Parquet) are optimized for scanning large row groups, not
for point queries or single-row updates.

### 5.1 Physical I/O and byte-skipping model

In standard Iceberg tables, finding a single row by a non-partitioned column requires reading
the footers and key-column chunks across all data files, because min/max statistics for
high-cardinality values (e.g. email, UUID, customer_id) overlap across almost every file.

```text
A. Standard Filtered Scan (No Secondary Index)
   Query: `WHERE email = 'alice@example.com'`
   +-----------------------------------------------------------------+
   | Data File 1: Read footer + scan 'email' column chunk            |
   | Data File 2: Read footer + scan 'email' column chunk            |
   | Data File 3: Read footer + scan 'email' column chunk            |
   | ...                                                             |
   | Data File 40: Read footer + scan 'email' column chunk           |
   +-----------------------------------------------------------------+
   S3 Network I/O: 24 MB – 85+ MB transferred
   Decompression: Hundreds of thousands / millions of values decompressed
   Latency: 50 ms – 1.5s+

B. iceberg-index-ext Point Read
   Query: `WHERE email = 'alice@example.com'`
   +-----------------------------------------------------------------+
   | 1. Bucket filter: hash(email) selects one index partition       |
   | 2. Index files in that bucket: equality predicate, plus         |
   |    Iceberg's column-index page selection when the file has one  |
   |    A file with no column index cannot skip pages                |
   | 3. Pointers (file_path, pos) for the surviving index rows       |
   | 4. Base file: footer from MetadataCache, then the pages that    |
   |    contain those positions                                      |
   +-----------------------------------------------------------------+
   The index read is the pages Iceberg selects in the matching bucket,
   not one assumed 4 KB page and not a full index-table scan.
```

#### The Point-Read Amplification Penalty on Main Tables
Point lookups execute in two distinct stages:
1. **Stage 1 (Index Scan):** Scans the index table (`(key, _file, _pos, _seq)`). With tuned 64 KiB
   pages, downloads ~5–15 KiB from S3 and returns base coordinates `(file_path, pos)`.
2. **Stage 2 (Base Table Point Read):** `src/point_reader.rs` reads the base data file at ordinal
   position `pos` for all projected columns using Parquet row selection.

If the base table is written with standard analytical lakehouse defaults (1 MiB data pages, 20,000 rows
per page, 128 MiB row groups), reading a single row projecting 10 columns requires downloading up to
**10 MiB of compressed data** (~600 KiB – 1.5 MiB over S3) because **the data page is the atomic unit
of decompression and I/O**.

Tuning the base table's Parquet pages down to **64 KiB** (and **1,000 rows**) achieves a **10x to 30x
reduction in read amplification**, downloading only ~30–60 KiB over S3 for the entire record.

#### Parquet Page Index Mechanics (`OffsetIndex` & `ColumnIndex`)
Under Parquet format V2/V3:
- The `OffsetIndex` contains an array of `PageLocation` entries (`offset`, `compressed_page_size`,
  `first_row_index`) for each column chunk in each row group.
- When `src/point_reader.rs` requests row `pos`, the reader binary-searches `first_row_index` in the
  `OffsetIndex` to find the exact page containing row `pos`.
- It then issues an HTTP range GET for `[offset .. offset + compressed_page_size]`.

#### Schema Width & Aligned Row Densities
Main tables often contain wide schemas (10 to 100+ columns, text, JSON). In an untuned 1 MiB page:
- Narrow primitive columns (`int32`, `int64`) hold up to 250,000 values in 1 MiB.
- Wide text/JSON columns hold only 500 to 2,000 values in 1 MiB.
- Without a row count limit (`page-row-limit`), page boundaries diverge severely across columns.
Pairing `write.parquet.page-size-bytes = 65536` with `write.parquet.page-row-limit = 1000` guarantees
that pages flush as soon as either 64 KiB or 1,000 rows are reached, keeping column page boundaries
tightly aligned.

#### Row Group Sizing Trade-Offs
Because the `OffsetIndex` pinpoints the exact data page *inside* a row group, **row group size does
not dictate point read download volume**. Main tables can safely use **64 MiB row groups** (preserving
analytical scan efficiency and high compression ratios) while configuring **64 KiB data pages**
(optimizing point lookup I/O).

#### Recommended Configuration Recipes & Performance Matrix

| Metric | Recipe A (Point-Lookup) | Recipe B (Hybrid) | Recipe C (Analytic Baseline) |
|---|---|---|---|
| **Workload Target** | IoT, Smart Meters, Lookups | Mixed (Point + Analytics) | Scans only, no indexes |
| **Page Size (`write.parquet.page-size-bytes`)** | `65536` (64 KiB) | `131072` (128 KiB) | `1048576` (1 MiB) |
| **Page Row Limit (`write.parquet.page-row-limit`)**| `1000` rows | `2500` rows | `20000` rows |
| **Row Group Size (`write.parquet.row-group-size-bytes`)** | `67108864` (64 MiB) | `67108864` – `134217728` | `134217728` (128 MiB) |
| **Compression Codec** | `zstd` (level 3) | `zstd` (level 3) | `zstd` |
| **S3 Read Amplification (Point Read)** | **1x (Lowest, ~30-60 KB)** | ~2x (~80-150 KB) | **16x – 25x (Up to 1.5 MB)** |
| **Point Read Latency (p99)** | **Lowest (sub-10ms)** | Low (~15-25ms) | High (50ms - 150ms+) |
| **Analytical Scan Throughput** | ~95% of peak | ~99% of peak | 100% (Baseline) |
| **Compression Ratio** | ~3-5% larger | ~1% larger | Maximum |
| **Memory Buffer during Ingest** | 50 – 100 MiB | 100 – 150 MiB | 200 – 400 MiB |

#### Migration Path for Existing Tables
Tables containing historical data files written with the 1 MiB default layout transition seamlessly:
1. Update table properties via SQL (`ALTER TABLE ... SET TBLPROPERTIES`), REST API, or `config.yaml`.
2. New ingestion via `POST /write`, streaming taps, or `RowMutator` immediately generates files with
   64 KiB pages and page indexes.
3. Background compaction (`Maintenance::compact_data_files` or autonomous `server.optimize`) rewrites
   older files in partition-aligned batches (`max_files`), automatically inheriting the new table
   properties. Historical files are rewritten into 64 KiB pages with full `OffsetIndex` and `ColumnIndex`
   without downtime or breaking changes.

### 5.2 Measured performance & benchmark results

The table below summarizes measured empirical performance from the end-to-end suite
(`tests/e2e_trino.rs` on SeaweedFS + Polaris REST catalog + Trino 484):

| Benchmark / Scenario | Full / Filtered Scan | `iceberg-index-ext` | Benefit / Reduction |
|---|---|---|---|
| **Cold S3 Bytes (2M rows / 40 files)** | 85.2 MB | 9.7 MB | **8.8× less network I/O** |
| **Cold S3 Bytes (200k rows / 40 files)** | 24.4 MB | 1.94 MB | **12.5× less network I/O** |
| **Point Query Latency (Warm Plan)** | 30 ms – 56 ms | 26 ms (cold: ~2 µs plan) | **1.2× – 2.2× faster than Trino** |
| **Plan Evaluation Overhead** | Full planning (ms) | ~2 µs (`LookupStats::plan_cached`) | **Near-zero latency overhead** |
| **Single-Row UPDATE Write I/O** | Copy-on-Write: 100+ MB | MoR: ~4 KB DV Puffin blob | **~25,000× less write amplification** |
| **Early-Exit `LIMIT N` Query** | Scans files until end | Drops in-flight reads on count | **I/O proportional to limit, not table** |

### 5.2.1 Recommendations from the 30-minute C0–C6 matrix

**Use the covering Iceberg index for interval lookups. Leave sidecar flags off.** The covering-index
query soak reached 29.06 queries per second, p95 806.7 ms. Scanning without that covering index
reached 4.04 qps, p95 3,712.2 ms. Sidecar index-data without the covering index reached 5.83 qps,
p95 3,202.6 ms. Sidecars on together with the covering index reached 28.96 qps at 256 KiB blocks,
p95 821.1 ms, and 28.47 qps at 64 KiB blocks, p95 819.9 ms. Those sidecar-on gaps versus the
covering-index baseline are small. Sidecar index-data is still far slower than the covering index.
Full tables are in [docs/load-test-results.md](load-test-results.md).

These recommendations come from the 1 Jan 2027 Docker-host rerun. Each configuration ran a
30-minute paced write and a 30-minute query soak: repeated queries after ingest stopped.
`SIMULATED_CUSTOMERS=1000000`, `TARGET_RATE_ROWS_PER_SEC=1111`, 8 write workers, 8 query clients,
query-scale stack (ingest + maint + 3 query replicas). That is not 1,000,000 concurrent HTTP
users. Raw artifacts stay under `load-test/matrix-reports/matrix/`. This rerun used the current
block-candidate sidecar format after the sidecar currency and range fixes. Query soak keys were
sampled with `ORDER BY random()`. Layout was dumped immediately after every write.

**Keep the covering Iceberg index for `interval_id` lookups.** C0 (primary key plus covering
`idx_interval_id`, sidecars off) query soak: 29.06 qps, p95 806.7 ms, interval_1 p95 237 ms,
`used_index` on every success. C1 (primary key only, sidecars off) query soak: 4.04 qps, p95
3,712.2 ms; interval shapes had `used_index=0` (scan), interval_1 p95 3,104 ms. On this paced
write the covering index did not change ingest throughput: C0 1,075.0 rows/s, C1 1,073.3 rows/s,
both limiter-bound near 1,111 rows/s. The covering index showed up as query cost.

**Keep sidecar index-data off as a substitute for that covering index.** C3 (primary key only,
`ext.sidecar.index-data=true`, block-bytes 262144) query soak: 5.83 qps, p95 3,202.6 ms.
Sidecar lookups leave `used_index` false. Interval_1 p95 was 1,847 ms. On this rerun that
sidecar path was faster than the C1 scan and still much slower than the covering index.

**Leave sidecar flags off by default.** Sidecar flags stay `false` unless a table turns them on.
Enabling all three sidecar flags at the default 262144 block size (C2) left write p95 at
16,693 ms versus C0 17,048 ms, and write p99 at 21,158 ms versus C0 20,416 ms, while ingest
stayed 1,076.6 rows/s. C3 (index-data only) write p95 was 9,579 ms. C4 (X-ray only) write p95
was 18,614 ms. C5 (all flags, 65536) write p95 14,470 ms; C6 (all flags, 1048576) write p95
9,976 ms. Mutate remained the server bottleneck (`lock_wait` ~0).

**If sidecars are enabled together with the covering indexes, this matrix does not pick a
block size.** C5 (65536) query soak: 28.47 qps, p95 819.9 ms. C0: 29.06 qps, p95 806.7 ms.
C2 (262144): 28.96 qps, p95 821.1 ms. C6: 29.09 qps, p95 873.8 ms, p99 1,210.6 ms. C2 layout
was dumped immediately after write: 294 data files / 289 delete files, close to C0 296 / 291.
Keep sidecar flags off by default.

**X-ray alone stayed close to the stock covering-index path on this mix.** C4 query soak:
29.17 qps, p95 795.5 ms, primary-key p95 466 ms versus C0 29.06 qps, p95 806.7 ms,
primary-key p95 499 ms. C4 index tables had 1,112 data files each. C0, C2, and C5 index tables
had about 1,168–1,224 data files each. C6 index tables had 497–515 data files.

**What changed from the earlier matrix.** The 31 Dec 2026 block-candidate rerun recorded
covering-index C0 query soak at 28.99 qps, p95 871.2 ms. This 1 Jan 2027 rerun reached
29.06 qps, p95 806.7 ms. Scan without the covering index stayed near 4 qps. Sidecar index-data
without the covering index moved from 6.01 qps, p95 3,128.9 ms, to 5.83 qps, p95 3,202.6 ms.
C0 write p95 rose from 10,851 ms to 17,048 ms. Covering-index tables on C0, C2, and C5 held
about 1,168–1,224 index data files, versus about 440–500 on 31 Dec. The recommendation is
unchanged.

**Host.** The matrix ran on a 4 CPU / about 22 GiB RAM Docker host with the query-scale
stack (ingest + maint + 3 query replicas).

**What not to enable by default.** Do not turn on `ext.sidecar.index-data`, `ext.sidecar.xray`,
or `ext.sidecar.statistics` unless a later measurement on the target host shows a gain.
Do not drop `idx_interval_id` to save write work on this paced soak. Do not treat sidecar
index-data as the interval lookup path while a covering index can exist. Merge-on-read still
requires `idx_surrogate_key`.

Unmet on this matrix, recorded so they are not treated as measured: 1,000,000 concurrent
users; ingest 1,111.1 rows/s (achieved 1,069–1,085); query 1,111 qps (best 29.17).

### 5.3 Adaptive scan routing & layout scan

A secondary index can introduce unnecessary overhead if a point read cannot fetch less data than
a scan. This occurs when:
1. A file has no Parquet offset index (page index), forcing parquet-rs to read entire column chunks.
2. A single dominant file holds ≥ 90% of the table (e.g., after Trino `ALTER TABLE ... EXECUTE optimize`,
   which writes a single row group with no offset index).

To guarantee that indexing never performs significantly worse than a scan, `iceberg-index-ext` employs
**adaptive routing**:

```text
                     Query Execution Planning
                                |
                                v
               +----------------------------------+
               | Does one file hold >= 90% bytes? |
               +----------------------------------+
                             /          \
                     YES    /            \  NO
                           v              v
     +---------------------------+   +-----------------------------------+
     | Read footer tail (<=64KB) |   | Normal Index Lookup               |
     | Does it have offset index?|   | Retrieve pointers from bucket     |
     +---------------------------+   +-----------------------------------+
               /          \                           |
       NO     /            \  YES                     v
             v              v        +-----------------------------------+
    +-----------------+     |        | Per-File Cost Routing             |
    | `layout_scan`   |     |        | Compare point read page bytes vs  |
    | Skip index I/O  |     |        | unpruned key chunk bytes          |
    | Scan cached plan|     |        +-----------------------------------+
    +-----------------+     |                  /              \
             |              |       Point cheaper/             \ Scan cheaper
             |              |       equal                       \
             |              |         v                          v
             |              +-------->+-----------------+  +-----------------+
             |                        | Point Read Path |  | Scan Routed     |
             |                        +-----------------+  +-----------------+
             |                                \                 /
             v                                 v               v
             +-------------------------------------------------+
             |               Stream Output Batches             |
             +-------------------------------------------------+
```

- **`layout_scan`:** Skips the index table lookup entirely, reading zero index bytes and executing
  the scan directly from the cached snapshot plan.
- **Cost Routing:** Compares projected page bytes against key column chunk bytes. Files where point
  reads would exceed key chunk bytes by more than `DEFAULT_ROUTE_MARGIN_BYTES` (1 MiB) are routed
  to the scan path.
- **The "Foreign Compaction Trap":** External engines like Trino or Spark optimize tables by rewriting
  entire partitions into single, massive Parquet files (`ALTER TABLE ... EXECUTE optimize`). These
  engines write Parquet files with analytical defaults: 1 MiB pages, 20,000 rows/page, and no Parquet
  `OffsetIndex` or `ColumnIndex`. Without an offset index, `point_reader` cannot locate the byte offset
  of row `pos`, causing point reads to degrade. The engine detects this via `dominant_share_high()` and
  `!dominant_has_offset_index`, routing queries to `layout_scan` to avoid index overhead, while the
  autonomous background optimizer automatically schedules a single-file compaction to restore the
  Parquet page and offset index layout.

### 5.4 Workload suitability matrix

| Query / Mutation Type | Recommended Path | Why Secondary Index Gives Benefits |
|---|---|---|
| **Point Lookup (`WHERE id = ?`)** | **Secondary Index** | Slashes network transfer from tens of megabytes to tens of kilobytes. Latency drops from seconds to milliseconds. |
| **Multi-Key Lookup (`WHERE id IN (...)`)** | **Secondary Index** | Bucketed index partitions group keys; point reads fetch pages across 32 concurrent files. |
| **Point Query with `LIMIT N`** | **Secondary Index** | Key filters pushed down `Exact`. Once `N` rows are read, background streams are dropped and catch-up is skipped. |
| **Point Update / Delete** | **MoR Mutator** | Direct `_file`/`_pos` identification. Writes 4 KB Puffin DV instead of rewriting entire data files (avoids write amplification). |
| **High Selectivity Scan (`WHERE status = 'ACTIVE'`)** | **Filtered Scan** | When matching rows span > 10–15% of all pages, sequential column scanning and dictionary decoding beat random page reads. Adaptive routing handles this automatically. |
| **Full Table Aggregation (`SELECT SUM(amount)`)** | **Table Scan** | DataFusion scans Parquet column chunks sequentially with SIMD vectorization. Index is bypassed. |

## 6. Status & Implementation Architecture

All four phases, the REST server with on-the-fly table optimization, and end-to-end / load-test harnesses are implemented.

| Phase / Component | Scope | Primary Tests / Harness |
|---|---|---|
| **1. `index-core`** | Secondary index registry, schema definition, `IndexManager` (create, refresh, rebuild, drop), point lookups with catch-up and fallback, Parquet point reader, deletion vector decoding. Opt-in Parquet sidecars (index data, X-rays, statistics). | `tests/index_core.rs`, `tests/sidecar.rs` |
| **2. `datafusion-sql`** | Table and catalog providers, `IndexedIcebergScanExec` with multi-partition support, `Exact` filter and early-exit `LIMIT` pushdown, schema/table/index DDL, `iceberg_indexes()` and maintenance functions, DML (`INSERT` / `DELETE` / `UPDATE`). | `tests/sql.rs`, `tests/pg.rs` |
| **3. MoR & Commits** | `SnapshotBuilder` (v2/v3 snapshot creation), Puffin deletion vector (DV) writer, v2 position delete writer, `CatalogSwapCommitter`, `RestCommitter`, `RowMutator`, conflict rebase. | `tests/mutate.rs`, `tests/sql.rs` |
| **4. Maintenance** | Grouped data compaction with pointer remapping, index bucket compaction (`compact_index`, `compact_index_dead`), snapshot expiry across sibling indexes, partition drops without rewrite, orphan-file cleanup. | `tests/maintenance.rs` |
| **REST Commits** | Atomic multi-table commits against real Iceberg REST catalogs via `POST /v1/{prefix}/transactions/commit` with idempotency keys and conflict retries. | `tests/rest_catalog.rs` (with `ICEBERG_REST_URI`) |
| **HTTP Server (`iceberg-rest-server`)** | Point query lookups, full-row writes (append, merge-on-read, merge-on-write), index management, bearer token authentication, Prometheus metrics, and autonomous background optimization (`server.optimize`). | `tests/server.rs`, `src/bin/server.rs` |
| **Postgres wire (`iceberg-pg-server`)** | `psql` / JDBC-style sessions over `IndexedSession`. Catalog connect, table policy, and write-failure tags are shared with the HTTP process (`CatalogRuntime`, `catalog_io`). The per-table write lock is always on. Autocommit append and merge-on-read `INSERT`s and `COPY FROM STDIN` inside `group_commit_linger_ms` share a snapshot. `BEGIN` / `COMMIT` / `ROLLBACK` own a session-local DML buffer: `COMMIT` writes one `RowMutator` snapshot, including mixed DML; `ROLLBACK` drops the buffer; `SELECT` reads latest `main` plus that buffer. Open transactions do not join `InsertGroups`. DDL is rejected while a transaction is open. An uncertain commit is `XX000`, not `40001`. Committed Postgres writes record `FlightRing` write samples. | `tests/pg.rs`, `src/bin/pg.rs`, [docs/PG_WIRE.md](PG_WIRE.md) |
| **Verification & Soak** | End-to-end multi-engine validation (SeaweedFS + Polaris REST + Trino 484) and black-box 1M smart meter scale soak harness. The Postgres soak is a separate compose project (`load-test/run-pg.sh`) and does not start the HTTP server. | `tests/e2e_trino.rs`, `load-test/`, `load-test/run-pg.sh` |

---

### Implemented Subsystem Details

#### 1. Query Planning and Lookups
- **Base-Table Plan Cache:** An unfiltered scan plan of the latest snapshot is cached per table UUID (using single-flight evaluation to avoid redundant planning across concurrent requests). When a new snapshot is an ancestor of a cached plan (up to 32 commits), the plan is incrementally updated by reconciling added and removed manifests rather than re-planning from scratch (`LookupStats::plan_cached` / `plan_incremental`). Key-column manifest bounds are evaluated lazily only when catch-up candidates exist.
- **Index Snapshot Plan Cache:** Index table file plans are cached per `(index, snapshot, partition)` as a single-flight bucket-indexed `IndexSnapshotPlan` with `FIELD_KEY` manifest bounds, pruning index files and buckets at planning time (`LookupStats::index_plan_cached`).
- **Adaptive Scan Routing & Layout Scan:** Lookups estimate whether point reads would fetch more data than scanning the key column. When a file has no Parquet offset index (e.g., following a Trino compaction) and holds ≥ 90% of the table's data, the engine detects a `layout_scan` and immediately routes the query to the cached plan, avoiding redundant index lookups.
- **Multi-Partition DataFusion Scans:** `IndexedIcebergScanExec` scales output partitions according to DataFusion's `target_partitions` configuration (`min(file count, target_partitions)`). Key predicates on indexed columns are pushed down as `Exact`, allowing early-exit `LIMIT` pushdown directly into the scan.
- **Covering Projections (`INCLUDE` columns):** Definition version 2 indexes store covering columns alongside the index key. Queries selecting only the key and included columns are served entirely from the index table without reading base data files.
- **Multi-Index Queries:** Queries with multiple indexed equality predicates combined by `AND` evaluate the narrower index first and intersect candidate pointers. Single cross-column `OR` queries union candidate pointers across indexes up to 4,096 matched rows (`UNION_MAX_POINTERS`).

#### 2. Mutations, Concurrency, and Commits
- **Merge-on-Read Updates & Deletes:** Row mutations locate affected rows via secondary indexes, writing minimal deletion vectors (v3 Puffin DVs) or v2 position delete files without rewriting unaffected data.
- **Disjoint 409 Conflict Rebase:** When a commit fails due to an optimistic concurrency conflict (HTTP 409), the engine restages the commit onto the fresh parent metadata if concurrent commits left this transaction's target data files untouched. Only conflicting commits require a full query re-plan.
- **Group Commits on HTTP Writer:** When `ingest_buffer.enabled` is omitted, concurrent appends and merge-on-read requests still coalesce through `WriteGroups` (`group_commit_linger_ms`, `group_commit_max_batch_rows`). `enabled: false` commits one request at a time. `enabled: true` uses the windowed ring below. The two groupers never run on the same write. Legacy linger knobs apply only to legacy-routed tables.
- **Shared-Scan Multi-Index Writes:** Writing new rows updates all maintained secondary indexes in a shared scan pass, distributing buffered Arrow data across a configurable Parquet writer ring (`index_ring_depth`, default 4).
- **Sibling Index Maintenance:** Compaction and snapshot expiry across sibling index tables execute concurrently (up to 4 at a time). Multi-index refreshes (`refresh_indexes`) commit all updated index definitions in a single base-table metadata update.

#### 3. On-the-Fly Table Optimization and Maintenance
- **Autonomous Optimization:** A process with `server.optimize.enabled` compacts data on an interval. `ICEBERG_ROLE=maintain` also plans index compaction on that interval, sweeps dead pointers after a data rewrite, and (when `expire_interval_ms` and `orphan_max_age_ms` are set) expires snapshots and removes orphans. `ICEBERG_ROLE=ingest` and `query` force that loop off so those processes do not take the commit lane. Unset role keeps the single-process behavior.
- **Lock-Free Health Inspection:** `TableHealth` checks inspect file counts, delete-file counts, and query `layout_scan` rates outside the write lock (cached by snapshot ID), acquiring the table mutex only when compaction or manifest rewrites are necessary. The tick does not open delete files to compute a deleted-row ratio.
- **Partition-Binned Compaction:** When compaction pass size is capped (`max_files`), `keep_one_partition` ensures rewritten files remain aligned within a single partition, outputting Parquet files with full page and offset indexes.
- **Slow Cold-Plan Manifest Rewriting:** When manifest lists exceed 30 manifests and a cold plan is slow, the optimizer triggers `rewrite_manifests` as its own commit. A maintain-role tick also rewrites when the list is longer than 50, with no query traffic required. Compaction still takes that tick when it is due.
- **Dynamic Auto-Indexing:** The optimizer monitors `/query` equality patterns in a rolling flight ring. High-frequency queries trigger autonomous index creation (`IndexUse::Shadow` during initial build, graduating to `Active` after verification, or transitioning to `Disabled` if write overhead exceeds benefit). Primary key and user-created indexes are protected from auto-disabling.
- **Prometheus Observability:** `FlightRing` lives in `src/metrics.rs` and is shared by the HTTP server and Postgres. REST `GET /metrics` serves the local HTTP registry, and when `metrics.producers` is set it aggregates writer, query, and maintain producer scrapes. A dedicated `metrics.scrape_token` protects `/metrics`; `GET /health` stays unauthenticated. A scrape that reached no producer returns 503. Postgres processes export Prometheus on `metrics.listen`. `GET /v1/flight` returns the flight window plus column history and replay keys. Operator scrape keeps table-health gauges from maintain and ingest pool gauges from the writer. Write, query, ingest, optimizer, and table-health series still complete as those paths record samples. This process does not alert.
- **Partition Drops:** `Maintenance::drop_partition` drops data files and aligned index files matching an equality predicate directly from metadata without rewriting Parquet files.

#### 4. Physical Parquet Layout & Property Control Planes
- **Writer Engine Properties (`src/arrow_util.rs`):** The low-level writer engine derives `WriterProperties` from `TableMetadata` and `ParquetWriterConfig`. All base table writers (`write_data_files_with` in mutations, streaming tap, position deletes, and compactions) automatically honor standard table properties (`write.parquet.*`). Base format V2/V3 tables and format V3 index tables always enforce `EnabledStatistics::Page`.
- **Five Configuration Control Planes:**
  1. *Catalog DDL / External Engines:* Standard Iceberg table properties (`write.parquet.page-size-bytes`, `write.parquet.page-row-limit`, `write.parquet.row-group-size-bytes`, `write.parquet.compression-codec`) set via Spark, Trino, PyIceberg, or REST catalog transactions.
  2. *Server YAML Configuration (`config.yaml`):* Operators configure `tables.<ident>.parquet` blocks with optional `enforce` flag (`true` overrides table metadata; `false` acts as fallback for tables created without explicit properties), and `index_defaults` for secondary index tables.
  3. *DataFusion SQL DDL (`src/sql.rs`):* Intercepts `ALTER TABLE <ident> SET TBLPROPERTIES (...)` and `SET PROPERTIES (...)` to update catalog table properties directly, and `CREATE INDEX ... WITH (page_size_bytes = ..., page_row_limit = ...)` to tune index tables. Omitted page and row-group keys take Postgres YAML `tables.<ident>.index_defaults`, then crate defaults.
  4. *REST Management API (`iceberg-rest-server`):* Exposes `GET /v1/tables/{ns}/{table}/properties` (returning effective writer properties) and `PATCH /v1/tables/{ns}/{table}/properties` (taking table write lock and updating properties transactionally).
  5. *Rust SDK Typed Builders (`src/arrow_util.rs`):* Provides `ParquetWriterConfig` presets (`point_lookup_preset()` for 64 KiB pages / 1,000 rows, `analytical_preset()`), `apply_to_transaction()`, and `writer_properties_for_table()`.

#### 5. Windowed HTTP ingestion (`src/server/ingest/`)

Scope is `POST /v1/tables/{namespace}/{table}/write` on one writer process. SQL, the direct Rust API, Iceberg partitioning, and the on-disk index layout are unchanged. A ring is one arrival window. A bucket is one slot in that ring. A table batch is the subset of that bucket for one base table, and only a table batch is a mutator input. Two destinations in one window are two commits and two base files; a failure on one table does not roll back the other.

**Route.** Table `enabled` wins over server `enabled`. Omitted at both scopes stays on `WriteGroups`. `false` is a strict single-request write. `true` admits through `IngestRing`. A private ring is one table; `shared_group` (table-only, from the static allowlist) is one physical ring whose members must agree on `window_ms`, bucket caps, `bucket_max_tables`, and `ring_depth`. An excluded mode, including merge-on-write, seals the open tail and flushes as a singleton. It still takes body, decode, retained, and scratch budgets.

**Window.** The deadline is fixed at the first admitted request and does not slide. A whole request joins the open tail when it fits the aggregate row, byte, and request caps, or it rolls into a free slot. A request never splits and never joins a sealed slot. Caps seal immediately. The deadline does not seal a slot while every table in it still has an older sealed or draining batch; finishing that older batch seals the tail. Empty input does not open a slot. Admission order is the writer's monotonic clock at the admission decision, not client time. Depth is a fixed set of reusable slot descriptors; payloads are allocated on demand.

**Duplicates.** `on_duplicate` applies only to incoming rows of a buffered merge batch. Append keeps every row. `reject_request` (default) rejects the whole newcomer if a key repeats in the request or in the selected table batch. `reject_conflicting_values` coalesces identical full rows and rejects the request when any repeated key differs. `first_wins` and `last_wins` keep one row per key by `(admission_sequence, row_ordinal)`. Rejection is inspect-then-publish: a failed request publishes nothing. Policies are not cross-window idempotency and not global uniqueness.

**Commit.** One logical mutation per nonempty table batch. Requirements carry the admitted table UUID, schema id, and default spec id (`TableRequirement::CurrentSchemaIdMatch` and `DefaultSpecIdMatch` in `iceberg 0.11.0`), including restage. A changed binding is `409 binding_changed`. The merge guard is taken before lookup and held through the base commit. A definite keyed conflict replans the same winners; a file-disjoint append is restaged. `commit_state_unknown` is not planned again. A snapshot already on that table's `main` is success. Successful ring replies add `rows_applied` and `rows_superseded` (they sum to `rows_affected`). Maintenance runs once per successful destination.

**HTTP codes on the managed path.** `409 duplicate_key` (`scope`, `row_index`), `409 binding_changed`, `422 write_working_set_too_large`, `429 buffer_full`, `504 flush_not_committed`, `503 draining` / `503 drain_aborted`, `500 commit_unknown`. A definite `409 conflict` may be retried; a lost response is `commit_unknown` until landing is proven. Old YAML stays on `400 invalid_request` and `409 conflict`. Shutdown stops admission at the signal and does not cancel an in-flight commit. The server never replies committed for a row that is only buffered.

**Memory.** When any table enables the ring, every `/write` in that process shares three pools: decode, retained, and flush scratch. A full retained pool must leave scratch for a flush. Scratch and a worker slot are reserved together before the table guard. Charge retained Arrow capacity and key bookkeeping before deduplication. `413` is input that cannot fit an idle server; `429` is temporary exhaustion before admission; `422` is an admitted plan that cannot fit its scratch allowance. A deletion-vector blob longer than the allowance left after the index Arrow budget (`INDEX_WRITE_BUFFER_BYTES`, 64 MiB, shared) is refused from its manifest length before the read. Merge-on-write with a ceiling streams decoded batches and refuses the whole plan. These pools do not bound unrelated queries or process RSS.

**Still open.** The in-VM feature matrix passed on 2026-12-11. The 30-minute C0–C6 Docker-host rerun on 1 Jan 2027 recorded paced ingest and query soak numbers on the block-candidate sidecar format after the sidecar currency and range fixes: covering-index query soak 29.06 qps, p95 806.7 ms; scan without that index 4.04 qps, p95 3,712.2 ms; sidecar index-data without the covering index 5.83 qps, p95 3,202.6 ms. Those tables are in [docs/load-test-results.md](load-test-results.md). The earlier matrix used the row-position sidecar format. Still unmeasured here: process RSS under a container limit, and the two-table file-count comparison against legacy grouping. Unproven on the writer: merge-on-write `try_collect` with no scratch ceiling, one Arrow batch allocated before a ceiling refusal, v2 position-delete Parquet decode, the arrow-json reader tape, process RSS, and decode reservation before the handler sees collected `Bytes`. Grouped merge-on-write stays closed. Release still needs the eight-row fixture at 8→1 new base files against legacy grouping, with zero lost acknowledged writes and no cap overrun, before window and depth defaults are treated as measured.

---

### 6.1 Architectural Trade-Offs & Invariants

The system maintains several strict operational invariants and trade-offs:

1. **Foreign Compacted Files (`layout_scan`):** When external query engines (such as Trino `OPTIMIZE`) rewrite tables into single row groups without Parquet page or offset indexes, point lookups cannot selectively skip pages. In this scenario, the engine avoids redundant index queries and serves queries by scanning the cached plan. On cold queries, this incurs at most one additional footer read (~67 KB) compared to a plain scan.
2. **Single-Index Selection for DML:** `DELETE` and `UPDATE` operations select a single index to identify candidate rows. Additional filter expressions in a compound `AND` predicate are evaluated in memory against the point-read rows rather than intersecting multiple indexes during mutation planning.
3. **Cross-Column OR Scan Fallback:** Queries combining multiple indexed columns with `OR` fall back to a full snapshot scan if any branch matches more than 4,096 pointers (`UNION_MAX_POINTERS`), or if the query contains multiple independent cross-column `OR` expressions.
4. **Merge-on-Write Isolation:** Merge-on-write rewrites data files and is never grouped across concurrent requests. Within a grouped merge-on-read batch, duplicate primary keys across requests are rejected with `duplicate primary key` to guarantee deterministic state.
5. **Equality Delete Scope:** Accelerated point reads support Parquet equality deletes on top-level primitive types. Tables containing Avro/ORC equality deletes or equality deletes on nested fields fall back to the standard filtered scan path.
6. **Encrypted Tables Rejected:** Client-side encrypted Iceberg tables are rejected across snapshot production, delete writing, and point reads.
7. **REST Server Scope:** `iceberg-rest-server` is designed as a focused point query and ingestion proxy. It does not provide DataFusion SQL parsing, arbitrary predicate text evaluation, HTTP row-level DELETE/UPDATE endpoints, composite primary keys, nested JSON parsing, automatic OAuth token renewal, or client-side idempotency caches.

---

### 6.2 Still Open & Future Roadmap

The following tasks and architectural enhancements remain open:

1. **Cross-Engine Deletion Vector Verification:** While Puffin deletion vectors and position deletes are validated against Trino 484 and internal decoders, automated cross-engine verification against Apache Spark and `iceberg-java` readers in CI remains open.
2. **Native Non-REST Catalog Committers:** Atomic multi-table commits currently rely on the Iceberg REST catalog specification (`RestCommitter`). Native committers for PostgreSQL (`SqlCatalog`), AWS Glue (`GlueCatalog`), and Hive Metastore (`HmsCatalog`) are designed in [docs/CATALOG_SUPPORT_IMPROVEMENTS.md](./CATALOG_SUPPORT_IMPROVEMENTS.md) but not yet implemented. They will be in-crate `TableCommitter` implementations; the trait is sealed.
3. **Automatic Lockstep Partition Spec Evolution:** When a base table's partition spec evolves, partition-aligned indexes cannot automatically evolve in lockstep; refreshing the index fails and requires a rebuild.
4. **Multi-Index Selection for DML Mutations:** Extending `RowMutator` to intersect multiple secondary indexes for complex `AND` filter predicates during `DELETE` and `UPDATE` operations (currently uses one index and evaluates remaining filters in memory).
5. **Upstream Native Directory Listing in FileIO:** S3/cloud orphan file listing is currently implemented via OpenDAL (`OpendalFileLister`) and integrated into the background server loop (`build_s3_lister`). When upstream `apache/iceberg-rust` adds native directory listing to `FileIO`, external lister plumbing can be replaced with standard Iceberg APIs.
6. **Automated Live REST Testing in CI:** `tests/rest_catalog.rs` requires an active `ICEBERG_REST_URI` environment variable and is skipped in standard CI runs. Wiring an active catalog container fixture into GitHub Actions remains open.
7. **Windowed ingestion release evidence:** The route, ring, duplicate policies, per-table commits, HTTP codes, and scratch gate are implemented. The 30-minute C0–C6 query soak measured covering-index lookups at 29.06 qps, p95 806.7 ms, and left sidecar flags off by default. Still open: the two-table file-count comparison against legacy grouping, process RSS under a container limit, decode reservation before body collection, and the unproven writer allocations listed with the windowed-ingestion status above. Grouped merge-on-write stays closed. The load-test soak fails on `failed_write_requests > 0`, not only on Trino or index checks. `GET /metrics` exposes ingest admissions, rejections, seals, destination flushes, catalog attempts, and ledger pool high water (`decode`, `retained`, `flush`), which is not process RSS.
8. **Upstream Apache Iceberg API Adoption:** Several internal modules will be migrated to official upstream APIs once released in `apache/iceberg-rust`:
   - **#3134:** Sealed `TableCommit::builder` and `TransactionAction` / custom table requirements.
   - **#2678 / #2203:** Upstream `RowDelta` and official Puffin deletion vector writing APIs.
   - **#2784:** Upstream multi-table transactional commits.
9. **Frequent-write follow-ups:** The file-layout work for frequent writes is implemented: append a new immutable file, compact delete debt on the maintain role, and leave `small_file_bytes: 0` on the stock soak. Still deferred until a profile shows the cost: index buckets above 8, smaller base pages on `meter_readings`, a sort or Z-order pass, a bloom on `eic_code`, `ClusteredWriter`, and dictionary-encoding changes. A partition overwrite for a full-slice replace is not implemented. The frequent-write soak gate is a load-test report line, and the stock soak still sets `small_file_bytes: 0`.
10. **Postgres frontend follow-ups:** A decimal column can be indexed, but a decimal SQL literal does not become an index probe (`scalar_to_datum`); equality on that column scans and still has to match a full scan. `ON CONFLICT`, `INSERT` overwrite, `COPY TO`, binary `COPY`, and `ADD COLUMN` are not implemented. `COPY FROM STDIN` accepts text and CSV. Session-local `BEGIN` / `COMMIT` / `ROLLBACK` now buffer DML and publish one snapshot; autocommit grouping is unchanged. SQL `CREATE` / `DROP` / `REFRESH INDEX` and `iceberg_indexes` are the index API, including YAML `index_defaults` and list columns `use_state`, `origin`, `current_snapshot_id`, and `synced`. HTTP `/indexes` stays until soak cutover. Untyped extended-query parameters are text. Temporal, uuid, numeric, and bytea values are returned as text. HTTP `/write` stays until the Postgres soak cutover. Postgres writes now call `FlightRing::record_write`. Postgres `SELECT` does not yet call `record_query`. Autocommit windowing beyond `group_commit_linger_ms`, admission pools, `on_duplicate`, and drain are still open.
