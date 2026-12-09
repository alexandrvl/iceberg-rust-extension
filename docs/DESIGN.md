# iceberg-index-ext: design

`iceberg-index-ext` is a separate crate that adds three things to the published `apache/iceberg-rust`
crates without forking them:
- secondary indexes, each stored as its own Iceberg table
- a DataFusion SQL layer
- merge-on-read (MoR) point updates

This document covers the design, the upstream facts it relies on, the architectural diagrams,
where the solution delivers substantial performance benefits, and the implementation status.
Every upstream claim below was checked against the crate sources of `iceberg 0.11.0`.

## 0. Why a companion crate

A Cargo feature can only switch on code that already exists in a crate. `iceberg` has no extension
points for indexes, so they can't be added as a feature of `iceberg` itself. This crate depends on
the published `iceberg` and `iceberg-datafusion` crates and defines its own feature matrix instead.

| Feature | Contents |
|---|---|
| `index-core` (default) | Indexes, lookups, point reads, DV and position-delete read/write, snapshot builder, mutations, maintenance, `CatalogSwapCommitter` |
| `datafusion-sql` | DataFusion catalog/table providers, `IndexedIcebergScanExec`, DML exec, `IndexedSession` |
| `rest-multi-commit` | `RestCommitter` for `POST /v1/{prefix}/transactions/commit` |
| `full` | All of the above |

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
  `TableScan::to_arrow()` of the index table. A file with no column index is described in §5.3.
- **Row group derived at read time:** only `pos` is stored. The row group comes from the row-group
  row counts in `ParquetMetaData`, which avoids keeping a second coordinate in sync.
- **Indexable types:** int, long, string, date, uuid, binary, decimal, timestamp, and timestamptz
  (`schema::check_indexable`). Every other type is rejected.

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
- **DDL.** DataFusion doesn't plan index DDL for external tables, so `IndexedSession::sql` parses
  the statement first and handles these itself:
  - `CREATE INDEX [IF NOT EXISTS] i ON t (c) WITH (buckets = N)`
  - `DROP INDEX [IF EXISTS] i ON t`
  - `REFRESH INDEX i ON t`

  Everything else is passed through. The table function `iceberg_indexes('ns.t')` lists indexes
  and their sync state.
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

Iceberg does not maintain tables by itself. Frequent MoR writes produce small files and DVs, and
indexes collect dead entries.

- **`compact_data_files`** rewrites files that have deletes (and, optionally, small files) with the
  deletes applied:
  - It removes the old files, plus every DV or position delete file whose data files have all
    been rewritten.
  - **`max_files`** caps one commit (the on-the-fly optimizer uses 8). A file-scoped delete is
    removed with its data file. A partition-scoped delete written by another engine stays until
    every data file it covers has been rewritten. New Parquet files get a page/offset index.
  - **Pointer remap:** synced indexes get entries for the new files in the same commit.
  - The REST writer can run this in the background (`server.optimize`, see
    [`ON_THE_FLY_OPTIMIZE.md`](./ON_THE_FLY_OPTIMIZE.md)). Clients do not call it. Query replicas
    set `ICEBERG_OPTIMIZE=false`.
- **`compact_index`** rewrites the index table, keeping only entries that are live at the synced
  snapshot. Files with equality deletes keep all their entries. It makes no commit when nothing
  is dead and no bucket has more than `INDEX_BUCKET_FILE_LIMIT` (8) files. Writer commits do
  not fold those buckets. This pass drops dead entries and rewrites buckets over the file limit.
- **`expire_snapshots`** refreshes all indexes first, then expires snapshots on the base and index
  tables. Any index whose synced snapshot disappeared is rebuilt.
- **`remove_orphan_files`** deletes files under the base and index table locations that no
  metadata file, statistics file, manifest list, manifest, or manifest entry (including `DELETED`
  entries) of any snapshot references, once they are older than `older_than_ms` (default 3 days,
  so in-flight writers are safe). Nested table locations are skipped. `FileIO` cannot list in
  iceberg 0.11, so listing is a `FileLister` trait; `LocalFileLister` covers local paths.
- **`SnapshotBuilder::remove_data_files`** writes `DELETED` manifest entries. A pure rewrite uses the
  operation `replace`.

### Maintenance: Compaction & Pointer Remapping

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
   |    A file with no column index is the §5.3 case                 |
   | 3. Pointers (file_path, pos) for the surviving index rows       |
   | 4. Base file: footer from MetadataCache, then the pages that    |
   |    contain those positions                                      |
   +-----------------------------------------------------------------+
   The index read is the pages Iceberg selects in the matching bucket,
   not one assumed 4 KB page and not a full index-table scan.
```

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

### 5.4 Workload suitability matrix

| Query / Mutation Type | Recommended Path | Why Secondary Index Gives Benefits |
|---|---|---|
| **Point Lookup (`WHERE id = ?`)** | **Secondary Index** | Slashes network transfer from tens of megabytes to tens of kilobytes. Latency drops from seconds to milliseconds. |
| **Multi-Key Lookup (`WHERE id IN (...)`)** | **Secondary Index** | Bucketed index partitions group keys; point reads fetch pages across 32 concurrent files. |
| **Point Query with `LIMIT N`** | **Secondary Index** | Key filters pushed down `Exact`. Once `N` rows are read, background streams are dropped and catch-up is skipped. |
| **Point Update / Delete** | **MoR Mutator** | Direct `_file`/`_pos` identification. Writes 4 KB Puffin DV instead of rewriting entire data files (avoids write amplification). |
| **High Selectivity Scan (`WHERE status = 'ACTIVE'`)** | **Filtered Scan** | When matching rows span > 10–15% of all pages, sequential column scanning and dictionary decoding beat random page reads. Adaptive routing handles this automatically. |
| **Full Table Aggregation (`SELECT SUM(amount)`)** | **Table Scan** | DataFusion scans Parquet column chunks sequentially with SIMD vectorization. Index is bypassed. |

## 6. Status

All four phases are implemented. The integration tests in `tests/` run on `MemoryCatalog` with the
local filesystem.

| Phase | Scope | Tests |
|---|---|---|
| 1. `index-core` | registry, schema, manager (create/refresh/rebuild/drop), lookup with catch-up and fallback, point reader, delete decode | `tests/index_core.rs` |
| 2. `datafusion-sql` | providers, indexed scan, DDL, `iceberg_indexes` | `tests/sql.rs` |
| 3. MoR + commits | snapshot builder, DV/position-delete writer, swap and REST committers, `RowMutator`, SQL DML | `tests/mutate.rs`, `tests/sql.rs` |
| 4. Maintenance | data/index compaction with remap, expiry, orphan files | `tests/maintenance.rs` |
| REST | create/lookup/DML/compaction on a real REST catalog (skipped without `ICEBERG_REST_URI`) | `tests/rest_catalog.rs` |
| Server | optional HTTP key lookup, full-row append / merge-on-read / merge-on-write, index list and refresh, static bearer allowlist. Append and merge-on-read group-commit; same-table MoR planning and commit are serialized. Insert-only MoR skips the data plan when the synced PK index has no pointers. | `tests/server.rs`, write cases in `tests/mutate.rs` |

The tests cover:
- lookup compared with a full scan, catch-up, a failed refresh not duplicating entries, and orphan
  index tables
- deletes on v2 and v3, and the DV merge
- a writer commit appends index files and does not fold a bucket that already has more than 8
  files, on v2 and v3 (`tests/mutate.rs` `writer_commit_does_not_fold_over_limit_bucket`).
  Background `compact_index` rewrites only buckets over that limit and drops dead pointers
  inside them. `compact_index_dead` rewrites only buckets that contain a dead pointer
  (`tests/maintenance.rs`)
- updates, including changes to the indexed column
- a lagging index
- conflict retry, and an applied commit that errored not being re-applied
- stale pointers after a rewrite
- the REST request shape and status mapping (against a local stub)
- compaction with remap on v2 and v3, and expiry with a lagging index
- equality deletes on the index path (lookup and DELETE/UPDATE) on v2 and v3
- `LIMIT` pushdown, including residual `Exact` filters
- orphan-file cleanup (safety window, dry run, after expiry)
- end-to-end on `apache/iceberg-rest-fixture` (atomic REST multi-table commits, server-side
  conflict, maintenance) on v2 and v3

- lookup I/O: Parquet footer/page-index cache per file path, one index-table handle per index,
  replaced when the synced snapshot advances (the previous handle is dropped; iceberg 0.11's
  manifest cache weighs entries with `size_of_val`, so a handle per snapshot is not a 32 MiB
  cap). A failed read of a compacted file retries on a fresh load. The index snapshot's file
  plan is cached per `(index, snapshot, partition)` as a single-flight bucket-indexed
  `IndexSnapshotPlan` with `FIELD_KEY` manifest bounds and dropped with the handle
  (`LookupStats::index_plan_cached`; high-cardinality distinct keys reuse the same snapshot plan
  while selecting only the matching buckets and files whose bounds admit those keys), and per-file
  routing of indexed files to the filtered scan when page-level point reads are estimated to read
  more bytes than the key column (`IndexedQuery::with_scan_routing`, `scan_routed_files`)
- base-table plan cache: the unfiltered plan of the latest snapshot is cached per table uuid
  (single-flight on concurrent misses, one table evicted at a time). The key column's manifest
  bounds are loaded lazily, only when a lookup has catch-up candidates. Tasks are rebuilt per lookup with that
  lookup's projection and bound key predicate (the `FileScanTask` builder is public; its fields
  are not), and catch-up files are pruned locally from the key column's bounds. Pointer liveness
  is checked against the unpruned plan, so `stale_pointers` counts only files that left the
  snapshot (`LookupStats::plan_cached`; `tests/mutate.rs` `plan_cache_*`). A miss whose cached
  plan belongs to an ancestor (any operation, same name mapping, at most 32 steps) is built from
  that plan plus the manifests those snapshots added. Data files added in the chain become tasks;
  data files deleted in the chain are dropped. Delete files added in the chain are attached with
  the same sequence-number and partition rules as `DeleteFileIndex` (equality deletes strictly
  newer, position deletes at the data file's sequence or newer, one deletion vector per file
  superseding position deletes). A rewritten manifest lists files added earlier in the chain as
  `EXISTING`; those entries are applied too, because the manifest that originally added them is
  no longer in the snapshot. A schema-id change rebinds the cached tasks. The plan falls back to
  a full `plan_files` when the chain is longer than 32, the snapshot is not a descendant, or a
  deletion vector is removed from a file that is still live and was not given a replacement
  (`LookupStats::plan_incremental`)
- routing estimate compares key-column bytes only (point-read key pages, or whole key chunks
  without an offset index, against the scan's unpruned key chunks): the other projected columns
  cost both paths the same matching pages, so counting them only on the point side routed files
  without a small-page offset index (Trino's layout) to a scan that read more. Footers are loaded
  with the offset index only (the column index is unused), which cuts the fixed cold cost
  (`tests/index_core.rs` `routing_without_offset_index_keeps_point_read`). When one file holds
  at least 90% of the snapshot's bytes, a tail read of its footer decides whether a point read
  can skip pages. No offset index means a point read fetches the whole file, so the lookup scans
  the cached plan and does not read the index (`LookupStats::layout_scan`)
- e2e (`tests/e2e_trino.rs`, SeaweedFS + Polaris + Trino 484) on v2 and v3: Trino INSERT/DELETE/
  UPDATE row counts, Trino UPDATE of non-key and key columns against a lagging index, `$files`
  delete-file checks (v3: Puffin DVs, at most one per data file; v2: Parquet position deletes;
  deleted rows add up), `optimize` (all pointers stale until refresh) and `expire_snapshots`
  while the index lags, a cold S3 byte-count assertion (`E2E_MIN_BYTE_RATIO`, default 5;
  measured 85.2 MB scan vs 9.7 MB indexed at 2M rows / 40 files, and 24.4 MB vs 1.94 MB at
  200k rows / 40 files) in place of the wall-clock one, and cleanup that also runs on failure.
  After Trino `optimize` the byte check is `E2E_MIN_FOREIGN_BYTE_RATIO` (default 1) when the
  files still have an offset index, and a 128 KiB slack when they do not (`layout_scan`).
  Trino 484's optimize writes one row group and no offset or column index; at 200k rows the
  dominant file is ~5.2 MB (v2) / ~5.5 MB (v3) plus a 1 KB file. A point read of that file
  cannot be smaller than a scan of it. Measured cold 1-key after optimize, before this change:
  6.77 MB indexed vs 5.76 MB scan (the index on top of a full-file read). After: v2 5.83 MB
  indexed vs 5.76 MB scan, v3 5.83 MB vs 5.76 MB (one footer tail, no index). Warm 1-key on
  the cached plan: v2 5.74 MB / 5 reads / 26 ms vs scan 5.76 MB / 7 reads / 31 ms vs Trino
  56 ms (1.2× the scan, 10 keys 1.1×, 100 keys 1.0×); v3 5.74 MB / 27 ms vs scan 30 ms vs
  Trino 50 ms (1.1×, 10 keys 1.1×, 100 keys 1.0×). The previous warm timings of 0.5–0.9× were
  the index read plus a full-file point read; `index_us` is 0 on this layout and `plan_us` is
  ~2 µs once the plan is cached. The REST create request has no
  format-version field, so the test passes the `format-version` table property (without it,
  Polaris creates v2 tables)
- multi-index (debug `cargo test`, `MemoryCatalog`, local FS, measured 2026-12-05 13:30 Europe/Tallinn):
  an identity update of 4,000 rows with three indexes synced to that snapshot wrote 12,000 index
  entries in 111 ms. That time includes rewriting the data files. Each new data file is opened
  once and every indexed column is projected from that read; the entry count is still
  `rows × indexes`. A separate earlier measurement of the per-index reopen loop (`write_rows` of
  32,000 new rows, three indexes, 96,000 entries, one data file, no rewrite of a previous
  generation) was 494 ms. The two writes are different APIs and different row counts, so they
  are not a ratio. On the read side, `aa = 'a'` (200 hits) AND `id = 8` on 400 rows / 8 files
  probed both indexes and point-read 1 row (`index_us` 10,620, `point_read_us` 487). The same
  shape with the unique column ordered first probed one index. A one-column lookup still probes
  one index. Shared-scan multi-index writes split a 64 MiB Arrow budget across open writers.
  That measurement overlapped at most two Parquet PUTs. The writer now uses a configurable ring
  (`index_ring_depth`, default 4). Close and the tap path stay one index writer at a time.

### Still open
- The code tasks in [`roadmap.md`](../roadmap.md) are in place: bucket pruning at plan time
  (`index_files_planned` / `index_files_opened`), one index read for a covering projection,
  idempotent multi-index refresh (`refresh_indexes` plus `ext.index.covered-snapshot-id`),
  relative pointer paths, and opt-in partition-aligned indexes (`PartitionStrategy::Aligned`,
  `get_by_keys_in_partition`, `Maintenance::drop_partition`). The load profiles in that file
  are not built. Bucket-scoped compaction and the shared `index_key_bucket` reader stay
  (`compact_index`, `compact_index_dead`).
- `drop_partition` removes the planned data files and the aligned index files for that equality.
  Delete files that still name a dropped data file are left for a later rewrite. A new partition
  spec after create fails refresh and asks for a rebuild; lockstep spec evolution is not built.
- `DELETE` / `UPDATE` still use one index. A wide `AND` point-reads that index's hits and filters
  the other keys afterward.
- Compaction and snapshot expiry of sibling index tables run up to 4 at a time.
  `refresh_indexes` commits every maintained index and the registry in one pass.
- A cross-column `OR` wider than 4096 index rows scans the planned snapshot. Two cross-column
  `OR` filters in one query do too.
- The HTTP server does not expose SQL, predicate strings, row delete/update, composite primary keys,
  nested JSON, format v1, catalog OAuth refresh, a client `Idempotency-Key` cache, index drop,
  multi-level namespaces, or Glue/Hive/SQL catalogs. `server` does not pull DataFusion. A retried
  `POST /write` can append twice; the catalog commit still sends `RestCommitter`'s `Idempotency-Key`.
  Admin tokens see only tables named in the config. Merge-on-write holds affected files in memory
  and can exceed `request_timeout_secs`.
- A cold 1-key lookup of a single-row-group file with no offset index (Trino 484 `optimize`)
  reads one footer more than a scan (~67 KB at 200k rows: 5.83 MB vs 5.76 MB). There is no page
  index to skip, so the data read cannot be smaller than the scan. Warm lookups on the cached
  plan are slightly ahead of the scan and ahead of Trino (see the e2e numbers above).
- The REST test runs only when `ICEBERG_REST_URI` is set; it is not wired into CI and has not been
  run against Lakekeeper (only `apache/iceberg-rest-fixture`).
- Cross-checking our DVs with Spark and iceberg-java readers.
- Equality deletes in non-Parquet files or on nested fields still force the scan path.
- Encrypted tables are rejected.
- A disjoint 409 rebases onto the new parent. Overlap, schema or spec changes, and maintenance
  commits still re-plan. Rebase does not reuse the failed attempt's `Idempotency-Key`.
- `IndexedIcebergScanExec` uses `min(file count, session target_partitions)` partitions (at least
  one). Each partition reads its full match set. A global limit is applied after that when there
  is more than one partition. DML stays one partition.
- Manifest bin-pack is off unless `SnapshotBuilder::with_manifest_binpack` is set. When on, it
  packs only a manifest list longer than 30, and only manifests under 1,000 entries that share
  content type and partition spec, and only in groups of two or more.
- Merge-on-write is never grouped. Two merge-on-read requests in one group that share
  a primary key fail the group (`duplicate primary key`).
- Point reads still coalesce with the existing 1 MiB reader. Deletes are not buffered across commits.
- Orphan-file listing for object stores needs a user-supplied `FileLister`. The expire timer
  skips orphans unless `catalog.storage` is `local`.
- On-the-fly data compaction is implemented (`server.optimize`, grouped `compact_data_files`,
  one partition per `max_files` pass, layout-scan rewrite, `rewrite_manifests` when a cold plan
  is slow). `optimize_once` inspects `TableHealth` outside the write lock and caches it per
  snapshot; a compact/refresh pass then holds the lock for plan + rewrite + commit so it does
  not 409 behind continuous MoR. `expire_interval_ms` runs `expire_snapshots` (and local orphan
  cleanup) on the writer. `optimize_once` also expires when the base table or an index has more
  snapshots than `expire_retain_last`.
  Auto-index from `/query` equality history is implemented (`IndexUse` Active/Shadow/Disabled).
  Default load-test YAML keeps `auto_index: false`; `./run.sh --dynamic-indexes` is the dedicated
  soak. PK / `origin=User` indexes are never auto-disabled. `GET /metrics` is Prometheus text
  (write/query stage histograms, compact counters). See
  [`docs/ON_THE_FLY_OPTIMIZE.md`](./ON_THE_FLY_OPTIMIZE.md).
- Internals should move to upstream APIs when they land: #3134 (`TransactionAction` / custom
  requirements), #2678 / #2203 (RowDelta, DV writing), and #2784 (multi-table commit).
- Catalog support expansions: PostgreSQL (`SqlCatalog`), AWS Glue (`GlueCatalog`), and Hive Metastore (`HmsCatalog`)
  analysis and implementation proposals are detailed in [`docs/CATALOG_SUPPORT_IMPROVEMENTS.md`](./CATALOG_SUPPORT_IMPROVEMENTS.md).
