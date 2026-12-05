# iceberg-index-ext: design

`iceberg-index-ext` is a separate crate that adds three things to the published `apache/iceberg-rust`
crates without forking them:
- secondary indexes, each stored as its own Iceberg table
- a DataFusion SQL layer
- merge-on-read (MoR) point updates

This document covers the design, the upstream facts it relies on, and the implementation status.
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

### Index table `<ns>.<table>__idx_<name>`

| Field | Type | Note |
|---|---|---|
| `index_key` | type of the indexed column | required |
| `file_path` | string | data file of the base table (compresses well with dictionary encoding) |
| `pos` | long | row position in the file (`_pos`) |
| `data_sequence_number` | long | data sequence number of the base file (diagnostics and compaction) |

- **Partition spec:** `bucket(N, index_key)`, with N = 16 by default. A point lookup touches a
  single bucket.
- **Sort order:** `index_key ASC`. Each written batch is sorted before it is split into partitions.
- **Lookup:** a scan of the index table with `index_key IN (...)`, pruned by manifests, buckets,
  and min/max statistics.
- **Row group derived at read time:** only `pos` is stored. The row group comes from the row-group
  row counts in `ParquetMetaData`, which avoids keeping a second coordinate in sync.
- **Indexable types:** int, long, string, date, uuid, binary, decimal, timestamp, and timestamptz
  (`schema::check_indexable`). Every other type is rejected.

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

## 2. SQL layer (DataFusion 54)

- **`IndexedCatalogProvider` / `IndexedSchemaProvider`.** These wrap the `iceberg-datafusion`
  providers and hide the index tables.
- **`IndexedTableProvider`.** Uses an index for `col = lit`, `col IN (..)`, and an `OR` of those.
  When several indexes apply, the one with the fewest keys wins. Otherwise the call is delegated to
  `IcebergTableScan`.
- **`LIMIT`.** Pure key filters on indexed columns are pushed down `Exact` (decided from the index
  definitions when the provider is created); all other filters stay `Inexact`. With only `Exact`
  filters DataFusion passes `limit` to `scan` and `IndexedIcebergScanExec` implements
  `with_fetch`. The lookup re-checks keys exactly, stops point reads once it has `limit` rows
  (dropping the stream cancels in-flight reads), and skips catch-up when it is not needed.
  `Exact` filters the chosen lookup does not serve (a second indexed column, or an index dropped
  after planning) are applied by a `FilterExec` that `scan` adds itself, with the limit above it. `EXPLAIN` shows `IndexedIcebergScanExec`, together with lookup metrics.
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

## 3. Merge-on-read updates

Data files are immutable, so the write strategy decides what a point update costs:
- **Copy-on-write** rewrites whole data files.
- **Equality deletes** are cheap to write, but every later scan pays for them.
- **Position deletes and deletion vectors** record exactly the deleted positions.

The v3 spec allows at most **one DV per data file per snapshot**, so readers never have to merge a
pile of delete files. The spec also forbids adding new v2 position delete files to v3 tables.

The crate writes:
- **v3 tables:** one Puffin file per commit, with one `deletion-vector-v1` blob per data file.
  Any existing DV, and any v2 position deletes for that file, are merged into the new DV, and the
  old DV manifest entry is removed.
- **v2 tables:** one sorted Parquet position delete file per partition.

### Mutation pipeline (`RowMutator`)
1. **Find target rows.** Use an index lookup (`Selection::Keys`, which returns `_file`/`_pos`) or a
   predicate scan. Then apply the exact `RowFilter`.
2. **UPDATE only:** read the matched rows, apply the transform, and write the new rows to new data
   files.
3. **Write deletes:** DVs or position deletes for the old positions.
4. **Update indexes.** Every index synced to the parent snapshot gets entries for the new rows, and
   its `synced_snapshot_id` moves forward in the same base commit. Lagging indexes are left alone;
   catch-up and a later refresh cover them.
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
- **Conflict.** On a conflict, the mutation is re-planned from scratch and retried, up to
  `max_attempts` (default 4).

## 4. Maintenance (`Maintenance::new(catalog, committer)`)

Iceberg does not maintain tables by itself. Frequent MoR writes produce small files and DVs, and
indexes collect dead entries.

- **`compact_data_files`** rewrites files that have deletes (and, optionally, small files) with the
  deletes applied:
  - It removes the old files, plus every DV or position delete file whose data files have all
    been rewritten.
  - **Pointer remap:** synced indexes get entries for the new files in the same commit.
- **`compact_index`** rewrites the index table, keeping only entries that are live at the synced
  snapshot. Files with equality deletes keep all their entries. If nothing is dead, it makes no
  commit.
- **`expire_snapshots`** refreshes all indexes first, then expires snapshots on the base and index
  tables. Any index whose synced snapshot disappeared is rebuilt.
- **`remove_orphan_files`** deletes files under the base and index table locations that no
  metadata file, statistics file, manifest list, manifest, or manifest entry (including `DELETED`
  entries) of any snapshot references, once they are older than `older_than_ms` (default 3 days,
  so in-flight writers are safe). Nested table locations are skipped. `FileIO` cannot list in
  iceberg 0.11, so listing is a `FileLister` trait; `LocalFileLister` covers local paths.
- **`SnapshotBuilder::remove_data_files`** writes `DELETED` manifest entries. A pure rewrite uses the
  operation `replace`.

## 5. Status

All four phases are implemented. The integration tests in `tests/` run on `MemoryCatalog` with the
local filesystem.

| Phase | Scope | Tests |
|---|---|---|
| 1. `index-core` | registry, schema, manager (create/refresh/rebuild/drop), lookup with catch-up and fallback, point reader, delete decode | `tests/index_core.rs` |
| 2. `datafusion-sql` | providers, indexed scan, DDL, `iceberg_indexes` | `tests/sql.rs` |
| 3. MoR + commits | snapshot builder, DV/position-delete writer, swap and REST committers, `RowMutator`, SQL DML | `tests/mutate.rs`, `tests/sql.rs` |
| 4. Maintenance | data/index compaction with remap, expiry, orphan files | `tests/maintenance.rs` |
| REST | create/lookup/DML/compaction on a real REST catalog (skipped without `ICEBERG_REST_URI`) | `tests/rest_catalog.rs` |

The tests cover:
- lookup compared with a full scan, catch-up, a failed refresh not duplicating entries, and orphan
  index tables
- deletes on v2 and v3, and the DV merge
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

- lookup I/O: Parquet footer/page-index cache per file path, index-table handle cached per
  synced snapshot (retried on a fresh load if a compacted index file is gone), the index
  snapshot's file plan cached the same way (`LookupStats::index_plan_cached`; a lookup then
  opens only the bucket files the keys hash to), and per-file routing of indexed files to the
  filtered scan when page-level point reads are estimated to read more bytes than the key column
  (`IndexedQuery::with_scan_routing`, `scan_routed_files`)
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

### Still open
- A cold 1-key lookup of a single-row-group file with no offset index (Trino 484 `optimize`)
  reads one footer more than a scan (~67 KB at 200k rows: 5.83 MB vs 5.76 MB). There is no page
  index to skip, so the data read cannot be smaller than the scan. Warm lookups on the cached
  plan are slightly ahead of the scan and ahead of Trino (see the e2e numbers above).
- The REST test runs only when `ICEBERG_REST_URI` is set; it is not wired into CI and has not been
  run against Lakekeeper (only `apache/iceberg-rest-fixture`).
- Cross-checking our DVs with Spark and iceberg-java readers.
- Equality deletes in non-Parquet files or on nested fields still force the scan path.
- Encrypted tables are rejected.
- A 409 rebase reuses no manifests (it does a full re-plan).
- `IndexedIcebergScanExec` has a single output partition.
- Orphan-file listing for object stores needs a user-supplied `FileLister`.
- Compaction output is not binned by partition.
- Internals should move to upstream APIs when they land: #3134 (`TransactionAction` / custom
  requirements), #2678 / #2203 (RowDelta, DV writing), and #2784 (multi-table commit).
