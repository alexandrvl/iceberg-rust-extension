# Postgres wire frontend

`iceberg-pg-server` (feature `pg`) speaks the Postgres wire protocol. `psql` and JDBC clients run
SQL against an Iceberg catalog. The HTTP server is a separate process and does not link DataFusion.
Both use `catalog_io` to open a memory or REST catalog.

`BEGIN` opens a session-local DML buffer. `INSERT`, `COPY FROM STDIN`, `UPDATE`, and `DELETE` inside that
transaction stay in the buffer. `COMMIT` writes the buffer as one `RowMutator` snapshot,
including mixed DML, and replies only after that snapshot is on `main`. `ROLLBACK` drops the
buffer and makes no catalog commit. `SELECT` inside the transaction reads the latest `main`
snapshot plus this session buffer. Other connections do not see buffered rows. Two sessions
never share a buffer. An open transaction does not join `InsertGroups`.

DDL and maintenance (`CREATE`, `DROP`, `ALTER`, `REFRESH INDEX`, and the `iceberg_*`
maintenance functions) are rejected with `0A000` while a transaction is open. A failed
statement enters the aborted state; later statements return `25P02` until `ROLLBACK`.
`COMMIT` of a failed transaction also returns `25P02`. The session buffer is capped at
`pg.group_commit_max_batch_rows`; overflow is `54000`. A transaction may touch one base table.

The process holds the same per-table write lock as the HTTP server. Autocommit append and
merge-on-read `INSERT` and `COPY FROM STDIN` statements that arrive within `pg.group_commit_linger_ms` and fit
`pg.group_commit_max_batch_rows` share one Iceberg snapshot. Each statement still returns its
own row count. Autocommit `UPDATE`, `DELETE`, and merge-on-write each commit their own
snapshot, and they take the lock before the key lookup. A failed commit is not submitted
again; conflict retry and the idempotency key stay inside the committer. An uncertain commit
is `XX000` with `commit_unknown` in the message, not a retryable `40001`. After `XX000` or a
lost connection, do not replay `COMMIT` of the same buffer: inspect `main` first. After
`40001`, `ROLLBACK` and retry the whole transaction.

## Listen and auth

```yaml
pg:
  listen: 127.0.0.1:5432
  catalog_name: ice
  schema: ns
  group_commit_linger_ms: 0
  group_commit_max_batch_rows: 50000
catalog:
  type: memory
  storage:
    type: local
    warehouse_path: /var/lib/iceberg
metrics:
  listen: 127.0.0.1:9091
  scrape_token: ${METRICS_TOKEN}
  role: writer
read_tokens: []
write_tokens: []
admin_tokens:
  - ${ADMIN_TOKEN}
# Optional. CREATE INDEX WITH that omits page and row-group limits takes these values.
# tables:
#   "ns.orders":
#     index_defaults:
#       page_size_bytes: 65536
#       page_row_limit: 1000
#       row_group_size_bytes: 8388608
#       row_group_row_limit: 50000
```

When `metrics.listen` is set, the process serves `GET /health` (unauthenticated), `GET /metrics`,
`GET /v1/metrics`, and `GET /v1/flight` on that port. `/metrics` and `/v1/flight` require
`Authorization: Bearer` with `metrics.scrape_token`. Do not reuse a Postgres password as the
scrape token. `GET /v1/flight` returns the per-table `FlightWindow` plus `column_history`,
including replay keys, which Prometheus counters cannot rebuild. REST `GET /metrics` can
aggregate these producer registries. Autocommit `INSERT`, `COPY`, `UPDATE`,
`DELETE`, and a nonempty `COMMIT` record write samples on that ring
(`iceberg_index_write_*`). Query samples are still recorded only on the HTTP
`/query` path.

The startup database name is `pg.catalog_name`. That name is also the DataFusion catalog, and
`pg.schema` is the initial `search_path`. Passwords are the token lists. A read login can `SELECT`.
A write or admin login can also run DML and DDL. Admin is preferred when a password is on more
than one list.

```sh
iceberg-pg-server --config config.yaml
psql "host=127.0.0.1 port=5432 user=alice password=$ADMIN_TOKEN dbname=ice"
```

## SQL

Names are one namespace deep (`ns.table`). Unqualified names use `search_path`.

| Statement | Effect |
|---|---|
| `SELECT`, `EXPLAIN` | Indexed scan when the predicate is an equality or `IN` on an indexed column |
| `INSERT` | `RowMutator::write_rows`. Indexes advance in that commit |
| `COPY ... FROM STDIN` | Text or CSV rows through the same insert path as `INSERT` |
| `UPDATE`, `DELETE` | `RowMutator`, same as DataFusion SQL |
| `CREATE SCHEMA` / `DROP SCHEMA` | Iceberg namespace. The session catalog provider is reloaded |
| `CREATE TABLE ns.t (...) WITH (...)` | Real `TableCreation`. See options below |
| `DROP TABLE` | Drops every index, then the base table |
| `CREATE INDEX ... WITH (strategy = global\|aligned, buckets = N)` | Same `CreateIndexOptions` as `POST /indexes`. Omitted page and row-group `WITH` keys take `tables.<ident>.index_defaults`, then crate defaults |
| `DROP INDEX` / `REFRESH INDEX` | Existing index DDL |
| `ALTER TABLE ... SET TBLPROPERTIES` | Table properties, including `write.parquet.*` |
| `SET search_path` | Changes the namespace used for unqualified names |
| `SET iceberg.write_mode` | `append`, `merge_on_read`, `merge_on_write`, or `default` for this connection |

`CREATE TABLE` options: `format_version` (`2` or `3`), `partition_by` (for example
`bucket(16, id), day(ts)` or a bare column for identity), `primary_key`, `write_mode`, and the
Parquet keys `ALTER TABLE` already accepts. `primary_key` and `write_mode` are stored as
`ext.primary-key` and `ext.write-mode`. Merge inserts need an index on that primary key.

`COPY table FROM STDIN` accepts text (default) and CSV, including `HEADER`.
Decoded rows take the same insert path as `INSERT`: autocommit append and
merge-on-read may join `InsertGroups`; an open transaction buffers the rows
until `COMMIT`. `COPY TO`, `COPY` from a file, and binary `COPY` are rejected.
A read login cannot `COPY` (`42501`).

`ON CONFLICT`, overwrite, and `ADD COLUMN` are rejected.

`int`, `bigint`, `text`, `bool`, and float columns are native Postgres types. Date, timestamp,
uuid, numeric, and bytea values are returned as text. A decimal column can be indexed; a decimal
SQL literal does not become an index probe, so that equality scans. The rows still match a full scan.

Extended query (`Parse` / `Bind` / `Describe` / `Execute`) binds `$1` before planning. Untyped
parameters are text. A driver that sends a type oid keeps that type.

`pg_catalog` exposes `pg_database`, `pg_namespace`, `pg_class`, `pg_attribute`, `pg_type`, and
`pg_index` from the live catalog, plus `version()`, `current_database()`, and `current_schema()`.
Index tables stay hidden; their definitions show up as `pg_index` rows.

Write failures use the same tags as the HTTP ingest path: `23505` duplicate key, `40001`
conflict or binding change, `54000` working set too large, `42P01` missing table, `0A000`
unsupported (including DDL inside a transaction), `42501` read login tried to write, `25P02`
aborted transaction, `25001` `BEGIN` while a transaction is already open. An uncertain commit
(`commit_unknown` or `commit_state_unknown` in the message) is `XX000`. Anything else is `XX000`.

## Samples

The block below is one session. `psql` prints a command tag for DDL and DML. `SELECT`, `EXPLAIN`,
`REFRESH INDEX`, `SHOW iceberg.write_mode`, and the functions return rows. `CREATE INDEX` and
`ALTER TABLE` do not return their internal rows over the wire; read definitions with
`iceberg_indexes`.

```sql
-- Session. BEGIN holds INSERT / UPDATE / DELETE in a session-local buffer.
-- COMMIT writes one Iceberg snapshot. ROLLBACK drops the buffer.
-- DDL is rejected until the transaction ends.
BEGIN;
SET search_path TO ns;
SET iceberg.write_mode = 'merge_on_read';
SHOW iceberg.write_mode;          -- append | merge_on_read | merge_on_write | default
SET iceberg.write_mode TO append;
SET iceberg.write_mode = default; -- follow ext.write-mode again
RESET iceberg.write_mode;
ROLLBACK;

-- Schema. One identifier. The session reloads its catalog provider.
CREATE SCHEMA ns;
CREATE SCHEMA IF NOT EXISTS ns;
DROP SCHEMA IF EXISTS missing;
DROP SCHEMA ns;

-- Table. Column PRIMARY KEY and WITH (primary_key = ...) both store ext.primary-key.
-- WITH wins when both are present. format_version defaults to 2.
CREATE SCHEMA ns;
CREATE TABLE ns.orders (
    id bigint NOT NULL PRIMARY KEY,
    email varchar,
    amount bigint NOT NULL,
    active boolean,
    score real,
    ratio double precision,
    note text,
    code char(8),
    created date,
    updated timestamp,
    updated_utc timestamp with time zone,
    token uuid,
    payload bytea,
    price numeric(10, 2)
) WITH (
    format_version = 2,
    primary_key = 'id',
    write_mode = 'merge_on_read',
    page_size_bytes = 65536,
    page_row_limit = 1000,
    row_group_size_bytes = 67108864,
    row_group_row_limit = 100000,
    dict_size_bytes = 1048576,
    compression_codec = 'zstd',
    compression_level = 3
);
CREATE TABLE IF NOT EXISTS ns.orders (id bigint NOT NULL);

-- Same options under Iceberg property names.
-- compression_codec: uncompressed, snappy, gzip, lzo, brotli, lz4, lz4_raw, zstd.
ALTER TABLE ns.orders SET TBLPROPERTIES (
    'write.parquet.page-size-bytes' = '65536',
    'write.parquet.page-row-limit' = '1000',
    'write.parquet.row-group-size-bytes' = '67108864',
    'write.parquet.row-group-row-limit' = '100000',
    'write.parquet.dict-size-bytes' = '1048576',
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = '3',
    'ext.write-mode' = 'merge_on_read',
    'ext.primary-key' = 'id'
);
ALTER TABLE ns.orders SET PROPERTIES (
    page_size_bytes = 32768,
    compression_codec = 'snappy'
);

-- Partition transforms, comma-separated: identity(col) or a bare column name,
-- year(ts), month(ts), day(ts), hour(ts), bucket(16, id), truncate(8, name).
-- An aligned index needs at least one partition field.
CREATE TABLE ns.events (
    id bigint NOT NULL,
    ts timestamp,
    name varchar
) WITH (
    format_version = 3,
    partition_by = 'identity(id), day(ts)',
    primary_key = 'id',
    write_mode = 'append'
);

-- Indexes. One column. UNIQUE and partial indexes are rejected.
-- Merge writes need an index on ext.primary-key before the first INSERT.
-- Omitted page and row-group WITH keys take tables.<ident>.index_defaults, then crate defaults.
CREATE INDEX idx_id ON ns.orders (id) WITH (buckets = 4);
CREATE INDEX IF NOT EXISTS idx_id ON ns.orders (id);
CREATE INDEX idx_email ON ns.orders (email) INCLUDE (amount) WITH (
    strategy = 'global',
    buckets = 16,
    page_size_bytes = 65536,
    page_row_limit = 1000,
    row_group_size_bytes = 4194304,
    row_group_row_limit = 50000
);
CREATE INDEX idx_name ON ns.events (name) WITH (strategy = 'aligned', buckets = 4);
DROP INDEX IF EXISTS idx_missing ON ns.orders;
DROP INDEX idx_name ON ns.events;
DROP INDEX ns.orders.idx_email;

-- Writes. Indexes advance in the same commit. ON CONFLICT and overwrite are rejected.
INSERT INTO ns.orders (id, email, amount) VALUES (1, 'a@x', 10), (2, 'b@x', 20);
COPY ns.orders (id, email, amount) FROM STDIN;
COPY ns.orders (id, email, amount) FROM STDIN WITH (FORMAT csv, HEADER true);
UPDATE ns.orders SET amount = 11 WHERE email = 'a@x';
UPDATE ns.orders SET email = 'vip@example.com', amount = amount + 1 WHERE id < 3;
DELETE FROM ns.orders WHERE id = 2;
DELETE FROM ns.orders WHERE email = 'a@x' AND id > 1000;

-- Reads. Equality and IN on an indexed column use the index.
SELECT id, email, amount FROM ns.orders WHERE email = 'a@x';
SELECT id, amount FROM ns.orders WHERE email IN ('a@x', 'b@x');
SELECT id FROM ns.orders WHERE (email = 'a@x' OR email = 'b@x') AND amount > 0;
SELECT count(*) FROM ns.orders WHERE email = 'a@x';
SELECT id, amount FROM ns.orders WHERE email = 'vip@example.com' ORDER BY id;
EXPLAIN SELECT id FROM ns.orders WHERE email = 'a@x';

-- After SET search_path TO ns, an unqualified name is that namespace.
-- ice.ns.orders is the same table when the catalog name is ice.
SET search_path TO ns;
SELECT id FROM orders WHERE id = 1;
SELECT id FROM ice.ns.orders WHERE id = 1;

-- Extended query. Drivers bind $1; untyped parameters are text.
-- psql (16+): the line below, then \bind 'a@x' \g
SELECT id FROM ns.orders WHERE email = $1;

-- Definitions. "column" is quoted because it is a keyword.
-- Columns: name, column, index_table, buckets, generation,
-- synced_snapshot_id, synced_sequence_number, valid, use_state, origin,
-- current_snapshot_id, synced.
SELECT name, "column", buckets, valid, use_state, origin, synced FROM iceberg_indexes('ns.orders');
SELECT * FROM iceberg_indexes('orders');  -- unqualified uses search_path

-- Maintenance. Each returns one row. A read login cannot call these.
-- iceberg_compact_data(table) -> files_removed, files_added, rows
SELECT * FROM iceberg_compact_data('ns.orders');
-- iceberg_compact_index(table, index) -> entries_before, entries_after, committed
SELECT * FROM iceberg_compact_index('ns.orders', 'idx_id');
-- iceberg_expire_snapshots(table) -> base_expired, index_expired
SELECT base_expired, index_expired FROM iceberg_expire_snapshots('ns.orders');
-- iceberg_drop_partition(table, column, literal).
-- The literal is text for long, int, string, boolean (true/t/1), or a date as days since epoch.
SELECT base_files_removed, index_files_removed FROM iceberg_drop_partition('ns.events', 'id', '1');
-- iceberg_set_index_state(table, index, active|shadow|disabled) -> name, use_state
SELECT name, use_state FROM iceberg_set_index_state('ns.orders', 'idx_id', 'shadow');
SELECT * FROM iceberg_set_index_state('ns.orders', 'idx_id', 'active');

-- Refresh. Columns: outcome (up_to_date, incremental, rebuilt), files, entries.
REFRESH INDEX idx_id ON ns.orders;

-- Catalog. Index data tables (__idx_*) stay hidden. relkind is r for a table and i for an index.
SELECT version();
SELECT current_database();   -- ice
SELECT current_schema();     -- ns, after SET search_path
SELECT oid, datname, datistemplate, datallowconn FROM pg_catalog.pg_database;
SELECT oid, nspname FROM pg_catalog.pg_namespace;
SELECT oid, relname, relnamespace, relkind, reltuples FROM pg_catalog.pg_class;
SELECT attrelid, attname, atttypid, attnum, attnotnull, attisdropped FROM pg_catalog.pg_attribute;
SELECT oid, typname FROM pg_catalog.pg_type;
SELECT indexrelid, indrelid, indisunique, indisprimary, indkey FROM pg_catalog.pg_index;

-- Drop removes every index, then the base table.
DROP TABLE ns.orders;
DROP TABLE IF EXISTS ns.events;
DROP SCHEMA ns;
```

`psql` meta-commands that only need those catalogs:

```text
\dt
\d ns.orders
```

A read login runs the `SELECT`, `EXPLAIN`, `SHOW`, and `iceberg_indexes` statements. `INSERT`,
`UPDATE`, `DELETE`, DDL, and the other functions fail with `42501`.

JDBC sends the same extended statement. An untyped parameter is text, so bind a string unless the
driver sends a type oid:

```java
PreparedStatement ps = conn.prepareStatement(
    "SELECT id, email, amount FROM ns.orders WHERE email = ?");
ps.setString(1, "a@x");
```

## Load test

`load-test/run-pg.sh` is a separate compose project from the HTTP soak. It does not start
`iceberg-rest-server`. Host ports and reports (`reports-pg/`) are its own. The runner creates
the indexes with `CREATE INDEX`, writes with one `INSERT` per batch, and looks up revisions with
`SELECT ... WHERE interval_id IN (...)`. A side connection calls `iceberg_compact_data`,
`iceberg_compact_index`, and `iceberg_expire_snapshots`.

```bash
cd load-test
LOAD_TEST_DURATION=1m SIMULATED_CUSTOMERS=10000 MIN_BATCH_SIZE=200 MAX_BATCH_SIZE=500 ./run-pg.sh
```
