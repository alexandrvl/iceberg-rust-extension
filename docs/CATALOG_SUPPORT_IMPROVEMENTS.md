# Catalog Support Improvements: PostgreSQL, AWS Glue, and Hive Metastore

This document outlines the research and architectural design for extending `iceberg-index-ext`
catalog support beyond the Iceberg REST catalog and in-memory test catalog to include:
1. **PostgreSQL Iceberg Catalog** (`iceberg-catalog-sql` with PostgreSQL)
2. **AWS Glue Data Catalog** (`iceberg-catalog-glue`)
3. **Apache Hive Metastore Catalog** (`iceberg-catalog-hms`)

All upstream behaviors and signatures documented here were verified against `apache/iceberg-rust`
version `0.11.0`.

---

## 1. Architectural Baseline & Existing Catalog Model

`iceberg-index-ext` decouples catalog access into two key interfaces:

### A. The Upstream `iceberg::Catalog` Trait (`Arc<dyn Catalog>`)
- **Read Operations (`IndexedQuery`, DataFusion SQL `SELECT`)**: Relies exclusively on
  `Catalog::load_table`, `Catalog::list_tables`, and `Catalog::list_namespaces`.
  Any implementation of `Catalog` supports indexed lookups and DataFusion queries **without code changes**.
- **Index DDL & Rebuilds (`IndexManager`)**:
  - Creates the index table via `Catalog::create_table`.
  - Appends index files via `Transaction::fast_append`.
  - Writes index metadata properties into the base table via `Transaction::update_table_properties`.
  - Both transaction calls invoke `Transaction::commit(catalog)`, which internally delegates to
    `Catalog::update_table(&self, commit: TableCommit)`.
  - As long as `Catalog::update_table` is implemented upstream, index creation, refreshing, and dropping
    work out-of-the-box.

### B. The Local `TableCommitter` Trait (`Arc<dyn TableCommitter>`)
- **Merge-on-Read (MoR) Mutations (`RowMutator`) & Compaction (`Maintenance`)**:
  - Upstream issue **#3134**: In `iceberg 0.11.0`, `TableCommit::builder` and `TransactionAction` are
    sealed (`pub(crate)`). Custom updates (Puffin deletion vectors, position deletes, and lineage-preserving
    snapshot rewrites) built by `SnapshotBuilder` cannot be committed through `Catalog::update_table`.
  - Instead, `SnapshotBuilder` emits raw `TableChange` records (`requirements` and `updates`).
  - `TableCommitter` is sealed. Callers pass `Arc<dyn TableCommitter>` from a committer in this
    crate. Wrap one with `InterceptingCommitter` to observe a commit or inject a fault.
  - Supported committers today:
    - **`RestCommitter`** (feature `rest-multi-commit`): Sends atomic multi-table commit requests to
      `POST /v1/{prefix}/transactions/commit`.
    - **`CatalogSwapCommitter`**: Generic pointer-swap committer using `drop_table` followed by
      `register_table` under a local mutex. Suitable **only for single-writer tests**; unsafe for
      multi-process production environments.
  - Native Postgres, Glue, and Hive Metastore committers will be implemented in this crate.

---

## 2. PostgreSQL Iceberg Catalog (`iceberg-catalog-sql`)

Upstream provides `iceberg-catalog-sql = "0.11.0"`, backed by `sqlx::any`.

### Upstream Verification & Behavior
- **Tables**: Manages `iceberg_tables` and `iceberg_namespace_properties`.
  ```sql
  CREATE TABLE IF NOT EXISTS iceberg_tables (
      catalog_name VARCHAR(255) NOT NULL,
      table_namespace VARCHAR(255) NOT NULL,
      table_name VARCHAR(255) NOT NULL,
      metadata_location VARCHAR(1000),
      previous_metadata_location VARCHAR(1000),
      iceberg_type VARCHAR(5),
      PRIMARY KEY (catalog_name, table_namespace, table_name)
  );
  ```
- **Bind Style**: Uses `SqlBindStyle::DollarNumeric` (`$1, $2, ...`) for PostgreSQL.
- **Single-Table CAS (`update_table`)**: Implemented natively via optimistic concurrency control:
  ```sql
  UPDATE iceberg_tables
  SET metadata_location = $1, previous_metadata_location = $2
  WHERE catalog_name = $3
    AND table_name = $4
    AND table_namespace = $5
    AND metadata_location = $6;
  ```
  If `rows_affected() == 0`, it returns `ErrorKind::CatalogCommitConflicts` (`retryable: true`).

### Capability Status
- **Lookups & DataFusion SQL**: **Fully functional.**
- **Index Management (`IndexManager`)**: **Fully functional.** Base table property updates and index table
  fast appends succeed via `SqlCatalog::update_table`.
- **`CatalogSwapCommitter`**: Works for local tests via `drop_table` + `register_table`.

### Gaps & Production Limitations
1. **Missing Postgres Driver Dependency**: `iceberg-catalog-sql` only depends on `sqlx` with `features = ["any"]`.
   If the consumer does not explicitly enable `sqlx/postgres`, `sqlx::any::install_default_drivers()`
   does not register PostgreSQL, and connecting to `postgres://` or `postgresql://` fails at runtime.
2. **Lack of Production Committer**: `CatalogSwapCommitter` relies on `drop_table` + `register_table`.
   In PostgreSQL, if a node crashes between `drop` and `register`, the table metadata is orphaned.
   Furthermore, concurrent readers or external writers may observe missing tables.

### Proposed Improvement: `PostgresCommitter` (Feature `postgres-multi-commit`)
Because PostgreSQL is a fully ACID relational database, we can achieve **true atomic multi-table commits**
across the base table and its index tables without requiring a REST catalog.

#### Architecture
```text
+-----------------------------------------------------------------------------------+
| RowMutator / Maintenance                                                          |
| (Produces base TableChange + index TableChanges)                                  |
+-----------------------------------------------------------------------------------+
                                         |
                                         v
+-----------------------------------------------------------------------------------+
| PostgresCommitter (in-crate TableCommitter)                                       |
| 1. Stage: apply_change() and write metadata.json to FileIO (S3/FS) for each table |
| 2. Execute atomic SQL transaction against `iceberg_tables`:                       |
|                                                                                   |
|    BEGIN;                                                                         |
|      UPDATE iceberg_tables SET metadata_location = $new,                          |
|                                previous_metadata_location = $curr                 |
|      WHERE catalog_name = $cat AND table_name = $t1 AND metadata_location = $curr |
|      -- (repeat for index table t1__idx_col)                                      |
|    -- If any statement affects 0 rows: ROLLBACK + return CatalogCommitConflicts  |
|    COMMIT;                                                                        |
|                                                                                   |
| atomic_multi_table(&self) -> true                                                 |
+-----------------------------------------------------------------------------------+
```

#### Implementation Plan
1. Add Cargo feature `postgres-multi-commit`:
   ```toml
   [features]
   postgres-multi-commit = ["index-core", "dep:sqlx", "dep:iceberg-catalog-sql"]

   [dependencies]
   sqlx = { version = "0.8.1", default-features = false, features = ["postgres", "runtime-tokio", "tls-rustls"], optional = true }
   iceberg-catalog-sql = { version = "0.11.0", optional = true }
   ```
2. Implement `src/postgres_commit.rs`:
   - Accept either a shared connection string or `sqlx::PgPool` / `sqlx::AnyPool`.
   - Run the atomic batch CAS transaction.
   - Map 0 rows affected to `ErrorKind::CatalogCommitConflicts.with_retryable(true)`.
   - Set `atomic_multi_table(&self) -> bool { true }`.
3. Add integration test `tests/postgres_catalog.rs` validating multi-table conflict retry and rollback.

---

## 3. AWS Glue Catalog (`iceberg-catalog-glue`)

Upstream provides `iceberg-catalog-glue = "0.11.0"`, using `aws-sdk-glue = "1.85"` and OpenDAL S3 storage.

### Upstream Verification & Behavior
- Table metadata pointers are stored in Glue Table parameters (`metadata_location`).
- **Single-Table CAS (`update_table`)**: Implemented using AWS Glue's `UpdateTable` API with optimistic
  locking via `version_id`:
  ```rust
  glue_client.update_table()
      .database_name(db)
      .table_input(convert_to_glue_table(name, staged_metadata_location, ...))
      .version_id(version_id)
      .send().await
  ```
  If a conflict occurs, Glue raises `ConcurrentModificationException`, which `GlueCatalog` maps to
  `ErrorKind::CatalogCommitConflicts` (`retryable: true`).
- `register_table` is implemented.

### Capability Status
- **Lookups & DataFusion SQL**: **Fully functional.**
- **Index Management (`IndexManager`)**: **Fully functional.** Properties and fast appends succeed via
  `GlueCatalog::update_table`.
- **`CatalogSwapCommitter`**: Works for single-writer testing.

### Gaps & Production Limitations
1. **Glue Lacks Multi-Table Transactions**: The AWS Glue Data Catalog API does not support multi-table atomic
   commits.
2. **`CatalogSwapCommitter` Risk**: Dropping and re-registering tables in Glue risks permanent loss of AWS IAM
   permissions, resource links, and table history attached to the Glue table entity.

### Proposed Improvement: `GlueCommitter` (Feature `catalog-glue`)

#### Architecture
Instead of dropping tables, implement a dedicated `GlueCommitter`:
- Accepts `aws_sdk_glue::Client` and Glue catalog identifier.
- Commits changes using Glue's native `version_id` optimistic concurrency control.
- Ordered commit strategy:
  1. Commit index table updates first.
  2. Commit the base table update second.
  3. If the base table commit encounters a `ConcurrentModificationException`, return
     `ErrorKind::CatalogCommitConflicts`. The base mutation retries, and dangling index pointers remain harmless
     (they are never referenced by the active base snapshot).
- Set `atomic_multi_table(&self) -> bool { false }`.

#### Recommended Cloud Pattern: Iceberg REST Gateway over Glue
In enterprise AWS architectures, it is often preferable to front AWS Glue with an Iceberg REST Catalog
(e.g., Lakekeeper, Apache Polaris, or AWS Athena's REST catalog endpoint).
- **Benefit**: Retains AWS Glue as the catalog storage while enabling `RestCommitter` with **true atomic
  multi-table commits** (`POST /v1/{prefix}/transactions/commit`) without extra client code.

---

## 4. Hive Metastore Catalog (`iceberg-catalog-hms`)

Upstream provides `iceberg-catalog-hms = "0.11.0"`, backed by Thrift (`volo-thrift` and `hive_metastore = "0.2.0"`).

### Upstream Verification & Critical Blocker
In `iceberg-catalog-hms 0.11.0`, table mutation and registration are explicitly **unimplemented**:
```rust
async fn register_table(&self, _table_ident: &TableIdent, _metadata_location: String) -> Result<Table> {
    Err(Error::new(ErrorKind::FeatureUnsupported, "Registering a table is not supported yet"))
}

async fn update_table(&self, _commit: TableCommit) -> Result<Table> {
    Err(Error::new(ErrorKind::FeatureUnsupported, "Updating a table is not supported yet"))
}
```

### Capability Status
- **Lookups & DataFusion SQL Read Queries**: **Functional** on existing tables (`load_table` and `list_tables` work).
- **Index Management (`IndexManager`)**: **BLOCKED.** `create_index`, `refresh_index`, and `drop_index` fail with
  `ErrorKind::FeatureUnsupported` when attempting to commit table transactions.
- **`CatalogSwapCommitter`**: **BLOCKED.** Fails with `ErrorKind::FeatureUnsupported`.
- **Merge-on-Read Mutations (`RowMutator`)**: **BLOCKED.**

### Strategic Paths Forward

#### Strategy A: REST Catalog Gateway (Recommended Production Path)
Deploy an Iceberg REST Catalog that delegates to Hive Metastore as its storage layer (such as
[Apache Polaris](https://polaris.apache.org/), [Lakekeeper](https://github.com/lakekeeper/lakekeeper),
or [Apache Gravitino](https://gravitino.apache.org/)):
- **Zero Local Fork / Code**: Connects via `iceberg-catalog-rest` and `RestCommitter`.
- **True Multi-Table Atomicity**: The REST server manages optimistic concurrency control and atomic
  multi-table commits over the Metastore.

#### Strategy B: Local Thrift Committer (`HmsCommitter`)
If direct Hive Metastore writes are mandatory without a REST proxy, this crate must add an in-crate `HmsCommitter`:
1. Connect via Thrift to HMS (`hive_metastore` RPCs).
2. Concurrency Control:
   - Hive Metastore does not support atomic CAS on table parameter updates.
   - Must implement Hive lock acquisition (`lock`, `check_lock`, `unlock` Thrift RPCs) to serialize writes.
3. Call `alter_table` / `alter_table_with_environment_context` updating `metadata_location` and
   `previous_metadata_location`.
4. Note: Upstream `apache/iceberg-rust` tracks this in an open epic. Implementing it locally introduces
   significant Thrift protocol surface area.

---

## 5. Catalog Capability Matrix

| Catalog | Read Lookups / DataFusion SQL | Index DDL (`IndexManager`) | MoR Mutations (`TableCommitter`) | Multi-Table Atomicity | Implementation Effort |
|---|---|---|---|---|---|
| **REST Catalog** | ✅ Supported | ✅ Supported | ✅ `RestCommitter` | ✅ Yes | **Production Ready** |
| **PostgreSQL (`SqlCatalog`)** | ✅ Supported | ✅ Supported | ⚠️ Needs `PostgresCommitter` | ✅ Yes (via SQL `BEGIN...COMMIT`) | **Low / High Value** |
| **AWS Glue (`GlueCatalog`)** | ✅ Supported | ✅ Supported | ⚠️ Needs `GlueCommitter` | ❌ No (Glue API limitation) | **Medium** |
| **Hive Metastore (`HmsCatalog`)** | ✅ Supported (reads only) | ❌ Blocked upstream | ❌ Blocked upstream | ❌ No | **High (Direct) / Zero (via REST Proxy)** |

---

## 6. Implementation Roadmap

### Phase 1: PostgreSQL Support (High Impact, High ROI)
1. **Cargo Configuration**: Add `postgres-multi-commit` feature flag; pin `sqlx = { version = "0.8.1", features = ["postgres"] }`.
2. **`PostgresCommitter`**:
   - Add in-crate `PostgresCommitter` with multi-table CAS inside a single SQL transaction.
   - Return `ErrorKind::CatalogCommitConflicts` on 0 rows affected to leverage existing retry loop in `mutate.rs`.
3. **Integration Tests**:
   - Add PostgreSQL service to `e2e/docker-compose.yml`.
   - Add `tests/postgres_catalog.rs` mirroring `tests/rest_catalog.rs`.

### Phase 2: AWS Glue Support
1. **Cargo Configuration**: Add `catalog-glue` feature flag wrapping `aws-sdk-glue = "1.85"` and `iceberg-catalog-glue = "0.11.0"`.
2. **`GlueCommitter`**:
   - Add in-crate `GlueCommitter` using `UpdateTable` with Glue `version_id`.
   - Map `ConcurrentModificationException` to `ErrorKind::CatalogCommitConflicts`.
3. **Integration Tests**:
   - Test against LocalStack with mocked Glue and S3 endpoints.

### Phase 3: Hive Metastore Guidance & Tracking
1. Document the recommended REST gateway pattern (Polaris/Lakekeeper/Gravitino) for Hive Metastore users in `README.md`.
2. Track upstream `apache/iceberg-rust` HMS `update_table` progress; adopt native support when upstream releases it.
