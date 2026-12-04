---
name: write-integration-test
description: Write integration tests for iceberg-index-ext using MemoryCatalog + local FS, the scan-oracle pattern, V2/V3 coverage and CatalogSwapCommitter. Use when adding or changing behavior in query, mutate, maintenance, sql, or commit code.
---

# Writing integration tests

## Where tests go

| Area | File | Helpers to reuse |
|---|---|---|
| Index create/refresh/lookup | `tests/index_core.rs` | `setup()`, `append()`, `scan_ids()` |
| DELETE/UPDATE, commits, REST | `tests/mutate.rs` | `setup(FormatVersion)`, `scan_rows`, `lookup_rows`, `mutator()` |
| Compaction / expiry | `tests/maintenance.rs` | `check_all`, `index_rows`, `delete_files` |
| SQL layer | `tests/sql.rs` (`#![cfg(feature = "datafusion-sql")]`) | `IndexedSession` setup |

Each test file is its own crate, so the helpers are duplicated on purpose. Copy them from the
closest file and don't build a shared module unless you're asked to.

## Rules

1. **Oracle.** Assert that the indexed result equals a plain filtered `TableScan` over the same
   snapshot. Sort both sides before comparing. Check the `LookupStats` too, so you prove the
   index path actually ran (for example, point-read files > 0).
2. **Formats.** Anything that touches deletes runs on both versions: write
   `async fn case(version: FormatVersion)` plus one `#[tokio::test]` wrapper each for `V2` and `V3`.
3. **Lagging index.** Where it matters, also cover the case where the index sits behind the
   current snapshot (append without refresh), so catch-up gets exercised.
4. **Multiple row groups.** Use small row groups and several files (see `append(.., chunk)`), so
   point reads cross row-group boundaries.
5. **Commits.** Use `CatalogSwapCommitter::new(catalog.clone())`. To test conflicts or uncertain
   commits, wrap it in a test committer (see `conflict_is_retried` and
   `applied_commit_with_error_is_not_reapplied`).
6. **Isolation.** Keep the `tempfile::TempDir` alive in `Env`. Don't use fixed paths, the network
   (except a local stub server, see `rest_commit_request_shape_and_status_mapping`), or sleeps.

## Run

```sh
mp-env.sh -c 'cd ~/iceberg-rust-extension && CARGO_TARGET_DIR=~/target/iceberg-index-ext cargo test --all-features --test <file> <name>'
```
