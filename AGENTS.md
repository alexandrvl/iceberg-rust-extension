# AGENTS.md

Guide for AI coding agents working on `iceberg-index-ext`. User-facing docs are in `README.md`;
the design and phase status are in `docs/DESIGN.md`. Read `docs/DESIGN.md` §0–1 before changing
query, mutation, or commit logic.

## Hard rules

1. **Zero fork.** Depend only on published crates: `iceberg = 0.11.0`, `iceberg-datafusion = 0.11.0`,
   arrow/parquet `58.4`, `datafusion = 54`. Never patch or vendor iceberg. If an API is
   `pub(crate)` or private upstream, re-implement it locally (see how `deletes.rs` decodes DVs and
   how `snapshot.rs` builds snapshots).
2. **Version pins move together.** arrow/parquet must match what `iceberg` uses. Before bumping
   anything, verify it against the crate sources (skill `iceberg-api-check`).
3. **Correctness over speed.** An index lookup must return exactly the same rows as a full scan.
   Every behavior change needs a test that compares the indexed result with a plain scan.
4. **No tombstones.** Index entries are immutable `(file_path, pos)` pointers. Dead entries are
   filtered at read time (live-file intersection plus deletes) and removed by compaction. Do not
   add `is_deleted` or sequence-number resolution.
5. **Never apply a commit twice.** A commit that errored may still have landed. Check the `main`
   history for the snapshot id before re-planning, and keep REST `Idempotency-Key` reuse on
   5xx/transport retries.
6. **Sandbox.** Run all shell, cargo, and git commands inside the Multipass VM through
   `mp-env.sh -c '...'` (skill `sandbox-cargo`). Do not build on the host.

## Layout

| Path | Role |
|---|---|
| `src/registry.rs` | `IndexDefinition`, stored as JSON in the base-table property `ext.index.<name>` |
| `src/schema.rs` | Index table schema, `bucket(N)` partition spec, sort order |
| `src/manager.rs` | `IndexManager`: create / refresh (incremental or rebuild) / drop / list |
| `src/query.rs` | `IndexedQuery`, `lookup`: index lookup, catch-up, fallback scan, `CoveredCache` |
| `src/point_reader.rs` | Parquet row-group/row-selection reads of pointers |
| `src/deletes.rs` | DV (roaring + Puffin) and v2 position-delete decode/encode |
| `src/delete_writer.rs` | Writes v3 DVs (merging any existing ones) and v2 position delete files |
| `src/snapshot.rs` | `SnapshotBuilder`: manifests, manifest list, row lineage, requirements |
| `src/commit.rs` | Sealed `TableCommitter` trait, `CatalogSwapCommitter` (tests/single writer), `InterceptingCommitter` |
| `src/rest_commit.rs` | `RestCommitter` (feature `rest-multi-commit`) |
| `src/mutate.rs` | `RowMutator` DELETE/UPDATE, `commit_with_indexes`, conflict retry |
| `src/maintenance.rs` | Data and index compaction (with pointer remap), snapshot expiry, orphan files |
| `src/sql.rs` | DataFusion providers, scan/DML exec, `IndexedSession` DDL (feature `datafusion-sql`) |
| `src/server/` | HTTP server (feature `server`): config, bearer allowlist, query/write/index routes |
| `src/error.rs` | Helpers `invalid`/`unexpected`/`feature`/`ext` that build `iceberg::Error` |
| `tests/*.rs` | Integration tests on `MemoryCatalog` + `LocalFsStorageFactory` + tempdir; `tests/rest_catalog.rs` needs `ICEBERG_REST_URI` |

## Commands (run through the sandbox)

```sh
mp-env.sh -c 'cd ~/iceberg-rust-extension && CARGO_TARGET_DIR=~/target/iceberg-index-ext cargo test --locked --all-features'
mp-env.sh -c '... cargo test --locked --all-features --test mutate conflict_is_retried'
mp-env.sh -c '... cargo test --locked --doc --all-features'
mp-env.sh -c '... cargo clippy --locked --all-targets -- -D warnings'
mp-env.sh -c '... cargo clippy --locked --all-features --all-targets -- -D warnings'
mp-env.sh -c '... cargo fmt --all -- --check'
mp-env.sh -c '... cargo deny --all-features check'
mp-env.sh -c '... cargo check --locked --no-default-features --features index-core'   # feature matrix
mp-env.sh -c '... cargo check --locked --no-default-features --features datafusion-sql'
mp-env.sh -c '... cargo check --locked --no-default-features --features rest-multi-commit'
mp-env.sh -c '... cargo check --locked --no-default-features --features opendal-s3'
mp-env.sh -c '... cargo check --locked --no-default-features --features catalog-io'
mp-env.sh -c '... cargo check --locked --no-default-features --features server'
mp-env.sh -c '... cargo check --locked --no-default-features --features pg'
mp-env.sh -c '... cargo check --locked --no-default-features --features full'
```

`CARGO_TARGET_DIR` must be on VM-local disk; builds on the host mount are very slow.

## Conventions

- Error type is `iceberg::Result` / `iceberg::Error` everywhere. Use the helpers in `src/error.rs`
  and do not add new error enums. Wrap foreign errors with `.map_err(ext("context"))`.
- Formatting: `rustfmt.toml` (`max_width = 160`). Code must stay clippy-clean.
- Gate SQL code with `#[cfg(feature = "datafusion-sql")]` and REST code with
  `rest-multi-commit`. `index-core` must build alone.
- Public API is re-exported from `src/lib.rs`. Update the README when it changes.
- Async runtime: tokio. Do not block inside async code. Bound concurrency explicitly (point reads
  use 32).
- Keep doc comments short and factual. Explain *why* when the code works around a private upstream
  API, and name the upstream issue (#3134, #2678/#2203, #2784).
- Tests: copy the `setup()` / `append()` helpers from the existing test file that covers the area.
  Cover both `FormatVersion::V2` and `V3` for anything that touches deletes.

## When you finish a change

1. Run `cargo fmt --all -- --check`, clippy `--locked -D warnings` on default and `--all-features`,
   `cargo deny --all-features check`, and `cargo test --locked --all-features` in the sandbox. All
   must pass.
2. Update the phase status and "Still open" lists in `docs/DESIGN.md` when you close or find a gap.
3. Do not commit, push, or bump dependencies unless the user asks.

## Project skills and commands

- `.agents/skills/sandbox-cargo`: how to build and test in the VM.
- `.agents/skills/iceberg-api-check`: how to check upstream crate APIs and versions from source.
- `.agents/skills/write-integration-test`: test scaffolding and the oracle pattern.
- `/verify` (`.agents/command/verify.md`): full fmt + clippy + test + feature-matrix gate.
- `/review-correctness` (`.agents/command/review-correctness.md`): review a diff against the
  correctness rules above.
