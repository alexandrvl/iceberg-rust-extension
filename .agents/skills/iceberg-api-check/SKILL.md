---
name: iceberg-api-check
description: Verify what the published iceberg / iceberg-datafusion / parquet / datafusion crates actually expose (pub vs pub(crate), signatures, dependency versions) by reading their sources in the cargo registry. Use before relying on an upstream API, when a compile error says an item is private, or before bumping any dependency.
---

# Checking upstream APIs from source

Do not rely on docs or memory. Several published claims about these crates turned out wrong; the
verified facts are in `docs/DESIGN.md` §0. Read the sources that were actually downloaded.

## Locate the sources (inside the VM)

```sh
mp-env.sh -c 'ls -d ~/.cargo/registry/src/*/iceberg-0.11.* ~/.cargo/registry/src/*/iceberg-datafusion-* ~/.cargo/registry/src/*/datafusion-5*'
```

If they are missing, run `cargo fetch` in the project first.

## Common checks

- Visibility: `grep -rn "pub(crate) fn build\|mod delete_vector" <iceberg-src>/src`.
  Look for `pub use` re-exports in `lib.rs` and `mod.rs`.
- Versions iceberg depends on: `grep -A2 '^\[dependencies.arrow-array\]\|^\[dependencies.parquet\]' <iceberg-src>/Cargo.toml`.
  Our arrow/parquet pins must match them exactly. Otherwise two arrow versions end up in the
  graph, and `RecordBatch` types no longer unify.
- Resolved graph: `cargo tree -i arrow-array --all-features` should list a single version.
- New releases: `cargo search iceberg --limit 5`, then check whether upstream issues #3134,
  #2678/#2203, or #2784 landed. Each one can replace local code (`snapshot.rs`,
  `delete_writer.rs`, `rest_commit.rs`, `commit.rs`).

## When something is private

Re-implement it locally with a doc comment that names the upstream item and issue. Never fork or
vendor. Existing examples: DV decode in `src/deletes.rs`, and spec id passed alongside `DataFile`
in `src/snapshot.rs`.
