---
description: Run the full quality gate (fmt, clippy, tests, feature matrix) in the sandbox
---

Run the following in the sandbox, in order, via `mp-env.sh -c 'cd ~/iceberg-rust-extension && export CARGO_TARGET_DIR=~/target/iceberg-index-ext && ...'` (see skill `sandbox-cargo`). Use a timeout of at least 900000 ms.

1. `cargo fmt --check` (if it fails, run `cargo fmt` and report the files it changed)
2. `cargo clippy --all-features --all-targets -- -D warnings`
3. `cargo check --no-default-features --features index-core`
4. `cargo check --no-default-features --features datafusion-sql`
5. `cargo check --no-default-features --features rest-multi-commit`
6. `cargo test --all-features`

Stop at the first failure, fix it if the cause is clearly in code changed in this session, then rerun from that step. End with a short table listing each step's result and the number of tests passed. $ARGUMENTS
