---
name: sandbox-cargo
description: Build, test, lint, or run any shell/cargo/git command for iceberg-index-ext inside the agent-sandbox Multipass VM via mp-env.sh. Use before running cargo test, clippy, fmt, or diagnosing build failures.
---

# Building in the sandbox

The project lives on the host and is mounted in VM `agent-sandbox` at `~/iceberg-rust-extension`.
Every command goes through the wrapper, run from the project directory on the host:

```sh
mp-env.sh -c 'cd ~/iceberg-rust-extension && export CARGO_TARGET_DIR=~/target/iceberg-index-ext && <cmd>'
```

Always set `CARGO_TARGET_DIR` to VM-local disk. Building on the host mount is very slow, and the
`/target` directory in the repo is ignored by git.

## Typical commands

| Goal | Command |
|---|---|
| All tests | `cargo test --all-features` |
| One test file | `cargo test --all-features --test mutate` |
| One test | `cargo test --all-features --test maintenance compaction_remaps_pointers_v3 -- --nocapture` |
| Lint | `cargo clippy --all-features --all-targets -- -D warnings` |
| Format | `cargo fmt` / `cargo fmt --check` |
| Feature matrix | `cargo check --no-default-features --features index-core`, `--features datafusion-sql`, `--features rest-multi-commit` |
| Docs | `cargo doc --all-features --no-deps` |

## Tips

- The first build compiles DataFusion and takes several minutes. Pass a bash `timeout` of at
  least 900000 ms, or use `background_process monitor`.
- To get the full error output, run `cargo test ... 2>&1 | tail -n 200` *inside* the `-c` string.
- If the VM is stopped, the wrapper starts it. For VM-level problems, use `multipass info agent-sandbox`.
