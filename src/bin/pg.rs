//! `iceberg-pg-server` — Postgres wire frontend over an Iceberg catalog.
//!
//! `--config PATH` wins, then `CONFIG_PATH`, then `/etc/iceberg-pg/config.yaml` when that
//! file exists, then `./config.yaml`.

use std::path::PathBuf;

use iceberg_index_ext::pg::{self, PgConfig};

fn main() {
    let path = match config_path() {
        Ok(path) => path,
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(2);
        }
    };
    let config = match PgConfig::from_path(&path) {
        Ok(config) => config,
        Err(err) => {
            eprintln!("config {}: {err}", path.display());
            std::process::exit(2);
        }
    };
    init_tracing();
    let runtime = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("runtime: {err}");
            std::process::exit(1);
        }
    };
    if let Err(err) = runtime.block_on(pg::serve(config)) {
        eprintln!("postgres: {err}");
        std::process::exit(1);
    }
}

fn init_tracing() {
    let level = std::env::var("ICEBERG_LOG_LEVEL").unwrap_or_else(|_| "info".to_string());
    let filter = tracing_subscriber::EnvFilter::try_new(level).unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}

fn config_path() -> Result<PathBuf, String> {
    let mut args = std::env::args().skip(1);
    let Some(arg) = args.next() else {
        return Ok(default_config_path());
    };
    let path = if let Some(path) = arg.strip_prefix("--config=") {
        if path.is_empty() {
            return Err("--config needs a path".to_string());
        }
        PathBuf::from(path)
    } else if arg == "--config" {
        PathBuf::from(args.next().ok_or_else(|| "--config needs a path".to_string())?)
    } else {
        return Err(format!("unknown argument {arg}"));
    };
    if args.next().is_some() {
        return Err("unexpected extra argument".to_string());
    }
    Ok(path)
}

fn default_config_path() -> PathBuf {
    if let Ok(path) = std::env::var("CONFIG_PATH") {
        return PathBuf::from(path);
    }
    let etc = PathBuf::from("/etc/iceberg-pg/config.yaml");
    if etc.is_file() { etc } else { PathBuf::from("config.yaml") }
}
