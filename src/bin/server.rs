//! `iceberg-rest-server` — config path, logging, and the tokio runtime.
//!
//! `--config PATH` wins, then `CONFIG_PATH`, then `/etc/iceberg-rest/config.yaml` when that
//! file exists, then `./config.yaml`.

use std::path::PathBuf;

use iceberg_index_ext::server::{self, ServerConfig};

fn main() {
    let path = match config_path() {
        Ok(path) => path,
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(2);
        }
    };
    let config = match ServerConfig::from_path(&path) {
        Ok(config) => config,
        Err(err) => {
            eprintln!("config {}: {err}", path.display());
            std::process::exit(2);
        }
    };
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")))
        .init();
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    if let Some(workers) = config.server.workers {
        builder.worker_threads(workers);
    }
    let runtime = match builder.build() {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("runtime: {err}");
            std::process::exit(1);
        }
    };
    if let Err(err) = runtime.block_on(server::serve(config)) {
        eprintln!("server: {err}");
        std::process::exit(1);
    }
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
    let etc = PathBuf::from("/etc/iceberg-rest/config.yaml");
    if etc.is_file() { etc } else { PathBuf::from("config.yaml") }
}
