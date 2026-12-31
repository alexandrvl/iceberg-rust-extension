//! Opt-in Parquet sidecars: per-file index data, X-ray byte maps, and mergeable statistics.
//!
//! Defaults leave every flag off. A missing, stale, or unreadable sidecar is ignored and the
//! lookup falls back to the Iceberg index table or a filtered scan.

mod build;
mod codec;
mod config;
mod probe;

use std::collections::HashMap;
use std::sync::Arc;

use futures::TryStreamExt;
use iceberg::spec::{Datum, TableMetadata};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, Result, TableIdent};

pub use config::{DEFAULT_SIDECAR_BLOCK_BYTES, PROP_SIDECAR_BLOCK_BYTES, PROP_SIDECAR_INDEX_DATA, PROP_SIDECAR_STATISTICS, PROP_SIDECAR_XRAY, SidecarConfig};
pub use probe::{ByteRange, ColumnStats, SidecarProbe, TableStats};

use codec::Sidecar;

/// Builds and reads sidecars for tables in one catalog.
pub struct SidecarManager {
    catalog: Arc<dyn Catalog>,
}

/// Outcome of [`SidecarManager::refresh`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SidecarRefresh {
    /// Live Parquet data files that were examined.
    pub files: usize,
    /// Sidecars written or replaced.
    pub written: usize,
    /// Files skipped because every enabled section was already current.
    pub skipped: usize,
}

impl SidecarManager {
    /// Manager for tables in `catalog`.
    pub fn new(catalog: Arc<dyn Catalog>) -> Self {
        Self { catalog }
    }

    /// Write sidecar flags onto the base table. Unset flags stay off.
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded or the property commit fails.
    pub async fn set_config(&self, ident: &TableIdent, config: &SidecarConfig) -> Result<()> {
        let table = self.catalog.load_table(ident).await?;
        let tx = Transaction::new(&table);
        let mut action = tx.update_table_properties();
        for (k, v) in config.to_properties() {
            action = action.set(k, v);
        }
        let tx = action.apply(tx)?;
        tx.commit(self.catalog.as_ref()).await?;
        Ok(())
    }

    /// Build sidecars for live Parquet data files that lack a current sidecar.
    /// No-op when every sidecar flag is off.
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded, a data file cannot be read, or a
    /// sidecar cannot be written.
    pub async fn refresh(&self, ident: &TableIdent) -> Result<SidecarRefresh> {
        let table = self.catalog.load_table(ident).await?;
        refresh_table(&table).await
    }

    /// Merge statistics sidecars of the live snapshot. Empty when the flag is off or no
    /// sidecar is current.
    ///
    /// # Errors
    ///
    /// Returns an error when the table cannot be loaded or a sidecar cannot be read.
    pub async fn merged_statistics(&self, ident: &TableIdent) -> Result<TableStats> {
        let table = self.catalog.load_table(ident).await?;
        probe::merged_statistics(&table).await
    }
}

/// Config stored on `table`. Missing properties keep every flag off.
pub fn config_of(metadata: &TableMetadata) -> SidecarConfig {
    SidecarConfig::from_properties(metadata.properties())
}

/// Write sidecars for newly created data files when any flag is on.
pub(crate) async fn write_new_files(table: &Table, files: &[iceberg::spec::DataFile]) -> Result<()> {
    let cfg = config_of(table.metadata());
    if !cfg.any_enabled() {
        return Ok(());
    }
    for file in files {
        if file.file_format() != iceberg::spec::DataFileFormat::Parquet {
            continue;
        }
        build::write_sidecar(table, file.file_path(), file.file_size_in_bytes(), file.record_count(), &cfg).await?;
    }
    Ok(())
}

pub(crate) async fn refresh_table(table: &Table) -> Result<SidecarRefresh> {
    let cfg = config_of(table.metadata());
    let mut out = SidecarRefresh::default();
    if !cfg.any_enabled() {
        return Ok(out);
    }
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(out);
    };
    let tasks: Vec<_> = table
        .scan()
        .snapshot_id(snapshot.snapshot_id())
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await?;
    let mut seen = HashMap::new();
    for task in tasks {
        if task.data_file_format() != iceberg::spec::DataFileFormat::Parquet {
            continue;
        }
        let path = task.data_file_path().to_string();
        if seen.insert(path.clone(), ()).is_some() {
            continue;
        }
        out.files += 1;
        if let Some(existing) = load_sidecar(table.file_io(), &path, task.file_size_in_bytes(), task.record_count().unwrap_or(0)).await?
            && existing.covers(&cfg)
        {
            out.skipped += 1;
            continue;
        }
        build::write_sidecar(table, &path, task.file_size_in_bytes(), task.record_count().unwrap_or(0), &cfg).await?;
        out.written += 1;
    }
    Ok(out)
}

pub(crate) async fn load_sidecar(file_io: &iceberg::io::FileIO, data_path: &str, file_size: u64, row_count: u64) -> Result<Option<Sidecar>> {
    let path = sidecar_path(data_path);
    let input = match file_io.new_input(&path) {
        Ok(input) => input,
        Err(_) => return Ok(None),
    };
    let bytes = match input.read().await {
        Ok(bytes) => bytes,
        Err(_) => return Ok(None),
    };
    match codec::decode(&bytes) {
        Ok(sidecar) if sidecar.file_size == file_size && sidecar.row_count == row_count => Ok(Some(sidecar)),
        _ => Ok(None),
    }
}

pub(crate) fn sidecar_path(data_path: &str) -> String {
    format!("{data_path}.sidecar")
}

/// Probe one file's index-data section for `column IN keys`. `None` means no usable sidecar.
pub(crate) async fn probe_file(
    file_io: &iceberg::io::FileIO,
    data_path: &str,
    file_size: u64,
    row_count: u64,
    column: &str,
    keys: &[Datum],
) -> Result<Option<SidecarProbe>> {
    let Some(sidecar) = load_sidecar(file_io, data_path, file_size, row_count).await? else {
        return Ok(None);
    };
    match sidecar.index.as_ref() {
        Some(index) => Ok(probe::probe_index(index, column, keys)),
        None => Ok(None),
    }
}

/// Whether a current X-ray sidecar exists for this data file.
pub(crate) async fn has_xray(file_io: &iceberg::io::FileIO, data_path: &str, file_size: u64, row_count: u64) -> Result<bool> {
    Ok(load_sidecar(file_io, data_path, file_size, row_count).await?.is_some_and(|s| s.xray.is_some()))
}

/// Map `(column, rows)` to byte ranges using a current X-ray. `None` when the sidecar is absent.
pub async fn xray_ranges(
    file_io: &iceberg::io::FileIO,
    data_path: &str,
    file_size: u64,
    row_count: u64,
    column: &str,
    rows: &[i64],
) -> Result<Option<Vec<ByteRange>>> {
    let Some(sidecar) = load_sidecar(file_io, data_path, file_size, row_count).await? else {
        return Ok(None);
    };
    Ok(sidecar.xray.as_ref().map(|xray| probe::xray_ranges(xray, column, rows)))
}

pub(crate) async fn file_statistics(file_io: &iceberg::io::FileIO, data_path: &str, file_size: u64, row_count: u64) -> Result<Option<Vec<ColumnStats>>> {
    Ok(load_sidecar(file_io, data_path, file_size, row_count).await?.and_then(|s| s.stats))
}

pub(crate) fn referenced_sidecar_paths(data_paths: impl IntoIterator<Item = String>) -> Vec<String> {
    data_paths.into_iter().map(|p| sidecar_path(&p)).collect()
}
