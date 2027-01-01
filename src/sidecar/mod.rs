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
use iceberg::spec::{Datum, Schema, TableMetadata};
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

/// Largest sidecar object the query path will read. A larger file is ignored and the data file is scanned.
pub(crate) const MAX_SIDECAR_BYTES: u64 = 64 * 1024 * 1024;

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
        if let Some(existing) = load_sidecar(
            table.file_io(),
            &path,
            task.file_size_in_bytes(),
            task.record_count().unwrap_or(0),
            table.metadata().current_schema(),
        )
        .await?
            && existing.covers(&cfg, table.metadata().current_schema())
        {
            out.skipped += 1;
            continue;
        }
        build::write_sidecar(table, &path, task.file_size_in_bytes(), task.record_count().unwrap_or(0), &cfg).await?;
        out.written += 1;
    }
    Ok(out)
}

pub(crate) async fn load_sidecar(file_io: &iceberg::io::FileIO, data_path: &str, file_size: u64, row_count: u64, schema: &Schema) -> Result<Option<Sidecar>> {
    let path = sidecar_path(data_path);
    let input = match file_io.new_input(&path) {
        Ok(input) => input,
        Err(_) => return Ok(None),
    };
    match input.metadata().await {
        Ok(meta) if meta.size > MAX_SIDECAR_BYTES => return Ok(None),
        Ok(_) => {}
        Err(_) => return Ok(None),
    }
    let bytes = match input.read().await {
        Ok(bytes) => bytes,
        Err(_) => return Ok(None),
    };
    if bytes.len() as u64 > MAX_SIDECAR_BYTES {
        return Ok(None);
    }
    match codec::decode(&bytes) {
        Ok(sidecar)
            if sidecar.file_size == file_size
                && sidecar.row_count == row_count
                && sidecar.file_id == build::file_id_of(data_path)
                && sidecar.matches_schema(schema) =>
        {
            Ok(Some(sidecar))
        }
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
    schema: &Schema,
    column: &str,
    keys: &[Datum],
) -> Result<Option<SidecarProbe>> {
    let Some(sidecar) = load_sidecar(file_io, data_path, file_size, row_count, schema).await? else {
        return Ok(None);
    };
    match sidecar.index.as_ref() {
        Some(index) => Ok(probe::probe_index(index, column, keys, row_count)),
        None => Ok(None),
    }
}

/// Whether a current X-ray sidecar exists for this data file.
pub(crate) async fn has_xray(file_io: &iceberg::io::FileIO, data_path: &str, file_size: u64, row_count: u64, schema: &Schema) -> Result<bool> {
    Ok(load_sidecar(file_io, data_path, file_size, row_count, schema)
        .await?
        .is_some_and(|s| s.xray.is_some()))
}

/// Map `(column, rows)` to byte ranges using a current X-ray. `None` when the sidecar is absent.
pub async fn xray_ranges(
    file_io: &iceberg::io::FileIO,
    data_path: &str,
    file_size: u64,
    row_count: u64,
    schema: &Schema,
    column: &str,
    rows: &[i64],
) -> Result<Option<Vec<ByteRange>>> {
    let Some(sidecar) = load_sidecar(file_io, data_path, file_size, row_count, schema).await? else {
        return Ok(None);
    };
    Ok(sidecar.xray.as_ref().map(|xray| probe::xray_ranges(xray, column, rows)))
}

pub(crate) async fn file_statistics(
    file_io: &iceberg::io::FileIO,
    data_path: &str,
    file_size: u64,
    row_count: u64,
    schema: &Schema,
) -> Result<Option<Vec<ColumnStats>>> {
    Ok(load_sidecar(file_io, data_path, file_size, row_count, schema).await?.and_then(|s| s.stats))
}

pub(crate) fn referenced_sidecar_paths(data_paths: impl IntoIterator<Item = String>) -> Vec<String> {
    data_paths.into_iter().map(|p| sidecar_path(&p)).collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use futures::TryStreamExt;
    use iceberg::arrow::schema_to_arrow_schema;
    use iceberg::expr::Reference;
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{DataFileFormat, Datum, FormatVersion, NestedField, PrimitiveType, Schema, Type};
    use iceberg::table::Table;
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
    use iceberg::writer::file_writer::ParquetWriterBuilder;
    use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
    use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
    use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
    use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
    use parquet::file::properties::WriterProperties;

    use super::*;
    use crate::query::IndexedQuery;

    struct Env {
        dir: tempfile::TempDir,
        catalog: Arc<dyn Catalog>,
        ident: TableIdent,
    }

    async fn setup() -> Env {
        let dir = tempfile::tempdir().unwrap();
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "mem",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), dir.path().to_str().unwrap().to_string())]),
            )
            .await
            .unwrap();
        let catalog: Arc<dyn Catalog> = Arc::new(catalog);
        let ns = NamespaceIdent::new("ns".into());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let schema = Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))),
                Arc::new(NestedField::optional(2, "email", Type::Primitive(PrimitiveType::String))),
                Arc::new(NestedField::optional(3, "amount", Type::Primitive(PrimitiveType::Long))),
            ])
            .build()
            .unwrap();
        let creation = TableCreation::builder()
            .name("orders".into())
            .schema(schema)
            .format_version(FormatVersion::V2)
            .build();
        catalog.create_table(&ns, creation).await.unwrap();
        Env {
            dir,
            catalog,
            ident: TableIdent::new(ns, "orders".into()),
        }
    }

    async fn append(env: &Env, ids: std::ops::Range<i64>) -> Table {
        let table = env.catalog.load_table(&env.ident).await.unwrap();
        let schema = table.metadata().current_schema().clone();
        let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        let props = WriterProperties::builder().set_max_row_group_row_count(Some(64)).build();
        let ids: Vec<i64> = ids.collect();
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(props, schema.clone()),
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata()).unwrap(),
            DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet),
        );
        let mut w = DataFileWriterBuilder::new(rolling).build(None).await.unwrap();
        let batch = RecordBatch::try_new(
            arrow,
            vec![
                Arc::new(Int64Array::from(ids.clone())) as ArrayRef,
                Arc::new(StringArray::from(ids.iter().map(|i| format!("user{}@example.com", i % 50)).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(ids.iter().map(|i| i * 10).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        w.write(batch).await.unwrap();
        let files = w.close().await.unwrap();
        let tx = Transaction::new(&table);
        let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
        tx.commit(env.catalog.as_ref()).await.unwrap()
    }

    fn ids(batches: &[RecordBatch]) -> Vec<i64> {
        let mut v: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                let c = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().clone();
                (0..c.len()).map(move |i| c.value(i))
            })
            .collect();
        v.sort();
        v
    }

    async fn scan_ids(env: &Env, keys: &[&str]) -> Vec<i64> {
        let table = env.catalog.load_table(&env.ident).await.unwrap();
        let batches: Vec<RecordBatch> = table
            .scan()
            .with_filter(Reference::new("email").is_in(keys.iter().map(|k| Datum::string(*k))))
            .build()
            .unwrap()
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        ids(&batches)
    }

    fn sidecar_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut out = Vec::new();
        fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            let Ok(entries) = std::fs::read_dir(dir) else { return };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, out);
                } else if path.extension().and_then(|e| e.to_str()) == Some("sidecar") {
                    out.push(path);
                }
            }
        }
        walk(root, &mut out);
        out
    }

    #[tokio::test]
    async fn missing_sidecar_column_matches_scan() {
        let env = setup().await;
        append(&env, 0..80).await;
        SidecarManager::new(env.catalog.clone())
            .set_config(
                &env.ident,
                &SidecarConfig {
                    index_data: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
        let files = sidecar_files(env.dir.path());
        assert!(!files.is_empty());
        for path in &files {
            let bytes = std::fs::read(path).unwrap();
            let mut sidecar = codec::decode(&bytes).unwrap();
            let index = sidecar.index.as_mut().expect("index section");
            index.columns.retain(|c| c.name != "email");
            std::fs::write(path, codec::encode(&sidecar).unwrap()).unwrap();
        }
        let q = IndexedQuery::new(env.catalog.clone());
        let keys = vec![Datum::string("user3@example.com")];
        let got = q.get_by_keys(&env.ident, "email", &keys, None).await.unwrap();
        assert_eq!(ids(&got.batches), scan_ids(&env, &["user3@example.com"]).await);
        assert!(!ids(&got.batches).is_empty());
        assert!(got.stats.sidecar_scan_files > 0);
    }

    #[tokio::test]
    async fn mismatched_file_id_is_ignored_and_lookup_matches_scan() {
        let env = setup().await;
        append(&env, 0..40).await;
        SidecarManager::new(env.catalog.clone())
            .set_config(
                &env.ident,
                &SidecarConfig {
                    index_data: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
        let files = sidecar_files(env.dir.path());
        assert!(!files.is_empty());
        for path in &files {
            let bytes = std::fs::read(path).unwrap();
            let mut sidecar = codec::decode(&bytes).unwrap();
            sidecar.file_id ^= 1;
            std::fs::write(path, codec::encode(&sidecar).unwrap()).unwrap();
        }
        let q = IndexedQuery::new(env.catalog.clone());
        let keys = vec![Datum::string("user3@example.com")];
        let got = q.get_by_keys(&env.ident, "email", &keys, None).await.unwrap();
        assert_eq!(ids(&got.batches), scan_ids(&env, &["user3@example.com"]).await);
        assert!(got.stats.sidecar_scan_files > 0);
        assert!(!got.stats.used_index);
        let refresh = SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
        assert!(refresh.written > 0, "{refresh:?}");
    }

    #[tokio::test]
    async fn oversized_sidecar_is_ignored_and_lookup_matches_scan() {
        let env = setup().await;
        append(&env, 0..40).await;
        SidecarManager::new(env.catalog.clone())
            .set_config(
                &env.ident,
                &SidecarConfig {
                    index_data: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
        let files = sidecar_files(env.dir.path());
        assert!(!files.is_empty());
        for path in &files {
            let huge = vec![0u8; (MAX_SIDECAR_BYTES as usize) + 1];
            std::fs::write(path, huge).unwrap();
        }
        let q = IndexedQuery::new(env.catalog.clone());
        let keys = vec![Datum::string("user3@example.com")];
        let got = q.get_by_keys(&env.ident, "email", &keys, None).await.unwrap();
        assert_eq!(ids(&got.batches), scan_ids(&env, &["user3@example.com"]).await);
        assert!(got.stats.sidecar_scan_files > 0);
    }

    #[tokio::test]
    async fn huge_untrusted_last_row_matches_scan() {
        let env = setup().await;
        append(&env, 0..40).await;
        SidecarManager::new(env.catalog.clone())
            .set_config(
                &env.ident,
                &SidecarConfig {
                    index_data: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        SidecarManager::new(env.catalog.clone()).refresh(&env.ident).await.unwrap();
        let files = sidecar_files(env.dir.path());
        assert!(!files.is_empty());
        for path in &files {
            let bytes = std::fs::read(path).unwrap();
            let mut sidecar = codec::decode(&bytes).unwrap();
            let index = sidecar.index.as_mut().expect("index section");
            for col in &mut index.columns {
                for block in &mut col.blocks {
                    block.last_row = i64::MAX;
                }
            }
            std::fs::write(path, codec::encode(&sidecar).unwrap()).unwrap();
        }
        let q = IndexedQuery::new(env.catalog.clone());
        let keys = vec![Datum::string("user3@example.com")];
        let got = q.get_by_keys(&env.ident, "email", &keys, None).await.unwrap();
        assert_eq!(ids(&got.batches), scan_ids(&env, &["user3@example.com"]).await);
        assert!(!ids(&got.batches).is_empty());
        assert!(!got.stats.used_index);
    }
}
