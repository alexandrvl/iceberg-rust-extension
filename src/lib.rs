//! # iceberg-index-ext
//!
//! Zero-fork secondary indexes for `apache/iceberg-rust`, stored as separate Iceberg tables.
//! See `docs/DESIGN.md` for the design and phase plan.
//!
//! ```no_run
//! # async fn example() -> iceberg::Result<()> {
//! # let catalog: std::sync::Arc<dyn iceberg::Catalog> = unimplemented!();
//! # let ident = iceberg::TableIdent::from_strs(["ns", "t"])?;
//! use iceberg::spec::Datum;
//! use iceberg_index_ext::{IndexManager, IndexedQuery};
//!
//! let mgr = IndexManager::new(catalog.clone());
//! mgr.create_index(&ident, "idx_email", "email", Default::default()).await?;
//! let rows = IndexedQuery::new(catalog).get_by_keys(&ident, "email", &[Datum::string("a@x")], None).await?;
//! # let _ = rows;
//! # Ok(())
//! # }
//! ```

pub(crate) mod arrow_util;
#[cfg(feature = "catalog-io")]
pub(crate) mod catalog_io;
pub(crate) mod commit;
#[cfg(feature = "datafusion-sql")]
mod ddl;
pub(crate) mod delete_writer;
pub(crate) mod deletes;
mod error;
pub(crate) mod failure;
pub(crate) mod maintenance;
pub(crate) mod manager;
#[cfg(any(feature = "server", feature = "pg"))]
pub(crate) mod metrics;
pub(crate) mod mutate;
pub(crate) mod optimize;
#[cfg(feature = "pg")]
pub mod pg;
#[cfg(feature = "datafusion-sql")]
mod pg_catalog;
pub(crate) mod point_reader;
mod pointer_path;
pub(crate) mod query;
mod rebase;
pub(crate) mod registry;
#[cfg(feature = "rest-multi-commit")]
pub(crate) mod rest_commit;
pub(crate) mod runtime;
pub(crate) mod schema;
#[cfg(feature = "server")]
pub mod server;
pub(crate) mod sidecar;
pub(crate) mod snapshot;
mod splice;
#[cfg(feature = "datafusion-sql")]
pub mod sql;
mod tap;
#[cfg(any(feature = "server", feature = "pg"))]
pub(crate) mod write_lock;

pub use arrow_util::{
    PROP_PARQUET_COMPRESSION_CODEC, PROP_PARQUET_COMPRESSION_LEVEL, PROP_PARQUET_DICT_SIZE_BYTES, PROP_PARQUET_PAGE_ROW_LIMIT, PROP_PARQUET_PAGE_SIZE_BYTES,
    PROP_PARQUET_ROW_GROUP_ROW_LIMIT, PROP_PARQUET_ROW_GROUP_SIZE_BYTES, ParquetWriterConfig, data_file_writer_properties, parse_compression_codec,
    parse_property_usize, writer_properties_builder_for_metadata, writer_properties_builder_for_table, writer_properties_builder_for_table_with_config,
    writer_properties_builder_with_config, writer_properties_for_table, writer_properties_for_table_with_config,
};
#[cfg(feature = "catalog-io")]
pub use catalog_io::{CatalogKind, CatalogSection, StorageKind, StorageSection};
pub use commit::{
    COMMIT_STATE_UNKNOWN, CatalogSwapCommitter, CommitGuard, CommitInterceptor, CommitPhase, InterceptingCommitter, TableChange, TableCommitter, is_conflict,
    is_state_unknown,
};
pub use failure::{WriteFailure, classify_write_failure, iceberg_sqlstate};
#[cfg(any(feature = "server", feature = "opendal-s3"))]
pub use maintenance::OpendalFileLister;
pub use maintenance::{
    DataCompaction, DataCompactionOptions, ExpireOptions, ExpireOutcome, FileLister, IndexCompaction, ListedFile, LocalFileLister, Maintenance,
    ManifestRewrite, OrphanOptions, OrphanOutcome, PartitionDrop, RewriteOrder,
};
pub use manager::{
    CreateIndexOptions, DEFAULT_INDEX_PAGE_ROW_LIMIT, DEFAULT_INDEX_PAGE_SIZE_BYTES, DEFAULT_INDEX_ROW_GROUP_SIZE_BYTES, IndexManager, RefreshOutcome,
};
pub use mutate::{MutationOutcome, RowFilter, RowMutator, Selection, UpdateFn, WriteMode, WriteOutcome};
pub use optimize::{
    FileCost, FlightWindow, HEALTH_DATA_FILES_THRESHOLD, HEALTH_MANIFESTS_THRESHOLD, IndexCostEstimate, IndexCostPolicy, MAINTAINER_MANIFEST_REWRITE_MIN,
    OptimizeAction, OptimizePolicy, TableHealth, TableHealthCache, collect_file_costs, decide, estimate_index, inspect_table, recommend_index,
};
pub use query::{IndexCombine, IndexProbe, IndexedQuery, LookupResult, LookupStats};
pub use registry::{IncludedColumn, IndexDefinition, IndexOrigin, IndexUse, PartitionSource, PartitionStrategy, get_index, list_indexes};
#[cfg(feature = "rest-multi-commit")]
pub use rest_commit::RestCommitter;
pub use runtime::{CatalogRuntime, IndexDefaults, PROP_PRIMARY_KEY, PROP_WRITE_MODE, TablePolicy};
pub use sidecar::{
    ByteRange, ColumnStats, DEFAULT_SIDECAR_BLOCK_BYTES, PROP_SIDECAR_BLOCK_BYTES, PROP_SIDECAR_INDEX_DATA, PROP_SIDECAR_STATISTICS, PROP_SIDECAR_XRAY,
    SidecarConfig, SidecarManager, SidecarRefresh, TableStats, xray_ranges,
};
pub use snapshot::{MANIFEST_BINPACK_MIN_MANIFESTS, SnapshotBuilder};
#[cfg(feature = "datafusion-sql")]
pub use sql::{IndexedCatalogProvider, IndexedIcebergScanExec, IndexedSchemaProvider, IndexedSession, IndexedTableProvider};

#[cfg(test)]
mod send_sync_assertions {
    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn core_types_are_send_sync() {
        assert_send_sync::<crate::IndexedQuery>();
        assert_send_sync::<crate::IndexManager>();
        assert_send_sync::<crate::RowMutator>();
        assert_send_sync::<crate::Maintenance>();
        assert_send_sync::<crate::CatalogRuntime>();
        assert_send_sync::<crate::CatalogSwapCommitter>();
        assert_send_sync::<crate::TableHealthCache>();
        assert_send_sync::<crate::query::CoveredCache>();
        assert_send_sync::<crate::SidecarManager>();
        #[cfg(feature = "rest-multi-commit")]
        assert_send_sync::<crate::RestCommitter>();
        #[cfg(feature = "datafusion-sql")]
        assert_send_sync::<crate::IndexedSession>();
    }
}
