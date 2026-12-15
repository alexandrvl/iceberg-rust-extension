//! # iceberg-index-ext
//!
//! Zero-fork secondary indexes for `apache/iceberg-rust`, stored as separate Iceberg tables.
//! See `docs/DESIGN.md` for the design and phase plan.
//!
//! ```ignore
//! let mgr = IndexManager::new(catalog.clone());
//! mgr.create_index(&ident, "idx_email", "email", Default::default()).await?;
//! let rows = IndexedQuery::new(catalog).get_by_keys(&ident, "email", &[Datum::string("a@x")], None).await?;
//! ```

pub mod arrow_util;
#[cfg(feature = "catalog-io")]
pub mod catalog_io;
pub mod commit;
#[cfg(feature = "datafusion-sql")]
mod ddl;
pub mod delete_writer;
pub mod deletes;
mod error;
pub mod failure;
pub mod maintenance;
pub mod manager;
pub mod mutate;
pub mod optimize;
#[cfg(feature = "pg")]
pub mod pg;
#[cfg(feature = "datafusion-sql")]
mod pg_catalog;
pub mod point_reader;
mod pointer_path;
pub mod query;
mod rebase;
pub mod registry;
#[cfg(feature = "rest-multi-commit")]
pub mod rest_commit;
pub mod runtime;
pub mod schema;
#[cfg(feature = "server")]
pub mod server;
pub mod snapshot;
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
pub use commit::{CatalogSwapCommitter, CommitGuard, CommitPhase, TableChange, TableCommitter};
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
pub use mutate::{MutationOutcome, RowMutator, Selection, WriteMode, WriteOutcome};
pub use optimize::{
    FlightWindow, HEALTH_DATA_FILES_THRESHOLD, HEALTH_MANIFESTS_THRESHOLD, IndexCostEstimate, IndexCostPolicy, MAINTAINER_MANIFEST_REWRITE_MIN, OptimizeAction,
    OptimizePolicy, TableHealth, TableHealthCache, decide, estimate_index, inspect_table, recommend_index,
};
pub use query::{IndexCombine, IndexProbe, IndexedQuery, LookupResult, LookupStats};
pub use registry::{IncludedColumn, IndexDefinition, IndexOrigin, IndexUse, PartitionSource, PartitionStrategy};
pub use runtime::{CatalogRuntime, IndexDefaults, PROP_PRIMARY_KEY, PROP_WRITE_MODE, TablePolicy};
