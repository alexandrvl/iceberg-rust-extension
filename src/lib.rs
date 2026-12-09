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

mod arrow_util;
pub mod commit;
pub mod delete_writer;
pub mod deletes;
mod error;
pub mod maintenance;
pub mod manager;
pub mod mutate;
pub mod optimize;
pub mod point_reader;
mod pointer_path;
pub mod query;
mod rebase;
pub mod registry;
#[cfg(feature = "rest-multi-commit")]
pub mod rest_commit;
pub mod schema;
#[cfg(feature = "server")]
pub mod server;
pub mod snapshot;
#[cfg(feature = "datafusion-sql")]
pub mod sql;
mod tap;

pub use commit::{CatalogSwapCommitter, CommitGuard, CommitPhase, TableChange, TableCommitter};
pub use maintenance::{
    DataCompaction, DataCompactionOptions, ExpireOptions, ExpireOutcome, FileLister, IndexCompaction, ListedFile, LocalFileLister, Maintenance,
    ManifestRewrite, OrphanOptions, OrphanOutcome, PartitionDrop, RewriteOrder,
};
pub use manager::{CreateIndexOptions, IndexManager, RefreshOutcome};
pub use mutate::{MutationOutcome, RowMutator, Selection, WriteMode, WriteOutcome};
pub use optimize::{
    FlightWindow, IndexCostEstimate, IndexCostPolicy, OptimizeAction, OptimizePolicy, TableHealth, TableHealthCache, decide, estimate_index, inspect_table,
    recommend_index,
};
pub use query::{IndexCombine, IndexProbe, IndexedQuery, LookupResult, LookupStats};
pub use registry::{IncludedColumn, IndexDefinition, IndexOrigin, IndexUse, PartitionSource, PartitionStrategy};
