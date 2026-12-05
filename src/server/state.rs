//! Process-wide handles shared by every request.

use std::sync::Arc;

use iceberg::Catalog;

use crate::commit::TableCommitter;
use crate::mutate::RowMutator;
use crate::query::IndexedQuery;

use super::config::ServerConfig;
use super::group::AppendGroups;

/// Catalog, committer, and the allowlist for one process.
pub struct AppState {
    pub catalog: Arc<dyn Catalog>,
    pub committer: Arc<dyn TableCommitter>,
    pub query: IndexedQuery,
    pub mutator: RowMutator,
    pub config: ServerConfig,
    pub(crate) groups: AppendGroups,
}

impl AppState {
    /// Build state around an already opened catalog. Tests use this with `MemoryCatalog`.
    pub fn new(catalog: Arc<dyn Catalog>, committer: Arc<dyn TableCommitter>, config: ServerConfig) -> Self {
        let query = IndexedQuery::new(catalog.clone());
        let mutator = RowMutator::new(catalog.clone(), committer.clone());
        let groups = AppendGroups::new(config.server.group_commit_linger_ms, config.server.group_commit_max_batch_rows);
        Self {
            catalog,
            committer,
            query,
            mutator,
            groups,
            config,
        }
    }

    /// Open the catalog named in `config`.
    pub async fn connect(config: ServerConfig) -> iceberg::Result<Arc<Self>> {
        let (catalog, committer) = config.connect().await?;
        Ok(Arc::new(Self::new(catalog, committer, config)))
    }
}
