//! Process-wide handles shared by every request.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use iceberg::Catalog;
use iceberg::TableIdent;
use iceberg::table::Table;

use crate::commit::TableCommitter;
use crate::maintenance::{INDEX_BUCKET_FILE_LIMIT, Maintenance};
use crate::mutate::RowMutator;
use crate::query::IndexedQuery;

use super::config::ServerConfig;
use super::group::{TableWriteLocks, WriteGroups};

/// Catalog, committer, and the allowlist for one process.
pub struct AppState {
    pub catalog: Arc<dyn Catalog>,
    pub committer: Arc<dyn TableCommitter>,
    pub query: IndexedQuery,
    pub mutator: RowMutator,
    pub config: ServerConfig,
    pub(crate) groups: WriteGroups,
    pub(crate) write_locks: TableWriteLocks,
    compactor: IndexCompactor,
}

impl AppState {
    /// Build state around an already opened catalog. Tests use this with `MemoryCatalog`.
    pub fn new(catalog: Arc<dyn Catalog>, committer: Arc<dyn TableCommitter>, config: ServerConfig) -> Self {
        let query = IndexedQuery::new(catalog.clone());
        let mutator = RowMutator::new(catalog.clone(), committer.clone());
        let write_locks = TableWriteLocks::default();
        let groups = WriteGroups::new(
            config.server.group_commit_linger_ms,
            config.server.group_commit_max_batch_rows,
            write_locks.clone(),
        );
        Self {
            catalog,
            committer,
            query,
            mutator,
            groups,
            write_locks,
            config,
            compactor: IndexCompactor::default(),
        }
    }

    /// Open the catalog named in `config`.
    pub async fn connect(config: ServerConfig) -> iceberg::Result<Arc<Self>> {
        let (catalog, committer) = config.connect().await?;
        Ok(Arc::new(Self::new(catalog, committer, config)))
    }
}

#[derive(Default)]
struct CompactJob {
    running: bool,
    /// A commit arrived while a compaction of this table was already running.
    again: bool,
}

/// One background index compaction per table. A later commit sets [`CompactJob::again`]
/// instead of starting a second task.
#[derive(Default)]
struct IndexCompactor {
    jobs: Mutex<HashMap<String, CompactJob>>,
}

impl IndexCompactor {
    /// `true` when the caller should spawn the task. A table that is already compacting
    /// only records that another pass is needed.
    fn begin(&self, key: &str) -> bool {
        let mut jobs = self.jobs.lock().unwrap();
        let job = jobs.entry(key.to_string()).or_default();
        if job.running {
            job.again = true;
            false
        } else {
            job.running = true;
            job.again = false;
            true
        }
    }

    /// After one pass: `true` when another pass was requested while this one ran.
    fn again(&self, key: &str) -> bool {
        let mut jobs = self.jobs.lock().unwrap();
        let Some(job) = jobs.get_mut(key) else {
            return false;
        };
        if job.again {
            job.again = false;
            true
        } else {
            job.running = false;
            false
        }
    }
}

/// After a successful write, compact in the background when a cached index plan already
/// shows a bucket over [`INDEX_BUCKET_FILE_LIMIT`]. Does not plan files and does not wait.
pub(crate) fn schedule_index_compaction(state: &Arc<AppState>, table: &Table, ident: &TableIdent) {
    let uuid = table.metadata().uuid().to_string();
    let over = state.query.cached_index_bucket_over(&uuid, INDEX_BUCKET_FILE_LIMIT) || state.mutator.cached_index_bucket_over(&uuid, INDEX_BUCKET_FILE_LIMIT);
    if !over {
        return;
    }
    let key = ident.to_string();
    if !state.compactor.begin(&key) {
        return;
    }
    let state = Arc::clone(state);
    let ident = ident.clone();
    tokio::spawn(async move {
        loop {
            let maint = Maintenance::new(Arc::clone(&state.catalog), Arc::clone(&state.committer));
            if let Err(e) = maint.compact_indexes(&ident).await {
                tracing::warn!("background index compaction of {ident} failed: {e}");
            }
            if !state.compactor.again(&key) {
                break;
            }
        }
    });
}
