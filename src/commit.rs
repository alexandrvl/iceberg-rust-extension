//! Committing metadata changes built outside of `iceberg::transaction`.
//!
//! `TableCommit`'s builder is `pub(crate)` in iceberg 0.11, so a snapshot produced by this
//! crate (deletion vectors, rewrites) cannot go through `Catalog::update_table`. A
//! [`TableCommitter`] takes the raw `(requirements, updates)` of one or more tables instead:
//!
//! * [`CatalogSwapCommitter`] — for catalogs without a commit endpoint we can reach
//!   (e.g. `MemoryCatalog`): validates requirements, writes the next metadata file and swaps
//!   the catalog pointer with `drop_table` + `register_table` under a process-wide lock.
//!   Right before the swap the table's metadata location is re-checked, so commits made
//!   meanwhile through other paths (`Transaction::commit`) turn into a conflict instead of
//!   being overwritten; a failed `register_table` re-registers the previous metadata.
//!   The check-and-swap is still not atomic against *other processes*: intended for tests
//!   and single-process setups.
//! * `RestCommitter` (feature `rest-multi-commit`) — `POST /v1/{prefix}/transactions/commit`,
//!   atomic across tables, optimistic concurrency enforced by the REST server.

use std::fmt::Debug;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{Catalog, ErrorKind, MetadataLocation, Result, TableIdent, TableRequirement, TableUpdate};

/// Requirements and updates for one table (the REST `CommitTableRequest`).
#[derive(Debug, Clone, PartialEq)]
pub struct TableChange {
    pub ident: TableIdent,
    pub requirements: Vec<TableRequirement>,
    pub updates: Vec<TableUpdate>,
}

/// Opaque RAII guard returned by [`TableCommitter::acquire_commit_guard`].
pub struct CommitGuard {
    _inner: Box<dyn std::any::Any + Send + Sync>,
}

impl CommitGuard {
    pub fn new<T: Send + Sync + 'static>(inner: T) -> Self {
        Self { _inner: Box::new(inner) }
    }
}

/// Phase of a guarded commit critical section.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitPhase {
    /// Initial commit attempt after planning outside the lock; its expected snapshot may
    /// already have been superseded by a concurrent local commit.
    Initial,
    /// Rebase check, manifest rebuild, and commit executed after acquiring the guard;
    /// metadata is loaded fresh inside the critical section.
    Rebase,
}

/// Commits [`TableChange`]s to a catalog.
#[async_trait]
pub trait TableCommitter: Send + Sync + Debug {
    /// Commit all changes. A failed requirement must surface as
    /// [`ErrorKind::CatalogCommitConflicts`] so callers can rebase and retry.
    async fn commit(&self, changes: Vec<TableChange>) -> Result<()>;

    /// Whether a multi-table `commit` is all-or-nothing.
    fn atomic_multi_table(&self) -> bool;

    /// Optional serialization guard covering a multi-step commit or rebase.
    ///
    /// Default committers use lock-free OCC and return `None`. Committers that serialize
    /// local commits (e.g. `LockingCommitter`) return a guard that stays held across
    /// non-atomic index+base commits and across `can_rebase` + `rebase` + `commit`, and
    /// must not re-acquire the same lock while a guard from this task is active.
    async fn acquire_commit_guard(&self, _phase: CommitPhase) -> Option<CommitGuard> {
        None
    }
}

/// True for errors after which re-planning the change against fresh metadata may succeed.
/// Errors whose commit state is unknown carry the [`COMMIT_STATE_UNKNOWN`] context and are
/// *not* conflicts even if the server answered 409 to a retried request.
pub fn is_conflict(e: &iceberg::Error) -> bool {
    e.kind() == ErrorKind::CatalogCommitConflicts && !is_state_unknown(e)
}

/// Context key marking an error after which the commit may or may not have been applied.
pub const COMMIT_STATE_UNKNOWN: &str = "commit_state_unknown";

pub fn is_state_unknown(e: &iceberg::Error) -> bool {
    e.to_string().contains(COMMIT_STATE_UNKNOWN)
}

/// Validate `change.requirements` against `table` and apply `change.updates`.
pub fn apply_change(table: &Table, change: &TableChange) -> Result<TableMetadata> {
    for r in &change.requirements {
        r.check(Some(table.metadata()))?;
    }
    let mut builder = table.metadata().clone().into_builder(Some(table.metadata_location_result()?.to_string()));
    for u in change.updates.iter().cloned() {
        builder = u.apply(builder)?;
    }
    Ok(builder.build()?.metadata)
}

/// Pointer-swap committer, see the module docs for its (limited) safety guarantees.
#[derive(Debug)]
pub struct CatalogSwapCommitter {
    catalog: Arc<dyn Catalog>,
}

/// One lock for all swap committers in the process: two committers on the same catalog
/// must not interleave their check-then-swap sequences.
static SWAP_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

impl CatalogSwapCommitter {
    pub fn new(catalog: Arc<dyn Catalog>) -> Self {
        Self { catalog }
    }

    async fn stage(&self, change: &TableChange) -> Result<(TableMetadata, MetadataLocation, Table)> {
        let table = self.catalog.load_table(&change.ident).await?;
        let metadata = apply_change(&table, change)?;
        let location = MetadataLocation::from_str(table.metadata_location_result()?)?
            .with_next_version()
            .try_with_new_metadata(&metadata)?;
        Ok((metadata, location, table))
    }

    /// Swap `ident` from `expected` to `new`, restoring `expected` if registering fails.
    async fn swap(&self, ident: &TableIdent, expected: &str, new: String) -> Result<()> {
        let now = self.catalog.load_table(ident).await?;
        if now.metadata_location_result()? != expected {
            return Err(iceberg::Error::new(ErrorKind::CatalogCommitConflicts, format!("table {ident} changed concurrently")).with_retryable(true));
        }
        self.catalog.drop_table(ident).await?;
        if let Err(e) = self.catalog.register_table(ident, new).await {
            self.catalog.register_table(ident, expected.to_string()).await?;
            return Err(e);
        }
        Ok(())
    }
}

#[async_trait]
impl TableCommitter for CatalogSwapCommitter {
    async fn commit(&self, changes: Vec<TableChange>) -> Result<()> {
        let _guard = SWAP_LOCK.lock().await;
        // Validate every table before touching any of them.
        let mut staged = Vec::with_capacity(changes.len());
        for c in &changes {
            staged.push((c.ident.clone(), self.stage(c).await?));
        }
        for (ident, (metadata, location, table)) in staged {
            metadata.write_to(table.file_io(), &location).await?;
            self.swap(&ident, table.metadata_location_result()?, location.to_string()).await?;
        }
        Ok(())
    }

    fn atomic_multi_table(&self) -> bool {
        false
    }
}
