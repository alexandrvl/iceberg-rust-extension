//! DataFusion SQL layer (feature `datafusion-sql`).
//!
//! * [`IndexedCatalogProvider`] wraps `iceberg-datafusion`'s catalog provider; every base
//!   table is exposed as an [`IndexedTableProvider`].
//! * [`IndexedTableProvider::scan`] looks for a filter `col = lit`, `col IN (lits)` or an
//!   `OR` of those on one indexed column, an `AND` of those, or one cross-column `OR` of
//!   them. If found, the scan becomes an [`IndexedIcebergScanExec`] (lookup + point reads);
//!   otherwise it delegates to `IcebergTableScan`. Those filters are pushed down `Exact`
//!   (the lookup re-checks keys; a claimed filter the lookup does not serve gets a
//!   `FilterExec`), so `LIMIT` reaches the indexed scan. All other filters are `Inexact`
//!   and re-applied by DataFusion.
//! * [`IndexedSession::sql`] intercepts index DDL, `CREATE`/`DROP` schema and table, and
//!   `ALTER TABLE`. `INSERT` goes through [`RowMutator`] so indexes advance in the same commit.
//! * UDTF `iceberg_indexes('ns.table')` lists index definitions, including `use_state`, `origin`,
//!   `current_snapshot_id`, and `synced`. Maintenance functions and a virtual `pg_catalog` schema
//!   are registered on the same session.
//!
//! Index tables (`<table>__idx_<name>`) are hidden from the schema listing.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;
#[cfg(feature = "pg")]
use std::sync::Mutex;
use std::time::Instant;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, UInt32Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, Session, TableFunctionArgs, TableFunctionImpl};
use datafusion::common::{DFSchema, DataFusionError, Result as DFResult, ScalarValue};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::expr::InList;
use datafusion::logical_expr::expr_rewriter::unnormalize_col;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::expressions::Column as PhysColumn;
use datafusion::physical_expr::{PhysicalExpr, create_physical_expr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning, PlanProperties};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{self as sqlast, ObjectName, ObjectNamePart, ObjectType, Statement};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use futures::TryStreamExt;
use iceberg::spec::{Datum, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use iceberg_datafusion::physical_plan::convert_filters_to_predicate;
use iceberg_datafusion::{IcebergCatalogProvider, IcebergStaticTableProvider, to_datafusion_error};

use crate::arrow_util::conform;
use crate::commit::TableCommitter;
use crate::error::mutex_lock;
use crate::manager::{CreateIndexOptions, IndexManager, RefreshOutcome};
use crate::mutate::{RowFilter, RowMutator, Selection, UpdateFn, WriteMode};
use crate::query::{IndexCombine, IndexProbe, IndexedQuery, LookupStats};
use crate::registry::{self, IndexDefinition, IndexOrigin, IndexUse, PartitionStrategy};
use crate::runtime::IndexDefaults;

/// Name marker of index tables, hidden from listings.
const INDEX_TABLE_MARKER: &str = "__idx_";

#[cfg(feature = "pg")]
tokio::task_local! {
    /// Collects one capture per executed scan partition. Postgres drains this after `SELECT`.
    pub(crate) static LOOKUP_CAPTURE: Arc<Mutex<Vec<CapturedLookup>>>;
}

/// One executed key lookup (or scan fallback) captured for the process flight ring.
#[cfg(feature = "pg")]
#[derive(Clone)]
pub(crate) struct CapturedLookup {
    pub table: String,
    pub column: String,
    pub keys: Vec<Datum>,
    pub stats: LookupStats,
}

/// Capture buffer for the `SELECT` being planned. Planning runs on the Postgres task that
/// scoped [`LOOKUP_CAPTURE`]. Partition `execute` later runs on `tokio::task::spawn`, which
/// does not inherit task locals, so the plan node keeps this `Arc`.
#[cfg(feature = "pg")]
type LookupCapture = Arc<Mutex<Vec<CapturedLookup>>>;

#[cfg(feature = "pg")]
fn current_lookup_capture() -> Option<LookupCapture> {
    LOOKUP_CAPTURE.try_with(Arc::clone).ok()
}

#[cfg(feature = "pg")]
fn capture_lookup(capture: &Option<LookupCapture>, table: &str, column: &str, keys: &[Datum], stats: &LookupStats) {
    let Some(buf) = capture else {
        return;
    };
    if let Ok(mut slot) = mutex_lock(buf, "lookup capture") {
        slot.push(CapturedLookup {
            table: table.to_string(),
            column: column.to_string(),
            keys: keys.to_vec(),
            stats: stats.clone(),
        });
    }
}

/// Merge per-partition captures of the same table and column into one sample.
#[cfg(feature = "pg")]
pub(crate) fn merge_captured_lookups(captures: Vec<CapturedLookup>) -> Vec<CapturedLookup> {
    let mut merged: Vec<CapturedLookup> = Vec::new();
    for cap in captures {
        if let Some(existing) = merged.iter_mut().find(|m| m.table == cap.table && m.column == cap.column) {
            merge_lookup_stats(&mut existing.stats, &cap.stats);
            for key in cap.keys {
                if !existing.keys.contains(&key) {
                    existing.keys.push(key);
                }
            }
        } else {
            merged.push(cap);
        }
    }
    merged
}

#[cfg(feature = "pg")]
fn merge_lookup_stats(into: &mut LookupStats, add: &LookupStats) {
    into.index_hits += add.index_hits;
    into.stale_pointers += add.stale_pointers;
    into.deleted_rows += add.deleted_rows;
    into.point_read_files += add.point_read_files;
    into.fallback_files += add.fallback_files;
    into.catchup_files += add.catchup_files;
    into.scan_routed_files += add.scan_routed_files;
    into.used_index |= add.used_index;
    into.plan_cached &= add.plan_cached;
    into.plan_incremental |= add.plan_incremental;
    into.index_plan_cached &= add.index_plan_cached;
    into.plan_us += add.plan_us;
    into.index_us += add.index_us;
    into.point_read_us += add.point_read_us;
    into.data_scan_us += add.data_scan_us;
    into.footer_hits += add.footer_hits;
    into.footer_misses += add.footer_misses;
    into.layout_scan |= add.layout_scan;
    into.indexes_probed += add.indexes_probed;
    into.index_files_planned += add.index_files_planned;
    into.index_files_opened += add.index_files_opened;
    into.sidecar_files += add.sidecar_files;
    into.sidecar_scan_files += add.sidecar_scan_files;
    into.xray_files += add.xray_files;
}

/// Equality or `IN` on exactly one primitive column. Residual filters on other columns are ignored.
#[cfg(feature = "pg")]
fn key_lookup_from_filters(schema: &ArrowSchemaRef, filters: &[Expr]) -> Option<(String, Vec<Datum>)> {
    let mut found: Option<(String, Vec<Datum>)> = None;
    for field in schema.fields() {
        let Some(ty) = arrow_to_primitive(field.data_type()) else {
            continue;
        };
        for filter in filters {
            let Some(keys) = keys_from_filter(filter, field.name(), &ty) else {
                continue;
            };
            match &found {
                Some((col, _)) if col != field.name() => return None,
                Some(_) => {}
                None => found = Some((field.name().clone(), keys)),
            }
        }
    }
    found
}

#[cfg(feature = "pg")]
fn arrow_to_primitive(dt: &DataType) -> Option<PrimitiveType> {
    Some(match dt {
        DataType::Int32 => PrimitiveType::Int,
        DataType::Int64 => PrimitiveType::Long,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => PrimitiveType::String,
        DataType::Date32 => PrimitiveType::Date,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => PrimitiveType::Binary,
        DataType::FixedSizeBinary(16) => PrimitiveType::Uuid,
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None) => PrimitiveType::Timestamp,
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(_)) => PrimitiveType::Timestamptz,
        _ => return None,
    })
}

fn wrap_scan_metrics(input: Arc<dyn ExecutionPlan>, table: String, lookup: Option<(String, Vec<Datum>)>) -> Arc<dyn ExecutionPlan> {
    Arc::new(LookupScanExec::new(
        input,
        table,
        lookup,
        #[cfg(feature = "pg")]
        current_lookup_capture(),
    ))
}

fn df(e: iceberg::Error) -> DataFusionError {
    let message = crate::failure::client_message(&e);
    if message.contains("commit_unknown") && !e.to_string().contains("commit_unknown") {
        DataFusionError::External(message.into())
    } else {
        to_datafusion_error(e)
    }
}

// ---------------------------------------------------------------------------------------
// Catalog / schema providers
// ---------------------------------------------------------------------------------------

/// DataFusion catalog whose tables use secondary indexes.
#[derive(Debug)]
pub struct IndexedCatalogProvider {
    inner: IcebergCatalogProvider,
    query: Arc<IndexedQuery>,
    mutator: Option<Arc<RowMutator>>,
    database: String,
    /// Postgres append / merge-on-read inserts that arrive together share one snapshot.
    #[cfg(feature = "pg")]
    groups: Option<Arc<crate::write_lock::InsertGroups>>,
}

impl IndexedCatalogProvider {
    pub async fn try_new(catalog: Arc<dyn Catalog>) -> iceberg::Result<Self> {
        Self::with_query(Arc::new(IndexedQuery::new(catalog))).await
    }

    /// Share an [`IndexedQuery`] (and its metadata cache).
    pub async fn with_query(query: Arc<IndexedQuery>) -> iceberg::Result<Self> {
        let inner = IcebergCatalogProvider::try_new(query.catalog().clone()).await?;
        Ok(Self {
            inner,
            query,
            mutator: None,
            database: "iceberg".to_string(),
            #[cfg(feature = "pg")]
            groups: None,
        })
    }

    /// Name reported by `pg_database` and `current_database()`.
    pub fn with_database(mut self, name: impl Into<String>) -> Self {
        self.database = name.into();
        self
    }

    /// Enable SQL `DELETE` / `UPDATE` (merge-on-read) through `mutator`.
    pub fn with_mutator(mut self, mutator: Arc<RowMutator>) -> Self {
        self.mutator = Some(mutator);
        self
    }

    /// Group concurrent append and merge-on-read `INSERT`s. The HTTP server does not use this.
    #[cfg(feature = "pg")]
    pub(crate) fn with_insert_groups(mut self, groups: Arc<crate::write_lock::InsertGroups>) -> Self {
        self.groups = Some(groups);
        self
    }
}

impl CatalogProvider for IndexedCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        let mut names = self.inner.schema_names();
        names.push("pg_catalog".to_string());
        names
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        if name.eq_ignore_ascii_case("pg_catalog") {
            return Some(Arc::new(crate::pg_catalog::PgCatalogSchema::new(
                self.query.catalog().clone(),
                self.database.clone(),
            )));
        }
        let inner = self.inner.schema(name)?;
        Some(Arc::new(IndexedSchemaProvider {
            inner,
            namespace: NamespaceIdent::new(name.to_string()),
            query: self.query.clone(),
            mutator: self.mutator.clone(),
            #[cfg(feature = "pg")]
            groups: self.groups.clone(),
        }))
    }
}

/// Schema (namespace) provider wrapping base tables in [`IndexedTableProvider`].
#[derive(Debug)]
pub struct IndexedSchemaProvider {
    inner: Arc<dyn SchemaProvider>,
    namespace: NamespaceIdent,
    query: Arc<IndexedQuery>,
    mutator: Option<Arc<RowMutator>>,
    #[cfg(feature = "pg")]
    groups: Option<Arc<crate::write_lock::InsertGroups>>,
}

#[async_trait]
impl SchemaProvider for IndexedSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        self.inner.table_names().into_iter().filter(|n| !n.contains(INDEX_TABLE_MARKER)).collect()
    }

    async fn table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        let Some(inner) = self.inner.table(name).await? else { return Ok(None) };
        if name.contains('$') {
            return Ok(Some(inner)); // metadata tables
        }
        let ident = TableIdent::new(self.namespace.clone(), name.to_string());
        // Index definitions at planning time decide which filters are claimed `Exact`.
        let exact = match self.query.catalog().load_table(&ident).await {
            Ok(t) => ExactFilters::from_table(&t),
            Err(_) => ExactFilters::default(),
        };
        Ok(Some(Arc::new(IndexedTableProvider {
            inner,
            ident,
            query: self.query.clone(),
            mutator: self.mutator.clone(),
            exact,
            #[cfg(feature = "pg")]
            groups: self.groups.clone(),
        })))
    }

    fn register_table(&self, name: String, table: Arc<dyn TableProvider>) -> DFResult<Option<Arc<dyn TableProvider>>> {
        self.inner.register_table(name, table)
    }

    fn deregister_table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        self.inner.deregister_table(name)
    }

    fn table_exist(&self, name: &str) -> bool {
        self.inner.table_exist(name)
    }
}

// ---------------------------------------------------------------------------------------
// Table provider
// ---------------------------------------------------------------------------------------

/// Base table provider that routes key lookups on indexed columns through the index.
#[derive(Debug)]
pub struct IndexedTableProvider {
    inner: Arc<dyn TableProvider>,
    ident: TableIdent,
    query: Arc<IndexedQuery>,
    mutator: Option<Arc<RowMutator>>,
    exact: ExactFilters,
    #[cfg(feature = "pg")]
    groups: Option<Arc<crate::write_lock::InsertGroups>>,
}

/// Index snapshot used to answer `supports_filters_pushdown` (which is synchronous).
/// A filter is `Exact` when it is a pure key filter (`col = lit`, `col IN (..)`, `OR` of
/// those) on indexed columns, including one `OR` across columns. The lookup re-checks keys
/// exactly. A claimed filter the lookup does not serve is applied by `scan` itself.
/// `Exact` filters let DataFusion push `LIMIT` into the scan.
#[derive(Debug, Default, Clone)]
struct ExactFilters {
    schema: Option<iceberg::spec::SchemaRef>,
    indexes: BTreeMap<String, IndexDefinition>,
}

impl ExactFilters {
    fn from_table(t: &Table) -> Self {
        Self {
            schema: Some(t.metadata().current_schema().clone()),
            indexes: visible_indexes(registry::list_indexes(t.metadata()).unwrap_or_default()),
        }
    }

    fn is_exact(&self, f: &Expr) -> bool {
        let Some(schema) = &self.schema else { return false };
        let single = self.indexes.values().any(|def| {
            schema
                .field_by_id(def.column_field_id)
                .filter(|field| field.name == def.column)
                .and_then(|field| match field.field_type.as_ref() {
                    Type::Primitive(ty) => keys_from_filter(f, &def.column, ty),
                    _ => None,
                })
                .is_some()
        });
        single || cross_column_or(schema, &self.indexes, f).is_some()
    }
}

impl IndexedTableProvider {
    /// Wrap an existing provider (normally `IcebergTableProvider`) of table `ident`.
    /// Filters are pushed down `Inexact` unless [`Self::with_table`] is called.
    pub fn new(inner: Arc<dyn TableProvider>, ident: TableIdent, query: Arc<IndexedQuery>) -> Self {
        Self {
            inner,
            ident,
            query,
            mutator: None,
            exact: ExactFilters::default(),
            #[cfg(feature = "pg")]
            groups: None,
        }
    }

    /// Use `table`'s index definitions to claim `Exact` pushdown for key filters on indexed
    /// columns (enables `LIMIT` pushdown into the indexed scan).
    pub fn with_table(mut self, table: &Table) -> Self {
        self.exact = ExactFilters::from_table(table);
        self
    }

    /// Enable `DELETE` / `UPDATE`.
    pub fn with_mutator(mut self, mutator: Arc<RowMutator>) -> Self {
        self.mutator = Some(mutator);
        self
    }

    fn mutator(&self) -> DFResult<&Arc<RowMutator>> {
        self.mutator
            .as_ref()
            .ok_or_else(|| DataFusionError::NotImplemented("DELETE/UPDATE need a committer: create the session with IndexedSession::with_committer".into()))
    }

    /// Row selection + exact row filter for DML `filters` (an index is used when one applies).
    async fn dml_selection(&self, state: &dyn Session, filters: &[Expr]) -> DFResult<(Selection, Option<RowFilter>, Vec<String>)> {
        let table = self.query.catalog().load_table(&self.ident).await.map_err(df)?;
        let indexes = visible_indexes(registry::list_indexes(table.metadata()).map_err(df)?);
        let selection = if let Some((def, keys, _)) = choose_index(&table, &indexes, filters) {
            Selection::Keys {
                column: def.column.clone(),
                keys,
            }
        } else {
            match convert_filters_to_predicate(filters) {
                Some(p) => Selection::Predicate(p),
                None => Selection::All,
            }
        };
        let Some(conj) = filters.iter().cloned().reduce(Expr::and) else {
            return Ok((selection, None, vec![]));
        };
        let filter_cols: Vec<String> = conj.column_refs().into_iter().map(|c| c.name.clone()).collect();
        // Physical expr over exactly the columns the mutator reads (table order).
        let schema = self.schema();
        let proj: Vec<usize> = (0..schema.fields().len()).filter(|i| filter_cols.contains(schema.field(*i).name())).collect();
        let df_schema = DFSchema::try_from(schema.project(&proj)?)?;
        let phys = create_physical_expr(&conj, &df_schema, state.execution_props())?;
        let filter: RowFilter = Arc::new(move |b: &RecordBatch| {
            let v = phys
                .evaluate(b)
                .and_then(|v| v.into_array(b.num_rows()))
                .map_err(|e| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, "evaluate DML filter").with_source(e))?;
            v.as_any()
                .downcast_ref::<BooleanArray>()
                .cloned()
                .ok_or_else(|| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, "DML filter is not boolean"))
        });
        Ok((selection, Some(filter), filter_cols))
    }
}

/// Exact filter over full table rows (for UPDATE).
fn full_row_filter(state: &dyn Session, schema: &ArrowSchemaRef, filters: &[Expr]) -> DFResult<Option<RowFilter>> {
    let Some(conj) = filters.iter().cloned().reduce(Expr::and) else {
        return Ok(None);
    };
    let phys = create_physical_expr(&conj, &DFSchema::try_from(schema.clone())?, state.execution_props())?;
    Ok(Some(Arc::new(move |b: &RecordBatch| {
        let v = phys
            .evaluate(b)
            .and_then(|v| v.into_array(b.num_rows()))
            .map_err(|e| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, "evaluate DML filter").with_source(e))?;
        v.as_any()
            .downcast_ref::<BooleanArray>()
            .cloned()
            .ok_or_else(|| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, "DML filter is not boolean"))
    })))
}

type DmlFuture = std::pin::Pin<Box<dyn std::future::Future<Output = iceberg::Result<u64>> + Send>>;
type DmlThunk = Box<dyn FnOnce() -> DmlFuture + Send + Sync>;

/// Runs a DELETE/UPDATE when executed (not when planned, so `EXPLAIN` has no side effects)
/// and returns one row `count: UInt64`. Executable once.
pub(crate) struct IcebergDmlExec {
    op: &'static str,
    table: String,
    run: std::sync::Mutex<Option<DmlThunk>>,
    schema: ArrowSchemaRef,
    properties: Arc<PlanProperties>,
}

impl IcebergDmlExec {
    fn new(op: &'static str, ident: &TableIdent, run: impl FnOnce() -> DmlFuture + Send + Sync + 'static) -> Self {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new("count", DataType::UInt64, false)]));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            op,
            table: ident.to_string(),
            run: std::sync::Mutex::new(Some(Box::new(run))),
            schema,
            properties,
        }
    }
}

/// Collects the insert input and commits it with [`RowMutator::write_rows`].
/// `EXPLAIN` does not execute it. Append and merge modes both advance indexes.
struct IcebergInsertExec {
    ident: TableIdent,
    mutator: Arc<RowMutator>,
    catalog: Arc<dyn Catalog>,
    input: Arc<dyn ExecutionPlan>,
    schema: ArrowSchemaRef,
    properties: Arc<PlanProperties>,
    #[cfg(feature = "pg")]
    groups: Option<Arc<crate::write_lock::InsertGroups>>,
}

impl IcebergInsertExec {
    fn new(
        ident: TableIdent,
        mutator: Arc<RowMutator>,
        catalog: Arc<dyn Catalog>,
        input: Arc<dyn ExecutionPlan>,
        #[cfg(feature = "pg")] groups: Option<Arc<crate::write_lock::InsertGroups>>,
    ) -> Self {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new("count", DataType::UInt64, false)]));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            ident,
            mutator,
            catalog,
            input,
            schema,
            properties,
            #[cfg(feature = "pg")]
            groups,
        }
    }
}

impl fmt::Debug for IcebergInsertExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IcebergInsertExec({})", self.ident)
    }
}

impl DisplayAs for IcebergInsertExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "IcebergInsertExec: table={}", self.ident)
    }
}

impl ExecutionPlan for IcebergInsertExec {
    fn name(&self) -> &str {
        "IcebergInsertExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let [input] = <[Arc<dyn ExecutionPlan>; 1]>::try_from(children).map_err(|_| DataFusionError::Internal("INSERT expects one child".into()))?;
        Ok(Arc::new(Self {
            ident: self.ident.clone(),
            mutator: Arc::clone(&self.mutator),
            catalog: Arc::clone(&self.catalog),
            input,
            schema: Arc::clone(&self.schema),
            properties: Arc::clone(&self.properties),
            #[cfg(feature = "pg")]
            groups: self.groups.clone(),
        }))
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!("IcebergInsertExec has 1 partition, got {partition}")));
        }
        let input = Arc::clone(&self.input);
        let ident = self.ident.clone();
        let mutator = Arc::clone(&self.mutator);
        let catalog = Arc::clone(&self.catalog);
        let schema = Arc::clone(&self.schema);
        #[cfg(feature = "pg")]
        let groups = self.groups.clone();
        let fut = async move {
            let stream = input.execute(0, context)?;
            let batches: Vec<RecordBatch> = stream.try_collect().await?;
            let table = catalog.load_table(&ident).await.map_err(df)?;
            let props = table.metadata().properties();
            let mode = crate::runtime::effective_write_mode(props).map_err(df)?;
            let pk = crate::runtime::primary_key_property(props);
            if matches!(mode, WriteMode::MergeOnRead | WriteMode::MergeOnWrite) && pk.is_none() {
                return Err(plan_err(format!(
                    "merge insert into {ident} needs property {}",
                    crate::runtime::PROP_PRIMARY_KEY
                )));
            }
            let arrow = Arc::new(iceberg::arrow::schema_to_arrow_schema(table.metadata().current_schema()).map_err(df)?);
            let aligned = batches
                .iter()
                .map(|b| align_insert(b, &arrow))
                .collect::<iceberg::Result<Vec<_>>>()
                .map_err(df)?;
            #[cfg(feature = "pg")]
            if let Some(n) = crate::pg::buffer_insert_if_open(&ident, mode, pk.clone(), aligned.clone()).await.map_err(df)? {
                return Ok(RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![n]))])?);
            }
            let n = commit_insert(
                ident,
                mode,
                pk,
                aligned,
                mutator,
                #[cfg(feature = "pg")]
                groups,
            )
            .await
            .map_err(df)?;
            Ok(RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![n]))])?)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), futures::stream::once(fut))))
    }
}

fn align_insert(batch: &RecordBatch, target: &ArrowSchemaRef) -> iceberg::Result<RecordBatch> {
    let src = batch.schema();
    let cols = target
        .fields()
        .iter()
        .map(|field| match src.index_of(field.name()) {
            Ok(idx) => {
                let col = batch.column(idx);
                if col.data_type() == field.data_type() {
                    Ok(Arc::clone(col))
                } else {
                    arrow_cast::cast(col, field.data_type()).map_err(crate::error::ext("cast INSERT column"))
                }
            }
            Err(_) if field.is_nullable() => Ok(arrow_array::new_null_array(field.data_type(), batch.num_rows())),
            Err(_) => Err(crate::error::invalid(format!("INSERT is missing required column {}", field.name()))),
        })
        .collect::<iceberg::Result<Vec<_>>>()?;
    RecordBatch::try_new(target.clone(), cols).map_err(crate::error::ext("build INSERT batch"))
}

impl fmt::Debug for IcebergDmlExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IcebergDmlExec({} {})", self.op, self.table)
    }
}

impl DisplayAs for IcebergDmlExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "IcebergDmlExec: op={}, table={}", self.op, self.table)
    }
}

impl ExecutionPlan for IcebergDmlExec {
    fn name(&self) -> &str {
        "IcebergDmlExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(self: Arc<Self>, _children: Vec<Arc<dyn ExecutionPlan>>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(&self, partition: usize, _context: Arc<TaskContext>) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!("IcebergDmlExec has 1 partition, got {partition}")));
        }
        let run = mutex_lock(&self.run, "dml run")
            .map_err(df)?
            .take()
            .ok_or_else(|| DataFusionError::Execution(format!("{} on {} was already executed", self.op, self.table)))?;
        let schema = self.schema.clone();
        let fut = async move {
            let n = run().await.map_err(df)?;
            Ok(RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![n]))])?)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), futures::stream::once(fut))))
    }
}

#[async_trait]
impl TableProvider for IndexedTableProvider {
    fn schema(&self) -> ArrowSchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> DFResult<Arc<dyn ExecutionPlan>> {
        #[cfg(feature = "pg")]
        if let Some(batches) = crate::pg::overlay_for_scan(&self.ident).await.map_err(df)? {
            // Overlay rows are the session view. Leave filters and LIMIT to DataFusion.
            let mem = MemTable::try_new(self.schema(), vec![batches])?;
            let plan = mem.scan(state, projection, &[], None).await?;
            #[cfg(feature = "pg")]
            let lookup = key_lookup_from_filters(&self.schema(), filters);
            #[cfg(not(feature = "pg"))]
            let lookup = None;
            return Ok(wrap_scan_metrics(plan, self.ident.to_string(), lookup));
        }
        let table = self.query.catalog().load_table(&self.ident).await.map_err(df)?;
        let indexes = visible_indexes(registry::list_indexes(table.metadata()).map_err(df)?);
        let schema = self.schema();
        let planned = plan_lookup(&table, &indexes, filters);
        let served = planned.as_ref().map(|p| p.served.clone()).unwrap_or_default();
        // Filters claimed `Exact` that the chosen lookup does not serve: apply them here.
        let residual: Vec<Expr> = filters
            .iter()
            .enumerate()
            .filter(|(i, f)| !served.contains(i) && self.exact.is_exact(f))
            .map(|(_, f)| unnormalize_col(f.clone()))
            .collect();
        let out_idx: Vec<usize> = projection.cloned().unwrap_or_else(|| (0..schema.fields().len()).collect());
        let mut read_idx = out_idx.clone();
        for e in &residual {
            for c in e.column_refs() {
                if let Ok(i) = schema.index_of(&c.name)
                    && !read_idx.contains(&i)
                {
                    read_idx.push(i);
                }
            }
        }
        // DataFusion passes `limit` only when every filter is `Exact`, so the leaf may
        // apply it directly unless a residual filter still has to run on top.
        let leaf_limit = if residual.is_empty() { limit } else { None };
        let partitions = match &planned {
            Some(_) => {
                let files = self.query.file_count(&table).await.map_err(df)?;
                files.min(state.config().target_partitions()).max(1)
            }
            None => 1,
        };
        let leaf: Arc<dyn ExecutionPlan> = match planned {
            Some(plan) => {
                let exec = IndexedIcebergScanExec::new(self.query.clone(), table, plan.probes, plan.combine, Arc::new(schema.project(&read_idx)?))
                    .with_partitions(partitions)
                    .with_limit(leaf_limit);
                #[cfg(feature = "pg")]
                let exec = exec.with_capture(current_lookup_capture());
                limited_scan(exec)
            }
            // Reuse the already loaded table (no second catalog round-trip, same snapshot).
            None => {
                #[cfg(feature = "pg")]
                let lookup = key_lookup_from_filters(&schema, filters);
                #[cfg(not(feature = "pg"))]
                let lookup = None;
                let scan = IcebergStaticTableProvider::try_new_from_table(table.clone())
                    .await
                    .map_err(df)?
                    .scan(state, Some(&read_idx), filters, leaf_limit)
                    .await?;
                wrap_scan_metrics(scan, table.identifier().to_string(), lookup)
            }
        };
        let Some(conj) = residual.into_iter().reduce(Expr::and) else {
            return Ok(leaf);
        };
        let leaf_schema = leaf.schema();
        let pred = create_physical_expr(&conj, &DFSchema::try_from(leaf_schema.clone())?, state.execution_props())?;
        let mut plan: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(pred, leaf)?);
        if let Some(l) = limit {
            plan = plan.with_fetch(Some(l)).unwrap_or_else(|| Arc::new(GlobalLimitExec::new(plan, 0, Some(l))));
        }
        let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = out_idx
            .iter()
            .map(|i| {
                let name = schema.field(*i).name().clone();
                let idx = leaf_schema.index_of(&name)?;
                Ok((Arc::new(PhysColumn::new(&name, idx)) as Arc<dyn PhysicalExpr>, name))
            })
            .collect::<DFResult<_>>()?;
        Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?))
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DFResult<Vec<TableProviderFilterPushDown>> {
        #[cfg(feature = "pg")]
        if crate::pg::overlay_active(&self.ident) {
            return Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()]);
        }
        Ok(filters
            .iter()
            .map(|f| {
                if self.exact.is_exact(f) {
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Inexact
                }
            })
            .collect())
    }

    async fn insert_into(&self, _state: &dyn Session, input: Arc<dyn ExecutionPlan>, insert_op: InsertOp) -> DFResult<Arc<dyn ExecutionPlan>> {
        if insert_op != InsertOp::Append {
            return Err(DataFusionError::NotImplemented("INSERT overwrite is not supported".into()));
        }
        let mutator = self.mutator()?.clone();
        let input = if input.output_partitioning().partition_count() > 1 {
            Arc::new(CoalescePartitionsExec::new(input)) as Arc<dyn ExecutionPlan>
        } else {
            input
        };
        Ok(Arc::new(IcebergInsertExec::new(
            self.ident.clone(),
            mutator,
            self.query.catalog().clone(),
            input,
            #[cfg(feature = "pg")]
            self.groups.clone(),
        )))
    }

    async fn delete_from(&self, state: &dyn Session, filters: Vec<Expr>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let mutator = self.mutator()?.clone();
        #[cfg(feature = "pg")]
        let overlay_filter = full_row_filter(state, &self.schema(), &filters)?;
        let (selection, filter, cols) = self.dml_selection(state, &filters).await?;
        let ident = self.ident.clone();
        let table = ident.to_string();
        Ok(Arc::new(IcebergDmlExec::new("DELETE", &self.ident, move || {
            let guard_mutator = Arc::clone(&mutator);
            Box::pin(async move {
                #[cfg(feature = "pg")]
                if let Some(n) = crate::pg::buffer_delete_if_open(&ident, overlay_filter.clone()).await? {
                    return Ok(n);
                }
                guarded_mutation(table, guard_mutator, async move {
                    mutator.delete_with_filter_columns(&ident, selection, filter, &cols).await.map(|o| o.rows)
                })
                .await
            })
        })))
    }

    async fn update(&self, state: &dyn Session, assignments: Vec<(String, Expr)>, filters: Vec<Expr>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let mutator = self.mutator()?;
        let schema = self.schema();
        let df_schema = DFSchema::try_from(schema.clone())?;
        let mut exprs = Vec::with_capacity(assignments.len());
        for (name, e) in &assignments {
            let idx = schema
                .index_of(name)
                .map_err(|_| DataFusionError::Plan(format!("UPDATE: column {name} does not exist")))?;
            exprs.push((idx, create_physical_expr(e, &df_schema, state.execution_props())?));
        }
        let transform: UpdateFn = Arc::new(move |b: &RecordBatch| {
            let err = |e: DataFusionError| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, "evaluate UPDATE").with_source(e);
            let mut cols = b.columns().to_vec();
            for (idx, e) in &exprs {
                let v = e.evaluate(b).and_then(|v| v.into_array(b.num_rows())).map_err(err)?;
                let target = b.schema().field(*idx).data_type().clone();
                cols[*idx] = if v.data_type() == &target {
                    v
                } else {
                    arrow_cast::cast(&v, &target).map_err(|e| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, "cast UPDATE value").with_source(e))?
                };
            }
            RecordBatch::try_new(b.schema(), cols).map_err(|e| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, "UPDATE result").with_source(e))
        });
        // The UPDATE filter sees full rows; build it over the full schema.
        let (selection, _, _) = self.dml_selection(state, &filters).await?;
        let filter = full_row_filter(state, &schema, &filters)?;
        let mutator = mutator.clone();
        let ident = self.ident.clone();
        let table = ident.to_string();
        Ok(Arc::new(IcebergDmlExec::new("UPDATE", &self.ident, move || {
            let guard_mutator = Arc::clone(&mutator);
            Box::pin(async move {
                #[cfg(feature = "pg")]
                if let Some(n) = crate::pg::buffer_update_if_open(&ident, filter.clone(), Arc::clone(&transform)).await? {
                    return Ok(n);
                }
                guarded_mutation(table, guard_mutator, async move {
                    mutator.update(&ident, selection, filter, transform).await.map(|o| o.rows)
                })
                .await
            })
        })))
    }
}

/// Append and merge-on-read inserts join [`crate::write_lock::InsertGroups`] when the Postgres
/// server installed one. Merge-on-write and a session with no grouper still take the table
/// lock for the lookup and the commit.
async fn commit_insert(
    ident: TableIdent,
    mode: WriteMode,
    pk: Option<String>,
    batches: Vec<RecordBatch>,
    mutator: Arc<RowMutator>,
    #[cfg(feature = "pg")] groups: Option<Arc<crate::write_lock::InsertGroups>>,
) -> iceberg::Result<u64> {
    #[cfg(feature = "pg")]
    if let Some(groups) = &groups
        && matches!(mode, WriteMode::Append | WriteMode::MergeOnRead)
    {
        return groups.write(&ident, mode, pk, batches, mutator).await;
    }
    #[cfg(feature = "pg")]
    {
        let table = ident.to_string();
        let (out, _) = crate::write_lock::with_commit_table(table, async move {
            let _guard = if matches!(mode, WriteMode::MergeOnRead | WriteMode::MergeOnWrite) {
                crate::write_lock::fresh_merge_guard(mutator.committer()).await?
            } else {
                None
            };
            mutator.write_rows(&ident, mode, pk.as_deref(), batches).await
        })
        .await;
        Ok(out?.rows)
    }
    #[cfg(not(feature = "pg"))]
    {
        Ok(mutator.write_rows(&ident, mode, pk.as_deref(), batches).await?.rows)
    }
}

/// Hold the table lock across a keyed lookup and its commit. Without the `pg` feature the
/// committer has no lock and this is the mutation itself.
async fn guarded_mutation(
    table: String,
    mutator: Arc<RowMutator>,
    fut: impl std::future::Future<Output = iceberg::Result<u64>> + Send,
) -> iceberg::Result<u64> {
    #[cfg(feature = "pg")]
    {
        let (out, _) = crate::write_lock::with_commit_table(table, async move {
            let _guard = crate::write_lock::fresh_merge_guard(mutator.committer()).await?;
            fut.await
        })
        .await;
        out
    }
    #[cfg(not(feature = "pg"))]
    {
        let _ = (table, mutator);
        fut.await
    }
}

fn visible_indexes(indexes: BTreeMap<String, IndexDefinition>) -> BTreeMap<String, IndexDefinition> {
    indexes.into_iter().filter(|(_, def)| def.planner_visible()).collect()
}

struct PlannedLookup {
    combine: IndexCombine,
    probes: Vec<IndexProbe>,
    /// Filter indexes this lookup applies exactly.
    served: Vec<usize>,
}

/// Indexed filters this scan can apply. Several single-column filters are an `AND`.
/// One cross-column `OR` of indexed equalities is a union. Anything else is left to
/// [`choose_index`]'s single-index fallback only for DML; this returns `None` when no
/// index applies.
fn plan_lookup(table: &Table, indexes: &BTreeMap<String, IndexDefinition>, filters: &[Expr]) -> Option<PlannedLookup> {
    let schema = table.metadata().current_schema();
    let mut cross = Vec::new();
    for (i, f) in filters.iter().enumerate() {
        if let Some(probes) = cross_column_or(schema, indexes, f) {
            cross.push((i, probes));
        }
    }
    if cross.len() == 1 {
        let (i, mut probes) = cross.pop()?;
        attach_partition(schema, &mut probes, filters);
        return Some(PlannedLookup {
            combine: IndexCombine::Or,
            probes,
            served: vec![i],
        });
    }
    if cross.len() > 1 {
        return None;
    }
    let mut probes = Vec::new();
    let mut served = Vec::new();
    for (i, f) in filters.iter().enumerate() {
        if let Some(probe) = single_probe(schema, indexes, f) {
            probes.push(probe);
            served.push(i);
        }
    }
    if probes.is_empty() {
        None
    } else {
        attach_partition(schema, &mut probes, filters);
        Some(PlannedLookup {
            combine: IndexCombine::And,
            probes,
            served,
        })
    }
}

/// Single equalities on aligned partition sources prune index manifests.
/// A range or a multi-value `IN` is left off the probe, so every partition is read.
fn attach_partition(schema: &Schema, probes: &mut [IndexProbe], filters: &[Expr]) {
    for probe in probes.iter_mut() {
        let Some(def) = probe.def.as_ref() else { continue };
        if def.strategy != PartitionStrategy::Aligned {
            continue;
        }
        let mut seen = std::collections::HashSet::new();
        for src in &def.partition_sources {
            if src.name == probe.column || !seen.insert(src.name.as_str()) {
                continue;
            }
            let Some(field) = schema.field_by_id(src.field_id) else { continue };
            let Type::Primitive(ty) = field.field_type.as_ref() else { continue };
            for filter in filters {
                if let Some(keys) = keys_from_filter(filter, &src.name, ty)
                    && keys.len() == 1
                {
                    probe.partition.push((src.name.clone(), keys[0].clone()));
                    break;
                }
            }
        }
    }
}

fn single_probe(schema: &Schema, indexes: &BTreeMap<String, IndexDefinition>, filter: &Expr) -> Option<IndexProbe> {
    for def in indexes.values() {
        if !def.planner_visible() {
            continue;
        }
        let Some(field) = schema.field_by_id(def.column_field_id) else { continue };
        if field.name != def.column {
            continue;
        }
        let Type::Primitive(ty) = field.field_type.as_ref() else { continue };
        if let Some(keys) = keys_from_filter(filter, &def.column, ty) {
            return Some(IndexProbe {
                column: def.column.clone(),
                keys,
                def: Some(def.clone()),
                partition: Vec::new(),
            });
        }
    }
    None
}

/// `OR` of indexed equalities on more than one column. Same-column `OR` stays a single probe.
fn cross_column_or(schema: &Schema, indexes: &BTreeMap<String, IndexDefinition>, filter: &Expr) -> Option<Vec<IndexProbe>> {
    let mut probes = Vec::new();
    collect_or(schema, indexes, filter, &mut probes)?;
    if probes.len() < 2 || probes.iter().all(|p| p.column == probes[0].column) {
        return None;
    }
    let mut merged: Vec<IndexProbe> = Vec::new();
    for probe in probes {
        if let Some(existing) = merged.iter_mut().find(|p| p.column == probe.column) {
            for key in probe.keys {
                if !existing.keys.contains(&key) {
                    existing.keys.push(key);
                }
            }
        } else {
            merged.push(probe);
        }
    }
    if merged.len() < 2 { None } else { Some(merged) }
}

fn collect_or(schema: &Schema, indexes: &BTreeMap<String, IndexDefinition>, expr: &Expr, out: &mut Vec<IndexProbe>) -> Option<()> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => {
            collect_or(schema, indexes, left, out)?;
            collect_or(schema, indexes, right, out)
        }
        other => {
            out.push(single_probe(schema, indexes, other)?);
            Some(())
        }
    }
}

/// Pick the usable index whose filter yields the fewest keys; returns the index of that filter too.
fn choose_index(table: &Table, indexes: &BTreeMap<String, IndexDefinition>, filters: &[Expr]) -> Option<(IndexDefinition, Vec<Datum>, usize)> {
    let schema = table.metadata().current_schema();
    let mut best: Option<(IndexDefinition, Vec<Datum>, usize)> = None;
    for def in indexes.values() {
        if !def.planner_visible() {
            continue;
        }
        let Some(field) = schema.field_by_id(def.column_field_id) else { continue };
        if field.name != def.column {
            continue;
        }
        let Type::Primitive(ty) = field.field_type.as_ref() else { continue };
        for (i, f) in filters.iter().enumerate() {
            if let Some(keys) = keys_from_filter(f, &def.column, ty)
                && best.as_ref().is_none_or(|(_, k, _)| keys.len() < k.len())
            {
                best = Some((def.clone(), keys, i));
            }
        }
    }
    best
}

/// Keys `K` such that `filter` implies `column IN K`. `None` if the filter has another shape.
pub(crate) fn keys_from_filter(filter: &Expr, column: &str, ty: &PrimitiveType) -> Option<Vec<Datum>> {
    let mut keys = Vec::new();
    collect_keys(filter, column, ty, &mut keys)?;
    let mut uniq: Vec<Datum> = Vec::with_capacity(keys.len());
    for k in keys {
        if !uniq.contains(&k) {
            uniq.push(k);
        }
    }
    Some(uniq)
}

fn collect_keys(e: &Expr, column: &str, ty: &PrimitiveType, out: &mut Vec<Datum>) -> Option<()> {
    match e {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => {
            collect_keys(left, column, ty, out)?;
            collect_keys(right, column, ty, out)
        }
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) => {
            let lit = if is_column(left, column, ty) {
                right
            } else if is_column(right, column, ty) {
                left
            } else {
                return None;
            };
            push_literal(lit, ty, out)
        }
        Expr::InList(InList { expr, list, negated: false }) if is_column(expr, column, ty) => {
            for l in list {
                push_literal(l, ty, out)?;
            }
            Some(())
        }
        _ => None,
    }
}

/// The bare column, or a lossless widening cast of it (`int` → `bigint`).
fn is_column(e: &Expr, column: &str, ty: &PrimitiveType) -> bool {
    match e {
        Expr::Column(c) => c.name == column,
        Expr::Cast(c) => {
            matches!(ty, PrimitiveType::Int) && c.field.data_type() == &DataType::Int64 && matches!(c.expr.as_ref(), Expr::Column(col) if col.name == column)
        }
        _ => false,
    }
}

/// Push the literal as a key; NULL literals match nothing and are skipped.
fn push_literal(e: &Expr, ty: &PrimitiveType, out: &mut Vec<Datum>) -> Option<()> {
    let Expr::Literal(v, _) = e else { return None };
    if v.is_null() {
        return Some(());
    }
    out.push(scalar_to_datum(v, ty)?);
    Some(())
}

/// Convert a literal to a key of the indexed column type; `None` when not exactly representable.
pub(crate) fn scalar_to_datum(v: &ScalarValue, ty: &PrimitiveType) -> Option<Datum> {
    use ScalarValue as S;
    let int = match v {
        S::Int8(Some(x)) => Some(*x as i64),
        S::Int16(Some(x)) => Some(*x as i64),
        S::Int32(Some(x)) => Some(*x as i64),
        S::Int64(Some(x)) => Some(*x),
        S::UInt8(Some(x)) => Some(*x as i64),
        S::UInt16(Some(x)) => Some(*x as i64),
        S::UInt32(Some(x)) => Some(*x as i64),
        S::UInt64(Some(x)) => i64::try_from(*x).ok(),
        _ => None,
    };
    match (ty, v) {
        (PrimitiveType::Int, _) => int.and_then(|x| i32::try_from(x).ok()).map(Datum::int),
        (PrimitiveType::Long, _) => int.map(Datum::long),
        (PrimitiveType::String, S::Utf8(Some(s)) | S::LargeUtf8(Some(s)) | S::Utf8View(Some(s))) => Some(Datum::string(s)),
        (PrimitiveType::Uuid, S::Utf8(Some(s)) | S::LargeUtf8(Some(s)) | S::Utf8View(Some(s))) => uuid::Uuid::parse_str(s).ok().map(Datum::uuid),
        (PrimitiveType::Uuid, S::FixedSizeBinary(16, Some(b))) => uuid::Uuid::from_slice(b).ok().map(Datum::uuid),
        (PrimitiveType::Date, S::Date32(Some(d))) => Some(Datum::date(*d)),
        (PrimitiveType::Binary, S::Binary(Some(b)) | S::LargeBinary(Some(b)) | S::BinaryView(Some(b))) => Some(Datum::binary(b.iter().copied())),
        (PrimitiveType::Timestamp, S::TimestampMicrosecond(Some(x), None)) => Some(Datum::timestamp_micros(*x)),
        (PrimitiveType::Timestamptz, S::TimestampMicrosecond(Some(x), Some(_))) => Some(Datum::timestamptz_micros(*x)),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------
// Execution plan
// ---------------------------------------------------------------------------------------

/// Leaf plan executing an index lookup (`WHERE column IN keys`, or several of those) on a base table.
pub struct IndexedIcebergScanExec {
    query: Arc<IndexedQuery>,
    table: Table,
    probes: Vec<IndexProbe>,
    combine: IndexCombine,
    schema: ArrowSchemaRef,
    /// Requested row limit. Applied inside `execute` only for a single partition; a
    /// multi-partition scan reads each partition's full match set and limits once above.
    limit: Option<usize>,
    partitions: usize,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    counters: Arc<LookupCounters>,
    #[cfg(feature = "pg")]
    capture: Option<LookupCapture>,
}

impl IndexedIcebergScanExec {
    pub fn new(query: Arc<IndexedQuery>, table: Table, probes: Vec<IndexProbe>, combine: IndexCombine, schema: ArrowSchemaRef) -> Self {
        Self::with_parts(query, table, probes, combine, schema, 1)
    }

    fn with_parts(query: Arc<IndexedQuery>, table: Table, probes: Vec<IndexProbe>, combine: IndexCombine, schema: ArrowSchemaRef, partitions: usize) -> Self {
        let partitions = partitions.max(1);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        let metrics = ExecutionPlanMetricsSet::new();
        let counters = Arc::new(LookupCounters::new(&metrics));
        Self {
            query,
            table,
            probes,
            combine,
            schema,
            limit: None,
            partitions,
            properties,
            metrics,
            counters,
            #[cfg(feature = "pg")]
            capture: None,
        }
    }

    fn with_partitions(self, partitions: usize) -> Self {
        #[cfg(feature = "pg")]
        let capture = self.capture.clone();
        let next = Self::with_parts(self.query, self.table, self.probes, self.combine, self.schema, partitions).with_limit(self.limit);
        #[cfg(feature = "pg")]
        let next = next.with_capture(capture);
        next
    }

    #[cfg(feature = "pg")]
    fn with_capture(mut self, capture: Option<LookupCapture>) -> Self {
        self.capture = capture;
        self
    }

    /// Return at most `limit` rows (the lookup stops reading once it has them).
    pub fn with_limit(mut self, limit: Option<usize>) -> Self {
        self.limit = limit;
        self
    }

    pub fn limit(&self) -> Option<usize> {
        self.limit
    }

    pub fn index(&self) -> &IndexDefinition {
        self.probes[0].def.as_ref().expect("indexed scan probe")
    }

    pub fn keys(&self) -> &[Datum] {
        &self.probes[0].keys
    }
}

/// Lookup counters, registered once per plan node. `EXPLAIN ANALYZE` prints these
/// after the lookup runs, including `used_index` and the HTTP stage timings.
struct LookupCounters {
    index_hits: Count,
    stale_pointers: Count,
    deleted_rows: Count,
    point_read_files: Count,
    fallback_files: Count,
    catchup_files: Count,
    scan_routed_files: Count,
    indexes_probed: Count,
    used_index: Gauge,
    layout_scan: Gauge,
    plan_us: Count,
    index_us: Count,
    point_read_us: Count,
    data_scan_us: Count,
}

impl LookupCounters {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        let c = |name: &'static str| MetricBuilder::new(metrics).global_counter(name);
        let g = |name: &'static str| MetricBuilder::new(metrics).global_gauge(name);
        Self {
            index_hits: c("index_hits"),
            stale_pointers: c("stale_pointers"),
            deleted_rows: c("deleted_rows"),
            point_read_files: c("point_read_files"),
            fallback_files: c("fallback_files"),
            catchup_files: c("catchup_files"),
            scan_routed_files: c("scan_routed_files"),
            indexes_probed: c("indexes_probed"),
            used_index: g("used_index"),
            layout_scan: g("layout_scan"),
            plan_us: c("plan_us"),
            index_us: c("index_us"),
            point_read_us: c("point_read_us"),
            data_scan_us: c("data_scan_us"),
        }
    }

    fn record(&self, s: &LookupStats) {
        self.index_hits.add(s.index_hits);
        self.stale_pointers.add(s.stale_pointers);
        self.deleted_rows.add(s.deleted_rows);
        self.point_read_files.add(s.point_read_files);
        self.fallback_files.add(s.fallback_files);
        self.catchup_files.add(s.catchup_files);
        self.scan_routed_files.add(s.scan_routed_files);
        self.indexes_probed.add(s.indexes_probed);
        if s.used_index {
            self.used_index.set(1);
        }
        if s.layout_scan {
            self.layout_scan.set(1);
        }
        self.plan_us.add(s.plan_us as usize);
        self.index_us.add(s.index_us as usize);
        self.point_read_us.add(s.point_read_us as usize);
        self.data_scan_us.add(s.data_scan_us as usize);
    }
}

impl fmt::Debug for IndexedIcebergScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.probes.iter().map(|p| p.def.as_ref().map(|d| d.name.as_str()).unwrap_or("")).collect();
        f.debug_struct("IndexedIcebergScanExec")
            .field("table", self.table.identifier())
            .field("indexes", &names)
            .field("combine", &self.combine)
            .finish()
    }
}

impl DisplayAs for IndexedIcebergScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let cols: Vec<&str> = self.schema.fields().iter().map(|f| f.name().as_str()).collect();
        let names: Vec<&str> = self.probes.iter().map(|p| p.def.as_ref().map(|d| d.name.as_str()).unwrap_or("")).collect();
        let columns: Vec<&str> = self.probes.iter().map(|p| p.column.as_str()).collect();
        let keys: usize = self.probes.iter().map(|p| p.keys.len()).sum();
        write!(
            f,
            "IndexedIcebergScanExec: table={} index={} column={} keys={} combine={:?} projection=[{}]",
            self.table.identifier(),
            names.join(","),
            columns.join(","),
            keys,
            self.combine,
            cols.join(",")
        )?;
        if let Some(l) = self.limit {
            write!(f, " limit={l}")?;
        }
        write!(f, " partitions={}", self.partitions)?;
        Ok(())
    }
}

/// One partition applies `limit` itself. Several partitions each return their full match
/// set; the limit is one global cut after those partitions are coalesced.
fn limited_scan(exec: IndexedIcebergScanExec) -> Arc<dyn ExecutionPlan> {
    if exec.partitions > 1 && exec.limit.is_some() {
        exec.with_fetch(exec.limit).unwrap_or_else(|| Arc::new(exec))
    } else {
        Arc::new(exec)
    }
}

impl ExecutionPlan for IndexedIcebergScanExec {
    fn name(&self) -> &str {
        "IndexedIcebergScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(self: Arc<Self>, _children: Vec<Arc<dyn ExecutionPlan>>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn fetch(&self) -> Option<usize> {
        // A multi-partition leaf has not applied a global limit. Returning `Some` here would
        // let DataFusion drop the `GlobalLimitExec` above it.
        if self.partitions > 1 { None } else { self.limit }
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let limit = match (self.limit, limit) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let leaf = IndexedIcebergScanExec::with_parts(
            self.query.clone(),
            self.table.clone(),
            self.probes.clone(),
            self.combine,
            self.schema.clone(),
            self.partitions,
        )
        .with_limit(limit);
        #[cfg(feature = "pg")]
        let leaf = leaf.with_capture(self.capture.clone());
        if self.partitions > 1 && limit.is_some() {
            let coalesced = Arc::new(CoalescePartitionsExec::new(Arc::new(leaf)));
            Some(Arc::new(GlobalLimitExec::new(coalesced, 0, limit)))
        } else {
            Some(Arc::new(leaf))
        }
    }

    fn execute(&self, partition: usize, _context: Arc<TaskContext>) -> DFResult<SendableRecordBatchStream> {
        if partition >= self.partitions {
            return Err(DataFusionError::Internal(format!(
                "IndexedIcebergScanExec has {} partitions, got {partition}",
                self.partitions
            )));
        }
        let query = self.query.clone();
        let table = self.table.clone();
        let probes = self.probes.clone();
        let combine = self.combine;
        let schema = self.schema.clone();
        let counters = self.counters.clone();
        let limit = if self.partitions <= 1 { self.limit } else { None };
        let shard = Some((partition, self.partitions));
        #[cfg(feature = "pg")]
        let capture = self.capture.clone();
        let fut = async move {
            let cols: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            let r = query.get_probes_shard(&table, &probes, combine, Some(&cols), limit, shard).await.map_err(df)?;
            counters.record(&r.stats);
            #[cfg(feature = "pg")]
            if let Some(probe) = probes.first() {
                capture_lookup(&capture, &table.identifier().to_string(), &probe.column, &probe.keys, &r.stats);
            }
            let batches = r.batches.iter().map(|b| conform(b, &schema).map_err(df)).collect::<DFResult<Vec<_>>>()?;
            Ok::<_, DataFusionError>(futures::stream::iter(batches.into_iter().map(Ok)))
        };
        let stream = futures::stream::once(fut).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream)))
    }
}

/// Scan fallback (or session overlay) that reports `used_index=0` and stage timings.
struct LookupScanExec {
    input: Arc<dyn ExecutionPlan>,
    table: String,
    #[cfg_attr(not(feature = "pg"), allow(dead_code))]
    lookup: Option<(String, Vec<Datum>)>,
    metrics: ExecutionPlanMetricsSet,
    counters: Arc<LookupCounters>,
    #[cfg(feature = "pg")]
    capture: Option<LookupCapture>,
}

impl LookupScanExec {
    fn new(input: Arc<dyn ExecutionPlan>, table: String, lookup: Option<(String, Vec<Datum>)>, #[cfg(feature = "pg")] capture: Option<LookupCapture>) -> Self {
        let metrics = ExecutionPlanMetricsSet::new();
        let counters = Arc::new(LookupCounters::new(&metrics));
        Self {
            input,
            table,
            lookup,
            metrics,
            counters,
            #[cfg(feature = "pg")]
            capture,
        }
    }
}

impl fmt::Debug for LookupScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LookupScanExec").field("table", &self.table).finish()
    }
}

impl DisplayAs for LookupScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "LookupScanExec: table={}", self.table)
    }
}

impl ExecutionPlan for LookupScanExec {
    fn name(&self) -> &str {
        "LookupScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let input = children
            .into_iter()
            .next()
            .ok_or_else(|| DataFusionError::Internal("LookupScanExec needs one child".into()))?;
        Ok(Arc::new(Self::new(
            input,
            self.table.clone(),
            self.lookup.clone(),
            #[cfg(feature = "pg")]
            self.capture.clone(),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn fetch(&self) -> Option<usize> {
        self.input.fetch()
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let input = self.input.with_fetch(limit)?;
        Some(Arc::new(Self::new(
            input,
            self.table.clone(),
            self.lookup.clone(),
            #[cfg(feature = "pg")]
            self.capture.clone(),
        )))
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> DFResult<SendableRecordBatchStream> {
        let mut input = self.input.execute(partition, context)?;
        let schema = self.schema();
        let mut finish = ScanFinish {
            counters: self.counters.clone(),
            table: self.table.clone(),
            lookup: self.lookup.clone(),
            #[cfg(feature = "pg")]
            capture: self.capture.clone(),
            started: Instant::now(),
            finished: false,
        };
        let stream = futures::stream::poll_fn(move |cx| match futures::Stream::poll_next(input.as_mut(), cx) {
            std::task::Poll::Ready(Some(item)) => std::task::Poll::Ready(Some(item)),
            std::task::Poll::Ready(None) => {
                finish.finish();
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// Records scan stats when the stream ends or is dropped after a `LIMIT`.
struct ScanFinish {
    counters: Arc<LookupCounters>,
    #[cfg_attr(not(feature = "pg"), allow(dead_code))]
    table: String,
    #[cfg_attr(not(feature = "pg"), allow(dead_code))]
    lookup: Option<(String, Vec<Datum>)>,
    #[cfg(feature = "pg")]
    capture: Option<LookupCapture>,
    started: Instant,
    finished: bool,
}

impl ScanFinish {
    fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        let stats = LookupStats {
            used_index: false,
            data_scan_us: self.started.elapsed().as_micros() as u64,
            ..LookupStats::default()
        };
        self.counters.record(&stats);
        #[cfg(feature = "pg")]
        if let Some((column, keys)) = &self.lookup {
            capture_lookup(&self.capture, &self.table, column, keys, &stats);
        }
    }
}

impl Drop for ScanFinish {
    fn drop(&mut self) {
        self.finish();
    }
}

// ---------------------------------------------------------------------------------------
// Session with index DDL
// ---------------------------------------------------------------------------------------

/// A DataFusion session over one Iceberg catalog with index DDL support:
///
/// ```sql
/// CREATE INDEX [IF NOT EXISTS] idx ON ns.t (col) [WITH (buckets = 16)];
/// DROP INDEX [IF EXISTS] idx ON ns.t;
/// REFRESH INDEX idx ON ns.t;
/// SELECT * FROM iceberg_indexes('ns.t');
/// ```
pub struct IndexedSession {
    ctx: SessionContext,
    catalog_name: String,
    manager: IndexManager,
    mutator: Option<Arc<RowMutator>>,
    query: Arc<IndexedQuery>,
    schema_slot: Arc<std::sync::Mutex<String>>,
    /// Per-table page and row-group defaults used when `CREATE INDEX` omits those `WITH` keys.
    index_defaults: HashMap<String, IndexDefaults>,
    /// Shared by every connection of one `iceberg-pg-server` process.
    #[cfg(feature = "pg")]
    groups: Option<Arc<crate::write_lock::InsertGroups>>,
    /// Same map the process [`crate::write_lock::LockingCommitter`] holds. Catalog DDL
    /// acquires it because those commits do not go through the committer.
    #[cfg(feature = "pg")]
    locks: Option<crate::write_lock::TableWriteLocks>,
}

impl IndexedSession {
    /// Register `catalog` under `catalog_name` in `ctx`, plus the `iceberg_indexes` UDTF.
    pub async fn new(ctx: SessionContext, catalog_name: &str, catalog: Arc<dyn Catalog>) -> iceberg::Result<Self> {
        Self::build(
            ctx,
            catalog_name,
            catalog,
            None,
            None,
            #[cfg(feature = "pg")]
            None,
        )
        .await
    }

    /// Like [`Self::new`], with SQL `DELETE` / `UPDATE` committed through `committer`
    /// (`RestCommitter` for REST catalogs; `CatalogSwapCommitter` only for single-writer
    /// setups such as tests). [`TableCommitter`] is sealed; wrap a supported committer with
    /// [`crate::InterceptingCommitter`] to observe a commit or inject a fault.
    pub async fn with_committer(
        ctx: SessionContext,
        catalog_name: &str,
        catalog: Arc<dyn Catalog>,
        committer: Arc<dyn TableCommitter>,
    ) -> iceberg::Result<Self> {
        let mutator = Arc::new(RowMutator::new(catalog.clone(), committer.clone()));
        Self::build(
            ctx,
            catalog_name,
            catalog,
            Some(mutator),
            Some(committer),
            #[cfg(feature = "pg")]
            None,
        )
        .await
    }

    /// [`Self::with_committer`] plus the process write lane: grouped inserts and the table lock.
    #[cfg(feature = "pg")]
    pub(crate) async fn with_write_lane(
        ctx: SessionContext,
        catalog_name: &str,
        catalog: Arc<dyn Catalog>,
        committer: Arc<dyn TableCommitter>,
        groups: Arc<crate::write_lock::InsertGroups>,
        locks: crate::write_lock::TableWriteLocks,
    ) -> iceberg::Result<Self> {
        let mutator = Arc::new(RowMutator::new(catalog.clone(), Arc::clone(&committer)));
        Self::build(ctx, catalog_name, catalog, Some(mutator), Some(committer), Some((groups, locks))).await
    }

    async fn build(
        ctx: SessionContext,
        catalog_name: &str,
        catalog: Arc<dyn Catalog>,
        mutator: Option<Arc<RowMutator>>,
        committer: Option<Arc<dyn TableCommitter>>,
        #[cfg(feature = "pg")] lane: Option<(Arc<crate::write_lock::InsertGroups>, crate::write_lock::TableWriteLocks)>,
    ) -> iceberg::Result<Self> {
        let query = Arc::new(IndexedQuery::new(catalog.clone()));
        let mut provider = IndexedCatalogProvider::with_query(Arc::clone(&query)).await?;
        provider = provider.with_database(catalog_name);
        if let Some(m) = mutator.clone() {
            provider = provider.with_mutator(m);
        }
        #[cfg(feature = "pg")]
        if let Some((groups, _)) = &lane {
            provider = provider.with_insert_groups(Arc::clone(groups));
        }
        ctx.register_catalog(catalog_name, Arc::new(provider));
        let schema_slot = Arc::new(std::sync::Mutex::new(ctx.state().config().options().catalog.default_schema.clone()));
        #[cfg(feature = "pg")]
        let (groups, locks) = match lane {
            Some((groups, locks)) => (Some(groups), Some(locks)),
            None => (None, None),
        };
        let session = Self {
            ctx,
            catalog_name: catalog_name.to_string(),
            manager: IndexManager::new(catalog.clone()),
            mutator,
            query,
            schema_slot: Arc::clone(&schema_slot),
            index_defaults: HashMap::new(),
            #[cfg(feature = "pg")]
            groups,
            #[cfg(feature = "pg")]
            locks: locks.clone(),
        };
        session.ctx.register_udtf(
            "iceberg_indexes",
            Arc::new(IndexesFunction {
                catalog: Arc::clone(&catalog),
                schema_slot: Arc::clone(&schema_slot),
            }),
        );
        crate::ddl::register_session_fns(&session.ctx, catalog_name, Arc::clone(&schema_slot));
        for kind in [
            crate::ddl::AdminKind::CompactData,
            crate::ddl::AdminKind::CompactIndex,
            crate::ddl::AdminKind::Expire,
            crate::ddl::AdminKind::DropPartition,
            crate::ddl::AdminKind::SetUseState,
        ] {
            session.ctx.register_udtf(
                kind.name(),
                Arc::new(crate::ddl::AdminFunction {
                    catalog: Arc::clone(&catalog),
                    committer: committer.clone(),
                    schema_slot: Arc::clone(&schema_slot),
                    kind,
                    #[cfg(feature = "pg")]
                    locks: locks.clone(),
                }),
            );
        }
        Ok(session)
    }

    pub fn context(&self) -> &SessionContext {
        &self.ctx
    }

    pub fn manager(&self) -> &IndexManager {
        &self.manager
    }

    /// Page and row-group defaults for `CREATE INDEX` when `WITH` omits those keys.
    ///
    /// Keys are `namespace.table`. A `WITH` value still wins. After these defaults, crate
    /// defaults fill any field that remains unset.
    pub fn with_index_defaults(mut self, defaults: HashMap<String, IndexDefaults>) -> Self {
        self.index_defaults = defaults;
        self
    }

    /// Mutator installed by [`Self::with_committer`] / [`Self::with_write_lane`].
    #[cfg(feature = "pg")]
    pub(crate) fn row_mutator(&self) -> Option<Arc<RowMutator>> {
        self.mutator.clone()
    }

    /// Hold the process table lock around a catalog commit that does not use [`TableCommitter`].
    async fn catalog_guard(&self, ident: &TableIdent) -> iceberg::Result<Option<tokio::sync::OwnedMutexGuard<()>>> {
        #[cfg(feature = "pg")]
        if let Some(locks) = &self.locks {
            return Ok(Some(locks.acquire(&ident.to_string()).await?));
        }
        let _ = ident;
        Ok(None)
    }

    /// Run a statement; index and table DDL is handled here, everything else by DataFusion.
    pub async fn sql(&self, sql: &str) -> DFResult<DataFrame> {
        if let Some(r) = self.try_refresh(sql).await? {
            return Ok(r);
        }
        if let Some(schema) = crate::ddl::parse_search_path(sql) {
            *mutex_lock(&self.schema_slot, "schema slot").map_err(df)? = schema;
            return self.ctx.read_empty();
        }
        let normalized_sql = if let Some(pos) = sql.to_ascii_uppercase().find("SET PROPERTIES") {
            let (before, after) = sql.split_at(pos);
            format!("{}SET TBLPROPERTIES{}", before, &after["SET PROPERTIES".len()..])
        } else {
            sql.to_string()
        };
        let stmts = Parser::parse_sql(&GenericDialect {}, &normalized_sql).ok();
        if let Some([stmt]) = stmts.as_deref() {
            match stmt {
                Statement::CreateIndex(ci) => return self.create_index(ci).await,
                Statement::CreateSchema {
                    schema_name, if_not_exists, ..
                } => return self.create_schema(schema_name, *if_not_exists).await,
                Statement::CreateTable(ct) => return self.create_table(ct).await,
                Statement::Drop {
                    object_type: ObjectType::Index,
                    if_exists,
                    names,
                    table,
                    ..
                } => {
                    return self.drop_index(*if_exists, names, table.as_ref()).await;
                }
                Statement::Drop {
                    object_type: ObjectType::Table,
                    if_exists,
                    names,
                    ..
                } => return self.drop_tables(*if_exists, names).await,
                Statement::Drop {
                    object_type: ObjectType::Schema,
                    if_exists,
                    names,
                    ..
                } => return self.drop_schemas(*if_exists, names).await,
                Statement::AlterTable(at) => return self.alter_table(at).await,
                _ => {}
            }
        }
        self.ctx.sql(sql).await
    }

    async fn reload_catalog(&self) -> DFResult<()> {
        let mut provider = IndexedCatalogProvider::with_query(Arc::clone(&self.query)).await.map_err(df)?;
        provider = provider.with_database(self.catalog_name.clone());
        if let Some(m) = &self.mutator {
            provider = provider.with_mutator(Arc::clone(m));
        }
        #[cfg(feature = "pg")]
        if let Some(groups) = &self.groups {
            provider = provider.with_insert_groups(Arc::clone(groups));
        }
        self.ctx.register_catalog(&self.catalog_name, Arc::new(provider));
        Ok(())
    }

    async fn create_schema(&self, name: &sqlast::SchemaName, if_not_exists: bool) -> DFResult<DataFrame> {
        let sqlast::SchemaName::Simple(name) = name else {
            return Err(plan_err("CREATE SCHEMA needs a schema name"));
        };
        let parts = idents(name)?;
        let [ns] = parts.as_slice() else {
            return Err(plan_err("schema name must be a single identifier"));
        };
        crate::ddl::create_schema(self.manager.catalog().as_ref(), ns, if_not_exists).await?;
        self.reload_catalog().await?;
        self.ctx.read_empty()
    }

    async fn drop_schemas(&self, if_exists: bool, names: &[ObjectName]) -> DFResult<DataFrame> {
        for name in names {
            let parts = idents(name)?;
            let [ns] = parts.as_slice() else {
                return Err(plan_err("schema name must be a single identifier"));
            };
            crate::ddl::drop_schema(self.manager.catalog().as_ref(), ns, if_exists).await?;
        }
        self.reload_catalog().await?;
        self.ctx.read_empty()
    }

    async fn create_table(&self, ct: &sqlast::CreateTable) -> DFResult<DataFrame> {
        if ct.query.is_some() || ct.temporary || ct.external {
            return Err(plan_err("CREATE TABLE AS SELECT, TEMPORARY, and EXTERNAL are not supported"));
        }
        let ident = self.resolve(&ct.name)?;
        let mut columns = Vec::with_capacity(ct.columns.len());
        let mut column_pk = None;
        for col in &ct.columns {
            let mut required = false;
            for opt in &col.options {
                match &opt.option {
                    sqlast::ColumnOption::NotNull => required = true,
                    sqlast::ColumnOption::Null => required = false,
                    sqlast::ColumnOption::PrimaryKey(_) => {
                        required = true;
                        column_pk = Some(col.name.value.clone());
                    }
                    _ => {}
                }
            }
            columns.push(crate::ddl::ColumnSpec {
                name: col.name.value.clone(),
                ty: crate::ddl::iceberg_primitive(&col.data_type)?,
                required,
            });
        }
        let mut spec = crate::ddl::TableSpec::default();
        if spec.primary_key.is_none() {
            spec.primary_key = column_pk;
        }
        let options = match &ct.table_options {
            sqlast::CreateTableOptions::None => Vec::new(),
            sqlast::CreateTableOptions::With(opts)
            | sqlast::CreateTableOptions::Options(opts)
            | sqlast::CreateTableOptions::Plain(opts)
            | sqlast::CreateTableOptions::TableProperties(opts) => opts.clone(),
        };
        for opt in &options {
            let sqlast::SqlOption::KeyValue { key, value } = opt else {
                return Err(plan_err(format!("unsupported table option {opt:?}")));
            };
            crate::ddl::property_from_with(&key.value, &expr_to_string(value)?, &mut spec)?;
        }
        crate::ddl::create_table(self.manager.catalog().as_ref(), &ident, &columns, spec, ct.if_not_exists).await?;
        self.reload_catalog().await?;
        self.ctx.read_empty()
    }

    async fn drop_tables(&self, if_exists: bool, names: &[ObjectName]) -> DFResult<DataFrame> {
        for name in names {
            let ident = self.resolve(name)?;
            let _guard = self.catalog_guard(&ident).await.map_err(df)?;
            crate::ddl::drop_table_arc(Arc::clone(self.manager.catalog()), &ident, if_exists).await?;
        }
        self.reload_catalog().await?;
        self.ctx.read_empty()
    }

    async fn create_index(&self, ci: &sqlast::CreateIndex) -> DFResult<DataFrame> {
        let name = ci
            .name
            .as_ref()
            .and_then(last_ident)
            .ok_or_else(|| plan_err("CREATE INDEX requires an index name"))?;
        let base = self.resolve(&ci.table_name)?;
        if ci.unique || ci.predicate.is_some() {
            return Err(plan_err("UNIQUE / partial indexes are not supported"));
        }
        let [col] = ci.columns.as_slice() else {
            return Err(plan_err("exactly one index column is supported"));
        };
        let column = match &col.column.expr {
            sqlast::Expr::Identifier(i) => i.value.clone(),
            other => return Err(plan_err(format!("index column must be a column name, got {other}"))),
        };
        let mut opts = CreateIndexOptions::default().with_included(ci.include.iter().map(|ident| ident.value.clone()));
        for w in &ci.with {
            match w {
                sqlast::Expr::BinaryOp {
                    left,
                    op: sqlast::BinaryOperator::Eq,
                    right,
                } => match left.as_ref() {
                    sqlast::Expr::Identifier(i) if i.value.eq_ignore_ascii_case("buckets") => {
                        opts.buckets = match right.as_ref() {
                            sqlast::Expr::Value(v) => match &v.value {
                                sqlast::Value::Number(n, _) => {
                                    let b: u32 = n.parse().map_err(|_| plan_err(format!("invalid buckets {n}")))?;
                                    if b == 0 {
                                        return Err(plan_err("buckets must be greater than 0"));
                                    }
                                    b
                                }
                                other => return Err(plan_err(format!("invalid buckets {other}"))),
                            },
                            other => return Err(plan_err(format!("invalid buckets {other}"))),
                        };
                    }
                    sqlast::Expr::Identifier(i) if i.value.eq_ignore_ascii_case("page_size_bytes") => {
                        opts.page_size_bytes = Some(parse_with_usize("page_size_bytes", right.as_ref())?);
                    }
                    sqlast::Expr::Identifier(i) if i.value.eq_ignore_ascii_case("page_row_limit") => {
                        opts.page_row_limit = Some(parse_with_usize("page_row_limit", right.as_ref())?);
                    }
                    sqlast::Expr::Identifier(i) if i.value.eq_ignore_ascii_case("row_group_size_bytes") => {
                        opts.row_group_size_bytes = Some(parse_with_usize("row_group_size_bytes", right.as_ref())?);
                    }
                    sqlast::Expr::Identifier(i) if i.value.eq_ignore_ascii_case("row_group_row_limit") => {
                        opts.row_group_row_limit = Some(parse_with_usize("row_group_row_limit", right.as_ref())?);
                    }
                    sqlast::Expr::Identifier(i) if i.value.eq_ignore_ascii_case("strategy") => {
                        opts.strategy = match expr_to_string(right)?.to_ascii_lowercase().as_str() {
                            "global" => PartitionStrategy::Global,
                            "aligned" => PartitionStrategy::Aligned,
                            other => return Err(plan_err(format!("unsupported strategy {other}"))),
                        };
                    }
                    other => return Err(plan_err(format!("unsupported index option {other}"))),
                },
                other => return Err(plan_err(format!("unsupported index option {other}"))),
            }
        }
        self.apply_index_defaults(&base, &mut opts);
        if ci.if_not_exists {
            let table = self.manager.catalog().load_table(&base).await.map_err(df)?;
            if let Some(def) = registry::get_index(table.metadata(), &name).map_err(df)? {
                return self.defs_frame(&table, vec![def]);
            }
        }
        let _guard = self.catalog_guard(&base).await.map_err(df)?;
        let def = self.manager.create_index(&base, &name, &column, opts).await.map_err(df)?;
        let table = self.manager.catalog().load_table(&base).await.map_err(df)?;
        self.defs_frame(&table, vec![def])
    }

    fn apply_index_defaults(&self, ident: &TableIdent, opts: &mut CreateIndexOptions) {
        let Some(defaults) = self.index_defaults.get(&ident.to_string()) else {
            return;
        };
        if opts.page_size_bytes.is_none() {
            opts.page_size_bytes = defaults.page_size_bytes;
        }
        if opts.page_row_limit.is_none() {
            opts.page_row_limit = defaults.page_row_limit;
        }
        if opts.row_group_size_bytes.is_none() {
            opts.row_group_size_bytes = defaults.row_group_size_bytes;
        }
        if opts.row_group_row_limit.is_none() {
            opts.row_group_row_limit = defaults.row_group_row_limit;
        }
    }

    async fn drop_index(&self, if_exists: bool, names: &[ObjectName], table: Option<&ObjectName>) -> DFResult<DataFrame> {
        let [name] = names else { return Err(plan_err("DROP INDEX takes one index")) };
        // `DROP INDEX idx ON ns.t` or `DROP INDEX ns.t.idx`.
        let (base, idx) = match table {
            Some(t) => (self.resolve(t)?, last_ident(name).ok_or_else(|| plan_err("index name"))?),
            None => {
                let parts = idents(name)?;
                let (idx, table) = parts.split_last().ok_or_else(|| plan_err("index name"))?;
                if table.is_empty() {
                    return Err(plan_err("use DROP INDEX <name> ON <table>"));
                }
                (self.resolve_parts(table)?, idx.clone())
            }
        };
        let tbl = self.manager.catalog().load_table(&base).await.map_err(df)?;
        if registry::get_index(tbl.metadata(), &idx).map_err(df)?.is_none() {
            if if_exists {
                return self.ctx.read_empty();
            }
            return Err(plan_err(format!("index {idx} not found on {base}")));
        }
        let _guard = self.catalog_guard(&base).await.map_err(df)?;
        self.manager.drop_index(&base, &idx).await.map_err(df)?;
        self.ctx.read_empty()
    }

    async fn alter_table(&self, at: &sqlast::AlterTable) -> DFResult<DataFrame> {
        let base = self.resolve(&at.name)?;
        let mut props_to_set = Vec::new();
        for op in &at.operations {
            let options = match op {
                sqlast::AlterTableOperation::SetTblProperties { table_properties } => table_properties,
                sqlast::AlterTableOperation::SetOptionsParens { options } => options,
                other => return Err(plan_err(format!("unsupported ALTER TABLE operation {other:?}"))),
            };
            for opt in options {
                let (raw_key, raw_val) = match opt {
                    sqlast::SqlOption::KeyValue { key, value } => {
                        let val_str = expr_to_string(value)?;
                        (key.value.clone(), val_str)
                    }
                    other => return Err(plan_err(format!("unsupported table option {other:?}"))),
                };
                let key = normalize_property_key(&raw_key);
                validate_table_property(&key, &raw_val)?;
                props_to_set.push((key, raw_val));
            }
        }
        if props_to_set.is_empty() {
            return Err(plan_err("no properties specified to SET"));
        }

        let _guard = self.catalog_guard(&base).await.map_err(df)?;
        let table = self.manager.catalog().load_table(&base).await.map_err(df)?;
        let tx = Transaction::new(&table);
        let mut action = tx.update_table_properties();
        for (k, v) in &props_to_set {
            action = action.set(k.clone(), v.clone());
        }
        let tx = action.apply(tx).map_err(df)?;
        tx.commit(self.manager.catalog().as_ref()).await.map_err(df)?;

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, false),
            Field::new("status", DataType::Utf8, false),
        ]));
        let keys = Arc::new(StringArray::from(props_to_set.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>()));
        let vals = Arc::new(StringArray::from(props_to_set.iter().map(|(_, v)| v.as_str()).collect::<Vec<_>>()));
        let statuses = Arc::new(StringArray::from(vec!["updated"; props_to_set.len()]));
        let batch = RecordBatch::try_new(schema, vec![keys, vals, statuses])?;
        self.ctx.read_batch(batch)
    }

    /// `REFRESH INDEX idx ON ns.t` (not in sqlparser; tokenised here).
    async fn try_refresh(&self, sql: &str) -> DFResult<Option<DataFrame>> {
        let toks: Vec<&str> = sql.trim().trim_end_matches(';').split_whitespace().collect();
        if toks.len() < 2 || !toks[0].eq_ignore_ascii_case("refresh") || !toks[1].eq_ignore_ascii_case("index") {
            return Ok(None);
        }
        let (idx, table) = match toks.as_slice() {
            [_, _, idx, on, table] if on.eq_ignore_ascii_case("on") => (*idx, *table),
            _ => return Err(plan_err("expected REFRESH INDEX <name> ON <table>")),
        };
        let parts: Vec<String> = table.split('.').map(|s| s.trim_matches('"').to_string()).collect();
        let base = self.resolve_parts(&parts)?;
        let _guard = self.catalog_guard(&base).await.map_err(df)?;
        let outcome = self.manager.refresh_index(&base, idx).await.map_err(df)?;
        let (kind, files, entries) = match outcome {
            RefreshOutcome::UpToDate => ("up_to_date", 0, 0),
            RefreshOutcome::Incremental { files, entries } => ("incremental", files as i64, entries as i64),
            RefreshOutcome::Rebuilt { entries } => ("rebuilt", 0, entries as i64),
        };
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("outcome", DataType::Utf8, false),
            Field::new("files", DataType::Int64, false),
            Field::new("entries", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![kind])),
                Arc::new(Int64Array::from(vec![files])),
                Arc::new(Int64Array::from(vec![entries])),
            ],
        )?;
        Ok(Some(self.ctx.read_batch(batch)?))
    }

    fn defs_frame(&self, table: &Table, defs: Vec<IndexDefinition>) -> DFResult<DataFrame> {
        self.ctx.read_batch(defs_batch(table, &defs)?)
    }

    fn default_schema(&self) -> DFResult<String> {
        Ok(mutex_lock(&self.schema_slot, "schema slot").map_err(df)?.clone())
    }

    fn resolve(&self, name: &ObjectName) -> DFResult<TableIdent> {
        self.resolve_parts(&idents(name)?)
    }

    fn resolve_parts(&self, parts: &[String]) -> DFResult<TableIdent> {
        let parts = match parts {
            [c, rest @ ..] if rest.len() == 2 && c == &self.catalog_name => rest,
            p => p,
        };
        match parts {
            [t] => Ok(TableIdent::new(NamespaceIdent::new(self.default_schema()?), t.clone())),
            [ns, t] => Ok(TableIdent::new(NamespaceIdent::new(ns.clone()), t.clone())),
            _ => Err(plan_err(format!("cannot resolve table {}", parts.join(".")))),
        }
    }
}

fn plan_err(msg: impl Into<String>) -> DataFusionError {
    DataFusionError::Plan(msg.into())
}

fn parse_with_usize(key: &str, right: &sqlast::Expr) -> DFResult<usize> {
    match right {
        sqlast::Expr::Value(v) => match &v.value {
            sqlast::Value::Number(n, _) => {
                let val: usize = n.parse().map_err(|_| plan_err(format!("invalid {key} {n}")))?;
                if val == 0 {
                    return Err(plan_err(format!("{key} must be greater than 0")));
                }
                Ok(val)
            }
            other => Err(plan_err(format!("invalid {key} {other}"))),
        },
        other => Err(plan_err(format!("invalid {key} {other}"))),
    }
}

fn idents(name: &ObjectName) -> DFResult<Vec<String>> {
    name.0
        .iter()
        .map(|p| match p {
            ObjectNamePart::Identifier(i) => Ok(i.value.clone()),
            other => Err(plan_err(format!("unsupported name part {other}"))),
        })
        .collect()
}

fn last_ident(name: &ObjectName) -> Option<String> {
    idents(name).ok()?.pop()
}

fn index_use_name(state: IndexUse) -> &'static str {
    match state {
        IndexUse::Active => "active",
        IndexUse::Shadow => "shadow",
        IndexUse::Disabled => "disabled",
    }
}

fn index_origin_name(origin: IndexOrigin) -> &'static str {
    match origin {
        IndexOrigin::User => "user",
        IndexOrigin::Auto => "auto",
    }
}

fn defs_schema() -> ArrowSchemaRef {
    Arc::new(ArrowSchema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("column", DataType::Utf8, false),
        Field::new("index_table", DataType::Utf8, false),
        Field::new("buckets", DataType::UInt32, false),
        Field::new("generation", DataType::UInt32, false),
        Field::new("synced_snapshot_id", DataType::Int64, true),
        Field::new("synced_sequence_number", DataType::Int64, false),
        Field::new("valid", DataType::Boolean, false),
        Field::new("use_state", DataType::Utf8, false),
        Field::new("origin", DataType::Utf8, false),
        Field::new("current_snapshot_id", DataType::Int64, true),
        Field::new("synced", DataType::Boolean, false),
    ]))
}

fn defs_batch(table: &Table, defs: &[IndexDefinition]) -> DFResult<RecordBatch> {
    let current = table.current_schema_ref();
    let current_snapshot_id = table.metadata().current_snapshot_id();
    let s = |f: fn(&IndexDefinition) -> String| Arc::new(StringArray::from(defs.iter().map(f).collect::<Vec<_>>())) as ArrayRef;
    Ok(RecordBatch::try_new(
        defs_schema(),
        vec![
            s(|d| d.name.clone()),
            s(|d| d.column.clone()),
            s(|d| format!("{}.{}", d.index_namespace.join("."), d.index_table)),
            Arc::new(UInt32Array::from(defs.iter().map(|d| d.buckets).collect::<Vec<_>>())),
            Arc::new(UInt32Array::from(defs.iter().map(|d| d.generation).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(defs.iter().map(|d| d.synced_snapshot_id).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(defs.iter().map(|d| d.synced_sequence_number).collect::<Vec<_>>())),
            Arc::new(BooleanArray::from(
                defs.iter()
                    .map(|d| current.field_by_id(d.column_field_id).is_some_and(|f| f.name == d.column))
                    .collect::<Vec<_>>(),
            )),
            s(|d| index_use_name(d.use_state).to_string()),
            s(|d| index_origin_name(d.origin).to_string()),
            Arc::new(Int64Array::from(vec![current_snapshot_id; defs.len()])),
            Arc::new(BooleanArray::from(
                defs.iter().map(|d| d.synced_snapshot_id == current_snapshot_id).collect::<Vec<_>>(),
            )),
        ],
    )?)
}

fn expr_to_string(expr: &sqlast::Expr) -> DFResult<String> {
    match expr {
        sqlast::Expr::Value(v) => match &v.value {
            sqlast::Value::SingleQuotedString(s) | sqlast::Value::DoubleQuotedString(s) => Ok(s.clone()),
            sqlast::Value::Number(n, _) => Ok(n.clone()),
            sqlast::Value::Boolean(b) => Ok(b.to_string()),
            other => Err(plan_err(format!("unsupported value {other}"))),
        },
        sqlast::Expr::Identifier(i) => Ok(i.value.clone()),
        other => Err(plan_err(format!("unsupported expression {other}"))),
    }
}

fn normalize_property_key(key: &str) -> String {
    crate::arrow_util::normalize_property_key(key)
}

fn validate_table_property(key: &str, val: &str) -> DFResult<()> {
    crate::arrow_util::validate_table_property(key, val).map_err(df)
}

// ---------------------------------------------------------------------------------------
// iceberg_indexes('ns.t')
// ---------------------------------------------------------------------------------------

#[derive(Debug)]
struct IndexesFunction {
    catalog: Arc<dyn Catalog>,
    schema_slot: Arc<std::sync::Mutex<String>>,
}

impl TableFunctionImpl for IndexesFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> DFResult<Arc<dyn TableProvider>> {
        let [Expr::Literal(ScalarValue::Utf8(Some(name)) | ScalarValue::LargeUtf8(Some(name)) | ScalarValue::Utf8View(Some(name)), _)] = args.exprs() else {
            return Err(plan_err("iceberg_indexes expects one string argument: 'namespace.table'"));
        };
        let default_ns = mutex_lock(&self.schema_slot, "schema slot").map_err(df)?.clone();
        let ident = match name.rsplit_once('.') {
            Some((ns, t)) => TableIdent::new(NamespaceIdent::new(ns.to_string()), t.to_string()),
            None => TableIdent::new(NamespaceIdent::new(default_ns), name.clone()),
        };
        Ok(Arc::new(IndexesTable {
            catalog: self.catalog.clone(),
            ident,
        }))
    }
}

/// Lazily loads the definitions at scan time (the UDTF call itself is synchronous).
#[derive(Debug)]
struct IndexesTable {
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

#[async_trait]
impl TableProvider for IndexesTable {
    fn schema(&self) -> ArrowSchemaRef {
        defs_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let table = self.catalog.load_table(&self.ident).await.map_err(df)?;
        let defs: Vec<IndexDefinition> = registry::list_indexes(table.metadata()).map_err(df)?.into_values().collect();
        let batch = defs_batch(&table, &defs)?;
        MemTable::try_new(defs_schema(), vec![vec![batch]])?
            .scan(state, projection, filters, limit)
            .await
    }
}
