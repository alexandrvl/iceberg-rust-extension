//! Session-local Postgres transaction buffer.
//!
//! `BEGIN` opens an empty buffer. `INSERT` / `UPDATE` / `DELETE` append to it.
//! `COMMIT` folds the buffer into one [`RowMutator`] snapshot. `ROLLBACK` drops it.
//! Open transactions never join [`crate::write_lock::InsertGroups`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, BooleanArray, Int64Array, RecordBatch};
use arrow_schema::SchemaRef as ArrowSchemaRef;
use futures::TryStreamExt;
use iceberg::arrow::{arrow_primitive_to_literal, schema_to_arrow_schema};
use iceberg::spec::{Literal, Type};
use iceberg::table::Table;
use iceberg::{Catalog, Result, TableIdent};

use crate::arrow_util::to_string_array;
use crate::error::{invalid, mutex_lock, unexpected};
use crate::mutate::{RowFilter, RowMutator, SessionCommitPlan, UpdateFn, WriteMode, WriteOutcome};
use crate::query::{OUT_FILE, OUT_POS, normalize_file_col};

tokio::task_local! {
    /// Set for the duration of one Postgres statement so scans and DML see this session.
    pub static SESSION_TX: Arc<SessionTx>;
}

/// Protocol transaction status of one connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TxState {
    Idle,
    InTransaction,
    Failed,
}

/// One buffered DML statement.
#[derive(Clone)]
pub(crate) enum SessionOp {
    Insert {
        mode: WriteMode,
        primary_key: Option<String>,
        batches: Vec<RecordBatch>,
    },
    Delete {
        filter: Option<RowFilter>,
    },
    Update {
        filter: Option<RowFilter>,
        transform: UpdateFn,
    },
}

/// Ordered DML for one open transaction. At most one base table.
#[derive(Clone, Default)]
pub(crate) struct SessionBuffer {
    pub table: Option<TableIdent>,
    pub ops: Vec<SessionOp>,
    pub charged_rows: u64,
}

impl SessionBuffer {
    fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    fn keyed(&self) -> bool {
        self.ops.iter().any(|op| match op {
            SessionOp::Insert { mode, .. } => matches!(mode, WriteMode::MergeOnRead | WriteMode::MergeOnWrite),
            SessionOp::Delete { .. } | SessionOp::Update { .. } => true,
        })
    }
}

struct TxInner {
    state: TxState,
    buffer: SessionBuffer,
}

/// Per-connection transaction state and DML buffer.
pub(crate) struct SessionTx {
    catalog: Arc<dyn Catalog>,
    max_rows: u64,
    inner: Mutex<TxInner>,
}

impl SessionTx {
    pub(crate) fn new(catalog: Arc<dyn Catalog>, max_rows: u64) -> Self {
        Self {
            catalog,
            max_rows,
            inner: Mutex::new(TxInner {
                state: TxState::Idle,
                buffer: SessionBuffer::default(),
            }),
        }
    }

    pub(crate) fn state(&self) -> Result<TxState> {
        Ok(mutex_lock(&self.inner, "session transaction")?.state)
    }

    pub(crate) fn begin(&self) -> Result<std::result::Result<(), &'static str>> {
        let mut inner = mutex_lock(&self.inner, "session transaction")?;
        match inner.state {
            TxState::Idle => {
                inner.state = TxState::InTransaction;
                inner.buffer = SessionBuffer::default();
                Ok(Ok(()))
            }
            TxState::InTransaction | TxState::Failed => Ok(Err("25001")),
        }
    }

    /// Drop the buffer. Idle `ROLLBACK` is a no-op success.
    pub(crate) fn rollback(&self) -> Result<()> {
        let mut inner = mutex_lock(&self.inner, "session transaction")?;
        inner.state = TxState::Idle;
        inner.buffer = SessionBuffer::default();
        Ok(())
    }

    pub(crate) fn fail(&self) -> Result<()> {
        let mut inner = mutex_lock(&self.inner, "session transaction")?;
        if inner.state == TxState::InTransaction {
            inner.state = TxState::Failed;
        }
        Ok(())
    }

    pub(crate) fn finish_commit(&self) -> Result<()> {
        let mut inner = mutex_lock(&self.inner, "session transaction")?;
        inner.state = TxState::Idle;
        inner.buffer = SessionBuffer::default();
        Ok(())
    }

    pub(crate) fn snapshot_buffer(&self) -> Result<(TxState, SessionBuffer)> {
        let inner = mutex_lock(&self.inner, "session transaction")?;
        Ok((inner.state, inner.buffer.clone()))
    }

    pub(crate) fn in_transaction(&self) -> bool {
        matches!(self.state(), Ok(TxState::InTransaction | TxState::Failed))
    }

    pub(crate) fn overlay_table(&self) -> Result<Option<TableIdent>> {
        let inner = mutex_lock(&self.inner, "session transaction")?;
        if inner.state != TxState::InTransaction || inner.buffer.is_empty() {
            return Ok(None);
        }
        Ok(inner.buffer.table.clone())
    }

    fn bind_table(buffer: &mut SessionBuffer, ident: &TableIdent) -> Result<()> {
        match &buffer.table {
            None => {
                buffer.table = Some(ident.clone());
                Ok(())
            }
            Some(have) if have == ident => Ok(()),
            Some(_) => Err(invalid("not supported: a transaction may touch only one table")),
        }
    }

    fn charge(buffer: &mut SessionBuffer, add: u64, max_rows: u64) -> Result<()> {
        let next = buffer.charged_rows.saturating_add(add);
        if next > max_rows {
            return Err(invalid(format!(
                "working_set_too_large: request_too_large: session buffer {next} exceeds {max_rows}"
            )));
        }
        buffer.charged_rows = next;
        Ok(())
    }

    pub(crate) async fn buffer_insert(&self, ident: &TableIdent, mode: WriteMode, primary_key: Option<String>, batches: Vec<RecordBatch>) -> Result<u64> {
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        if matches!(mode, WriteMode::MergeOnRead | WriteMode::MergeOnWrite) {
            let pk = primary_key
                .as_deref()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid("primary_key is required"))?;
            let table = self.catalog.load_table(ident).await?;
            let field = table
                .metadata()
                .current_schema()
                .field_by_name(pk)
                .ok_or_else(|| invalid(format!("column {pk} not found")))?;
            reject_duplicate_keys(&batches, pk, field.field_type.as_ref())?;
            crate::registry::find_index_for_column(table.metadata(), pk)?.ok_or_else(|| invalid("index_required"))?;
        }
        let mut inner = mutex_lock(&self.inner, "session transaction")?;
        if inner.state != TxState::InTransaction {
            return Err(unexpected("buffer_insert outside a transaction"));
        }
        Self::bind_table(&mut inner.buffer, ident)?;
        Self::charge(&mut inner.buffer, rows, self.max_rows)?;
        inner.buffer.ops.push(SessionOp::Insert { mode, primary_key, batches });
        Ok(rows)
    }

    pub(crate) async fn buffer_delete(&self, ident: &TableIdent, filter: Option<RowFilter>) -> Result<u64> {
        let overlay = self.overlay_view(ident).await?;
        let matched = count_matches(&overlay, filter.as_ref())?;
        let mut inner = mutex_lock(&self.inner, "session transaction")?;
        if inner.state != TxState::InTransaction {
            return Err(unexpected("buffer_delete outside a transaction"));
        }
        Self::bind_table(&mut inner.buffer, ident)?;
        Self::charge(&mut inner.buffer, matched, self.max_rows)?;
        inner.buffer.ops.push(SessionOp::Delete { filter });
        Ok(matched)
    }

    pub(crate) async fn buffer_update(&self, ident: &TableIdent, filter: Option<RowFilter>, transform: UpdateFn) -> Result<u64> {
        let overlay = self.overlay_view(ident).await?;
        let matched = count_matches(&overlay, filter.as_ref())?;
        let mut inner = mutex_lock(&self.inner, "session transaction")?;
        if inner.state != TxState::InTransaction {
            return Err(unexpected("buffer_update outside a transaction"));
        }
        Self::bind_table(&mut inner.buffer, ident)?;
        Self::charge(&mut inner.buffer, matched, self.max_rows)?;
        inner.buffer.ops.push(SessionOp::Update { filter, transform });
        Ok(matched)
    }

    /// Live rows of `ident` after applying this session buffer. `None` when this statement
    /// should read the committed snapshot only.
    pub(crate) async fn overlay_batches(&self, ident: &TableIdent) -> Result<Option<Vec<RecordBatch>>> {
        let Some(table) = self.overlay_table()? else {
            return Ok(None);
        };
        if table != *ident {
            return Ok(None);
        }
        Ok(Some(self.overlay_view(ident).await?))
    }

    async fn overlay_view(&self, ident: &TableIdent) -> Result<Vec<RecordBatch>> {
        let buffer = {
            let inner = mutex_lock(&self.inner, "session transaction")?;
            inner.buffer.clone()
        };
        let table = self.catalog.load_table(ident).await?;
        let view = replay_buffer(&table, &buffer).await?;
        let mut batches = view.live_batches();
        if batches.is_empty() {
            batches.push(RecordBatch::new_empty(view.schema));
        }
        Ok(batches)
    }
}

/// Overlay scan is active for `ident` on this task.
pub(crate) fn overlay_active(ident: &TableIdent) -> bool {
    SESSION_TX
        .try_with(|tx| tx.overlay_table().ok().flatten().as_ref() == Some(ident))
        .unwrap_or(false)
}

pub(crate) async fn overlay_for_scan(ident: &TableIdent) -> Result<Option<Vec<RecordBatch>>> {
    let Ok(tx) = SESSION_TX.try_with(Arc::clone) else {
        return Ok(None);
    };
    tx.overlay_batches(ident).await
}

pub(crate) async fn buffer_insert_if_open(ident: &TableIdent, mode: WriteMode, primary_key: Option<String>, batches: Vec<RecordBatch>) -> Result<Option<u64>> {
    let Ok(tx) = SESSION_TX.try_with(Arc::clone) else {
        return Ok(None);
    };
    if tx.state()? != TxState::InTransaction {
        return Ok(None);
    }
    Ok(Some(tx.buffer_insert(ident, mode, primary_key, batches).await?))
}

pub(crate) async fn buffer_delete_if_open(ident: &TableIdent, filter: Option<RowFilter>) -> Result<Option<u64>> {
    let Ok(tx) = SESSION_TX.try_with(Arc::clone) else {
        return Ok(None);
    };
    if tx.state()? != TxState::InTransaction {
        return Ok(None);
    }
    Ok(Some(tx.buffer_delete(ident, filter).await?))
}

pub(crate) async fn buffer_update_if_open(ident: &TableIdent, filter: Option<RowFilter>, transform: UpdateFn) -> Result<Option<u64>> {
    let Ok(tx) = SESSION_TX.try_with(Arc::clone) else {
        return Ok(None);
    };
    if tx.state()? != TxState::InTransaction {
        return Ok(None);
    }
    Ok(Some(tx.buffer_update(ident, filter, transform).await?))
}

/// Plan `buffer` against `table` and commit one snapshot. Empty plans do not commit.
pub(crate) async fn commit_buffer(mutator: &RowMutator, catalog: &dyn Catalog, buffer: &SessionBuffer) -> Result<WriteOutcome> {
    let Some(ident) = buffer.table.clone() else {
        return Ok(WriteOutcome::default());
    };
    if buffer.is_empty() {
        return Ok(WriteOutcome::default());
    }
    let keyed = buffer.keyed();
    let mut attempt = 0;
    loop {
        attempt += 1;
        let table = catalog.load_table(&ident).await?;
        require_merge_indexes(&table, buffer)?;
        let plan = plan_commit(&table, buffer).await?;
        if plan.deletes.is_empty() && plan.rows.iter().all(|b| b.num_rows() == 0) {
            return Ok(WriteOutcome::default());
        }
        match mutator.apply_session_plan(&ident, plan, keyed).await {
            Ok(out) => return Ok(out),
            Err(err) if crate::commit::is_conflict(&err) && attempt < 4 => continue,
            Err(err) => return Err(err),
        }
    }
}

struct WorkingView {
    schema: ArrowSchemaRef,
    committed: Vec<CommittedRow>,
    inserted: Vec<RecordBatch>,
}

struct CommittedRow {
    file: String,
    pos: i64,
    batch: RecordBatch,
    live: bool,
}

impl WorkingView {
    fn live_batches(&self) -> Vec<RecordBatch> {
        let mut out = Vec::new();
        for row in &self.committed {
            if row.live {
                out.push(row.batch.clone());
            }
        }
        out.extend(self.inserted.iter().filter(|b| b.num_rows() > 0).cloned());
        out
    }
}

async fn replay_buffer(table: &Table, buffer: &SessionBuffer) -> Result<WorkingView> {
    let mut view = load_committed(table).await?;
    for op in &buffer.ops {
        apply_op(table, &mut view, op)?;
    }
    Ok(view)
}

fn require_merge_indexes(table: &Table, buffer: &SessionBuffer) -> Result<()> {
    for op in &buffer.ops {
        let SessionOp::Insert { mode, primary_key, .. } = op else {
            continue;
        };
        if !matches!(mode, WriteMode::MergeOnRead | WriteMode::MergeOnWrite) {
            continue;
        }
        let pk = primary_key
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| invalid("primary_key is required"))?;
        crate::registry::find_index_for_column(table.metadata(), pk)?.ok_or_else(|| invalid("index_required"))?;
    }
    Ok(())
}

async fn plan_commit(table: &Table, buffer: &SessionBuffer) -> Result<SessionCommitPlan> {
    let view = replay_buffer(table, buffer).await?;
    let mut deletes: BTreeMap<String, BTreeSet<i64>> = BTreeMap::new();
    for row in &view.committed {
        if !row.live {
            deletes.entry(row.file.clone()).or_default().insert(row.pos);
        }
    }
    let rows = concat_nonempty(&view.schema, &view.inserted)?;
    Ok(SessionCommitPlan {
        snapshot_id: table.metadata().current_snapshot().map(|s| s.snapshot_id()),
        deletes,
        rows,
    })
}

async fn load_committed(table: &Table) -> Result<WorkingView> {
    let schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
    let mut view = WorkingView {
        schema: Arc::clone(&schema),
        committed: Vec::new(),
        inserted: Vec::new(),
    };
    if table.metadata().current_snapshot().is_none() {
        return Ok(view);
    }
    let cols: Vec<&str> = table.metadata().current_schema().as_struct().fields().iter().map(|f| f.name.as_str()).collect();
    let mut stream = table.scan().select(cols.into_iter().chain([OUT_FILE, OUT_POS])).build()?.to_arrow().await?;
    while let Some(batch) = stream.try_next().await? {
        let batch = normalize_file_col(&batch)?;
        let files = to_string_array(batch.column_by_name(OUT_FILE).ok_or_else(|| unexpected("_file"))?)?;
        let pos = batch
            .column_by_name(OUT_POS)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>().cloned())
            .ok_or_else(|| unexpected("_pos"))?;
        let data = project_table_cols(&batch, &schema)?;
        for i in 0..batch.num_rows() {
            view.committed.push(CommittedRow {
                file: files.value(i).to_string(),
                pos: pos.value(i),
                batch: data.slice(i, 1),
                live: true,
            });
        }
    }
    Ok(view)
}

fn apply_op(table: &Table, view: &mut WorkingView, op: &SessionOp) -> Result<()> {
    match op {
        SessionOp::Insert { mode, primary_key, batches } => apply_insert(table, view, *mode, primary_key.as_deref(), batches),
        SessionOp::Delete { filter } => apply_delete(view, filter.as_ref()),
        SessionOp::Update { filter, transform } => apply_update(view, filter.as_ref(), transform),
    }
}

fn apply_insert(table: &Table, view: &mut WorkingView, mode: WriteMode, primary_key: Option<&str>, batches: &[RecordBatch]) -> Result<()> {
    let incoming = concat_nonempty(&view.schema, batches)?;
    if matches!(mode, WriteMode::Append) {
        view.inserted.extend(incoming);
        return Ok(());
    }
    let pk = primary_key.filter(|s| !s.is_empty()).ok_or_else(|| invalid("primary_key is required"))?;
    let field = table
        .metadata()
        .current_schema()
        .field_by_name(pk)
        .ok_or_else(|| invalid(format!("column {pk} not found")))?;
    let ty = field.field_type.as_ref();
    for batch in incoming {
        for i in 0..batch.num_rows() {
            let row = batch.slice(i, 1);
            let key = row_key(&row, pk, ty)?;
            remove_key(view, pk, ty, &key)?;
            view.inserted.push(row);
        }
    }
    Ok(())
}

fn apply_delete(view: &mut WorkingView, filter: Option<&RowFilter>) -> Result<()> {
    for row in &mut view.committed {
        if row.live && row_matches(&row.batch, filter)? {
            row.live = false;
        }
    }
    let mut kept = Vec::new();
    for batch in view.inserted.drain(..) {
        kept.extend(keep_unmatched(&batch, filter)?);
    }
    view.inserted = kept;
    Ok(())
}

fn apply_update(view: &mut WorkingView, filter: Option<&RowFilter>, transform: &UpdateFn) -> Result<()> {
    let pending = std::mem::take(&mut view.inserted);
    for row in &mut view.committed {
        if row.live && row_matches(&row.batch, filter)? {
            row.live = false;
            let updated = transform(&row.batch)?;
            if updated.num_rows() != 1 {
                return Err(invalid("update transform must return one row per input row"));
            }
            view.inserted.push(updated);
        }
    }
    for batch in pending {
        let mask = match_mask(&batch, filter)?;
        for i in 0..batch.num_rows() {
            if mask.value(i) {
                let updated = transform(&batch.slice(i, 1))?;
                if updated.num_rows() != 1 {
                    return Err(invalid("update transform must return one row per input row"));
                }
                view.inserted.push(updated);
            } else {
                view.inserted.push(batch.slice(i, 1));
            }
        }
    }
    Ok(())
}

fn remove_key(view: &mut WorkingView, pk: &str, ty: &Type, key: &str) -> Result<()> {
    for row in &mut view.committed {
        if row.live && row_key(&row.batch, pk, ty)? == key {
            row.live = false;
        }
    }
    let mut kept = Vec::new();
    for batch in view.inserted.drain(..) {
        for i in 0..batch.num_rows() {
            let row = batch.slice(i, 1);
            if row_key(&row, pk, ty)? != key {
                kept.push(row);
            }
        }
    }
    view.inserted = kept;
    Ok(())
}

fn count_matches(batches: &[RecordBatch], filter: Option<&RowFilter>) -> Result<u64> {
    let mut n = 0u64;
    for batch in batches {
        let mask = match_mask(batch, filter)?;
        n += mask.iter().filter(|v| *v == Some(true)).count() as u64;
    }
    Ok(n)
}

fn row_matches(batch: &RecordBatch, filter: Option<&RowFilter>) -> Result<bool> {
    Ok(match_mask(batch, filter)?.value(0))
}

fn match_mask(batch: &RecordBatch, filter: Option<&RowFilter>) -> Result<BooleanArray> {
    match filter {
        None => Ok(BooleanArray::from(vec![true; batch.num_rows()])),
        Some(f) => {
            let mask = f(batch)?;
            Ok(mask.iter().map(|v| Some(v == Some(true))).collect())
        }
    }
}

fn keep_unmatched(batch: &RecordBatch, filter: Option<&RowFilter>) -> Result<Vec<RecordBatch>> {
    let mask = match_mask(batch, filter)?;
    let mut kept = Vec::new();
    for i in 0..batch.num_rows() {
        if !mask.value(i) {
            kept.push(batch.slice(i, 1));
        }
    }
    Ok(kept)
}

fn concat_nonempty(schema: &ArrowSchemaRef, batches: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
    let nonempty: Vec<RecordBatch> = batches.iter().filter(|b| b.num_rows() > 0).cloned().collect();
    if nonempty.is_empty() {
        return Ok(Vec::new());
    }
    let aligned = nonempty.iter().map(|b| crate::arrow_util::conform(b, schema)).collect::<Result<Vec<_>>>()?;
    Ok(aligned)
}

fn project_table_cols(batch: &RecordBatch, schema: &ArrowSchemaRef) -> Result<RecordBatch> {
    let cols = schema
        .fields()
        .iter()
        .map(|f| {
            batch
                .column_by_name(f.name())
                .cloned()
                .ok_or_else(|| unexpected(format!("missing column {}", f.name())))
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(schema.clone(), cols).map_err(crate::error::ext("project overlay row"))
}

fn row_key(batch: &RecordBatch, column: &str, ty: &Type) -> Result<String> {
    let idx = batch.schema().index_of(column).map_err(crate::error::ext("primary key column"))?;
    let lits = arrow_primitive_to_literal(batch.column(idx), ty)?;
    let Some(lit) = lits.into_iter().next().flatten() else {
        return Err(invalid("null primary key"));
    };
    let Literal::Primitive(prim) = lit else {
        return Err(invalid("primary key must be a primitive"));
    };
    let Type::Primitive(prim_ty) = ty else {
        return Err(invalid("primary key must be a primitive"));
    };
    Ok(crate::mutate::datum_from_literal(prim_ty, prim)?.to_human_string())
}

fn reject_duplicate_keys(batches: &[RecordBatch], column: &str, ty: &Type) -> Result<()> {
    let mut seen = BTreeSet::new();
    for batch in batches {
        let idx = batch.schema().index_of(column).map_err(crate::error::ext("primary key column"))?;
        let lits = arrow_primitive_to_literal(batch.column(idx), ty)?;
        for lit in lits {
            let Some(lit) = lit else {
                return Err(invalid("null primary key"));
            };
            let Literal::Primitive(prim) = lit else {
                return Err(invalid("primary key must be a primitive"));
            };
            let Type::Primitive(prim_ty) = ty else {
                return Err(invalid("primary key must be a primitive"));
            };
            let key = crate::mutate::datum_from_literal(prim_ty, prim)?.to_human_string();
            if !seen.insert(key) {
                return Err(invalid("duplicate primary key"));
            }
        }
    }
    Ok(())
}
