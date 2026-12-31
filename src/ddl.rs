//! Iceberg `CREATE` / `DROP` for schemas and tables, plus maintenance table functions.
//!
//! DataFusion's own `CREATE TABLE` stores an in-memory provider and drops partition specs.
//! These helpers call the catalog, then the session reloads its provider.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableFunctionArgs, TableFunctionImpl};
use datafusion::common::{DataFusionError, Result as DFResult, ScalarValue};
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::logical_expr::{Expr, Volatility, create_udf};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use iceberg::spec::{Datum, FormatVersion, NestedField, PrimitiveType, Schema, Transform, Type, UnboundPartitionSpec};
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use iceberg_datafusion::to_datafusion_error;

use crate::arrow_util::{normalize_property_key, validate_table_property};
use crate::commit::TableCommitter;
use crate::error::mutex_lock;
use crate::manager::IndexManager;
use crate::registry::IndexUse;
use crate::runtime::{PROP_PRIMARY_KEY, PROP_WRITE_MODE, parse_write_mode};

fn df(e: iceberg::Error) -> DataFusionError {
    let message = crate::failure::client_message(&e);
    if message.contains("commit_unknown") && !e.to_string().contains("commit_unknown") {
        DataFusionError::External(message.into())
    } else {
        to_datafusion_error(e)
    }
}

fn plan_err(msg: impl Into<String>) -> DataFusionError {
    DataFusionError::Plan(msg.into())
}

pub fn register_session_fns(ctx: &SessionContext, catalog_name: &str, schema: Arc<Mutex<String>>) {
    let version = create_udf(
        "version",
        vec![],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|_| {
            Ok(datafusion::logical_expr::ColumnarValue::Scalar(ScalarValue::Utf8(Some(format!(
                "iceberg-index-ext {} (PostgreSQL 14.0 compatible)",
                env!("CARGO_PKG_VERSION")
            )))))
        }),
    );
    ctx.register_udf(version);
    let db = catalog_name.to_string();
    ctx.register_udf(create_udf(
        "current_database",
        vec![],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(move |_| Ok(datafusion::logical_expr::ColumnarValue::Scalar(ScalarValue::Utf8(Some(db.clone()))))),
    ));
    ctx.register_udf(create_udf(
        "current_schema",
        vec![],
        DataType::Utf8,
        Volatility::Stable,
        Arc::new(move |_| {
            let name = mutex_lock(&schema, "schema slot").map_err(df)?.clone();
            Ok(datafusion::logical_expr::ColumnarValue::Scalar(ScalarValue::Utf8(Some(name))))
        }),
    ));
}

pub async fn create_schema(catalog: &dyn Catalog, name: &str, if_not_exists: bool) -> DFResult<()> {
    let ns = NamespaceIdent::new(name.to_string());
    if catalog.namespace_exists(&ns).await.map_err(df)? {
        if if_not_exists {
            return Ok(());
        }
        return Err(plan_err(format!("schema {name} already exists")));
    }
    catalog.create_namespace(&ns, HashMap::new()).await.map_err(df)?;
    Ok(())
}

pub async fn drop_schema(catalog: &dyn Catalog, name: &str, if_exists: bool) -> DFResult<()> {
    let ns = NamespaceIdent::new(name.to_string());
    if !catalog.namespace_exists(&ns).await.map_err(df)? {
        if if_exists {
            return Ok(());
        }
        return Err(plan_err(format!("schema {name} does not exist")));
    }
    catalog.drop_namespace(&ns).await.map_err(df)?;
    Ok(())
}

pub struct ColumnSpec {
    pub name: String,
    pub ty: PrimitiveType,
    pub required: bool,
}

pub struct TableSpec {
    pub format_version: FormatVersion,
    pub partition_by: Option<String>,
    pub primary_key: Option<String>,
    pub write_mode: Option<String>,
    pub properties: HashMap<String, String>,
}

pub async fn create_table(catalog: &dyn Catalog, ident: &TableIdent, columns: &[ColumnSpec], spec: TableSpec, if_not_exists: bool) -> DFResult<()> {
    if catalog.table_exists(ident).await.map_err(df)? {
        if if_not_exists {
            return Ok(());
        }
        return Err(plan_err(format!("table {ident} already exists")));
    }
    if !catalog.namespace_exists(ident.namespace()).await.map_err(df)? {
        return Err(plan_err(format!("schema {} does not exist", ident.namespace())));
    }
    if columns.is_empty() {
        return Err(plan_err("CREATE TABLE needs at least one column"));
    }
    let mut fields = Vec::with_capacity(columns.len());
    for (i, col) in columns.iter().enumerate() {
        let id = i32::try_from(i + 1).map_err(|_| plan_err("too many columns"))?;
        let ty = Type::Primitive(col.ty.clone());
        let field = if col.required {
            NestedField::required(id, &col.name, ty)
        } else {
            NestedField::optional(id, &col.name, ty)
        };
        fields.push(Arc::new(field));
    }
    let schema = Schema::builder().with_fields(fields).build().map_err(df)?;
    let mut properties = spec.properties;
    if let Some(pk) = &spec.primary_key {
        if schema.field_by_name(pk).is_none() {
            return Err(plan_err(format!("primary key {pk} is not a column")));
        }
        properties.insert(PROP_PRIMARY_KEY.to_string(), pk.clone());
    }
    if let Some(mode) = &spec.write_mode {
        parse_write_mode(Some(mode)).map_err(df)?;
        properties.insert(PROP_WRITE_MODE.to_string(), mode.clone());
    }
    for (k, v) in &properties {
        validate_table_property(k, v).map_err(df)?;
    }
    let partition = match &spec.partition_by {
        Some(expr) => partition_spec(&schema, expr)?,
        None => UnboundPartitionSpec::builder().with_spec_id(0).build(),
    };
    let creation = TableCreation::builder()
        .name(ident.name().to_string())
        .schema(schema)
        .partition_spec(partition)
        .format_version(spec.format_version)
        .properties(properties)
        .build();
    catalog.create_table(ident.namespace(), creation).await.map_err(df)?;
    Ok(())
}

pub async fn drop_table_arc(catalog: Arc<dyn Catalog>, ident: &TableIdent, if_exists: bool) -> DFResult<()> {
    if !catalog.table_exists(ident).await.map_err(df)? {
        if if_exists {
            return Ok(());
        }
        return Err(plan_err(format!("table {ident} does not exist")));
    }
    let manager = IndexManager::new(Arc::clone(&catalog));
    let indexes = manager.list_indexes(ident).await.map_err(df)?;
    for def in indexes {
        manager.drop_index(ident, &def.name).await.map_err(df)?;
    }
    catalog.drop_table(ident).await.map_err(df)?;
    Ok(())
}

fn partition_spec(schema: &Schema, expr: &str) -> DFResult<UnboundPartitionSpec> {
    let mut builder = UnboundPartitionSpec::builder().with_spec_id(0);
    if expr.trim().is_empty() {
        return Ok(builder.build());
    }
    for raw in expr.split(',') {
        let raw = raw.trim();
        if raw.is_empty() {
            continue;
        }
        let (func, args) = split_call(raw)?;
        let (source, transform, part_name) = match func {
            "identity" => one_arg(&args, raw).map(|c| (c.clone(), Transform::Identity, c))?,
            "year" => one_arg(&args, raw).map(|c| (c.clone(), Transform::Year, format!("year_{c}")))?,
            "month" => one_arg(&args, raw).map(|c| (c.clone(), Transform::Month, format!("month_{c}")))?,
            "day" => one_arg(&args, raw).map(|c| (c.clone(), Transform::Day, format!("day_{c}")))?,
            "hour" => one_arg(&args, raw).map(|c| (c.clone(), Transform::Hour, format!("hour_{c}")))?,
            "bucket" => {
                if args.len() != 2 {
                    return Err(plan_err(format!("bucket takes (n, column), got {raw}")));
                }
                let n: u32 = args[0].parse().map_err(|_| plan_err(format!("invalid bucket count in {raw}")))?;
                if n == 0 {
                    return Err(plan_err("bucket count must be greater than 0"));
                }
                (args[1].clone(), Transform::Bucket(n), format!("bucket_{}", args[1]))
            }
            "truncate" => {
                if args.len() != 2 {
                    return Err(plan_err(format!("truncate takes (width, column), got {raw}")));
                }
                let n: u32 = args[0].parse().map_err(|_| plan_err(format!("invalid truncate width in {raw}")))?;
                (args[1].clone(), Transform::Truncate(n), format!("trunc_{}", args[1]))
            }
            other => return Err(plan_err(format!("unsupported partition transform {other}"))),
        };
        let field = schema
            .field_by_name(&source)
            .ok_or_else(|| plan_err(format!("partition column {source} not found")))?;
        builder = builder.add_partition_field(field.id, &part_name, transform).map_err(df)?;
    }
    Ok(builder.build())
}

fn one_arg(args: &[String], raw: &str) -> DFResult<String> {
    if args.len() != 1 {
        return Err(plan_err(format!("expected one column in {raw}")));
    }
    Ok(args[0].clone())
}

fn split_call(raw: &str) -> DFResult<(&str, Vec<String>)> {
    let Some((func, rest)) = raw.split_once('(') else {
        return Ok(("identity", vec![raw.to_string()]));
    };
    let rest = rest
        .trim()
        .strip_suffix(')')
        .ok_or_else(|| plan_err(format!("unclosed partition expression {raw}")))?;
    let args = rest
        .split(',')
        .map(|s| s.trim().trim_matches('"').trim_matches('\'').to_string())
        .filter(|s| !s.is_empty())
        .collect();
    Ok((func.trim(), args))
}

pub fn iceberg_primitive(dt: &datafusion::sql::sqlparser::ast::DataType) -> DFResult<PrimitiveType> {
    use datafusion::sql::sqlparser::ast::DataType;
    match dt {
        DataType::BigInt(_) | DataType::Int64 | DataType::Int8(_) => Ok(PrimitiveType::Long),
        DataType::Integer(_) | DataType::Int(_) | DataType::Int4(_) | DataType::Int32 | DataType::SmallInt(_) | DataType::Int2(_) | DataType::Int16 => {
            Ok(PrimitiveType::Int)
        }
        DataType::Boolean => Ok(PrimitiveType::Boolean),
        DataType::Float(_) | DataType::Float4 | DataType::Real => Ok(PrimitiveType::Float),
        DataType::Double(_) | DataType::Float8 | DataType::DoublePrecision => Ok(PrimitiveType::Double),
        DataType::Text | DataType::String(_) | DataType::Varchar(_) | DataType::Char(_) | DataType::Character(_) | DataType::CharacterVarying(_) => {
            Ok(PrimitiveType::String)
        }
        DataType::Date => Ok(PrimitiveType::Date),
        DataType::Timestamp(_, tz) => Ok(if timezone_is_utc(tz) {
            PrimitiveType::Timestamptz
        } else {
            PrimitiveType::Timestamp
        }),
        DataType::Uuid => Ok(PrimitiveType::Uuid),
        DataType::Bytea | DataType::Binary(_) | DataType::Varbinary(_) => Ok(PrimitiveType::Binary),
        DataType::Decimal(info) | DataType::Numeric(info) => decimal_type(info),
        other => Err(plan_err(format!("unsupported column type {other}"))),
    }
}

fn timezone_is_utc(tz: &datafusion::sql::sqlparser::ast::TimezoneInfo) -> bool {
    use datafusion::sql::sqlparser::ast::TimezoneInfo;
    matches!(tz, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz)
}

fn decimal_type(info: &datafusion::sql::sqlparser::ast::ExactNumberInfo) -> DFResult<PrimitiveType> {
    use datafusion::sql::sqlparser::ast::ExactNumberInfo;
    match info {
        ExactNumberInfo::PrecisionAndScale(p, s) => {
            let precision = u32::try_from(*p).map_err(|_| plan_err("decimal precision"))?;
            let scale = u32::try_from(*s).map_err(|_| plan_err("decimal scale"))?;
            Ok(PrimitiveType::Decimal { precision, scale })
        }
        ExactNumberInfo::Precision(p) => {
            let precision = u32::try_from(*p).map_err(|_| plan_err("decimal precision"))?;
            Ok(PrimitiveType::Decimal { precision, scale: 0 })
        }
        ExactNumberInfo::None => Ok(PrimitiveType::Decimal { precision: 38, scale: 10 }),
    }
}

/// `SET search_path TO ns` / `SET search_path = ns`.
pub fn parse_search_path(sql: &str) -> Option<String> {
    let trimmed = sql.trim().trim_end_matches(';');
    let mut parts = trimmed.split_whitespace();
    if !parts.next()?.eq_ignore_ascii_case("set") {
        return None;
    }
    let key = parts.next()?;
    if !key.eq_ignore_ascii_case("search_path") {
        return None;
    }
    let next = parts.next()?;
    let value = if next.eq_ignore_ascii_case("to") || next == "=" {
        parts.next()?
    } else {
        next
    };
    if parts.next().is_some() {
        return None;
    }
    Some(value.trim_matches('\'').trim_matches('"').to_string())
}

pub fn property_from_with(key: &str, value: &str, spec: &mut TableSpec) -> DFResult<()> {
    match key {
        "format_version" => {
            spec.format_version = match value {
                "2" => FormatVersion::V2,
                "3" => FormatVersion::V3,
                other => return Err(plan_err(format!("format_version must be 2 or 3, got {other}"))),
            };
        }
        "partition_by" => spec.partition_by = Some(value.to_string()),
        "primary_key" => spec.primary_key = Some(value.to_string()),
        "write_mode" => spec.write_mode = Some(value.to_string()),
        other => {
            let key = normalize_property_key(other);
            validate_table_property(&key, value).map_err(df)?;
            spec.properties.insert(key, value.to_string());
        }
    }
    Ok(())
}

impl Default for TableSpec {
    fn default() -> Self {
        Self {
            format_version: FormatVersion::V2,
            partition_by: None,
            primary_key: None,
            write_mode: None,
            properties: HashMap::new(),
        }
    }
}

/// Maintenance and index-state functions. They run when the table function is scanned.
pub struct AdminFunction {
    pub catalog: Arc<dyn Catalog>,
    pub committer: Option<Arc<dyn TableCommitter>>,
    pub schema_slot: Arc<Mutex<String>>,
    pub kind: AdminKind,
    /// Catalog DDL and maintenance share the Postgres table lock. Absent outside that server.
    #[cfg(feature = "pg")]
    pub locks: Option<crate::write_lock::TableWriteLocks>,
}

impl std::fmt::Debug for AdminFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdminFunction").field("kind", &self.kind).finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdminKind {
    CompactData,
    CompactIndex,
    Expire,
    DropPartition,
    SetUseState,
}

impl AdminKind {
    fn argc(self) -> usize {
        match self {
            Self::CompactData | Self::Expire => 1,
            Self::CompactIndex => 2,
            Self::DropPartition | Self::SetUseState => 3,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::CompactData => "iceberg_compact_data",
            Self::CompactIndex => "iceberg_compact_index",
            Self::Expire => "iceberg_expire_snapshots",
            Self::DropPartition => "iceberg_drop_partition",
            Self::SetUseState => "iceberg_set_index_state",
        }
    }
}

impl TableFunctionImpl for AdminFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> DFResult<Arc<dyn TableProvider>> {
        let texts = string_args(&args)?;
        if texts.len() != self.kind.argc() {
            return Err(plan_err(format!("{} expects {} argument(s)", self.kind.name(), self.kind.argc())));
        }
        Ok(Arc::new(AdminTable {
            catalog: Arc::clone(&self.catalog),
            committer: self.committer.clone(),
            schema_slot: Arc::clone(&self.schema_slot),
            kind: self.kind,
            args: texts,
            #[cfg(feature = "pg")]
            locks: self.locks.clone(),
        }))
    }
}

fn string_args(args: &TableFunctionArgs) -> DFResult<Vec<String>> {
    args.exprs()
        .iter()
        .map(|e| match e {
            Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)), _) => Ok(s.clone()),
            Expr::Literal(ScalarValue::Int64(Some(n)), _) => Ok(n.to_string()),
            Expr::Literal(ScalarValue::Int32(Some(n)), _) => Ok(n.to_string()),
            Expr::Literal(ScalarValue::UInt64(Some(n)), _) => Ok(n.to_string()),
            Expr::Literal(ScalarValue::Boolean(Some(b)), _) => Ok(b.to_string()),
            Expr::Literal(_, _) => Err(plan_err("maintenance functions take string or integer literals")),
            _ => Err(plan_err("maintenance functions take literals")),
        })
        .collect()
}

struct AdminTable {
    catalog: Arc<dyn Catalog>,
    committer: Option<Arc<dyn TableCommitter>>,
    schema_slot: Arc<Mutex<String>>,
    kind: AdminKind,
    args: Vec<String>,
    #[cfg(feature = "pg")]
    locks: Option<crate::write_lock::TableWriteLocks>,
}

impl std::fmt::Debug for AdminTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdminTable").field("kind", &self.kind).field("args", &self.args).finish()
    }
}

#[async_trait]
impl TableProvider for AdminTable {
    fn schema(&self) -> ArrowSchemaRef {
        admin_schema(self.kind)
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let batch = self.run().await?;
        MemTable::try_new(batch.schema(), vec![vec![batch]])?
            .scan(state, projection, filters, limit)
            .await
    }
}

impl AdminTable {
    async fn run(&self) -> DFResult<RecordBatch> {
        let committer = self
            .committer
            .clone()
            .ok_or_else(|| plan_err("maintenance functions need IndexedSession::with_committer"))?;
        let schema = mutex_lock(&self.schema_slot, "schema slot").map_err(df)?.clone();
        let ident = resolve_table(&self.args[0], &schema);
        #[cfg(feature = "pg")]
        {
            if self.kind == AdminKind::SetUseState {
                let _guard = match &self.locks {
                    Some(locks) => Some(locks.acquire(&ident.to_string()).await.map_err(df)?),
                    None => None,
                };
                return self.execute(&committer, &ident).await;
            }
            let committer = committer.clone();
            let table = ident.to_string();
            let (out, _) = crate::write_lock::with_commit_table(table, async move {
                let _guard = crate::write_lock::fresh_merge_guard(committer.as_ref()).await.map_err(df)?;
                self.execute(&committer, &ident).await
            })
            .await;
            out
        }
        #[cfg(not(feature = "pg"))]
        self.execute(&committer, &ident).await
    }

    async fn execute(&self, committer: &Arc<dyn TableCommitter>, ident: &TableIdent) -> DFResult<RecordBatch> {
        let maint = crate::maintenance::Maintenance::new(Arc::clone(&self.catalog), Arc::clone(committer));
        match self.kind {
            AdminKind::CompactData => {
                let out = maint.compact_data_files(ident, Default::default()).await.map_err(df)?;
                one_i64(
                    admin_schema(self.kind),
                    &["files_removed", "files_added", "rows"],
                    &[out.files_removed as i64, out.files_added as i64, out.rows as i64],
                )
            }
            AdminKind::CompactIndex => {
                let out = maint.compact_index(ident, &self.args[1]).await.map_err(df)?;
                record_mixed(
                    admin_schema(self.kind),
                    vec![
                        Arc::new(Int64Array::from(vec![out.entries_before as i64])) as ArrayRef,
                        Arc::new(Int64Array::from(vec![out.entries_after as i64])),
                        Arc::new(BooleanArray::from(vec![out.committed])),
                    ],
                )
            }
            AdminKind::Expire => {
                let out = maint.expire_snapshots(ident, Default::default()).await.map_err(df)?;
                one_i64(
                    admin_schema(self.kind),
                    &["base_expired", "index_expired"],
                    &[out.base_expired as i64, out.index_expired as i64],
                )
            }
            AdminKind::DropPartition => {
                let table = self.catalog.load_table(ident).await.map_err(df)?;
                let field = table
                    .metadata()
                    .current_schema()
                    .field_by_name(&self.args[1])
                    .ok_or_else(|| plan_err(format!("column {} not found", self.args[1])))?;
                let datum = datum_from_text(field.field_type.as_ref(), &self.args[2])?;
                let out = maint.drop_partition(ident, &self.args[1], datum).await.map_err(df)?;
                one_i64(
                    admin_schema(self.kind),
                    &["base_files_removed", "index_files_removed"],
                    &[out.base_files_removed as i64, out.index_files_removed as i64],
                )
            }
            AdminKind::SetUseState => {
                let state = match self.args[2].to_ascii_lowercase().as_str() {
                    "active" => IndexUse::Active,
                    "shadow" => IndexUse::Shadow,
                    "disabled" => IndexUse::Disabled,
                    other => return Err(plan_err(format!("use state must be active, shadow, or disabled, got {other}"))),
                };
                let def = IndexManager::new(Arc::clone(&self.catalog))
                    .set_use_state(ident, &self.args[1], state)
                    .await
                    .map_err(df)?;
                record_mixed(
                    admin_schema(self.kind),
                    vec![
                        Arc::new(StringArray::from(vec![def.name])) as ArrayRef,
                        Arc::new(StringArray::from(vec![format!("{:?}", def.use_state).to_ascii_lowercase()])),
                    ],
                )
            }
        }
    }
}

fn resolve_table(name: &str, default_ns: &str) -> TableIdent {
    match name.rsplit_once('.') {
        Some((ns, table)) => TableIdent::new(NamespaceIdent::new(ns.to_string()), table.to_string()),
        None => TableIdent::new(NamespaceIdent::new(default_ns.to_string()), name.to_string()),
    }
}

fn datum_from_text(ty: &Type, text: &str) -> DFResult<Datum> {
    let prim = match ty {
        Type::Primitive(p) => p,
        _ => return Err(plan_err("drop_partition column must be primitive")),
    };
    match prim {
        PrimitiveType::Long => {
            let n: i64 = text.parse().map_err(|_| plan_err(format!("invalid long {text}")))?;
            Ok(Datum::long(n))
        }
        PrimitiveType::Int => {
            let n: i32 = text.parse().map_err(|_| plan_err(format!("invalid int {text}")))?;
            Ok(Datum::int(n))
        }
        PrimitiveType::String => Ok(Datum::string(text)),
        PrimitiveType::Boolean => Ok(Datum::bool(matches!(text, "true" | "t" | "1"))),
        PrimitiveType::Date => {
            let n: i32 = text.parse().map_err(|_| plan_err(format!("invalid date {text}")))?;
            Ok(Datum::date(n))
        }
        other => Err(plan_err(format!("drop_partition literal for {other} is not supported"))),
    }
}

fn admin_schema(kind: AdminKind) -> ArrowSchemaRef {
    let i = |n| Field::new(n, DataType::Int64, false);
    let fields = match kind {
        AdminKind::CompactData => vec![i("files_removed"), i("files_added"), i("rows")],
        AdminKind::CompactIndex => vec![i("entries_before"), i("entries_after"), Field::new("committed", DataType::Boolean, false)],
        AdminKind::Expire => vec![i("base_expired"), i("index_expired")],
        AdminKind::DropPartition => vec![i("base_files_removed"), i("index_files_removed")],
        AdminKind::SetUseState => vec![Field::new("name", DataType::Utf8, false), Field::new("use_state", DataType::Utf8, false)],
    };
    Arc::new(ArrowSchema::new(fields))
}

fn one_i64(schema: ArrowSchemaRef, _names: &[&str], values: &[i64]) -> DFResult<RecordBatch> {
    let cols = values.iter().map(|v| Arc::new(Int64Array::from(vec![*v])) as ArrayRef).collect();
    record_mixed(schema, cols)
}

fn record_mixed(schema: ArrowSchemaRef, cols: Vec<ArrayRef>) -> DFResult<RecordBatch> {
    Ok(RecordBatch::try_new(schema, cols)?)
}
