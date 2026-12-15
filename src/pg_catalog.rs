//! Virtual `pg_catalog` tables so `psql` meta-commands and JDBC metadata see Iceberg namespaces,
//! tables, columns, and indexes. Rows are read from the catalog at scan time.

use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, Session};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use iceberg::spec::{PrimitiveType, Schema, Type};
use iceberg::{Catalog, NamespaceIdent};
use iceberg_datafusion::to_datafusion_error;

const INDEX_TABLE_MARKER: &str = "__idx_";

const TABLES: &[&str] = &["pg_database", "pg_namespace", "pg_class", "pg_attribute", "pg_type", "pg_index"];

fn df(e: iceberg::Error) -> DataFusionError {
    to_datafusion_error(e)
}

/// Stable oid outside the PostgreSQL builtin range.
fn rel_oid(key: &str) -> i32 {
    let mut h: u32 = 2_166_136_261;
    for b in key.bytes() {
        h ^= u32::from(b);
        h = h.wrapping_mul(16_777_619);
    }
    ((h & 0x0fff_ffff) | 0x1000_0000) as i32
}

fn ns_name(ns: &NamespaceIdent) -> String {
    ns.to_string()
}

fn type_oid(ty: &Type) -> i32 {
    match ty {
        Type::Primitive(PrimitiveType::Boolean) => 16,
        Type::Primitive(PrimitiveType::Long) => 20,
        Type::Primitive(PrimitiveType::Int) => 23,
        Type::Primitive(PrimitiveType::Float) => 700,
        Type::Primitive(PrimitiveType::Double) => 701,
        Type::Primitive(PrimitiveType::Date) => 1082,
        Type::Primitive(PrimitiveType::Timestamp) => 1114,
        Type::Primitive(PrimitiveType::Timestamptz) => 1184,
        Type::Primitive(PrimitiveType::Uuid) => 2950,
        Type::Primitive(PrimitiveType::Decimal { .. }) => 1700,
        Type::Primitive(PrimitiveType::Binary | PrimitiveType::Fixed(_)) => 17,
        Type::Primitive(PrimitiveType::String) => 25,
        _ => 25,
    }
}

fn type_name(oid: i32) -> &'static str {
    match oid {
        16 => "bool",
        17 => "bytea",
        20 => "int8",
        23 => "int4",
        25 => "text",
        700 => "float4",
        701 => "float8",
        1082 => "date",
        1114 => "timestamp",
        1184 => "timestamptz",
        1700 => "numeric",
        2950 => "uuid",
        _ => "text",
    }
}

/// Schema provider mounted at `pg_catalog`.
#[derive(Debug)]
pub struct PgCatalogSchema {
    catalog: Arc<dyn Catalog>,
    database: String,
}

impl PgCatalogSchema {
    pub fn new(catalog: Arc<dyn Catalog>, database: impl Into<String>) -> Self {
        Self {
            catalog,
            database: database.into(),
        }
    }
}

#[async_trait]
impl SchemaProvider for PgCatalogSchema {
    fn table_names(&self) -> Vec<String> {
        TABLES.iter().map(|n| (*n).to_string()).collect()
    }

    async fn table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        if !TABLES.contains(&name) {
            return Ok(None);
        }
        Ok(Some(Arc::new(PgTable {
            name: name.to_string(),
            catalog: Arc::clone(&self.catalog),
            database: self.database.clone(),
        })))
    }

    fn table_exist(&self, name: &str) -> bool {
        TABLES.contains(&name)
    }
}

#[derive(Debug)]
struct PgTable {
    name: String,
    catalog: Arc<dyn Catalog>,
    database: String,
}

#[async_trait]
impl TableProvider for PgTable {
    fn schema(&self) -> ArrowSchemaRef {
        schema_for(&self.name)
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let batch = load(&self.name, &self.catalog, &self.database).await?;
        MemTable::try_new(batch.schema(), vec![vec![batch]])?
            .scan(state, projection, filters, limit)
            .await
    }
}

fn schema_for(name: &str) -> ArrowSchemaRef {
    let i = |n| Field::new(n, DataType::Int32, false);
    let s = |n| Field::new(n, DataType::Utf8, false);
    let b = |n| Field::new(n, DataType::Boolean, false);
    let fields = match name {
        "pg_database" => vec![i("oid"), s("datname"), b("datistemplate"), b("datallowconn")],
        "pg_namespace" => vec![i("oid"), s("nspname")],
        "pg_class" => vec![
            i("oid"),
            s("relname"),
            i("relnamespace"),
            s("relkind"),
            Field::new("reltuples", DataType::Float64, false),
        ],
        "pg_attribute" => vec![i("attrelid"), s("attname"), i("atttypid"), i("attnum"), b("attnotnull"), b("attisdropped")],
        "pg_type" => vec![i("oid"), s("typname")],
        "pg_index" => vec![i("indexrelid"), i("indrelid"), b("indisunique"), b("indisprimary"), s("indkey")],
        other => vec![s(other)],
    };
    Arc::new(ArrowSchema::new(fields))
}

async fn load(name: &str, catalog: &Arc<dyn Catalog>, database: &str) -> DFResult<RecordBatch> {
    match name {
        "pg_database" => Ok(strings_and_flags(
            schema_for(name),
            vec![1],
            vec![database.to_string()],
            vec![false],
            vec![true],
        )?),
        "pg_type" => {
            let oids = vec![16, 17, 20, 23, 25, 700, 701, 1082, 1114, 1184, 1700, 2950];
            let names: Vec<String> = oids.iter().map(|o| type_name(*o).to_string()).collect();
            record(
                schema_for(name),
                vec![Arc::new(Int32Array::from(oids)) as ArrayRef, Arc::new(StringArray::from(names))],
            )
        }
        "pg_namespace" => {
            let namespaces = catalog.list_namespaces(None).await.map_err(df)?;
            let mut oids = Vec::new();
            let mut names = Vec::new();
            for ns in namespaces {
                let name = ns_name(&ns);
                oids.push(rel_oid(&name));
                names.push(name);
            }
            record(
                schema_for(name),
                vec![Arc::new(Int32Array::from(oids)) as ArrayRef, Arc::new(StringArray::from(names))],
            )
        }
        "pg_class" | "pg_attribute" | "pg_index" => load_relations(name, catalog).await,
        other => Err(DataFusionError::Plan(format!("unknown pg_catalog table {other}"))),
    }
}

async fn load_relations(name: &str, catalog: &Arc<dyn Catalog>) -> DFResult<RecordBatch> {
    let namespaces = catalog.list_namespaces(None).await.map_err(df)?;
    let mut classes: Vec<(i32, String, i32, String, f64)> = Vec::new();
    let mut attrs: Vec<(i32, String, i32, i32, bool)> = Vec::new();
    let mut indexes: Vec<(i32, i32, String)> = Vec::new();
    for ns in namespaces {
        let ns_label = ns_name(&ns);
        let nsp = rel_oid(&ns_label);
        let tables = catalog.list_tables(&ns).await.map_err(df)?;
        for ident in tables {
            if ident.name().contains(INDEX_TABLE_MARKER) {
                continue;
            }
            let table = catalog.load_table(&ident).await.map_err(df)?;
            let rel = rel_oid(&format!("{ns_label}.{}", ident.name()));
            classes.push((rel, ident.name().to_string(), nsp, "r".to_string(), 0.0));
            push_attributes(rel, table.metadata().current_schema(), &mut attrs);
            let defs = crate::registry::list_indexes(table.metadata()).map_err(df)?;
            for def in defs.into_values() {
                let idx_oid = rel_oid(&format!("{ns_label}.{}.{}", ident.name(), def.name));
                classes.push((idx_oid, def.name.clone(), nsp, "i".to_string(), 0.0));
                indexes.push((idx_oid, rel, def.column.clone()));
            }
        }
    }
    match name {
        "pg_class" => record(
            schema_for(name),
            vec![
                Arc::new(Int32Array::from(classes.iter().map(|c| c.0).collect::<Vec<_>>())) as ArrayRef,
                Arc::new(StringArray::from(classes.iter().map(|c| c.1.clone()).collect::<Vec<_>>())),
                Arc::new(Int32Array::from(classes.iter().map(|c| c.2).collect::<Vec<_>>())),
                Arc::new(StringArray::from(classes.iter().map(|c| c.3.clone()).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(classes.iter().map(|c| c.4).collect::<Vec<_>>())),
            ],
        ),
        "pg_attribute" => record(
            schema_for(name),
            vec![
                Arc::new(Int32Array::from(attrs.iter().map(|a| a.0).collect::<Vec<_>>())) as ArrayRef,
                Arc::new(StringArray::from(attrs.iter().map(|a| a.1.clone()).collect::<Vec<_>>())),
                Arc::new(Int32Array::from(attrs.iter().map(|a| a.2).collect::<Vec<_>>())),
                Arc::new(Int32Array::from(attrs.iter().map(|a| a.3).collect::<Vec<_>>())),
                Arc::new(BooleanArray::from(attrs.iter().map(|a| a.4).collect::<Vec<_>>())),
                Arc::new(BooleanArray::from(vec![false; attrs.len()])),
            ],
        ),
        "pg_index" => record(
            schema_for(name),
            vec![
                Arc::new(Int32Array::from(indexes.iter().map(|i| i.0).collect::<Vec<_>>())) as ArrayRef,
                Arc::new(Int32Array::from(indexes.iter().map(|i| i.1).collect::<Vec<_>>())),
                Arc::new(BooleanArray::from(vec![false; indexes.len()])),
                Arc::new(BooleanArray::from(vec![false; indexes.len()])),
                Arc::new(StringArray::from(indexes.iter().map(|i| i.2.clone()).collect::<Vec<_>>())),
            ],
        ),
        other => Err(DataFusionError::Plan(format!("unknown relation catalog {other}"))),
    }
}

fn push_attributes(rel: i32, schema: &Schema, out: &mut Vec<(i32, String, i32, i32, bool)>) {
    for (n, field) in schema.as_struct().fields().iter().enumerate() {
        let attnum = i32::try_from(n + 1).unwrap_or(i32::MAX);
        out.push((rel, field.name.clone(), type_oid(field.field_type.as_ref()), attnum, field.required));
    }
}

fn strings_and_flags(schema: ArrowSchemaRef, oids: Vec<i32>, names: Vec<String>, templates: Vec<bool>, allow: Vec<bool>) -> DFResult<RecordBatch> {
    record(
        schema,
        vec![
            Arc::new(Int32Array::from(oids)) as ArrayRef,
            Arc::new(StringArray::from(names)),
            Arc::new(BooleanArray::from(templates)),
            Arc::new(BooleanArray::from(allow)),
        ],
    )
}

fn record(schema: ArrowSchemaRef, cols: Vec<ArrayRef>) -> DFResult<RecordBatch> {
    Ok(RecordBatch::try_new(schema, cols)?)
}
