//! Arrow `RecordBatch` columns as Postgres text-format fields.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, LargeStringArray, StringArray, StringViewArray, UInt32Array,
    UInt64Array,
};
use arrow_schema::{DataType, Schema as ArrowSchema};
use pgwire::api::Type;
use pgwire::api::results::{DataRowEncoder, FieldFormat, FieldInfo};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;

#[derive(Clone, Copy)]
pub enum Kind {
    I32,
    I64,
    Bool,
    F32,
    F64,
    Text,
}

pub struct EncodedSchema {
    pub fields: Arc<Vec<FieldInfo>>,
    pub kinds: Vec<Kind>,
}

pub fn schema_of(schema: &ArrowSchema) -> EncodedSchema {
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut kinds = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let (ty, kind) = kind_of(field.data_type());
        let format = if matches!(kind, Kind::Text) { FieldFormat::Text } else { FieldFormat::Binary };
        fields.push(FieldInfo::new(field.name().clone(), None, None, ty, format));
        kinds.push(kind);
    }
    EncodedSchema {
        fields: Arc::new(fields),
        kinds,
    }
}

fn kind_of(dt: &DataType) -> (Type, Kind) {
    match dt {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16 => (Type::INT4, Kind::I32),
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => (Type::INT8, Kind::I64),
        DataType::Float32 => (Type::FLOAT4, Kind::F32),
        DataType::Float64 => (Type::FLOAT8, Kind::F64),
        DataType::Boolean => (Type::BOOL, Kind::Bool),
        _ => (Type::TEXT, Kind::Text),
    }
}

pub fn encode_rows(encoded: &EncodedSchema, batches: &[arrow_array::RecordBatch]) -> PgWireResult<Vec<DataRow>> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let mut encoder = DataRowEncoder::new(Arc::clone(&encoded.fields));
            for (idx, kind) in encoded.kinds.iter().enumerate() {
                encode_cell(&mut encoder, batch.column(idx), *kind, row)?;
            }
            rows.push(encoder.finish()?);
        }
    }
    Ok(rows)
}

fn encode_cell(encoder: &mut DataRowEncoder, col: &ArrayRef, kind: Kind, row: usize) -> PgWireResult<()> {
    if col.is_null(row) {
        return match kind {
            Kind::I32 => encoder.encode_field(&None::<i32>),
            Kind::I64 => encoder.encode_field(&None::<i64>),
            Kind::Bool => encoder.encode_field(&None::<bool>),
            Kind::F32 => encoder.encode_field(&None::<f32>),
            Kind::F64 => encoder.encode_field(&None::<f64>),
            Kind::Text => encoder.encode_field(&None::<String>),
        };
    }
    match kind {
        Kind::I32 => encoder.encode_field(&Some(i32_at(col, row))),
        Kind::I64 => encoder.encode_field(&Some(i64_at(col, row))),
        Kind::Bool => {
            let value = col.as_any().downcast_ref::<BooleanArray>().map(|a| a.value(row)).unwrap_or(false);
            encoder.encode_field(&Some(value))
        }
        Kind::F32 => {
            let value = col.as_any().downcast_ref::<Float32Array>().map(|a| a.value(row)).unwrap_or(0.0);
            encoder.encode_field(&Some(value))
        }
        Kind::F64 => {
            let value = col.as_any().downcast_ref::<Float64Array>().map(|a| a.value(row)).unwrap_or(0.0);
            encoder.encode_field(&Some(value))
        }
        Kind::Text => encoder.encode_field(&Some(text_at(col, row)?)),
    }
}

fn i32_at(col: &ArrayRef, row: usize) -> i32 {
    if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
        return a.value(row);
    }
    if let Some(a) = col.as_any().downcast_ref::<Int16Array>() {
        return i32::from(a.value(row));
    }
    i64_at(col, row) as i32
}

fn i64_at(col: &ArrayRef, row: usize) -> i64 {
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        return a.value(row);
    }
    if let Some(a) = col.as_any().downcast_ref::<UInt64Array>() {
        return a.value(row) as i64;
    }
    if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
        return i64::from(a.value(row));
    }
    if let Some(a) = col.as_any().downcast_ref::<UInt32Array>() {
        return i64::from(a.value(row));
    }
    0
}

fn text_at(col: &ArrayRef, row: usize) -> PgWireResult<String> {
    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        return Ok(a.value(row).to_string());
    }
    if let Some(a) = col.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(a.value(row).to_string());
    }
    if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
        return Ok(a.value(row).to_string());
    }
    let utf8 = arrow_cast::cast(col, &DataType::Utf8).map_err(|e| PgWireError::ApiError(Box::new(e)))?;
    text_at(&utf8, row)
}

pub fn count_rows(schema: &ArrowSchema, batches: &[arrow_array::RecordBatch]) -> Option<usize> {
    if schema.fields().len() != 1 || schema.field(0).name() != "count" {
        return None;
    }
    let mut n = 0u64;
    for batch in batches {
        let col = batch.column(0);
        if let Some(a) = col.as_any().downcast_ref::<UInt64Array>() {
            for i in 0..a.len() {
                if !a.is_null(i) {
                    n += a.value(i);
                }
            }
        } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
            for i in 0..a.len() {
                if !a.is_null(i) {
                    n += a.value(i) as u64;
                }
            }
        }
    }
    Some(n as usize)
}
