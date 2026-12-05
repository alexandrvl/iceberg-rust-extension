//! JSON records to Iceberg arrow batches, and batches back to a JSON array.

use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use iceberg::Result;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{Datum, PrimitiveType, Schema, Type};
use serde_json::Value;

use crate::arrow_util::conform;
use crate::error::{ext, invalid};

/// Parse a JSON array of objects into table-schema batches.
pub fn records_to_batches(schema: &Schema, records: &Value) -> Result<Vec<RecordBatch>> {
    let Value::Array(items) = records else {
        return Err(invalid("records must be a JSON array"));
    };
    for field in schema.as_struct().fields() {
        reject_nested(field.field_type.as_ref())?;
    }
    let arrow = Arc::new(schema_to_arrow_schema(schema)?);
    // arrow-json 58 reads newline-delimited objects. `with_flatten` is not on this ReaderBuilder.
    let mut raw = Vec::new();
    for item in items {
        if !item.is_object() {
            return Err(invalid("records must be a JSON array of objects"));
        }
        serde_json::to_writer(&mut raw, item).map_err(ext("encode records"))?;
        raw.push(b'\n');
    }
    let reader = arrow_json::ReaderBuilder::new(arrow.clone())
        .with_strict_mode(true)
        .build(Cursor::new(raw))
        .map_err(|e| invalid(format!("invalid records: {e}")))?;
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|e| invalid(format!("invalid records: {e}")))?;
        if batch.num_rows() == 0 {
            continue;
        }
        let batch = conform(&batch, &arrow)?;
        for field in schema.as_struct().fields() {
            if !field.required {
                continue;
            }
            let col = batch
                .column_by_name(&field.name)
                .ok_or_else(|| invalid(format!("missing required column {}", field.name)))?;
            if col.null_count() > 0 {
                return Err(invalid(format!("null value in required column {}", field.name)));
            }
        }
        out.push(batch);
    }
    Ok(out)
}

/// One JSON array of objects, at most `max_rows` rows.
pub fn batches_to_json(batches: &[RecordBatch], max_rows: usize) -> Result<Value> {
    let mut left = max_rows;
    let mut buf = Vec::new();
    {
        let mut writer = arrow_json::ArrayWriter::new(&mut buf);
        for batch in batches {
            if left == 0 {
                break;
            }
            if batch.num_rows() == 0 {
                continue;
            }
            let batch = if batch.num_rows() > left { batch.slice(0, left) } else { batch.clone() };
            left -= batch.num_rows();
            writer.write(&batch).map_err(ext("encode rows"))?;
        }
        writer.finish().map_err(ext("encode rows"))?;
    }
    if buf.is_empty() {
        return Ok(Value::Array(Vec::new()));
    }
    serde_json::from_slice(&buf).map_err(ext("encode rows"))
}

/// Build a `Datum` for a query key. Numbers and decimal strings are accepted for numeric types.
pub fn json_to_datum(value: &Value, ty: &PrimitiveType) -> Result<Datum> {
    match ty {
        PrimitiveType::Boolean => value.as_bool().map(Datum::bool).ok_or_else(|| invalid("invalid boolean key")),
        PrimitiveType::Int => {
            let n = i32::try_from(json_i64(value)?).map_err(|_| invalid("invalid int key"))?;
            Ok(Datum::int(n))
        }
        PrimitiveType::Long => Ok(Datum::long(json_i64(value)?)),
        PrimitiveType::Float => Ok(Datum::float(json_f64(value)? as f32)),
        PrimitiveType::Double => Ok(Datum::double(json_f64(value)?)),
        PrimitiveType::String => value.as_str().map(Datum::string).ok_or_else(|| invalid("invalid string key")),
        PrimitiveType::Date => Datum::date_from_str(json_str(value)?).map_err(ext("invalid date key")),
        PrimitiveType::Time => Datum::time_from_str(json_str(value)?).map_err(ext("invalid time key")),
        PrimitiveType::Timestamp => match value.as_i64() {
            Some(n) => Ok(Datum::timestamp_micros(n)),
            None => Datum::timestamp_from_str(json_str(value)?).map_err(ext("invalid timestamp key")),
        },
        PrimitiveType::Timestamptz => match value.as_i64() {
            Some(n) => Ok(Datum::timestamptz_micros(n)),
            None => Datum::timestamptz_from_str(json_str(value)?).map_err(ext("invalid timestamptz key")),
        },
        PrimitiveType::TimestampNs => match value.as_i64() {
            Some(n) => Ok(Datum::timestamp_nanos(n)),
            None => Err(invalid("timestamp_ns keys must be an integer")),
        },
        PrimitiveType::TimestamptzNs => match value.as_i64() {
            Some(n) => Ok(Datum::timestamptz_nanos(n)),
            None => Err(invalid("timestamptz_ns keys must be an integer")),
        },
        PrimitiveType::Uuid => Datum::uuid_from_str(json_str(value)?).map_err(ext("invalid uuid key")),
        PrimitiveType::Decimal { .. } => Datum::decimal_from_str(json_str(value)?).map_err(ext("invalid decimal key")),
        PrimitiveType::Binary | PrimitiveType::Fixed(_) => {
            let s = json_str(value)?;
            Ok(Datum::binary(s.as_bytes().to_vec()))
        }
    }
}

fn reject_nested(ty: &Type) -> Result<()> {
    match ty {
        Type::Primitive(_) => Ok(()),
        Type::Struct(_) | Type::List(_) | Type::Map(_) | Type::Variant(_) => Err(invalid("nested values are not supported")),
    }
}

fn json_str(value: &Value) -> Result<&str> {
    value.as_str().ok_or_else(|| invalid("expected a string key"))
}

fn json_i64(value: &Value) -> Result<i64> {
    if let Some(n) = value.as_i64() {
        return Ok(n);
    }
    if let Some(s) = value.as_str() {
        return s.parse::<i64>().map_err(|_| invalid("invalid integer key"));
    }
    Err(invalid("invalid integer key"))
}

fn json_f64(value: &Value) -> Result<f64> {
    value.as_f64().ok_or_else(|| invalid("invalid number key"))
}
