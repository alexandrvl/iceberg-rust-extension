//! Record batches to and from the rows the ring stores.
//!
//! Field ids identify stored values; the admitted schema supplies Arrow widths, scale and timezone.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int32Array, Int64Array, LargeBinaryArray,
    RecordBatch, RecordBatchOptions, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray, TimestampNanosecondArray,
};
use iceberg::Result;
use iceberg::arrow::{UTC_TIME_ZONE, arrow_primitive_to_literal, schema_to_arrow_schema};
use iceberg::spec::{Literal, PrimitiveLiteral, PrimitiveType, Schema, Type};

use super::resolve::{Key, Row, Scalar};
use crate::error::{ext, invalid};

pub(crate) fn batches_to_rows(schema: &Schema, batches: &[RecordBatch], primary_key: Option<&str>) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let fields = schema.as_struct().fields();
        let mut batch_rows: Vec<_> = (0..batch.num_rows())
            .map(|_| Row {
                key: None,
                fields: Vec::with_capacity(fields.len()),
            })
            .collect();
        for field in fields {
            let index = batch.schema().index_of(&field.name).map_err(ext("row column"))?;
            let ty = field.field_type.as_ref();
            let Type::Primitive(ty) = ty else {
                return Err(invalid("nested values are not accepted in a buffered write"));
            };
            // Iceberg maps widths above i32::MAX to LargeBinary, but its fixed literal reader only accepts FixedSizeBinary.
            let decode_type = match ty {
                PrimitiveType::Fixed(width) if i32::try_from(*width).is_err() => &Type::Primitive(PrimitiveType::Binary),
                _ => field.field_type.as_ref(),
            };
            let literals = arrow_primitive_to_literal(batch.column(index), decode_type)?;
            for (row, literal) in batch_rows.iter_mut().zip(literals) {
                let scalar = scalar_of(ty, literal)?;
                if primary_key == Some(field.name.as_str()) {
                    row.key = key_of(&scalar);
                }
                row.fields.push((field.id, scalar));
            }
        }
        rows.extend(batch_rows);
    }
    Ok(rows)
}

pub(crate) fn rows_to_batch(schema: &Schema, rows: &[Row]) -> Result<RecordBatch> {
    let arrow = Arc::new(schema_to_arrow_schema(schema)?);
    let mut columns = Vec::new();
    for field in schema.as_struct().fields() {
        let values = rows
            .iter()
            .map(|row| row.fields.iter().find(|(id, _)| *id == field.id).map_or(&Scalar::Null, |(_, value)| value));
        columns.push(column_array(field.field_type.as_ref(), values)?);
    }
    RecordBatch::try_new_with_options(arrow, columns, &RecordBatchOptions::new().with_row_count(Some(rows.len()))).map_err(ext("rebuild write batch"))
}

fn scalar_of(ty: &PrimitiveType, literal: Option<Literal>) -> Result<Scalar> {
    let Some(literal) = literal else {
        return Ok(Scalar::Null);
    };
    let Literal::Primitive(value) = literal else {
        return Err(invalid("nested values are not accepted in a buffered write"));
    };
    match (ty, value) {
        (PrimitiveType::Boolean, PrimitiveLiteral::Boolean(v)) => Ok(Scalar::Bool(v)),
        (PrimitiveType::Int, PrimitiveLiteral::Int(v)) => Ok(Scalar::Int(v)),
        (PrimitiveType::Date, PrimitiveLiteral::Int(v)) => Ok(Scalar::Date(v)),
        (PrimitiveType::Long, PrimitiveLiteral::Long(v)) => Ok(Scalar::Long(v)),
        (PrimitiveType::Time, PrimitiveLiteral::Long(v)) => Ok(Scalar::TimeMicros(v)),
        (PrimitiveType::Timestamp, PrimitiveLiteral::Long(v)) => Ok(Scalar::TimestampMicros(v)),
        (PrimitiveType::Timestamptz, PrimitiveLiteral::Long(v)) => Ok(Scalar::TimestamptzMicros(v)),
        (PrimitiveType::TimestampNs, PrimitiveLiteral::Long(v)) => Ok(Scalar::TimestampNanos(v)),
        (PrimitiveType::TimestamptzNs, PrimitiveLiteral::Long(v)) => Ok(Scalar::TimestamptzNanos(v)),
        (PrimitiveType::Float, PrimitiveLiteral::Float(v)) => Ok(Scalar::Float(v.0)),
        (PrimitiveType::Double, PrimitiveLiteral::Double(v)) => Ok(Scalar::Double(v.0)),
        (PrimitiveType::String, PrimitiveLiteral::String(v)) => Ok(Scalar::String(v)),
        (PrimitiveType::Binary, PrimitiveLiteral::Binary(v)) => Ok(Scalar::Binary(v)),
        (PrimitiveType::Fixed(width), PrimitiveLiteral::Binary(v)) if v.len() as u64 == *width => Ok(Scalar::Fixed(v)),
        (PrimitiveType::Uuid, PrimitiveLiteral::UInt128(v)) => Ok(Scalar::Uuid(v.to_be_bytes())),
        (PrimitiveType::Decimal { scale, .. }, PrimitiveLiteral::Int128(v)) => Ok(Scalar::Decimal { scale: *scale, unscaled: v }),
        _ => Err(invalid("unsupported value in a buffered write")),
    }
}

fn key_of(scalar: &Scalar) -> Option<Key> {
    match scalar {
        Scalar::Int(v) => Some(Key::Int(*v)),
        Scalar::Long(v) => Some(Key::Long(*v)),
        Scalar::String(v) => Some(Key::String(v.clone())),
        Scalar::Date(v) => Some(Key::Date(*v)),
        Scalar::Uuid(v) => Some(Key::Uuid(*v)),
        Scalar::Binary(v) => Some(Key::Binary(v.clone())),
        Scalar::Decimal { scale, unscaled } => Some(Key::Decimal {
            scale: *scale,
            unscaled: *unscaled,
        }),
        Scalar::TimestampMicros(v) => Some(Key::TimestampMicros(*v)),
        Scalar::TimestamptzMicros(v) => Some(Key::TimestamptzMicros(*v)),
        Scalar::Null
        | Scalar::Bool(_)
        | Scalar::Float(_)
        | Scalar::Double(_)
        | Scalar::TimeMicros(_)
        | Scalar::TimestampNanos(_)
        | Scalar::TimestamptzNanos(_)
        | Scalar::Fixed(_) => None,
    }
}

fn column_array<'a>(ty: &Type, values: impl Iterator<Item = &'a Scalar>) -> Result<ArrayRef> {
    let Type::Primitive(ty) = ty else {
        return Err(invalid("nested values are not accepted in a buffered write"));
    };
    macro_rules! typed {
        ($pattern:pat $(if $guard:expr)? => $value:expr) => {
            values.map(|scalar| match scalar {
                $pattern $(if $guard)? => Ok(Some($value)),
                Scalar::Null => Ok(None),
                _ => Err(invalid(format!("buffered value does not match {ty}"))),
            }).collect::<Result<Vec<_>>>()?
        };
    }
    Ok(match ty {
        PrimitiveType::Boolean => Arc::new(BooleanArray::from(typed!(Scalar::Bool(v) => *v))),
        PrimitiveType::Int => Arc::new(Int32Array::from(typed!(Scalar::Int(v) => *v))),
        PrimitiveType::Long => Arc::new(Int64Array::from(typed!(Scalar::Long(v) => *v))),
        PrimitiveType::Date => Arc::new(Date32Array::from(typed!(Scalar::Date(v) => *v))),
        PrimitiveType::Time => Arc::new(Time64MicrosecondArray::from(typed!(Scalar::TimeMicros(v) => *v))),
        PrimitiveType::Timestamp => Arc::new(TimestampMicrosecondArray::from(typed!(Scalar::TimestampMicros(v) => *v))),
        PrimitiveType::Timestamptz => Arc::new(TimestampMicrosecondArray::from(typed!(Scalar::TimestamptzMicros(v) => *v)).with_timezone(UTC_TIME_ZONE)),
        PrimitiveType::TimestampNs => Arc::new(TimestampNanosecondArray::from(typed!(Scalar::TimestampNanos(v) => *v))),
        PrimitiveType::TimestamptzNs => Arc::new(TimestampNanosecondArray::from(typed!(Scalar::TimestamptzNanos(v) => *v)).with_timezone(UTC_TIME_ZONE)),
        PrimitiveType::Float => Arc::new(Float32Array::from(typed!(Scalar::Float(v) => *v))),
        PrimitiveType::Double => Arc::new(Float64Array::from(typed!(Scalar::Double(v) => *v))),
        PrimitiveType::String => Arc::new(StringArray::from(typed!(Scalar::String(v) => v.as_str()))),
        PrimitiveType::Binary => Arc::new(LargeBinaryArray::from(typed!(Scalar::Binary(v) => v.as_slice()))),
        PrimitiveType::Uuid => fixed_array(16, typed!(Scalar::Uuid(v) => v.as_slice()))?,
        PrimitiveType::Fixed(width) => {
            let bytes = typed!(Scalar::Fixed(v) if v.len() as u64 == *width => v.as_slice());
            match i32::try_from(*width) {
                Ok(width) => fixed_array(width, bytes)?,
                Err(_) => Arc::new(LargeBinaryArray::from(bytes)),
            }
        }
        PrimitiveType::Decimal { precision, scale } => Arc::new(
            Decimal128Array::from(typed!(Scalar::Decimal { scale: s, unscaled } if s == scale => *unscaled))
                .with_precision_and_scale(
                    (*precision).try_into().map_err(ext("decimal precision"))?,
                    (*scale).try_into().map_err(ext("decimal scale"))?,
                )
                .map_err(ext("rebuild decimal column"))?,
        ),
    })
}

fn fixed_array(width: i32, bytes: Vec<Option<&[u8]>>) -> Result<ArrayRef> {
    Ok(Arc::new(
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(bytes.into_iter(), width).map_err(ext("rebuild fixed binary column"))?,
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::RecordBatch;
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};

    use super::{batches_to_rows, rows_to_batch};

    fn required(id: i32, name: &str, ty: PrimitiveType) -> Arc<NestedField> {
        Arc::new(NestedField::required(id, name, Type::Primitive(ty)))
    }

    #[test]
    fn meter_timestamps_round_trip_through_the_ring() {
        let schema = Schema::builder()
            .with_fields(vec![
                required(1, "interval_start", PrimitiveType::Timestamp),
                required(2, "received_at", PrimitiveType::Timestamptz),
                required(3, "day", PrimitiveType::Date),
                required(4, "value", PrimitiveType::Double),
                required(5, "active", PrimitiveType::Boolean),
                required(6, "name", PrimitiveType::String),
            ])
            .build()
            .unwrap();
        let arrow = Arc::new(iceberg::arrow::schema_to_arrow_schema(&schema).unwrap());
        let original = RecordBatch::try_new(
            Arc::clone(&arrow),
            vec![
                Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![1_764_000_000_000_000_i64])),
                Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![1_764_000_000_000_001_i64]).with_timezone(iceberg::arrow::UTC_TIME_ZONE)),
                Arc::new(arrow_array::Date32Array::from(vec![20_400_i32])),
                Arc::new(arrow_array::Float64Array::from(vec![1.25_f64])),
                Arc::new(arrow_array::BooleanArray::from(vec![true])),
                Arc::new(arrow_array::StringArray::from(vec!["meter"])),
            ],
        )
        .unwrap();
        let rows = batches_to_rows(&schema, std::slice::from_ref(&original), Some("name")).unwrap();
        let rebuilt = rows_to_batch(&schema, &rows).unwrap();
        assert_eq!(rebuilt.schema(), original.schema());
        assert_eq!(rebuilt.column(0).as_ref(), original.column(0).as_ref());
        assert_eq!(rebuilt.column(1).as_ref(), original.column(1).as_ref());
        assert_eq!(rebuilt.column(2).as_ref(), original.column(2).as_ref());
        assert_eq!(rebuilt.num_rows(), 1);
    }
}
