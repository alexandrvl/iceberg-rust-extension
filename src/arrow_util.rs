//! Small arrow helpers.

use std::sync::Arc;

use arrow_array::types::{Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, BooleanArray, LargeStringArray, RecordBatch, RunArray, StringArray};
use arrow_schema::{DataType, SchemaRef as ArrowSchemaRef};
use iceberg::Result;
use iceberg::arrow::arrow_primitive_to_literal;
use iceberg::spec::{Datum, Literal, Type};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::error::{ext, unexpected};

/// Materialize a string-like column (Utf8, LargeUtf8 or RunEndEncoded<_, Utf8>) as a plain
/// `StringArray`. Iceberg emits the `_file` metadata column run-end encoded.
pub fn to_string_array(col: &ArrayRef) -> Result<StringArray> {
    fn from_iter<'a>(it: impl Iterator<Item = Option<&'a str>>) -> StringArray {
        it.collect()
    }
    match col.data_type() {
        DataType::Utf8 => Ok(col.as_any().downcast_ref::<StringArray>().unwrap().clone()),
        DataType::LargeUtf8 => Ok(from_iter(col.as_any().downcast_ref::<LargeStringArray>().unwrap().iter())),
        DataType::RunEndEncoded(re, _) => {
            macro_rules! ree {
                ($t:ty) => {{
                    let run = col.as_any().downcast_ref::<RunArray<$t>>().unwrap();
                    let typed = run
                        .downcast::<StringArray>()
                        .ok_or_else(|| unexpected("run-end encoded column is not utf8"))?;
                    Ok(from_iter(typed.into_iter()))
                }};
            }
            match re.data_type() {
                DataType::Int16 => ree!(Int16Type),
                DataType::Int32 => ree!(Int32Type),
                DataType::Int64 => ree!(Int64Type),
                other => Err(unexpected(format!("unsupported run end type {other}"))),
            }
        }
        DataType::Dictionary(_, _) => {
            let utf8 = arrow_cast::cast(col, &DataType::Utf8).map_err(ext("cast dictionary string"))?;
            to_string_array(&utf8)
        }
        other => Err(unexpected(format!("expected string column, got {other}"))),
    }
}

/// Field id stored in arrow field metadata, if any.
pub fn field_id(field: &arrow_schema::Field) -> Option<i32> {
    field.metadata().get(PARQUET_FIELD_ID_META_KEY)?.parse().ok()
}

/// Reshape `batch` to `target`: pick columns by field id (falling back to name), cast types.
pub fn conform(batch: &RecordBatch, target: &ArrowSchemaRef) -> Result<RecordBatch> {
    let src = batch.schema();
    let cols = target
        .fields()
        .iter()
        .map(|tf| {
            let tid = field_id(tf);
            let idx = src
                .fields()
                .iter()
                .position(|sf| tid.is_some() && field_id(sf) == tid)
                .or_else(|| src.index_of(tf.name()).ok())
                .ok_or_else(|| unexpected(format!("column {} missing in batch", tf.name())))?;
            let col = batch.column(idx);
            if col.data_type() == tf.data_type() {
                Ok(col.clone())
            } else {
                arrow_cast::cast(col, tf.data_type()).map_err(ext("cast column"))
            }
        })
        .collect::<Result<Vec<ArrayRef>>>()?;
    RecordBatch::try_new_with_options(
        target.clone(),
        cols,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(ext("build batch"))
}

/// Pointer columns for one data file: `file_path` is a one-value dictionary, positions are a
/// contiguous `Int64` range, and `data_sequence_number` is one run. `n` must fit in `i32`.
pub(crate) fn repeated_pointer_columns(path: &str, pos0: i64, n: usize, seq: i64) -> Result<(ArrayRef, ArrayRef, ArrayRef)> {
    let n_i32 = i32::try_from(n).map_err(|_| unexpected(format!("index batch of {n} rows does not fit an int32 dictionary")))?;
    let keys = arrow_array::Int32Array::from(vec![0i32; n]);
    let values = Arc::new(StringArray::from(vec![path])) as ArrayRef;
    let files = arrow_array::DictionaryArray::<Int32Type>::try_new(keys, values).map_err(ext("dictionary file path"))?;
    let positions = arrow_array::Int64Array::from_iter_values(pos0..pos0 + n as i64);
    let ends = arrow_array::Int32Array::from(vec![n_i32]);
    let seqs = arrow_array::Int64Array::from(vec![seq]);
    let seq_run = RunArray::<Int32Type>::try_new(&ends, &seqs).map_err(ext("constant sequence"))?;
    Ok((Arc::new(files), Arc::new(positions), Arc::new(seq_run)))
}

/// Boolean mask of rows whose `key_col` value equals one of `keys`.
pub fn key_mask(batch: &RecordBatch, key_col: &str, key_type: &Type, keys: &[Datum]) -> Result<BooleanArray> {
    let idx = batch.schema().index_of(key_col).map_err(ext("key column"))?;
    let lits = arrow_primitive_to_literal(batch.column(idx), key_type)?;
    let wanted: Vec<Literal> = keys.iter().map(|d| Literal::Primitive(d.literal().clone())).collect();
    Ok(lits.iter().map(|l| Some(l.as_ref().is_some_and(|l| wanted.contains(l)))).collect())
}

/// Keep rows whose `key_col` value equals one of `keys` (exact re-check of index hits).
pub fn filter_by_keys(batch: &RecordBatch, key_col: &str, key_type: &Type, keys: &[Datum]) -> Result<RecordBatch> {
    let mask = key_mask(batch, key_col, key_type, keys)?;
    arrow_select::filter::filter_record_batch(batch, &mask).map_err(ext("filter batch"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pointer_columns_share_one_path_and_one_sequence_run() {
        let n = 200_000;
        let (files, pos, seq) = repeated_pointer_columns("s3://bucket/data.parquet", 0, n, 7).unwrap();
        let dict = files.as_any().downcast_ref::<arrow_array::DictionaryArray<Int32Type>>().unwrap();
        assert_eq!(dict.values().len(), 1);
        assert_eq!(dict.keys().len(), n);
        assert_eq!(pos.len(), n);
        let run = seq.as_any().downcast_ref::<RunArray<Int32Type>>().unwrap();
        assert_eq!(run.len(), n);
        assert_eq!(run.run_ends().values(), &[n as i32]);
        assert_eq!(run.values().len(), 1);
    }
}
