//! Concatenate delete-free Parquet files by copying compressed column chunks.
//!
//! `parquet` 58.4 copies a column with [`SerializedRowGroupWriter::append_column`] and
//! remaps the offset index. There is no `splice_column`. Bloom filters are not in the
//! column bytes; copying them waits on a measured need.
//!
//! A group that has a delete, mixed schema ids, mixed codecs, or a file without an
//! offset index returns [`None`] so the caller keeps the decode path.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use iceberg::Result;
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, NestedField, PartitionKey, PrimitiveType, Schema, Struct, Type};
use iceberg::table::Table;
use iceberg::writer::file_writer::location_generator::{DefaultLocationGenerator, LocationGenerator};
use parquet::column::writer::ColumnCloseResult;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::properties::WriterProperties;
use parquet::file::statistics::Statistics;
use parquet::file::writer::SerializedFileWriter;

use crate::error::{ext, unexpected};

pub(crate) struct SplicedFile {
    pub file: DataFile,
    pub spec_id: i32,
    /// Absolute source path to the row offset of that file in `file`.
    pub offsets: HashMap<String, i64>,
    pub rows: u64,
}

/// `Ok(None)` when the group must stay on the decode path.
pub(crate) async fn try_pack(table: &Table, tasks: &[FileScanTask]) -> Result<Option<SplicedFile>> {
    if tasks.len() < 2 || tasks.iter().any(|t| !t.deletes().is_empty()) {
        return Ok(None);
    }
    let schema_id = tasks[0].schema().schema_id();
    if tasks
        .iter()
        .any(|t| t.schema().schema_id() != schema_id || t.data_file_format() != DataFileFormat::Parquet)
    {
        return Ok(None);
    }
    if tasks.iter().any(|t| t.record_count().is_none()) {
        return Ok(None);
    }

    let mut loaded = Vec::with_capacity(tasks.len());
    for task in tasks {
        let Some(bytes) = read_file(table, task).await? else {
            return Ok(None);
        };
        loaded.push((task, bytes));
    }
    let mut metas = Vec::with_capacity(loaded.len());
    for (_, bytes) in &loaded {
        // A file with no offset index is the layout-rewrite case, not a failed pack.
        let Ok(meta) = ParquetMetaDataReader::new()
            .with_offset_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(bytes)
        else {
            return Ok(None);
        };
        metas.push(meta);
    }
    // Required policy errors when a column has no offset index. A parse error is a
    // broken footer, not a reason to pretend the file was never a splice candidate.
    if !same_layout(&metas) {
        return Ok(None);
    }

    let schema = metas[0].file_metadata().schema_descr_ptr();
    let props = Arc::new(WriterProperties::builder().build());
    let mut buf = Vec::new();
    {
        let mut writer = SerializedFileWriter::new(&mut buf, schema.root_schema_ptr(), props).map_err(ext("open spliced parquet"))?;
        for (meta, (_, bytes)) in metas.iter().zip(&loaded) {
            for (rg_i, rg) in meta.row_groups().iter().enumerate() {
                let mut out = writer.next_row_group().map_err(ext("open spliced row group"))?;
                let offsets = meta.offset_index().ok_or_else(|| unexpected("offset index missing after a required read"))?;
                let pages = offsets.get(rg_i).ok_or_else(|| unexpected("offset index missing a row group"))?;
                for (col_i, chunk) in rg.columns().iter().enumerate() {
                    let page = pages.get(col_i).cloned().ok_or_else(|| unexpected("offset index missing a column"))?;
                    let close = ColumnCloseResult {
                        bytes_written: chunk.compressed_size() as u64,
                        rows_written: rg.num_rows() as u64,
                        metadata: chunk.clone(),
                        bloom_filter: None,
                        column_index: None,
                        offset_index: Some(page),
                    };
                    out.append_column(bytes, close).map_err(ext("append parquet column"))?;
                }
                out.close().map_err(ext("close spliced row group"))?;
            }
        }
        writer.close().map_err(ext("close spliced parquet"))?;
    }

    let bytes = Bytes::from(buf);
    let written = ParquetMetaDataReader::new()
        .with_offset_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&bytes)
        .map_err(ext("spliced file has no offset index"))?;

    let spec_id = tasks[0]
        .partition_spec()
        .map(|spec| spec.spec_id())
        .unwrap_or_else(|| table.metadata().default_partition_spec_id());
    let partition = tasks[0].partition().cloned().unwrap_or_else(Struct::empty);
    let path = output_path(table, &tasks[0], &partition)?;
    let mut out = table.file_io().new_output(&path)?.writer().await?;
    let size = bytes.len() as u64;
    out.write(bytes).await?;
    let stored = out.close().await?.size;
    let file = data_file(table.metadata().current_schema(), &written, path, stored.max(size), partition)?;

    let mut offsets = HashMap::new();
    let mut cursor = 0i64;
    for task in tasks {
        let rows = i64::try_from(task.record_count().unwrap_or(0)).map_err(|_| unexpected("row offset overflow"))?;
        offsets.insert(task.data_file_path().to_string(), cursor);
        cursor = cursor.checked_add(rows).ok_or_else(|| unexpected("row offset overflow"))?;
    }
    Ok(Some(SplicedFile {
        file,
        spec_id,
        offsets,
        rows: cursor as u64,
    }))
}

async fn read_file(table: &Table, task: &FileScanTask) -> Result<Option<Bytes>> {
    if task.start() != 0 || task.length() != task.file_size_in_bytes() {
        return Ok(None);
    }
    let reader = table.file_io().new_input(task.data_file_path())?.reader().await?;
    let bytes = reader.read(0..task.file_size_in_bytes()).await.map_err(ext("read data file"))?;
    Ok(Some(bytes))
}

/// Same column descriptors and one compression codec. A mismatch is the decode path.
fn same_layout(metas: &[ParquetMetaData]) -> bool {
    let Some(first) = metas.first() else {
        return false;
    };
    let template: Vec<_> = first
        .row_groups()
        .first()
        .map(|rg| rg.columns().iter().map(|c| c.column_descr_ptr()).collect())
        .unwrap_or_default();
    if template.is_empty() {
        return false;
    }
    let codec = first.row_groups()[0].columns()[0].compression();
    for meta in metas {
        for rg in meta.row_groups() {
            if rg.columns().len() != template.len() {
                return false;
            }
            for (chunk, desc) in rg.columns().iter().zip(&template) {
                if chunk.column_descr_ptr() != *desc || chunk.compression() != codec {
                    return false;
                }
            }
        }
    }
    true
}

fn output_path(table: &Table, task: &FileScanTask, partition: &Struct) -> Result<String> {
    let locgen = DefaultLocationGenerator::new(table.metadata())?;
    let name = format!("{}-00000.parquet", uuid::Uuid::new_v4());
    let spec = task.partition_spec().map(|s| s.as_ref().clone());
    let key = spec.map(|spec| PartitionKey::new(spec, table.metadata().current_schema().clone(), partition.clone()));
    Ok(locgen.generate_location(key.as_ref(), &name))
}

fn data_file(schema: &Schema, meta: &ParquetMetaData, path: String, size: u64, partition: Struct) -> Result<DataFile> {
    let ids = parquet_path_ids(schema);
    let mut column_sizes: HashMap<i32, u64> = HashMap::new();
    let mut value_counts: HashMap<i32, u64> = HashMap::new();
    let mut null_counts: HashMap<i32, u64> = HashMap::new();
    let mut nulls_open: HashMap<i32, bool> = HashMap::new();
    let mut lower: HashMap<i32, Datum> = HashMap::new();
    let mut upper: HashMap<i32, Datum> = HashMap::new();
    let mut lower_open: HashMap<i32, bool> = HashMap::new();
    let mut upper_open: HashMap<i32, bool> = HashMap::new();

    for rg in meta.row_groups() {
        for chunk in rg.columns() {
            let Some(&field_id) = ids.get(&chunk.column_descr().path().string()) else {
                continue;
            };
            *column_sizes.entry(field_id).or_insert(0) += chunk.compressed_size() as u64;
            *value_counts.entry(field_id).or_insert(0) += chunk.num_values() as u64;
            let Some(stats) = chunk.statistics() else {
                nulls_open.insert(field_id, true);
                lower_open.insert(field_id, true);
                upper_open.insert(field_id, true);
                continue;
            };
            match stats.null_count_opt() {
                Some(n) => *null_counts.entry(field_id).or_insert(0) += n,
                None => {
                    nulls_open.insert(field_id, true);
                }
            }
            merge_bound(schema, field_id, stats, &mut lower, &mut lower_open, true);
            merge_bound(schema, field_id, stats, &mut upper, &mut upper_open, false);
        }
    }
    null_counts.retain(|id, _| !nulls_open.get(id).copied().unwrap_or(false));
    lower.retain(|id, _| !lower_open.get(id).copied().unwrap_or(false));
    upper.retain(|id, _| !upper_open.get(id).copied().unwrap_or(false));

    let splits: Vec<i64> = meta.row_groups().iter().filter_map(|rg| rg.file_offset()).collect();
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path)
        .file_format(DataFileFormat::Parquet)
        .partition(partition)
        .record_count(meta.file_metadata().num_rows() as u64)
        .file_size_in_bytes(size)
        .column_sizes(column_sizes)
        .value_counts(value_counts)
        .null_value_counts(null_counts)
        .lower_bounds(lower)
        .upper_bounds(upper)
        .split_offsets(Some(splits))
        .build()
        .map_err(ext("build spliced data file"))
}

/// One missing or inexact statistic clears the bound. Publishing the other files' min
/// would prune rows from the file that had no bound.
fn merge_bound(schema: &Schema, field_id: i32, stats: &Statistics, bounds: &mut HashMap<i32, Datum>, open: &mut HashMap<i32, bool>, minimum: bool) {
    if open.get(&field_id).copied().unwrap_or(false) {
        return;
    }
    let exact = if minimum { stats.min_is_exact() } else { stats.max_is_exact() };
    let Some(ty) = schema.field_by_id(field_id).and_then(|f| match f.field_type.as_ref() {
        Type::Primitive(ty) => Some(ty),
        _ => None,
    }) else {
        open.insert(field_id, true);
        return;
    };
    let next = if exact {
        if minimum { stat_min(ty, stats) } else { stat_max(ty, stats) }
    } else {
        None
    };
    let Some(next) = next else {
        open.insert(field_id, true);
        bounds.remove(&field_id);
        return;
    };
    match bounds.get(&field_id) {
        None => {
            bounds.insert(field_id, next);
        }
        Some(have) => match if minimum { next.partial_cmp(have) } else { have.partial_cmp(&next) } {
            Some(std::cmp::Ordering::Less) => {
                bounds.insert(field_id, next);
            }
            Some(_) => {}
            None => {
                open.insert(field_id, true);
                bounds.remove(&field_id);
            }
        },
    }
}

fn stat_min(ty: &PrimitiveType, stats: &Statistics) -> Option<Datum> {
    match (ty, stats) {
        (PrimitiveType::Boolean, Statistics::Boolean(s)) => s.min_opt().map(|v| Datum::bool(*v)),
        (PrimitiveType::Int, Statistics::Int32(s)) => s.min_opt().map(|v| Datum::int(*v)),
        (PrimitiveType::Date, Statistics::Int32(s)) => s.min_opt().map(|v| Datum::date(*v)),
        (PrimitiveType::Long, Statistics::Int64(s)) => s.min_opt().map(|v| Datum::long(*v)),
        (PrimitiveType::Timestamp, Statistics::Int64(s)) => s.min_opt().map(|v| Datum::timestamp_micros(*v)),
        (PrimitiveType::Timestamptz, Statistics::Int64(s)) => s.min_opt().map(|v| Datum::timestamptz_micros(*v)),
        (PrimitiveType::Float, Statistics::Float(s)) => s.min_opt().map(|v| Datum::float(*v)),
        (PrimitiveType::Double, Statistics::Double(s)) => s.min_opt().map(|v| Datum::double(*v)),
        (PrimitiveType::String, Statistics::ByteArray(s)) => s.min_opt().and_then(|v| v.as_utf8().ok()).map(Datum::string),
        (PrimitiveType::Binary, Statistics::ByteArray(s)) => s.min_bytes_opt().map(|b| Datum::binary(b.to_vec())),
        _ => None,
    }
}

fn stat_max(ty: &PrimitiveType, stats: &Statistics) -> Option<Datum> {
    match (ty, stats) {
        (PrimitiveType::Boolean, Statistics::Boolean(s)) => s.max_opt().map(|v| Datum::bool(*v)),
        (PrimitiveType::Int, Statistics::Int32(s)) => s.max_opt().map(|v| Datum::int(*v)),
        (PrimitiveType::Date, Statistics::Int32(s)) => s.max_opt().map(|v| Datum::date(*v)),
        (PrimitiveType::Long, Statistics::Int64(s)) => s.max_opt().map(|v| Datum::long(*v)),
        (PrimitiveType::Timestamp, Statistics::Int64(s)) => s.max_opt().map(|v| Datum::timestamp_micros(*v)),
        (PrimitiveType::Timestamptz, Statistics::Int64(s)) => s.max_opt().map(|v| Datum::timestamptz_micros(*v)),
        (PrimitiveType::Float, Statistics::Float(s)) => s.max_opt().map(|v| Datum::float(*v)),
        (PrimitiveType::Double, Statistics::Double(s)) => s.max_opt().map(|v| Datum::double(*v)),
        (PrimitiveType::String, Statistics::ByteArray(s)) => s.max_opt().and_then(|v| v.as_utf8().ok()).map(Datum::string),
        (PrimitiveType::Binary, Statistics::ByteArray(s)) => s.max_bytes_opt().map(|b| Datum::binary(b.to_vec())),
        _ => None,
    }
}

fn parquet_path_ids(schema: &Schema) -> HashMap<String, i32> {
    let mut out = HashMap::new();
    walk(schema.as_struct().fields(), String::new(), &mut out);
    out
}

fn walk(fields: &[Arc<NestedField>], prefix: String, out: &mut HashMap<String, i32>) {
    for field in fields {
        let path = if prefix.is_empty() {
            field.name.clone()
        } else {
            format!("{prefix}.{}", field.name)
        };
        match field.field_type.as_ref() {
            Type::Primitive(_) => {
                out.insert(path, field.id);
            }
            Type::Struct(inner) => walk(inner.fields(), path, out),
            Type::List(_) | Type::Map(_) | Type::Variant(_) => {}
        }
    }
}
