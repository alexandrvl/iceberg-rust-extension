//! Build one sidecar from a Parquet data file.

use arrow_array::{
    Array, BinaryArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, RecordBatch,
    StringArray, TimestampMicrosecondArray,
};
use futures::TryStreamExt;
use iceberg::Result;
use iceberg::arrow::ArrowFileReader;
use iceberg::io::FileMetadata;
use iceberg::spec::{PrimitiveType, Type};
use iceberg::table::Table;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use parquet::file::metadata::PageIndexPolicy;
use std::collections::BTreeMap;

use super::codec::{IndexBlock, IndexColumn, IndexData, Sidecar, Xray, XrayColumn, XrayPage, encode};
use super::config::SidecarConfig;
use super::probe::{ColumnStats, bloom_insert, empty_bloom, empty_hll, hll_insert, ordered_i32, ordered_i64, ordered_i128, type_tag};
use super::sidecar_path;
use crate::arrow_util::field_id;
use crate::error::{ext, unexpected};
use crate::schema::check_indexable;

pub(crate) async fn write_sidecar(table: &Table, path: &str, file_size: u64, row_count: u64, cfg: &SidecarConfig) -> Result<()> {
    let sidecar = build_sidecar(table, path, file_size, row_count, cfg).await?;
    let bytes = encode(&sidecar)?;
    table
        .file_io()
        .new_output(sidecar_path(path))?
        .write(bytes.into())
        .await
        .map_err(ext("write sidecar"))?;
    Ok(())
}

async fn build_sidecar(table: &Table, path: &str, file_size: u64, row_count: u64, cfg: &SidecarConfig) -> Result<Sidecar> {
    let input = table.file_io().new_input(path)?;
    let mut reader = ArrowFileReader::new(FileMetadata { size: file_size }, input.reader().await?);
    let options = ArrowReaderOptions::new()
        .with_column_index_policy(PageIndexPolicy::Optional)
        .with_offset_index_policy(PageIndexPolicy::Optional);
    let meta = ArrowReaderMetadata::load_async(&mut reader, options)
        .await
        .map_err(ext("open parquet for sidecar"))?;
    let schema = table.metadata().current_schema();
    let mut index_cols = Vec::new();
    let mut xray_cols = Vec::new();
    let mut stats_cols = Vec::new();

    if cfg.xray {
        xray_cols = build_xray(meta.metadata(), meta.schema())?;
    }

    if cfg.index_data || cfg.statistics {
        let scanned = scan_columns(table, path, file_size, meta.clone()).await?;
        let rows = if row_count == 0 { scanned.row_count } else { row_count };
        if cfg.index_data {
            index_cols = build_index(&scanned, schema, cfg.block_bytes, meta.metadata())?;
        }
        if cfg.statistics {
            stats_cols = build_stats(&scanned, schema)?;
        }
        return Ok(Sidecar {
            flags: 0,
            file_size,
            row_count: rows,
            file_id: file_id_of(path),
            block_bytes: cfg.block_bytes,
            index: cfg.index_data.then_some(IndexData { columns: index_cols }),
            xray: cfg.xray.then_some(Xray { columns: xray_cols }),
            stats: cfg.statistics.then_some(stats_cols),
        });
    }

    Ok(Sidecar {
        flags: 0,
        file_size,
        row_count,
        file_id: file_id_of(path),
        block_bytes: cfg.block_bytes,
        index: None,
        xray: cfg.xray.then_some(Xray { columns: xray_cols }),
        stats: None,
    })
}

pub(crate) fn file_id_of(path: &str) -> u64 {
    u64::from(crc32fast::hash(path.as_bytes()))
}

fn build_xray(meta: &parquet::file::metadata::ParquetMetaData, arrow: &arrow_schema::SchemaRef) -> Result<Vec<XrayColumn>> {
    let mut columns = Vec::new();
    for (root, field) in arrow.fields().iter().enumerate() {
        let Some(fid) = field_id(field) else { continue };
        let mut pages = Vec::new();
        let mut row_base = 0i64;
        for (rg_i, rg) in meta.row_groups().iter().enumerate() {
            let col = rg.column(root);
            if let Some(offset_index) = meta.offset_index()
                && let Some(index) = offset_index.get(rg_i).and_then(|cols| cols.get(root))
            {
                let locations = index.page_locations();
                for (i, loc) in locations.iter().enumerate() {
                    let next = locations.get(i + 1).map(|n| n.first_row_index).unwrap_or(rg.num_rows());
                    let row_count = i32::try_from((next - loc.first_row_index).max(0)).unwrap_or(i32::MAX);
                    pages.push(XrayPage {
                        first_row: row_base + loc.first_row_index,
                        row_count,
                        offset: loc.offset,
                        compressed_size: loc.compressed_page_size,
                    });
                }
                row_base += rg.num_rows();
                continue;
            }
            let offset = col.data_page_offset();
            let size = i32::try_from(col.compressed_size()).unwrap_or(i32::MAX);
            pages.push(XrayPage {
                first_row: row_base,
                row_count: i32::try_from(rg.num_rows()).unwrap_or(i32::MAX),
                offset,
                compressed_size: size,
            });
            row_base += rg.num_rows();
        }
        columns.push(XrayColumn {
            field_id: fid,
            name: field.name().clone(),
            pages,
        });
    }
    Ok(columns)
}

struct Scanned {
    row_count: u64,
    columns: Vec<ScannedColumn>,
}

struct ScannedColumn {
    field_id: i32,
    name: String,
    ty: Type,
    values: Vec<Option<Vec<u8>>>,
}

async fn scan_columns(table: &Table, path: &str, file_size: u64, meta: ArrowReaderMetadata) -> Result<Scanned> {
    let input = table.file_io().new_input(path)?;
    let reader = ArrowFileReader::new(FileMetadata { size: file_size }, input.reader().await?);
    let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, meta);
    let schema = builder.schema().clone();
    let mask = ProjectionMask::all();
    let stream = builder.with_projection(mask).build().map_err(ext("scan parquet for sidecar"))?;
    let batches: Vec<RecordBatch> = stream.try_collect().await.map_err(ext("read parquet for sidecar"))?;
    let mut columns: Vec<ScannedColumn> = schema
        .fields()
        .iter()
        .filter_map(|f| {
            let fid = field_id(f)?;
            let iceberg_field = table.metadata().current_schema().field_by_id(fid)?;
            Some(ScannedColumn {
                field_id: fid,
                name: iceberg_field.name.clone(),
                ty: iceberg_field.field_type.as_ref().clone(),
                values: Vec::new(),
            })
        })
        .collect();
    let mut row_count = 0u64;
    for batch in batches {
        row_count += batch.num_rows() as u64;
        for col in &mut columns {
            let Some(array) = batch.column_by_name(&col.name) else {
                return Err(unexpected(format!("sidecar scan missing column {}", col.name)));
            };
            append_encoded(array.as_ref(), &col.ty, &mut col.values)?;
        }
    }
    Ok(Scanned { row_count, columns })
}

fn append_encoded(array: &dyn Array, ty: &Type, out: &mut Vec<Option<Vec<u8>>>) -> Result<()> {
    for i in 0..array.len() {
        if array.is_null(i) {
            out.push(None);
            continue;
        }
        out.push(encode_array_value(array, ty, i));
    }
    Ok(())
}

fn encode_array_value(array: &dyn Array, ty: &Type, i: usize) -> Option<Vec<u8>> {
    let Type::Primitive(prim) = ty else { return None };
    match prim {
        PrimitiveType::Int => array.as_any().downcast_ref::<Int32Array>().map(|a| ordered_i32(a.value(i))),
        PrimitiveType::Date => array.as_any().downcast_ref::<Date32Array>().map(|a| ordered_i32(a.value(i))),
        PrimitiveType::Long => array.as_any().downcast_ref::<Int64Array>().map(|a| ordered_i64(a.value(i))),
        PrimitiveType::Timestamp | PrimitiveType::Timestamptz => array
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .map(|a| ordered_i64(a.value(i)))
            .or_else(|| array.as_any().downcast_ref::<Int64Array>().map(|a| ordered_i64(a.value(i)))),
        PrimitiveType::String => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| a.value(i).as_bytes().to_vec())
            .or_else(|| array.as_any().downcast_ref::<LargeStringArray>().map(|a| a.value(i).as_bytes().to_vec())),
        PrimitiveType::Binary => array
            .as_any()
            .downcast_ref::<BinaryArray>()
            .map(|a| a.value(i).to_vec())
            .or_else(|| array.as_any().downcast_ref::<LargeBinaryArray>().map(|a| a.value(i).to_vec())),
        PrimitiveType::Uuid | PrimitiveType::Fixed(_) => array.as_any().downcast_ref::<FixedSizeBinaryArray>().map(|a| a.value(i).to_vec()),
        PrimitiveType::Decimal { .. } => array.as_any().downcast_ref::<Decimal128Array>().map(|a| ordered_i128(a.value(i))),
        _ => None,
    }
}

fn build_index(
    scanned: &Scanned,
    schema: &iceberg::spec::Schema,
    block_bytes: u32,
    meta: &parquet::file::metadata::ParquetMetaData,
) -> Result<Vec<IndexColumn>> {
    let mut columns = Vec::new();
    for col in &scanned.columns {
        if check_indexable(&col.ty).is_err() {
            continue;
        }
        let blocks = blocks_for_column(col, block_bytes, meta, schema)?;
        let mut postings: BTreeMap<Vec<u8>, Vec<i64>> = BTreeMap::new();
        for (row, value) in col.values.iter().enumerate() {
            if let Some(encoded) = value {
                postings.entry(encoded.clone()).or_default().push(row as i64);
            }
        }
        columns.push(IndexColumn {
            field_id: col.field_id,
            name: col.name.clone(),
            type_tag: type_tag(&col.ty),
            blocks,
            postings,
        });
    }
    Ok(columns)
}

fn blocks_for_column(
    col: &ScannedColumn,
    block_bytes: u32,
    meta: &parquet::file::metadata::ParquetMetaData,
    schema: &iceberg::spec::Schema,
) -> Result<Vec<IndexBlock>> {
    let _ = schema;
    let target = block_bytes.max(1) as usize;
    let mut ranges: Vec<(i64, i64, usize)> = Vec::new();
    if let Some(offset_index) = meta.offset_index() {
        let mut row_base = 0i64;
        let root = meta.file_metadata().schema_descr().columns().iter().position(|c| c.name() == col.name);
        if let Some(root) = root {
            let mut acc_start = 0i64;
            let mut acc_bytes = 0usize;
            let mut acc_end = -1i64;
            for (rg_i, rg) in meta.row_groups().iter().enumerate() {
                if let Some(index) = offset_index.get(rg_i).and_then(|cols| cols.get(root)) {
                    let locations = index.page_locations();
                    for (i, loc) in locations.iter().enumerate() {
                        let next = locations.get(i + 1).map(|n| n.first_row_index).unwrap_or(rg.num_rows());
                        let first = row_base + loc.first_row_index;
                        let last = row_base + next - 1;
                        if acc_end < acc_start {
                            acc_start = first;
                        }
                        acc_end = last;
                        acc_bytes += loc.compressed_page_size.max(0) as usize;
                        if acc_bytes >= target {
                            ranges.push((acc_start, acc_end, acc_bytes));
                            acc_bytes = 0;
                            acc_start = last + 1;
                            acc_end = last;
                        }
                    }
                }
                row_base += rg.num_rows();
            }
            if acc_end >= acc_start && acc_start < col.values.len() as i64 {
                ranges.push((acc_start, acc_end.min(col.values.len() as i64 - 1), acc_bytes));
            }
        }
    }
    if ranges.is_empty() {
        let mut start = 0i64;
        let mut bytes = 0usize;
        for (row, value) in col.values.iter().enumerate() {
            bytes += value.as_ref().map(|v| v.len()).unwrap_or(1) + 8;
            if bytes >= target {
                ranges.push((start, row as i64, bytes));
                start = row as i64 + 1;
                bytes = 0;
            }
        }
        if start < col.values.len() as i64 {
            ranges.push((start, col.values.len() as i64 - 1, bytes));
        }
    }
    let mut blocks = Vec::new();
    for (first, last, _) in ranges {
        if first > last || first < 0 {
            continue;
        }
        let mut bloom = empty_bloom();
        let mut min: Option<Vec<u8>> = None;
        let mut max: Option<Vec<u8>> = None;
        for row in first..=last {
            let Some(Some(encoded)) = col.values.get(row as usize) else { continue };
            bloom_insert(&mut bloom, encoded);
            min = Some(match min {
                Some(cur) if cur.as_slice() <= encoded.as_slice() => cur,
                _ => encoded.clone(),
            });
            max = Some(match max {
                Some(cur) if cur.as_slice() >= encoded.as_slice() => cur,
                _ => encoded.clone(),
            });
        }
        blocks.push(IndexBlock {
            first_row: first,
            last_row: last,
            min,
            max,
            bloom,
        });
    }
    Ok(blocks)
}

fn build_stats(scanned: &Scanned, _schema: &iceberg::spec::Schema) -> Result<Vec<ColumnStats>> {
    let mut out = Vec::new();
    for col in &scanned.columns {
        if type_tag(&col.ty) == 0 {
            continue;
        }
        let mut stats = ColumnStats {
            field_id: col.field_id,
            name: col.name.clone(),
            type_tag: type_tag(&col.ty),
            null_count: 0,
            value_count: 0,
            min: None,
            max: None,
            hll: empty_hll(),
        };
        for value in &col.values {
            match value {
                None => stats.null_count += 1,
                Some(encoded) => {
                    stats.value_count += 1;
                    hll_insert(&mut stats.hll, encoded);
                    stats.min = Some(match stats.min {
                        Some(cur) if cur.as_slice() <= encoded.as_slice() => cur,
                        _ => encoded.clone(),
                    });
                    stats.max = Some(match stats.max {
                        Some(cur) if cur.as_slice() >= encoded.as_slice() => cur,
                        _ => encoded.clone(),
                    });
                }
            }
        }
        out.push(stats);
    }
    Ok(out)
}
