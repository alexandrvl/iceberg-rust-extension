//! Reads individual rows of a Parquet data file by position.
//!
//! Uses `with_row_groups` + `with_row_selection` with the page index enabled, so only the
//! pages containing the requested rows are fetched. Note the parquet-rs semantics: the row
//! selection is relative to the *selected* row groups only.

use std::collections::BTreeSet;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef as ArrowSchemaRef;
use futures::TryStreamExt;
use iceberg::Result;
use iceberg::arrow::ArrowFileReader;
use iceberg::io::{FileIO, FileMetadata};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, RowSelection, RowSelector};
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use parquet::file::metadata::PageIndexPolicy;

use crate::arrow_util::{conform, field_id};
use crate::error::ext;

/// Outcome of a point read.
pub enum PointRead {
    /// Rows in ascending position order, conformed to the target schema.
    Rows(Vec<RecordBatch>),
    /// The file cannot be point-read (missing field ids / projected columns, schema
    /// evolution); the caller must fall back to a regular scan of this file.
    Unsupported,
}

/// Read `positions` (file-relative, sorted, de-duplicated) of `path`, projecting the columns
/// of `target` (matched by Iceberg field id).
pub async fn read_positions(file_io: &FileIO, path: &str, file_size: u64, positions: &BTreeSet<i64>, target: &ArrowSchemaRef) -> Result<PointRead> {
    if positions.is_empty() {
        return Ok(PointRead::Rows(vec![]));
    }
    let input = file_io.new_input(path)?;
    let reader = ArrowFileReader::new(FileMetadata { size: file_size }, input.reader().await?);
    let builder = ParquetRecordBatchStreamBuilder::new_with_options(reader, ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional))
        .await
        .map_err(ext("open parquet data file"))?;

    // Projection by field id over top-level columns.
    let file_schema = builder.schema().clone();
    let mut roots = Vec::with_capacity(target.fields().len());
    for tf in target.fields() {
        let Some(tid) = field_id(tf) else { return Ok(PointRead::Unsupported) };
        match file_schema.fields().iter().position(|f| field_id(f) == Some(tid)) {
            Some(i) => roots.push(i),
            None => return Ok(PointRead::Unsupported),
        }
    }
    roots.sort_unstable();
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots);

    // Map file positions to (row group, offset), build a selection over selected groups.
    let rg_rows: Vec<i64> = builder.metadata().row_groups().iter().map(|rg| rg.num_rows()).collect();
    let mut row_groups = Vec::new();
    let mut selectors = Vec::new();
    let mut it = positions.iter().peekable();
    let mut rg_start = 0i64;
    for (rg, &n) in rg_rows.iter().enumerate() {
        let rg_end = rg_start + n;
        let mut cursor = rg_start;
        let mut any = false;
        while let Some(&&p) = it.peek() {
            if p >= rg_end {
                break;
            }
            it.next();
            if p < cursor {
                continue; // negative / duplicate (defensive)
            }
            if p > cursor {
                selectors.push(RowSelector::skip((p - cursor) as usize));
            }
            selectors.push(RowSelector::select(1));
            cursor = p + 1;
            any = true;
        }
        if any {
            if rg_end > cursor {
                selectors.push(RowSelector::skip((rg_end - cursor) as usize));
            }
            row_groups.push(rg);
        }
        rg_start = rg_end;
    }
    if row_groups.is_empty() {
        return Ok(PointRead::Rows(vec![])); // pointers beyond the file: stale entries
    }

    let stream = builder
        .with_projection(mask)
        .with_row_groups(row_groups)
        .with_row_selection(RowSelection::from(selectors))
        .build()
        .map_err(ext("build parquet point reader"))?;
    let batches: Vec<RecordBatch> = stream.try_collect().await.map_err(ext("read parquet rows"))?;
    let batches = batches.iter().map(|b| conform(b, target)).collect::<Result<Vec<_>>>()?;
    Ok(PointRead::Rows(batches))
}
