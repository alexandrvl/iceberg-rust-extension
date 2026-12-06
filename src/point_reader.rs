//! Reads individual rows of a Parquet data file by position.
//!
//! Uses `with_row_groups` + `with_row_selection` with the page index enabled, so only the
//! pages containing the requested rows are fetched. Note the parquet-rs semantics: the row
//! selection is relative to the *selected* row groups only. Each returned row carries its
//! parquet row number. Callers must delete that position: zipping rows to the requested
//! positions in request order deletes a neighbor when the reader order differs.
//!
//! `ArrowFileReader::new` already prefetches the footer with a 512 KiB hint and coalesces
//! ranges closer than 1 MiB, so the per-file cost is one footer read plus the page reads.
//! [`MetadataCache`] removes the footer read for files seen before.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::SchemaRef as ArrowSchemaRef;
use futures::TryStreamExt;
use iceberg::Result;
use iceberg::arrow::ArrowFileReader;
use iceberg::io::{FileIO, FileMetadata};
use iceberg::spec::{Datum, PrimitiveLiteral};
use parquet::arrow::ProjectionMask;
use parquet::arrow::RowNumber;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, RowSelection, RowSelector};
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use parquet::errors::ParquetError;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::statistics::Statistics;

use crate::arrow_util::{conform, field_id};
use crate::error::{ext, unexpected};

/// Outcome of a point read.
pub enum PointRead {
    /// Rows conformed to the target schema, and the file position of each row in that
    /// same order. The position is the parquet row number of the row that was decoded,
    /// not the requested position it was paired with.
    Rows(Vec<RecordBatch>, Vec<i64>),
    /// The file cannot be point-read (missing field ids / projected columns, schema
    /// evolution); the caller must fall back to a regular scan of this file.
    Unsupported,
    /// The positions touch so many pages that a filtered scan of the file is estimated to
    /// read fewer bytes. Nothing was read beyond the footer; the caller should scan the file.
    PreferScan,
}

/// Cache of parsed Parquet footers + page indexes keyed by file path. Data files are
/// immutable (a rewrite gets a new path), so entries never go stale. Bounded by the
/// in-memory size of the metadata; evicts oldest first.
pub struct MetadataCache {
    inner: Mutex<CacheInner>,
    max_bytes: usize,
    hits: AtomicU64,
    misses: AtomicU64,
}

#[derive(Default)]
struct CacheInner {
    map: HashMap<String, (ArrowReaderMetadata, usize)>,
    order: VecDeque<String>,
    bytes: usize,
}

impl Default for MetadataCache {
    fn default() -> Self {
        Self::with_capacity_bytes(Self::DEFAULT_BYTES)
    }
}

impl MetadataCache {
    /// Default budget: 64 MiB of parsed metadata.
    pub const DEFAULT_BYTES: usize = 64 << 20;

    pub fn with_capacity_bytes(max_bytes: usize) -> Self {
        Self {
            inner: Mutex::default(),
            max_bytes,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// Footers returned from the cache since it was created.
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// Footers loaded from storage since the cache was created.
    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    fn get(&self, path: &str) -> Option<ArrowReaderMetadata> {
        let found = self.inner.lock().unwrap().map.get(path).map(|(m, _)| m.clone());
        if found.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        found
    }

    fn insert(&self, path: &str, meta: ArrowReaderMetadata) {
        let size = meta.metadata().memory_size();
        if size > self.max_bytes {
            return;
        }
        let mut g = self.inner.lock().unwrap();
        if g.map.contains_key(path) {
            return;
        }
        while g.bytes + size > self.max_bytes {
            let Some(old) = g.order.pop_front() else { break };
            if let Some((_, s)) = g.map.remove(&old) {
                g.bytes -= s;
            }
        }
        g.bytes += size;
        g.order.push_back(path.to_string());
        g.map.insert(path.to_string(), (meta, size));
    }

    /// Number of cached files (for tests).
    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Options of [`read_positions_with`].
#[derive(Default, Clone, Copy)]
pub struct PointReadOptions<'a> {
    pub cache: Option<&'a MetadataCache>,
}

/// Inputs of the point-read vs scan estimate.
#[derive(Clone, Copy)]
pub struct ScanRouting<'a> {
    /// Field id of the lookup key column.
    pub key_field_id: i32,
    /// Lookup keys, for min/max pruning of the scan estimate.
    pub keys: &'a [Datum],
    /// Prefer the scan only when the point read exceeds it by more than this many bytes,
    /// so small files (where the choice hardly matters) keep the point read.
    pub margin_bytes: i64,
}

/// Read `positions` (file-relative, sorted, de-duplicated) of `path`, projecting the columns
/// of `target` (matched by Iceberg field id).
pub async fn read_positions(file_io: &FileIO, path: &str, file_size: u64, positions: &BTreeSet<i64>, target: &ArrowSchemaRef) -> Result<PointRead> {
    read_positions_with(file_io, path, file_size, positions, target, PointReadOptions::default()).await
}

/// [`read_positions`] with a metadata cache. Point-read vs scan routing is decided before
/// the read, with [`should_scan`].
pub async fn read_positions_with(
    file_io: &FileIO,
    path: &str,
    file_size: u64,
    positions: &BTreeSet<i64>,
    target: &ArrowSchemaRef,
    opts: PointReadOptions<'_>,
) -> Result<PointRead> {
    if positions.is_empty() {
        return Ok(PointRead::Rows(vec![], vec![]));
    }
    let (reader, meta) = open(file_io, path, file_size, opts.cache).await?;
    let meta = with_row_numbers(meta)?;
    let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, meta);
    // The row-number column is virtual, so it is not a parquet root. It is appended to every
    // batch once the metadata requests it; putting its arrow index into the mask panics.
    let Some(roots) = project(builder.schema(), target) else {
        return Ok(PointRead::Unsupported);
    };
    let sel = select(builder.metadata(), positions);
    if sel.row_groups.is_empty() {
        return Ok(PointRead::Rows(vec![], vec![])); // pointers beyond the file: stale entries
    }
    let SelectionPlan { row_groups, selectors, .. } = sel;
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
    let stream = builder
        .with_projection(mask)
        .with_row_groups(row_groups)
        .with_row_selection(RowSelection::from(selectors))
        .build()
        .map_err(ext("build parquet point reader"))?;
    let batches: Vec<RecordBatch> = stream.try_collect().await.map_err(ext("read parquet rows"))?;
    let mut file_positions = Vec::new();
    let mut data = Vec::with_capacity(batches.len());
    for batch in batches {
        let (batch, pos) = take_file_positions(&batch)?;
        file_positions.extend(pos);
        if batch.num_rows() == 0 {
            continue;
        }
        data.push(conform(&batch, target)?);
    }
    Ok(PointRead::Rows(data, file_positions))
}

const FILE_POS: &str = "_file_pos";

/// Metadata whose schema includes the parquet row-number column. The file footer and offset
/// index already loaded in `meta` are reused.
fn with_row_numbers(meta: ArrowReaderMetadata) -> Result<ArrowReaderMetadata> {
    let field = Arc::new(arrow_schema::Field::new(FILE_POS, arrow_schema::DataType::Int64, false).with_extension_type(RowNumber));
    let options = ArrowReaderOptions::new()
        .with_column_index_policy(PageIndexPolicy::Skip)
        .with_offset_index_policy(PageIndexPolicy::Optional)
        .with_virtual_columns(vec![field])
        .map_err(ext("row position column"))?;
    ArrowReaderMetadata::try_new(Arc::clone(meta.metadata()), options).map_err(ext("row position metadata"))
}

/// Split the parquet row number off `batch`. One position per row, in row order.
fn take_file_positions(batch: &RecordBatch) -> Result<(RecordBatch, Vec<i64>)> {
    let idx = batch.schema().index_of(FILE_POS).map_err(ext("row position column"))?;
    let col = batch.column(idx);
    let arr = col.as_any().downcast_ref::<Int64Array>().ok_or_else(|| unexpected("row position column"))?;
    if arr.null_count() > 0 {
        return Err(unexpected("row position column has nulls"));
    }
    let positions = arr.values().to_vec();
    let mut cols = batch.columns().to_vec();
    cols.remove(idx);
    let fields: Vec<arrow_schema::FieldRef> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != idx)
        .map(|(_, f)| f.clone())
        .collect();
    let data = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), cols).map_err(ext("drop row position"))?;
    Ok((data, positions))
}

/// Whether reading `positions` of `path` (projecting `target`) is estimated to cost more than
/// a filtered scan of the file. Uses only the (cached) footer, so callers can decide before
/// loading delete files. `false` when the file cannot be point-read (the read reports that).
pub async fn should_scan(
    file_io: &FileIO,
    path: &str,
    file_size: u64,
    positions: &BTreeSet<i64>,
    target: &ArrowSchemaRef,
    cache: Option<&MetadataCache>,
    route: ScanRouting<'_>,
) -> Result<bool> {
    if positions.is_empty() {
        return Ok(false);
    }
    let (_, meta) = open(file_io, path, file_size, cache).await?;
    if project(meta.schema(), target).is_none() {
        return Ok(false);
    }
    let Some(key_root) = meta.schema().fields().iter().position(|f| field_id(f) == Some(route.key_field_id)) else {
        return Ok(false);
    };
    let sel = select(meta.metadata(), positions);
    Ok(!sel.row_groups.is_empty() && prefer_scan(meta.metadata(), key_root, &sel, route))
}

/// Opens `path` and returns its reader metadata, from `cache` when present.
async fn open(file_io: &FileIO, path: &str, file_size: u64, cache: Option<&MetadataCache>) -> Result<(ArrowFileReader, ArrowReaderMetadata)> {
    let input = file_io.new_input(path)?;
    let mut reader = ArrowFileReader::new(FileMetadata { size: file_size }, input.reader().await?);
    if let Some(m) = cache.and_then(|c| c.get(path)) {
        return Ok((reader, m));
    }
    // Only the offset index (page locations) is used: row selection and the routing estimate
    // need no page min/max, and the column index of a string key column is often the larger
    // half of the page index on a cold read.
    let options = ArrowReaderOptions::new()
        .with_column_index_policy(PageIndexPolicy::Skip)
        .with_offset_index_policy(PageIndexPolicy::Optional);
    let m = ArrowReaderMetadata::load_async(&mut reader, options)
        .await
        .map_err(ext("open parquet data file"))?;
    if let Some(c) = cache {
        c.misses.fetch_add(1, Ordering::Relaxed);
        c.insert(path, m.clone());
    }
    Ok((reader, m))
}

/// Whether `path` has an offset index, from a tail read of the footer only.
///
/// Page indexes are not loaded: the column-chunk metadata records their offsets. A file
/// without those offsets cannot serve a point read smaller than its column chunks.
pub(crate) async fn file_has_offset_index(file_io: &FileIO, path: &str, file_size: u64) -> Result<bool> {
    if file_size < 12 {
        return Ok(false);
    }
    let reader = file_io.new_input(path)?.reader().await?;
    let mut want = file_size.min(64 * 1024);
    for _ in 0..4 {
        let bytes = reader.read(file_size - want..file_size).await?;
        let mut parser = ParquetMetaDataReader::new()
            .with_column_index_policy(PageIndexPolicy::Skip)
            .with_offset_index_policy(PageIndexPolicy::Skip);
        match parser.try_parse_sized(&bytes, file_size) {
            Ok(()) => {
                let meta = parser.finish().map_err(ext("parse parquet footer"))?;
                return Ok(meta.row_groups().iter().flat_map(|rg| rg.columns()).any(|c| c.offset_index_offset().is_some()));
            }
            Err(ParquetError::NeedMoreData(needed)) => {
                let needed = needed as u64;
                if needed <= want || needed > file_size {
                    return Err(unexpected_footer());
                }
                want = needed;
            }
            Err(e) => return Err(ext("parse parquet footer")(e)),
        }
    }
    Err(unexpected_footer())
}

fn unexpected_footer() -> iceberg::Error {
    crate::error::unexpected("parquet footer did not parse")
}

/// Root column indexes of `file_schema` matching the fields of `target` by field id, sorted;
/// `None` when a field id is missing.
fn project(file_schema: &ArrowSchemaRef, target: &ArrowSchemaRef) -> Option<Vec<usize>> {
    let mut roots = Vec::with_capacity(target.fields().len());
    for tf in target.fields() {
        let tid = field_id(tf)?;
        roots.push(file_schema.fields().iter().position(|f| field_id(f) == Some(tid))?);
    }
    roots.sort_unstable();
    Some(roots)
}

/// Row groups holding `positions`, their row-group-relative positions, and the row
/// selection over the selected groups.
struct SelectionPlan {
    row_groups: Vec<usize>,
    per_rg: Vec<Vec<i64>>,
    selectors: Vec<RowSelector>,
}

fn select(meta: &ParquetMetaData, positions: &BTreeSet<i64>) -> SelectionPlan {
    let mut plan = SelectionPlan {
        row_groups: vec![],
        per_rg: vec![],
        selectors: vec![],
    };
    let mut it = positions.iter().peekable();
    let mut rg_start = 0i64;
    for (rg, rg_meta) in meta.row_groups().iter().enumerate() {
        let rg_end = rg_start + rg_meta.num_rows();
        let mut cursor = rg_start;
        let mut rel = Vec::new();
        while let Some(&&p) = it.peek() {
            if p >= rg_end {
                break;
            }
            it.next();
            if p < cursor {
                continue; // negative / duplicate (defensive)
            }
            if p > cursor {
                plan.selectors.push(RowSelector::skip((p - cursor) as usize));
            }
            plan.selectors.push(RowSelector::select(1));
            cursor = p + 1;
            rel.push(p - rg_start);
        }
        if !rel.is_empty() {
            if rg_end > cursor {
                plan.selectors.push(RowSelector::skip((rg_end - cursor) as usize));
            }
            plan.row_groups.push(rg);
            plan.per_rg.push(rel);
        }
        rg_start = rg_end;
    }
    plan
}

/// Whether a row group's key-column statistics may contain one of `keys`. `true` when
/// unknown (no stats, unsupported type), matching what a stats-pruning scan can skip at best.
fn may_contain(stats: Option<&Statistics>, keys: &[Datum]) -> bool {
    let Some(stats) = stats else { return true };
    let hit = |f: &dyn Fn(&PrimitiveLiteral) -> Option<bool>| keys.iter().any(|k| f(k.literal()).unwrap_or(true));
    match stats {
        Statistics::ByteArray(s) => {
            let (Some(lo), Some(hi)) = (s.min_opt(), s.max_opt()) else { return true };
            hit(&|l| match l {
                PrimitiveLiteral::String(v) => Some(lo.data() <= v.as_bytes() && v.as_bytes() <= hi.data()),
                PrimitiveLiteral::Binary(v) => Some(lo.data() <= v.as_slice() && v.as_slice() <= hi.data()),
                _ => None,
            })
        }
        Statistics::Int64(s) => {
            let (Some(&lo), Some(&hi)) = (s.min_opt(), s.max_opt()) else { return true };
            hit(&|l| match l {
                PrimitiveLiteral::Long(v) => Some(lo <= *v && *v <= hi),
                _ => None,
            })
        }
        Statistics::Int32(s) => {
            let (Some(&lo), Some(&hi)) = (s.min_opt(), s.max_opt()) else { return true };
            hit(&|l| match l {
                PrimitiveLiteral::Int(v) => Some(lo <= *v && *v <= hi),
                _ => None,
            })
        }
        _ => true,
    }
}

/// Compares the key-column bytes of both paths: the point read's distinct key pages holding
/// the positions (a whole chunk when there is no offset index) versus the key column of the
/// row groups a filtered scan cannot prune by min/max.
///
/// The other projected columns cancel out: the scan has to read at least the pages that hold
/// the matching rows, which are exactly the pages the point read fetches (whole chunks of the
/// same row groups when there is no offset index). Counting them only on the point side made
/// files without a small-page offset index (Trino's layout) always route to the scan, which
/// then read more than the point read would have. The scan side stays a lower bound (it
/// ignores bloom filters and page-level pruning).
fn prefer_scan(meta: &ParquetMetaData, key_root: usize, sel: &SelectionPlan, route: ScanRouting<'_>) -> bool {
    let schema = meta.file_metadata().schema_descr();
    let offsets = meta.offset_index();
    let leaf_root: Vec<usize> = (0..schema.num_columns()).map(|l| schema.get_column_root_idx(l)).collect();
    let scan: i64 = meta
        .row_groups()
        .iter()
        .flat_map(|rg| rg.columns().iter().enumerate())
        .filter(|(leaf, c)| leaf_root[*leaf] == key_root && may_contain(c.statistics(), route.keys))
        .map(|(_, c)| c.compressed_size())
        .sum();
    let mut point: i64 = 0;
    for (&rg, rel) in sel.row_groups.iter().zip(&sel.per_rg) {
        let rg_meta = meta.row_group(rg);
        for (leaf, col) in rg_meta.columns().iter().enumerate() {
            if leaf_root[leaf] != key_root {
                continue;
            }
            let pages = offsets.and_then(|o| o.get(rg)).and_then(|r| r.get(leaf)).map(|o| o.page_locations());
            match pages {
                Some(pages) if !pages.is_empty() => {
                    let mut seen = BTreeSet::new();
                    for &p in rel {
                        let i = pages.partition_point(|l| l.first_row_index <= p).saturating_sub(1);
                        if seen.insert(i) {
                            point += pages[i].compressed_page_size as i64;
                        }
                    }
                }
                _ => point += col.compressed_size(),
            }
        }
    }
    point > scan + route.margin_bytes
}
