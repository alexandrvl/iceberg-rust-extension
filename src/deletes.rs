//! Resolving which row positions of data files are deleted in the current snapshot.
//!
//! `iceberg::delete_vector` is private in 0.11, so deletion vectors (`deletion-vector-v1`
//! Puffin blobs) and v2 positional delete files are decoded here.
//!
//! A [`DeleteResolver`] lives for one lookup and reads every delete file at most once.
//! Writers in this crate emit one v2 position-delete file per data file. Files written
//! elsewhere may still be partition-scoped and shared, so one read collects the
//! positions of every data file that has index hits.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use arrow_array::{Array, BooleanArray, Int64Array, RecordBatch};
use futures::TryStreamExt;
use futures::lock::Mutex;
use iceberg::Result;
use iceberg::arrow::{ArrowFileReader, arrow_primitive_to_literal, schema_to_arrow_schema};
use iceberg::io::{FileIO, FileMetadata};
use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg::spec::{DataContentType, DataFileFormat, Literal, Schema};
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use parquet::file::statistics::Statistics;
use roaring::RoaringTreemap;

use crate::arrow_util::{conform, field_id, to_string_array};
use crate::error::{ext, feature, invalid, mutex_lock};

/// `deletion-vector-v1` magic bytes.
pub const DV_MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];

/// Upper bound for one deletion vector blob. A DV covering every row of a 2^31-row file
/// is far below this; larger values indicate corrupt metadata.
pub const MAX_DV_BLOB_BYTES: i64 = 256 * 1024 * 1024;

/// Whether a task can be served by position-based point reads. Equality deletes are
/// resolved on the point-read rows (see [`DeleteResolver::equality_deletes`]) as long as
/// every equality field is a primitive column of the current schema.
pub fn supports_point_read(task: &FileScanTask, schema: &Schema) -> bool {
    task.deletes().iter().filter(|d| d.file_type == DataContentType::EqualityDeletes).all(|d| {
        d.file_format == DataFileFormat::Parquet
            && d.equality_ids.as_ref().is_some_and(|ids| {
                !ids.is_empty()
                    && ids
                        .iter()
                        .all(|id| schema.as_struct().field_by_id(*id).is_some_and(|f| f.field_type.is_primitive()))
            })
    })
}

/// Field ids of the equality columns referenced by `task`'s equality deletes.
pub fn equality_field_ids(task: &FileScanTask) -> BTreeSet<i32> {
    task.deletes()
        .iter()
        .filter(|d| d.file_type == DataContentType::EqualityDeletes)
        .flat_map(|d| d.equality_ids.iter().flatten().copied())
        .collect()
}

/// Decoded rows of one equality delete file: a row is deleted when its values of `field_ids`
/// equal one of `keys` (NULL equals NULL, as the spec requires for equality deletes).
#[derive(Debug, Default)]
pub struct EqDeleteSet {
    pub field_ids: Vec<i32>,
    pub keys: HashSet<Vec<Option<Literal>>>,
}

impl EqDeleteSet {
    /// Mask of rows of `batch` *not* deleted by this set. Columns are found by field id.
    pub fn keep_mask(&self, batch: &RecordBatch, schema: &Schema) -> Result<BooleanArray> {
        let cols = self
            .field_ids
            .iter()
            .map(|id| {
                let ty = schema.field_by_id(*id).ok_or_else(|| invalid(format!("equality field {id} not in schema")))?;
                let idx = batch
                    .schema()
                    .fields()
                    .iter()
                    .position(|f| field_id(f) == Some(*id))
                    .ok_or_else(|| invalid(format!("equality field {id} missing in point-read rows")))?;
                arrow_primitive_to_literal(batch.column(idx), &ty.field_type)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((0..batch.num_rows())
            .map(|i| Some(!self.keys.contains(&cols.iter().map(|c| c[i].clone()).collect::<Vec<_>>())))
            .collect())
    }
}

/// Once-cell per equality delete file.
type EqDeleteSlot = Arc<Mutex<Option<Arc<EqDeleteSet>>>>;

/// Positions deleted per data file, decoded from one v2 positional delete file.
type PosDeleteMap = HashMap<String, BTreeSet<i64>>;
/// Once-cell per delete file: concurrent lookups of the same file wait for the first read.
type PosDeleteSlot = Arc<Mutex<Option<Arc<PosDeleteMap>>>>;

/// Cache key of one deletion-vector blob. Puffin files are immutable, and one file holds
/// many blobs, so the key is the path plus the blob's offset and length.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DvKey {
    pub path: String,
    pub offset: i64,
    pub len: i64,
}

/// Bounded cache of decoded deletion vectors. Oldest entries are evicted first, the same
/// policy as [`crate::point_reader::MetadataCache`]. A budget of 0 disables the cache.
pub struct DvCache {
    inner: StdMutex<DvInner>,
    max_bytes: usize,
    hits: AtomicU64,
    loads: AtomicU64,
}

#[derive(Default)]
struct DvInner {
    map: HashMap<DvKey, (Arc<RoaringTreemap>, usize)>,
    order: VecDeque<DvKey>,
    bytes: usize,
}

impl Default for DvCache {
    fn default() -> Self {
        Self::with_budget(Self::DEFAULT_BYTES)
    }
}

impl DvCache {
    /// Same 64 MiB style cap as [`crate::point_reader::MetadataCache::DEFAULT_BYTES`].
    pub const DEFAULT_BYTES: usize = 64 << 20;

    pub fn with_budget(max_bytes: usize) -> Self {
        Self {
            inner: StdMutex::new(DvInner::default()),
            max_bytes,
            hits: AtomicU64::new(0),
            loads: AtomicU64::new(0),
        }
    }

    /// Blobs returned from the cache.
    #[cfg(test)]
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// Blobs decoded from storage.
    pub fn loads(&self) -> u64 {
        self.loads.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub fn len(&self) -> Result<usize> {
        Ok(mutex_lock(&self.inner, "deletion vector cache")?.map.len())
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }

    /// Cached bytes, counted with [`RoaringTreemap::serialized_size`].
    #[cfg(test)]
    pub fn bytes(&self) -> Result<usize> {
        Ok(mutex_lock(&self.inner, "deletion vector cache")?.bytes)
    }

    fn lookup(&self, key: &DvKey) -> Result<Option<Arc<RoaringTreemap>>> {
        let found = mutex_lock(&self.inner, "deletion vector cache")?.map.get(key).map(|(b, _)| Arc::clone(b));
        if found.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        Ok(found)
    }

    fn store(&self, key: DvKey, bitmap: Arc<RoaringTreemap>) -> Result<()> {
        if self.max_bytes == 0 {
            return Ok(());
        }
        let size = bitmap.serialized_size().max(1);
        if size > self.max_bytes {
            return Ok(());
        }
        let mut g = mutex_lock(&self.inner, "deletion vector cache")?;
        if g.map.contains_key(&key) {
            return Ok(());
        }
        while g.bytes + size > self.max_bytes {
            let Some(old) = g.order.pop_front() else { break };
            if let Some((_, s)) = g.map.remove(&old) {
                g.bytes = g.bytes.saturating_sub(s);
            }
        }
        g.bytes += size;
        g.order.push_back(key.clone());
        g.map.insert(key, (bitmap, size));
        Ok(())
    }

    /// Return the cached bitmap or decode it with `loader`. Callers that need to modify the
    /// bitmap clone it first; the cached `Arc` is never made unique and mutated.
    pub async fn get_or_load<F, Fut>(&self, key: DvKey, loader: F) -> Result<Arc<RoaringTreemap>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<RoaringTreemap>>,
    {
        if self.max_bytes > 0
            && let Some(hit) = self.lookup(&key)?
        {
            return Ok(hit);
        }
        self.loads.fetch_add(1, Ordering::Relaxed);
        let bitmap = Arc::new(loader().await?);
        self.store(key, Arc::clone(&bitmap))?;
        Ok(bitmap)
    }
}

/// Per-lookup delete resolution with each delete file read at most once.
pub struct DeleteResolver {
    file_io: FileIO,
    /// Data files with index hits; positional delete files are decoded only for these.
    wanted: Arc<BTreeSet<String>>,
    pos_deletes: futures::lock::Mutex<HashMap<String, PosDeleteSlot>>,
    eq_deletes: futures::lock::Mutex<HashMap<String, EqDeleteSlot>>,
    dv_cache: Arc<DvCache>,
    /// Manifest length of every DV this resolver may decode. `None` does not cap the read.
    scratch_bytes: Option<u64>,
}

impl DeleteResolver {
    pub fn new(file_io: FileIO, wanted: BTreeSet<String>, dv_cache: Arc<DvCache>) -> Self {
        Self {
            file_io,
            wanted: Arc::new(wanted),
            pos_deletes: futures::lock::Mutex::new(HashMap::new()),
            eq_deletes: futures::lock::Mutex::new(HashMap::new()),
            dv_cache,
            scratch_bytes: None,
        }
    }

    /// Cap each deletion-vector blob this resolver decodes. The check uses the manifest
    /// length and runs before the byte read.
    pub(crate) fn with_scratch_bytes(mut self, scratch_bytes: Option<u64>) -> Self {
        self.scratch_bytes = scratch_bytes;
        self
    }

    /// The subset of `candidates` deleted for `task`'s data file.
    pub async fn deleted_positions(&self, task: &FileScanTask, candidates: &BTreeSet<i64>) -> Result<BTreeSet<i64>> {
        let mut deleted = BTreeSet::new();
        if candidates.is_empty() {
            return Ok(deleted);
        }
        let data_file = task.data_file_path();
        for d in task.deletes() {
            match (d.file_type, d.file_format) {
                (DataContentType::PositionDeletes, DataFileFormat::Puffin) => {
                    // One DV maps to one data file. The cache is across lookups, not across files.
                    ensure_dv_fits(d.content_size_in_bytes, self.scratch_bytes)?;
                    let dv = read_deletion_vector_cached(&self.file_io, d, &self.dv_cache).await?;
                    deleted.extend(candidates.iter().filter(|p| **p >= 0 && dv.contains(**p as u64)));
                }
                (DataContentType::PositionDeletes, DataFileFormat::Parquet) => {
                    if d.referenced_data_file.as_deref().is_some_and(|r| r != data_file) {
                        continue;
                    }
                    let map = self.position_delete_file(d).await?;
                    if let Some(del) = map.get(data_file) {
                        deleted.extend(candidates.intersection(del));
                    }
                }
                (DataContentType::PositionDeletes, f) => {
                    return Err(invalid(format!("unsupported position delete format {f:?}")));
                }
                // Resolved on row values by the caller, see `equality_deletes`.
                (DataContentType::EqualityDeletes, _) => {}
                (DataContentType::Data, _) => {}
            }
        }
        Ok(deleted)
    }

    /// Every position deleted for `task`'s data file; `None` when the file has equality
    /// deletes (not resolvable by position).
    pub async fn all_deleted_positions(&self, task: &FileScanTask) -> Result<Option<RoaringTreemap>> {
        let mut out = RoaringTreemap::new();
        let data_file = task.data_file_path();
        for d in task.deletes() {
            match (d.file_type, d.file_format) {
                (DataContentType::PositionDeletes, DataFileFormat::Puffin) => {
                    ensure_dv_fits(d.content_size_in_bytes, self.scratch_bytes)?;
                    out |= read_deletion_vector_cached(&self.file_io, d, &self.dv_cache).await?.as_ref();
                }
                (DataContentType::PositionDeletes, DataFileFormat::Parquet) => {
                    if d.referenced_data_file.as_deref().is_some_and(|r| r != data_file) {
                        continue;
                    }
                    let map = self.position_delete_file(d).await?;
                    if let Some(del) = map.get(data_file) {
                        out.extend(del.iter().filter(|p| **p >= 0).map(|p| *p as u64));
                    }
                }
                (DataContentType::PositionDeletes, f) => {
                    return Err(invalid(format!("unsupported position delete format {f:?}")));
                }
                (DataContentType::EqualityDeletes, _) => return Ok(None),
                (DataContentType::Data, _) => {}
            }
        }
        Ok(Some(out))
    }

    /// The decoded equality delete files that apply to `task` (planning already applied the
    /// sequence-number rule). Each file is read at most once per resolver.
    pub async fn equality_deletes(&self, task: &FileScanTask, schema: &Schema) -> Result<Vec<Arc<EqDeleteSet>>> {
        let mut out = Vec::new();
        for d in task.deletes().iter().filter(|d| d.file_type == DataContentType::EqualityDeletes) {
            let slot = {
                let mut map = self.eq_deletes.lock().await;
                map.entry(d.file_path.clone()).or_default().clone()
            };
            let mut guard = slot.lock().await;
            if let Some(v) = guard.as_ref() {
                out.push(v.clone());
                continue;
            }
            let v = Arc::new(read_equality_deletes(&self.file_io, d, schema).await?);
            *guard = Some(v.clone());
            out.push(v);
        }
        Ok(out)
    }

    /// Decode a positional delete file once; concurrent callers wait for the first read.
    async fn position_delete_file(&self, d: &FileScanTaskDeleteFile) -> Result<Arc<PosDeleteMap>> {
        let slot = {
            let mut map = self.pos_deletes.lock().await;
            map.entry(d.file_path.clone()).or_default().clone()
        };
        let mut guard = slot.lock().await;
        if let Some(v) = guard.as_ref() {
            return Ok(v.clone());
        }
        let v = Arc::new(read_position_deletes(&self.file_io, d, &self.wanted).await?);
        *guard = Some(v.clone());
        Ok(v)
    }
}

pub(crate) async fn read_deletion_vector_cached(file_io: &FileIO, d: &FileScanTaskDeleteFile, cache: &DvCache) -> Result<Arc<RoaringTreemap>> {
    let (Some(off), Some(len)) = (d.content_offset, d.content_size_in_bytes) else {
        return Err(invalid(format!("deletion vector {} lacks content offset/size", d.file_path)));
    };
    let key = DvKey {
        path: d.file_path.clone(),
        offset: off,
        len,
    };
    let file_io = file_io.clone();
    let delete = d.clone();
    cache.get_or_load(key, || read_deletion_vector(&file_io, &delete)).await
}

pub(crate) async fn read_deletion_vector(file_io: &FileIO, d: &FileScanTaskDeleteFile) -> Result<RoaringTreemap> {
    if d.key_metadata.is_some() {
        return Err(invalid("encrypted deletion vectors are not supported by point reads"));
    }
    let (Some(off), Some(len)) = (d.content_offset, d.content_size_in_bytes) else {
        return Err(invalid(format!("deletion vector {} lacks content offset/size", d.file_path)));
    };
    let end = dv_range(off, len, d.file_size_in_bytes).ok_or_else(|| invalid(format!("deletion vector {} has invalid range {off}+{len}", d.file_path)))?;
    let input = file_io.new_input(&d.file_path)?;
    let blob = input.reader().await?.read(off as u64..end).await?;
    decode_deletion_vector(&blob)
}

/// Refuse a deletion-vector blob whose manifest length exceeds `scratch_bytes`.
/// `None` keeps the historical read. A missing length cannot be shown to fit, so a set
/// ceiling refuses it before the read.
pub(crate) fn ensure_dv_fits(len: Option<i64>, scratch_bytes: Option<u64>) -> Result<()> {
    let Some(limit) = scratch_bytes else {
        return Ok(());
    };
    let Some(len) = len else {
        return Err(crate::error::working_set_too_large("deletion vector length is not in the manifest"));
    };
    if len < 0 || (len as u64) > limit {
        return Err(crate::error::working_set_too_large(format!("deletion vector {len} exceeds scratch {limit}")));
    }
    Ok(())
}

/// Validate a DV blob range from manifest metadata; returns the exclusive end offset.
fn dv_range(off: i64, len: i64, file_size: u64) -> Option<u64> {
    if off < 0 || !(12..=MAX_DV_BLOB_BYTES).contains(&len) {
        return None;
    }
    let end = off.checked_add(len)? as u64;
    (end <= file_size).then_some(end)
}

/// Decode a `deletion-vector-v1` blob:
/// `be_u32 len(magic+vector) | magic | portable roaring64 | be_u32 crc32(magic+vector)`.
/// Decoder allocations are bounded by the blob length, which callers cap.
pub fn decode_deletion_vector(blob: &[u8]) -> Result<RoaringTreemap> {
    if blob.len() < 12 {
        return Err(invalid("deletion vector blob too short"));
    }
    let len = u32::from_be_bytes(blob[0..4].try_into().map_err(|_| invalid("deletion vector length prefix is not 4 bytes"))?) as usize;
    if len.checked_add(8) != Some(blob.len()) {
        return Err(invalid("deletion vector length prefix mismatch"));
    }
    let body = &blob[4..4 + len];
    let crc = u32::from_be_bytes(blob[4 + len..].try_into().map_err(|_| invalid("deletion vector crc is not 4 bytes"))?);
    if crc32fast::hash(body) != crc {
        return Err(invalid("deletion vector crc mismatch"));
    }
    if body[..4] != DV_MAGIC {
        return Err(invalid("deletion vector magic mismatch"));
    }
    RoaringTreemap::deserialize_from(&body[4..]).map_err(ext("decode deletion vector bitmap"))
}

/// Encode a `deletion-vector-v1` blob (inverse of [`decode_deletion_vector`]).
pub fn encode_deletion_vector(bitmap: &RoaringTreemap) -> Result<Vec<u8>> {
    let mut body = DV_MAGIC.to_vec();
    bitmap.serialize_into(&mut body).map_err(ext("encode deletion vector bitmap"))?;
    let mut out = Vec::with_capacity(body.len() + 8);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&body);
    out.extend_from_slice(&crc32fast::hash(&body).to_be_bytes());
    Ok(out)
}

/// Read an equality delete file (Parquet) into an [`EqDeleteSet`]. Columns are matched by
/// field id and cast to the current schema's types (type promotion after the delete was written).
pub(crate) async fn read_equality_deletes(file_io: &FileIO, d: &FileScanTaskDeleteFile, schema: &Schema) -> Result<EqDeleteSet> {
    if d.file_format != DataFileFormat::Parquet {
        return Err(feature(format!("equality delete format {:?} is not supported", d.file_format)));
    }
    let ids = d
        .equality_ids
        .clone()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("equality delete {} lacks equality ids", d.file_path)))?;
    let full = schema_to_arrow_schema(schema)?;
    let target = Arc::new(arrow_schema::Schema::new(
        ids.iter()
            .map(|id| {
                full.fields()
                    .iter()
                    .find(|f| field_id(f) == Some(*id))
                    .cloned()
                    .ok_or_else(|| invalid(format!("equality field {id} is not a top-level column")))
            })
            .collect::<Result<Vec<_>>>()?,
    ));
    let input = file_io.new_input(&d.file_path)?;
    let reader = ArrowFileReader::new(FileMetadata { size: d.file_size_in_bytes }, input.reader().await?);
    let builder = ParquetRecordBatchStreamBuilder::new(reader).await.map_err(ext("open equality delete file"))?;
    let roots = ids
        .iter()
        .map(|id| {
            builder
                .schema()
                .fields()
                .iter()
                .position(|f| field_id(f) == Some(*id))
                .ok_or_else(|| invalid(format!("equality field {id} missing in {}", d.file_path)))
        })
        .collect::<Result<Vec<_>>>()?;
    let mask = parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), roots);
    let mut stream = builder.with_projection(mask).build().map_err(ext("read equality deletes"))?;
    let mut set = EqDeleteSet {
        field_ids: ids,
        keys: HashSet::new(),
    };
    while let Some(b) = stream.try_next().await.map_err(ext("read equality deletes"))? {
        let b = conform(&b, &target)?;
        let cols = set
            .field_ids
            .iter()
            .enumerate()
            .map(|(i, id)| {
                let field = schema
                    .field_by_id(*id)
                    .ok_or_else(|| invalid(format!("equality delete field {id} is missing from the table schema")))?;
                arrow_primitive_to_literal(b.column(i), &field.field_type)
            })
            .collect::<Result<Vec<_>>>()?;
        for r in 0..b.num_rows() {
            set.keys.insert(cols.iter().map(|c| c[r].clone()).collect());
        }
    }
    Ok(set)
}

/// Whether a position-delete row group can contain one of `wanted`. Missing or non-UTF-8
/// stats keep the group. Byte-wise UTF-8 order matches `str` order.
fn position_delete_group_wanted(statistics: Option<&Statistics>, wanted: &BTreeSet<String>) -> bool {
    match statistics {
        Some(Statistics::ByteArray(s)) => match (s.min_bytes_opt(), s.max_bytes_opt()) {
            (Some(min), Some(max)) => match (std::str::from_utf8(min), std::str::from_utf8(max)) {
                (Ok(min), Ok(max)) => wanted
                    .range::<str, _>((std::ops::Bound::Included(min), std::ops::Bound::Unbounded))
                    .next()
                    .is_some_and(|w| w.as_str() <= max),
                _ => true,
            },
            _ => true,
        },
        _ => true,
    }
}

/// A position-delete row is kept only when the path is present and names a wanted data file.
fn position_delete_row_wanted(valid: bool, path: &str, wanted: &BTreeSet<String>) -> bool {
    valid && wanted.contains(path)
}

/// Read a v2 positional delete file, keeping positions only for `wanted` data files.
/// Row groups whose `file_path` min/max range contains no wanted path are skipped
/// (the spec requires delete files sorted by `file_path, pos`, so ranges are tight).
pub(crate) async fn read_position_deletes(file_io: &FileIO, d: &FileScanTaskDeleteFile, wanted: &BTreeSet<String>) -> Result<PosDeleteMap> {
    let mut out = PosDeleteMap::new();
    let input = file_io.new_input(&d.file_path)?;
    let reader = ArrowFileReader::new(FileMetadata { size: d.file_size_in_bytes }, input.reader().await?);
    let builder = ParquetRecordBatchStreamBuilder::new(reader).await.map_err(ext("open position delete file"))?;
    let schema = builder.schema().clone();
    let path_idx = schema.index_of("file_path").map_err(ext("position delete file_path"))?;
    let pos_idx = schema.index_of("pos").map_err(ext("position delete pos"))?;

    let row_groups: Vec<usize> = builder
        .metadata()
        .row_groups()
        .iter()
        .enumerate()
        .filter(|(_, rg)| position_delete_group_wanted(rg.column(path_idx).statistics(), wanted))
        .map(|(i, _)| i)
        .collect();
    if row_groups.is_empty() {
        return Ok(out);
    }

    let mask = parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), [path_idx, pos_idx]);
    let mut stream = builder
        .with_projection(mask)
        .with_row_groups(row_groups)
        .build()
        .map_err(ext("read position deletes"))?;
    while let Some(batch) = stream.try_next().await.map_err(ext("read position deletes"))? {
        let paths = to_string_array(
            batch
                .column_by_name("file_path")
                .ok_or_else(|| invalid("position delete file_path column is missing"))?,
        )?;
        let pos = batch
            .column_by_name("pos")
            .ok_or_else(|| invalid("position delete pos column is missing"))?
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| invalid("position delete pos is not int64"))?
            .clone();
        for i in 0..batch.num_rows() {
            if position_delete_row_wanted(paths.is_valid(i), paths.value(i), wanted) {
                out.entry(paths.value(i).to_string()).or_default().insert(pos.value(i));
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dv_roundtrip() {
        let mut b = RoaringTreemap::new();
        b.insert(3);
        b.insert(1 << 33);
        let blob = encode_deletion_vector(&b).unwrap();
        assert_eq!(decode_deletion_vector(&blob).unwrap(), b);
        let mut bad = blob.clone();
        *bad.last_mut().unwrap() ^= 1;
        assert!(decode_deletion_vector(&bad).is_err());
    }

    #[test]
    fn dv_cache_is_bounded_and_skips_a_second_decode() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let mut bitmap = RoaringTreemap::new();
            bitmap.insert(1);
            bitmap.insert(2);
            let cache = DvCache::with_budget(DvCache::DEFAULT_BYTES);
            let key = DvKey {
                path: "puffin".into(),
                offset: 4,
                len: 20,
            };
            let loads = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
            let load = |loads: std::sync::Arc<std::sync::atomic::AtomicU64>, bitmap: RoaringTreemap| {
                let loads = std::sync::Arc::clone(&loads);
                let bitmap = bitmap.clone();
                move || {
                    let loads = std::sync::Arc::clone(&loads);
                    let bitmap = bitmap.clone();
                    async move {
                        loads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        Ok(bitmap)
                    }
                }
            };
            let first = cache.get_or_load(key.clone(), load(loads.clone(), bitmap.clone())).await.unwrap();
            let second = cache.get_or_load(key, load(loads.clone(), bitmap.clone())).await.unwrap();
            assert_eq!(first.as_ref(), &bitmap);
            assert!(Arc::ptr_eq(&first, &second));
            assert_eq!(loads.load(std::sync::atomic::Ordering::Relaxed), 1);
            assert_eq!(cache.loads(), 1);
            assert_eq!(cache.hits(), 1);

            let tiny = DvCache::with_budget(0);
            let _ = tiny
                .get_or_load(
                    DvKey {
                        path: "a".into(),
                        offset: 0,
                        len: 12,
                    },
                    load(loads.clone(), bitmap.clone()),
                )
                .await
                .unwrap();
            let _ = tiny
                .get_or_load(
                    DvKey {
                        path: "a".into(),
                        offset: 0,
                        len: 12,
                    },
                    load(loads, bitmap),
                )
                .await
                .unwrap();
            assert_eq!(tiny.loads(), 2);
            assert!(tiny.is_empty().unwrap());

            let one = {
                let mut b = RoaringTreemap::new();
                b.insert(9);
                b
            };
            let mut other = RoaringTreemap::new();
            other.insert(8);
            other.insert(9);
            let a_size = one.serialized_size().max(1);
            let b_size = other.serialized_size().max(1);
            let budget = a_size + b_size - 1;
            let bounded = DvCache::with_budget(budget);
            bounded
                .store(
                    DvKey {
                        path: "a".into(),
                        offset: 0,
                        len: 12,
                    },
                    Arc::new(one.clone()),
                )
                .unwrap();
            bounded
                .store(
                    DvKey {
                        path: "b".into(),
                        offset: 0,
                        len: 12,
                    },
                    Arc::new(other),
                )
                .unwrap();
            assert_eq!(bounded.len().unwrap(), 1, "budget evicts the older blob");
            assert!(bounded.bytes().unwrap() <= budget);
        });
    }

    #[test]
    fn dv_range_validation() {
        assert_eq!(dv_range(4, 20, 100), Some(24));
        assert_eq!(dv_range(-1, 20, 100), None);
        assert_eq!(dv_range(4, 11, 100), None);
        assert_eq!(dv_range(90, 20, 100), None);
        assert_eq!(dv_range(i64::MAX - 5, 20, u64::MAX), None);
        assert_eq!(dv_range(0, MAX_DV_BLOB_BYTES + 1, u64::MAX), None);
    }

    /// A 200 MiB blob is a legal deletion vector and is larger than the 128 MiB default
    /// scratch reservation. `dv_range` accepts it; the read is not refused.
    #[test]
    fn dv_range_accepts_a_blob_above_the_default_scratch() {
        let len = 200 * 1024 * 1024;
        assert!(len > 128 * 1024 * 1024);
        assert!(len <= MAX_DV_BLOB_BYTES);
        assert_eq!(dv_range(0, len, len as u64), Some(len as u64));
    }

    #[test]
    fn ensure_dv_fits_refuses_a_blob_above_the_scratch_allowance() {
        let len = 200 * 1024 * 1024;
        let scratch = 128 * 1024 * 1024;
        assert!(ensure_dv_fits(Some(len), None).is_ok());
        assert!(ensure_dv_fits(Some(12), Some(scratch)).is_ok());
        let err = ensure_dv_fits(Some(len), Some(scratch)).unwrap_err();
        assert!(err.to_string().contains("working_set_too_large"), "{err}");
        let missing = ensure_dv_fits(None, Some(scratch)).unwrap_err();
        assert!(missing.to_string().contains("working_set_too_large"), "{missing}");
    }

    fn scan_schema() -> Arc<Schema> {
        Arc::new(
            Schema::builder()
                .with_fields(vec![
                    Arc::new(iceberg::spec::NestedField::required(
                        1,
                        "id",
                        iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Long),
                    )),
                    Arc::new(iceberg::spec::NestedField::optional(
                        2,
                        "attrs",
                        iceberg::spec::Type::Struct(iceberg::spec::StructType::new(vec![Arc::new(iceberg::spec::NestedField::optional(
                            3,
                            "k",
                            iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::String),
                        ))])),
                    )),
                ])
                .build()
                .unwrap(),
        )
    }

    fn delete_file(format: DataFileFormat, ids: Option<Vec<i32>>) -> FileScanTaskDeleteFile {
        FileScanTaskDeleteFile::builder()
            .with_file_path("eq.parquet".into())
            .with_file_size_in_bytes(1)
            .with_file_type(DataContentType::EqualityDeletes)
            .with_file_format(format)
            .with_partition_spec_id(0)
            .with_equality_ids(ids)
            .build()
    }

    fn task_with(schema: Arc<Schema>, deletes: Vec<FileScanTaskDeleteFile>) -> FileScanTask {
        FileScanTask::builder()
            .with_file_size_in_bytes(1)
            .with_start(0)
            .with_length(1)
            .with_data_file_path("data.parquet".into())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema)
            .with_project_field_ids(vec![1])
            .with_case_sensitive(true)
            .with_deletes(deletes)
            .build()
            .unwrap()
    }

    #[test]
    fn point_read_requires_parquet_primitive_equality_deletes() {
        let schema = scan_schema();
        assert!(supports_point_read(&task_with(schema.clone(), vec![]), &schema));
        assert!(supports_point_read(
            &task_with(schema.clone(), vec![delete_file(DataFileFormat::Parquet, Some(vec![1]))]),
            &schema
        ));
        assert!(!supports_point_read(
            &task_with(schema.clone(), vec![delete_file(DataFileFormat::Avro, Some(vec![1]))]),
            &schema
        ));
        assert!(!supports_point_read(
            &task_with(schema.clone(), vec![delete_file(DataFileFormat::Parquet, Some(vec![]))]),
            &schema
        ));
        assert!(!supports_point_read(
            &task_with(schema.clone(), vec![delete_file(DataFileFormat::Parquet, Some(vec![2]))]),
            &schema
        ));
        assert!(!supports_point_read(
            &task_with(schema.clone(), vec![delete_file(DataFileFormat::Parquet, None)]),
            &schema
        ));
        let mixed = task_with(
            schema.clone(),
            vec![
                delete_file(DataFileFormat::Parquet, Some(vec![1])),
                delete_file(DataFileFormat::Avro, Some(vec![1])),
            ],
        );
        assert!(
            !supports_point_read(&mixed, &schema),
            "one unreadable equality delete blocks the point-read path"
        );
    }

    #[test]
    fn equality_field_ids_keeps_every_declared_id() {
        let schema = scan_schema();
        let task = task_with(schema, vec![delete_file(DataFileFormat::Parquet, Some(vec![1, 4]))]);
        assert_eq!(equality_field_ids(&task), BTreeSet::from([1, 4]));
        let skipped = task_with(
            scan_schema(),
            vec![
                FileScanTaskDeleteFile::builder()
                    .with_file_path("pos.parquet".into())
                    .with_file_size_in_bytes(1)
                    .with_file_type(DataContentType::PositionDeletes)
                    .with_file_format(DataFileFormat::Parquet)
                    .with_partition_spec_id(0)
                    .with_equality_ids(Some(vec![9]))
                    .build(),
            ],
        );
        assert!(equality_field_ids(&skipped).is_empty());
    }

    #[test]
    fn dv_cache_keeps_a_blob_that_exactly_fills_the_budget() {
        let mut bitmap = RoaringTreemap::new();
        bitmap.insert(1);
        bitmap.insert(2);
        let size = bitmap.serialized_size().max(1);
        let cache = DvCache::with_budget(size);
        cache
            .store(
                DvKey {
                    path: "a".into(),
                    offset: 0,
                    len: 12,
                },
                Arc::new(bitmap.clone()),
            )
            .unwrap();
        assert_eq!(cache.len().unwrap(), 1);
        assert_eq!(cache.bytes().unwrap(), size);

        let mut other = RoaringTreemap::new();
        other.insert(3);
        other.insert(4);
        let other_size = other.serialized_size().max(1);
        let exact = DvCache::with_budget(size + other_size);
        exact
            .store(
                DvKey {
                    path: "a".into(),
                    offset: 0,
                    len: 12,
                },
                Arc::new(bitmap),
            )
            .unwrap();
        exact
            .store(
                DvKey {
                    path: "b".into(),
                    offset: 0,
                    len: 12,
                },
                Arc::new(other),
            )
            .unwrap();
        assert_eq!(exact.len().unwrap(), 2, "two blobs that fill the budget stay cached");
        assert_eq!(exact.bytes().unwrap(), size + other_size);

        let mut oversized = RoaringTreemap::new();
        oversized.insert(1);
        oversized.insert(2);
        oversized.insert(3);
        let oversized_size = oversized.serialized_size().max(1);
        let tiny = DvCache::with_budget(oversized_size - 1);
        tiny.store(
            DvKey {
                path: "big".into(),
                offset: 0,
                len: 12,
            },
            Arc::new(oversized),
        )
        .unwrap();
        assert!(tiny.is_empty().unwrap(), "a blob larger than the budget is not cached");
    }

    #[test]
    fn dv_cache_zero_budget_never_hits() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let mut bitmap = RoaringTreemap::new();
            bitmap.insert(7);
            let cache = DvCache::with_budget(0);
            let key = DvKey {
                path: "z".into(),
                offset: 0,
                len: 12,
            };
            let loads = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let load = |loads: Arc<std::sync::atomic::AtomicU64>, bitmap: RoaringTreemap| {
                move || {
                    let loads = Arc::clone(&loads);
                    let bitmap = bitmap.clone();
                    async move {
                        loads.fetch_add(1, Ordering::Relaxed);
                        Ok(bitmap)
                    }
                }
            };
            cache.get_or_load(key.clone(), load(loads.clone(), bitmap.clone())).await.unwrap();
            cache.get_or_load(key, load(loads.clone(), bitmap)).await.unwrap();
            assert_eq!(loads.load(Ordering::Relaxed), 2);
            assert_eq!(cache.hits(), 0);
            assert!(cache.is_empty().unwrap());
        });
    }

    #[test]
    fn ensure_dv_fits_accepts_zero_and_the_exact_scratch_limit() {
        assert!(ensure_dv_fits(Some(0), Some(0)).is_ok());
        assert!(ensure_dv_fits(Some(12), Some(12)).is_ok());
        assert!(ensure_dv_fits(Some(-1), Some(12)).is_err());
        assert!(ensure_dv_fits(Some(13), Some(12)).is_err());
    }

    #[test]
    fn decode_deletion_vector_rejects_short_and_accepts_a_twelve_byte_prefix_check() {
        for short in [&[][..], &[0; 3][..], &[0; 11][..]] {
            let err = decode_deletion_vector(short).unwrap_err();
            assert!(err.to_string().contains("too short"), "{err}");
        }
        let twelve = decode_deletion_vector(&[0; 12]).unwrap_err();
        assert!(!twelve.to_string().contains("too short"), "a 12-byte blob is long enough to parse: {twelve}");
        let empty = encode_deletion_vector(&RoaringTreemap::new()).unwrap();
        assert_eq!(decode_deletion_vector(&empty).unwrap(), RoaringTreemap::new());
        let mut empty = RoaringTreemap::new();
        empty.insert(1);
        let blob = encode_deletion_vector(&empty).unwrap();
        assert!(blob.len() >= 12);
        assert_eq!(decode_deletion_vector(&blob).unwrap(), empty);
    }

    #[test]
    fn position_delete_row_group_prunes_only_when_stats_exclude_wanted_paths() {
        let wanted = BTreeSet::from(["b.parquet".to_string()]);
        let inside = Statistics::byte_array(Some(b"a.parquet".to_vec().into()), Some(b"c.parquet".to_vec().into()), None, Some(0), false);
        let outside = Statistics::byte_array(Some(b"x.parquet".to_vec().into()), Some(b"z.parquet".to_vec().into()), None, Some(0), false);
        let no_min = Statistics::byte_array(None, Some(b"c.parquet".to_vec().into()), None, Some(0), false);
        assert!(position_delete_group_wanted(Some(&inside), &wanted));
        assert!(!position_delete_group_wanted(Some(&outside), &wanted));
        assert!(position_delete_group_wanted(Some(&no_min), &wanted));
        assert!(position_delete_group_wanted(None, &wanted));
        let edge = Statistics::byte_array(Some(b"b.parquet".to_vec().into()), Some(b"b.parquet".to_vec().into()), None, Some(0), false);
        assert!(position_delete_group_wanted(Some(&edge), &wanted), "a max equal to the wanted path is kept");
    }

    #[test]
    fn position_delete_row_requires_a_valid_wanted_path() {
        let wanted = BTreeSet::from(["keep.parquet".to_string()]);
        assert!(position_delete_row_wanted(true, "keep.parquet", &wanted));
        assert!(!position_delete_row_wanted(true, "skip.parquet", &wanted));
        assert!(!position_delete_row_wanted(false, "keep.parquet", &wanted));
        assert!(!position_delete_row_wanted(false, "skip.parquet", &wanted));
    }
}
