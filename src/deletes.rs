//! Resolving which row positions of data files are deleted in the current snapshot.
//!
//! `iceberg::delete_vector` is private in 0.11, so deletion vectors (`deletion-vector-v1`
//! Puffin blobs) and v2 positional delete files are decoded here.
//!
//! A [`DeleteResolver`] lives for one lookup and reads every delete file at most once:
//! v2 positional delete files are usually partition-scoped and shared by many data files,
//! so one read collects the positions of *all* data files that have index hits.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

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
use crate::error::{ext, feature, invalid};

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

/// Per-lookup delete resolution with each delete file read at most once.
pub struct DeleteResolver {
    file_io: FileIO,
    /// Data files with index hits; positional delete files are decoded only for these.
    wanted: Arc<BTreeSet<String>>,
    pos_deletes: Mutex<HashMap<String, PosDeleteSlot>>,
    eq_deletes: Mutex<HashMap<String, EqDeleteSlot>>,
}

impl DeleteResolver {
    pub fn new(file_io: FileIO, wanted: BTreeSet<String>) -> Self {
        Self {
            file_io,
            wanted: Arc::new(wanted),
            pos_deletes: Mutex::new(HashMap::new()),
            eq_deletes: Mutex::new(HashMap::new()),
        }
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
                    // A DV belongs to exactly one data file: no sharing, no cache needed.
                    let dv = read_deletion_vector(&self.file_io, d).await?;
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
                    out |= read_deletion_vector(&self.file_io, d).await?;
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
    let len = u32::from_be_bytes(blob[0..4].try_into().unwrap()) as usize;
    if len.checked_add(8) != Some(blob.len()) {
        return Err(invalid("deletion vector length prefix mismatch"));
    }
    let body = &blob[4..4 + len];
    let crc = u32::from_be_bytes(blob[4 + len..].try_into().unwrap());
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
            .map(|(i, id)| arrow_primitive_to_literal(b.column(i), &schema.field_by_id(*id).unwrap().field_type))
            .collect::<Result<Vec<_>>>()?;
        for r in 0..b.num_rows() {
            set.keys.insert(cols.iter().map(|c| c[r].clone()).collect());
        }
    }
    Ok(set)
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
        .filter(|(_, rg)| match rg.column(path_idx).statistics() {
            Some(Statistics::ByteArray(s)) => match (s.min_bytes_opt(), s.max_bytes_opt()) {
                // Byte-wise order of UTF-8 equals `str` order. Non-UTF-8 stats: don't prune.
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
        })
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
        let paths = to_string_array(batch.column_by_name("file_path").unwrap())?;
        let pos = batch
            .column_by_name("pos")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| invalid("position delete pos is not int64"))?
            .clone();
        for i in 0..batch.num_rows() {
            if paths.is_valid(i) && wanted.contains(paths.value(i)) {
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
    fn dv_range_validation() {
        assert_eq!(dv_range(4, 20, 100), Some(24));
        assert_eq!(dv_range(-1, 20, 100), None);
        assert_eq!(dv_range(4, 11, 100), None);
        assert_eq!(dv_range(90, 20, 100), None);
        assert_eq!(dv_range(i64::MAX - 5, 20, u64::MAX), None);
        assert_eq!(dv_range(0, MAX_DV_BLOB_BYTES + 1, u64::MAX), None);
    }
}
