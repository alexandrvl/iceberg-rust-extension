//! Probe index-data sidecars, map X-ray rows to bytes, and merge column sketches.

use std::collections::{BTreeMap, BTreeSet};

use futures::TryStreamExt;
use iceberg::Result;
use iceberg::spec::{Datum, PrimitiveLiteral, PrimitiveType, Type};
use iceberg::table::Table;

use super::codec::{IndexData, Xray};
use super::config_of;

/// HyperLogLog register count (`p = 12`).
pub const HLL_REGS: usize = 1 << 12;

/// One coalesced byte range inside a data file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    /// Inclusive start offset.
    pub offset: u64,
    /// Length in bytes.
    pub length: u64,
}

/// Candidate rows of one equality probe. False positives are possible until the key re-check.
#[derive(Debug, Clone, Default)]
pub struct SidecarProbe {
    /// File-relative row numbers in blocks that may match.
    pub rows: BTreeSet<i64>,
}

/// Mergeable statistics of one column in one file or a merged table.
#[derive(Debug, Clone)]
pub struct ColumnStats {
    /// Iceberg field id.
    pub field_id: i32,
    /// Column name.
    pub name: String,
    /// Encoding tag of [`Self::min`] / [`Self::max`].
    pub type_tag: u8,
    /// Null values seen.
    pub null_count: u64,
    /// Non-null values seen.
    pub value_count: u64,
    /// Encoded minimum, if any non-null value was seen.
    pub min: Option<Vec<u8>>,
    /// Encoded maximum, if any non-null value was seen.
    pub max: Option<Vec<u8>>,
    /// HyperLogLog registers.
    pub hll: Vec<u8>,
}

impl ColumnStats {
    /// Estimated distinct count from the sketch.
    pub fn ndv(&self) -> u64 {
        hll_estimate(&self.hll)
    }
}

/// Merged statistics of the live snapshot.
#[derive(Debug, Clone, Default)]
pub struct TableStats {
    /// Files whose statistics sidecar was current.
    pub files: usize,
    /// Per-column merged sketches, keyed by field id.
    pub columns: BTreeMap<i32, ColumnStats>,
}

pub(crate) fn probe_index(index: &IndexData, column: &str, keys: &[Datum], row_count: u64) -> Option<SidecarProbe> {
    let Some(col) = index.columns.iter().find(|c| c.name == column) else {
        // The sidecar does not cover this column. The caller must scan the file.
        return None;
    };
    // A type-tag mismatch means the sidecar was built for another encoding (for example
    // int before a promotion to long). Scanning the file is the only correct fallback.
    if keys.iter().any(|key| type_tag(&Type::Primitive(key.data_type().clone())) != col.type_tag) {
        return None;
    }
    // `record_count` 0 is either an empty file or a missing count. Do not expand untrusted
    // block ranges; the caller scans the file.
    if row_count == 0 {
        return None;
    }
    let last_file_row = i64::try_from(row_count - 1).ok()?;
    let mut rows = BTreeSet::new();
    for key in keys {
        let encoded = encode_datum(key)?;
        for block in &col.blocks {
            if !block_may_contain(block, &encoded) {
                continue;
            }
            let first = block.first_row.max(0);
            let last = block.last_row.min(last_file_row);
            if first > last {
                continue;
            }
            rows.extend(first..=last);
        }
    }
    Some(SidecarProbe { rows })
}

fn block_may_contain(block: &super::codec::IndexBlock, encoded: &[u8]) -> bool {
    if !bloom_may_contain(&block.bloom, encoded) {
        return false;
    }
    match (&block.min, &block.max) {
        (Some(min), Some(max)) => encoded >= min.as_slice() && encoded <= max.as_slice(),
        _ => true,
    }
}

pub(crate) fn xray_ranges(xray: &Xray, column: &str, rows: &[i64]) -> Vec<ByteRange> {
    let Some(col) = xray.columns.iter().find(|c| c.name == column) else {
        return Vec::new();
    };
    let mut ranges = Vec::new();
    for &row in rows {
        for page in &col.pages {
            let end = page.first_row + i64::from(page.row_count);
            if row >= page.first_row && row < end {
                ranges.push(ByteRange {
                    offset: page.offset.max(0) as u64,
                    length: page.compressed_size.max(0) as u64,
                });
                break;
            }
        }
    }
    coalesce(ranges)
}

fn coalesce(mut ranges: Vec<ByteRange>) -> Vec<ByteRange> {
    ranges.sort_by_key(|r| r.offset);
    let mut out: Vec<ByteRange> = Vec::new();
    for range in ranges {
        if let Some(last) = out.last_mut() {
            let last_end = last.offset.saturating_add(last.length);
            if range.offset <= last_end {
                let end = range.offset.saturating_add(range.length).max(last_end);
                last.length = end.saturating_sub(last.offset);
                continue;
            }
        }
        out.push(range);
    }
    out
}

pub(crate) async fn merged_statistics(table: &Table) -> Result<TableStats> {
    let cfg = config_of(table.metadata());
    let mut out = TableStats::default();
    if !cfg.statistics {
        return Ok(out);
    }
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(out);
    };
    let tasks: Vec<_> = table
        .scan()
        .snapshot_id(snapshot.snapshot_id())
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await?;
    let mut seen = BTreeSet::new();
    for task in tasks {
        let path = task.data_file_path().to_string();
        if !seen.insert(path.clone()) {
            continue;
        }
        let Some(stats) = super::file_statistics(
            table.file_io(),
            &path,
            task.file_size_in_bytes(),
            task.record_count().unwrap_or(0),
            table.metadata().current_schema(),
        )
        .await?
        else {
            continue;
        };
        out.files += 1;
        for col in stats {
            out.columns.entry(col.field_id).and_modify(|dst| merge_column(dst, &col)).or_insert(col);
        }
    }
    Ok(out)
}

fn merge_column(dst: &mut ColumnStats, src: &ColumnStats) {
    dst.null_count = dst.null_count.saturating_add(src.null_count);
    dst.value_count = dst.value_count.saturating_add(src.value_count);
    dst.min = min_bytes(dst.min.take(), src.min.clone());
    dst.max = max_bytes(dst.max.take(), src.max.clone());
    if dst.hll.len() == src.hll.len() {
        for (a, b) in dst.hll.iter_mut().zip(&src.hll) {
            *a = (*a).max(*b);
        }
    }
}

fn min_bytes(a: Option<Vec<u8>>, b: Option<Vec<u8>>) -> Option<Vec<u8>> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if x <= y { x } else { y }),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

fn max_bytes(a: Option<Vec<u8>>, b: Option<Vec<u8>>) -> Option<Vec<u8>> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if x >= y { x } else { y }),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

pub(crate) fn encode_datum(datum: &Datum) -> Option<Vec<u8>> {
    Some(match (datum.data_type(), datum.literal()) {
        (PrimitiveType::Int, PrimitiveLiteral::Int(v)) => ordered_i32(*v),
        (PrimitiveType::Date, PrimitiveLiteral::Int(v)) => ordered_i32(*v),
        (PrimitiveType::Long, PrimitiveLiteral::Long(v))
        | (PrimitiveType::Timestamp, PrimitiveLiteral::Long(v))
        | (PrimitiveType::Timestamptz, PrimitiveLiteral::Long(v)) => ordered_i64(*v),
        (PrimitiveType::String, PrimitiveLiteral::String(v)) => v.as_bytes().to_vec(),
        (PrimitiveType::Binary, PrimitiveLiteral::Binary(v)) | (PrimitiveType::Fixed(_), PrimitiveLiteral::Binary(v)) => v.clone(),
        (PrimitiveType::Uuid, PrimitiveLiteral::UInt128(v)) => v.to_be_bytes().to_vec(),
        (PrimitiveType::Decimal { .. }, PrimitiveLiteral::Int128(v)) => ordered_i128(*v),
        _ => return None,
    })
}

pub(crate) fn ordered_i32(v: i32) -> Vec<u8> {
    ((v as u32) ^ 0x8000_0000).to_be_bytes().to_vec()
}

pub(crate) fn ordered_i64(v: i64) -> Vec<u8> {
    ((v as u64) ^ 0x8000_0000_0000_0000).to_be_bytes().to_vec()
}

pub(crate) fn ordered_i128(v: i128) -> Vec<u8> {
    ((v as u128) ^ 0x8000_0000_0000_0000_0000_0000_0000_0000).to_be_bytes().to_vec()
}

pub(crate) fn type_tag(ty: &Type) -> u8 {
    match ty {
        Type::Primitive(PrimitiveType::Int) => 1,
        Type::Primitive(PrimitiveType::Long) => 2,
        Type::Primitive(PrimitiveType::String) => 3,
        Type::Primitive(PrimitiveType::Date) => 4,
        Type::Primitive(PrimitiveType::Uuid) => 5,
        Type::Primitive(PrimitiveType::Binary) => 6,
        Type::Primitive(PrimitiveType::Decimal { .. }) => 7,
        Type::Primitive(PrimitiveType::Timestamp) => 8,
        Type::Primitive(PrimitiveType::Timestamptz) => 9,
        _ => 0,
    }
}

pub(crate) fn bloom_insert(bloom: &mut [u8; 32], key: &[u8]) {
    for bit in bloom_bits(key) {
        bloom[bit / 8] |= 1 << (bit % 8);
    }
}

pub(crate) fn bloom_may_contain(bloom: &[u8; 32], key: &[u8]) -> bool {
    bloom_bits(key).into_iter().all(|bit| bloom[bit / 8] & (1 << (bit % 8)) != 0)
}

fn bloom_bits(key: &[u8]) -> [usize; 3] {
    let h1 = crc32fast::hash(key);
    let mut seeded = Vec::with_capacity(key.len() + 1);
    seeded.extend_from_slice(key);
    seeded.push(1);
    let h2 = crc32fast::hash(&seeded);
    seeded[key.len()] = 2;
    let h3 = crc32fast::hash(&seeded);
    [(h1 as usize) % 256, (h2 as usize) % 256, (h3 as usize) % 256]
}

pub(crate) fn hll_insert(regs: &mut [u8], key: &[u8]) {
    let hash = u64::from(crc32fast::hash(key)) | (u64::from(crc32fast::hash(&[key, &[0xff]].concat())) << 32);
    let idx = (hash as usize) & (HLL_REGS - 1);
    let w = hash >> 12;
    let rank = (w.leading_zeros() + 1).min(64) as u8;
    regs[idx] = regs[idx].max(rank);
}

pub(crate) fn hll_estimate(regs: &[u8]) -> u64 {
    if regs.len() != HLL_REGS {
        return 0;
    }
    let m = HLL_REGS as f64;
    let mut sum = 0.0;
    let mut zeros = 0usize;
    for &r in regs {
        sum += 2f64.powi(-(r as i32));
        if r == 0 {
            zeros += 1;
        }
    }
    let alpha = 0.7213 / (1.0 + 1.079 / m);
    let mut est = alpha * m * m / sum;
    if est <= 2.5 * m && zeros > 0 {
        est = m * (m / zeros as f64).ln();
    }
    est.round() as u64
}

pub(crate) fn empty_hll() -> Vec<u8> {
    vec![0; HLL_REGS]
}

pub(crate) fn empty_bloom() -> [u8; 32] {
    [0; 32]
}

#[cfg(test)]
mod tests {
    use iceberg::spec::Datum;

    use super::*;
    use crate::sidecar::codec::{IndexBlock, IndexColumn, IndexData};

    fn email_block(first: i64, last: i64, value: &str) -> IndexBlock {
        let encoded = value.as_bytes();
        let mut bloom = empty_bloom();
        bloom_insert(&mut bloom, encoded);
        IndexBlock {
            first_row: first,
            last_row: last,
            min: Some(encoded.to_vec()),
            max: Some(encoded.to_vec()),
            bloom,
        }
    }

    #[test]
    fn probe_returns_every_row_of_matching_blocks() {
        let index = IndexData {
            columns: vec![IndexColumn {
                field_id: 2,
                name: "email".into(),
                type_tag: 3,
                blocks: vec![email_block(0, 3, "a@example.com"), email_block(4, 7, "z@example.com")],
            }],
        };
        let hit = probe_index(&index, "email", &[Datum::string("a@example.com")], 8).unwrap();
        assert_eq!(hit.rows, (0..=3).collect());
    }

    #[test]
    fn probe_clamps_untrusted_block_rows_to_the_file() {
        let index = IndexData {
            columns: vec![IndexColumn {
                field_id: 2,
                name: "email".into(),
                type_tag: 3,
                blocks: vec![email_block(0, i64::MAX, "a@example.com")],
            }],
        };
        let hit = probe_index(&index, "email", &[Datum::string("a@example.com")], 4).unwrap();
        assert_eq!(hit.rows, (0..=3).collect());
    }

    #[test]
    fn probe_rejects_untrusted_block_rows_when_record_count_is_zero() {
        let index = IndexData {
            columns: vec![IndexColumn {
                field_id: 2,
                name: "email".into(),
                type_tag: 3,
                blocks: vec![email_block(0, i64::MAX, "a@example.com")],
            }],
        };
        assert!(probe_index(&index, "email", &[Datum::string("a@example.com")], 0).is_none());
    }

    #[test]
    fn probe_returns_none_when_key_type_tag_mismatches() {
        let index = IndexData {
            columns: vec![IndexColumn {
                field_id: 1,
                name: "code".into(),
                type_tag: 1,
                blocks: vec![IndexBlock {
                    first_row: 0,
                    last_row: 3,
                    min: Some(ordered_i32(1)),
                    max: Some(ordered_i32(9)),
                    bloom: empty_bloom(),
                }],
            }],
        };
        assert!(probe_index(&index, "code", &[Datum::long(3)], 4).is_none());
    }
}
