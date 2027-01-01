//! Binary sidecar layout. One file holds every enabled section for one Parquet data file.

use crate::error::{invalid, unexpected};
use crate::sidecar::probe::ColumnStats;

pub(crate) const MAGIC: &[u8; 4] = b"IXSC";
pub(crate) const VERSION: u16 = 2;

const FLAG_INDEX: u8 = 1;
const FLAG_XRAY: u8 = 2;
const FLAG_STATS: u8 = 4;

const SECTION_INDEX: u8 = 1;
const SECTION_XRAY: u8 = 2;
const SECTION_STATS: u8 = 3;

/// Decoded sidecar. A section is `None` when that flag was off at build time.
#[derive(Debug, Clone)]
pub(crate) struct Sidecar {
    pub flags: u8,
    pub file_size: u64,
    pub row_count: u64,
    pub file_id: u64,
    pub block_bytes: u32,
    pub index: Option<IndexData>,
    pub xray: Option<Xray>,
    pub stats: Option<Vec<ColumnStats>>,
}

impl Sidecar {
    pub fn covers(&self, cfg: &crate::sidecar::SidecarConfig, schema: &iceberg::spec::Schema) -> bool {
        self.matches_schema(schema)
            && (!cfg.index_data || (self.flags & FLAG_INDEX != 0 && self.index.is_some() && self.block_bytes == cfg.block_bytes))
            && (!cfg.xray || (self.flags & FLAG_XRAY != 0 && self.xray.is_some()))
            && (!cfg.statistics || (self.flags & FLAG_STATS != 0 && self.stats.is_some()))
    }

    /// `false` when a stored column name or `type_tag` no longer matches `schema`.
    pub fn matches_schema(&self, schema: &iceberg::spec::Schema) -> bool {
        if let Some(index) = &self.index {
            for col in &index.columns {
                if !column_matches_schema(schema, col.field_id, &col.name, Some(col.type_tag)) {
                    return false;
                }
            }
        }
        if let Some(stats) = &self.stats {
            for col in stats {
                if !column_matches_schema(schema, col.field_id, &col.name, Some(col.type_tag)) {
                    return false;
                }
            }
        }
        if let Some(xray) = &self.xray {
            for col in &xray.columns {
                if !column_matches_schema(schema, col.field_id, &col.name, None) {
                    return false;
                }
            }
        }
        true
    }
}

fn column_matches_schema(schema: &iceberg::spec::Schema, field_id: i32, name: &str, type_tag: Option<u8>) -> bool {
    let Some(field) = schema.field_by_id(field_id) else {
        return false;
    };
    if field.name != name {
        return false;
    }
    match type_tag {
        Some(tag) => crate::sidecar::probe::type_tag(field.field_type.as_ref()) == tag,
        None => true,
    }
}

/// Per-file index above the leaf: blocks with min, max, and a bloom.
#[derive(Debug, Clone)]
pub(crate) struct IndexData {
    pub columns: Vec<IndexColumn>,
}

#[derive(Debug, Clone)]
pub(crate) struct IndexColumn {
    pub field_id: i32,
    pub name: String,
    pub type_tag: u8,
    pub blocks: Vec<IndexBlock>,
}

#[derive(Debug, Clone)]
pub(crate) struct IndexBlock {
    pub first_row: i64,
    pub last_row: i64,
    pub min: Option<Vec<u8>>,
    pub max: Option<Vec<u8>>,
    pub bloom: [u8; 32],
}

/// Leaf map from column pages to byte ranges.
#[derive(Debug, Clone)]
pub(crate) struct Xray {
    pub columns: Vec<XrayColumn>,
}

#[derive(Debug, Clone)]
pub(crate) struct XrayColumn {
    pub field_id: i32,
    pub name: String,
    pub pages: Vec<XrayPage>,
}

#[derive(Debug, Clone)]
pub(crate) struct XrayPage {
    pub first_row: i64,
    pub row_count: i32,
    pub offset: i64,
    pub compressed_size: i32,
}

pub(crate) fn encode(sidecar: &Sidecar) -> iceberg::Result<Vec<u8>> {
    let mut body = Vec::new();
    body.extend_from_slice(MAGIC);
    put_u16(&mut body, VERSION);
    let mut flags = 0u8;
    if sidecar.index.is_some() {
        flags |= FLAG_INDEX;
    }
    if sidecar.xray.is_some() {
        flags |= FLAG_XRAY;
    }
    if sidecar.stats.is_some() {
        flags |= FLAG_STATS;
    }
    body.push(flags);
    put_u64(&mut body, sidecar.file_size);
    put_u64(&mut body, sidecar.row_count);
    put_u64(&mut body, sidecar.file_id);
    put_u32(&mut body, sidecar.block_bytes);
    if let Some(index) = &sidecar.index {
        put_section(&mut body, SECTION_INDEX, &encode_index(index)?)?;
    }
    if let Some(xray) = &sidecar.xray {
        put_section(&mut body, SECTION_XRAY, &encode_xray(xray)?)?;
    }
    if let Some(stats) = &sidecar.stats {
        put_section(&mut body, SECTION_STATS, &encode_stats(stats)?)?;
    }
    let crc = crc32fast::hash(&body);
    put_u32(&mut body, crc);
    Ok(body)
}

pub(crate) fn decode(bytes: &[u8]) -> iceberg::Result<Sidecar> {
    if bytes.len() < 4 + 2 + 1 + 8 + 8 + 8 + 4 + 4 {
        return Err(invalid("sidecar is truncated"));
    }
    let (body, crc_bytes) = bytes.split_at(bytes.len() - 4);
    let mut crc_arr = [0u8; 4];
    crc_arr.copy_from_slice(crc_bytes);
    if crc32fast::hash(body) != u32::from_le_bytes(crc_arr) {
        return Err(invalid("sidecar checksum mismatch"));
    }
    let mut cur = Cursor { bytes: body, pos: 0 };
    let magic = cur.take(4)?;
    if magic != MAGIC {
        return Err(invalid("sidecar magic mismatch"));
    }
    let version = cur.u16()?;
    if version != VERSION {
        return Err(invalid(format!("unsupported sidecar version {version}")));
    }
    let flags = cur.u8()?;
    let file_size = cur.u64()?;
    let row_count = cur.u64()?;
    let file_id = cur.u64()?;
    let block_bytes = cur.u32()?;
    let mut index = None;
    let mut xray = None;
    let mut stats = None;
    while cur.remaining() > 0 {
        let kind = cur.u8()?;
        let len = cur.u32()? as usize;
        let payload = cur.take(len)?;
        match kind {
            SECTION_INDEX => index = Some(decode_index(payload)?),
            SECTION_XRAY => xray = Some(decode_xray(payload)?),
            SECTION_STATS => stats = Some(decode_stats(payload)?),
            _ => return Err(invalid(format!("unknown sidecar section {kind}"))),
        }
    }
    if flags & FLAG_INDEX != 0 && index.is_none() {
        return Err(invalid("sidecar index flag set without a section"));
    }
    Ok(Sidecar {
        flags,
        file_size,
        row_count,
        file_id,
        block_bytes,
        index,
        xray,
        stats,
    })
}

fn encode_index(index: &IndexData) -> iceberg::Result<Vec<u8>> {
    let mut out = Vec::new();
    put_u16(&mut out, u16_len(index.columns.len())?);
    for col in &index.columns {
        put_i32(&mut out, col.field_id);
        put_str(&mut out, &col.name)?;
        out.push(col.type_tag);
        put_u32(&mut out, u32_len(col.blocks.len())?);
        for block in &col.blocks {
            put_i64(&mut out, block.first_row);
            put_i64(&mut out, block.last_row);
            put_opt_bytes(&mut out, block.min.as_deref())?;
            put_opt_bytes(&mut out, block.max.as_deref())?;
            out.extend_from_slice(&block.bloom);
        }
    }
    Ok(out)
}

fn decode_index(bytes: &[u8]) -> iceberg::Result<IndexData> {
    let mut cur = Cursor { bytes, pos: 0 };
    let ncols = cur.u16()? as usize;
    let mut columns = Vec::new();
    for _ in 0..ncols {
        let field_id = cur.i32()?;
        let name = cur.string()?;
        let type_tag = cur.u8()?;
        let nblocks = cur.u32()? as usize;
        // IndexBlock is at least first_row + last_row + two optional tags + bloom.
        cur.need(nblocks, 8 + 8 + 1 + 1 + 32)?;
        let mut blocks = Vec::new();
        for _ in 0..nblocks {
            blocks.push(IndexBlock {
                first_row: cur.i64()?,
                last_row: cur.i64()?,
                min: cur.opt_bytes()?,
                max: cur.opt_bytes()?,
                bloom: cur.bloom()?,
            });
        }
        columns.push(IndexColumn {
            field_id,
            name,
            type_tag,
            blocks,
        });
    }
    Ok(IndexData { columns })
}

fn encode_xray(xray: &Xray) -> iceberg::Result<Vec<u8>> {
    let mut out = Vec::new();
    put_u16(&mut out, u16_len(xray.columns.len())?);
    for col in &xray.columns {
        put_i32(&mut out, col.field_id);
        put_str(&mut out, &col.name)?;
        put_u32(&mut out, u32_len(col.pages.len())?);
        for page in &col.pages {
            put_i64(&mut out, page.first_row);
            put_i32(&mut out, page.row_count);
            put_i64(&mut out, page.offset);
            put_i32(&mut out, page.compressed_size);
        }
    }
    Ok(out)
}

fn decode_xray(bytes: &[u8]) -> iceberg::Result<Xray> {
    let mut cur = Cursor { bytes, pos: 0 };
    let ncols = cur.u16()? as usize;
    let mut columns = Vec::new();
    for _ in 0..ncols {
        let field_id = cur.i32()?;
        let name = cur.string()?;
        let npages = cur.u32()? as usize;
        cur.need(npages, 8 + 4 + 8 + 4)?;
        let mut pages = Vec::new();
        for _ in 0..npages {
            pages.push(XrayPage {
                first_row: cur.i64()?,
                row_count: cur.i32()?,
                offset: cur.i64()?,
                compressed_size: cur.i32()?,
            });
        }
        columns.push(XrayColumn { field_id, name, pages });
    }
    Ok(Xray { columns })
}

fn encode_stats(stats: &[ColumnStats]) -> iceberg::Result<Vec<u8>> {
    let mut out = Vec::new();
    put_u16(&mut out, u16_len(stats.len())?);
    for col in stats {
        put_i32(&mut out, col.field_id);
        put_str(&mut out, &col.name)?;
        out.push(col.type_tag);
        put_u64(&mut out, col.null_count);
        put_u64(&mut out, col.value_count);
        put_opt_bytes(&mut out, col.min.as_deref())?;
        put_opt_bytes(&mut out, col.max.as_deref())?;
        out.extend_from_slice(&col.hll);
    }
    Ok(out)
}

fn decode_stats(bytes: &[u8]) -> iceberg::Result<Vec<ColumnStats>> {
    let mut cur = Cursor { bytes, pos: 0 };
    let ncols = cur.u16()? as usize;
    let mut stats = Vec::new();
    for _ in 0..ncols {
        let field_id = cur.i32()?;
        let name = cur.string()?;
        let type_tag = cur.u8()?;
        let null_count = cur.u64()?;
        let value_count = cur.u64()?;
        let min = cur.opt_bytes()?;
        let max = cur.opt_bytes()?;
        let hll = cur.hll()?;
        stats.push(ColumnStats {
            field_id,
            name,
            type_tag,
            null_count,
            value_count,
            min,
            max,
            hll,
        });
    }
    Ok(stats)
}

fn put_section(out: &mut Vec<u8>, kind: u8, payload: &[u8]) -> iceberg::Result<()> {
    out.push(kind);
    put_u32(out, u32_len(payload.len())?);
    out.extend_from_slice(payload);
    Ok(())
}

fn put_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn put_i32(out: &mut Vec<u8>, v: i32) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn put_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn put_str(out: &mut Vec<u8>, s: &str) -> iceberg::Result<()> {
    put_bytes(out, s.as_bytes())
}
fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> iceberg::Result<()> {
    put_u32(out, u32_len(bytes.len())?);
    out.extend_from_slice(bytes);
    Ok(())
}
fn put_opt_bytes(out: &mut Vec<u8>, bytes: Option<&[u8]>) -> iceberg::Result<()> {
    match bytes {
        Some(b) => {
            out.push(1);
            put_bytes(out, b)
        }
        None => {
            out.push(0);
            Ok(())
        }
    }
}

fn u16_len(n: usize) -> iceberg::Result<u16> {
    u16::try_from(n).map_err(|_| unexpected("sidecar length exceeds u16"))
}
fn u32_len(n: usize) -> iceberg::Result<u32> {
    u32::try_from(n).map_err(|_| unexpected("sidecar length exceeds u32"))
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }
    fn need(&self, n: usize, min_each: usize) -> iceberg::Result<()> {
        let bytes = n.checked_mul(min_each).ok_or_else(|| invalid("sidecar overflow"))?;
        if bytes > self.remaining() {
            return Err(invalid("sidecar is truncated"));
        }
        Ok(())
    }
    fn take(&mut self, n: usize) -> iceberg::Result<&'a [u8]> {
        let end = self.pos.checked_add(n).ok_or_else(|| invalid("sidecar overflow"))?;
        if end > self.bytes.len() {
            return Err(invalid("sidecar is truncated"));
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }
    fn u8(&mut self) -> iceberg::Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> iceberg::Result<u16> {
        let mut b = [0u8; 2];
        b.copy_from_slice(self.take(2)?);
        Ok(u16::from_le_bytes(b))
    }
    fn u32(&mut self) -> iceberg::Result<u32> {
        let mut b = [0u8; 4];
        b.copy_from_slice(self.take(4)?);
        Ok(u32::from_le_bytes(b))
    }
    fn u64(&mut self) -> iceberg::Result<u64> {
        let mut b = [0u8; 8];
        b.copy_from_slice(self.take(8)?);
        Ok(u64::from_le_bytes(b))
    }
    fn i32(&mut self) -> iceberg::Result<i32> {
        let mut b = [0u8; 4];
        b.copy_from_slice(self.take(4)?);
        Ok(i32::from_le_bytes(b))
    }
    fn i64(&mut self) -> iceberg::Result<i64> {
        let mut b = [0u8; 8];
        b.copy_from_slice(self.take(8)?);
        Ok(i64::from_le_bytes(b))
    }
    fn bytes(&mut self) -> iceberg::Result<Vec<u8>> {
        let n = self.u32()? as usize;
        Ok(self.take(n)?.to_vec())
    }
    fn string(&mut self) -> iceberg::Result<String> {
        String::from_utf8(self.bytes()?).map_err(|_| invalid("sidecar string is not utf-8"))
    }
    fn opt_bytes(&mut self) -> iceberg::Result<Option<Vec<u8>>> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.bytes()?)),
            _ => Err(invalid("sidecar optional tag")),
        }
    }
    fn bloom(&mut self) -> iceberg::Result<[u8; 32]> {
        let mut b = [0u8; 32];
        b.copy_from_slice(self.take(32)?);
        Ok(b)
    }
    fn hll(&mut self) -> iceberg::Result<Vec<u8>> {
        Ok(self.take(crate::sidecar::probe::HLL_REGS)?.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_index_rejects_untrusted_block_count_before_reading_blocks() {
        let mut payload = Vec::new();
        put_u16(&mut payload, 1);
        put_i32(&mut payload, 1);
        put_str(&mut payload, "id").unwrap();
        payload.push(1);
        put_u32(&mut payload, u32::MAX);
        let err = decode_index(&payload).unwrap_err();
        assert!(err.to_string().contains("truncated"), "{err}");
    }

    #[test]
    fn encode_decode_roundtrip_keeps_index_columns() {
        let sidecar = Sidecar {
            flags: FLAG_INDEX,
            file_size: 10,
            row_count: 2,
            file_id: 3,
            block_bytes: 262144,
            index: Some(IndexData {
                columns: vec![IndexColumn {
                    field_id: 1,
                    name: "id".into(),
                    type_tag: 1,
                    blocks: vec![IndexBlock {
                        first_row: 0,
                        last_row: 1,
                        min: None,
                        max: None,
                        bloom: [0; 32],
                    }],
                }],
            }),
            xray: None,
            stats: None,
        };
        let bytes = encode(&sidecar).unwrap();
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded.index.unwrap().columns[0].name, "id");
    }

    #[test]
    fn decode_rejects_sidecar_version_1() {
        let sidecar = Sidecar {
            flags: FLAG_INDEX,
            file_size: 10,
            row_count: 2,
            file_id: 3,
            block_bytes: 262144,
            index: Some(IndexData {
                columns: vec![IndexColumn {
                    field_id: 1,
                    name: "id".into(),
                    type_tag: 1,
                    blocks: vec![IndexBlock {
                        first_row: 0,
                        last_row: 1,
                        min: None,
                        max: None,
                        bloom: [0; 32],
                    }],
                }],
            }),
            xray: None,
            stats: None,
        };
        let mut bytes = encode(&sidecar).unwrap();
        bytes[4] = 1;
        bytes[5] = 0;
        let crc = crc32fast::hash(&bytes[..bytes.len() - 4]);
        let end = bytes.len();
        bytes[end - 4..].copy_from_slice(&crc.to_le_bytes());
        let err = decode(&bytes).unwrap_err();
        assert!(err.to_string().contains("unsupported sidecar version"), "{err}");
    }
}
