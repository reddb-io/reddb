//! Persisted `RDCC` column-block envelope.
//!
//! This module owns the byte frame: header, column directory, stream/index
//! offsets, footer, and checksum. Runtime codec choice and query pruning stay
//! outside this crate.

use crate::{COLUMN_BLOCK_MAGIC, COLUMN_BLOCK_VERSION_V1};

pub const COLUMN_BLOCK_HEADER_LEN: usize = 52;
pub const COLUMN_BLOCK_DIR_ENTRY_LEN: usize = 54;
pub const COLUMN_BLOCK_FOOTER_LEN: usize = 24;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ColumnBlockFrameError {
    #[error("column block truncated")]
    Truncated,
    #[error("bad column block magic: {0:?}")]
    BadMagic([u8; 4]),
    #[error("bad column block tail magic: {0:?}")]
    BadTailMagic([u8; 4]),
    #[error("unsupported column block version: {0}")]
    UnsupportedVersion(u16),
    #[error("column directory entry out of range")]
    BadDirectory,
    #[error("column block checksum mismatch: expected 0x{expected:08X}, got 0x{actual:08X}")]
    ChecksumMismatch { expected: u32, actual: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnBlockPart<'a> {
    pub column_id: u32,
    pub logical_type: u8,
    pub codec_tag: u8,
    pub stream: &'a [u8],
    pub granule_index: &'a [u8],
    pub granule_bloom: &'a [u8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnBlockColumn<'a> {
    pub column_id: u32,
    pub logical_type: u8,
    pub codec_tag: u8,
    pub stream: &'a [u8],
    pub granule_index: Option<&'a [u8]>,
    pub granule_bloom: Option<&'a [u8]>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnBlockFrame<'a> {
    pub chunk_id: u64,
    pub schema_ref: u64,
    pub row_count: u64,
    pub min_ts_ns: u64,
    pub max_ts_ns: u64,
    pub columns: Vec<ColumnBlockColumn<'a>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnBlockGranuleStats {
    pub min: Vec<u8>,
    pub max: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnBlockGranuleIndex {
    pub granule_size: u32,
    pub value_width: u32,
    pub granules: Vec<ColumnBlockGranuleStats>,
}

/// Validated min/max entries borrowed directly from a granule-index blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnBlockGranuleIndexView<'a> {
    granule_size: u32,
    value_width: u32,
    entries: &'a [u8],
}

impl ColumnBlockGranuleIndexView<'_> {
    pub fn granule_size(&self) -> u32 {
        self.granule_size
    }

    pub fn value_width(&self) -> u32 {
        self.value_width
    }

    pub fn granule_count(&self) -> usize {
        self.entries.len() / (self.value_width as usize * 2)
    }

    pub fn granules(&self) -> impl ExactSizeIterator<Item = (&[u8], &[u8])> {
        let width = self.value_width as usize;
        self.entries
            .chunks_exact(width * 2)
            .map(move |entry| entry.split_at(width))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnBlockGranuleBloom<'a> {
    pub granule_size: u32,
    pub blooms: Vec<&'a [u8]>,
}

fn le_u16(bytes: &[u8], at: usize) -> u16 {
    u16::from_le_bytes(bytes[at..at + 2].try_into().expect("checked u16"))
}

fn le_u32(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("checked u32"))
}

fn le_u64(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("checked u64"))
}

pub fn column_block_crc32(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

fn write_opt_span(out: &mut Vec<u8>, cursor: &mut u64, slice: &[u8]) {
    let (off, len) = if slice.is_empty() {
        (0u64, 0u64)
    } else {
        (*cursor, slice.len() as u64)
    };
    out.extend_from_slice(&off.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    *cursor += len;
}

pub fn encode_column_block_frame(
    chunk_id: u64,
    schema_ref: u64,
    row_count: u64,
    min_ts_ns: u64,
    max_ts_ns: u64,
    columns: &[ColumnBlockPart<'_>],
) -> Vec<u8> {
    let column_count = columns.len();
    let dir_off = COLUMN_BLOCK_HEADER_LEN;
    let dir_len = column_count * COLUMN_BLOCK_DIR_ENTRY_LEN;
    let streams_off = dir_off + dir_len;
    let sum_len = |f: fn(&ColumnBlockPart<'_>) -> usize| columns.iter().map(f).sum::<usize>();
    let (stream_bytes, granule_bytes, bloom_bytes) = (
        sum_len(|c| c.stream.len()),
        sum_len(|c| c.granule_index.len()),
        sum_len(|c| c.granule_bloom.len()),
    );
    let granule_region_off = streams_off as u64 + stream_bytes as u64;
    let bloom_region_off = granule_region_off + granule_bytes as u64;

    let mut out = Vec::with_capacity(
        streams_off + stream_bytes + granule_bytes + bloom_bytes + COLUMN_BLOCK_FOOTER_LEN,
    );
    out.extend_from_slice(&COLUMN_BLOCK_MAGIC);
    out.extend_from_slice(&COLUMN_BLOCK_VERSION_V1.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    for v in [chunk_id, schema_ref, row_count] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out.extend_from_slice(&(column_count as u32).to_le_bytes());
    out.extend_from_slice(&min_ts_ns.to_le_bytes());
    out.extend_from_slice(&max_ts_ns.to_le_bytes());
    debug_assert_eq!(out.len(), COLUMN_BLOCK_HEADER_LEN);

    let (mut cursor, mut granule_cursor, mut bloom_cursor) =
        (streams_off as u64, granule_region_off, bloom_region_off);
    for col in columns {
        out.extend_from_slice(&col.column_id.to_le_bytes());
        out.push(col.logical_type);
        out.push(col.codec_tag);
        out.extend_from_slice(&cursor.to_le_bytes());
        out.extend_from_slice(&(col.stream.len() as u64).to_le_bytes());
        write_opt_span(&mut out, &mut granule_cursor, col.granule_index);
        write_opt_span(&mut out, &mut bloom_cursor, col.granule_bloom);
        cursor += col.stream.len() as u64;
    }
    debug_assert_eq!(out.len(), streams_off);
    for col in columns {
        out.extend_from_slice(col.stream);
    }
    debug_assert_eq!(out.len() as u64, granule_region_off);
    for col in columns {
        out.extend_from_slice(col.granule_index);
    }
    debug_assert_eq!(out.len() as u64, bloom_region_off);
    for col in columns {
        out.extend_from_slice(col.granule_bloom);
    }

    let crc = column_block_crc32(&out);
    out.extend_from_slice(&(dir_off as u64).to_le_bytes());
    out.extend_from_slice(&(dir_len as u64).to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&COLUMN_BLOCK_MAGIC);
    out
}

pub fn peek_column_block_version(bytes: &[u8]) -> Option<u16> {
    if bytes.len() < COLUMN_BLOCK_HEADER_LEN + COLUMN_BLOCK_FOOTER_LEN
        || bytes[0..4] != COLUMN_BLOCK_MAGIC
    {
        return None;
    }
    Some(le_u16(bytes, 4))
}

pub fn decode_column_block_frame(
    bytes: &[u8],
) -> Result<ColumnBlockFrame<'_>, ColumnBlockFrameError> {
    if bytes.len() < COLUMN_BLOCK_HEADER_LEN + COLUMN_BLOCK_FOOTER_LEN {
        return Err(ColumnBlockFrameError::Truncated);
    }
    let magic: [u8; 4] = bytes[0..4].try_into().expect("header length checked");
    if magic != COLUMN_BLOCK_MAGIC {
        return Err(ColumnBlockFrameError::BadMagic(magic));
    }
    let version = le_u16(bytes, 4);
    if version != COLUMN_BLOCK_VERSION_V1 {
        return Err(ColumnBlockFrameError::UnsupportedVersion(version));
    }

    let footer_start = bytes.len() - COLUMN_BLOCK_FOOTER_LEN;
    let tail_magic: [u8; 4] = bytes[bytes.len() - 4..]
        .try_into()
        .expect("footer length checked");
    if tail_magic != COLUMN_BLOCK_MAGIC {
        return Err(ColumnBlockFrameError::BadTailMagic(tail_magic));
    }
    let dir_off = le_u64(bytes, footer_start) as usize;
    let dir_len = le_u64(bytes, footer_start + 8) as usize;
    let stored_crc = le_u32(bytes, footer_start + 16);
    let actual_crc = column_block_crc32(&bytes[..footer_start]);
    if actual_crc != stored_crc {
        return Err(ColumnBlockFrameError::ChecksumMismatch {
            expected: stored_crc,
            actual: actual_crc,
        });
    }

    let (chunk_id, schema_ref, row_count) =
        (le_u64(bytes, 8), le_u64(bytes, 16), le_u64(bytes, 24));
    let column_count = le_u32(bytes, 32) as usize;
    let (min_ts_ns, max_ts_ns) = (le_u64(bytes, 36), le_u64(bytes, 44));
    if dir_off != COLUMN_BLOCK_HEADER_LEN
        || dir_len != column_count * COLUMN_BLOCK_DIR_ENTRY_LEN
        || dir_off + dir_len > footer_start
    {
        return Err(ColumnBlockFrameError::BadDirectory);
    }

    let mut columns = Vec::with_capacity(column_count);
    for i in 0..column_count {
        let base = dir_off + i * COLUMN_BLOCK_DIR_ENTRY_LEN;
        let stream_off = le_u64(bytes, base + 6) as usize;
        let stream_len = le_u64(bytes, base + 14) as usize;
        let stream_end =
            checked_region_end(stream_off, stream_len, dir_off, dir_len, footer_start)?;
        columns.push(ColumnBlockColumn {
            column_id: le_u32(bytes, base),
            logical_type: bytes[base + 4],
            codec_tag: bytes[base + 5],
            stream: &bytes[stream_off..stream_end],
            granule_index: opt_region(
                bytes,
                le_u64(bytes, base + 22) as usize,
                le_u64(bytes, base + 30) as usize,
                dir_off,
                dir_len,
                footer_start,
            )?,
            granule_bloom: opt_region(
                bytes,
                le_u64(bytes, base + 38) as usize,
                le_u64(bytes, base + 46) as usize,
                dir_off,
                dir_len,
                footer_start,
            )?,
        });
    }
    Ok(ColumnBlockFrame {
        chunk_id,
        schema_ref,
        row_count,
        min_ts_ns,
        max_ts_ns,
        columns,
    })
}

fn opt_region(
    bytes: &[u8],
    off: usize,
    len: usize,
    dir_off: usize,
    dir_len: usize,
    footer_start: usize,
) -> Result<Option<&[u8]>, ColumnBlockFrameError> {
    if len == 0 {
        Ok(None)
    } else {
        let end = checked_region_end(off, len, dir_off, dir_len, footer_start)?;
        Ok(Some(&bytes[off..end]))
    }
}

fn checked_region_end(
    offset: usize,
    len: usize,
    dir_off: usize,
    dir_len: usize,
    footer_start: usize,
) -> Result<usize, ColumnBlockFrameError> {
    let end = offset
        .checked_add(len)
        .ok_or(ColumnBlockFrameError::BadDirectory)?;
    if offset < dir_off + dir_len || end > footer_start {
        return Err(ColumnBlockFrameError::BadDirectory);
    }
    Ok(end)
}

pub fn encode_column_block_granule_index_blob(index: &ColumnBlockGranuleIndex) -> Vec<u8> {
    let mut out = Vec::with_capacity(12 + index.granules.len() * index.value_width as usize * 2);
    for v in [
        index.granule_size,
        index.value_width,
        index.granules.len() as u32,
    ] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    for g in &index.granules {
        out.extend_from_slice(&g.min);
        out.extend_from_slice(&g.max);
    }
    out
}

pub fn decode_column_block_granule_index_view(
    bytes: &[u8],
) -> Result<ColumnBlockGranuleIndexView<'_>, ColumnBlockFrameError> {
    if bytes.len() < 12 {
        return Err(ColumnBlockFrameError::BadDirectory);
    }
    let (granule_size, value_width, count) = (
        le_u32(bytes, 0),
        le_u32(bytes, 4),
        le_u32(bytes, 8) as usize,
    );
    let w = value_width as usize;
    if w == 0 {
        return Err(ColumnBlockFrameError::BadDirectory);
    }
    let need = w
        .checked_mul(2)
        .and_then(|ew| count.checked_mul(ew))
        .and_then(|n| 12usize.checked_add(n))
        .ok_or(ColumnBlockFrameError::BadDirectory)?;
    if bytes.len() < need {
        return Err(ColumnBlockFrameError::BadDirectory);
    }
    Ok(ColumnBlockGranuleIndexView {
        granule_size,
        value_width,
        entries: &bytes[12..need],
    })
}

pub fn decode_column_block_granule_index_blob(
    bytes: &[u8],
) -> Result<ColumnBlockGranuleIndex, ColumnBlockFrameError> {
    let view = decode_column_block_granule_index_view(bytes)?;
    let granules = view
        .granules()
        .map(|(min, max)| ColumnBlockGranuleStats {
            min: min.to_vec(),
            max: max.to_vec(),
        })
        .collect();
    Ok(ColumnBlockGranuleIndex {
        granule_size: view.granule_size(),
        value_width: view.value_width(),
        granules,
    })
}

pub fn encode_column_block_granule_bloom_blob(granule_size: u32, blooms: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + blooms.iter().map(|b| b.len()).sum::<usize>());
    out.extend_from_slice(&granule_size.to_le_bytes());
    out.extend_from_slice(&(blooms.len() as u32).to_le_bytes());
    for bloom in blooms {
        out.extend_from_slice(bloom);
    }
    out
}

pub fn decode_column_block_granule_bloom_blob(
    bytes: &[u8],
) -> Result<ColumnBlockGranuleBloom<'_>, ColumnBlockFrameError> {
    if bytes.len() < 8 {
        return Err(ColumnBlockFrameError::BadDirectory);
    }
    let (granule_size, count) = (le_u32(bytes, 0), le_u32(bytes, 4) as usize);
    let mut blooms = Vec::with_capacity(count);
    let mut cur = 8;
    for _ in 0..count {
        if cur + 4 > bytes.len() {
            return Err(ColumnBlockFrameError::BadDirectory);
        }
        let num_blocks = le_u32(bytes, cur) as usize;
        let end = num_blocks
            .checked_mul(32)
            .and_then(|n| 4usize.checked_add(n))
            .and_then(|len| cur.checked_add(len))
            .ok_or(ColumnBlockFrameError::BadDirectory)?;
        if end > bytes.len() {
            return Err(ColumnBlockFrameError::BadDirectory);
        }
        blooms.push(&bytes[cur..end]);
        cur = end;
    }
    Ok(ColumnBlockGranuleBloom {
        granule_size,
        blooms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_index() -> ColumnBlockGranuleIndex {
        ColumnBlockGranuleIndex {
            granule_size: 128,
            value_width: 2,
            granules: vec![ColumnBlockGranuleStats {
                min: vec![1, 2],
                max: vec![3, 4],
            }],
        }
    }

    #[test]
    fn frame_round_trips_header_directory_and_slices() {
        let (stream, granule, bloom) = (
            b"stream",
            b"granule",
            b"\x01\0\0\0................................",
        );
        let encoded = encode_column_block_frame(
            42,
            7,
            10,
            1,
            99,
            &[ColumnBlockPart {
                column_id: 3,
                logical_type: 2,
                codec_tag: 4,
                stream,
                granule_index: granule,
                granule_bloom: bloom,
            }],
        );
        assert_eq!(
            peek_column_block_version(&encoded),
            Some(COLUMN_BLOCK_VERSION_V1)
        );
        let decoded = decode_column_block_frame(&encoded).unwrap();
        assert_eq!((decoded.chunk_id, decoded.columns[0].column_id), (42, 3));
        assert_eq!(decoded.columns[0].stream, stream);
        assert_eq!(decoded.columns[0].granule_index, Some(&granule[..]));
        assert_eq!(decoded.columns[0].granule_bloom, Some(&bloom[..]));
    }

    #[test]
    fn frame_rejects_checksum_mismatch() {
        let mut encoded = encode_column_block_frame(1, 0, 0, 0, 0, &[]);
        encoded[COLUMN_BLOCK_HEADER_LEN - 1] ^= 0xFF;
        assert!(matches!(
            decode_column_block_frame(&encoded),
            Err(ColumnBlockFrameError::ChecksumMismatch { .. })
        ));
    }

    #[test]
    fn granule_index_blob_round_trips() {
        let index = sample_index();
        assert_eq!(
            decode_column_block_granule_index_blob(&encode_column_block_granule_index_blob(&index))
                .unwrap(),
            index
        );
    }

    #[test]
    fn granule_index_view_borrows_entries_and_rejects_bad_lengths() {
        let index = sample_index();
        let encoded = encode_column_block_granule_index_blob(&index);
        let view = decode_column_block_granule_index_view(&encoded).expect("borrowed index");
        assert_eq!(
            (
                view.granule_size(),
                view.value_width(),
                view.granule_count()
            ),
            (128, 2, 1)
        );
        let (min, max) = view.granules().next().expect("one entry");
        assert_eq!(
            (min, max),
            (
                index.granules[0].min.as_slice(),
                index.granules[0].max.as_slice()
            )
        );
        assert_eq!(
            (min.as_ptr(), max.as_ptr()),
            (encoded[12..].as_ptr(), encoded[14..].as_ptr())
        );
        for length in 0..encoded.len() {
            assert!(decode_column_block_granule_index_view(&encoded[..length]).is_err());
        }
        let mut invalid = encoded.clone();
        invalid[4..8].copy_from_slice(&0u32.to_le_bytes());
        assert!(decode_column_block_granule_index_view(&invalid).is_err());
        invalid[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        invalid[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_column_block_granule_index_view(&invalid).is_err());

        let empty = encode_column_block_granule_index_blob(&ColumnBlockGranuleIndex {
            granule_size: 128,
            value_width: 8,
            granules: Vec::new(),
        });
        let view = decode_column_block_granule_index_view(&empty).expect("empty index");
        assert_eq!((view.granule_count(), view.granules().count()), (0, 0));
    }

    #[test]
    fn granule_bloom_blob_slices_each_bloom_payload() {
        let mut one = vec![0u8; 36];
        one[0] = 1;
        let encoded = encode_column_block_granule_bloom_blob(64, &[&one[..]]);
        let decoded = decode_column_block_granule_bloom_blob(&encoded).unwrap();
        assert_eq!((decoded.granule_size, decoded.blooms), (64, vec![&one[..]]));
    }
}
