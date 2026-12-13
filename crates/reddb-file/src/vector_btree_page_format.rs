//! On-disk page format for the vector B-tree large-value path.
//!
//! Self-contained format module: knows nothing about pagers, MVCC, or
//! the overflow chain. Subsequent slices wire this format into the
//! engine; this slice lands the format itself with round-trip and v1
//! backward-read coverage.
//!
//! Two changes relative to v1:
//!
//! 1. **`PageType::Overflow`** so deserialisation can tell overflow
//!    pages from leaf / internal / free pages.
//! 2. **Two leaf-cell flag bits** — `pointer` (vs inline) and
//!    `compressed` (vs raw) — encoding the four shapes the read path
//!    must dispatch on:
//!      - inline + raw    → bytes-as-stored
//!      - inline + compressed → decode then return
//!      - pointer + raw   → follow pointer then return
//!      - pointer + compressed → follow pointer then decode
//!
//! V1 cells have no flag byte. The loader infers `(inline, raw)` for
//! every v1 cell so existing files keep reading byte-identically.
//! New writes always emit v2.
//!
//! The version is exposed as a constant — callers must read it from
//! [`FORMAT_VERSION`] / [`FORMAT_VERSION_V1`] rather than hard-coding.

pub use crate::file_format::{
    VECTOR_BTREE_FORMAT_VERSION as FORMAT_VERSION,
    VECTOR_BTREE_FORMAT_VERSION_V1 as FORMAT_VERSION_V1,
    VECTOR_BTREE_FORMAT_VERSION_V2 as FORMAT_VERSION_V2,
};

/// Size of an encoded page header in bytes.
pub const PAGE_HEADER_SIZE: usize = 5;

/// Cell flag byte layout for v2 leaf cells. Bit 0 = pointer, bit 1 =
/// compressed. Higher bits are reserved and must be zero on disk —
/// the decoder rejects unknown bits so a future format extension
/// fails loudly instead of being silently misread.
const FLAG_POINTER: u8 = 0b0000_0001;
const FLAG_COMPRESSED: u8 = 0b0000_0010;
const FLAG_RESERVED_MASK: u8 = !(FLAG_POINTER | FLAG_COMPRESSED);

/// Type of a vector B-tree page. The byte encoding is part of the
/// stable on-disk contract — do not reorder existing variants.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PageType {
    /// Free page available for allocation.
    Free = 0,
    /// Leaf page holding key-value cells.
    Leaf = 1,
    /// Internal (interior) page holding routing keys.
    Internal = 2,
    /// Overflow page — continuation of a spilled large value.
    /// Added in v2 so the engine can dispatch on page type without
    /// touching the cell payload.
    Overflow = 3,
}

impl PageType {
    /// Decode a page-type byte. Unknown bytes are rejected so format
    /// drift fails loudly at read time.
    pub fn from_byte(b: u8) -> Result<Self, PageFormatError> {
        match b {
            0 => Ok(PageType::Free),
            1 => Ok(PageType::Leaf),
            2 => Ok(PageType::Internal),
            3 => Ok(PageType::Overflow),
            other => Err(PageFormatError::UnknownPageType(other)),
        }
    }

    /// Encode as the on-disk byte.
    #[inline]
    pub fn to_byte(self) -> u8 {
        self as u8
    }
}

/// Leaf-cell flag bits. Each bit is independent — the four
/// combinations describe how the read path interprets the payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LeafCellFlags {
    /// `true` → payload is a pointer to an overflow chain head.
    /// `false` → payload bytes live in the cell.
    pub is_pointer: bool,
    /// `true` → payload (or what the pointer resolves to) is
    /// compressed and must be decoded before return.
    pub is_compressed: bool,
}

impl LeafCellFlags {
    /// `(inline, raw)` — the v1-equivalent shape. Used as the
    /// inferred flag for every cell read out of a v1 page.
    pub const INLINE_RAW: Self = LeafCellFlags {
        is_pointer: false,
        is_compressed: false,
    };

    /// Encode the flag bits as the on-disk byte.
    pub fn to_byte(self) -> u8 {
        let mut b = 0u8;
        if self.is_pointer {
            b |= FLAG_POINTER;
        }
        if self.is_compressed {
            b |= FLAG_COMPRESSED;
        }
        b
    }

    /// Decode a flag byte. Reserved bits must be zero — non-zero
    /// reserved bits indicate format drift and are rejected.
    pub fn from_byte(b: u8) -> Result<Self, PageFormatError> {
        if b & FLAG_RESERVED_MASK != 0 {
            return Err(PageFormatError::UnknownCellFlags(b));
        }
        Ok(LeafCellFlags {
            is_pointer: b & FLAG_POINTER != 0,
            is_compressed: b & FLAG_COMPRESSED != 0,
        })
    }
}

/// Decoded page header. Encoded on disk as
/// `[version: u16 LE, page_type: u8, cell_count: u16 LE]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageHeader {
    pub version: u16,
    pub page_type: PageType,
    pub cell_count: u16,
}

impl PageHeader {
    /// Build a fresh header at the current format version.
    pub fn new(page_type: PageType, cell_count: u16) -> Self {
        Self {
            version: FORMAT_VERSION,
            page_type,
            cell_count,
        }
    }

    /// Serialise into the first [`PAGE_HEADER_SIZE`] bytes of `out`.
    pub fn encode(&self, out: &mut [u8]) -> Result<(), PageFormatError> {
        if out.len() < PAGE_HEADER_SIZE {
            return Err(PageFormatError::ShortBuffer {
                need: PAGE_HEADER_SIZE,
                got: out.len(),
            });
        }
        out[0..2].copy_from_slice(&self.version.to_le_bytes());
        out[2] = self.page_type.to_byte();
        out[3..5].copy_from_slice(&self.cell_count.to_le_bytes());
        Ok(())
    }

    /// Parse the first [`PAGE_HEADER_SIZE`] bytes of `bytes`. Versions
    /// newer than [`FORMAT_VERSION`] are rejected — we never silently
    /// read a format we cannot write.
    pub fn decode(bytes: &[u8]) -> Result<Self, PageFormatError> {
        if bytes.len() < PAGE_HEADER_SIZE {
            return Err(PageFormatError::ShortBuffer {
                need: PAGE_HEADER_SIZE,
                got: bytes.len(),
            });
        }
        let version = u16::from_le_bytes([bytes[0], bytes[1]]);
        if version == 0 || version > FORMAT_VERSION {
            return Err(PageFormatError::UnsupportedVersion(version));
        }
        let page_type = PageType::from_byte(bytes[2])?;
        let cell_count = u16::from_le_bytes([bytes[3], bytes[4]]);
        Ok(Self {
            version,
            page_type,
            cell_count,
        })
    }
}

/// View of a decoded leaf cell. The payload slice borrows from the
/// underlying buffer so decode is allocation-free; callers materialise
/// (e.g. follow pointer + decompress) downstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeafCell<'a> {
    pub flags: LeafCellFlags,
    pub key: &'a [u8],
    pub payload: &'a [u8],
}

/// Encode a v2 leaf cell into `out`. Format:
/// `[flags: u8, key_len: u16 LE, payload_len: u32 LE, key, payload]`.
pub fn encode_leaf_cell_v2(
    flags: LeafCellFlags,
    key: &[u8],
    payload: &[u8],
    out: &mut Vec<u8>,
) -> Result<(), PageFormatError> {
    encode_leaf_cell_inner(Some(flags), key, payload, out)
}

/// Encode a v1 leaf cell into `out`. Format:
/// `[key_len: u16 LE, payload_len: u32 LE, key, payload]` — no flag
/// byte. Only used by tests that build legacy fixtures; production
/// writes always go through [`encode_leaf_cell_v2`].
pub fn encode_leaf_cell_v1(
    key: &[u8],
    payload: &[u8],
    out: &mut Vec<u8>,
) -> Result<(), PageFormatError> {
    encode_leaf_cell_inner(None, key, payload, out)
}

fn encode_leaf_cell_inner(
    flags: Option<LeafCellFlags>,
    key: &[u8],
    payload: &[u8],
    out: &mut Vec<u8>,
) -> Result<(), PageFormatError> {
    if key.len() > u16::MAX as usize {
        return Err(PageFormatError::FieldTooLarge {
            field: "key",
            len: key.len(),
        });
    }
    if payload.len() > u32::MAX as usize {
        return Err(PageFormatError::FieldTooLarge {
            field: "payload",
            len: payload.len(),
        });
    }
    out.reserve(usize::from(flags.is_some()) + 6 + key.len() + payload.len());
    if let Some(f) = flags {
        out.push(f.to_byte());
    }
    out.extend_from_slice(&(key.len() as u16).to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(payload);
    Ok(())
}

/// Decode one leaf cell from the head of `bytes`, dispatching on
/// `version`. Returns the decoded cell and the number of bytes
/// consumed so callers can walk a packed cell stream.
///
/// For [`FORMAT_VERSION_V1`] there is no flag byte; the cell is
/// reported with [`LeafCellFlags::INLINE_RAW`] and the payload bytes
/// are returned byte-identically — that is the v1 read-compat
/// contract.
pub fn decode_leaf_cell(
    version: u16,
    bytes: &[u8],
) -> Result<(LeafCell<'_>, usize), PageFormatError> {
    let header_len = match version {
        FORMAT_VERSION_V1 => 6,
        FORMAT_VERSION_V2 => 7,
        other => return Err(PageFormatError::UnsupportedVersion(other)),
    };
    if bytes.len() < header_len {
        return Err(PageFormatError::TruncatedCell);
    }
    let flags = if version == FORMAT_VERSION_V2 {
        LeafCellFlags::from_byte(bytes[0])?
    } else {
        LeafCellFlags::INLINE_RAW
    };
    let off = header_len - 6;
    let key_len = u16::from_le_bytes([bytes[off], bytes[off + 1]]) as usize;
    let payload_len = u32::from_le_bytes([
        bytes[off + 2],
        bytes[off + 3],
        bytes[off + 4],
        bytes[off + 5],
    ]) as usize;
    let total = header_len
        .checked_add(key_len)
        .and_then(|n| n.checked_add(payload_len))
        .ok_or(PageFormatError::TruncatedCell)?;
    if bytes.len() < total {
        return Err(PageFormatError::TruncatedCell);
    }
    let key = &bytes[header_len..header_len + key_len];
    let payload = &bytes[header_len + key_len..total];
    Ok((
        LeafCell {
            flags,
            key,
            payload,
        },
        total,
    ))
}

/// Errors returned by the page-format codec.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum PageFormatError {
    #[error("unknown page type byte: {0}")]
    UnknownPageType(u8),
    #[error("unknown leaf-cell flag bits: 0b{0:08b}")]
    UnknownCellFlags(u8),
    #[error("unsupported page format version: {0}")]
    UnsupportedVersion(u16),
    #[error("buffer too small: need {need} bytes, got {got}")]
    ShortBuffer { need: usize, got: usize },
    #[error("leaf cell truncated")]
    TruncatedCell,
    #[error("{field} length {len} exceeds on-disk encoding limit")]
    FieldTooLarge { field: &'static str, len: usize },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_version_constant_is_v2() {
        assert_eq!(
            (FORMAT_VERSION, FORMAT_VERSION_V1, FORMAT_VERSION_V2),
            (2, 1, 2)
        );
    }

    #[test]
    fn page_header_round_trips_overflow_type() {
        let header = PageHeader::new(PageType::Overflow, 0);
        let mut buf = [0u8; PAGE_HEADER_SIZE];
        header.encode(&mut buf).expect("encode");
        let decoded = PageHeader::decode(&buf).expect("decode");
        assert_eq!(decoded, header);
        assert_eq!(
            (decoded.page_type, decoded.version),
            (PageType::Overflow, FORMAT_VERSION_V2)
        );
    }

    #[test]
    fn page_header_round_trips_every_type() {
        for pt in [
            PageType::Free,
            PageType::Leaf,
            PageType::Internal,
            PageType::Overflow,
        ] {
            let mut buf = [0u8; PAGE_HEADER_SIZE];
            PageHeader::new(pt, 42).encode(&mut buf).unwrap();
            let decoded = PageHeader::decode(&buf).unwrap();
            assert_eq!((decoded.page_type, decoded.cell_count), (pt, 42));
        }
    }

    #[test]
    fn page_header_rejects_unknown_type_byte() {
        let mut buf = [0u8; PAGE_HEADER_SIZE];
        buf[0..2].copy_from_slice(&FORMAT_VERSION_V2.to_le_bytes());
        buf[2] = 99;
        assert_eq!(
            PageHeader::decode(&buf).unwrap_err(),
            PageFormatError::UnknownPageType(99)
        );
    }

    #[test]
    fn page_header_rejects_version_newer_than_known() {
        let mut buf = [0u8; PAGE_HEADER_SIZE];
        buf[0..2].copy_from_slice(&7u16.to_le_bytes());
        buf[2] = PageType::Leaf.to_byte();
        assert_eq!(
            PageHeader::decode(&buf).unwrap_err(),
            PageFormatError::UnsupportedVersion(7)
        );
    }

    #[test]
    fn page_header_rejects_version_zero() {
        let mut buf = [0u8; PAGE_HEADER_SIZE];
        buf[2] = PageType::Leaf.to_byte();
        assert_eq!(
            PageHeader::decode(&buf).unwrap_err(),
            PageFormatError::UnsupportedVersion(0)
        );
    }

    #[test]
    fn page_header_decode_rejects_short_buffer() {
        assert!(matches!(
            PageHeader::decode(&[0u8; PAGE_HEADER_SIZE - 1]),
            Err(PageFormatError::ShortBuffer { .. })
        ));
    }

    #[test]
    fn leaf_cell_flags_byte_round_trip() {
        for is_pointer in [false, true] {
            for is_compressed in [false, true] {
                let flags = LeafCellFlags {
                    is_pointer,
                    is_compressed,
                };
                assert_eq!(LeafCellFlags::from_byte(flags.to_byte()).unwrap(), flags);
            }
        }
    }

    #[test]
    fn leaf_cell_flags_reject_reserved_bits() {
        for reserved in [0b0000_0100u8, 0b1000_0000, 0xFF] {
            assert_eq!(
                LeafCellFlags::from_byte(reserved).unwrap_err(),
                PageFormatError::UnknownCellFlags(reserved)
            );
        }
    }

    #[test]
    fn all_four_leaf_cell_shapes_round_trip() {
        let (key, payload) = (
            b"vec:42".as_slice(),
            b"\xDE\xAD\xBE\xEF\x00\x01\x02\x03".as_slice(),
        );
        for is_pointer in [false, true] {
            for is_compressed in [false, true] {
                let flags = LeafCellFlags {
                    is_pointer,
                    is_compressed,
                };
                let mut buf = Vec::new();
                encode_leaf_cell_v2(flags, key, payload, &mut buf).unwrap();
                let (cell, consumed) = decode_leaf_cell(FORMAT_VERSION_V2, &buf).unwrap();
                assert_eq!(consumed, buf.len());
                assert_eq!((cell.flags, cell.key, cell.payload), (flags, key, payload));
            }
        }
    }

    #[test]
    fn v1_cell_reads_as_inline_raw() {
        let (key, payload) = (b"legacy-key".as_slice(), b"\x00\xFF\x10\x20\x30".as_slice());
        let mut buf = Vec::new();
        encode_leaf_cell_v1(key, payload, &mut buf).unwrap();
        let (cell, consumed) = decode_leaf_cell(FORMAT_VERSION_V1, &buf).unwrap();
        assert_eq!(consumed, buf.len());
        assert_eq!(cell.flags, LeafCellFlags::INLINE_RAW);
        assert!(!cell.flags.is_pointer && !cell.flags.is_compressed);
        assert_eq!((cell.key, cell.payload), (key, payload));
    }

    #[test]
    fn v1_stream_of_cells_decodes_byte_identically() {
        let cells: Vec<(&[u8], &[u8])> = vec![
            (b"k0", b"v0"),
            (b"k1", b"\x00\x01\x02"),
            (b"", b"empty-key"),
            (b"large", &[0xABu8; 300][..]),
        ];
        let mut buf = Vec::new();
        for (k, v) in &cells {
            encode_leaf_cell_v1(k, v, &mut buf).unwrap();
        }
        let mut cursor = 0;
        for (k, v) in &cells {
            let (cell, n) = decode_leaf_cell(FORMAT_VERSION_V1, &buf[cursor..]).unwrap();
            assert_eq!(
                (cell.flags, cell.key, cell.payload),
                (LeafCellFlags::INLINE_RAW, *k, *v)
            );
            cursor += n;
        }
        assert_eq!(cursor, buf.len());
    }

    #[test]
    fn freshly_created_page_writes_v2_header() {
        let header = PageHeader::new(PageType::Leaf, 0);
        assert_eq!(header.version, FORMAT_VERSION_V2);
        let mut buf = [0u8; PAGE_HEADER_SIZE];
        header.encode(&mut buf).unwrap();
        assert_eq!(u16::from_le_bytes([buf[0], buf[1]]), FORMAT_VERSION_V2);
    }

    #[test]
    fn v1_page_still_reads_after_partial_rewrites_in_place() {
        let originals = [
            (b"orig-a".as_slice(), b"value-a".as_slice()),
            (b"orig-b", b"value-b"),
            (b"orig-c", b"value-c"),
        ];
        let mut page = vec![0u8; PAGE_HEADER_SIZE];
        PageHeader {
            version: FORMAT_VERSION_V1,
            page_type: PageType::Leaf,
            cell_count: 3,
        }
        .encode(&mut page)
        .unwrap();
        let mut offsets = Vec::new();
        for (k, v) in originals {
            offsets.push(page.len());
            encode_leaf_cell_v1(k, v, &mut page).unwrap();
        }
        let new_value = b"VALUE-B";
        assert_eq!(new_value.len(), originals[1].1.len());
        let start = offsets[1] + 6 + originals[1].0.len();
        page[start..start + new_value.len()].copy_from_slice(new_value);

        let header = PageHeader::decode(&page[..PAGE_HEADER_SIZE]).unwrap();
        assert_eq!(header.version, FORMAT_VERSION_V1);
        let mut cursor = PAGE_HEADER_SIZE;
        for (k, v) in [
            (originals[0].0, originals[0].1),
            (originals[1].0, new_value.as_slice()),
            (originals[2].0, originals[2].1),
        ] {
            let (cell, n) = decode_leaf_cell(header.version, &page[cursor..]).unwrap();
            assert_eq!(
                (cell.flags, cell.key, cell.payload),
                (LeafCellFlags::INLINE_RAW, k, v)
            );
            cursor += n;
        }
        assert_eq!(cursor, page.len());
    }

    #[test]
    fn page_type_byte_values_are_stable() {
        for (pt, byte) in [
            (PageType::Free, 0),
            (PageType::Leaf, 1),
            (PageType::Internal, 2),
            (PageType::Overflow, 3),
        ] {
            assert_eq!(pt.to_byte(), byte);
        }
    }

    #[test]
    fn decode_leaf_cell_rejects_truncation() {
        let mut buf = Vec::new();
        encode_leaf_cell_v2(LeafCellFlags::INLINE_RAW, b"abc", b"xyz", &mut buf).unwrap();
        for trunc in 0..buf.len() {
            assert_eq!(
                decode_leaf_cell(FORMAT_VERSION_V2, &buf[..trunc]).unwrap_err(),
                PageFormatError::TruncatedCell,
                "truncation at {trunc}"
            );
        }
    }

    #[test]
    fn decode_leaf_cell_unknown_version_rejected() {
        assert_eq!(
            decode_leaf_cell(99, &[0u8; 16]).unwrap_err(),
            PageFormatError::UnsupportedVersion(99)
        );
    }

    #[test]
    fn encoded_v2_cell_has_flag_byte_then_v1_layout() {
        let (mut v2, mut v1) = (Vec::new(), Vec::new());
        encode_leaf_cell_v2(
            LeafCellFlags {
                is_pointer: true,
                is_compressed: false,
            },
            b"k",
            b"p",
            &mut v2,
        )
        .unwrap();
        encode_leaf_cell_v1(b"k", b"p", &mut v1).unwrap();
        assert_eq!(v2[0], FLAG_POINTER);
        assert_eq!(&v2[1..], &v1[..]);
    }
}
