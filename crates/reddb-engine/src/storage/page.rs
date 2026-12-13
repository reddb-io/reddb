//! Page structure for RedDB storage engine
//!
//! A page is the fundamental unit of storage (16KB aligned for efficient I/O).
//! Each page has a fixed header followed by type-specific content.
//!
//! # Page Layout (16384 bytes)
//!
//! ```text
//! ┌───────────────────────────────────────────────────────────┐
//! │ PageHeader (32 bytes)                                     │
//! ├───────────────────────────────────────────────────────────┤
//! │ Cell Pointer Array (grows downward from header)           │
//! │ [u16, u16, u16, ...]                                      │
//! ├───────────────────────────────────────────────────────────┤
//! │ Free Space (unallocated)                                  │
//! │                                                           │
//! ├───────────────────────────────────────────────────────────┤
//! │ Cell Content Area (grows upward from bottom)              │
//! │ [Cell N] [Cell N-1] ... [Cell 1]                          │
//! └───────────────────────────────────────────────────────────┘
//! ```
//!
//! # References
//!
//! - Turso `core/storage/pager.rs:136-152` - PageInner struct
//! - Turso `core/storage/btree.rs:54-102` - B-tree page header offsets
//! - Turso `core/storage/sqlite3_ondisk.rs` - PageType definitions

use super::crc32::crc32;

/// Page size in bytes (16KB, matching InnoDB's default for higher B-tree fanout)
pub use reddb_file::PAGED_PAGE_SIZE as PAGE_SIZE;

/// Header size in bytes
pub use reddb_file::PAGED_PAGE_HEADER_SIZE as HEADER_SIZE;

/// Content area size (page minus header)
pub const CONTENT_SIZE: usize = PAGE_SIZE - HEADER_SIZE;

/// Maximum number of cells per page (limited by cell pointer array)
pub const MAX_CELLS: usize = (CONTENT_SIZE - 4) / 6; // ~2724 cells

pub use reddb_file::{PAGE_FILE_MAGIC as MAGIC_BYTES, PAGE_FILE_VERSION as DB_VERSION};

/// Page type enumeration
///
/// Based on Turso `core/storage/sqlite3_ondisk.rs` PageType definitions.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageType {
    /// Free page (available for allocation)
    Free = 0,
    /// B-tree leaf page (contains key-value pairs)
    BTreeLeaf = 1,
    /// B-tree interior page (contains keys and child pointers)
    BTreeInterior = 2,
    /// Overflow page (continuation of large values)
    Overflow = 3,
    /// Vector data page (dense vector storage)
    Vector = 4,
    /// Freelist trunk page (tracks free pages)
    FreelistTrunk = 5,
    /// Database header page (page 0)
    Header = 6,
    /// Graph node page (packed node records)
    GraphNode = 7,
    /// Graph edge page (packed edge records)
    GraphEdge = 8,
    /// Graph adjacency list page (outgoing edges per node)
    GraphAdjacency = 9,
    /// Graph metadata page (statistics, index roots)
    GraphMeta = 10,
    /// Native physical metadata page (engine-published auxiliary state)
    NativeMeta = 11,
    /// Encrypted auth vault page (users, API keys, bootstrap state)
    Vault = 12,
    /// Sealed hypertable chunk in columnar form — carries one `RDCC`
    /// column block (header + per-column ZSTD streams + footer). Written
    /// by the columnar chunk-seal path (PRD #850, Phase 1). A trailing
    /// variant: old engines never wrote 13, so its presence is itself a
    /// columnar discriminant gated by the page `format_version`.
    ColumnBlock = 13,
}

impl PageType {
    /// Convert from u8
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Free),
            1 => Some(Self::BTreeLeaf),
            2 => Some(Self::BTreeInterior),
            3 => Some(Self::Overflow),
            4 => Some(Self::Vector),
            5 => Some(Self::FreelistTrunk),
            6 => Some(Self::Header),
            7 => Some(Self::GraphNode),
            8 => Some(Self::GraphEdge),
            9 => Some(Self::GraphAdjacency),
            10 => Some(Self::GraphMeta),
            11 => Some(Self::NativeMeta),
            12 => Some(Self::Vault),
            13 => Some(Self::ColumnBlock),
            _ => None,
        }
    }
}

/// Coordinate of a stored block within the page file — the page that
/// holds it plus the `[offset, offset + length)` byte window inside that
/// page's content area. Introduced for `ChunkMeta.columnar_page` (the
/// columnar-vs-row migration discriminant, PRD #850 Phase 1): a sealed
/// chunk records where its `RDCC` [`PageType::ColumnBlock`] block lives so
/// reads decode the columnar form, while `None` means a legacy row-stored
/// chunk served by the entity path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageLocation {
    /// Page id holding the block.
    pub page_id: u32,
    /// Byte offset of the block within that page's content area.
    pub offset: u32,
    /// Byte length of the block.
    pub length: u32,
}

impl PageLocation {
    pub fn new(page_id: u32, offset: u32, length: u32) -> Self {
        Self {
            page_id,
            offset,
            length,
        }
    }
}

/// Page flags (bitfield)
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageFlag {
    /// Page has been modified
    Dirty = 0x01,
    /// Page is locked for writing
    Locked = 0x02,
    /// Page data is loaded in memory
    Loaded = 0x04,
    /// Page is pinned in cache (cannot be evicted)
    Pinned = 0x08,
    /// Page content is encrypted
    Encrypted = 0x10,
}

/// Page header structure (32 bytes)
///
/// Layout:
/// ```text
/// Offset  Size  Field
/// ------  ----  -----
///   0      1    page_type
///   1      1    flags
///   2      2    cell_count
///   4      2    free_start (offset to first free byte in cell pointer array)
///   6      2    free_end (offset to first free byte before cell content)
///   8      4    page_id
///  12      4    parent_id (0 for root)
///  16      4    right_child (for interior nodes, 0 otherwise)
///  20      8    lsn (Log Sequence Number for WAL)
///  28      4    checksum (CRC32 of content)
/// ```
#[derive(Debug, Clone, Copy)]
pub struct PageHeader {
    /// Type of this page
    pub page_type: PageType,
    /// Page flags (dirty, locked, etc.)
    pub flags: u8,
    /// Number of cells on this page
    pub cell_count: u16,
    /// Offset to start of free space (cell pointer array end)
    pub free_start: u16,
    /// Offset to end of free space (cell content start)
    pub free_end: u16,
    /// Unique page identifier
    pub page_id: u32,
    /// Parent page ID (0 for root or orphan)
    pub parent_id: u32,
    /// Right-most child page (interior nodes only)
    pub right_child: u32,
    /// Log Sequence Number (for WAL ordering)
    pub lsn: u64,
    /// CRC32 checksum of page content
    pub checksum: u32,
}

impl PageHeader {
    /// Create a new header for an empty page
    pub fn new(page_type: PageType, page_id: u32) -> Self {
        Self {
            page_type,
            flags: 0,
            cell_count: 0,
            free_start: HEADER_SIZE as u16,
            free_end: PAGE_SIZE as u16,
            page_id,
            parent_id: 0,
            right_child: 0,
            lsn: 0,
            checksum: 0,
        }
    }

    /// Serialize header to bytes
    pub fn to_bytes(&self) -> [u8; HEADER_SIZE] {
        reddb_file::encode_paged_page_header(&reddb_file::PagedPageHeader {
            page_type: self.page_type as u8,
            flags: self.flags,
            cell_count: self.cell_count,
            free_start: self.free_start,
            free_end: self.free_end,
            page_id: self.page_id,
            parent_id: self.parent_id,
            right_child: self.right_child,
            lsn: self.lsn,
            checksum: self.checksum,
        })
    }

    /// Deserialize header from bytes
    pub fn from_bytes(buf: &[u8; HEADER_SIZE]) -> Result<Self, PageError> {
        let raw = reddb_file::decode_paged_page_header(buf);
        let page_type =
            PageType::from_u8(raw.page_type).ok_or(PageError::InvalidPageType(raw.page_type))?;

        Ok(Self {
            page_type,
            flags: raw.flags,
            cell_count: raw.cell_count,
            free_start: raw.free_start,
            free_end: raw.free_end,
            page_id: raw.page_id,
            parent_id: raw.parent_id,
            right_child: raw.right_child,
            lsn: raw.lsn,
            checksum: raw.checksum,
        })
    }

    /// Check if page has specific flag
    #[inline]
    pub fn has_flag(&self, flag: PageFlag) -> bool {
        self.flags & (flag as u8) != 0
    }

    /// Set a flag
    #[inline]
    pub fn set_flag(&mut self, flag: PageFlag) {
        self.flags |= flag as u8;
    }

    /// Clear a flag
    #[inline]
    pub fn clear_flag(&mut self, flag: PageFlag) {
        self.flags &= !(flag as u8);
    }

    /// Calculate free space available for new cells
    #[inline]
    pub fn free_space(&self) -> usize {
        if self.free_end <= self.free_start {
            0
        } else {
            (self.free_end - self.free_start) as usize
        }
    }
}

/// Page error types
#[derive(Debug, Clone, thiserror::Error)]
pub enum PageError {
    /// Invalid page type byte
    #[error("Invalid page type: {0}")]
    InvalidPageType(u8),
    /// Page checksum mismatch (corruption detected)
    #[error("Checksum mismatch: expected 0x{:08X}, got 0x{:08X}", expected, actual)]
    ChecksumMismatch { expected: u32, actual: u32 },
    /// Invalid page size
    #[error("Invalid page size: {} (expected {})", .0, PAGE_SIZE)]
    InvalidSize(usize),
    /// Page is full
    #[error("Page is full")]
    PageFull,
    /// Cell index out of bounds
    #[error("Cell index {0} out of bounds")]
    CellOutOfBounds(usize),
    /// Invalid cell pointer
    #[error("Invalid cell pointer: {0}")]
    InvalidCellPointer(u16),
    /// Overflow required for large value
    #[error("Value too large, overflow page required")]
    OverflowRequired,
}

/// A 16 KiB page with header and content
///
/// This is the core data structure for the storage engine.
#[derive(Clone)]
pub struct Page {
    // Several pages can be live across nested B-tree calls. Keep their
    // buffers off the ESP-IDF task stack, where they can exhaust it on INSERT.
    #[cfg(target_os = "espidf")]
    data: Box<[u8; PAGE_SIZE]>,
    #[cfg(not(target_os = "espidf"))]
    data: [u8; PAGE_SIZE],
}

#[path = "page/impl.rs"]
mod page_impl;
impl Default for Page {
    fn default() -> Self {
        Self::new(PageType::Free, 0)
    }
}

impl std::fmt::Debug for Page {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Ok(header) = self.header() {
            f.debug_struct("Page")
                .field("page_type", &header.page_type)
                .field("page_id", &header.page_id)
                .field("cell_count", &header.cell_count)
                .field("free_space", &header.free_space())
                .field("lsn", &header.lsn)
                .finish()
        } else {
            f.debug_struct("Page")
                .field("data", &"[invalid header]")
                .finish()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leaf(id: u32) -> Page {
        Page::new(PageType::BTreeLeaf, id)
    }

    #[test]
    fn test_page_header_roundtrip() {
        let h = PageHeader {
            page_type: PageType::BTreeLeaf,
            flags: 0x05,
            cell_count: 42,
            free_start: 100,
            free_end: 4000,
            page_id: 12345,
            parent_id: 99,
            right_child: 0,
            lsn: 0xDEADBEEF,
            checksum: 0x12345678,
        };
        let d = PageHeader::from_bytes(&h.to_bytes()).unwrap();
        assert_eq!(
            (
                d.page_type,
                d.flags,
                d.cell_count,
                d.free_start,
                d.free_end,
                d.page_id,
                d.parent_id,
                d.right_child,
                d.lsn,
                d.checksum
            ),
            (
                h.page_type,
                h.flags,
                h.cell_count,
                h.free_start,
                h.free_end,
                h.page_id,
                h.parent_id,
                h.right_child,
                h.lsn,
                h.checksum
            )
        );
    }

    #[test]
    fn test_page_new() {
        let h = leaf(42).header().unwrap();
        assert_eq!(
            (
                h.page_type,
                h.page_id,
                h.cell_count,
                h.free_start,
                h.free_end
            ),
            (
                PageType::BTreeLeaf,
                42,
                0,
                HEADER_SIZE as u16,
                PAGE_SIZE as u16
            )
        );
    }

    #[test]
    fn test_page_checksum() {
        let mut page = leaf(1);
        page.update_checksum();
        assert!(page.verify_checksum().is_ok());
        page.data[100] ^= 0xFF;
        assert!(page.verify_checksum().is_err());
    }

    #[test]
    fn test_page_insert_cell() {
        let mut page = leaf(1);
        assert_eq!(page.insert_cell(b"hello", b"world").unwrap(), 0);
        assert_eq!(page.cell_count(), 1);
        assert_eq!(
            page.read_cell(0).unwrap(),
            (b"hello".to_vec(), b"world".to_vec())
        );
    }

    #[test]
    fn test_page_multiple_cells() {
        let mut page = leaf(1);
        for i in 0..10 {
            page.insert_cell(
                format!("key{i:03}").as_bytes(),
                format!("value{i}").as_bytes(),
            )
            .unwrap();
        }
        assert_eq!(page.cell_count(), 10);
        for i in 0..10 {
            assert_eq!(
                page.read_cell(i).unwrap(),
                (
                    format!("key{i:03}").into_bytes(),
                    format!("value{i}").into_bytes()
                )
            );
        }
    }

    #[test]
    fn test_page_search_key() {
        let mut page = leaf(1);
        for i in [10, 20, 30, 40, 50] {
            page.insert_cell(format!("{i:03}").as_bytes(), b"v")
                .unwrap();
        }
        for (k, expected) in [
            (b"020", Ok(1)),
            (b"040", Ok(3)),
            (b"015", Err(1)),
            (b"000", Err(0)),
            (b"060", Err(5)),
        ] {
            assert_eq!(page.search_key(k), expected);
        }
    }

    #[test]
    fn test_page_full() {
        let mut page = leaf(1);
        let large_value = vec![0xAB; 500];
        let mut count = 0;
        loop {
            match page.insert_cell(format!("key{count:05}").as_bytes(), &large_value) {
                Ok(_) => count += 1,
                Err(PageError::PageFull) => break,
                Err(e) => panic!("Unexpected error: {e:?}"),
            }
        }
        assert!(count > 0 && count < 40);
    }

    #[test]
    fn test_header_page() {
        let page = Page::new_header_page(100);
        assert!(page.verify_header_page().is_ok());
        assert_eq!(
            (page.read_page_count(), page.read_freelist_head()),
            (100, 0)
        );
    }

    #[test]
    fn test_page_flags() {
        let mut h = PageHeader::new(PageType::BTreeLeaf, 1);
        assert!(!h.has_flag(PageFlag::Dirty) && !h.has_flag(PageFlag::Locked));
        h.set_flag(PageFlag::Dirty);
        assert!(h.has_flag(PageFlag::Dirty) && !h.has_flag(PageFlag::Locked));
        h.set_flag(PageFlag::Locked);
        assert!(h.has_flag(PageFlag::Dirty) && h.has_flag(PageFlag::Locked));
        h.clear_flag(PageFlag::Dirty);
        assert!(!h.has_flag(PageFlag::Dirty) && h.has_flag(PageFlag::Locked));
    }

    #[test]
    fn test_free_space_calculation() {
        assert_eq!(
            leaf(1).header().unwrap().free_space(),
            PAGE_SIZE - HEADER_SIZE
        );
    }

    #[test]
    fn test_all_page_types() {
        let types = [
            PageType::Free,
            PageType::BTreeLeaf,
            PageType::BTreeInterior,
            PageType::Overflow,
            PageType::Vector,
            PageType::FreelistTrunk,
            PageType::Header,
            PageType::GraphNode,
            PageType::GraphEdge,
            PageType::GraphAdjacency,
            PageType::GraphMeta,
            PageType::NativeMeta,
            PageType::Vault,
            PageType::ColumnBlock,
        ];
        for (i, &pt) in types.iter().enumerate() {
            let page = Page::new(pt, i as u32);
            assert_eq!((page.page_type().unwrap(), page.page_id()), (pt, i as u32));
        }
    }

    #[test]
    fn test_page_type_from_u8() {
        for (raw, expected) in [
            (0, Some(PageType::Free)),
            (1, Some(PageType::BTreeLeaf)),
            (2, Some(PageType::BTreeInterior)),
            (10, Some(PageType::GraphMeta)),
            (11, Some(PageType::NativeMeta)),
            (12, Some(PageType::Vault)),
            (13, Some(PageType::ColumnBlock)),
            (14, None),
            (255, None),
        ] {
            assert_eq!(PageType::from_u8(raw), expected);
        }
    }

    #[test]
    fn test_page_from_slice_valid() {
        let restored = Page::from_slice(leaf(123).as_bytes()).unwrap();
        assert_eq!(
            (restored.page_id(), restored.page_type().unwrap()),
            (123, PageType::BTreeLeaf)
        );
    }

    #[test]
    fn test_page_from_slice_invalid_size() {
        assert!(matches!(
            Page::from_slice(&[0u8; 100]),
            Err(PageError::InvalidSize(100))
        ));
        assert!(matches!(
            Page::from_slice(&[0u8; 5000]),
            Err(PageError::InvalidSize(5000))
        ));
    }

    #[test]
    fn test_page_parent_and_child() {
        let mut page = Page::new(PageType::BTreeInterior, 10);
        page.set_parent_id(5);
        page.set_right_child(15);
        assert_eq!((page.parent_id(), page.right_child()), (5, 15));
        let h = page.header().unwrap();
        assert_eq!((h.parent_id, h.right_child), (5, 15));
    }

    #[test]
    fn test_cell_pointer_bounds() {
        let page = leaf(1);
        assert!(matches!(
            page.get_cell_pointer(0),
            Err(PageError::CellOutOfBounds(0))
        ));
        assert!(matches!(
            page.get_cell_pointer(100),
            Err(PageError::CellOutOfBounds(100))
        ));
    }

    #[test]
    fn test_cell_pointer_invalid_value() {
        let mut page = leaf(1);
        assert!(matches!(
            page.set_cell_pointer(0, 10),
            Err(PageError::InvalidCellPointer(10))
        ));
        assert!(matches!(
            page.set_cell_pointer(0, PAGE_SIZE as u16 + 1),
            Err(PageError::InvalidCellPointer(_))
        ));
    }

    #[test]
    fn test_empty_key_value() {
        let mut page = leaf(1);
        for (idx, (k, v)) in [
            (&b""[..], &b"value"[..]),
            (&b"key"[..], &b""[..]),
            (&b""[..], &b""[..]),
        ]
        .into_iter()
        .enumerate()
        {
            page.insert_cell(k, v).unwrap();
            assert_eq!(page.read_cell(idx).unwrap(), (k.to_vec(), v.to_vec()));
        }
    }

    #[test]
    fn test_large_value_overflow() {
        assert!(matches!(
            leaf(1).insert_cell(b"key", &vec![0xAB; CONTENT_SIZE]),
            Err(PageError::OverflowRequired)
        ));
    }

    #[test]
    fn test_checksum_stability() {
        let mut page = leaf(42);
        page.insert_cell(b"test", b"data").unwrap();
        page.update_checksum();
        let checksum1 = page.header().unwrap().checksum;
        page.update_checksum();
        assert_eq!(checksum1, page.header().unwrap().checksum);
    }

    #[test]
    fn test_checksum_changes_with_content() {
        let (mut p1, mut p2) = (leaf(1), leaf(1));
        p1.insert_cell(b"key1", b"value1").unwrap();
        p2.insert_cell(b"key2", b"value2").unwrap();
        p1.update_checksum();
        p2.update_checksum();
        assert_ne!(p1.header().unwrap().checksum, p2.header().unwrap().checksum);
    }

    #[test]
    fn test_free_space_decreases_with_cells() {
        let mut page = leaf(1);
        let initial = page.header().unwrap().free_space();
        page.insert_cell(b"key", b"value").unwrap();
        let after1 = page.header().unwrap().free_space();
        page.insert_cell(b"another_key", b"another_value").unwrap();
        let after2 = page.header().unwrap().free_space();
        assert!(after1 < initial && after2 < after1);
    }

    #[test]
    fn test_search_empty_page() {
        assert_eq!(leaf(1).search_key(b"anything"), Err(0));
    }

    #[test]
    fn test_search_single_cell() {
        let mut page = leaf(1);
        page.insert_cell(b"middle", b"v").unwrap();
        assert_eq!(
            (
                page.search_key(b"middle"),
                page.search_key(b"aaa"),
                page.search_key(b"zzz")
            ),
            (Ok(0), Err(0), Err(1))
        );
    }

    #[test]
    fn test_binary_data() {
        let mut page = leaf(1);
        let (bk, bv) = (
            [0x00, 0x01, 0x02, 0xFF, 0xFE],
            [0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x00],
        );
        page.insert_cell(&bk, &bv).unwrap();
        assert_eq!(page.read_cell(0).unwrap(), (bk.to_vec(), bv.to_vec()));
    }

    #[test]
    fn test_max_cells_stress() {
        let mut page = leaf(1);
        let mut inserted = 0;
        for i in 0..MAX_CELLS {
            if page.insert_cell(format!("{i:04}").as_bytes(), b"x").is_ok() {
                inserted += 1;
            } else {
                break;
            }
        }
        for i in 0..inserted {
            assert_eq!(page.read_cell(i).unwrap().0, format!("{i:04}").as_bytes());
        }
    }

    #[test]
    fn test_content_mut() {
        let mut page = leaf(1);
        page.content_mut()[..2].copy_from_slice(&[0xAB, 0xCD]);
        assert_eq!(&page.content()[..2], &[0xAB, 0xCD]);
    }

    #[test]
    fn test_page_bytes_roundtrip() {
        let mut page = leaf(999);
        page.insert_cell(b"key", b"value").unwrap();
        page.update_checksum();
        let restored = Page::from_bytes(*page.as_bytes());
        assert_eq!(restored.page_id(), 999);
        assert!(restored.verify_checksum().is_ok());
        assert_eq!(
            restored.read_cell(0).unwrap(),
            (b"key".to_vec(), b"value".to_vec())
        );
    }

    #[test]
    fn test_header_page_operations() {
        let mut page = Page::new_header_page(1000);
        assert!(page.verify_header_page().is_ok());
        assert_eq!(
            (page.read_page_count(), page.read_freelist_head()),
            (1000, 0)
        );
        page.write_page_count(2000);
        page.write_freelist_head(42);
        assert_eq!(
            (page.read_page_count(), page.read_freelist_head()),
            (2000, 42)
        );
    }

    #[test]
    fn test_page_flags_multiple() {
        let mut h = PageHeader::new(PageType::BTreeLeaf, 1);
        for f in [PageFlag::Dirty, PageFlag::Locked, PageFlag::Encrypted] {
            h.set_flag(f);
        }
        assert!(
            h.has_flag(PageFlag::Dirty)
                && h.has_flag(PageFlag::Locked)
                && h.has_flag(PageFlag::Encrypted)
                && !h.has_flag(PageFlag::Pinned)
        );
        h.clear_flag(PageFlag::Locked);
        assert!(
            h.has_flag(PageFlag::Dirty)
                && !h.has_flag(PageFlag::Locked)
                && h.has_flag(PageFlag::Encrypted)
        );
    }

    #[test]
    fn test_page_error_display() {
        let errors = [
            PageError::InvalidPageType(99),
            PageError::ChecksumMismatch {
                expected: 0x1234,
                actual: 0x5678,
            },
            PageError::InvalidSize(100),
            PageError::PageFull,
            PageError::CellOutOfBounds(5),
            PageError::InvalidCellPointer(10),
            PageError::OverflowRequired,
        ];
        for error in &errors {
            let _ = format!("{error}");
        }
    }

    #[test]
    fn test_cell_count_consistency() {
        let mut page = leaf(1);
        assert_eq!(page.cell_count(), 0);
        for (idx, (k, v)) in [(b"a", b"1"), (b"b", b"2"), (b"c", b"3")]
            .into_iter()
            .enumerate()
        {
            page.insert_cell(k, v).unwrap();
            assert_eq!(page.cell_count(), (idx + 1) as u16);
        }
        page.set_cell_count(0);
        assert_eq!(page.cell_count(), 0);
    }

    #[test]
    fn test_free_start_end_consistency() {
        let mut page = leaf(1);
        let (start, end) = (page.free_start(), page.free_end());
        assert_eq!((start, end), (HEADER_SIZE as u16, PAGE_SIZE as u16));
        page.insert_cell(b"test_key", b"test_value").unwrap();
        assert!(page.free_start() > start && page.free_end() < end);
    }
}
