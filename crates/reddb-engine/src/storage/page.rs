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

#[cfg(test)]
use super::crc32::crc32;
#[cfg(not(target_os = "espidf"))]
use std::sync::atomic::{AtomicU8, Ordering as AtomicOrdering};
#[cfg(not(target_os = "espidf"))]
use std::sync::OnceLock;

/// Independent rollback switch (`M-14` published point-read scaling) disabling
/// the per-`Page` lazy BLAKE3 digest cache (`Page::image_digest`). Defaults to
/// enabled (`false`); setting `REDDB_DISABLE_PAGE_DIGEST_CACHE=1|true|yes|on`
/// forces full 16 KiB BLAKE3 hashing on every page proof verification.
pub const DISABLE_PAGE_DIGEST_CACHE_ENV: &str = "REDDB_DISABLE_PAGE_DIGEST_CACHE";

#[cfg(not(target_os = "espidf"))]
static PAGE_DIGEST_CACHE_DISABLED_OVERRIDE: AtomicU8 = AtomicU8::new(0);

#[cfg(all(test, not(target_os = "espidf")))]
thread_local! {
    static TEST_PAGE_DIGEST_CACHE_DISABLED: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(not(target_os = "espidf"))]
#[inline]
fn parse_page_digest_cache_disabled_flag(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// Returns `true` when `REDDB_DISABLE_PAGE_DIGEST_CACHE` is set to a truthy
/// value (`1`, `true`, `yes`, `on`).
pub fn page_digest_cache_disabled_by_env() -> bool {
    #[cfg(target_os = "espidf")]
    {
        true
    }
    #[cfg(not(target_os = "espidf"))]
    {
        std::env::var(DISABLE_PAGE_DIGEST_CACHE_ENV)
            .map(|raw| parse_page_digest_cache_disabled_flag(&raw))
            .unwrap_or(false)
    }
}

/// Returns `true` when per-`Page` lazy BLAKE3 image-digest caching is active
/// (hot-path safe: cached `OnceLock` + relaxed atomic load, zero env syscalls).
#[inline]
pub fn page_digest_cache_enabled() -> bool {
    #[cfg(target_os = "espidf")]
    {
        false
    }
    #[cfg(not(target_os = "espidf"))]
    {
        #[cfg(test)]
        if let Some(disabled) = TEST_PAGE_DIGEST_CACHE_DISABLED.with(|cell| cell.get()) {
            return !disabled;
        }
        match PAGE_DIGEST_CACHE_DISABLED_OVERRIDE.load(AtomicOrdering::Relaxed) {
            1 => true,
            2 => false,
            _ => {
                static ENV_DISABLED: OnceLock<bool> = OnceLock::new();
                !*ENV_DISABLED.get_or_init(page_digest_cache_disabled_by_env)
            }
        }
    }
}

/// Runtime override for `REDDB_DISABLE_PAGE_DIGEST_CACHE`.
pub fn set_page_digest_cache_disabled_override(disabled: Option<bool>) {
    #[cfg(target_os = "espidf")]
    let _ = disabled;
    #[cfg(not(target_os = "espidf"))]
    {
        let code = match disabled {
            None => 0,
            Some(false) => 1,
            Some(true) => 2,
        };
        PAGE_DIGEST_CACHE_DISABLED_OVERRIDE.store(code, AtomicOrdering::Relaxed);
    }
}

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
#[derive(Debug, Clone)]
pub enum PageError {
    /// Invalid page type byte
    InvalidPageType(u8),
    /// Page checksum mismatch (corruption detected)
    ChecksumMismatch { expected: u32, actual: u32 },
    /// Invalid page size
    InvalidSize(usize),
    /// Page is full
    PageFull,
    /// Cell index out of bounds
    CellOutOfBounds(usize),
    /// Invalid cell pointer
    InvalidCellPointer(u16),
    /// Overflow required for large value
    OverflowRequired,
}

impl std::fmt::Display for PageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidPageType(t) => write!(f, "Invalid page type: {}", t),
            Self::ChecksumMismatch { expected, actual } => {
                write!(
                    f,
                    "Checksum mismatch: expected 0x{:08X}, got 0x{:08X}",
                    expected, actual
                )
            }
            Self::InvalidSize(s) => write!(f, "Invalid page size: {} (expected {})", s, PAGE_SIZE),
            Self::PageFull => write!(f, "Page is full"),
            Self::CellOutOfBounds(i) => write!(f, "Cell index {} out of bounds", i),
            Self::InvalidCellPointer(p) => write!(f, "Invalid cell pointer: {}", p),
            Self::OverflowRequired => write!(f, "Value too large, overflow page required"),
        }
    }
}

impl std::error::Error for PageError {}

/// A 16 KiB page with header and content
///
/// This is the core data structure for the storage engine.
#[derive(Clone)]
pub struct Page {
    // Behind a pointer: a page passes through many calls and results on its
    // way between file, cache and tree, and each could copy all of it. The
    // buffers of nested B-tree calls would also exhaust an ESP-IDF task stack.
    data: Box<[u8; PAGE_SIZE]>,
    /// Cached full-image BLAKE3 digest of `data`, populated lazily on first
    /// verified read and unconditionally invalidated by every `&mut self`
    /// mutator. Omitted on `espidf` to keep embedded page footprint minimal.
    #[cfg(not(target_os = "espidf"))]
    cached_digest: OnceLock<[u8; 32]>,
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

    #[test]
    fn test_page_header_roundtrip() {
        let header = PageHeader {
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

        let bytes = header.to_bytes();
        let decoded = PageHeader::from_bytes(&bytes).unwrap();

        assert_eq!(decoded.page_type, header.page_type);
        assert_eq!(decoded.flags, header.flags);
        assert_eq!(decoded.cell_count, header.cell_count);
        assert_eq!(decoded.free_start, header.free_start);
        assert_eq!(decoded.free_end, header.free_end);
        assert_eq!(decoded.page_id, header.page_id);
        assert_eq!(decoded.parent_id, header.parent_id);
        assert_eq!(decoded.right_child, header.right_child);
        assert_eq!(decoded.lsn, header.lsn);
        assert_eq!(decoded.checksum, header.checksum);
    }

    #[test]
    fn test_page_new() {
        let page = Page::new(PageType::BTreeLeaf, 42);
        let header = page.header().unwrap();

        assert_eq!(header.page_type, PageType::BTreeLeaf);
        assert_eq!(header.page_id, 42);
        assert_eq!(header.cell_count, 0);
        assert_eq!(header.free_start, HEADER_SIZE as u16);
        assert_eq!(header.free_end, PAGE_SIZE as u16);
    }

    #[test]
    fn test_page_checksum() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);
        page.update_checksum();
        assert!(page.verify_checksum().is_ok());

        // Corrupt the page
        page.data[100] ^= 0xFF;
        assert!(page.verify_checksum().is_err());
    }

    #[test]
    fn test_page_insert_cell() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);

        let key = b"hello";
        let value = b"world";

        let index = page.insert_cell(key, value).unwrap();
        assert_eq!(index, 0);
        assert_eq!(page.cell_count(), 1);

        let (read_key, read_value) = page.read_cell(0).unwrap();
        assert_eq!(read_key, key.to_vec());
        assert_eq!(read_value, value.to_vec());
    }

    #[test]
    fn test_page_multiple_cells() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);

        for i in 0..10 {
            let key = format!("key{:03}", i);
            let value = format!("value{}", i);
            page.insert_cell(key.as_bytes(), value.as_bytes()).unwrap();
        }

        assert_eq!(page.cell_count(), 10);

        for i in 0..10 {
            let (key, value) = page.read_cell(i).unwrap();
            assert_eq!(key, format!("key{:03}", i).as_bytes());
            assert_eq!(value, format!("value{}", i).as_bytes());
        }
    }

    #[test]
    fn test_page_search_key() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);

        // Insert sorted keys
        for i in [10, 20, 30, 40, 50] {
            let key = format!("{:03}", i);
            page.insert_cell(key.as_bytes(), b"v").unwrap();
        }

        // Search existing
        assert_eq!(page.search_key(b"020"), Ok(1));
        assert_eq!(page.search_key(b"040"), Ok(3));

        // Search non-existing
        assert_eq!(page.search_key(b"015"), Err(1));
        assert_eq!(page.search_key(b"000"), Err(0));
        assert_eq!(page.search_key(b"060"), Err(5));
    }

    #[test]
    fn test_page_full() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);

        // Fill the page
        let large_value = vec![0xAB; 500];
        let mut count = 0;

        loop {
            let key = format!("key{:05}", count);
            match page.insert_cell(key.as_bytes(), &large_value) {
                Ok(_) => count += 1,
                Err(PageError::PageFull) => break,
                Err(e) => panic!("Unexpected error: {:?}", e),
            }
        }

        assert!(count > 0);
        assert!(count < 40); // With 500 byte values in a 16KB page, should fit ~28 cells
    }

    #[test]
    fn test_header_page() {
        let page = Page::new_header_page(100);

        assert!(page.verify_header_page().is_ok());
        assert_eq!(page.read_page_count(), 100);
        assert_eq!(page.read_freelist_head(), 0);
    }

    #[test]
    fn test_page_flags() {
        let mut header = PageHeader::new(PageType::BTreeLeaf, 1);

        assert!(!header.has_flag(PageFlag::Dirty));
        assert!(!header.has_flag(PageFlag::Locked));

        header.set_flag(PageFlag::Dirty);
        assert!(header.has_flag(PageFlag::Dirty));
        assert!(!header.has_flag(PageFlag::Locked));

        header.set_flag(PageFlag::Locked);
        assert!(header.has_flag(PageFlag::Dirty));
        assert!(header.has_flag(PageFlag::Locked));

        header.clear_flag(PageFlag::Dirty);
        assert!(!header.has_flag(PageFlag::Dirty));
        assert!(header.has_flag(PageFlag::Locked));
    }

    #[test]
    fn test_free_space_calculation() {
        let page = Page::new(PageType::BTreeLeaf, 1);
        let header = page.header().unwrap();

        // New page should have max free space
        assert_eq!(header.free_space(), PAGE_SIZE - HEADER_SIZE);
    }

    // ============================================================================
    // Additional comprehensive tests for page operations
    // ============================================================================

    #[test]
    fn test_all_page_types() {
        // Verify all page types can be created and round-tripped
        let page_types = [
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

        for (i, &pt) in page_types.iter().enumerate() {
            let page = Page::new(pt, i as u32);
            assert_eq!(page.page_type().unwrap(), pt);
            assert_eq!(page.page_id(), i as u32);
        }
    }

    #[test]
    fn test_page_type_from_u8() {
        assert_eq!(PageType::from_u8(0), Some(PageType::Free));
        assert_eq!(PageType::from_u8(1), Some(PageType::BTreeLeaf));
        assert_eq!(PageType::from_u8(2), Some(PageType::BTreeInterior));
        assert_eq!(PageType::from_u8(10), Some(PageType::GraphMeta));
        assert_eq!(PageType::from_u8(11), Some(PageType::NativeMeta));
        assert_eq!(PageType::from_u8(12), Some(PageType::Vault));
        assert_eq!(PageType::from_u8(13), Some(PageType::ColumnBlock));
        assert_eq!(PageType::from_u8(14), None);
        assert_eq!(PageType::from_u8(255), None);
    }

    #[test]
    fn test_page_from_slice_valid() {
        let original = Page::new(PageType::BTreeLeaf, 123);
        let slice = original.as_bytes();
        let restored = Page::from_slice(slice).unwrap();

        assert_eq!(restored.page_id(), 123);
        assert_eq!(restored.page_type().unwrap(), PageType::BTreeLeaf);
    }

    #[test]
    fn test_page_from_slice_invalid_size() {
        let short_slice = [0u8; 100];
        let result = Page::from_slice(&short_slice);
        assert!(matches!(result, Err(PageError::InvalidSize(100))));

        let long_slice = [0u8; 5000];
        let result = Page::from_slice(&long_slice);
        assert!(matches!(result, Err(PageError::InvalidSize(5000))));
    }

    #[test]
    fn test_page_parent_and_child() {
        let mut page = Page::new(PageType::BTreeInterior, 10);

        page.set_parent_id(5);
        page.set_right_child(15);

        assert_eq!(page.parent_id(), 5);
        assert_eq!(page.right_child(), 15);

        // Verify through header
        let header = page.header().unwrap();
        assert_eq!(header.parent_id, 5);
        assert_eq!(header.right_child, 15);
    }

    #[test]
    fn test_cell_pointer_bounds() {
        let page = Page::new(PageType::BTreeLeaf, 1);

        // No cells, so index 0 is out of bounds
        let result = page.get_cell_pointer(0);
        assert!(matches!(result, Err(PageError::CellOutOfBounds(0))));

        let result = page.get_cell_pointer(100);
        assert!(matches!(result, Err(PageError::CellOutOfBounds(100))));
    }

    #[test]
    fn test_cell_pointer_invalid_value() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);

        // Pointer too low (inside header)
        let result = page.set_cell_pointer(0, 10);
        assert!(matches!(result, Err(PageError::InvalidCellPointer(10))));

        // Pointer too high (past page)
        let result = page.set_cell_pointer(0, PAGE_SIZE as u16 + 1);
        assert!(matches!(result, Err(PageError::InvalidCellPointer(_))));
    }

    #[test]
    fn test_empty_key_value() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);

        // Empty key
        page.insert_cell(b"", b"value").unwrap();
        let (key, value) = page.read_cell(0).unwrap();
        assert!(key.is_empty());
        assert_eq!(value, b"value");

        // Empty value
        page.insert_cell(b"key", b"").unwrap();
        let (key, value) = page.read_cell(1).unwrap();
        assert_eq!(key, b"key");
        assert!(value.is_empty());

        // Both empty
        page.insert_cell(b"", b"").unwrap();
        let (key, value) = page.read_cell(2).unwrap();
        assert!(key.is_empty());
        assert!(value.is_empty());
    }

    #[test]
    fn test_large_value_overflow() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);

        // Value larger than content area should require overflow
        let huge_value = vec![0xAB; CONTENT_SIZE];
        let result = page.insert_cell(b"key", &huge_value);
        assert!(matches!(result, Err(PageError::OverflowRequired)));
    }

    #[test]
    fn test_checksum_stability() {
        let mut page = Page::new(PageType::BTreeLeaf, 42);
        page.insert_cell(b"test", b"data").unwrap();

        page.update_checksum();
        let checksum1 = page.header().unwrap().checksum;

        // Same content should produce same checksum
        page.update_checksum();
        let checksum2 = page.header().unwrap().checksum;

        assert_eq!(checksum1, checksum2);
    }

    #[test]
    fn test_checksum_changes_with_content() {
        let mut page1 = Page::new(PageType::BTreeLeaf, 1);
        let mut page2 = Page::new(PageType::BTreeLeaf, 1);

        page1.insert_cell(b"key1", b"value1").unwrap();
        page2.insert_cell(b"key2", b"value2").unwrap();

        page1.update_checksum();
        page2.update_checksum();

        assert_ne!(
            page1.header().unwrap().checksum,
            page2.header().unwrap().checksum
        );
    }

    #[test]
    fn test_free_space_decreases_with_cells() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);
        let initial_free = page.header().unwrap().free_space();

        page.insert_cell(b"key", b"value").unwrap();
        let after_first = page.header().unwrap().free_space();

        page.insert_cell(b"another_key", b"another_value").unwrap();
        let after_second = page.header().unwrap().free_space();

        assert!(after_first < initial_free);
        assert!(after_second < after_first);
    }

    #[test]
    fn test_search_empty_page() {
        let page = Page::new(PageType::BTreeLeaf, 1);

        // Search on empty page
        assert_eq!(page.search_key(b"anything"), Err(0));
    }

    #[test]
    fn test_search_single_cell() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);
        page.insert_cell(b"middle", b"v").unwrap();

        // Exact match
        assert_eq!(page.search_key(b"middle"), Ok(0));

        // Before
        assert_eq!(page.search_key(b"aaa"), Err(0));

        // After
        assert_eq!(page.search_key(b"zzz"), Err(1));
    }

    #[test]
    fn test_binary_data() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);

        // Binary key and value with null bytes
        let binary_key = [0x00, 0x01, 0x02, 0xFF, 0xFE];
        let binary_value = [0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x00];

        page.insert_cell(&binary_key, &binary_value).unwrap();

        let (key, value) = page.read_cell(0).unwrap();
        assert_eq!(key, binary_key.to_vec());
        assert_eq!(value, binary_value.to_vec());
    }

    #[test]
    fn test_max_cells_stress() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);

        // Insert many small cells
        let mut inserted = 0;
        for i in 0..MAX_CELLS {
            let key = format!("{:04}", i);
            if page.insert_cell(key.as_bytes(), b"x").is_ok() {
                inserted += 1;
            } else {
                break;
            }
        }

        // Verify all inserted cells are readable
        for i in 0..inserted {
            let (key, _) = page.read_cell(i).unwrap();
            assert_eq!(key, format!("{:04}", i).as_bytes());
        }
    }

    #[test]
    fn test_content_mut() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);

        // Get mutable content and modify
        let content = page.content_mut();
        content[0] = 0xAB;
        content[1] = 0xCD;

        // Verify modification persisted
        let content = page.content();
        assert_eq!(content[0], 0xAB);
        assert_eq!(content[1], 0xCD);
    }

    #[test]
    fn test_page_bytes_roundtrip() {
        let mut page = Page::new(PageType::BTreeLeaf, 999);
        page.insert_cell(b"key", b"value").unwrap();
        page.update_checksum();

        // Get bytes and recreate
        let bytes = *page.as_bytes();
        let restored = Page::from_bytes(bytes);

        assert_eq!(restored.page_id(), 999);
        assert!(restored.verify_checksum().is_ok());

        let (key, value) = restored.read_cell(0).unwrap();
        assert_eq!(key, b"key");
        assert_eq!(value, b"value");
    }

    #[test]
    fn test_header_page_operations() {
        let mut page = Page::new_header_page(1000);

        assert!(page.verify_header_page().is_ok());
        assert_eq!(page.read_page_count(), 1000);
        assert_eq!(page.read_freelist_head(), 0);

        // Update page count
        page.write_page_count(2000);
        assert_eq!(page.read_page_count(), 2000);

        // Update freelist head
        page.write_freelist_head(42);
        assert_eq!(page.read_freelist_head(), 42);
    }

    #[test]
    fn test_page_flags_multiple() {
        let mut header = PageHeader::new(PageType::BTreeLeaf, 1);

        // Set multiple flags
        header.set_flag(PageFlag::Dirty);
        header.set_flag(PageFlag::Locked);
        header.set_flag(PageFlag::Encrypted);

        assert!(header.has_flag(PageFlag::Dirty));
        assert!(header.has_flag(PageFlag::Locked));
        assert!(header.has_flag(PageFlag::Encrypted));
        assert!(!header.has_flag(PageFlag::Pinned));

        // Clear one flag
        header.clear_flag(PageFlag::Locked);
        assert!(header.has_flag(PageFlag::Dirty));
        assert!(!header.has_flag(PageFlag::Locked));
        assert!(header.has_flag(PageFlag::Encrypted));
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
            // Just verify Display doesn't panic
            let _msg = format!("{}", error);
        }
    }

    #[test]
    fn test_cell_count_consistency() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);

        assert_eq!(page.cell_count(), 0);

        page.insert_cell(b"a", b"1").unwrap();
        assert_eq!(page.cell_count(), 1);

        page.insert_cell(b"b", b"2").unwrap();
        assert_eq!(page.cell_count(), 2);

        page.insert_cell(b"c", b"3").unwrap();
        assert_eq!(page.cell_count(), 3);

        // Set cell count manually (for testing)
        page.set_cell_count(0);
        assert_eq!(page.cell_count(), 0);
    }

    #[test]
    fn test_free_start_end_consistency() {
        let mut page = Page::new(PageType::BTreeLeaf, 1);

        let initial_start = page.free_start();
        let initial_end = page.free_end();

        assert_eq!(initial_start, HEADER_SIZE as u16);
        assert_eq!(initial_end, PAGE_SIZE as u16);

        page.insert_cell(b"test_key", b"test_value").unwrap();

        let after_start = page.free_start();
        let after_end = page.free_end();

        // free_start should increase (cell pointer added)
        assert!(after_start > initial_start);
        // free_end should decrease (cell content added)
        assert!(after_end < initial_end);
    }

    #[test]
    fn zero_scratch_verify_checksum_matches_full_copy_and_rejects_every_single_bit_flip() {
        let mut state: u64 = 0x517c_c1b7_2722_0a95;
        let mut next_byte = || -> u8 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        };

        // Check parity with full-copy CRC across 64 populated pages.
        for page_id in 1..=64u32 {
            let mut page = Page::new(PageType::BTreeLeaf, page_id);
            page.set_lsn(u64::from(page_id) * 97 + 13);
            for slot in 0..8u32 {
                let key = format!("k-{page_id:03}-{slot:02}");
                let val: Vec<u8> = (0..64).map(|_| next_byte()).collect();
                page.insert_cell(key.as_bytes(), &val).expect("insert cell");
            }
            page.update_checksum();

            let mut full_copy = *page.as_bytes();
            reddb_file::clear_paged_page_checksum(&mut full_copy);
            assert_eq!(
                reddb_file::paged_page_checksum(page.as_bytes()),
                crc32(&full_copy)
            );
            page.verify_checksum().expect("valid populated page");
        }

        // Flip one bit at EVERY single byte offset (0..PAGE_SIZE = 16,384) —
        // covering header fields, the 4 checksum bytes themselves, and the tail.
        let mut page = Page::new(PageType::BTreeLeaf, 42);
        page.set_lsn(0x0123_4567_89ab_cdef);
        for slot in 0..32u32 {
            let key = format!("key-{slot:04}");
            let val: Vec<u8> = (0..128).map(|_| next_byte()).collect();
            page.insert_cell(key.as_bytes(), &val).expect("insert cell");
        }
        page.update_checksum();
        page.verify_checksum().expect("uncorrupted baseline page");

        for offset in 0..PAGE_SIZE {
            let mask = 1u8 << (offset & 7);
            page.as_bytes_mut()[offset] ^= mask;
            assert!(
                matches!(
                    page.verify_checksum(),
                    Err(PageError::ChecksumMismatch { .. })
                ),
                "single-bit flip at byte offset {offset} must fail verify_checksum"
            );
            page.as_bytes_mut()[offset] ^= mask;
        }
        page.verify_checksum()
            .expect("restored page must pass verify_checksum");
    }

    /// Every call that takes or returns a page would copy a larger one, and a
    /// few nested ones would fill the stack of a thread.
    #[test]
    fn a_page_keeps_its_bytes_off_the_stack() {
        assert!(std::mem::size_of::<Page>() <= 64);
    }

    #[cfg(not(target_os = "espidf"))]
    #[test]
    fn a_page_with_the_right_checksum_keeps_its_digest() {
        let mut page = Page::new(PageType::BTreeLeaf, 7);
        page.update_checksum();
        let digest = page.image_digest();
        page.update_checksum();
        assert_eq!(page.cached_digest.get(), Some(&digest));

        page.content_mut()[9] = 1;
        page.update_checksum();
        assert!(page.cached_digest.get().is_none());
        page.verify_checksum().expect("the new checksum");
        assert_ne!(page.image_digest(), digest);
    }

    #[test]
    fn test_page_image_digest_invalidated_by_every_mutator() {
        let mut page = Page::new(PageType::BTreeLeaf, 7);
        let assert_exact = |p: &Page, label: &str| {
            let expected = reddb_file::page_proof::page_digest(p.as_bytes());
            assert_eq!(
                p.image_digest(),
                expected,
                "first image_digest mismatch after {label}"
            );
            assert_eq!(
                p.image_digest(),
                expected,
                "cached image_digest mismatch after {label}"
            );
            expected
        };

        let d0 = assert_exact(&page, "initial");

        // `as_bytes_mut` single-bit flip
        page.as_bytes_mut()[128] ^= 0x01;
        let d1 = assert_exact(&page, "as_bytes_mut");
        assert_ne!(d0, d1);

        // `content_mut` single-bit flip
        page.content_mut()[64] ^= 0x80;
        let d2 = assert_exact(&page, "content_mut");
        assert_ne!(d1, d2);

        // `set_lsn`
        page.set_lsn(0xDEAD_BEEF_1234_5678);
        let d3 = assert_exact(&page, "set_lsn");
        assert_ne!(d2, d3);

        // `set_parent_id`
        page.set_parent_id(123);
        let d4 = assert_exact(&page, "set_parent_id");
        assert_ne!(d3, d4);

        // `set_right_child`
        page.set_right_child(456);
        let d5 = assert_exact(&page, "set_right_child");
        assert_ne!(d4, d5);

        // `set_free_start` & `set_free_end`
        page.set_free_start(HEADER_SIZE as u16 + 8);
        let d6 = assert_exact(&page, "set_free_start");
        assert_ne!(d5, d6);
        page.set_free_end(PAGE_SIZE as u16 - 32);
        let d7 = assert_exact(&page, "set_free_end");
        assert_ne!(d6, d7);

        // `set_cell_count` + `set_cell_pointer`
        page.set_cell_count(1);
        let d8 = assert_exact(&page, "set_cell_count");
        assert_ne!(d7, d8);
        page.set_cell_pointer(0, PAGE_SIZE as u16 - 32)
            .expect("cell pointer");
        let d9 = assert_exact(&page, "set_cell_pointer");
        assert_ne!(d8, d9);

        // `set_header`
        let fresh_hdr = PageHeader::new(PageType::BTreeLeaf, 7);
        page.set_header(&fresh_hdr);
        let d10 = assert_exact(&page, "set_header");
        assert_ne!(d9, d10);

        // `insert_cell` + `update_checksum`
        page.insert_cell(b"k1", b"v1").expect("insert_cell");
        let d11 = assert_exact(&page, "insert_cell");
        assert_ne!(d10, d11);
        page.update_checksum();
        let d12 = assert_exact(&page, "update_checksum");
        assert_ne!(d11, d12);

        // `clone()` preserves cached digest, and mutating the clone invalidates
        // ONLY the clone while leaving the original untouched.
        let mut cloned = page.clone();
        assert_eq!(cloned.image_digest(), d12);
        cloned.as_bytes_mut()[PAGE_SIZE - 1] ^= 0x01;
        let d_clone = assert_exact(&cloned, "clone mutation");
        assert_ne!(d_clone, d12);
        assert_eq!(page.image_digest(), d12);

        // Header-page mutators (`write_page_count` and `write_freelist_head`)
        let mut hdr = Page::new_header_page(10);
        let h0 = assert_exact(&hdr, "new_header_page");
        hdr.write_page_count(42);
        let h1 = assert_exact(&hdr, "write_page_count");
        assert_ne!(h0, h1);
        hdr.write_freelist_head(9);
        let h2 = assert_exact(&hdr, "write_freelist_head");
        assert_ne!(h1, h2);

        // Rollback switch (`REDDB_DISABLE_PAGE_DIGEST_CACHE`) still returns exact digest.
        #[cfg(not(target_os = "espidf"))]
        {
            TEST_PAGE_DIGEST_CACHE_DISABLED.with(|cell| cell.set(Some(true)));
            assert!(!page_digest_cache_enabled());
            assert_eq!(
                page.image_digest(),
                reddb_file::page_proof::page_digest(page.as_bytes())
            );
            TEST_PAGE_DIGEST_CACHE_DISABLED.with(|cell| cell.set(None));
        }
    }
}
