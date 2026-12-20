//! Core persisted file-format constants.
//!
//! Runtime crates can own page management and columnar execution, but these
//! durable magic/version values are file compatibility contracts.

use std::fmt;

/// Magic bytes for database file identification: `RDDB`.
pub const PAGE_FILE_MAGIC: [u8; 4] = [0x52, 0x44, 0x44, 0x42];

/// The first version that reserves the in-file double-write buffer zone.
pub const PAGE_DWB_ZONE_FILE_VERSION: u32 = 0x0001_0001;
/// The first version with durable page-ownership recovery.
pub const PAGE_OWNERSHIP_FILE_VERSION: u32 = 0x0001_0002;
/// Checkpoint before-images must be restored before following published roots.
pub const PAGE_CHECKPOINT_UNDO_FILE_VERSION: u32 = 0x0001_0003;
/// Current database file version. The phase-3 DWB layout itself starts at
/// 1.0.1; older readers reject this version before using the new contract.
pub const PAGE_DISK_RESIDENCY_FILE_VERSION: u32 = 0x0001_0004;
/// Generation-bound secondary trees participate in catalog ownership/reclamation.
/// Older readers must reject the file before recovering or recycling pages.
pub const PAGE_SECONDARY_INDEX_FILE_VERSION: u32 = 0x0001_0005;
/// Legacy recovery output: identity high-water marks are unknown and every
/// writer must refuse this file. Older readers reject the version outright.
pub const PAGE_RECOVERY_READ_ONLY_FILE_VERSION: u32 = 0x0001_0006;
/// Result-cache epoch fencing for resident paged stores.
pub const PAGE_RESULT_CACHE_FILE_VERSION: u32 = 0x0001_0007;
/// Result-cache epoch fencing for disk-resident paged stores.
pub const PAGE_RESULT_CACHE_DISK_FILE_VERSION: u32 = 0x0001_0008;
/// The first version whose superblock declares mandatory reader capabilities.
pub const PAGE_REQUIRED_CAPABILITIES_FILE_VERSION: u32 = 0x0001_0009;
pub const PAGE_FILE_VERSION: u32 = PAGE_REQUIRED_CAPABILITIES_FILE_VERSION;

/// Native measured-temperature values may appear in entity payloads.
pub const FILE_CAPABILITY_TEMPERATURE: u64 = 1 << 0;
/// The file's published trees require a disk-resident writer.
pub const FILE_CAPABILITY_DISK_RESIDENCY: u64 = 1 << 1;
/// A copy-on-write catalog is independently sealed by both superblock copies.
pub const FILE_CAPABILITY_CATALOG_ROOT: u64 = 1 << 2;
/// Recovery output whose identity high-water marks are unknown cannot admit writers.
pub const FILE_CAPABILITY_RECOVERY_READ_ONLY: u64 = 1 << 3;
/// Published catalog roots carry independently sealed tree-image maps.
pub const FILE_CAPABILITY_TREE_PROOFS: u64 = 1 << 4;
/// Double-write frames require independent superblock publication authority.
pub const FILE_CAPABILITY_DWB_PUBLICATION: u64 = 1 << 5;
/// Native cron rules may appear in schema and entity payloads.
pub const FILE_CAPABILITY_CRON: u64 = 1 << 6;
/// Packed integer arrays and leaf-local reference vocabularies in paged records.
pub const FILE_CAPABILITY_COMPACT_VALUES: u64 = 1 << 7;
/// Schema constraints require a writer that enforces foreign keys.
pub const FILE_CAPABILITY_FOREIGN_KEYS: u64 = 1 << 8;
/// Entity values can share a compressed series block within their checkpoint leaf.
pub const FILE_CAPABILITY_SEALED_SERIES: u64 = 1 << 9;
/// Packed checkpoint blocks may carry timestamp bounds before their codec stream.
pub const FILE_CAPABILITY_SEALED_TIME_BOUNDS: u64 = 1 << 10;
// Freeze the old entry point's reader contract. An older engine may link a
// newer compatible codec crate without implementing its new recovery rules.
const FILE_CAPABILITIES_LEGACY_HEADER: u64 =
    FILE_CAPABILITY_TEMPERATURE | FILE_CAPABILITY_DISK_RESIDENCY;
/// Capabilities understood by this reader. Unknown mandatory bits are fatal.
pub const FILE_CAPABILITIES_SUPPORTED: u64 = FILE_CAPABILITY_TEMPERATURE
    | FILE_CAPABILITY_DISK_RESIDENCY
    | FILE_CAPABILITY_CATALOG_ROOT
    | FILE_CAPABILITY_RECOVERY_READ_ONLY
    | FILE_CAPABILITY_TREE_PROOFS
    | FILE_CAPABILITY_DWB_PUBLICATION
    | FILE_CAPABILITY_CRON
    | FILE_CAPABILITY_COMPACT_VALUES
    | FILE_CAPABILITY_FOREIGN_KEYS
    | FILE_CAPABILITY_SEALED_SERIES
    | FILE_CAPABILITY_SEALED_TIME_BOUNDS;

/// Whether a pre-capability format version implies disk residency.
/// Capability-aware callers must use [`DatabaseHeader::requires_disk_residency`].
pub fn page_format_is_disk_resident(version: u32) -> bool {
    (PAGE_DISK_RESIDENCY_FILE_VERSION..PAGE_REQUIRED_CAPABILITIES_FILE_VERSION).contains(&version)
        && version != PAGE_RESULT_CACHE_FILE_VERSION
}

/// Paged database page size.
pub const PAGED_PAGE_SIZE: usize = 16_384;

/// Paged database page-header size before the page-0 database header.
pub const PAGED_PAGE_HEADER_SIZE: usize = 32;

pub const PAGED_CELL_POINTER_SIZE: usize = 2;
pub const PAGED_CELL_HEADER_SIZE: usize = 6;

/// Raw persisted page header encoded at the start of every paged-store page.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PagedPageHeader {
    pub page_type: u8,
    pub flags: u8,
    pub cell_count: u16,
    pub free_start: u16,
    pub free_end: u16,
    pub page_id: u32,
    pub parent_id: u32,
    pub right_child: u32,
    pub lsn: u64,
    pub checksum: u32,
}

pub fn encode_paged_page_header(header: &PagedPageHeader) -> [u8; PAGED_PAGE_HEADER_SIZE] {
    let mut buf = [0u8; PAGED_PAGE_HEADER_SIZE];
    buf[0] = header.page_type;
    buf[1] = header.flags;
    buf[2..4].copy_from_slice(&header.cell_count.to_le_bytes());
    buf[4..6].copy_from_slice(&header.free_start.to_le_bytes());
    buf[6..8].copy_from_slice(&header.free_end.to_le_bytes());
    buf[8..12].copy_from_slice(&header.page_id.to_le_bytes());
    buf[12..16].copy_from_slice(&header.parent_id.to_le_bytes());
    buf[16..20].copy_from_slice(&header.right_child.to_le_bytes());
    buf[20..28].copy_from_slice(&header.lsn.to_le_bytes());
    buf[28..32].copy_from_slice(&header.checksum.to_le_bytes());
    buf
}

pub fn decode_paged_page_header(buf: &[u8; PAGED_PAGE_HEADER_SIZE]) -> PagedPageHeader {
    PagedPageHeader {
        page_type: buf[0],
        flags: buf[1],
        cell_count: u16::from_le_bytes([buf[2], buf[3]]),
        free_start: u16::from_le_bytes([buf[4], buf[5]]),
        free_end: u16::from_le_bytes([buf[6], buf[7]]),
        page_id: u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]),
        parent_id: u32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]),
        right_child: u32::from_le_bytes([buf[16], buf[17], buf[18], buf[19]]),
        lsn: u64::from_le_bytes([
            buf[20], buf[21], buf[22], buf[23], buf[24], buf[25], buf[26], buf[27],
        ]),
        checksum: u32::from_le_bytes([buf[28], buf[29], buf[30], buf[31]]),
    }
}

pub fn paged_page_type(page: &[u8; PAGED_PAGE_SIZE]) -> u8 {
    page[0]
}

pub fn paged_page_id(page: &[u8; PAGED_PAGE_SIZE]) -> u32 {
    read_u32(page, 8).expect("paged page has header")
}

pub fn paged_page_lsn(page: &[u8; PAGED_PAGE_SIZE]) -> u64 {
    read_u64(page, 20).expect("paged page has header")
}

pub fn set_paged_page_lsn(page: &mut [u8; PAGED_PAGE_SIZE], lsn: u64) {
    write_u64(page, 20, lsn).expect("paged page has header");
}

pub fn paged_page_cell_count(page: &[u8; PAGED_PAGE_SIZE]) -> u16 {
    read_u16(page, 2).expect("paged page has header")
}

pub fn set_paged_page_cell_count(page: &mut [u8; PAGED_PAGE_SIZE], count: u16) {
    write_u16(page, 2, count).expect("paged page has header");
}

pub fn paged_page_parent_id(page: &[u8; PAGED_PAGE_SIZE]) -> u32 {
    read_u32(page, 12).expect("paged page has header")
}

pub fn set_paged_page_parent_id(page: &mut [u8; PAGED_PAGE_SIZE], parent_id: u32) {
    write_u32(page, 12, parent_id).expect("paged page has header");
}

pub fn paged_page_right_child(page: &[u8; PAGED_PAGE_SIZE]) -> u32 {
    read_u32(page, 16).expect("paged page has header")
}

pub fn set_paged_page_right_child(page: &mut [u8; PAGED_PAGE_SIZE], child_id: u32) {
    write_u32(page, 16, child_id).expect("paged page has header");
}

pub fn paged_page_free_start(page: &[u8; PAGED_PAGE_SIZE]) -> u16 {
    read_u16(page, 4).expect("paged page has header")
}

pub fn set_paged_page_free_start(page: &mut [u8; PAGED_PAGE_SIZE], offset: u16) {
    write_u16(page, 4, offset).expect("paged page has header");
}

pub fn paged_page_free_end(page: &[u8; PAGED_PAGE_SIZE]) -> u16 {
    read_u16(page, 6).expect("paged page has header")
}

pub fn set_paged_page_free_end(page: &mut [u8; PAGED_PAGE_SIZE], offset: u16) {
    write_u16(page, 6, offset).expect("paged page has header");
}

/// Byte offset of the 4-byte CRC32 checksum field in a paged page header.
pub const PAGED_PAGE_CHECKSUM_OFFSET: usize = 28;

/// Byte width of the CRC32 checksum field in a paged page header.
pub const PAGED_PAGE_CHECKSUM_SIZE: usize = 4;

pub fn paged_page_checksum(page: &[u8; PAGED_PAGE_SIZE]) -> u32 {
    read_u32(page, PAGED_PAGE_CHECKSUM_OFFSET).expect("paged page has header")
}

pub fn clear_paged_page_checksum(page: &mut [u8; PAGED_PAGE_SIZE]) {
    write_u32(page, PAGED_PAGE_CHECKSUM_OFFSET, 0).expect("paged page has header");
}

pub fn set_paged_page_checksum(page: &mut [u8; PAGED_PAGE_SIZE], checksum: u32) {
    write_u32(page, PAGED_PAGE_CHECKSUM_OFFSET, checksum).expect("paged page has header");
}

/// Return a 32-byte header copy with the checksum field zeroed alongside the
/// borrowed page tail so callers can stream CRC32 verification without cloning
/// the full 16 KiB page buffer (`M-15` Slice 0).
#[inline]
pub fn paged_page_checksum_parts(
    page: &[u8; PAGED_PAGE_SIZE],
) -> ([u8; PAGED_PAGE_HEADER_SIZE], &[u8]) {
    let mut header = [0u8; PAGED_PAGE_HEADER_SIZE];
    header.copy_from_slice(&page[..PAGED_PAGE_HEADER_SIZE]);
    header[PAGED_PAGE_CHECKSUM_OFFSET..PAGED_PAGE_CHECKSUM_OFFSET + PAGED_PAGE_CHECKSUM_SIZE]
        .fill(0);
    (header, &page[PAGED_PAGE_HEADER_SIZE..])
}

pub fn paged_cell_pointer_offset(index: usize) -> Option<usize> {
    let offset = PAGED_PAGE_HEADER_SIZE.checked_add(index.checked_mul(PAGED_CELL_POINTER_SIZE)?)?;
    (offset + PAGED_CELL_POINTER_SIZE <= PAGED_PAGE_SIZE).then_some(offset)
}

pub fn paged_cell_pointer(page: &[u8; PAGED_PAGE_SIZE], index: usize) -> Option<u16> {
    read_u16(page, paged_cell_pointer_offset(index)?).ok()
}

pub fn set_paged_cell_pointer(
    page: &mut [u8; PAGED_PAGE_SIZE],
    index: usize,
    pointer: u16,
) -> bool {
    let Some(offset) = paged_cell_pointer_offset(index) else {
        return false;
    };
    if !paged_cell_pointer_is_valid(pointer) {
        return false;
    }
    write_u16(page, offset, pointer).is_ok()
}

pub fn paged_cell_pointer_is_valid(pointer: u16) -> bool {
    let pointer = pointer as usize;
    (PAGED_PAGE_HEADER_SIZE..PAGED_PAGE_SIZE).contains(&pointer)
}

pub fn paged_cell_len(key_len: usize, value_len: usize) -> Option<usize> {
    PAGED_CELL_HEADER_SIZE
        .checked_add(key_len)?
        .checked_add(value_len)
}

pub fn paged_cell_total_len(page: &[u8; PAGED_PAGE_SIZE], pointer: u16) -> Option<usize> {
    let pointer = pointer as usize;
    if pointer + PAGED_CELL_HEADER_SIZE > PAGED_PAGE_SIZE {
        return None;
    }
    let key_len = read_u16(page, pointer).ok()? as usize;
    let value_len = read_u32(page, pointer + 2).ok()? as usize;
    let total_len = paged_cell_len(key_len, value_len)?;
    (pointer + total_len <= PAGED_PAGE_SIZE).then_some(total_len)
}

pub fn paged_cell_bytes(page: &[u8; PAGED_PAGE_SIZE], pointer: u16) -> Option<&[u8]> {
    let total_len = paged_cell_total_len(page, pointer)?;
    let pointer = pointer as usize;
    Some(&page[pointer..pointer + total_len])
}

pub fn paged_cell_key_value(cell: &[u8]) -> Option<(&[u8], &[u8])> {
    if cell.len() < PAGED_CELL_HEADER_SIZE {
        return None;
    }
    let key_len = u16::from_le_bytes(cell[0..2].try_into().ok()?) as usize;
    let value_len = u32::from_le_bytes(cell[2..6].try_into().ok()?) as usize;
    let total_len = paged_cell_len(key_len, value_len)?;
    if total_len > cell.len() {
        return None;
    }
    let key_start = PAGED_CELL_HEADER_SIZE;
    let value_start = key_start + key_len;
    Some((
        &cell[key_start..value_start],
        &cell[value_start..value_start + value_len],
    ))
}

pub fn write_paged_cell(
    page: &mut [u8; PAGED_PAGE_SIZE],
    offset: u16,
    key: &[u8],
    value: &[u8],
) -> bool {
    let Ok(key_len) = u16::try_from(key.len()) else {
        return false;
    };
    let Ok(value_len) = u32::try_from(value.len()) else {
        return false;
    };
    let Some(total_len) = paged_cell_len(key.len(), value.len()) else {
        return false;
    };
    let offset = offset as usize;
    if offset + total_len > PAGED_PAGE_SIZE {
        return false;
    }

    page[offset..offset + 2].copy_from_slice(&key_len.to_le_bytes());
    page[offset + 2..offset + 6].copy_from_slice(&value_len.to_le_bytes());
    page[offset + PAGED_CELL_HEADER_SIZE..offset + PAGED_CELL_HEADER_SIZE + key.len()]
        .copy_from_slice(key);
    page[offset + PAGED_CELL_HEADER_SIZE + key.len()..offset + total_len].copy_from_slice(value);
    true
}

/// Encryption marker embedded in page 0 when page encryption is enabled.
pub const PAGED_ENCRYPTION_MARKER: [u8; 4] = *b"RDBE";

/// Current page-0 encryption marker offset.
///
/// This preserves the existing on-disk placement. It overlaps the historical
/// physical-header region, so callers must preserve page-0 bytes around normal
/// header writes.
pub const PAGED_ENCRYPTION_MARKER_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 32;

pub const PAGED_ENCRYPTION_SALT_SIZE: usize = 32;
pub const PAGED_ENCRYPTION_KEY_CHECK_PLAINTEXT_SIZE: usize = 32;
pub const PAGED_ENCRYPTION_KEY_CHECK_BLOB_SIZE: usize = 60;
pub const PAGED_ENCRYPTION_HEADER_SIZE: usize =
    PAGED_ENCRYPTION_SALT_SIZE + PAGED_ENCRYPTION_KEY_CHECK_BLOB_SIZE;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PagedEncryptionHeader {
    pub salt: [u8; PAGED_ENCRYPTION_SALT_SIZE],
    pub key_check: Vec<u8>,
}

pub fn encode_paged_encryption_header(header: &PagedEncryptionHeader) -> Vec<u8> {
    let mut out = Vec::with_capacity(PAGED_ENCRYPTION_HEADER_SIZE);
    out.extend_from_slice(&header.salt);
    out.extend_from_slice(&header.key_check);
    out
}

pub fn decode_paged_encryption_header(
    data: &[u8],
) -> Result<PagedEncryptionHeader, DatabaseHeaderError> {
    ensure_len(data, PAGED_ENCRYPTION_HEADER_SIZE)?;
    let mut salt = [0u8; PAGED_ENCRYPTION_SALT_SIZE];
    salt.copy_from_slice(&data[..PAGED_ENCRYPTION_SALT_SIZE]);
    let key_check = data[PAGED_ENCRYPTION_SALT_SIZE..PAGED_ENCRYPTION_HEADER_SIZE].to_vec();
    Ok(PagedEncryptionHeader { salt, key_check })
}

pub fn paged_encryption_marker_present(page: &[u8]) -> bool {
    page.get(PAGED_ENCRYPTION_MARKER_OFFSET..PAGED_ENCRYPTION_MARKER_OFFSET + 4)
        == Some(&PAGED_ENCRYPTION_MARKER)
}

pub fn paged_encryption_header_bytes(page: &[u8]) -> Option<&[u8]> {
    let start = PAGED_ENCRYPTION_MARKER_OFFSET + PAGED_ENCRYPTION_MARKER.len();
    page.get(start..start + PAGED_ENCRYPTION_HEADER_SIZE)
}

pub fn write_paged_encryption_marker_and_header(
    page: &mut [u8],
    header_bytes: &[u8],
) -> Result<(), DatabaseHeaderError> {
    let marker_end = PAGED_ENCRYPTION_MARKER_OFFSET + PAGED_ENCRYPTION_MARKER.len();
    let header_end = marker_end + header_bytes.len();
    ensure_len(page, header_end)?;
    page[PAGED_ENCRYPTION_MARKER_OFFSET..marker_end].copy_from_slice(&PAGED_ENCRYPTION_MARKER);
    page[marker_end..header_end].copy_from_slice(header_bytes);
    Ok(())
}

const DB_MAGIC_OFFSET: usize = PAGED_PAGE_HEADER_SIZE;
const DB_VERSION_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 4;
const DB_PAGE_SIZE_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 8;
const DB_PAGE_COUNT_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 12;
const DB_FREELIST_HEAD_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 16;
const DB_SCHEMA_VERSION_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 20;
const DB_CHECKPOINT_LSN_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 24;
const DB_PHYSICAL_FORMAT_VERSION_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 32;
const DB_PHYSICAL_SEQUENCE_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 36;
const DB_MANIFEST_ROOT_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 44;
const DB_MANIFEST_OLDEST_ROOT_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 52;
const DB_FREE_SET_ROOT_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 60;
const DB_MANIFEST_PAGE_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 68;
const DB_MANIFEST_CHECKSUM_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 72;
const DB_COLLECTION_ROOTS_PAGE_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 80;
const DB_COLLECTION_ROOTS_CHECKSUM_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 84;
const DB_COLLECTION_ROOT_COUNT_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 92;
const DB_SNAPSHOT_COUNT_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 96;
const DB_INDEX_COUNT_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 100;
const DB_CATALOG_COLLECTION_COUNT_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 104;
const DB_CATALOG_TOTAL_ENTITIES_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 108;
const DB_EXPORT_COUNT_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 116;
const DB_GRAPH_PROJECTION_COUNT_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 120;
const DB_ANALYTICS_JOB_COUNT_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 124;
const DB_MANIFEST_EVENT_COUNT_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 128;
const DB_REGISTRY_PAGE_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 132;
const DB_REGISTRY_CHECKSUM_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 136;
const DB_RECOVERY_PAGE_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 144;
const DB_RECOVERY_CHECKSUM_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 148;
const DB_CATALOG_PAGE_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 156;
const DB_CATALOG_CHECKSUM_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 160;
const DB_METADATA_STATE_PAGE_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 168;
const DB_METADATA_STATE_CHECKSUM_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 172;
const DB_VECTOR_ARTIFACT_PAGE_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 180;
const DB_VECTOR_ARTIFACT_CHECKSUM_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 184;
const DB_CHECKPOINT_IN_PROGRESS_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 192;
const DB_CHECKPOINT_TARGET_LSN_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 193;
const DB_REQUIRED_CAPABILITIES_OFFSET: usize = PAGED_PAGE_HEADER_SIZE + 208;
const DB_HEADER_MIN_LEN: usize = DB_REQUIRED_CAPABILITIES_OFFSET + 8;
// Keep the legacy encryption envelope (bytes 64..160) and all existing fields intact.
const DB_MANIFEST_REFERENCE_OFFSET: usize = 256;
const DB_MANIFEST_REFERENCE_END: usize = DB_MANIFEST_REFERENCE_OFFSET + 36;
const _: () = assert!(DB_MANIFEST_REFERENCE_END < PAGED_SUPERBLOCK_TRAILER_OFFSET);
// Maintained by protected page I/O, under the superblock publication lock.
// Ordinary DatabaseHeader encoding preserves this extension from the newest
// slot instead of copying stale publication state from the header cache.
const DB_DWB_PUBLICATION_OFFSET: usize = 296;
const DB_DWB_PUBLICATION_END: usize = DB_DWB_PUBLICATION_OFFSET + 40;
const _: () = assert!(DB_MANIFEST_REFERENCE_END <= DB_DWB_PUBLICATION_OFFSET);
const _: () = assert!(DB_DWB_PUBLICATION_END < PAGED_SUPERBLOCK_TRAILER_OFFSET);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum DwbPhase {
    Preparing = 1,
    Ready = 2,
    Consumed = 3,
}

/// Authority over the complete raw frame, including encrypted page images.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DwbPublication {
    pub phase: DwbPhase,
    pub frame_bytes: u32,
    pub digest: [u8; 32],
}

pub fn dwb_frame_digest(bytes: &[u8]) -> [u8; 32] {
    *blake3::hash(bytes).as_bytes()
}

pub fn database_header_dwb_publication(
    page: &[u8],
) -> Result<Option<DwbPublication>, HeaderPublicationError> {
    ensure_len(page, DB_DWB_PUBLICATION_END)?;
    let field = &page[DB_DWB_PUBLICATION_OFFSET..DB_DWB_PUBLICATION_END];
    if field == [0; 40] {
        return Ok(None);
    }
    let phase = match read_u32(field, 0)? {
        1 => DwbPhase::Preparing,
        2 => DwbPhase::Ready,
        3 => DwbPhase::Consumed,
        _ => return Err(HeaderPublicationError::InvalidDwbPublication),
    };
    let frame_bytes = read_u32(field, 4)?;
    let digest = field[8..40].try_into().expect("fixed digest field");
    let count = (frame_bytes as usize).checked_sub(PAGED_DWB_HEADER_SIZE);
    if digest == [0; 32]
        || !count.is_some_and(|bytes| {
            bytes >= PAGED_DWB_ENTRY_SIZE
                && bytes.is_multiple_of(PAGED_DWB_ENTRY_SIZE)
                && frame_bytes as usize <= 64 * PAGED_PAGE_SIZE
        })
    {
        return Err(HeaderPublicationError::InvalidDwbPublication);
    }
    Ok(Some(DwbPublication {
        phase,
        frame_bytes,
        digest,
    }))
}

pub fn set_database_header_dwb_publication(
    page: &mut [u8],
    publication: Option<DwbPublication>,
) -> Result<(), HeaderPublicationError> {
    ensure_len(page, DB_DWB_PUBLICATION_END)?;
    let field = &mut page[DB_DWB_PUBLICATION_OFFSET..DB_DWB_PUBLICATION_END];
    field.fill(0);
    if let Some(publication) = publication {
        write_u32(field, 0, publication.phase as u32)?;
        write_u32(field, 4, publication.frame_bytes)?;
        field[8..40].copy_from_slice(&publication.digest);
        database_header_dwb_publication(page)?;
    }
    Ok(())
}

/// Double-write-buffer file magic: `RDDW`.
pub const DWB_MAGIC: [u8; 4] = [0x52, 0x44, 0x44, 0x57];
pub const PAGED_DWB_HEADER_SIZE: usize = 12;
pub const PAGED_DWB_ENTRY_HEADER_SIZE: usize = 4;
pub const PAGED_DWB_ENTRY_SIZE: usize = PAGED_DWB_ENTRY_HEADER_SIZE + PAGED_PAGE_SIZE;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PagedDwbEntry {
    pub page_id: u32,
    pub page: [u8; PAGED_PAGE_SIZE],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PagedDwbFrameError {
    ShortHeader { got: usize },
    InvalidMagic,
    IncompleteFrame { expected: usize, got: usize },
    ChecksumMismatch { expected: u32, actual: u32 },
}

impl fmt::Display for PagedDwbFrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShortHeader { got } => write!(f, "DWB frame too short: got {got} bytes"),
            Self::InvalidMagic => write!(f, "invalid DWB frame magic"),
            Self::IncompleteFrame { expected, got } => {
                write!(
                    f,
                    "incomplete DWB frame: expected {expected} bytes, got {got}"
                )
            }
            Self::ChecksumMismatch { expected, actual } => write!(
                f,
                "DWB frame checksum mismatch: expected {expected}, actual {actual}"
            ),
        }
    }
}

impl std::error::Error for PagedDwbFrameError {}

pub fn encode_paged_dwb_header(count: u32, checksum: u32) -> [u8; PAGED_DWB_HEADER_SIZE] {
    let mut header = [0; PAGED_DWB_HEADER_SIZE];
    header[..4].copy_from_slice(&DWB_MAGIC);
    header[4..8].copy_from_slice(&count.to_le_bytes());
    header[8..12].copy_from_slice(&checksum.to_le_bytes());
    header
}

pub fn decode_paged_dwb_header(bytes: &[u8]) -> Result<(u32, u32), PagedDwbFrameError> {
    if bytes.len() < PAGED_DWB_HEADER_SIZE {
        return Err(PagedDwbFrameError::ShortHeader { got: bytes.len() });
    }
    if bytes[..4] != DWB_MAGIC {
        return Err(PagedDwbFrameError::InvalidMagic);
    }
    Ok((
        u32::from_le_bytes(bytes[4..8].try_into().expect("header length checked")),
        u32::from_le_bytes(bytes[8..12].try_into().expect("header length checked")),
    ))
}

pub fn encode_paged_dwb_frame<'a>(
    pages: impl IntoIterator<Item = (u32, &'a [u8; PAGED_PAGE_SIZE])>,
) -> Vec<u8> {
    let pages: Vec<_> = pages.into_iter().collect();
    let total = PAGED_DWB_HEADER_SIZE + pages.len() * PAGED_DWB_ENTRY_SIZE;
    let mut out = Vec::with_capacity(total);

    out.extend_from_slice(&encode_paged_dwb_header(
        u32::try_from(pages.len()).expect("DWB count fits u32"),
        0,
    ));

    for (page_id, page) in pages {
        out.extend_from_slice(&page_id.to_le_bytes());
        out.extend_from_slice(page);
    }

    let checksum = crc32(&out[PAGED_DWB_HEADER_SIZE..]);
    out[8..12].copy_from_slice(&checksum.to_le_bytes());
    out
}

pub fn decode_paged_dwb_frame(bytes: &[u8]) -> Result<Vec<PagedDwbEntry>, PagedDwbFrameError> {
    let (count, stored_checksum) = decode_paged_dwb_header(bytes)?;
    let count = count as usize;
    let expected_len = PAGED_DWB_HEADER_SIZE + count * PAGED_DWB_ENTRY_SIZE;
    if bytes.len() < expected_len {
        return Err(PagedDwbFrameError::IncompleteFrame {
            expected: expected_len,
            got: bytes.len(),
        });
    }

    let actual_checksum = crc32(&bytes[PAGED_DWB_HEADER_SIZE..expected_len]);
    if actual_checksum != stored_checksum {
        return Err(PagedDwbFrameError::ChecksumMismatch {
            expected: stored_checksum,
            actual: actual_checksum,
        });
    }

    let mut offset = PAGED_DWB_HEADER_SIZE;
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let page_id =
            u32::from_le_bytes(bytes[offset..offset + 4].try_into().expect("len checked"));
        offset += PAGED_DWB_ENTRY_HEADER_SIZE;
        let mut page = [0u8; PAGED_PAGE_SIZE];
        page.copy_from_slice(&bytes[offset..offset + PAGED_PAGE_SIZE]);
        offset += PAGED_PAGE_SIZE;
        entries.push(PagedDwbEntry { page_id, page });
    }
    Ok(entries)
}

fn crc32(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

/// `b"RDCC"` — RedDB Columnar Chunk. Opens and closes every column block.
pub const COLUMN_BLOCK_MAGIC: [u8; 4] = *b"RDCC";

/// Column block on-disk format version.
pub const COLUMN_BLOCK_VERSION_V1: u16 = 1;

/// Reusable segment-level bloom frame v2 magic.
pub const BLOOM_SEGMENT_V2_MAGIC: u8 = 0xC0;

/// Legacy vector B-tree on-disk page format.
pub const VECTOR_BTREE_FORMAT_VERSION_V1: u16 = 1;

/// Current vector B-tree on-disk page format.
pub const VECTOR_BTREE_FORMAT_VERSION_V2: u16 = 2;

/// Vector B-tree format stamped into freshly-written page headers.
pub const VECTOR_BTREE_FORMAT_VERSION: u16 = VECTOR_BTREE_FORMAT_VERSION_V2;

/// Database file header information persisted in page 0 after the page header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseHeader {
    pub version: u32,
    pub page_size: u32,
    pub page_count: u32,
    pub freelist_head: u32,
    pub schema_version: u32,
    pub checkpoint_lsn: u64,
    pub checkpoint_in_progress: bool,
    pub checkpoint_target_lsn: u64,
    /// Monotonic set of byte-level features required to decode this file.
    pub required_capabilities: u64,
    pub physical: PhysicalFileHeader,
}

impl DatabaseHeader {
    pub fn is_recovery_read_only(&self) -> bool {
        self.version == PAGE_RECOVERY_READ_ONLY_FILE_VERSION
            || self.required_capabilities & FILE_CAPABILITY_RECOVERY_READ_ONLY != 0
    }

    /// Whether the file requires a writer that participates in the bounded
    /// disk-residency protocol.
    ///
    /// Versions before the capability bitmap encoded that requirement in the
    /// monotonically increasing version number. Newer files declare it as an
    /// independent capability so unrelated codecs can evolve the format.
    pub fn requires_disk_residency(&self) -> bool {
        if self.version < PAGE_REQUIRED_CAPABILITIES_FILE_VERSION {
            page_format_is_disk_resident(self.version)
        } else {
            self.required_capabilities & FILE_CAPABILITY_DISK_RESIDENCY != 0
        }
    }
}

impl Default for DatabaseHeader {
    fn default() -> Self {
        Self {
            // Prepared disk residency is an explicit host opt-in.
            version: PAGE_CHECKPOINT_UNDO_FILE_VERSION,
            page_size: PAGED_PAGE_SIZE as u32,
            page_count: 1,
            freelist_head: 0,
            schema_version: 0,
            checkpoint_lsn: 0,
            checkpoint_in_progress: false,
            checkpoint_target_lsn: 0,
            required_capabilities: 0,
            physical: PhysicalFileHeader::default(),
        }
    }
}

/// Minimal physical state mirrored into page 0 for paged databases.
///
/// The pager owns when this is read and written, but the field layout is a
/// durable file compatibility contract.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PhysicalFileHeader {
    pub format_version: u32,
    pub sequence: u64,
    pub manifest_oldest_root: u64,
    pub manifest_root: u64,
    pub free_set_root: u64,
    pub manifest_page: u32,
    pub manifest_checksum: u64,
    pub collection_roots_page: u32,
    pub collection_roots_checksum: u64,
    pub collection_root_count: u32,
    pub snapshot_count: u32,
    pub index_count: u32,
    pub catalog_collection_count: u32,
    pub catalog_total_entities: u64,
    pub export_count: u32,
    pub graph_projection_count: u32,
    pub analytics_job_count: u32,
    pub manifest_event_count: u32,
    pub registry_page: u32,
    pub registry_checksum: u64,
    pub recovery_page: u32,
    pub recovery_checksum: u64,
    pub catalog_page: u32,
    pub catalog_checksum: u64,
    pub metadata_state_page: u32,
    pub metadata_state_checksum: u64,
    pub vector_artifact_page: u32,
    pub vector_artifact_checksum: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseHeaderError {
    ShortPage { need: usize, got: usize },
    InvalidMagic,
    UnsupportedPageSize(u32),
    UnsupportedDatabaseVersion { file_version: u32, supported: u32 },
    UnsupportedRequiredCapabilities(u64),
}

impl fmt::Display for DatabaseHeaderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShortPage { need, got } => {
                write!(f, "database header page too short: need {need} bytes, got {got}")
            }
            Self::InvalidMagic => write!(f, "invalid database header magic"),
            Self::UnsupportedPageSize(size) => write!(f, "Unsupported page size: {size}"),
            Self::UnsupportedDatabaseVersion {
                file_version,
                supported,
            } => write!(
                f,
                "Unsupported database version: file version {file_version} is newer than supported {supported}"
            ),
            Self::UnsupportedRequiredCapabilities(bits) => write!(
                f,
                "Unsupported required database capabilities: {bits:#018x}"
            ),
        }
    }
}

impl std::error::Error for DatabaseHeaderError {}

/// Errors in the independently published catalog and recovery extensions.
/// Keeping these separate preserves exhaustive matches on `DatabaseHeaderError`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HeaderPublicationError {
    Header(DatabaseHeaderError),
    InvalidManifestReference,
    InvalidDwbPublication,
}

impl From<DatabaseHeaderError> for HeaderPublicationError {
    fn from(error: DatabaseHeaderError) -> Self {
        Self::Header(error)
    }
}

impl fmt::Display for HeaderPublicationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Header(error) => error.fmt(f),
            Self::InvalidManifestReference => write!(f, "invalid catalog generation reference"),
            Self::InvalidDwbPublication => write!(f, "invalid DWB generation publication"),
        }
    }
}

impl std::error::Error for HeaderPublicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Header(error) => Some(error),
            _ => None,
        }
    }
}

pub fn database_header_magic_matches(page: &[u8]) -> bool {
    page.get(DB_MAGIC_OFFSET..DB_MAGIC_OFFSET + PAGE_FILE_MAGIC.len()) == Some(&PAGE_FILE_MAGIC)
}

pub fn init_database_header_page(
    page: &mut [u8],
    page_count: u32,
) -> Result<(), DatabaseHeaderError> {
    encode_database_header(
        page,
        &DatabaseHeader {
            page_count,
            ..DatabaseHeader::default()
        },
    )
}

pub fn database_header_page_count(page: &[u8]) -> Result<u32, DatabaseHeaderError> {
    read_u32(page, DB_PAGE_COUNT_OFFSET)
}

pub fn set_database_header_version(
    page: &mut [u8],
    version: u32,
) -> Result<(), DatabaseHeaderError> {
    write_u32(page, DB_VERSION_OFFSET, version)
}

pub fn set_database_header_page_count(
    page: &mut [u8],
    page_count: u32,
) -> Result<(), DatabaseHeaderError> {
    write_u32(page, DB_PAGE_COUNT_OFFSET, page_count)
}

pub fn database_header_freelist_head(page: &[u8]) -> Result<u32, DatabaseHeaderError> {
    read_u32(page, DB_FREELIST_HEAD_OFFSET)
}

pub fn set_database_header_freelist_head(
    page: &mut [u8],
    page_id: u32,
) -> Result<(), DatabaseHeaderError> {
    write_u32(page, DB_FREELIST_HEAD_OFFSET, page_id)
}

pub fn set_database_header_required_capabilities(
    page: &mut [u8],
    capabilities: u64,
) -> Result<(), DatabaseHeaderError> {
    write_u64(page, DB_REQUIRED_CAPABILITIES_OFFSET, capabilities)
}

pub fn set_database_header_manifest_reference(
    page: &mut [u8],
    reference: crate::page_proof::PageReference,
) -> Result<(), HeaderPublicationError> {
    ensure_len(page, DB_MANIFEST_REFERENCE_END)?;
    if (reference.page_id == 0) != (reference.digest == [0; 32]) {
        return Err(HeaderPublicationError::InvalidManifestReference);
    }
    crate::page_proof::encode_reference(
        &mut page[DB_MANIFEST_REFERENCE_OFFSET..DB_MANIFEST_REFERENCE_END],
        reference,
    );
    Ok(())
}

/// Digest over the catalog root and all continuation pages. The zero reference
/// retains the legacy fixed page-1 bootstrap catalog. Storage owners validate
/// this extension before recovery can modify the file.
pub fn database_header_manifest_reference(
    page: &[u8],
) -> Result<crate::page_proof::PageReference, HeaderPublicationError> {
    let header = decode_database_header_fields(page, FILE_CAPABILITIES_SUPPORTED)?;
    if header.required_capabilities & FILE_CAPABILITY_CATALOG_ROOT == 0 {
        return Ok(crate::page_proof::PageReference::default());
    }
    ensure_len(page, DB_MANIFEST_REFERENCE_END)?;
    crate::page_proof::decode_reference(
        &page[DB_MANIFEST_REFERENCE_OFFSET..DB_MANIFEST_REFERENCE_END],
    )
    .ok_or(HeaderPublicationError::InvalidManifestReference)
}

pub fn database_header_page_size(page: &[u8]) -> Result<u32, DatabaseHeaderError> {
    read_u32(page, DB_PAGE_SIZE_OFFSET)
}

/// Decode the legacy header contract. Engines implementing publication-aware
/// recovery must explicitly opt into [`decode_published_database_header`].
pub fn decode_database_header(page: &[u8]) -> Result<DatabaseHeader, DatabaseHeaderError> {
    decode_database_header_fields(page, FILE_CAPABILITIES_LEGACY_HEADER)
}

/// Validate the ordinary header and its required catalog/recovery publications.
/// Only storage owners that implement those protocols should use this entry point.
pub fn decode_published_database_header(
    page: &[u8],
) -> Result<DatabaseHeader, HeaderPublicationError> {
    let header = decode_database_header_fields(page, FILE_CAPABILITIES_SUPPORTED)?;
    database_header_manifest_reference(page)?;
    if header.required_capabilities & FILE_CAPABILITY_DWB_PUBLICATION != 0 {
        database_header_dwb_publication(page)?;
    }
    Ok(header)
}

fn decode_database_header_fields(
    page: &[u8],
    supported_capabilities: u64,
) -> Result<DatabaseHeader, DatabaseHeaderError> {
    ensure_len(page, DB_HEADER_MIN_LEN)?;
    if !database_header_magic_matches(page) {
        return Err(DatabaseHeaderError::InvalidMagic);
    }

    let version = read_u32(page, DB_VERSION_OFFSET)?;
    let page_size = read_u32(page, DB_PAGE_SIZE_OFFSET)?;
    if page_size != PAGED_PAGE_SIZE as u32 {
        return Err(DatabaseHeaderError::UnsupportedPageSize(page_size));
    }
    if version > PAGE_FILE_VERSION {
        return Err(DatabaseHeaderError::UnsupportedDatabaseVersion {
            file_version: version,
            supported: PAGE_FILE_VERSION,
        });
    }
    let required_capabilities = if version >= PAGE_REQUIRED_CAPABILITIES_FILE_VERSION {
        read_u64(page, DB_REQUIRED_CAPABILITIES_OFFSET)?
    } else {
        0
    };
    let unsupported_capabilities = required_capabilities & !supported_capabilities;
    if unsupported_capabilities != 0 {
        return Err(DatabaseHeaderError::UnsupportedRequiredCapabilities(
            unsupported_capabilities,
        ));
    }
    Ok(DatabaseHeader {
        version,
        page_size,
        page_count: read_u32(page, DB_PAGE_COUNT_OFFSET)?,
        freelist_head: read_u32(page, DB_FREELIST_HEAD_OFFSET)?,
        schema_version: read_u32(page, DB_SCHEMA_VERSION_OFFSET)?,
        checkpoint_lsn: read_u64(page, DB_CHECKPOINT_LSN_OFFSET)?,
        checkpoint_in_progress: page[DB_CHECKPOINT_IN_PROGRESS_OFFSET] != 0,
        checkpoint_target_lsn: read_u64(page, DB_CHECKPOINT_TARGET_LSN_OFFSET)?,
        required_capabilities,
        physical: PhysicalFileHeader {
            format_version: read_u32(page, DB_PHYSICAL_FORMAT_VERSION_OFFSET)?,
            sequence: read_u64(page, DB_PHYSICAL_SEQUENCE_OFFSET)?,
            manifest_oldest_root: read_u64(page, DB_MANIFEST_OLDEST_ROOT_OFFSET)?,
            manifest_root: read_u64(page, DB_MANIFEST_ROOT_OFFSET)?,
            free_set_root: read_u64(page, DB_FREE_SET_ROOT_OFFSET)?,
            manifest_page: read_u32(page, DB_MANIFEST_PAGE_OFFSET)?,
            manifest_checksum: read_u64(page, DB_MANIFEST_CHECKSUM_OFFSET)?,
            collection_roots_page: read_u32(page, DB_COLLECTION_ROOTS_PAGE_OFFSET)?,
            collection_roots_checksum: read_u64(page, DB_COLLECTION_ROOTS_CHECKSUM_OFFSET)?,
            collection_root_count: read_u32(page, DB_COLLECTION_ROOT_COUNT_OFFSET)?,
            snapshot_count: read_u32(page, DB_SNAPSHOT_COUNT_OFFSET)?,
            index_count: read_u32(page, DB_INDEX_COUNT_OFFSET)?,
            catalog_collection_count: read_u32(page, DB_CATALOG_COLLECTION_COUNT_OFFSET)?,
            catalog_total_entities: read_u64(page, DB_CATALOG_TOTAL_ENTITIES_OFFSET)?,
            export_count: read_u32(page, DB_EXPORT_COUNT_OFFSET)?,
            graph_projection_count: read_u32(page, DB_GRAPH_PROJECTION_COUNT_OFFSET)?,
            analytics_job_count: read_u32(page, DB_ANALYTICS_JOB_COUNT_OFFSET)?,
            manifest_event_count: read_u32(page, DB_MANIFEST_EVENT_COUNT_OFFSET)?,
            registry_page: read_u32(page, DB_REGISTRY_PAGE_OFFSET)?,
            registry_checksum: read_u64(page, DB_REGISTRY_CHECKSUM_OFFSET)?,
            recovery_page: read_u32(page, DB_RECOVERY_PAGE_OFFSET)?,
            recovery_checksum: read_u64(page, DB_RECOVERY_CHECKSUM_OFFSET)?,
            catalog_page: read_u32(page, DB_CATALOG_PAGE_OFFSET)?,
            catalog_checksum: read_u64(page, DB_CATALOG_CHECKSUM_OFFSET)?,
            metadata_state_page: read_u32(page, DB_METADATA_STATE_PAGE_OFFSET)?,
            metadata_state_checksum: read_u64(page, DB_METADATA_STATE_CHECKSUM_OFFSET)?,
            vector_artifact_page: read_u32(page, DB_VECTOR_ARTIFACT_PAGE_OFFSET)?,
            vector_artifact_checksum: read_u64(page, DB_VECTOR_ARTIFACT_CHECKSUM_OFFSET)?,
        },
    })
}

pub fn encode_database_header(
    page: &mut [u8],
    header: &DatabaseHeader,
) -> Result<(), DatabaseHeaderError> {
    ensure_len(page, DB_HEADER_MIN_LEN)?;
    page[DB_MAGIC_OFFSET..DB_MAGIC_OFFSET + PAGE_FILE_MAGIC.len()]
        .copy_from_slice(&PAGE_FILE_MAGIC);
    write_u32(page, DB_VERSION_OFFSET, header.version)?;
    write_u32(page, DB_PAGE_SIZE_OFFSET, header.page_size)?;
    write_u32(page, DB_PAGE_COUNT_OFFSET, header.page_count)?;
    write_u32(page, DB_FREELIST_HEAD_OFFSET, header.freelist_head)?;
    write_u32(page, DB_SCHEMA_VERSION_OFFSET, header.schema_version)?;
    write_u64(page, DB_CHECKPOINT_LSN_OFFSET, header.checkpoint_lsn)?;
    write_u32(
        page,
        DB_PHYSICAL_FORMAT_VERSION_OFFSET,
        header.physical.format_version,
    )?;
    write_u64(page, DB_PHYSICAL_SEQUENCE_OFFSET, header.physical.sequence)?;
    write_u64(page, DB_MANIFEST_ROOT_OFFSET, header.physical.manifest_root)?;
    write_u64(
        page,
        DB_MANIFEST_OLDEST_ROOT_OFFSET,
        header.physical.manifest_oldest_root,
    )?;
    write_u64(page, DB_FREE_SET_ROOT_OFFSET, header.physical.free_set_root)?;
    write_u32(page, DB_MANIFEST_PAGE_OFFSET, header.physical.manifest_page)?;
    write_u64(
        page,
        DB_MANIFEST_CHECKSUM_OFFSET,
        header.physical.manifest_checksum,
    )?;
    write_u32(
        page,
        DB_COLLECTION_ROOTS_PAGE_OFFSET,
        header.physical.collection_roots_page,
    )?;
    write_u64(
        page,
        DB_COLLECTION_ROOTS_CHECKSUM_OFFSET,
        header.physical.collection_roots_checksum,
    )?;
    write_u32(
        page,
        DB_COLLECTION_ROOT_COUNT_OFFSET,
        header.physical.collection_root_count,
    )?;
    write_u32(
        page,
        DB_SNAPSHOT_COUNT_OFFSET,
        header.physical.snapshot_count,
    )?;
    write_u32(page, DB_INDEX_COUNT_OFFSET, header.physical.index_count)?;
    write_u32(
        page,
        DB_CATALOG_COLLECTION_COUNT_OFFSET,
        header.physical.catalog_collection_count,
    )?;
    write_u64(
        page,
        DB_CATALOG_TOTAL_ENTITIES_OFFSET,
        header.physical.catalog_total_entities,
    )?;
    write_u32(page, DB_EXPORT_COUNT_OFFSET, header.physical.export_count)?;
    write_u32(
        page,
        DB_GRAPH_PROJECTION_COUNT_OFFSET,
        header.physical.graph_projection_count,
    )?;
    write_u32(
        page,
        DB_ANALYTICS_JOB_COUNT_OFFSET,
        header.physical.analytics_job_count,
    )?;
    write_u32(
        page,
        DB_MANIFEST_EVENT_COUNT_OFFSET,
        header.physical.manifest_event_count,
    )?;
    write_u32(page, DB_REGISTRY_PAGE_OFFSET, header.physical.registry_page)?;
    write_u64(
        page,
        DB_REGISTRY_CHECKSUM_OFFSET,
        header.physical.registry_checksum,
    )?;
    write_u32(page, DB_RECOVERY_PAGE_OFFSET, header.physical.recovery_page)?;
    write_u64(
        page,
        DB_RECOVERY_CHECKSUM_OFFSET,
        header.physical.recovery_checksum,
    )?;
    write_u32(page, DB_CATALOG_PAGE_OFFSET, header.physical.catalog_page)?;
    write_u64(
        page,
        DB_CATALOG_CHECKSUM_OFFSET,
        header.physical.catalog_checksum,
    )?;
    write_u32(
        page,
        DB_METADATA_STATE_PAGE_OFFSET,
        header.physical.metadata_state_page,
    )?;
    write_u64(
        page,
        DB_METADATA_STATE_CHECKSUM_OFFSET,
        header.physical.metadata_state_checksum,
    )?;
    write_u32(
        page,
        DB_VECTOR_ARTIFACT_PAGE_OFFSET,
        header.physical.vector_artifact_page,
    )?;
    write_u64(
        page,
        DB_VECTOR_ARTIFACT_CHECKSUM_OFFSET,
        header.physical.vector_artifact_checksum,
    )?;
    page[DB_CHECKPOINT_IN_PROGRESS_OFFSET] = if header.checkpoint_in_progress { 1 } else { 0 };
    write_u64(
        page,
        DB_CHECKPOINT_TARGET_LSN_OFFSET,
        header.checkpoint_target_lsn,
    )?;
    write_u64(
        page,
        DB_REQUIRED_CAPABILITIES_OFFSET,
        header.required_capabilities,
    )?;
    // Independently published catalog and DWB authority carry forward from the
    // newest slot; an ordinary header update must not replace either extension.
    Ok(())
}

// ── Paged superblock zone (ADR 0038 §2 phase 1) ─────────────────────────
//
// The first two sectors of a paged `.rdb` are the superblock zone: a
// ping-pong pair of fixed-size slots. Each slot holds the page-0 image (page
// header + database header + encryption header) followed by a trailer that
// carries the slot's copy index, generation counter and CRC.
//
// An update always writes the *older* slot and fsyncs before it becomes the
// newest valid copy, so a crash mid-write can only ever damage the copy that
// was already stale. `select_paged_superblock` picks the highest generation
// whose CRC verifies; both invalid means the store does not open.
//
// The zone lives inside page 0's 16 KiB, whose tail was unused. Page 0 is
// therefore no longer a checksummed `Page` — the slot CRCs are its integrity
// contract.

/// Bytes per superblock slot. Sector-aligned so one slot write never touches
/// its sibling.
pub const PAGED_SUPERBLOCK_SLOT_SIZE: usize = 4096;

/// The ping-pong pair.
pub const PAGED_SUPERBLOCK_SLOT_COUNT: usize = 2;

/// Total bytes reserved for the superblock zone at the head of the file.
pub const PAGED_SUPERBLOCK_ZONE_SIZE: usize =
    PAGED_SUPERBLOCK_SLOT_SIZE * PAGED_SUPERBLOCK_SLOT_COUNT;

const PAGED_SUPERBLOCK_MAGIC: [u8; 8] = *b"RDBPSBK1";
const PAGED_SUPERBLOCK_SLOT_VERSION: u32 = 1;

/// Offset of the trailer within a slot: magic(8) ‖ version(4) ‖ copy(4) ‖
/// generation(8) ‖ crc(4) ‖ reserved(4). Everything before it is the page-0
/// image, which is why the offline migration tool can strip the trailer to
/// recover the sidecar-era page 0 byte for byte.
pub const PAGED_SUPERBLOCK_TRAILER_OFFSET: usize = PAGED_SUPERBLOCK_SLOT_SIZE - 32;
const PAGED_SUPERBLOCK_VERSION_OFFSET: usize = PAGED_SUPERBLOCK_TRAILER_OFFSET + 8;
const PAGED_SUPERBLOCK_COPY_OFFSET: usize = PAGED_SUPERBLOCK_TRAILER_OFFSET + 12;
const PAGED_SUPERBLOCK_GENERATION_OFFSET: usize = PAGED_SUPERBLOCK_TRAILER_OFFSET + 16;
const PAGED_SUPERBLOCK_CRC_OFFSET: usize = PAGED_SUPERBLOCK_TRAILER_OFFSET + 24;

/// The newest valid copy found in a superblock zone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PagedSuperblockSelection {
    pub copy_index: usize,
    pub generation: u64,
}

/// Byte offset of `copy_index`'s slot from the start of the file.
pub fn paged_superblock_slot_offset(copy_index: usize) -> u64 {
    (copy_index % PAGED_SUPERBLOCK_SLOT_COUNT) as u64 * PAGED_SUPERBLOCK_SLOT_SIZE as u64
}

/// The copy a fresh update must target: always the one that is *not* newest,
/// so the newest durable copy survives a crash during the write.
pub fn paged_superblock_next_copy(newest: Option<PagedSuperblockSelection>) -> usize {
    match newest {
        Some(selection) => (selection.copy_index + 1) % PAGED_SUPERBLOCK_SLOT_COUNT,
        None => 0,
    }
}

/// Stamp `slot`'s trailer (copy index, generation) and seal it with a CRC over
/// everything that precedes the checksum field.
pub fn seal_paged_superblock_slot(
    slot: &mut [u8],
    copy_index: usize,
    generation: u64,
) -> Result<(), DatabaseHeaderError> {
    ensure_len(slot, PAGED_SUPERBLOCK_SLOT_SIZE)?;
    slot[PAGED_SUPERBLOCK_TRAILER_OFFSET..PAGED_SUPERBLOCK_TRAILER_OFFSET + 8]
        .copy_from_slice(&PAGED_SUPERBLOCK_MAGIC);
    write_u32(
        slot,
        PAGED_SUPERBLOCK_VERSION_OFFSET,
        PAGED_SUPERBLOCK_SLOT_VERSION,
    )?;
    write_u32(
        slot,
        PAGED_SUPERBLOCK_COPY_OFFSET,
        u32::try_from(copy_index).unwrap_or(u32::MAX),
    )?;
    write_u64(slot, PAGED_SUPERBLOCK_GENERATION_OFFSET, generation)?;
    let crc = paged_superblock_crc(&slot[..PAGED_SUPERBLOCK_CRC_OFFSET]);
    write_u32(slot, PAGED_SUPERBLOCK_CRC_OFFSET, crc)?;
    // The 4 trailing reserved bytes stay zero.
    write_u32(slot, PAGED_SUPERBLOCK_CRC_OFFSET + 4, 0)
}

/// Decode `slot`'s generation, or `None` when the slot was never written, is
/// torn, carries a foreign copy index, or fails its CRC.
pub fn paged_superblock_slot_generation(slot: &[u8], copy_index: usize) -> Option<u64> {
    if slot.len() < PAGED_SUPERBLOCK_SLOT_SIZE {
        return None;
    }
    if slot[PAGED_SUPERBLOCK_TRAILER_OFFSET..PAGED_SUPERBLOCK_TRAILER_OFFSET + 8]
        != PAGED_SUPERBLOCK_MAGIC
    {
        return None;
    }
    if read_u32(slot, PAGED_SUPERBLOCK_VERSION_OFFSET).ok()? != PAGED_SUPERBLOCK_SLOT_VERSION {
        return None;
    }
    // A slot that names a different copy is a misdirected write, not a
    // legitimately older generation.
    if read_u32(slot, PAGED_SUPERBLOCK_COPY_OFFSET).ok()? != u32::try_from(copy_index).ok()? {
        return None;
    }
    let stored = read_u32(slot, PAGED_SUPERBLOCK_CRC_OFFSET).ok()?;
    if paged_superblock_crc(&slot[..PAGED_SUPERBLOCK_CRC_OFFSET]) != stored {
        return None;
    }
    read_u64(slot, PAGED_SUPERBLOCK_GENERATION_OFFSET).ok()
}

/// Pick the newest valid copy in a full superblock zone. `None` means both
/// copies are invalid: the caller must refuse to open the store.
pub fn select_paged_superblock(zone: &[u8]) -> Option<PagedSuperblockSelection> {
    (0..PAGED_SUPERBLOCK_SLOT_COUNT)
        .filter_map(|copy_index| {
            let start = copy_index * PAGED_SUPERBLOCK_SLOT_SIZE;
            let slot = zone.get(start..start + PAGED_SUPERBLOCK_SLOT_SIZE)?;
            Some(PagedSuperblockSelection {
                copy_index,
                generation: paged_superblock_slot_generation(slot, copy_index)?,
            })
        })
        .max_by_key(|selection| selection.generation)
}

fn paged_superblock_crc(bytes: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(bytes);
    hasher.finalize()
}

fn ensure_len(bytes: &[u8], need: usize) -> Result<(), DatabaseHeaderError> {
    if bytes.len() < need {
        return Err(DatabaseHeaderError::ShortPage {
            need,
            got: bytes.len(),
        });
    }
    Ok(())
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32, DatabaseHeaderError> {
    ensure_len(bytes, offset + 4)?;
    Ok(u32::from_le_bytes(
        bytes[offset..offset + 4].try_into().expect("len checked"),
    ))
}

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16, DatabaseHeaderError> {
    ensure_len(bytes, offset + 2)?;
    Ok(u16::from_le_bytes(
        bytes[offset..offset + 2].try_into().expect("len checked"),
    ))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64, DatabaseHeaderError> {
    ensure_len(bytes, offset + 8)?;
    Ok(u64::from_le_bytes(
        bytes[offset..offset + 8].try_into().expect("len checked"),
    ))
}

fn write_u32(bytes: &mut [u8], offset: usize, value: u32) -> Result<(), DatabaseHeaderError> {
    ensure_len(bytes, offset + 4)?;
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
    Ok(())
}

fn write_u16(bytes: &mut [u8], offset: usize, value: u16) -> Result<(), DatabaseHeaderError> {
    ensure_len(bytes, offset + 2)?;
    bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
    Ok(())
}

fn write_u64(bytes: &mut [u8], offset: usize, value: u64) -> Result<(), DatabaseHeaderError> {
    ensure_len(bytes, offset + 8)?;
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sealed_zone(gen_a: Option<u64>, gen_b: Option<u64>) -> Vec<u8> {
        let mut zone = vec![0u8; PAGED_SUPERBLOCK_ZONE_SIZE];
        for (copy_index, generation) in [gen_a, gen_b].into_iter().enumerate() {
            let Some(generation) = generation else {
                continue;
            };
            let start = copy_index * PAGED_SUPERBLOCK_SLOT_SIZE;
            let slot = &mut zone[start..start + PAGED_SUPERBLOCK_SLOT_SIZE];
            init_database_header_page(slot, 3).expect("init header");
            seal_paged_superblock_slot(slot, copy_index, generation).expect("seal slot");
        }
        zone
    }

    #[test]
    fn superblock_zone_fits_two_sector_aligned_slots_before_page_one() {
        assert_eq!(PAGED_SUPERBLOCK_SLOT_SIZE, 4096);
        assert_eq!(PAGED_SUPERBLOCK_ZONE_SIZE, 8192);
        // Both slots live inside page 0, so page 1 is never touched by a
        // superblock update.
        assert!(PAGED_SUPERBLOCK_ZONE_SIZE <= PAGED_PAGE_SIZE);
        // The database header must not overrun into the slot trailer.
        assert!(DB_HEADER_MIN_LEN < PAGED_SUPERBLOCK_TRAILER_OFFSET);
        assert_eq!(paged_superblock_slot_offset(0), 0);
        assert_eq!(paged_superblock_slot_offset(1), 4096);
    }

    #[test]
    fn sealed_slot_round_trips_generation_and_keeps_the_header_readable() {
        let mut slot = vec![0u8; PAGED_SUPERBLOCK_SLOT_SIZE];
        init_database_header_page(&mut slot, 7).expect("init header");
        seal_paged_superblock_slot(&mut slot, 1, 42).expect("seal slot");

        assert_eq!(paged_superblock_slot_generation(&slot, 1), Some(42));
        assert_eq!(
            database_header_page_count(&slot).expect("database_header_page_count() should succeed"),
            7
        );
    }

    #[test]
    fn selection_prefers_the_newest_valid_copy_and_survives_one_torn_slot() {
        let zone = sealed_zone(Some(4), Some(5));
        assert_eq!(
            select_paged_superblock(&zone),
            Some(PagedSuperblockSelection {
                copy_index: 1,
                generation: 5
            })
        );

        // Tear the newer copy: open falls back to the older intact one.
        let mut torn = zone.clone();
        torn[PAGED_SUPERBLOCK_SLOT_SIZE + 64] ^= 0xFF;
        assert_eq!(
            select_paged_superblock(&torn),
            Some(PagedSuperblockSelection {
                copy_index: 0,
                generation: 4
            })
        );
    }

    #[test]
    fn a_misdirected_slot_copy_is_rejected_not_read_as_an_older_generation() {
        // Slot 0's bytes written at slot 1's offset: right data, wrong place.
        let zone = sealed_zone(Some(9), None);
        let (slot_zero, _) = zone.split_at(PAGED_SUPERBLOCK_SLOT_SIZE);
        assert_eq!(paged_superblock_slot_generation(slot_zero, 1), None);
    }

    #[test]
    fn both_copies_invalid_yields_no_selection() {
        assert_eq!(
            select_paged_superblock(&vec![0u8; PAGED_SUPERBLOCK_ZONE_SIZE]),
            None
        );
        assert_eq!(select_paged_superblock(&[]), None);

        let mut zone = sealed_zone(Some(1), Some(2));
        zone[64] ^= 0xFF;
        zone[PAGED_SUPERBLOCK_SLOT_SIZE + 64] ^= 0xFF;
        assert_eq!(select_paged_superblock(&zone), None);
    }

    #[test]
    fn the_next_copy_to_write_is_always_the_stale_one() {
        assert_eq!(paged_superblock_next_copy(None), 0);
        assert_eq!(
            paged_superblock_next_copy(Some(PagedSuperblockSelection {
                copy_index: 0,
                generation: 3
            })),
            1
        );
        assert_eq!(
            paged_superblock_next_copy(Some(PagedSuperblockSelection {
                copy_index: 1,
                generation: 3
            })),
            0
        );
    }

    #[test]
    fn bit_rot_anywhere_in_the_slot_payload_fails_the_crc() {
        let mut slot = vec![0u8; PAGED_SUPERBLOCK_SLOT_SIZE];
        init_database_header_page(&mut slot, 3).expect("init header");
        seal_paged_superblock_slot(&mut slot, 0, 1).expect("seal slot");

        for offset in [
            0,
            40,
            DB_HEADER_MIN_LEN - 1,
            PAGED_SUPERBLOCK_SLOT_SIZE - 33,
        ] {
            let mut rotted = slot.clone();
            rotted[offset] ^= 0x01;
            assert_eq!(
                paged_superblock_slot_generation(&rotted, 0),
                None,
                "bit rot at offset {offset} must fail the slot CRC"
            );
        }
    }

    #[test]
    fn paged_page_header_round_trips_raw_layout() {
        let header = PagedPageHeader {
            page_type: 13,
            flags: 0b1010_0001,
            cell_count: 42,
            free_start: 44,
            free_end: 16_000,
            page_id: 99,
            parent_id: 88,
            right_child: 77,
            lsn: 66,
            checksum: 55,
        };

        let encoded = encode_paged_page_header(&header);

        assert_eq!(encoded.len(), PAGED_PAGE_HEADER_SIZE);
        assert_eq!(decode_paged_page_header(&encoded), header);
    }

    #[test]
    fn paged_page_header_accessors_update_expected_offsets() {
        let mut page = [0u8; PAGED_PAGE_SIZE];
        page[0] = 13;

        set_paged_page_cell_count(&mut page, 2);
        set_paged_page_free_start(&mut page, 34);
        set_paged_page_free_end(&mut page, 4096);
        set_paged_page_parent_id(&mut page, 7);
        set_paged_page_right_child(&mut page, 8);
        set_paged_page_lsn(&mut page, 9);
        set_paged_page_checksum(&mut page, 10);

        assert_eq!(paged_page_type(&page), 13);
        assert_eq!(paged_page_cell_count(&page), 2);
        assert_eq!(paged_page_free_start(&page), 34);
        assert_eq!(paged_page_free_end(&page), 4096);
        assert_eq!(paged_page_parent_id(&page), 7);
        assert_eq!(paged_page_right_child(&page), 8);
        assert_eq!(paged_page_lsn(&page), 9);
        assert_eq!(paged_page_checksum(&page), 10);
        clear_paged_page_checksum(&mut page);
        assert_eq!(paged_page_checksum(&page), 0);
    }

    #[test]
    fn paged_cell_helpers_round_trip_pointer_and_payload() {
        let mut page = [0u8; PAGED_PAGE_SIZE];
        let pointer = (PAGED_PAGE_SIZE - 14) as u16;

        assert!(write_paged_cell(&mut page, pointer, b"key", b"value"));
        assert!(set_paged_cell_pointer(&mut page, 0, pointer));

        assert_eq!(paged_cell_pointer(&page, 0), Some(pointer));
        let cell = paged_cell_bytes(&page, pointer).expect("cell bytes");
        let (key, value) = paged_cell_key_value(cell).expect("key value");

        assert_eq!(key, b"key");
        assert_eq!(value, b"value");
        assert_eq!(paged_cell_total_len(&page, pointer), Some(14));
    }

    #[test]
    fn database_header_field_helpers_preserve_page_zero_offsets() {
        let mut page = vec![0u8; PAGED_PAGE_SIZE];

        init_database_header_page(&mut page, 7).expect("init database header page");
        set_database_header_version(&mut page, PAGE_FILE_VERSION + 1).expect("set version");
        set_database_header_page_count(&mut page, 9).expect("set page count");
        set_database_header_freelist_head(&mut page, 4).expect("set freelist head");

        assert!(database_header_magic_matches(&page));
        assert!(matches!(
            decode_database_header(&page),
            Err(DatabaseHeaderError::UnsupportedDatabaseVersion { .. })
        ));
        set_database_header_version(&mut page, PAGE_FILE_VERSION).expect("restore version");
        assert_eq!(
            database_header_page_size(&page).unwrap(),
            PAGED_PAGE_SIZE as u32
        );
        assert_eq!(database_header_page_count(&page).unwrap(), 9);
        assert_eq!(database_header_freelist_head(&page).unwrap(), 4);
    }

    #[test]
    fn required_capabilities_round_trip_and_unknown_bits_fail_before_page_reads() {
        let mut page = vec![0u8; PAGED_SUPERBLOCK_SLOT_SIZE];
        let header = DatabaseHeader {
            version: PAGE_REQUIRED_CAPABILITIES_FILE_VERSION,
            required_capabilities: FILE_CAPABILITY_TEMPERATURE,
            ..DatabaseHeader::default()
        };
        encode_database_header(&mut page, &header).expect("encode capabilities");
        assert_eq!(
            decode_database_header(&page)
                .expect("supported capabilities")
                .required_capabilities,
            FILE_CAPABILITY_TEMPERATURE
        );

        set_database_header_required_capabilities(&mut page, 1 << 63)
            .expect("set unknown capability");
        assert_eq!(
            decode_database_header(&page),
            Err(DatabaseHeaderError::UnsupportedRequiredCapabilities(
                1 << 63
            ))
        );
    }

    #[test]
    fn disk_residency_moves_from_legacy_version_to_explicit_capability() {
        let legacy = DatabaseHeader {
            version: PAGE_DISK_RESIDENCY_FILE_VERSION,
            ..DatabaseHeader::default()
        };
        assert!(legacy.requires_disk_residency());

        let resident_result_cache = DatabaseHeader {
            version: PAGE_RESULT_CACHE_FILE_VERSION,
            ..DatabaseHeader::default()
        };
        assert!(!resident_result_cache.requires_disk_residency());

        let disk_result_cache = DatabaseHeader {
            version: PAGE_RESULT_CACHE_DISK_FILE_VERSION,
            ..DatabaseHeader::default()
        };
        assert!(disk_result_cache.requires_disk_residency());

        let temperature_only = DatabaseHeader {
            version: PAGE_REQUIRED_CAPABILITIES_FILE_VERSION,
            required_capabilities: FILE_CAPABILITY_TEMPERATURE,
            ..DatabaseHeader::default()
        };
        assert!(!temperature_only.requires_disk_residency());

        let disk_resident = DatabaseHeader {
            required_capabilities: FILE_CAPABILITY_DISK_RESIDENCY,
            ..temperature_only
        };
        assert!(disk_resident.requires_disk_residency());
    }

    #[test]
    fn legacy_headers_ignore_the_reserved_capability_bytes() {
        let mut page = vec![0u8; PAGED_SUPERBLOCK_SLOT_SIZE];
        init_database_header_page(&mut page, 7).expect("init header");
        set_database_header_required_capabilities(&mut page, u64::MAX)
            .expect("fill reserved bytes");

        assert_eq!(
            decode_database_header(&page)
                .expect("legacy header")
                .required_capabilities,
            0
        );
    }

    #[test]
    fn paged_dwb_frame_round_trips_entries_and_validates_checksum() {
        let mut page = [0u8; PAGED_PAGE_SIZE];
        page[0] = 7;
        let frame = encode_paged_dwb_frame([(42, &page)]);

        let entries = decode_paged_dwb_frame(&frame).expect("decode DWB frame");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].page_id, 42);
        assert_eq!(entries[0].page, page);

        let mut corrupted = frame;
        let last = corrupted.len() - 1;
        corrupted[last] ^= 0xFF;
        assert!(matches!(
            decode_paged_dwb_frame(&corrupted),
            Err(PagedDwbFrameError::ChecksumMismatch { .. })
        ));
    }

    #[test]
    fn paged_encryption_header_round_trips_marker_and_raw_bytes() {
        let header = PagedEncryptionHeader {
            salt: [7u8; PAGED_ENCRYPTION_SALT_SIZE],
            key_check: vec![9u8; PAGED_ENCRYPTION_KEY_CHECK_BLOB_SIZE],
        };
        let mut page = vec![0u8; PAGED_PAGE_SIZE];
        let bytes = encode_paged_encryption_header(&header);

        write_paged_encryption_marker_and_header(&mut page, &bytes)
            .expect("write encryption marker");

        assert!(paged_encryption_marker_present(&page));
        let raw = paged_encryption_header_bytes(&page).expect("header bytes");
        assert_eq!(decode_paged_encryption_header(raw).unwrap(), header);
    }

    #[test]
    fn database_header_round_trips_page_zero_contract() {
        let header = DatabaseHeader {
            version: PAGE_FILE_VERSION,
            page_size: PAGED_PAGE_SIZE as u32,
            page_count: 42,
            freelist_head: 7,
            schema_version: 3,
            checkpoint_lsn: 99,
            checkpoint_in_progress: true,
            checkpoint_target_lsn: 123,
            required_capabilities: FILE_CAPABILITY_TEMPERATURE,
            physical: PhysicalFileHeader {
                format_version: 11,
                sequence: 12,
                manifest_oldest_root: 13,
                manifest_root: 14,
                free_set_root: 15,
                manifest_page: 16,
                manifest_checksum: 17,
                collection_roots_page: 18,
                collection_roots_checksum: 19,
                collection_root_count: 20,
                snapshot_count: 21,
                index_count: 22,
                catalog_collection_count: 23,
                catalog_total_entities: 24,
                export_count: 25,
                graph_projection_count: 26,
                analytics_job_count: 27,
                manifest_event_count: 28,
                registry_page: 29,
                registry_checksum: 30,
                recovery_page: 31,
                recovery_checksum: 32,
                catalog_page: 33,
                catalog_checksum: 34,
                metadata_state_page: 35,
                metadata_state_checksum: 36,
                vector_artifact_page: 37,
                vector_artifact_checksum: 38,
            },
        };
        let mut page = vec![0u8; PAGED_PAGE_SIZE];

        encode_database_header(&mut page, &header).expect("encode header");

        assert!(database_header_magic_matches(&page));
        let decoded = decode_database_header(&page).expect("decode header");
        assert_eq!(decoded, header);
    }

    #[test]
    fn database_header_rejects_newer_versions() {
        let mut page = vec![0u8; PAGED_PAGE_SIZE];
        let header = DatabaseHeader {
            version: PAGE_FILE_VERSION + 1,
            ..DatabaseHeader::default()
        };
        encode_database_header(&mut page, &header).expect("encode header");

        assert!(matches!(
            decode_database_header(&page),
            Err(DatabaseHeaderError::UnsupportedDatabaseVersion { .. })
        ));
    }
}
