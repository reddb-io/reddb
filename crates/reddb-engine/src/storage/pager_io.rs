//! Byte I/O shared by the native pager and exclusively owned browser handles.
//!
//! The owner supplies locking, read-only policy, WAL-first ordering, allocation
//! fences and encryption. It must stop using a handle after failed I/O and
//! reopen/recover before resuming. These functions do not form a database API.

#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

mod staging;
pub(crate) use staging::StagedPageBatch;

use super::page::{Page, PageError, PageType, PAGE_SIZE};
use reddb_file::{VfsFile, PAGED_SUPERBLOCK_SLOT_SIZE, PAGED_SUPERBLOCK_ZONE_SIZE};
use std::io::{self, SeekFrom};

mod dwb_publication;

pub(crate) fn requires_dwb_publication<F: VfsFile>(file: &mut F) -> Result<bool, PagerIoError> {
    dwb_publication::enabled(file)
}

pub const DWB_ZONE_START_PAGE: u32 = 3;
pub const DWB_ZONE_PAGES: u32 = 64;
pub const DWB_ZONE_BYTES: usize = DWB_ZONE_PAGES as usize * PAGE_SIZE;
pub const FIRST_ALLOCATABLE_PAGE: u32 = DWB_ZONE_START_PAGE + DWB_ZONE_PAGES;
pub const DWB_MAX_PAGES_PER_FRAME: usize =
    (DWB_ZONE_BYTES - reddb_file::PAGED_DWB_HEADER_SIZE) / reddb_file::PAGED_DWB_ENTRY_SIZE;

#[derive(Debug)]
pub enum PagerIoError {
    Io(io::Error),
    Page(PageError),
    InvalidDatabase(String),
}

impl std::fmt::Display for PagerIoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "I/O error: {error}"),
            Self::Page(error) => write!(f, "Page error: {error}"),
            Self::InvalidDatabase(message) => write!(f, "Invalid database: {message}"),
        }
    }
}

impl std::error::Error for PagerIoError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Page(error) => Some(error),
            Self::InvalidDatabase(_) => None,
        }
    }
}

impl From<io::Error> for PagerIoError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<PageError> for PagerIoError {
    fn from(error: PageError) -> Self {
        Self::Page(error)
    }
}

/// Check a page that was read from the file.
pub fn check_page(page: Page, page_id: u32, verify_checksum: bool) -> Result<Page, PagerIoError> {
    // Page 0 contains independently sealed superblocks, not a page checksum.
    if verify_checksum && page_id != 0 {
        page.verify_checksum()?;
        check_page_identity(&page, page_id)?;
    }
    Ok(page)
}

/// Attempt a shared-handle positional page read without relying on the file's
/// implicit cursor. Returns `None` if `file` does not support positional I/O,
/// allowing callers to fall back to exclusive `seek` + `read_exact`.
pub fn try_read_page_image_at<F: VfsFile>(
    file: &F,
    page_id: u32,
) -> Option<Result<Page, PagerIoError>> {
    let offset = u64::from(page_id) * PAGE_SIZE as u64;
    let mut page = Page::zeroed();
    match file.read_exact_at(offset, page.as_bytes_mut())? {
        Ok(()) => Some(Ok(page)),
        Err(error) => Some(Err(PagerIoError::Io(error))),
    }
}

/// Attempt a shared-handle positional page read and optional CRC32/identity
/// verification. Returns `None` if `file` does not support positional I/O.
pub fn try_read_page_at<F: VfsFile>(
    file: &F,
    page_id: u32,
    verify_checksum: bool,
) -> Option<Result<Page, PagerIoError>> {
    match try_read_page_image_at(file, page_id)? {
        Ok(page) => Some(check_page(page, page_id, verify_checksum)),
        Err(error) => Some(Err(error)),
    }
}

pub fn read_page<F: VfsFile>(
    file: &mut F,
    page_id: u32,
    verify_checksum: bool,
) -> Result<Page, PagerIoError> {
    file.seek(SeekFrom::Start(u64::from(page_id) * PAGE_SIZE as u64))?;
    let mut page = Page::zeroed();
    file.read_exact(page.as_bytes_mut())?;
    check_page(page, page_id, verify_checksum)
}

/// Check plaintext identity only; encrypted envelopes are authenticated by the host.
pub fn check_page_identity(page: &Page, expected: u32) -> Result<(), PagerIoError> {
    if expected != 0 && page.page_id() != expected {
        return Err(PagerIoError::InvalidDatabase(format!(
            "page identity mismatch: requested {expected}, found {}",
            page.page_id()
        )));
    }
    Ok(())
}

/// Raw write, without a durability barrier. The owner controls publication.
pub fn write_page<F: VfsFile>(file: &mut F, page_id: u32, page: &Page) -> Result<(), PagerIoError> {
    file.seek(SeekFrom::Start(u64::from(page_id) * PAGE_SIZE as u64))?;
    file.write_all(page.as_bytes())?;
    Ok(())
}

/// Only homes covered by an unpublished reservation or a durable before-image.
/// Leave gaps, DWB frames and all publication barriers to the caller.
///
/// Reuses a caller-owned scratch buffer across chunks so multi-megabyte
/// checkpoint flushes avoid repeated `1 MiB` buffer allocations and page
/// faults (`B-114b`).
pub(super) fn write_unpublished_pages_with_buf<F: VfsFile>(
    file: &mut F,
    pages: &[(u32, &Page)],
    buf: &mut Vec<u8>,
) -> Result<(), PagerIoError> {
    const MAX_RUN: usize = 1024 * 1024 / PAGE_SIZE;
    for run in pages.chunk_by(|a, b| a.0.checked_add(1) == Some(b.0)) {
        for chunk in run.chunks(MAX_RUN) {
            let (first, page) = chunk[0];
            if chunk.len() == 1 {
                write_page(file, first, page)?;
                continue;
            }
            let needed = chunk.len() * PAGE_SIZE;
            buf.clear();
            if buf.capacity() < needed {
                buf.reserve_exact(needed - buf.len());
            }
            for (_, page) in chunk {
                buf.extend_from_slice(page.as_bytes());
            }
            file.seek(SeekFrom::Start(u64::from(first) * PAGE_SIZE as u64))?;
            file.write_all(buf)?;
        }
    }
    Ok(())
}

/// Repeats a read that the disk did not answer three times more, within 0.4 s.
/// For reads whose failure stops all later writes.
pub(super) fn ask_again<T, E>(
    mut read: impl FnMut() -> Result<T, E>,
    io_error: impl Fn(&E) -> Option<&io::Error>,
) -> Result<T, E> {
    let mut result = read();
    for pause_ms in [5, 50, 350] {
        match result.as_ref().err().and_then(&io_error) {
            Some(error) if error.kind() != io::ErrorKind::UnexpectedEof => {}
            _ => break,
        }
        #[cfg(not(target_arch = "wasm32"))]
        std::thread::sleep(std::time::Duration::from_millis(pause_ms));
        #[cfg(target_arch = "wasm32")]
        let _ = pause_ms;
        result = read();
    }
    result
}

/// Every write of a superblock or of the double-write zone reads this first, so
/// it asks a disk that does not answer again.
pub fn read_superblock_zone<F: VfsFile>(
    file: &mut F,
) -> Result<[u8; PAGED_SUPERBLOCK_ZONE_SIZE], PagerIoError> {
    ask_again(
        || read_superblock_zone_once(file),
        |error| match error {
            PagerIoError::Io(error) => Some(error),
            _ => None,
        },
    )
}

fn read_superblock_zone_once<F: VfsFile>(
    file: &mut F,
) -> Result<[u8; PAGED_SUPERBLOCK_ZONE_SIZE], PagerIoError> {
    let len = file.file_len()?;
    let mut zone = [0u8; PAGED_SUPERBLOCK_ZONE_SIZE];
    let readable = usize::try_from(len.min(PAGED_SUPERBLOCK_ZONE_SIZE as u64))
        .expect("readable prefix is bounded by the superblock zone");
    if readable > 0 {
        file.seek(SeekFrom::Start(0))?;
        file.read_exact(&mut zone[..readable])?;
    }
    Ok(zone)
}

/// Seal and sync only the stale slot; the owner selects it and its generation.
pub fn write_superblock_slot<F: VfsFile>(
    file: &mut F,
    slot: &mut [u8; PAGED_SUPERBLOCK_SLOT_SIZE],
    copy_index: usize,
    generation: u64,
) -> Result<(), PagerIoError> {
    reddb_file::seal_paged_superblock_slot(slot, copy_index, generation)
        .map_err(|error| PagerIoError::InvalidDatabase(error.to_string()))?;
    file.seek(SeekFrom::Start(reddb_file::paged_superblock_slot_offset(
        copy_index,
    )))?;
    file.write_all(slot)?;
    file.sync_all()?;
    Ok(())
}

pub fn dwb_zone_offset() -> u64 {
    u64::from(DWB_ZONE_START_PAGE) * PAGE_SIZE as u64
}

/// Clear the in-file DWB zone with valid reserved pages and sync it.
pub fn clear_dwb_zone<F: VfsFile>(file: &mut F) -> Result<(), PagerIoError> {
    clear_dwb_prefix(file, DWB_ZONE_PAGES)
}

fn clear_dwb_prefix<F: VfsFile>(file: &mut F, pages: u32) -> Result<(), PagerIoError> {
    assert!(pages <= DWB_ZONE_PAGES, "DWB prefix fits its reserved zone");
    for page_id in DWB_ZONE_START_PAGE..DWB_ZONE_START_PAGE + pages {
        let mut page = Page::new(PageType::Header, page_id);
        page.update_checksum();
        write_page(file, page_id, &page)?;
    }
    file.sync_all()?;
    Ok(())
}

pub fn dwb_zone_is_clear(buffer: &[u8]) -> bool {
    if buffer.len() != DWB_ZONE_BYTES {
        return false;
    }
    for (index, chunk) in buffer.chunks_exact(PAGE_SIZE).enumerate() {
        let Ok(page) = Page::from_slice(chunk) else {
            return false;
        };
        if page.verify_checksum().is_err()
            || page.page_id()
                != DWB_ZONE_START_PAGE
                    + u32::try_from(index).expect("DWB page index is bounded by its zone")
            || page.page_type().ok() != Some(PageType::Header)
        {
            return false;
        }
    }
    true
}

/// The caller must make the batch's WAL durable before entering this function.
/// With DWB enabled: stage+sync and home pages+sync for each bounded frame,
/// then clear+sync once. With DWB disabled, the caller's proven atomic-write
/// policy applies.
pub fn write_pages<F: VfsFile, P: std::borrow::Borrow<Page>>(
    file: &mut F,
    pages: &[(u32, P)],
    double_write: bool,
) -> Result<(), PagerIoError> {
    if pages.is_empty() {
        return Ok(());
    }
    if !double_write {
        for (page_id, page) in pages {
            write_page(file, *page_id, page.borrow())?;
        }
        return Ok(());
    }

    let mut authority = dwb_publication::authority(file)?;
    let protected = authority.is_some();
    for chunk in pages.chunks(DWB_MAX_PAGES_PER_FRAME.max(1)) {
        let buffer = reddb_file::encode_paged_dwb_frame(
            chunk
                .iter()
                .map(|(page_id, page)| (*page_id, page.borrow().as_bytes())),
        );
        assert!(buffer.len() <= DWB_ZONE_BYTES, "DWB frame fits its zone");
        let mut publication = protected.then(|| dwb_publication::publication(&buffer));
        if protected {
            let mut seen = std::collections::HashSet::new();
            if chunk.iter().any(|(id, _)| {
                *id == 0
                    || (DWB_ZONE_START_PAGE..FIRST_ALLOCATABLE_PAGE).contains(id)
                    || !seen.insert(*id)
            }) {
                return Err(PagerIoError::InvalidDatabase(
                    "invalid DWB publication ownership".into(),
                ));
            }
        }
        if let (Some(auth), Some(publication)) = (authority.as_mut(), publication) {
            auth.publish_both(file, publication)?;
        }
        file.seek(SeekFrom::Start(dwb_zone_offset()))?;
        file.write_all(&buffer)?;
        file.sync_all()?;
        if let (Some(auth), Some(publication)) = (authority.as_mut(), publication.as_mut()) {
            publication.phase = reddb_file::file_format::DwbPhase::Ready;
            auth.publish_ready_single(file, *publication)?;
        }
        for (page_id, page) in chunk {
            write_page(file, *page_id, page.borrow())?;
        }
        file.sync_all()?;
        if let (Some(auth), Some(publication)) = (authority.as_mut(), publication) {
            // A live writer started with a recovered zone and overwrote only
            // this prefix. Include the last partial page when restoring it.
            let dirty_pages = publication
                .frame_bytes
                .div_ceil(u32::try_from(PAGE_SIZE).expect("page size fits u32"));
            auth.consume(file, publication, dirty_pages)?;
        }
    }
    // Legacy frames' home pages are durable before the next frame replaces their
    // staging image. An interrupted replacement can replay the old frame or
    // discard an incomplete new one: neither can lose those durable homes.
    // Only the final legacy frame needs clearing before returning to the owner.
    // Guarded frames fence Consumed and clear before the next Preparing phase.
    if !protected {
        clear_dwb_zone(file)?;
    }
    Ok(())
}

fn has_complete_dwb_zone<F: VfsFile>(file: &mut F) -> Result<bool, PagerIoError> {
    if file.file_len()? >= dwb_zone_offset() + DWB_ZONE_BYTES as u64 {
        return Ok(true);
    }
    // The complete reserved zone precedes the guarded capability fence. A
    // shorter file lost durable bytes; it is not an interrupted stage/clear.
    if dwb_publication::enabled(file)? {
        return Err(PagerIoError::InvalidDatabase(
            "DWB generation authority: reserved zone is truncated".into(),
        ));
    }
    Ok(false)
}

/// Replay a complete staged DWB frame before allowing page access. Incomplete
/// staging is discarded as on the native path: home writes start only after
/// the complete frame crossed its barrier. No database root is recreated.
pub fn recover_from_dwb<F: VfsFile>(file: &mut F) -> Result<(), PagerIoError> {
    if !has_complete_dwb_zone(file)? {
        return Ok(());
    }
    if !dwb_publication::enabled(file)? {
        return staging::recover(file);
    }
    let buffer = read_guarded_dwb_zone(file)?;
    let plan = dwb_publication::plan(file, &buffer)?.ok_or_else(|| {
        PagerIoError::InvalidDatabase("DWB generation authority disappeared during recovery".into())
    })?;
    let authority = match plan {
        dwb_publication::Recovery::Unchanged => return Ok(()),
        dwb_publication::Recovery::Discard(authority) => authority,
        dwb_publication::Recovery::Apply(authority) => {
            // Validate the independent digest and every address before the
            // first home write. Repeat both Ready fences even when recovery
            // selected a Preparing fallback after an interrupted publication.
            let mut ready = authority;
            ready.phase = reddb_file::file_format::DwbPhase::Ready;
            dwb_publication::publish(file, ready)?;
            let entries = reddb_file::decode_paged_dwb_frame(&buffer)
                .map_err(|error| PagerIoError::InvalidDatabase(error.to_string()))?;
            for entry in entries {
                write_page(file, entry.page_id, &Page::from_bytes(entry.page))?;
            }
            file.sync_all()?;
            authority
        }
    };
    dwb_publication::consume(file, authority, DWB_ZONE_PAGES)
}

/// Read a complete staged frame without consuming or repairing the source.
/// Incomplete staging cannot have reached home pages and is ignored, just as
/// in writer recovery. The frame decoder bounds the number of pages.
pub fn read_dwb_pages<F: VfsFile>(file: &mut F) -> Result<Vec<(u32, Page)>, PagerIoError> {
    if !has_complete_dwb_zone(file)? {
        return Ok(Vec::new());
    }
    if !dwb_publication::enabled(file)? {
        return staging::read_pages(file);
    }
    let buffer = read_guarded_dwb_zone(file)?;
    let plan = dwb_publication::plan(file, &buffer)?.ok_or_else(|| {
        PagerIoError::InvalidDatabase("DWB generation authority disappeared during recovery".into())
    })?;
    if !matches!(plan, dwb_publication::Recovery::Apply(_)) {
        return Ok(Vec::new());
    }
    Ok(reddb_file::decode_paged_dwb_frame(&buffer)
        .map_err(|error| PagerIoError::InvalidDatabase(error.to_string()))?
        .into_iter()
        .map(|entry| (entry.page_id, Page::from_bytes(entry.page)))
        .collect())
}

fn read_guarded_dwb_zone<F: VfsFile>(file: &mut F) -> Result<Vec<u8>, PagerIoError> {
    if DWB_ZONE_BYTES > file.max_read_buffer_bytes() {
        return Err(PagerIoError::InvalidDatabase(
            "guarded double-write recovery exceeds the owned read budget".into(),
        ));
    }
    let mut buffer = vec![0u8; DWB_ZONE_BYTES];
    file.seek(SeekFrom::Start(dwb_zone_offset()))?;
    file.read_exact(&mut buffer)?;
    Ok(buffer)
}
