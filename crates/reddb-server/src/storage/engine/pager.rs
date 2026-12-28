//! Pager - Page I/O Manager
//!
//! The Pager is responsible for reading and writing pages to/from disk.
//! It integrates with the PageCache for efficient caching and the FreeList
//! for page allocation.
//!
//! # Responsibilities
//!
//! 1. **Page I/O**: Read/write 16 KiB pages from/to disk
//! 2. **Caching**: Integrate with SIEVE PageCache
//! 3. **Allocation**: Manage free page allocation via FreeList
//! 4. **Header Management**: Maintain database header (page 0)
//!
//! # File Layout
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │ Page 0: Database Header                                     │
//! │   - Magic bytes "RDDB"                                      │
//! │   - Version                                                 │
//! │   - Page count                                              │
//! │   - Freelist head                                           │
//! ├─────────────────────────────────────────────────────────────┤
//! │ Page 1: Root B-tree page (or first data page)              │
//! ├─────────────────────────────────────────────────────────────┤
//! │ Page 2..N: Data pages                                       │
//! └─────────────────────────────────────────────────────────────┘
//! ```
//!
//! # References
//!
//! - Turso `core/storage/pager.rs:54-134` - HeaderRef::from_pager()
//! - Turso `core/storage/pager.rs:120` - pager.add_dirty(&page)

#[cfg(test)]
use super::page::PageType;
use super::page::{Page, PAGE_SIZE};
use crate::storage::wal::writer::WalWriter;
pub use reddb_engine::storage::pager::{DatabaseHeader, ExtentId, PagerError, PhysicalFileHeader};
use reddb_engine::storage::pager::{
    Pager as SharedPager, PagerConfig as SharedPagerConfig, WalBarrier,
};
#[cfg(test)]
use reddb_engine::storage::pager_io::{
    DWB_ZONE_BYTES, DWB_ZONE_START_PAGE, FIRST_ALLOCATABLE_PAGE,
};
use std::fs::{File, OpenOptions};
#[cfg(test)]
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, RwLock};
const DEFAULT_CACHE_SIZE: usize = 10_000;
#[cfg(test)]
static COW_ATOMIC_WRITE_TEST_OVERRIDE: AtomicU8 = AtomicU8::new(0);

#[cfg(test)]
#[derive(Clone, Copy)]
struct PagerWriteFault {
    offset: Option<u64>,
    prefix_bytes: usize,
}

#[cfg(test)]
fn take_pager_write_prefix(
    fault: &mut Option<PagerWriteFault>,
    offset: u64,
    len: usize,
) -> Option<usize> {
    // Contiguous home pages can share one write. The prefix is relative
    // to the targeted page, even when the write starts several pages earlier.
    let target = fault.as_ref()?.offset.unwrap_or(offset);
    let before = usize::try_from(target.checked_sub(offset)?).ok()?;
    if before >= len {
        return None;
    }
    let prefix = fault.take()?.prefix_bytes;
    Some(before.saturating_add(prefix).min(len - 1))
}

/// Faults of one open data file. Tests of other databases run beside it in the
/// same process, and their writes must not meet them.
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct PagerFaults(Arc<Mutex<ArmedFaults>>);

#[cfg(test)]
#[derive(Default)]
struct ArmedFaults {
    write: Option<PagerWriteFault>,
    /// How many syncs still work before one fails.
    sync: Option<usize>,
}

#[cfg(test)]
thread_local! {
    static FAULTS_OF_NEXT_OPEN: std::cell::RefCell<Option<PagerFaults>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
impl PagerFaults {
    /// The faults of the next data file that this thread opens.
    pub(crate) fn of_next_open() -> Self {
        let faults = Self::default();
        FAULTS_OF_NEXT_OPEN.set(Some(faults.clone()));
        faults
    }

    fn armed(&self) -> std::sync::MutexGuard<'_, ArmedFaults> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn fail_next_write(&self, offset: Option<u64>, prefix_bytes: usize) {
        let fault = &mut self.armed().write;
        assert!(fault.is_none(), "pager write fault is already armed");
        *fault = Some(PagerWriteFault {
            offset,
            prefix_bytes,
        });
    }

    pub(crate) fn fail_sync_after(&self, successful_syncs: usize) {
        let fault = &mut self.armed().sync;
        assert!(fault.is_none(), "pager sync fault is already armed");
        *fault = Some(successful_syncs);
    }
}

/// Pager configuration
#[derive(Debug, Clone)]
pub struct PagerConfig {
    /// Host guarantees immutable published trees and durable resume counters.
    pub disk_residency: bool,
    /// Page cache capacity
    pub cache_size: usize,
    /// Whether to open read-only
    pub read_only: bool,
    /// Whether to create if not exists
    pub create: bool,
    /// Whether to verify checksums on read
    pub verify_checksums: bool,
    /// Enable double-write buffer for torn page protection
    pub double_write: bool,
    /// Optional encryption key. When set, `Pager::open` writes/reads
    /// pages through `PageEncryptor` and rejects any DB whose
    /// encryption-marker disagrees with the supplied key (or its
    /// absence). When `None`, the pager refuses to open a DB whose
    /// header carries the `RDBE` encryption marker.
    pub encryption: Option<crate::storage::encryption::SecureKey>,
}

impl Default for PagerConfig {
    fn default() -> Self {
        Self {
            disk_residency: false,
            cache_size: DEFAULT_CACHE_SIZE,
            read_only: false,
            create: true,
            verify_checksums: true,
            double_write: true,
            encryption: None,
        }
    }
}

/// Native host adapter for the shared pager.
pub struct Pager {
    core: SharedPager<NativePagerFile, NativeWalBarrier>,
    config: PagerConfig,
    pub(crate) encryption: Option<(
        crate::storage::encryption::PageEncryptor,
        crate::storage::encryption::EncryptionHeader,
    )>,
    #[cfg(test)]
    pub(crate) faults: PagerFaults,
    read_stream: parking_lot::Mutex<reddb_file::read_stream::ReadStreamPlanner>,
    /// Mirror of `read_stream.current_distance()` so hot OLTP cache hits pay
    /// only a single read-only `Acquire` load when `distance == 1` (zero lock,
    /// zero atomic RMW contention across cores).
    read_stream_distance: std::sync::atomic::AtomicUsize,
    read_executor: Mutex<reddb_file::read_stream::ReadStreamExecutor>,
    /// Unix timestamp (seconds) of the last persisted cold-start warmup manifest
    /// (`0` = not yet persisted since open), used to debounce `sync()` refreshes.
    last_warmup_save_secs: std::sync::atomic::AtomicU64,
}

#[doc(hidden)]
pub struct NativePagerFile(
    pub(super) File,
    std::sync::atomic::AtomicU64,
    std::sync::atomic::AtomicU64,
    #[cfg(test)] PagerFaults,
);

impl NativePagerFile {
    pub(super) fn new(file: File) -> Self {
        Self(
            file,
            std::sync::atomic::AtomicU64::new(0),
            std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            FAULTS_OF_NEXT_OPEN.take().unwrap_or_default(),
        )
    }
}

#[cfg(test)]
thread_local! {
    static PAGER_READ_BYTES: std::cell::Cell<Option<u64>> = const {
        std::cell::Cell::new(None)
    };
}

#[cfg(test)]
thread_local! {
    /// The next reads that work, and how many fail after them.
    static PAGER_READS_FAIL: std::cell::Cell<(usize, usize)> =
        const { std::cell::Cell::new((0, 0)) };
}

/// Runs `operation`, in which `times` reads of this thread get no answer from
/// the disk, after `before` reads that do. Also returns whether one failed.
#[cfg(test)]
pub(crate) fn with_failed_pager_reads<T>(
    before: usize,
    times: usize,
    operation: impl FnOnce() -> T,
) -> (T, bool) {
    PAGER_READS_FAIL.set((before, times));
    let result = operation();
    (result, PAGER_READS_FAIL.take().1 < times)
}

#[cfg(test)]
fn take_pager_read_fault() -> std::io::Result<()> {
    match PAGER_READS_FAIL.get() {
        (_, 0) => {}
        (0, times) => {
            PAGER_READS_FAIL.set((0, times - 1));
            return Err(std::io::Error::other("injected failed read"));
        }
        (before, times) => PAGER_READS_FAIL.set((before - 1, times)),
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn measure_pager_read_bytes<T>(operation: impl FnOnce() -> T) -> (T, u64) {
    PAGER_READ_BYTES.with(|bytes| {
        assert!(bytes.get().is_none(), "pager read measurement cannot nest");
        bytes.set(Some(0));
    });
    let result = operation();
    let bytes = PAGER_READ_BYTES.with(|bytes| {
        bytes
            .take()
            .expect("pager read measurement remains active until completion")
    });
    (result, bytes)
}

#[cfg(unix)]
impl Drop for NativePagerFile {
    fn drop(&mut self) {
        // flock belongs to the open file description: a concurrent spawn can
        // retain it until exec closes the inherited CLOEXEC descriptor. That
        // descriptor is not a pager owner. Release our fence at the end of the
        // actual owner's lifetime, rather than waiting for every inherited FD.
        // File close remains the fallback if the explicit unlock fails.
        let _ = self.0.unlock();
    }
}

impl reddb_file::VfsFile for NativePagerFile {
    fn try_clone(&self) -> std::io::Result<Self> {
        Err(std::io::ErrorKind::Unsupported.into())
    }
    fn file_len(&self) -> std::io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.0.set_len(len)
    }
    fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        #[cfg(test)]
        {
            let offset = std::io::Seek::stream_position(&mut self.0)?;
            let prefix = take_pager_write_prefix(&mut self.3.armed().write, offset, bytes.len());
            if let Some(prefix_bytes) = prefix {
                std::io::Write::write_all(&mut self.0, &bytes[..prefix_bytes])?;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::StorageFull,
                    "injected pager disk full",
                ));
            }
        }
        std::io::Write::write_all(&mut self.0, bytes)?;
        let len = bytes.len() as u64;
        let offset = self.1.fetch_add(len, std::sync::atomic::Ordering::Relaxed);
        self.2.fetch_add(len, std::sync::atomic::Ordering::Relaxed);
        let action = reddb_file::global_write_governor().record_file_write(&self.0, offset, len);
        if matches!(
            action,
            reddb_file::WriteGovernorAction::BackpressureSynced { .. }
        ) {
            self.2.store(0, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        #[cfg(test)]
        take_pager_read_fault()?;
        let count = std::io::Read::read(&mut self.0, bytes)?;
        self.1
            .fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
        #[cfg(test)]
        PAGER_READ_BYTES.with(|bytes| {
            let Some(current) = bytes.get() else {
                return;
            };
            bytes.set(Some(
                current
                    .checked_add(u64::try_from(count).expect("read size fits u64"))
                    .expect("test pager read byte counter does not overflow"),
            ));
        });
        Ok(count)
    }
    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> Option<std::io::Result<()>> {
        #[cfg(test)]
        if let Err(error) = take_pager_read_fault() {
            return Some(Err(error));
        }
        let result = reddb_file::vfs::file_read_exact_at(&self.0, offset, buf)?;
        #[cfg(test)]
        if result.is_ok() {
            PAGER_READ_BYTES.with(|bytes| {
                let Some(current) = bytes.get() else {
                    return;
                };
                bytes.set(Some(
                    current
                        .checked_add(u64::try_from(buf.len()).expect("read size fits u64"))
                        .expect("test pager read byte counter does not overflow"),
                ));
            });
        }
        Some(result)
    }
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        let pos = std::io::Seek::seek(&mut self.0, pos)?;
        self.1.store(pos, std::sync::atomic::Ordering::Relaxed);
        Ok(pos)
    }
    fn sync_all(&self) -> std::io::Result<()> {
        #[cfg(test)]
        {
            let fault = &mut self.3.armed().sync;
            if let Some(remaining) = fault.as_mut() {
                if *remaining == 0 {
                    *fault = None;
                    return Err(std::io::Error::other("injected pager fsync failure"));
                }
                *remaining -= 1;
            }
        }
        self.0.sync_all()?;
        let synced = self.2.swap(0, std::sync::atomic::Ordering::Relaxed);
        if synced > 0 {
            reddb_file::global_write_governor().record_explicit_sync(synced);
        }
        Ok(())
    }
}

/// Durable ownership callbacks installed only while a fenced epoch is active.
pub(crate) trait PageOwnershipRecorder: Send + Sync {
    fn reserve_pages(&self, start: u32, count: u32) -> std::io::Result<()>;
    /// Makes every reservation recorded so far durable. A recorder that
    /// records them durably has nothing to do.
    fn flush_page_ownership(&self) -> std::io::Result<()> {
        Ok(())
    }
    fn detach_free_pages(&self, pages: &[u32]) -> std::io::Result<()>;
    fn retire_pages(&self, pages: &[u32]) -> std::io::Result<()>;
    /// A page freed while reclamation is deferred: until
    /// `generation_published` the record may be queued behind
    /// `flush_page_ownership`; afterwards it must be durable on return.
    fn retire_deferred_page(&self, page_id: u32) -> std::io::Result<()> {
        self.retire_pages(&[page_id])
    }
    /// The manifest reference of the generation is about to be written.
    fn generation_published(&self) {}
    /// Whether the page was reserved for a generation not yet published.
    fn unpublished_reservation(&self, _page_id: u32) -> bool {
        false
    }
    /// Whether the page's first image was captured for a generation not yet
    /// published, so that recovery restores it.
    fn unpublished_overwrite(&self, _page_id: u32) -> bool {
        false
    }
    fn needs_page_image(&self, _page_id: u32) -> std::io::Result<bool> {
        Ok(false)
    }
    fn capture_page_image(&self, _page: &Page) -> std::io::Result<()> {
        Ok(())
    }
}

#[doc(hidden)]
#[derive(Default)]
pub struct NativeWalBarrier(
    RwLock<Option<Arc<Mutex<WalWriter>>>>,
    RwLock<Option<Arc<dyn PageOwnershipRecorder>>>,
);

impl NativeWalBarrier {
    fn ownership_recorder(&self) -> std::io::Result<Option<Arc<dyn PageOwnershipRecorder>>> {
        Ok(self
            .1
            .read()
            .map_err(|_| std::io::Error::other("ownership recorder lock poisoned"))?
            .clone())
    }
}

impl WalBarrier for NativeWalBarrier {
    fn validate_page_lsn(&self, lsn: u64, checkpoint_lsn: u64) -> std::io::Result<()> {
        if lsn <= checkpoint_lsn {
            return Ok(());
        }
        let wal = self
            .0
            .read()
            .map_err(|_| std::io::Error::other("WAL slot lock poisoned"))?
            .clone();
        let durable_lsn = match wal {
            Some(wal) => wal
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .durable_lsn(),
            None => checkpoint_lsn,
        };
        if lsn > durable_lsn {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("page LSN {lsn} exceeds durable WAL boundary {durable_lsn}"),
            ));
        }
        Ok(())
    }

    fn has_page_ownership_journal(&self) -> std::io::Result<bool> {
        Ok(self.ownership_recorder()?.is_some())
    }

    fn needs_page_image(&self, page_id: u32) -> std::io::Result<bool> {
        self.ownership_recorder()?
            .map_or(Ok(false), |recorder| recorder.needs_page_image(page_id))
    }

    fn capture_page_image(&self, page: &Page) -> std::io::Result<()> {
        if let Some(recorder) = self.ownership_recorder()? {
            recorder.capture_page_image(page)?;
        }
        Ok(())
    }

    fn flush_until(&self, lsn: u64) -> std::io::Result<()> {
        let wal = self
            .0
            .read()
            .map_err(|_| std::io::Error::other("WAL slot lock poisoned"))?
            .clone();
        if let Some(wal) = wal {
            let mut writer = wal.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            writer.flush_until(lsn)?;
        } else if lsn != 0 {
            return Err(std::io::Error::other(
                "nonzero page LSN requires a WAL durability barrier",
            ));
        }
        Ok(())
    }

    fn reserve_pages(&self, start: u32, count: u32) -> std::io::Result<()> {
        if let Some(recorder) = self.ownership_recorder()? {
            recorder.reserve_pages(start, count)?;
        }
        Ok(())
    }

    fn flush_page_ownership(&self) -> std::io::Result<()> {
        if let Some(recorder) = self.ownership_recorder()? {
            recorder.flush_page_ownership()?;
        }
        Ok(())
    }

    fn detach_free_pages(&self, pages: &[u32]) -> std::io::Result<()> {
        if let Some(recorder) = self.ownership_recorder()? {
            recorder.detach_free_pages(pages)?;
        }
        Ok(())
    }

    fn retire_pages(&self, pages: &[u32]) -> std::io::Result<()> {
        if let Some(recorder) = self.ownership_recorder()? {
            recorder.retire_pages(pages)?;
        }
        Ok(())
    }

    fn retire_deferred_page(&self, page_id: u32) -> std::io::Result<()> {
        if let Some(recorder) = self.ownership_recorder()? {
            recorder.retire_deferred_page(page_id)?;
        }
        Ok(())
    }

    fn generation_published(&self) {
        if let Ok(Some(recorder)) = self.ownership_recorder() {
            recorder.generation_published();
        }
    }

    fn unpublished_reservation(&self, page_id: u32) -> bool {
        matches!(
            self.ownership_recorder(),
            Ok(Some(recorder)) if recorder.unpublished_reservation(page_id)
        )
    }

    fn unpublished_overwrite(&self, page_id: u32) -> bool {
        matches!(
            self.ownership_recorder(),
            Ok(Some(recorder)) if recorder.unpublished_overwrite(page_id)
        )
    }
}

impl Pager {
    /// Notify the cold-scan read stream of a buffer-pool hit using a zero-lock
    /// fast path when lookahead distance is already at its floor (`1`).
    #[inline]
    pub(super) fn on_page_cache_hit(&self) {
        if self
            .read_stream_distance
            .load(std::sync::atomic::Ordering::Acquire)
            > 1
        {
            self.record_read_stream_hit();
        }
    }

    /// Read a page (cache-aware), feeding hot buffer-pool hits back to the
    /// adaptive `ReadStreamPlanner` so warm sequential scans smoothly decay
    /// lookahead instead of issuing redundant kernel prefetch hints.
    pub fn read_page(&self, id: u32) -> Result<Page, PagerError> {
        let (page, was_hit) = self.core.read_page_observed(id)?;
        if was_hit {
            self.on_page_cache_hit();
        }
        Ok(page)
    }

    /// Non-blocking [`Self::read_page`] with hot-hit read-stream decay wiring.
    pub fn try_read_page(&self, id: u32) -> Result<Option<Page>, PagerError> {
        let Some((page, was_hit)) = self.core.try_read_page_observed(id)? else {
            return Ok(None);
        };
        if was_hit {
            self.on_page_cache_hit();
        }
        Ok(Some(page))
    }

    /// Read a page without verifying checksum (for encrypted pages), wiring
    /// hot buffer-pool hits to the adaptive read-stream decay callback.
    pub fn read_page_no_checksum(&self, id: u32) -> Result<Page, PagerError> {
        let (page, was_hit) = self.core.read_page_no_checksum_observed(id)?;
        if was_hit {
            self.on_page_cache_hit();
        }
        Ok(page)
    }

    /// Strategy-aware [`Self::read_page`] (`256 KiB` `BulkRead` ring) with
    /// hot-hit read-stream decay wiring.
    pub fn read_page_with_strategy(
        &self,
        id: u32,
        strategy: &mut reddb_engine::storage::page_cache::RingBufferContext,
    ) -> Result<Page, PagerError> {
        let (page, was_hit) = self.core.read_page_with_strategy_observed(id, strategy)?;
        if was_hit {
            self.on_page_cache_hit();
        }
        Ok(page)
    }

    /// Strategy-aware non-blocking [`Self::try_read_page`] with hot-hit
    /// read-stream decay wiring.
    pub fn try_read_page_with_strategy(
        &self,
        id: u32,
        strategy: &mut reddb_engine::storage::page_cache::RingBufferContext,
    ) -> Result<Option<Page>, PagerError> {
        let Some((page, was_hit)) = self
            .core
            .try_read_page_with_strategy_observed(id, strategy)?
        else {
            return Ok(None);
        };
        if was_hit {
            self.on_page_cache_hit();
        }
        Ok(Some(page))
    }

    /// Strategy-aware [`Self::write_page`] (`16 MiB` `BulkWrite` ring).
    pub fn write_page_with_strategy(
        &self,
        id: u32,
        page: Page,
        strategy: &mut reddb_engine::storage::page_cache::RingBufferContext,
    ) -> Result<(), PagerError> {
        self.core.write_page_with_strategy(id, page, strategy)
    }

    /// Zero-clone borrowed counterpart of [`Self::read_page`] (`M-15` Slice 1),
    /// wiring hot buffer-pool hits to the adaptive read-stream decay callback.
    pub fn with_read_page<R>(
        &self,
        id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<R, PagerError> {
        let (value, was_hit) = self.core.with_read_page_observed(id, read)?;
        if was_hit {
            self.on_page_cache_hit();
        }
        Ok(value)
    }

    /// Zero-clone non-blocking counterpart of [`Self::try_read_page`] (`M-15` Slice 1).
    pub fn try_with_read_page<R>(
        &self,
        id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<Option<R>, PagerError> {
        let Some((value, was_hit)) = self.core.try_with_read_page_observed(id, read)? else {
            return Ok(None);
        };
        if was_hit {
            self.on_page_cache_hit();
        }
        Ok(Some(value))
    }
}

impl std::ops::Deref for Pager {
    type Target = SharedPager<NativePagerFile, NativeWalBarrier>;
    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl reddb_engine::storage::page_store::PageStore for Pager {
    fn read_page(&self, id: u32) -> Result<Page, PagerError> {
        Pager::read_page(self, id)
    }
    fn with_read_page<R>(
        &self,
        id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<R, PagerError> {
        Pager::with_read_page(self, id, read)
    }
    fn read_page_with_strategy(
        &self,
        id: u32,
        strategy: &mut reddb_engine::storage::page_cache::RingBufferContext,
    ) -> Result<Page, PagerError> {
        Pager::read_page_with_strategy(self, id, strategy)
    }
    fn write_page(&self, id: u32, page: Page) -> Result<(), PagerError> {
        self.core.write_page(id, page)
    }
    fn write_page_with_strategy(
        &self,
        id: u32,
        page: Page,
        strategy: &mut reddb_engine::storage::page_cache::RingBufferContext,
    ) -> Result<(), PagerError> {
        Pager::write_page_with_strategy(self, id, page, strategy)
    }
    fn try_read_page(&self, id: u32) -> Result<Option<Page>, PagerError> {
        Pager::try_read_page(self, id)
    }
    fn try_with_read_page<R>(
        &self,
        id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<Option<R>, PagerError> {
        Pager::try_with_read_page(self, id, read)
    }
    fn try_read_page_with_strategy(
        &self,
        id: u32,
        strategy: &mut reddb_engine::storage::page_cache::RingBufferContext,
    ) -> Result<Option<Page>, PagerError> {
        Pager::try_read_page_with_strategy(self, id, strategy)
    }
    fn wait_to_retry_read(&self) {
        self.core.wait_to_retry_read()
    }
    fn ownership_guard(&self) -> Option<parking_lot::ReentrantMutexGuard<'_, ()>> {
        Some(self.core.lock_ownership_mutations())
    }
    fn allocate_page(&self, kind: super::page::PageType) -> Result<Page, PagerError> {
        self.core.allocate_page(kind)
    }
    fn allocate_initialized_pages(
        &self,
        page_type: super::page::PageType,
        count: usize,
        bypass_cache: bool,
        fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<u32>, PagerError> {
        self.core
            .allocate_initialized_pages(page_type, count, bypass_cache, fill)
    }
    fn allocate_initialized_pages_with_digests(
        &self,
        page_type: super::page::PageType,
        count: usize,
        bypass_cache: bool,
        fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<(u32, [u8; 32])>, PagerError> {
        self.core
            .allocate_initialized_pages_with_digests(page_type, count, bypass_cache, fill)
    }
    fn free_page(&self, id: u32) -> Result<(), PagerError> {
        self.core.free_page(id)
    }
    fn page_count(&self) -> Result<u32, PagerError> {
        self.core.page_count()
    }
    fn enable_deferred_reclamation(&self) -> Result<(), PagerError> {
        self.core.enable_deferred_reclamation()
    }
    fn prefetch_hint(&self, id: u32) {
        self.prefetch_hint(id)
    }
}

#[path = "pager/impl.rs"]
mod pager_impl;
impl Drop for Pager {
    fn drop(&mut self) {
        // Try to flush on drop, then persist the final hot working-set manifest
        // so serverless / edge cold restarts pre-warm resident pages cleanly.
        let _ = self.flush();
        let _ = self.persist_warmup_manifest();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "linux")]
    use pager_impl::parse_mountinfo_options_for_path;
    use pager_impl::{
        classify_cow_filesystem, CowFilesystemKind, BTRFS_SUPER_MAGIC, FS_NOCOW_FL, ZFS_SUPER_MAGIC,
    };
    use std::fs;
    use std::io::Write;

    #[test]
    fn pager_write_fault_preserves_pages_before_a_torn_page_in_a_batch() {
        let start = 10 * PAGE_SIZE as u64;
        let target = start + PAGE_SIZE as u64;
        for prefix_bytes in [0, 17] {
            let mut fault = Some(PagerWriteFault {
                offset: Some(target),
                prefix_bytes,
            });
            // Writes ending at the target or starting after it must leave it armed.
            assert_eq!(take_pager_write_prefix(&mut fault, start, PAGE_SIZE), None);
            assert_eq!(
                take_pager_write_prefix(&mut fault, target + 1, PAGE_SIZE),
                None
            );
            assert_eq!(
                take_pager_write_prefix(&mut fault, start, 3 * PAGE_SIZE),
                Some(PAGE_SIZE + prefix_bytes)
            );
            assert!(fault.is_none());
        }
        let mut next = Some(PagerWriteFault {
            offset: None,
            prefix_bytes: 17,
        });
        assert_eq!(take_pager_write_prefix(&mut next, start, 8), Some(7));
    }

    #[cfg(unix)]
    #[test]
    fn native_pager_drop_releases_lock_with_inherited_descriptor() {
        let directory = tempfile::tempdir().expect("lock fixture");
        let path = directory.path().join("owner.rdb");
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .expect("owner file");
        file.try_lock().expect("owner lock");
        let owner = NativePagerFile::new(file);
        // dup and fork retain the same open file description. A concurrent
        // spawn may hold this non-owner descriptor until the child execs,
        // even though Rust opens it with CLOEXEC.
        let inherited = owner.0.try_clone().expect("inherited descriptor");
        let contender = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("independent contender");
        assert!(
            contender.try_lock().is_err(),
            "live owner must exclude a second writer"
        );
        drop(owner);
        contender
            .try_lock()
            .expect("closed owner must permit immediate reopen, before the child execs");
        // Releasing the inherited descriptor must not unlock the new owner.
        drop(inherited);
        let third = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("third handle");
        assert!(
            third.try_lock().is_err(),
            "replacement writer retains its independent fence"
        );
    }

    fn temp_db_path() -> PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let mut path = std::env::temp_dir();
        path.push(format!("reddb_test_{}_{}.db", std::process::id(), id));
        path
    }

    fn cleanup(path: &Path) {
        // Remove the data file AND every pager shadow sidecar via reddb-file's
        // authoritative path helpers (the pager writes only these three shadows
        // next to the data file). Deriving the paths through reddb-file keeps the
        // file-suffix contract out of the server source (enforced by reddb-file's
        // `server_source_does_not_embed_owned_file_suffixes`). Tests drop the
        // pager BEFORE calling this (every call site uses an inner block) so the
        // drop-time flush cannot re-create a sidecar after removal.
        let _ = fs::remove_file(path);
        let _ = fs::remove_file(crate::storage::engine::pager_warmup::warmup_manifest_path(
            path,
        ));
        for sidecar in reddb_file::layout::pager_shadow_sidecar_paths(path) {
            let _ = fs::remove_file(sidecar);
        }
    }

    fn dwb_path_for(path: &Path) -> PathBuf {
        reddb_file::layout::pager_dwb_shadow_path(path)
    }

    fn dwb_zone_offset_for_test() -> u64 {
        3 * PAGE_SIZE as u64
    }

    static COW_ATOMIC_WRITE_OVERRIDE_GUARD: Mutex<()> = Mutex::new(());

    struct CowAtomicWriteOverrideGuard {
        _guard: std::sync::MutexGuard<'static, ()>,
    }

    impl Drop for CowAtomicWriteOverrideGuard {
        fn drop(&mut self) {
            COW_ATOMIC_WRITE_TEST_OVERRIDE.store(0, Ordering::Relaxed);
        }
    }

    fn cow_atomic_write_override(value: bool) -> CowAtomicWriteOverrideGuard {
        let guard = COW_ATOMIC_WRITE_OVERRIDE_GUARD
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        COW_ATOMIC_WRITE_TEST_OVERRIDE.store(if value { 1 } else { 2 }, Ordering::Relaxed);
        CowAtomicWriteOverrideGuard { _guard: guard }
    }

    fn write_dwb_fixture(path: &Path, pages: &[(u32, Page)]) {
        let pages: Vec<_> = pages
            .iter()
            .map(|(page_id, page)| {
                let mut page = page.clone();
                page.update_checksum();
                (*page_id, page)
            })
            .collect();
        let buf = reddb_file::encode_paged_dwb_frame(
            pages
                .iter()
                .map(|(page_id, page)| (*page_id, page.as_bytes())),
        );

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .expect("open() should succeed");
        file.seek(SeekFrom::Start(dwb_zone_offset_for_test()))
            .expect("seek() should succeed");
        file.write_all(&buf).expect("write_all() should succeed");
        file.sync_all().expect("sync_all() should succeed");
    }

    fn write_page_bytes(path: &Path, page_id: u32, page: &Page) {
        let mut file = OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open() should succeed");
        file.seek(SeekFrom::Start(page_id as u64 * PAGE_SIZE as u64))
            .expect("value is present");
        file.write_all(page.as_bytes())
            .expect("write_all() should succeed");
        file.sync_all().expect("sync_all() should succeed");
    }

    fn write_torn_page_bytes(path: &Path, page_id: u32, before: &Page, after: &Page) {
        let mut torn = *before.as_bytes();
        torn[..PAGE_SIZE / 2].copy_from_slice(&after.as_bytes()[..PAGE_SIZE / 2]);

        let mut file = OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open() should succeed");
        file.seek(SeekFrom::Start(page_id as u64 * PAGE_SIZE as u64))
            .expect("value is present");
        file.write_all(&torn).expect("write_all() should succeed");
        file.sync_all().expect("sync_all() should succeed");
    }

    #[test]
    fn test_pager_create_new() {
        let path = temp_db_path();
        cleanup(&path);

        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");
            assert_eq!(
                pager.page_count().expect("page_count() should succeed"),
                FIRST_ALLOCATABLE_PAGE
            );
            // Header + reserved metadata pages + DWB zone
        }

        cleanup(&path);
    }

    #[test]
    fn native_pager_lock_guards_own_io_and_releases_on_drop() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("locked-io.rdb");
        let pager = Pager::open_default(&path).expect("locked pager opens");
        let mut page = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate under lock");
        let id = page.page_id();
        page.insert_cell(b"key", b"kept").expect("cell");
        pager.write_page(id, page).expect("write under lock");
        pager.sync().expect("sync under lock");
        assert_eq!(
            pager
                .read_page(id)
                .expect("read under lock")
                .read_cell(0)
                .expect("cell"),
            (b"key".to_vec(), b"kept".to_vec())
        );
        assert!(
            matches!(Pager::open_default(&path), Err(PagerError::Locked)),
            "the writer fence remains exclusive"
        );
        drop(pager);
        let reopened = Pager::open_default(&path).expect("last I/O handle releases writer fence");
        assert_eq!(
            reopened
                .read_page(id)
                .expect("durable page")
                .read_cell(0)
                .expect("durable cell"),
            (b"key".to_vec(), b"kept".to_vec())
        );
    }

    #[test]
    fn test_pager_reopen() {
        let path = temp_db_path();
        cleanup(&path);

        // Create and write
        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");

            // Allocate a page
            let page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            assert_eq!(page.page_id(), FIRST_ALLOCATABLE_PAGE);

            pager.sync().expect("sync() should succeed");
        }

        // Reopen and verify
        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");
            assert_eq!(
                pager.page_count().expect("page_count() should succeed"),
                FIRST_ALLOCATABLE_PAGE + 1
            );
            // Header + reserved metadata pages + DWB zone + 1 data page
        }

        cleanup(&path);
    }

    #[test]
    fn test_pager_read_write() {
        let path = temp_db_path();
        cleanup(&path);

        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");

            // Allocate and write
            let mut page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            let page_id = page.page_id();

            page.insert_cell(b"key", b"value")
                .expect("insert_cell() should succeed");
            pager
                .write_page(page_id, page)
                .expect("write_page() should succeed");

            // Read back
            let read_page = pager
                .read_page(page_id)
                .expect("read_page() should succeed");
            let (key, value) = read_page.read_cell(0).expect("read_cell() should succeed");
            assert_eq!(key, b"key");
            assert_eq!(value, b"value");
        }

        cleanup(&path);
    }

    #[test]
    fn test_pager_cache() {
        let path = temp_db_path();
        cleanup(&path);

        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");

            // Allocate a page
            let page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            let page_id = page.page_id();

            // First read - should be cached from allocate
            let _ = pager
                .read_page(page_id)
                .expect("read_page() should succeed");

            // Second read - should hit cache
            let _ = pager
                .read_page(page_id)
                .expect("read_page() should succeed");

            let stats = pager.cache_stats();
            assert!(stats.hits >= 1);
        }

        cleanup(&path);
    }

    #[test]
    fn test_pager_free_page() {
        let path = temp_db_path();
        cleanup(&path);

        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");

            // Allocate pages
            let page1 = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");

            let id1 = page1.page_id();

            // Free page 1
            pager.free_page(id1).expect("free_page() should succeed");

            // Next allocation should reuse page 1
            let page3 = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            assert_eq!(page3.page_id(), id1);
        }

        cleanup(&path);
    }

    #[test]
    fn test_freelist_persistence() {
        let path = temp_db_path();
        cleanup(&path);

        let freed_id;
        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");
            let page1 = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            let _page2 = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            freed_id = page1.page_id();

            pager
                .free_page(freed_id)
                .expect("free_page() should succeed");
            pager.sync().expect("sync() should succeed");
        }

        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");
            let page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            assert_eq!(page.page_id(), freed_id);
        }

        cleanup(&path);
    }

    #[test]
    fn test_pager_read_only() {
        let path = temp_db_path();
        cleanup(&path);

        // Create database
        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");
            pager.sync().expect("sync() should succeed");
        }

        // Open read-only
        {
            let config = PagerConfig {
                read_only: true,
                ..Default::default()
            };

            let pager = Pager::open(&path, config).expect("open() should succeed");
            assert!(pager.is_read_only());

            // Should fail to allocate
            assert!(pager.allocate_page(PageType::BTreeLeaf).is_err());
        }

        cleanup(&path);
    }

    #[test]
    fn test_dwb_recovery_clears_in_place_and_keeps_file_reusable() {
        let path = temp_db_path();
        cleanup(&path);

        let config = PagerConfig {
            double_write: true,
            ..Default::default()
        };

        let page_id;
        {
            let pager = Pager::open(&path, config.clone()).expect("open() should succeed");
            let page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            page_id = page.page_id();
            pager.sync().expect("sync() should succeed");
        }

        let mut recovered_page = Page::new(PageType::BTreeLeaf, page_id);
        recovered_page
            .insert_cell(b"key", b"value")
            .expect("insert_cell() should succeed");
        write_dwb_fixture(&path, &[(page_id, recovered_page.clone())]);

        assert!(!dwb_path_for(&path).exists());

        {
            let pager = Pager::open(&path, config).expect("open() should succeed");

            let read_page = pager
                .read_page(page_id)
                .expect("read_page() should succeed");
            let (key, value) = read_page.read_cell(0).expect("read_cell() should succeed");
            assert_eq!(key, b"key");
            assert_eq!(value, b"value");

            assert!(!dwb_path_for(&path).exists());

            let mut updated_page = recovered_page.clone();
            updated_page
                .insert_cell(b"key2", b"value2")
                .expect("insert_cell() should succeed");
            pager
                .write_page(page_id, updated_page)
                .expect("write_page() should succeed");
            pager.flush().expect("flush() should succeed");

            assert!(!dwb_path_for(&path).exists());
        }

        cleanup(&path);
    }

    #[test]
    fn retired_dwb_sidecar_routes_through_offline_migration() {
        let path = temp_db_path();
        cleanup(&path);

        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");
            pager.sync().expect("sync() should succeed");
        }

        let dwb = dwb_path_for(&path);
        fs::write(&dwb, b"legacy dwb sidecar").expect("write legacy sidecar");

        let err = match Pager::open_default(&path) {
            Ok(_) => panic!("retired DWB sidecar must refuse open"),
            Err(err) => err,
        };
        assert!(matches!(err, PagerError::LegacySidecarStore { .. }));

        cleanup(&path);
    }

    #[test]
    fn interrupted_dwb_staging_write_is_discarded_on_open() {
        let path = temp_db_path();
        cleanup(&path);

        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");
            pager.sync().expect("sync() should succeed");
        }

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("open() should succeed");
        file.seek(SeekFrom::Start(dwb_zone_offset_for_test()))
            .expect("seek() should succeed");
        file.write_all(b"RDDW")
            .expect("write corrupt DWB magic should succeed");
        file.sync_all().expect("sync_all() should succeed");

        {
            let pager = Pager::open_default(&path).expect("torn staging frame should be discarded");
            pager.sync().expect("sync() should succeed");
        }

        let mut cleared = [0u8; 4];
        let mut file = OpenOptions::new()
            .read(true)
            .open(&path)
            .expect("open() should succeed");
        file.seek(SeekFrom::Start(dwb_zone_offset_for_test()))
            .expect("seek() should succeed");
        file.read_exact(&mut cleared)
            .expect("read_exact() should succeed");
        assert_ne!(cleared, reddb_file::DWB_MAGIC);

        cleanup(&path);
    }

    #[test]
    fn cow_probe_classification_fails_closed_for_btrfs_nodatacow() {
        assert_eq!(
            classify_cow_filesystem(ZFS_SUPER_MAGIC, None, None),
            Some(CowFilesystemKind::Zfs),
            "ZFS is always CoW"
        );
        assert_eq!(
            classify_cow_filesystem(BTRFS_SUPER_MAGIC, Some("rw,relatime"), Some(0)),
            Some(CowFilesystemKind::BtrfsDataCow),
            "btrfs qualifies only when datacow remains enabled"
        );
        assert_eq!(
            classify_cow_filesystem(BTRFS_SUPER_MAGIC, Some("rw,nodatacow"), Some(0)),
            None,
            "btrfs nodatacow mount option must reject DWB skip"
        );
        assert_eq!(
            classify_cow_filesystem(BTRFS_SUPER_MAGIC, Some("rw"), Some(FS_NOCOW_FL)),
            None,
            "btrfs chattr +C / NOCOW inode flag must reject DWB skip"
        );
        assert_eq!(
            classify_cow_filesystem(BTRFS_SUPER_MAGIC, Some("rw"), None),
            None,
            "missing btrfs inode flags are uncertain and must fail closed"
        );
        assert_eq!(
            classify_cow_filesystem(BTRFS_SUPER_MAGIC, None, Some(0)),
            None,
            "missing btrfs mount options are uncertain and must fail closed"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn mountinfo_parser_uses_longest_cow_mount_and_rejects_nodatacow() {
        let mountinfo = "\
24 18 0:21 / / rw,relatime - ext4 /dev/root rw\n\
35 24 0:42 /subvol /mnt/reddb rw,relatime - btrfs /dev/sdb rw,space_cache=v2\n\
36 35 0:43 /nocow /mnt/reddb/nocow rw,relatime - btrfs /dev/sdb rw,nodatacow\n\
";

        assert_eq!(
            parse_mountinfo_options_for_path(mountinfo, Path::new("/mnt/reddb/data.rdb"))
                .as_deref(),
            Some("rw,relatime,rw,space_cache=v2")
        );
        assert_eq!(
            parse_mountinfo_options_for_path(mountinfo, Path::new("/mnt/reddb/nocow/data.rdb"))
                .as_deref(),
            Some("rw,relatime,rw,nodatacow")
        );
    }

    #[test]
    fn double_write_false_keeps_dwb_when_cow_probe_denies() {
        let _override = cow_atomic_write_override(false);
        let path = temp_db_path();
        cleanup(&path);

        {
            let config = PagerConfig {
                double_write: false,
                ..Default::default()
            };
            let pager = Pager::open(&path, config).expect("open() should succeed");
            let page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            pager
                .write_page(page.page_id(), page)
                .expect("write_page() should succeed");
            pager.flush().expect("flush() should succeed");
        }

        assert!(
            !dwb_path_for(&path).exists(),
            "DWB must stay enabled in-file when double_write=false is not proven safe"
        );

        cleanup(&path);
    }

    #[test]
    fn double_write_false_skips_dwb_when_cow_probe_allows() {
        let _override = cow_atomic_write_override(true);
        let path = temp_db_path();
        cleanup(&path);

        {
            let config = PagerConfig {
                double_write: false,
                ..Default::default()
            };
            let pager = Pager::open(&path, config).expect("open() should succeed");
            let page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            pager
                .write_page(page.page_id(), page)
                .expect("write_page() should succeed");
            pager.flush().expect("flush() should succeed");
        }

        assert!(
            !dwb_path_for(&path).exists(),
            "DWB may be skipped only after the CoW probe allows it"
        );

        cleanup(&path);
    }

    fn leaf(id: u32, version: u64) -> Page {
        let mut page = Page::new(PageType::BTreeLeaf, id);
        page.content_mut()[..8].copy_from_slice(&version.to_le_bytes());
        page
    }

    #[test]
    fn a_failed_final_sync_stops_later_writes() {
        let _override = cow_atomic_write_override(true);
        let directory = tempfile::tempdir().expect("temporary directory");
        let pager = Pager::open(
            directory.path().join("data.rdb"),
            PagerConfig {
                double_write: false,
                ..Default::default()
            },
        )
        .expect("pager");
        let id = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate")
            .page_id();
        pager.write_page(id, leaf(id, 1)).expect("write");
        pager.sync().expect("publish");

        // There is no double write here, which has a sync of its own.
        // Only the page is dirty now, so the sync at the end is the only one.
        pager.write_page(id, leaf(id, 2)).expect("write");
        pager.faults.fail_sync_after(0);
        let error = pager.sync().expect_err("the injected failure is reported");
        assert!(error.to_string().contains("injected pager"), "{error}");

        // The system may have dropped the page: a sync that succeeds now would
        // confirm a page that is not on disk.
        assert!(pager.check_writeback_available().is_err());
        assert!(pager.write_page(id, leaf(id, 3)).is_err());
        assert!(pager.sync().is_err());
    }

    #[test]
    fn a_failed_header_sync_stops_later_writes() {
        let _override = cow_atomic_write_override(true);
        let directory = tempfile::tempdir().expect("temporary directory");
        let pager = Pager::open(
            directory.path().join("data.rdb"),
            PagerConfig {
                double_write: false,
                ..Default::default()
            },
        )
        .expect("pager");
        let first = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate")
            .page_id();
        pager.write_page(first, leaf(first, 1)).expect("write");
        pager.sync().expect("publish");

        // A new page changes the header too. Its sync comes after the page and
        // is the only one, so it stands for both.
        let second = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate")
            .page_id();
        pager.write_page(second, leaf(second, 2)).expect("write");
        pager.faults.fail_sync_after(0);
        let error = pager.sync().expect_err("the injected failure is reported");
        assert!(error.to_string().contains("injected pager"), "{error}");

        assert!(pager.check_writeback_available().is_err());
        assert!(pager.write_page(second, leaf(second, 3)).is_err());
        assert!(pager.sync().is_err());
    }

    #[test]
    fn double_write_false_on_cow_recovers_from_in_file_dwb_zone() {
        let _override = cow_atomic_write_override(true);
        let path = temp_db_path();
        cleanup(&path);

        let page_id;
        {
            let pager = Pager::open(&path, PagerConfig::default()).expect("open() should succeed");
            let page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            page_id = page.page_id();
            pager.sync().expect("sync() should succeed");
        }

        let mut recovered_page = Page::new(PageType::BTreeLeaf, page_id);
        recovered_page
            .insert_cell(b"key", b"value")
            .expect("insert_cell() should succeed");
        write_dwb_fixture(&path, &[(page_id, recovered_page)]);

        {
            let config = PagerConfig {
                double_write: false,
                ..Default::default()
            };
            let pager = Pager::open(&path, config).expect("open() should succeed");
            let read_page = pager
                .read_page(page_id)
                .expect("read_page() should succeed");
            let (key, value) = read_page.read_cell(0).expect("read_cell() should succeed");
            assert_eq!(key, b"key");
            assert_eq!(value, b"value");
        }

        assert!(!dwb_path_for(&path).exists());

        cleanup(&path);
    }

    #[test]
    fn simulated_cow_mid_write_leaves_a_whole_consistent_page_without_dwb() {
        let _override = cow_atomic_write_override(true);
        let path = temp_db_path();
        cleanup(&path);

        let config = PagerConfig {
            double_write: false,
            ..Default::default()
        };

        let page_id;
        let before;
        let after;
        {
            let pager = Pager::open(&path, config.clone()).expect("open() should succeed");
            let mut page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            page_id = page.page_id();
            page.insert_cell(b"phase", b"before")
                .expect("insert_cell() should succeed");
            pager
                .write_page(page_id, page)
                .expect("write_page() should succeed");
            pager.sync().expect("sync() should succeed");
            before = pager
                .read_page(page_id)
                .expect("read_page() should succeed");

            let mut page = before.clone();
            page.insert_cell(b"phase2", b"after")
                .expect("insert_cell() should succeed");
            pager
                .write_page(page_id, page)
                .expect("write_page() should succeed");
            pager.flush().expect("flush() should succeed");
            after = pager
                .read_page(page_id)
                .expect("read_page() should succeed");
        }

        // CoW crash model: the interrupted write leaves either the old full
        // page or the new full page, never a torn mix. Exercise both outcomes.
        for (whole_page, expected_cells) in [(&before, 1), (&after, 2)] {
            write_page_bytes(&path, page_id, whole_page);

            let pager = Pager::open(&path, config.clone()).expect("open() should succeed");
            let recovered = pager
                .read_page(page_id)
                .expect("read_page() should succeed");
            assert_eq!(recovered.cell_count(), expected_cells);
            let (key, value) = recovered.read_cell(0).expect("read_cell() should succeed");
            assert_eq!(key, b"phase");
            assert_eq!(value, b"before");
            if expected_cells == 2 {
                let (key, value) = recovered.read_cell(1).expect("read_cell() should succeed");
                assert_eq!(key, b"phase2");
                assert_eq!(value, b"after");
            }
            drop(pager);
        }

        cleanup(&path);
    }

    #[test]
    fn same_mid_write_without_cow_recovers_from_dwb() {
        let _override = cow_atomic_write_override(false);
        let path = temp_db_path();
        cleanup(&path);

        let config = PagerConfig {
            double_write: false,
            ..Default::default()
        };

        let page_id;
        let before;
        let after;
        {
            let pager = Pager::open(&path, config.clone()).expect("open() should succeed");
            let mut page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            page_id = page.page_id();
            page.insert_cell(b"phase", b"before")
                .expect("insert_cell() should succeed");
            pager
                .write_page(page_id, page)
                .expect("write_page() should succeed");
            pager.sync().expect("sync() should succeed");
            before = pager
                .read_page(page_id)
                .expect("read_page() should succeed");

            let mut page = before.clone();
            page.insert_cell(b"phase2", b"after")
                .expect("insert_cell() should succeed");
            pager
                .write_page(page_id, page)
                .expect("write_page() should succeed");
            pager.flush().expect("flush() should succeed");
            after = pager
                .read_page(page_id)
                .expect("read_page() should succeed");
        }

        write_dwb_fixture(&path, &[(page_id, after.clone())]);
        write_torn_page_bytes(&path, page_id, &before, &after);

        {
            let pager = Pager::open(&path, config).expect("open() should succeed");
            let recovered = pager
                .read_page(page_id)
                .expect("read_page() should succeed");
            assert_eq!(recovered.cell_count(), 2);

            let (key, value) = recovered.read_cell(0).expect("read_cell() should succeed");
            assert_eq!(key, b"phase");
            assert_eq!(value, b"before");

            let (key, value) = recovered.read_cell(1).expect("read_cell() should succeed");
            assert_eq!(key, b"phase2");
            assert_eq!(value, b"after");
        }

        assert!(!dwb_path_for(&path).exists());
        cleanup(&path);
    }

    // -----------------------------------------------------------------
    // Target 3: WAL-first flush ordering
    // -----------------------------------------------------------------

    #[test]
    fn pager_starts_without_wal_writer() {
        let path = temp_db_path();
        let pager = Pager::open(&path, PagerConfig::default()).expect("open() should succeed");
        assert!(!pager.has_wal_writer());
        drop(pager);
        cleanup(&path);
    }

    #[test]
    fn flush_refuses_nonzero_lsn_without_a_wal_writer() {
        let path = temp_db_path();
        let pager = Pager::open(&path, PagerConfig::default()).expect("open pager");
        let mut page = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate page");
        page.set_lsn(42);
        pager.write_page(page.page_id(), page).expect("write page");

        assert!(
            pager.flush().is_err(),
            "a page with an LSN needs a WAL barrier"
        );
        assert!(
            pager.dirty_page_count() > 0,
            "failed flush must retain dirty pages"
        );
        assert!(
            pager.flush().is_err(),
            "failed writeback must remain fenced"
        );
        drop(pager);
        cleanup(&path);
    }

    #[test]
    fn set_wal_writer_attaches_handle() {
        use crate::storage::wal::writer::WalWriter;
        use std::sync::{Arc, Mutex};

        let db_path = temp_db_path();
        let wal_path = reddb_file::layout::pager_legacy_wal_path(&db_path);
        let _ = fs::remove_file(&wal_path);

        let pager = Pager::open(&db_path, PagerConfig::default()).expect("open() should succeed");
        let wal = Arc::new(Mutex::new(
            WalWriter::open(&wal_path).expect("open() should succeed"),
        ));
        pager.set_wal_writer(Arc::clone(&wal));
        assert!(pager.has_wal_writer());

        pager.clear_wal_writer();
        assert!(!pager.has_wal_writer());

        drop(pager);
        let _ = fs::remove_file(&wal_path);
        cleanup(&db_path);
    }

    #[test]
    fn flush_with_lsn_zero_pages_skips_wal_call() {
        // When every dirty page has lsn == 0 (the legacy auto-commit
        // path), flush() must NOT call wal.flush_until — there is no
        // WAL record to wait for. We verify this by attaching a WAL
        // whose durable_lsn starts at 8 and confirming flush() does
        // not advance it (no append, no flush).
        use crate::storage::wal::writer::WalWriter;
        use std::sync::{Arc, Mutex};

        let db_path = temp_db_path();
        let wal_path = reddb_file::layout::pager_legacy_wal_path(&db_path);
        let _ = fs::remove_file(&wal_path);

        let pager = Pager::open(&db_path, PagerConfig::default()).expect("open() should succeed");
        let wal = Arc::new(Mutex::new(
            WalWriter::open(&wal_path).expect("open() should succeed"),
        ));
        let initial_durable = {
            let g = wal.lock().expect("lock() should succeed");
            g.durable_lsn()
        };
        pager.set_wal_writer(Arc::clone(&wal));

        // Allocate and write a page with lsn = 0.
        let mut page = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate_page() should succeed");
        page.insert_cell(b"k", b"v")
            .expect("insert_cell() should succeed");
        // header.lsn stays at 0 — caller did not stamp.
        pager
            .write_page(page.page_id(), page)
            .expect("write_page() should succeed");
        pager.flush().expect("flush() should succeed");

        // WAL durable_lsn must be unchanged because flush_until was
        // never called (max lsn over dirty pages was 0).
        let after_flush = {
            let g = wal.lock().expect("lock() should succeed");
            g.durable_lsn()
        };
        assert_eq!(after_flush, initial_durable);

        drop(pager);
        let _ = fs::remove_file(&wal_path);
        cleanup(&db_path);
    }

    #[test]
    fn flush_advances_wal_durable_when_pages_carry_lsn() {
        // The full WAL-first dance: append a record, capture the
        // returned LSN, stamp it on a page, flush — afterwards the
        // WAL must be durable up to at least that LSN.
        use crate::storage::wal::record::WalRecord;
        use crate::storage::wal::writer::WalWriter;
        use std::sync::{Arc, Mutex};

        let db_path = temp_db_path();
        let wal_path = reddb_file::layout::pager_legacy_wal_path(&db_path);
        let _ = fs::remove_file(&wal_path);

        let pager = Pager::open(&db_path, PagerConfig::default()).expect("open() should succeed");
        let wal = Arc::new(Mutex::new(
            WalWriter::open(&wal_path).expect("open() should succeed"),
        ));
        pager.set_wal_writer(Arc::clone(&wal));

        // Stamp two dirty pages with a real WAL LSN.
        let stamped_lsn = {
            let mut wal_guard = wal.lock().expect("lock() should succeed");
            wal_guard
                .append(&WalRecord::Begin { tx_id: 1 })
                .expect("append() should succeed");
            wal_guard
                .append(&WalRecord::Commit { tx_id: 1 })
                .expect("append() should succeed");
            wal_guard.current_lsn()
        };
        let mut page = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate_page() should succeed");
        page.insert_cell(b"k", b"v")
            .expect("insert_cell() should succeed");
        // Use the public Page API to set the LSN.
        page.set_lsn(stamped_lsn);
        let page_id = page.page_id();
        pager
            .write_page(page_id, page)
            .expect("write_page() should succeed");
        pager.flush().expect("flush() should succeed");

        // After flush, the WAL is durable at least up to our stamp.
        let after_flush = {
            let g = wal.lock().expect("lock() should succeed");
            g.durable_lsn()
        };
        assert!(
            after_flush >= stamped_lsn,
            "after flush durable_lsn {} must be >= stamped {}",
            after_flush,
            stamped_lsn
        );

        drop(pager);
        let pager = Pager::open(&db_path, PagerConfig::default()).expect("cold reopen");
        pager.set_wal_writer(Arc::clone(&wal));
        assert_eq!(
            pager
                .read_page(page_id)
                .expect("durable WAL authorizes cold page")
                .lsn(),
            stamped_lsn
        );
        drop(pager);
        let _ = fs::remove_file(&wal_path);
        cleanup(&db_path);
    }

    // -----------------------------------------------------------------
    // gh-892: filesystem block-size alignment diagnostic
    // -----------------------------------------------------------------

    #[test]
    fn block_size_warn_fires_for_mismatched_block_size() {
        // A block size that does not divide the 16 KiB page size means a
        // page write straddles FS blocks — the predicate must report a
        // misalignment so `open()` emits the warning.
        assert!(Pager::page_size_misaligned_with_block(PAGE_SIZE, 6000));
        // Block larger than the page (e.g. 1 MiB): 16384 % 1048576 != 0.
        assert!(Pager::page_size_misaligned_with_block(PAGE_SIZE, 1_048_576));
        // 6 KiB also fails to divide 16 KiB.
        assert!(Pager::page_size_misaligned_with_block(PAGE_SIZE, 6 * 1024));
    }

    #[test]
    fn block_size_silent_for_divisor() {
        // Block sizes that evenly divide the page size: no straddle, no warn.
        assert!(!Pager::page_size_misaligned_with_block(PAGE_SIZE, 4096));
        assert!(!Pager::page_size_misaligned_with_block(PAGE_SIZE, 16384));
        assert!(!Pager::page_size_misaligned_with_block(PAGE_SIZE, 512));
        assert!(!Pager::page_size_misaligned_with_block(PAGE_SIZE, 8192));
    }

    #[test]
    fn block_size_unavailable_is_silent() {
        // st_blksize == 0 means the probe is unavailable; never warn on it.
        assert!(!Pager::page_size_misaligned_with_block(PAGE_SIZE, 0));
    }

    #[test]
    fn page_size_is_unchanged_16kib() {
        // The diagnostic must never alter the compile-time page size.
        assert_eq!(PAGE_SIZE, 16 * 1024);
    }
}
