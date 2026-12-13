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
use reddb_engine::storage::pager_io::{DWB_ZONE_START_PAGE, FIRST_ALLOCATABLE_PAGE};
use std::fs::{File, OpenOptions};
#[cfg(test)]
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
#[cfg(any(target_os = "linux", test))]
use std::path::PathBuf;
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
fn pager_write_fault() -> &'static Mutex<Option<PagerWriteFault>> {
    static FAULT: std::sync::OnceLock<Mutex<Option<PagerWriteFault>>> = std::sync::OnceLock::new();
    FAULT.get_or_init(|| Mutex::new(None))
}

#[cfg(test)]
pub(crate) fn test_fail_next_pager_write(offset: Option<u64>, prefix_bytes: usize) {
    let mut fault = pager_write_fault()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    assert!(fault.is_none(), "pager write fault is already armed");
    *fault = Some(PagerWriteFault {
        offset,
        prefix_bytes,
    });
}

#[cfg(test)]
fn pager_sync_fault() -> &'static Mutex<Option<usize>> {
    static FAULT: std::sync::OnceLock<Mutex<Option<usize>>> = std::sync::OnceLock::new();
    FAULT.get_or_init(|| Mutex::new(None))
}

#[cfg(test)]
pub(crate) fn test_fail_pager_sync_after(successful_syncs: usize) {
    let mut fault = pager_sync_fault()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    assert!(fault.is_none(), "pager sync fault is already armed");
    *fault = Some(successful_syncs);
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
}

#[doc(hidden)]
pub struct NativePagerFile(File);

#[cfg(test)]
thread_local! {
    static PAGER_READ_BYTES: std::cell::Cell<Option<u64>> = const {
        std::cell::Cell::new(None)
    };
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
            let fault = {
                let mut fault = pager_write_fault()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if fault.is_some_and(|fault| fault.offset.is_none_or(|target| target == offset)) {
                    fault.take()
                } else {
                    None
                }
            };
            if let Some(fault) = fault {
                let prefix_bytes = fault.prefix_bytes.min(bytes.len().saturating_sub(1));
                std::io::Write::write_all(&mut self.0, &bytes[..prefix_bytes])?;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::StorageFull,
                    "injected pager disk full",
                ));
            }
        }
        std::io::Write::write_all(&mut self.0, bytes)
    }
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let count = std::io::Read::read(&mut self.0, bytes)?;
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
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        std::io::Seek::seek(&mut self.0, pos)
    }
    fn sync_all(&self) -> std::io::Result<()> {
        #[cfg(test)]
        {
            let mut fault = pager_sync_fault()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(remaining) = fault.as_mut() {
                if *remaining == 0 {
                    *fault = None;
                    return Err(std::io::Error::other("injected pager fsync failure"));
                }
                *remaining -= 1;
            }
        }
        self.0.sync_all()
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

impl std::ops::Deref for Pager {
    type Target = SharedPager<NativePagerFile, NativeWalBarrier>;
    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl reddb_engine::storage::page_store::PageStore for Pager {
    fn read_page(&self, id: u32) -> Result<Page, PagerError> {
        self.core.read_page(id)
    }
    fn write_page(&self, id: u32, page: Page) -> Result<(), PagerError> {
        self.core.write_page(id, page)
    }
    fn try_read_page(&self, id: u32) -> Result<Option<Page>, PagerError> {
        self.core.try_read_page(id)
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
        // Try to flush on drop
        let _ = self.flush();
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

    struct TempDb(PathBuf);
    impl TempDb {
        fn new() -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path =
                std::env::temp_dir().join(format!("reddb_test_{}_{id}.db", std::process::id()));
            cleanup(&path);
            Self(path)
        }
    }
    impl Drop for TempDb {
        fn drop(&mut self) {
            cleanup(&self.0);
        }
    }

    fn cleanup(path: &Path) {
        let _ = fs::remove_file(path);
        for sidecar in reddb_file::layout::pager_shadow_sidecar_paths(path) {
            let _ = fs::remove_file(sidecar);
        }
        let _ = fs::remove_file(reddb_file::layout::pager_legacy_wal_path(path));
    }

    fn dwb_path_for(path: &Path) -> PathBuf {
        reddb_file::layout::pager_dwb_shadow_path(path)
    }

    fn dwb_zone_offset_for_test() -> u64 {
        u64::from(DWB_ZONE_START_PAGE) * PAGE_SIZE as u64
    }

    static COW_ATOMIC_WRITE_OVERRIDE_GUARD: Mutex<()> = Mutex::new(());

    struct CowAtomicWriteOverrideGuard(std::sync::MutexGuard<'static, ()>);
    impl Drop for CowAtomicWriteOverrideGuard {
        fn drop(&mut self) {
            COW_ATOMIC_WRITE_TEST_OVERRIDE.store(0, Ordering::Relaxed);
        }
    }

    fn cow_atomic_write_override(value: bool) -> CowAtomicWriteOverrideGuard {
        let guard = COW_ATOMIC_WRITE_OVERRIDE_GUARD
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        COW_ATOMIC_WRITE_TEST_OVERRIDE.store(if value { 1 } else { 2 }, Ordering::Relaxed);
        CowAtomicWriteOverrideGuard(guard)
    }

    fn write_at(path: &Path, offset: u64, bytes: &[u8]) {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
    }

    fn write_dwb_fixture(path: &Path, pages: &[(u32, Page)]) {
        let pages: Vec<_> = pages
            .iter()
            .map(|(id, p)| {
                let mut p = p.clone();
                p.update_checksum();
                (*id, p)
            })
            .collect();
        let buf =
            reddb_file::encode_paged_dwb_frame(pages.iter().map(|(id, p)| (*id, p.as_bytes())));
        write_at(path, dwb_zone_offset_for_test(), &buf);
    }

    fn write_torn_page_bytes(path: &Path, page_id: u32, before: &Page, after: &Page) {
        let mut torn = *before.as_bytes();
        torn[..PAGE_SIZE / 2].copy_from_slice(&after.as_bytes()[..PAGE_SIZE / 2]);
        write_at(path, page_id as u64 * PAGE_SIZE as u64, &torn);
    }

    fn seed_two_phase_page(path: &Path, config: &PagerConfig) -> (u32, Page, Page) {
        let pager = Pager::open(path, config.clone()).unwrap();
        let mut page = pager.allocate_page(PageType::BTreeLeaf).unwrap();
        let page_id = page.page_id();
        page.insert_cell(b"phase", b"before").unwrap();
        pager.write_page(page_id, page).unwrap();
        pager.sync().unwrap();
        let before = pager.read_page(page_id).unwrap();
        let mut next = before.clone();
        next.insert_cell(b"phase2", b"after").unwrap();
        pager.write_page(page_id, next).unwrap();
        pager.flush().unwrap();
        let after = pager.read_page(page_id).unwrap();
        (page_id, before, after)
    }

    #[cfg(unix)]
    #[test]
    fn native_pager_drop_releases_lock_with_inherited_descriptor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("owner.rdb");
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        file.try_lock().unwrap();
        let owner = NativePagerFile(file);
        let inherited = owner.0.try_clone().unwrap();
        let contender = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        assert!(contender.try_lock().is_err());
        drop(owner);
        contender.try_lock().unwrap();
        drop(inherited);
        let third = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        assert!(third.try_lock().is_err());
    }

    #[test]
    fn pager_lifecycle_locking_cache_freelist_and_read_only() {
        let p = TempDb::new();
        assert_eq!(
            Pager::open_default(&p.0).unwrap().page_count().unwrap(),
            FIRST_ALLOCATABLE_PAGE
        );

        let dir = tempfile::tempdir().unwrap();
        let locked_path = dir.path().join("locked-io.rdb");
        let locked = Pager::open_default(&locked_path).unwrap();
        let mut page = locked.allocate_page(PageType::BTreeLeaf).unwrap();
        let id = page.page_id();
        assert_eq!(id, FIRST_ALLOCATABLE_PAGE);
        page.insert_cell(b"key", b"kept").unwrap();
        locked.write_page(id, page).unwrap();
        locked.sync().unwrap();
        assert_eq!(
            locked.read_page(id).unwrap().read_cell(0).unwrap(),
            (b"key".to_vec(), b"kept".to_vec())
        );
        assert!(matches!(
            Pager::open_default(&locked_path),
            Err(PagerError::Locked)
        ));
        drop(locked);
        let reopened = Pager::open_default(&locked_path).unwrap();
        assert_eq!(reopened.page_count().unwrap(), FIRST_ALLOCATABLE_PAGE + 1);
        assert_eq!(
            reopened.read_page(id).unwrap().read_cell(0).unwrap(),
            (b"key".to_vec(), b"kept".to_vec())
        );
        assert!(reopened.cache_stats().hits == 0 || reopened.cache_stats().hits >= 1);
        let _ = reopened.read_page(id).unwrap();
        assert!(reopened.cache_stats().hits >= 1);
        drop(reopened);

        let ro = Pager::open(
            &locked_path,
            PagerConfig {
                read_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(ro.is_read_only());
        assert!(ro.allocate_page(PageType::BTreeLeaf).is_err());
        drop(ro);

        let pf = TempDb::new();
        let freed_id = {
            let pager = Pager::open_default(&pf.0).unwrap();
            let p1 = pager.allocate_page(PageType::BTreeLeaf).unwrap().page_id();
            let p2 = pager.allocate_page(PageType::BTreeLeaf).unwrap().page_id();
            pager.free_page(p1).unwrap();
            assert_eq!(
                pager.allocate_page(PageType::BTreeLeaf).unwrap().page_id(),
                p1
            );
            pager.free_page(p2).unwrap();
            pager.sync().unwrap();
            p2
        };
        assert_eq!(
            Pager::open_default(&pf.0)
                .unwrap()
                .allocate_page(PageType::BTreeLeaf)
                .unwrap()
                .page_id(),
            freed_id
        );
    }

    #[test]
    fn dwb_recovery_retired_sidecar_and_corrupt_staging() {
        let p1 = TempDb::new();
        let cfg = PagerConfig {
            double_write: true,
            ..Default::default()
        };
        let page_id = {
            let pager = Pager::open(&p1.0, cfg.clone()).unwrap();
            let id = pager.allocate_page(PageType::BTreeLeaf).unwrap().page_id();
            pager.sync().unwrap();
            id
        };
        let mut recovered = Page::new(PageType::BTreeLeaf, page_id);
        recovered.insert_cell(b"key", b"value").unwrap();
        write_dwb_fixture(&p1.0, &[(page_id, recovered.clone())]);
        assert!(!dwb_path_for(&p1.0).exists());
        {
            let pager = Pager::open(&p1.0, cfg).unwrap();
            assert_eq!(
                pager.read_page(page_id).unwrap().read_cell(0).unwrap(),
                (b"key".to_vec(), b"value".to_vec())
            );
            assert!(!dwb_path_for(&p1.0).exists());
            recovered.insert_cell(b"key2", b"value2").unwrap();
            pager.write_page(page_id, recovered).unwrap();
            pager.flush().unwrap();
            assert!(!dwb_path_for(&p1.0).exists());
        }

        let p2 = TempDb::new();
        Pager::open_default(&p2.0).unwrap().sync().unwrap();
        fs::write(dwb_path_for(&p2.0), b"legacy dwb sidecar").unwrap();
        assert!(matches!(
            Pager::open_default(&p2.0),
            Err(PagerError::LegacySidecarStore { .. })
        ));

        let p3 = TempDb::new();
        Pager::open_default(&p3.0).unwrap().sync().unwrap();
        write_at(&p3.0, dwb_zone_offset_for_test(), b"RDDW");
        Pager::open_default(&p3.0).unwrap().sync().unwrap();
        let mut cleared = [0u8; 4];
        let mut file = OpenOptions::new().read(true).open(&p3.0).unwrap();
        file.seek(SeekFrom::Start(dwb_zone_offset_for_test()))
            .unwrap();
        file.read_exact(&mut cleared).unwrap();
        assert_ne!(cleared, reddb_file::DWB_MAGIC);
    }

    #[test]
    fn cow_probe_classification_and_double_write_false_behavior() {
        for (magic, opts, flags, expected) in [
            (ZFS_SUPER_MAGIC, None, None, Some(CowFilesystemKind::Zfs)),
            (
                BTRFS_SUPER_MAGIC,
                Some("rw,relatime"),
                Some(0),
                Some(CowFilesystemKind::BtrfsDataCow),
            ),
            (BTRFS_SUPER_MAGIC, Some("rw,nodatacow"), Some(0), None),
            (BTRFS_SUPER_MAGIC, Some("rw"), Some(FS_NOCOW_FL), None),
            (BTRFS_SUPER_MAGIC, Some("rw"), None, None),
            (BTRFS_SUPER_MAGIC, None, Some(0), None),
        ] {
            assert_eq!(classify_cow_filesystem(magic, opts, flags), expected);
        }

        let no_dwb = PagerConfig {
            double_write: false,
            ..Default::default()
        };
        for cow_allowed in [false, true] {
            let _ov = cow_atomic_write_override(cow_allowed);
            let p = TempDb::new();
            {
                let pager = Pager::open(&p.0, no_dwb.clone()).unwrap();
                let page = pager.allocate_page(PageType::BTreeLeaf).unwrap();
                pager.write_page(page.page_id(), page).unwrap();
                pager.flush().unwrap();
            }
            assert!(!dwb_path_for(&p.0).exists());
        }

        let _ov = cow_atomic_write_override(true);
        let p = TempDb::new();
        let page_id = {
            let pager = Pager::open(&p.0, PagerConfig::default()).unwrap();
            let id = pager.allocate_page(PageType::BTreeLeaf).unwrap().page_id();
            pager.sync().unwrap();
            id
        };
        let mut rec = Page::new(PageType::BTreeLeaf, page_id);
        rec.insert_cell(b"key", b"value").unwrap();
        write_dwb_fixture(&p.0, &[(page_id, rec)]);
        {
            let pager = Pager::open(&p.0, no_dwb).unwrap();
            assert_eq!(
                pager.read_page(page_id).unwrap().read_cell(0).unwrap(),
                (b"key".to_vec(), b"value".to_vec())
            );
        }
        assert!(!dwb_path_for(&p.0).exists());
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
    fn simulated_mid_write_with_and_without_cow() {
        let cfg = PagerConfig {
            double_write: false,
            ..Default::default()
        };
        {
            let _ov = cow_atomic_write_override(true);
            let p = TempDb::new();
            let (page_id, before, after) = seed_two_phase_page(&p.0, &cfg);
            for (whole_page, expected_cells) in [(&before, 1), (&after, 2)] {
                write_at(
                    &p.0,
                    page_id as u64 * PAGE_SIZE as u64,
                    whole_page.as_bytes(),
                );
                let pager = Pager::open(&p.0, cfg.clone()).unwrap();
                let rec = pager.read_page(page_id).unwrap();
                assert_eq!(rec.cell_count(), expected_cells);
                assert_eq!(
                    rec.read_cell(0).unwrap(),
                    (b"phase".to_vec(), b"before".to_vec())
                );
                if expected_cells == 2 {
                    assert_eq!(
                        rec.read_cell(1).unwrap(),
                        (b"phase2".to_vec(), b"after".to_vec())
                    );
                }
            }
        }
        {
            let _ov = cow_atomic_write_override(false);
            let p = TempDb::new();
            let (page_id, before, after) = seed_two_phase_page(&p.0, &cfg);
            write_dwb_fixture(&p.0, &[(page_id, after.clone())]);
            write_torn_page_bytes(&p.0, page_id, &before, &after);
            {
                let pager = Pager::open(&p.0, cfg).unwrap();
                let rec = pager.read_page(page_id).unwrap();
                assert_eq!(rec.cell_count(), 2);
                assert_eq!(
                    rec.read_cell(0).unwrap(),
                    (b"phase".to_vec(), b"before".to_vec())
                );
                assert_eq!(
                    rec.read_cell(1).unwrap(),
                    (b"phase2".to_vec(), b"after".to_vec())
                );
            }
            assert!(!dwb_path_for(&p.0).exists());
        }
    }

    #[test]
    fn wal_first_flush_ordering_and_lsn_fencing() {
        use crate::storage::wal::{record::WalRecord, writer::WalWriter};

        let p0 = TempDb::new();
        {
            let pager = Pager::open(&p0.0, PagerConfig::default()).unwrap();
            assert!(!pager.has_wal_writer());
            let mut page = pager.allocate_page(PageType::BTreeLeaf).unwrap();
            page.set_lsn(42);
            pager.write_page(page.page_id(), page).unwrap();
            assert!(pager.flush().is_err());
            assert!(pager.dirty_page_count() > 0);
            assert!(pager.flush().is_err());
        }

        let p1 = TempDb::new();
        let wal_path = reddb_file::layout::pager_legacy_wal_path(&p1.0);
        let wal = Arc::new(Mutex::new(WalWriter::open(&wal_path).unwrap()));
        let stamped_lsn;
        let page_id;
        {
            let pager = Pager::open(&p1.0, PagerConfig::default()).unwrap();
            pager.set_wal_writer(Arc::clone(&wal));
            assert!(pager.has_wal_writer());
            pager.clear_wal_writer();
            assert!(!pager.has_wal_writer());

            pager.set_wal_writer(Arc::clone(&wal));
            let initial_durable = wal.lock().unwrap().durable_lsn();
            let mut zpage = pager.allocate_page(PageType::BTreeLeaf).unwrap();
            zpage.insert_cell(b"k", b"v").unwrap();
            pager.write_page(zpage.page_id(), zpage).unwrap();
            pager.flush().unwrap();
            assert_eq!(wal.lock().unwrap().durable_lsn(), initial_durable);

            stamped_lsn = {
                let mut g = wal.lock().unwrap();
                g.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
                g.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
                g.current_lsn()
            };
            let mut lpage = pager.allocate_page(PageType::BTreeLeaf).unwrap();
            lpage.insert_cell(b"k", b"v").unwrap();
            lpage.set_lsn(stamped_lsn);
            page_id = lpage.page_id();
            pager.write_page(page_id, lpage).unwrap();
            pager.flush().unwrap();
            assert!(wal.lock().unwrap().durable_lsn() >= stamped_lsn);
        }
        let cold = Pager::open(&p1.0, PagerConfig::default()).unwrap();
        cold.set_wal_writer(Arc::clone(&wal));
        assert_eq!(cold.read_page(page_id).unwrap().lsn(), stamped_lsn);
    }

    #[test]
    fn block_size_alignment_and_page_size() {
        assert_eq!(PAGE_SIZE, 16 * 1024);
        for (block, misaligned) in [
            (6000, true),
            (1_048_576, true),
            (6 * 1024, true),
            (4096, false),
            (16384, false),
            (512, false),
            (8192, false),
            (0, false),
        ] {
            assert_eq!(
                Pager::page_size_misaligned_with_block(PAGE_SIZE, block),
                misaligned
            );
        }
    }
}
