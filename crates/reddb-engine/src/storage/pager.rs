use super::freelist::FreeList;
use super::page::{Page, PageError, PageType, PAGE_SIZE};
use super::page_cache::{PageCache, RingBufferContext};
use super::pager_io::{self, FIRST_ALLOCATABLE_PAGE};
use super::AtomicU64;
use reddb_file::VfsFile;
pub use reddb_file::{DatabaseHeader, PhysicalFileHeader};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, RwLock};

mod batch;

#[derive(Debug)]
pub enum PagerError {
    Io(std::io::Error),
    Page(PageError),
    InvalidDatabase(String),
    ReadOnly,
    PageNotFound(u32),
    Locked,
    LockPoisoned,
    EncryptionRequired,
    PlainDatabaseRefusesKey,
    InvalidKey,
    SuperblockZoneUnrecoverable(PathBuf),
    ManifestZoneCorrupt(PathBuf),
    DwbZoneCorrupt(PathBuf),
    LegacySidecarStore { sidecar: PathBuf },
    LegacyPagedStore { path: PathBuf },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtentId {
    pub start_page: u32,
    pub n_pages: u32,
}

impl std::fmt::Display for PagerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {}", e),
            Self::Page(e) => write!(f, "Page error: {}", e),
            Self::InvalidDatabase(msg) => write!(f, "Invalid database: {}", msg),
            Self::ReadOnly => write!(f, "Database is read-only"),
            Self::PageNotFound(id) => write!(f, "Page {} not found", id),
            Self::Locked => write!(f, "Database is locked"),
            Self::LockPoisoned => write!(f, "Internal lock poisoned (concurrent thread panicked)"),
            Self::EncryptionRequired => write!(
                f,
                "Database is encrypted but no key was supplied (set PagerConfig::encryption)"
            ),
            Self::PlainDatabaseRefusesKey => write!(
                f,
                "Plain (unencrypted) database opened with an encryption key — refusing"
            ),
            Self::InvalidKey => write!(f, "Encryption key validation failed for this database"),
            Self::SuperblockZoneUnrecoverable(path) => write!(
                f,
                "superblock zone of {} is unrecoverable: both ping-pong copies failed \
                 validation, so no generation can be trusted to root the store. The store \
                 will not be opened. Preserve the database and its recovery files; \
                 restore from a verified backup.",
                path.display()
            ),
            Self::ManifestZoneCorrupt(path) => write!(
                f,
                "internal manifest zone of {} failed its checksum: the zone that names \
                 collections, indexes and the checkpoint boundary cannot be trusted, so no \
                 rows are returned. Preserve the database and its recovery files; \
                 restore from a verified backup.",
                path.display()
            ),
            Self::DwbZoneCorrupt(path) => write!(
                f,
                "double-write zone of {} failed validation: page recovery cannot prove \
                 whether the protected in-place write completed. The store will not be opened \
                 silently. Preserve the database and its recovery files; restore from \
                 a verified backup.",
                path.display()
            ),
            Self::LegacySidecarStore { sidecar } => write!(
                f,
                "refusing to open a legacy sidecar-backed store: found {}. The superblock \
                 pair, internal manifest, and double-write recovery state now live inside the \
                 .rdb file (ADR 0038 §2/§4), \
                 and the engine never reads the retired sidecars silently. Convert the store \
                 first with the offline migration tool \
                 (`reddb_server::pager_zone_migration::migrate_to_zoned`); it is reversible.",
                sidecar.display()
            ),
            Self::LegacyPagedStore { path } => write!(
                f,
                "refusing to open a pre-phase-3 paged store: {} does not carry the layout marker \
                 for the in-file double-write zone. Convert the store first with the offline \
                 migration tool (`reddb_server::pager_zone_migration::migrate_to_zoned`); it is \
                 reversible.",
                path.display()
            ),
        }
    }
}

impl std::error::Error for PagerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Page(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for PagerError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<PageError> for PagerError {
    fn from(e: PageError) -> Self {
        Self::Page(e)
    }
}

impl From<pager_io::PagerIoError> for PagerError {
    fn from(error: pager_io::PagerIoError) -> Self {
        match error {
            pager_io::PagerIoError::Io(error) => Self::Io(error),
            pager_io::PagerIoError::Page(error) => Self::Page(error),
            pager_io::PagerIoError::InvalidDatabase(message) => Self::InvalidDatabase(message),
        }
    }
}

const EVICTION_WRITE_POLL: std::time::Duration = std::time::Duration::from_micros(500);

#[derive(Debug, Clone)]
pub struct PagerConfig {
    pub disk_residency: bool,
    pub cache_size: usize,
    pub read_only: bool,
    pub verify_checksums: bool,
    pub double_write: bool,
}

impl Default for PagerConfig {
    fn default() -> Self {
        Self {
            disk_residency: false,
            cache_size: 10_000,
            read_only: false,
            verify_checksums: true,
            double_write: true,
        }
    }
}

pub trait WalBarrier {
    fn flush_until(&self, lsn: u64) -> std::io::Result<()>;
    fn validate_page_lsn(&self, lsn: u64, checkpoint_lsn: u64) -> std::io::Result<()> {
        if lsn <= checkpoint_lsn {
            return Ok(());
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "page LSN has no durable WAL authority",
        ))
    }
    fn needs_page_image(&self, _page_id: u32) -> std::io::Result<bool> {
        Ok(false)
    }
    fn capture_page_image(&self, _page: &Page) -> std::io::Result<()> {
        Ok(())
    }
    fn reserve_pages(&self, _start: u32, _count: u32) -> std::io::Result<()> {
        Ok(())
    }
    fn flush_page_ownership(&self) -> std::io::Result<()> {
        Ok(())
    }
    fn detach_free_pages(&self, _pages: &[u32]) -> std::io::Result<()> {
        Ok(())
    }
    fn has_page_ownership_journal(&self) -> std::io::Result<bool> {
        Ok(false)
    }
    fn retire_pages(&self, _pages: &[u32]) -> std::io::Result<()> {
        Ok(())
    }
    fn retire_deferred_page(&self, page_id: u32) -> std::io::Result<()> {
        self.retire_pages(&[page_id])
    }
    fn generation_published(&self) {}
    fn unpublished_reservation(&self, _page_id: u32) -> bool {
        false
    }
    fn unpublished_overwrite(&self, _page_id: u32) -> bool {
        false
    }
}

pub struct NoWal;
impl WalBarrier for NoWal {
    fn flush_until(&self, _lsn: u64) -> std::io::Result<()> {
        Err(std::io::Error::other(
            "nonzero page LSN requires a WAL durability barrier",
        ))
    }
}
pub struct Pager<F: VfsFile, W: WalBarrier> {
    path: PathBuf,
    file: RwLock<F>,
    dwb_enabled: bool,
    staged_pages: Mutex<Option<pager_io::StagedPageBatch>>,
    staged_pages_active: std::sync::atomic::AtomicBool,
    writeback_failed: std::sync::atomic::AtomicBool,
    cache: PageCache,
    unpublished_write_buf: parking_lot::Mutex<Vec<u8>>,
    read_only_recovery: RwLock<std::collections::HashMap<u32, Page>>,
    freelist: RwLock<FreeList>,
    deferred_reclamation_enabled: std::sync::atomic::AtomicBool,
    deferred_reclamation: Mutex<DeferredPageReclamation>,
    evictions_written: AtomicU64,
    ownership_mutations: parking_lot::ReentrantMutex<()>,
    allocation_reused: std::sync::atomic::AtomicBool,
    allocation_fence_pending: std::sync::atomic::AtomicBool,
    evacuate_to_tail: std::sync::atomic::AtomicBool,
    header: RwLock<DatabaseHeader>,
    required_capabilities_cache: AtomicU64,
    superblock_publication: Mutex<()>,
    config: PagerConfig,
    header_dirty: Mutex<bool>,
    superblock_slots_synced: std::sync::atomic::AtomicU8,
    wal: W,
}

pub struct EvacuateToTailGuard<'a>(&'a std::sync::atomic::AtomicBool);

impl Drop for EvacuateToTailGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
    }
}

#[derive(Default)]
struct DeferredPageReclamation {
    enabled: bool,
    pending: std::collections::BTreeSet<u32>,
    published: std::collections::BTreeSet<u32>,
    held: std::collections::BTreeSet<u32>,
}

const SUPERBLOCK_SLOT_SIZE: usize = reddb_file::PAGED_SUPERBLOCK_SLOT_SIZE;
const SUPERBLOCK_ZONE_SIZE: usize = reddb_file::PAGED_SUPERBLOCK_ZONE_SIZE;
const PHASE3_DWB_ZONE_FILE_VERSION: u32 = 0x0001_0001;

pub type NewestSuperblock = (
    reddb_file::PagedSuperblockSelection,
    [u8; SUPERBLOCK_SLOT_SIZE],
);

fn superblock_slot_image(page: &[u8; PAGE_SIZE]) -> [u8; SUPERBLOCK_SLOT_SIZE] {
    let mut image = [0u8; SUPERBLOCK_SLOT_SIZE];
    image.copy_from_slice(&page[..SUPERBLOCK_SLOT_SIZE]);
    image
}

impl<F: VfsFile, W: WalBarrier> Pager<F, W> {
    pub fn open_owned(
        file: F,
        path: PathBuf,
        config: PagerConfig,
        wal: W,
        create: bool,
    ) -> Result<Self, PagerError> {
        crate::bail_if!(
            create && file.file_len()? != 0,
            PagerError::InvalidDatabase("new pager file is not empty".into(),)
        );
        let pager = Self {
            path,
            file: RwLock::new(file),
            dwb_enabled: config.double_write && !config.read_only,
            staged_pages: Mutex::new(None),
            staged_pages_active: std::sync::atomic::AtomicBool::new(false),
            writeback_failed: std::sync::atomic::AtomicBool::new(false),
            cache: PageCache::new(config.cache_size),
            unpublished_write_buf: parking_lot::Mutex::new(Vec::new()),
            read_only_recovery: RwLock::new(std::collections::HashMap::new()),
            freelist: RwLock::new(FreeList::new()),
            deferred_reclamation_enabled: std::sync::atomic::AtomicBool::new(false),
            deferred_reclamation: Mutex::new(DeferredPageReclamation::default()),
            evictions_written: AtomicU64::new(0),
            ownership_mutations: parking_lot::ReentrantMutex::new(()),
            allocation_reused: std::sync::atomic::AtomicBool::new(false),
            allocation_fence_pending: std::sync::atomic::AtomicBool::new(false),
            evacuate_to_tail: std::sync::atomic::AtomicBool::new(false),
            header: RwLock::new(DatabaseHeader::default()),
            required_capabilities_cache: AtomicU64::new(0),
            superblock_publication: Mutex::new(()),
            config,
            header_dirty: Mutex::new(false),
            superblock_slots_synced: std::sync::atomic::AtomicU8::new(0),
            wal,
        };
        if create {
            pager.initialize()?;
        } else {
            let (_, image) = pager.newest_superblock()?;
            let header = reddb_file::decode_published_database_header(&image)
                .map_err(|err| PagerError::InvalidDatabase(err.to_string()))?;
            pager.ensure_phase3_dwb_zone_layout_for_header(&header)?;
            let superblock_changed = pager.recover_from_dwb_with_superblock(&image, &header)?;
            pager.load_header_with_decoded(if superblock_changed {
                None
            } else {
                Some(header)
            })?;
        }
        Ok(pager)
    }
    pub fn wal_barrier(&self) -> &W {
        &self.wal
    }
    #[inline]
    pub fn required_capabilities(&self) -> u64 {
        self.required_capabilities_cache
            .load(std::sync::atomic::Ordering::Acquire)
    }
    pub fn lock_ownership_mutations(&self) -> parking_lot::ReentrantMutexGuard<'_, ()> {
        self.ownership_mutations.lock()
    }
    pub fn try_read_page(&self, page_id: u32) -> Result<Option<Page>, PagerError> {
        Ok(self.try_read_page_observed(page_id)?.map(|(page, _)| page))
    }
    pub fn try_read_page_observed(&self, page_id: u32) -> Result<Option<(Page, bool)>, PagerError> {
        super::scan_metrics::record(|m| m.logical_page_reads += 1);
        self.read_page_now(page_id, true, None)
    }
    pub fn try_read_page_with_strategy(
        &self,
        page_id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<Option<Page>, PagerError> {
        Ok(self
            .try_read_page_with_strategy_observed(page_id, strategy)?
            .map(|(page, _)| page))
    }
    pub fn try_read_page_with_strategy_observed(
        &self,
        page_id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<Option<(Page, bool)>, PagerError> {
        super::scan_metrics::record(|m| m.logical_page_reads += 1);
        if super::page_cache::scan_ring_strategy_enabled()
            && !matches!(
                strategy.strategy(),
                super::page_cache::BufferAccessStrategy::Normal
            )
        {
            super::page_cache::record_scan_ring_bulk_read();
        }
        self.read_page_now(page_id, true, Some(strategy))
    }
    pub fn try_with_read_page<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<Option<R>, PagerError> {
        Ok(self
            .try_with_read_page_observed(page_id, read)?
            .map(|(value, _)| value))
    }
    pub fn try_with_read_page_observed<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<Option<(R, bool)>, PagerError> {
        if !super::page_cache::borrowed_page_hits_enabled() {
            return Ok(self
                .try_read_page_observed(page_id)?
                .map(|(page, was_hit)| (read(&page), was_hit)));
        }
        super::scan_metrics::record(|m| m.logical_page_reads += 1);
        let mut read = Some(read);
        self.with_read_page_now(page_id, &mut read)
    }
    pub fn wait_to_retry_read(&self) {
        std::thread::sleep(EVICTION_WRITE_POLL);
    }
    fn read_outside_epoch(
        &self,
        page_id: u32,
        read: impl FnOnce() -> Result<Page, PagerError>,
    ) -> Result<Option<(Page, bool)>, PagerError> {
        use std::sync::atomic::Ordering;
        let evicted = self.cache.dirty_evictions();
        if self.evictions_written.load(Ordering::SeqCst) != evicted
            && !self.writeback_failed.load(Ordering::Acquire)
        {
            return Ok(None);
        }
        if let Some(page) = self.cache.get(page_id) {
            super::scan_metrics::record(|m| m.page_cache_hits += 1);
            return Ok(Some((page, true)));
        }
        let page = read();
        if self.cache.dirty_evictions() != evicted {
            return Ok(None);
        }
        page.map(|page| Some((page, false)))
    }
    pub fn fence_interrupted_ownership(&self) {
        self.writeback_failed
            .store(true, std::sync::atomic::Ordering::Release);
    }
    #[doc(hidden)]
    pub fn with_file<T>(&self, operation: impl FnOnce(&mut F) -> T) -> Result<T, PagerError> {
        Ok(operation(&mut *self.file_write()?))
    }
    #[doc(hidden)]
    pub fn with_file_shared<T>(&self, operation: impl FnOnce(&F) -> T) -> Result<T, PagerError> {
        Ok(operation(&*self.file_read()?))
    }
    fn initialize(&self) -> Result<(), PagerError> {
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        let initial_page_count = FIRST_ALLOCATABLE_PAGE;
        let header_page = Page::new_header_page(initial_page_count);
        self.header_write()?.page_count = initial_page_count;
        self.write_page_raw(0, &header_page)?;
        let mut metadata_page = Page::new(PageType::Header, 1);
        metadata_page.update_checksum();
        self.write_page_raw(1, &metadata_page)?;
        let mut vault_page = Page::new(PageType::Vault, 2);
        vault_page.update_checksum();
        self.write_page_raw(2, &vault_page)?;
        self.clear_dwb_zone()?;
        let mut slot = superblock_slot_image(header_page.as_bytes());
        self.write_superblock_slot(&mut slot, 0, 1)?;
        self.write_superblock_slot(&mut slot, 1, 2)?;
        self.superblock_slots_synced.store(
            reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT as u8,
            std::sync::atomic::Ordering::Release,
        );
        self.sync()?;
        Ok(())
    }
    fn header_write(&self) -> Result<std::sync::RwLockWriteGuard<'_, DatabaseHeader>, PagerError> {
        self.superblock_slots_synced
            .store(0, std::sync::atomic::Ordering::Release);
        self.header.write().map_err(|_| PagerError::LockPoisoned)
    }
    fn header_read(&self) -> Result<std::sync::RwLockReadGuard<'_, DatabaseHeader>, PagerError> {
        self.header.read().map_err(|_| PagerError::LockPoisoned)
    }
    fn freelist_write(&self) -> Result<std::sync::RwLockWriteGuard<'_, FreeList>, PagerError> {
        self.freelist.write().map_err(|_| PagerError::LockPoisoned)
    }
    pub(super) fn file_read(&self) -> Result<std::sync::RwLockReadGuard<'_, F>, PagerError> {
        self.file.read().map_err(|_| PagerError::LockPoisoned)
    }
    pub(super) fn file_write(&self) -> Result<std::sync::RwLockWriteGuard<'_, F>, PagerError> {
        self.file.write().map_err(|_| PagerError::LockPoisoned)
    }
    fn header_dirty_lock(&self) -> Result<std::sync::MutexGuard<'_, bool>, PagerError> {
        self.header_dirty
            .lock()
            .map_err(|_| PagerError::LockPoisoned)
    }
    fn read_superblock_zone(&self) -> Result<[u8; SUPERBLOCK_ZONE_SIZE], PagerError> {
        let mut file = self.file_write()?;
        Ok(pager_io::read_superblock_zone(&mut *file)?)
    }
    #[doc(hidden)]
    pub fn newest_superblock(&self) -> Result<NewestSuperblock, PagerError> {
        let zone = self.read_superblock_zone()?;
        let selection = reddb_file::select_paged_superblock(&zone)
            .ok_or_else(|| PagerError::SuperblockZoneUnrecoverable(self.path.clone()))?;
        let start = selection.copy_index * SUPERBLOCK_SLOT_SIZE;
        let mut image = [0u8; SUPERBLOCK_SLOT_SIZE];
        image.copy_from_slice(&zone[start..start + SUPERBLOCK_SLOT_SIZE]);
        Ok((selection, image))
    }
    fn ensure_phase3_dwb_zone_layout_for_header(
        &self,
        header: &DatabaseHeader,
    ) -> Result<(), PagerError> {
        crate::bail_if!(
            header.is_recovery_read_only() && !self.config.read_only,
            PagerError::InvalidDatabase(
                "recovered database is read-only; export verified data into a new store".into(),
            )
        );
        crate::bail_if!(
            header.requires_disk_residency()
                && !self.config.disk_residency
                && !self.config.read_only,
            PagerError::InvalidDatabase(
                "prepared disk-resident database requires a disk-resident writer".into(),
            )
        );
        crate::bail_if!(
            header.version < PHASE3_DWB_ZONE_FILE_VERSION,
            PagerError::LegacyPagedStore {
                path: self.path.clone(),
            }
        );
        Ok(())
    }
    fn write_superblock_slot(
        &self,
        slot: &mut [u8; SUPERBLOCK_SLOT_SIZE],
        copy_index: usize,
        generation: u64,
    ) -> Result<(), PagerError> {
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        self.record_ownership(|wal| wal.flush_page_ownership())?;
        let mut file = self.file_write()?;
        self.ensure_writeback_available()?;
        if let Err(error) =
            pager_io::write_superblock_slot(&mut *file, slot, copy_index, generation)
        {
            self.writeback_failed
                .store(true, std::sync::atomic::Ordering::Release);
            return Err(error.into());
        }
        Ok(())
    }
    #[doc(hidden)]
    pub fn commit_superblock(
        &self,
        mutate: impl FnOnce(&mut [u8; SUPERBLOCK_SLOT_SIZE]) -> Result<(), PagerError>,
    ) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let _publication = self
            .superblock_publication
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        self.superblock_slots_synced
            .store(0, std::sync::atomic::Ordering::Release);
        self.commit_superblock_locked(mutate)
    }
    fn commit_superblock_locked(
        &self,
        mutate: impl FnOnce(&mut [u8; SUPERBLOCK_SLOT_SIZE]) -> Result<(), PagerError>,
    ) -> Result<(), PagerError> {
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        let (newest, mut image) = self.newest_superblock()?;
        mutate(&mut image)?;
        let next_copy = reddb_file::paged_superblock_next_copy(Some(newest));
        self.write_superblock_slot(&mut image, next_copy, newest.generation.saturating_add(1))
    }
    pub fn fence_file_format_version(&self, version: u32) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        crate::bail_if!(
            version == reddb_file::file_format::PAGE_RECOVERY_READ_ONLY_FILE_VERSION,
            PagerError::InvalidDatabase("recovery read-only format is reserved".into(),)
        );
        crate::bail_if!(
            !(PHASE3_DWB_ZONE_FILE_VERSION..=reddb_file::PAGE_FILE_VERSION).contains(&version),
            PagerError::InvalidDatabase("unsupported file format fence".into(),)
        );
        let current = self.header_read()?.clone();
        crate::bail_if!(
            version < current.version,
            PagerError::InvalidDatabase("file format downgrade is not supported".into(),)
        );
        let legacy_disk_residency =
            reddb_file::file_format::page_format_is_disk_resident(current.version);
        let required_capabilities = current.required_capabilities
            | if version >= reddb_file::PAGE_REQUIRED_CAPABILITIES_FILE_VERSION
                && legacy_disk_residency
            {
                reddb_file::FILE_CAPABILITY_DISK_RESIDENCY
            } else {
                0
            };
        let requires_disk_residency =
            if version < reddb_file::PAGE_REQUIRED_CAPABILITIES_FILE_VERSION {
                reddb_file::file_format::page_format_is_disk_resident(version)
            } else {
                required_capabilities & reddb_file::FILE_CAPABILITY_DISK_RESIDENCY != 0
            };
        crate::bail_if!(
            requires_disk_residency && !self.config.disk_residency,
            PagerError::InvalidDatabase(
                "disk-residency format requires a disk-resident writer".into(),
            )
        );
        if version == current.version && required_capabilities == current.required_capabilities {
            return Ok(());
        }
        let _publication = self
            .superblock_publication
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        let result = (|| {
            for _ in 0..reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
                self.commit_superblock_locked(|image| {
                    reddb_file::set_database_header_version(image, version)
                        .map_err(|error| PagerError::InvalidDatabase(error.to_string()))?;
                    if version >= reddb_file::PAGE_REQUIRED_CAPABILITIES_FILE_VERSION {
                        reddb_file::set_database_header_required_capabilities(
                            image,
                            required_capabilities,
                        )
                        .map_err(|error| PagerError::InvalidDatabase(error.to_string()))?;
                    }
                    Ok(())
                })?;
            }
            let mut header = self.header_write()?;
            header.version = version;
            if version >= reddb_file::PAGE_REQUIRED_CAPABILITIES_FILE_VERSION {
                header.required_capabilities = required_capabilities;
                self.required_capabilities_cache
                    .store(required_capabilities, std::sync::atomic::Ordering::Release);
            }
            Ok(())
        })();
        if result.is_err() {
            self.writeback_failed
                .store(true, std::sync::atomic::Ordering::Release);
        }
        result
    }
    pub fn fence_required_capabilities(&self, capabilities: u64) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        let unsupported = capabilities & !reddb_file::FILE_CAPABILITIES_SUPPORTED;
        crate::bail_if!(
            unsupported != 0,
            PagerError::InvalidDatabase(format!(
                "unsupported required database capabilities: {unsupported:#018x}"
            ))
        );
        let current = self.header_read()?.clone();
        crate::bail_if!(
            current.is_recovery_read_only(),
            PagerError::InvalidDatabase(
                "recovery read-only format cannot enable capabilities".into(),
            )
        );
        let legacy_disk_residency =
            reddb_file::file_format::page_format_is_disk_resident(current.version);
        let required = current.required_capabilities
            | capabilities
            | if legacy_disk_residency {
                reddb_file::FILE_CAPABILITY_DISK_RESIDENCY
            } else {
                0
            };
        let version = current
            .version
            .max(reddb_file::PAGE_REQUIRED_CAPABILITIES_FILE_VERSION);
        if required == current.required_capabilities && version == current.version {
            return Ok(());
        }
        crate::bail_if!(
            required & reddb_file::FILE_CAPABILITY_DISK_RESIDENCY != 0
                && !self.config.disk_residency,
            PagerError::InvalidDatabase(
                "disk-residency capability requires a disk-resident writer".into(),
            )
        );
        crate::bail_if!(
            self.batch_active()?,
            PagerError::InvalidDatabase(
                "capability publication requires no active prepared batch".into(),
            )
        );
        let _publication = self
            .superblock_publication
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        let result = (|| {
            for _ in 0..reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
                self.commit_superblock_locked(|image| {
                    reddb_file::set_database_header_version(image, version)
                        .and_then(|()| {
                            reddb_file::set_database_header_required_capabilities(image, required)
                        })
                        .map_err(|error| PagerError::InvalidDatabase(error.to_string()))?;
                    if required & reddb_file::FILE_CAPABILITY_CATALOG_ROOT != 0
                        && current.required_capabilities & reddb_file::FILE_CAPABILITY_CATALOG_ROOT
                            == 0
                    {
                        reddb_file::file_format::set_database_header_manifest_reference(
                            image,
                            reddb_file::page_proof::PageReference::default(),
                        )
                        .map_err(|error| PagerError::InvalidDatabase(error.to_string()))?;
                    }
                    if required & reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION != 0
                        && current.required_capabilities
                            & reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION
                            == 0
                    {
                        crate::bail_if!(
                            !self.dwb_enabled,
                            PagerError::InvalidDatabase(
                                "DWB generation authority requires protected page writes".into(),
                            )
                        );
                        reddb_file::file_format::set_database_header_dwb_publication(image, None)
                            .map_err(|error| PagerError::InvalidDatabase(error.to_string()))?;
                    }
                    Ok(())
                })?;
            }
            let mut header = self.header_write()?;
            header.version = version;
            header.required_capabilities = required;
            self.required_capabilities_cache
                .store(required, std::sync::atomic::Ordering::Release);
            Ok(())
        })();
        if result.is_err() {
            self.writeback_failed
                .store(true, std::sync::atomic::Ordering::Release);
        }
        result
    }
    fn load_header_with_decoded(&self, decoded: Option<DatabaseHeader>) -> Result<(), PagerError> {
        let mut decoded_header = match decoded {
            Some(header) => header,
            None => {
                let (_, image) = self.newest_superblock()?;
                reddb_file::decode_published_database_header(&image)
                    .map_err(|err| PagerError::InvalidDatabase(err.to_string()))?
            }
        };
        let physical_pages = self.file_read()?.file_len()?.div_ceil(PAGE_SIZE as u64);
        let mut physical_pages = u32::try_from(physical_pages).map_err(|_| {
            PagerError::InvalidDatabase("data file exceeds the page address space".into())
        })?;
        if self.config.read_only {
            if let Some(id) = self
                .read_only_recovery
                .read()
                .map_err(|_| PagerError::LockPoisoned)?
                .keys()
                .max()
            {
                physical_pages = physical_pages.max(id.checked_add(1).ok_or_else(|| {
                    PagerError::InvalidDatabase(
                        "recovery page exceeds the page address space".into(),
                    )
                })?);
            }
        }
        if decoded_header.page_count < physical_pages {
            decoded_header.page_count = physical_pages;
            if !self.config.read_only {
                *self.header_dirty_lock()? = true;
            }
        }
        let freelist_head = decoded_header.freelist_head;
        {
            let cached_caps = decoded_header.required_capabilities;
            let mut header = self.header_write()?;
            *header = decoded_header;
            self.required_capabilities_cache
                .store(cached_caps, std::sync::atomic::Ordering::Release);
        }
        {
            let mut freelist = self.freelist_write()?;
            *freelist = FreeList::from_header(freelist_head, 0);
        }
        Ok(())
    }
    fn write_header(&self) -> Result<(), PagerError> {
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        let _publication = self
            .superblock_publication
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        let header = self.header_read()?.clone();
        self.commit_superblock_locked(|image| {
            reddb_file::encode_database_header(image, &header)
                .map_err(|err| PagerError::InvalidDatabase(err.to_string()))
        })?;
        *self.header_dirty_lock()? = false;
        let prev = self
            .superblock_slots_synced
            .load(std::sync::atomic::Ordering::Acquire);
        self.superblock_slots_synced.store(
            prev.saturating_add(1)
                .min(reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT as u8),
            std::sync::atomic::Ordering::Release,
        );
        Ok(())
    }
    fn read_page_raw(&self, page_id: u32) -> Result<Page, PagerError> {
        let page = if !self
            .staged_pages_active
            .load(std::sync::atomic::Ordering::Acquire)
        {
            let file = self.file_read()?;
            let positional = if !self
                .staged_pages_active
                .load(std::sync::atomic::Ordering::Acquire)
            {
                pager_io::try_read_page_image_at(&*file, page_id)
            } else {
                None
            };
            drop(file);
            match positional {
                Some(page) => pager_io::check_page(page?, page_id, self.config.verify_checksums)?,
                None => self.read_page_raw_exclusive(page_id)?,
            }
        } else {
            self.read_page_raw_exclusive(page_id)?
        };
        if self.config.verify_checksums && page_id != 0 && page.lsn() != 0 {
            self.wal
                .validate_page_lsn(page.lsn(), self.header_read()?.checkpoint_lsn)
                .map_err(|error| {
                    PagerError::InvalidDatabase(format!(
                        "page {page_id} has unverified LSN {}: {error}",
                        page.lsn()
                    ))
                })?;
        }
        Ok(page)
    }
    fn read_page_raw_exclusive(&self, page_id: u32) -> Result<Page, PagerError> {
        let mut file = self.file_write()?;
        let staged = self
            .staged_pages
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        match staged.as_ref() {
            Some(batch) => match batch.read(&mut *file, page_id)? {
                Some(page) => Ok(page),
                None => Ok(pager_io::read_page(
                    &mut *file,
                    page_id,
                    self.config.verify_checksums,
                )?),
            },
            None => Ok(pager_io::read_page(
                &mut *file,
                page_id,
                self.config.verify_checksums,
            )?),
        }
    }
    fn read_page_raw_no_checksum(&self, page_id: u32) -> Result<Page, PagerError> {
        let file = self.file_read()?;
        let positional = pager_io::try_read_page_image_at(&*file, page_id);
        drop(file);
        match positional {
            Some(page) => Ok(page?),
            None => {
                let mut file = self.file_write()?;
                Ok(pager_io::read_page(&mut *file, page_id, false)?)
            }
        }
    }
    fn ensure_writeback_available(&self) -> Result<(), PagerError> {
        crate::bail_if!(
            self.writeback_failed
                .load(std::sync::atomic::Ordering::Acquire),
            PagerError::Io(std::io::Error::other(
                "page writeback failed; reopen the database to recover before writing",
            ))
        );
        Ok(())
    }
    pub fn check_writeback_available(&self) -> Result<(), PagerError> {
        self.ensure_writeback_available()
    }
    fn record_ownership(
        &self,
        operation: impl FnOnce(&W) -> std::io::Result<()>,
    ) -> Result<(), PagerError> {
        if let Err(error) = operation(&self.wal) {
            self.writeback_failed
                .store(true, std::sync::atomic::Ordering::Release);
            return Err(PagerError::Io(error));
        }
        Ok(())
    }
    fn write_evicted_dirty_page(
        &self,
        page: Page,
        pending_page: Option<u32>,
    ) -> Result<(), PagerError> {
        self.write_evicted_dirty_page_batch(page, pending_page)?;
        self.evictions_written
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    fn write_evicted_dirty_page_batch(
        &self,
        page: Page,
        pending_page: Option<u32>,
    ) -> Result<(), PagerError> {
        if self.bounded_writeback()? {
            return self.write_dirty_page_batch(&[(page.page_id(), page)]);
        }
        let mut ids = self.cache.dirty_page_ids(pager_io::DWB_MAX_PAGES_PER_FRAME);
        ids.retain(|id| Some(*id) != pending_page);
        ids.truncate(pager_io::DWB_MAX_PAGES_PER_FRAME.saturating_sub(1));
        ids.sort_unstable();
        let mut pages = self.cache.flush_dirty_pages(&ids);
        pages.push((page.page_id(), page));
        pages.sort_unstable_by_key(|(id, _)| *id);
        self.write_dirty_page_batch(&pages)
    }
    fn write_page_raw(&self, page_id: u32, page: &Page) -> Result<(), PagerError> {
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        self.record_ownership(|wal| wal.flush_page_ownership())?;
        let mut file = self.file_write()?;
        self.ensure_writeback_available()?;
        if let Some(batch) = self
            .staged_pages
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?
            .as_mut()
        {
            return Ok(batch.stage(&mut *file, page_id, page)?);
        }
        Ok(pager_io::write_page(&mut *file, page_id, page)?)
    }
    pub fn read_page(&self, page_id: u32) -> Result<Page, PagerError> {
        Ok(self.read_page_observed(page_id)?.0)
    }
    pub fn read_page_observed(&self, page_id: u32) -> Result<(Page, bool), PagerError> {
        super::scan_metrics::record(|m| m.logical_page_reads += 1);
        loop {
            if let Some(found) = self.read_page_now(page_id, true, None)? {
                return Ok(found);
            }
            self.wait_to_retry_read();
        }
    }
    pub fn with_read_page<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<R, PagerError> {
        Ok(self.with_read_page_observed(page_id, read)?.0)
    }
    pub fn with_read_page_observed<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<(R, bool), PagerError> {
        if !super::page_cache::borrowed_page_hits_enabled() {
            let (page, was_hit) = self.read_page_observed(page_id)?;
            return Ok((read(&page), was_hit));
        }
        super::scan_metrics::record(|m| m.logical_page_reads += 1);
        let mut read = Some(read);
        loop {
            if let Some(found) = self.with_read_page_now(page_id, &mut read)? {
                return Ok(found);
            }
            self.wait_to_retry_read();
        }
    }
    fn with_read_page_now<R, C>(
        &self,
        page_id: u32,
        read: &mut Option<C>,
    ) -> Result<Option<(R, bool)>, PagerError>
    where
        C: for<'p> FnOnce(&'p Page) -> R,
    {
        if self.config.read_only {
            let overlay = self
                .read_only_recovery
                .read()
                .map_err(|_| PagerError::LockPoisoned)?;
            if let Some(page) = overlay.get(&page_id) {
                if self.config.verify_checksums {
                    page.verify_checksum()?;
                }
                let value = (read.take().expect("borrowed page callback runs once"))(page);
                drop(overlay);
                super::page_cache::record_borrowed_page_hit(PAGE_SIZE as u64);
                return Ok(Some((value, true)));
            }
        }
        if let Some(value) = self.cache.with_page(page_id, |page| {
            (read.take().expect("borrowed page callback runs once"))(page)
        }) {
            super::scan_metrics::record(|m| m.page_cache_hits += 1);
            super::page_cache::record_borrowed_page_hit(PAGE_SIZE as u64);
            return Ok(Some((value, true)));
        }
        super::page_cache::record_borrowed_page_miss_fallback();
        let Some((page, was_hit)) = self.read_page_after_cache_miss(page_id, true, None)? else {
            return Ok(None);
        };
        let value = (read.take().expect("borrowed page callback runs once"))(&page);
        Ok(Some((value, was_hit)))
    }
    pub fn read_page_with_strategy(
        &self,
        page_id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<Page, PagerError> {
        Ok(self.read_page_with_strategy_observed(page_id, strategy)?.0)
    }
    pub fn read_page_with_strategy_observed(
        &self,
        page_id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<(Page, bool), PagerError> {
        super::scan_metrics::record(|m| m.logical_page_reads += 1);
        if super::page_cache::scan_ring_strategy_enabled()
            && !matches!(
                strategy.strategy(),
                super::page_cache::BufferAccessStrategy::Normal
            )
        {
            super::page_cache::record_scan_ring_bulk_read();
        }
        loop {
            if let Some(found) = self.read_page_now(page_id, true, Some(strategy))? {
                return Ok(found);
            }
            self.wait_to_retry_read();
        }
    }
    fn read_page_now(
        &self,
        page_id: u32,
        verify: bool,
        mut strategy: Option<&mut RingBufferContext>,
    ) -> Result<Option<(Page, bool)>, PagerError> {
        if self.config.read_only {
            if let Some(page) = self
                .read_only_recovery
                .read()
                .map_err(|_| PagerError::LockPoisoned)?
                .get(&page_id)
            {
                if verify && self.config.verify_checksums {
                    page.verify_checksum()?;
                }
                return Ok(Some((page.clone(), true)));
            }
        }
        let cached = match strategy.as_deref_mut() {
            Some(ctx) => self.cache.get_with_strategy(page_id, ctx),
            None => self.cache.get(page_id),
        };
        if let Some(page) = cached {
            super::scan_metrics::record(|m| m.page_cache_hits += 1);
            return Ok(Some((page, true)));
        }
        self.read_page_after_cache_miss(page_id, verify, strategy)
    }
    fn ask_again_inside_an_epoch<T>(
        &self,
        inside: bool,
        read: impl Fn() -> Result<T, PagerError>,
    ) -> Result<T, PagerError> {
        if !inside {
            return read();
        }
        pager_io::ask_again(read, |error| match error {
            PagerError::Io(error) => Some(error),
            _ => None,
        })
    }
    fn read_page_after_cache_miss(
        &self,
        page_id: u32,
        verify: bool,
        mut strategy: Option<&mut RingBufferContext>,
    ) -> Result<Option<(Page, bool)>, PagerError> {
        let inside = self.ownership_mutations.is_owned_by_current_thread();
        let read = || {
            super::scan_metrics::record(|m| m.file_page_reads += 1);
            self.ask_again_inside_an_epoch(inside, || {
                if verify {
                    return self.read_page_raw(page_id);
                }
                self.read_page_raw_no_checksum(page_id)
            })
        };
        let Some(_ownership) = self.ownership_mutations.try_lock() else {
            return self.read_outside_epoch(page_id, read);
        };
        let cached_after_lock = match strategy.as_deref_mut() {
            Some(ctx) => self.cache.get_with_strategy(page_id, ctx),
            None => self.cache.get(page_id),
        };
        if let Some(page) = cached_after_lock {
            super::scan_metrics::record(|m| m.page_cache_hits += 1);
            return Ok(Some((page, true)));
        }
        let page = read()?;
        let evicted_dirty = match strategy {
            Some(ctx) => self
                .cache
                .insert_if_absent_with_strategy(page_id, page.clone(), ctx),
            None => self.cache.insert_if_absent(page_id, page.clone()),
        };
        if let Some(dirty_page) = evicted_dirty {
            self.write_evicted_dirty_page(dirty_page, None)?;
        }
        Ok(Some((page, false)))
    }
    pub fn read_page_no_checksum(&self, page_id: u32) -> Result<Page, PagerError> {
        Ok(self.read_page_no_checksum_observed(page_id)?.0)
    }
    pub fn read_page_no_checksum_observed(&self, page_id: u32) -> Result<(Page, bool), PagerError> {
        super::scan_metrics::record(|m| m.logical_page_reads += 1);
        loop {
            if let Some(found) = self.read_page_now(page_id, false, None)? {
                return Ok(found);
            }
            self.wait_to_retry_read();
        }
    }
    pub fn write_page(&self, page_id: u32, page: Page) -> Result<(), PagerError> {
        self.write_page_inner(page_id, page, None)
    }
    pub fn write_page_with_strategy(
        &self,
        page_id: u32,
        page: Page,
        strategy: &mut RingBufferContext,
    ) -> Result<(), PagerError> {
        self.write_page_inner(page_id, page, Some(strategy))
    }
    fn write_page_inner(
        &self,
        page_id: u32,
        mut page: Page,
        strategy: Option<&mut RingBufferContext>,
    ) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        pager_io::check_page_identity(&page, page_id)?;
        let compact = reddb_file::file_format::FILE_CAPABILITY_COMPACT_VALUES;
        if page.right_child() != 0
            && page.page_type()? == PageType::BTreeLeaf
            && self.header_read()?.required_capabilities & compact == 0
        {
            self.fence_required_capabilities(compact)?;
        }
        self.capture_page_before_write(page_id)?;
        page.update_checksum();
        match strategy {
            Some(ctx) => {
                for dirty_page in self.cache.insert_dirty_with_strategy(page_id, page, ctx) {
                    self.write_evicted_dirty_page(dirty_page, Some(page_id))?;
                }
            }
            None => {
                if let Some(dirty_page) = self.cache.insert_dirty(page_id, page) {
                    self.write_evicted_dirty_page(dirty_page, Some(page_id))?;
                }
            }
        }
        Ok(())
    }
    pub fn write_page_no_checksum(&self, page_id: u32, page: Page) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        self.capture_page_before_write(page_id)?;
        if let Some(dirty_page) = self.cache.insert_dirty(page_id, page) {
            self.write_evicted_dirty_page(dirty_page, Some(page_id))?;
        }
        Ok(())
    }
    fn capture_page_before_write(&self, page_id: u32) -> Result<(), PagerError> {
        let mut required = false;
        self.record_ownership(|wal| {
            required = wal.needs_page_image(page_id)?;
            Ok(())
        })?;
        if required {
            let previous = self.read_page(page_id)?;
            self.record_ownership(|wal| wal.capture_page_image(&previous))?;
        }
        Ok(())
    }
    pub fn allocate_page(&self, page_type: PageType) -> Result<Page, PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        let page_id = if self.batch_active()? {
            let mut header = self.header_write()?;
            let id = header.page_count;
            header.page_count = id
                .checked_add(1)
                .ok_or_else(|| PagerError::InvalidDatabase("page count overflow".into()))?;
            *self.header_dirty_lock()? = true;
            id
        } else {
            let mut freelist = self.freelist_write()?;
            if let Some(id) = self.take_free_page(&mut freelist)? {
                id
            } else {
                let mut header = self.header_write()?;
                let id = header.page_count;
                let next = id
                    .checked_add(1)
                    .ok_or_else(|| PagerError::InvalidDatabase("page count overflow".into()))?;
                self.record_ownership(|wal| wal.reserve_pages(id, 1))?;
                header.page_count = next;
                *self.header_dirty_lock()? = true;
                id
            }
        };
        let page = Page::new(page_type, page_id);
        if let Some(dirty_page) = self.cache.insert_dirty(page_id, page.clone()) {
            self.write_evicted_dirty_page(dirty_page, Some(page_id))?;
        }
        Ok(page)
    }
    pub fn allocate_initialized_pages(
        &self,
        page_type: PageType,
        count: usize,
        bypass_cache: bool,
        fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<u32>, PagerError> {
        let pairs =
            self.allocate_initialized_pages_inner(page_type, count, bypass_cache, false, fill)?;
        Ok(pairs.into_iter().map(|(id, _)| id).collect())
    }
    pub fn allocate_initialized_pages_with_digests(
        &self,
        page_type: PageType,
        count: usize,
        bypass_cache: bool,
        fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<(u32, [u8; 32])>, PagerError> {
        self.allocate_initialized_pages_inner(page_type, count, bypass_cache, true, fill)
    }
    fn allocate_initialized_pages_inner(
        &self,
        page_type: PageType,
        count: usize,
        bypass_cache: bool,
        compute_digests: bool,
        mut fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<(u32, [u8; 32])>, PagerError> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        let mut ids = Vec::with_capacity(count);
        if self.batch_active()? {
            let count_u32 = u32::try_from(count)
                .map_err(|_| PagerError::InvalidDatabase("page count overflow".into()))?;
            let mut header = self.header_write()?;
            let start = header.page_count;
            let end = start
                .checked_add(count_u32)
                .ok_or_else(|| PagerError::InvalidDatabase("page count overflow".into()))?;
            header.page_count = end;
            *self.header_dirty_lock()? = true;
            ids.extend(start..end);
        } else {
            let mut freelist = self.freelist_write()?;
            self.complete_allocation_fence()?;
            let evacuate = self
                .evacuate_to_tail
                .load(std::sync::atomic::Ordering::Acquire);
            while !evacuate
                && ids.len() < count
                && (freelist.next_in_memory_page().is_some() || freelist.trunk_head() != 0)
            {
                if let Some(id) = freelist.next_in_memory_page() {
                    self.record_ownership(|wal| wal.reserve_pages(id, 1))?;
                    let allocated = freelist
                        .allocate()
                        .expect("free page checked while allocator is locked");
                    self.allocation_reused
                        .store(true, std::sync::atomic::Ordering::Release);
                    ids.push(allocated);
                } else {
                    let trunk_id = freelist.trunk_head();
                    let (trunk, pages) = self.read_free_trunk(trunk_id)?;
                    let mut journaled = false;
                    self.record_ownership(|wal| {
                        journaled = wal.has_page_ownership_journal()?;
                        Ok(())
                    })?;
                    let allocated = if !journaled {
                        self.allocate_unjournaled_trunk(&mut freelist, trunk, &pages)?
                    } else {
                        self.record_ownership(|wal| wal.detach_free_pages(&pages))?;
                        freelist
                            .load_from_trunk(&trunk)
                            .map_err(|e| PagerError::InvalidDatabase(format!("Freelist: {e}")))?;
                        freelist.sort_lowest_first_for_allocation();
                        let mut header = self.header_write()?;
                        header.freelist_head = freelist.trunk_head();
                        *self.header_dirty_lock()? = true;
                        drop(header);
                        self.allocation_fence_pending
                            .store(true, std::sync::atomic::Ordering::Release);
                        self.complete_allocation_fence()?;
                        let next = freelist.next_in_memory_page().ok_or_else(|| {
                            PagerError::InvalidDatabase(
                                "Freelist empty after trunk load".to_string(),
                            )
                        })?;
                        self.record_ownership(|wal| wal.reserve_pages(next, 1))?;
                        let id = freelist.allocate().ok_or_else(|| {
                            PagerError::InvalidDatabase(
                                "Freelist empty after trunk load".to_string(),
                            )
                        })?;
                        self.allocation_reused
                            .store(true, std::sync::atomic::Ordering::Release);
                        id
                    };
                    ids.push(allocated);
                }
            }
            let remaining = count - ids.len();
            if remaining > 0 {
                let rem_u32 = u32::try_from(remaining)
                    .map_err(|_| PagerError::InvalidDatabase("page count overflow".into()))?;
                let mut header = self.header_write()?;
                let start = header.page_count;
                let end = start
                    .checked_add(rem_u32)
                    .ok_or_else(|| PagerError::InvalidDatabase("page count overflow".into()))?;
                self.record_ownership(|wal| wal.reserve_pages(start, rem_u32))?;
                header.page_count = end;
                *self.header_dirty_lock()? = true;
                ids.extend(start..end);
            }
        }
        let mut pages: Vec<Page> = ids.iter().map(|&id| Page::new(page_type, id)).collect();
        fill(&ids, &mut pages);
        let digests: Vec<(u32, [u8; 32])> = if compute_digests {
            #[cfg(all(feature = "full", not(target_arch = "wasm32")))]
            {
                if pages.len() >= 128 {
                    use rayon::prelude::*;
                    pages
                        .par_iter_mut()
                        .map(|page| {
                            page.update_checksum();
                            (page.page_id(), page.image_digest())
                        })
                        .collect()
                } else {
                    pages
                        .iter_mut()
                        .map(|page| {
                            page.update_checksum();
                            (page.page_id(), page.image_digest())
                        })
                        .collect()
                }
            }
            #[cfg(not(all(feature = "full", not(target_arch = "wasm32"))))]
            {
                pages
                    .iter_mut()
                    .map(|page| {
                        page.update_checksum();
                        (page.page_id(), page.image_digest())
                    })
                    .collect()
            }
        } else {
            #[cfg(all(feature = "full", not(target_arch = "wasm32")))]
            {
                if pages.len() >= 128 {
                    use rayon::prelude::*;
                    pages.par_iter_mut().for_each(|page| {
                        page.update_checksum();
                    });
                } else {
                    for page in &mut pages {
                        page.update_checksum();
                    }
                }
            }
            #[cfg(not(all(feature = "full", not(target_arch = "wasm32"))))]
            {
                for page in &mut pages {
                    page.update_checksum();
                }
            }
            ids.iter().map(|&id| (id, [0u8; 32])).collect()
        };
        let can_stream_direct = bypass_cache
            && page_type != PageType::Header
            && !self.batch_active()?
            && !self.bounded_writeback()?
            && !self
                .staged_pages_active
                .load(std::sync::atomic::Ordering::Acquire)
            && (!self.dwb_enabled || ids.iter().all(|&id| self.wal.unpublished_reservation(id)));
        if can_stream_direct {
            self.record_ownership(|wal| wal.flush_page_ownership())?;
            for &id in &ids {
                self.cache.remove(id);
            }
            let _publication = self
                .superblock_publication
                .lock()
                .map_err(|_| PagerError::LockPoisoned)?;
            let mut file = self.file_write()?;
            self.ensure_writeback_available()?;
            let staged = self
                .staged_pages
                .lock()
                .map_err(|_| PagerError::LockPoisoned)?;
            if staged.is_none() {
                drop(staged);
                let mut refs: Vec<(u32, &Page)> =
                    pages.iter().map(|page| (page.page_id(), page)).collect();
                if !refs.windows(2).all(|w| w[0].0 < w[1].0) {
                    refs.sort_unstable_by_key(|(id, _)| *id);
                }
                let mut scratch = self.unpublished_write_buf.lock();
                let write_res =
                    pager_io::write_unpublished_pages_with_buf(&mut *file, &refs, &mut scratch);
                if self.config.disk_residency && self.config.cache_size < 1024 {
                    scratch.clear();
                    scratch.shrink_to_fit();
                }
                drop(scratch);
                if let Err(err) = write_res {
                    self.writeback_failed
                        .store(true, std::sync::atomic::Ordering::Release);
                    return Err(err.into());
                }
                return Ok(digests);
            }
            drop(staged);
            drop(file);
            drop(_publication);
        }
        for page in pages {
            let pid = page.page_id();
            if let Some(dirty_page) = self.cache.insert_dirty(pid, page) {
                self.write_evicted_dirty_page(dirty_page, Some(pid))?;
            }
        }
        Ok(digests)
    }
    pub fn sync_file_data(&self) -> Result<(), PagerError> {
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Ok(());
        }
        let file = self.file_read()?;
        file.sync_all()?;
        Ok(())
    }
    fn read_free_trunk(&self, trunk_id: u32) -> Result<(Page, Vec<u32>), PagerError> {
        let trunk = self.read_page(trunk_id).map_err(|e| match e {
            PagerError::PageNotFound(_) => {
                PagerError::InvalidDatabase("Freelist trunk missing".to_string())
            }
            other => other,
        })?;
        crate::bail_if!(
            trunk.page_id() != trunk_id,
            PagerError::InvalidDatabase("misdirected freelist trunk".into(),)
        );
        let mut detached = FreeList::new();
        detached
            .load_from_trunk(&trunk)
            .map_err(|e| PagerError::InvalidDatabase(format!("Freelist: {e}")))?;
        let mut pages = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let page_count = self.page_count()?;
        while let Some(id) = detached.allocate() {
            crate::bail_if!(
                id < FIRST_ALLOCATABLE_PAGE || id >= page_count || !seen.insert(id),
                PagerError::InvalidDatabase("invalid freelist trunk page".into(),)
            );
            pages.push(id);
        }
        Ok((trunk, pages))
    }
    fn take_free_page(&self, freelist: &mut FreeList) -> Result<Option<u32>, PagerError> {
        self.complete_allocation_fence()?;
        if self
            .evacuate_to_tail
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(None);
        }
        if let Some(id) = freelist.next_in_memory_page() {
            self.record_ownership(|wal| wal.reserve_pages(id, 1))?;
            let id = freelist
                .allocate()
                .expect("free page checked while allocator is locked");
            self.allocation_reused
                .store(true, std::sync::atomic::Ordering::Release);
            return Ok(Some(id));
        }
        let trunk_id = freelist.trunk_head();
        if trunk_id == 0 {
            return Ok(None);
        }
        let (trunk, pages) = self.read_free_trunk(trunk_id)?;
        let mut journaled = false;
        self.record_ownership(|wal| {
            journaled = wal.has_page_ownership_journal()?;
            Ok(())
        })?;
        if !journaled {
            return self
                .allocate_unjournaled_trunk(freelist, trunk, &pages)
                .map(Some);
        }
        self.record_ownership(|wal| wal.detach_free_pages(&pages))?;
        freelist
            .load_from_trunk(&trunk)
            .map_err(|e| PagerError::InvalidDatabase(format!("Freelist: {}", e)))?;
        freelist.sort_lowest_first_for_allocation();
        let mut header = self.header_write()?;
        header.freelist_head = freelist.trunk_head();
        *self.header_dirty_lock()? = true;
        drop(header);
        self.allocation_fence_pending
            .store(true, std::sync::atomic::Ordering::Release);
        self.complete_allocation_fence()?;
        let next = freelist.next_in_memory_page().ok_or_else(|| {
            PagerError::InvalidDatabase("Freelist empty after trunk load".to_string())
        })?;
        self.record_ownership(|wal| wal.reserve_pages(next, 1))?;
        let id = freelist.allocate().ok_or_else(|| {
            PagerError::InvalidDatabase("Freelist empty after trunk load".to_string())
        })?;
        self.allocation_reused
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(Some(id))
    }
    pub fn reserve_free_pages(&self, max: usize) -> Result<Vec<u32>, PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        let mut taken = Vec::new();
        if self.batch_active()? {
            return Ok(taken);
        }
        let mut freelist = self.freelist_write()?;
        while taken.len() < max {
            let Some(id) = self.take_free_page(&mut freelist)? else {
                break;
            };
            self.cache.remove(id);
            taken.push(id);
        }
        Ok(taken)
    }
    fn allocate_unjournaled_trunk(
        &self,
        freelist: &mut FreeList,
        mut trunk: Page,
        pages: &[u32],
    ) -> Result<u32, PagerError> {
        let id = *pages
            .first()
            .expect("validated trunk includes its own page");
        self.record_ownership(|wal| wal.reserve_pages(id, 1))?;
        if pages.len() > 1 {
            let remaining =
                u32::try_from(pages.len() - 2).expect("a validated trunk fits in one page");
            trunk.content_mut()[4..8].copy_from_slice(&remaining.to_le_bytes());
            trunk.update_checksum();
            self.cache.remove(trunk.page_id());
            self.write_pages_through_dwb(&[(trunk.page_id(), trunk)])?;
            freelist.note_durable_trunk_allocation(remaining);
        } else {
            freelist
                .load_from_trunk(&trunk)
                .map_err(|error| PagerError::InvalidDatabase(error.to_string()))?;
            self.header_write()?.freelist_head = freelist.trunk_head();
            *self.header_dirty_lock()? = true;
            self.allocation_fence_pending
                .store(true, std::sync::atomic::Ordering::Release);
            self.complete_allocation_fence()?;
            assert_eq!(freelist.allocate(), Some(id));
        }
        self.allocation_reused
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(id)
    }
    pub fn reserve_contig_extent(&self, n_pages: u32) -> Result<ExtentId, PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        crate::bail_if!(
            n_pages == 0,
            PagerError::InvalidDatabase(
                "contiguous extent must reserve at least one page".to_string(),
            )
        );
        let start_page = {
            let mut header = self.header_write()?;
            let start = header.page_count;
            let end = header.page_count.checked_add(n_pages).ok_or_else(|| {
                PagerError::InvalidDatabase("contiguous extent page count overflow".to_string())
            })?;
            self.record_ownership(|wal| wal.reserve_pages(start, n_pages))?;
            header.page_count = end;
            *self.header_dirty_lock()? = true;
            start
        };
        for page_id in start_page..start_page + n_pages {
            let mut page = Page::new(PageType::Vector, page_id);
            page.update_checksum();
            if let Some(dirty_page) = self.cache.insert_dirty(page_id, page) {
                self.write_evicted_dirty_page(dirty_page, Some(page_id))?;
            }
        }
        Ok(ExtentId {
            start_page,
            n_pages,
        })
    }
    pub fn free_page(&self, page_id: u32) -> Result<(), PagerError> {
        crate::bail_if!(
            self.batch_active()?,
            PagerError::InvalidDatabase(
                "prepared DWB batches cannot retire published pages".into(),
            )
        );
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        let mut deferred = self
            .deferred_reclamation
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        if deferred.enabled {
            crate::bail_if!(
                page_id < FIRST_ALLOCATABLE_PAGE || page_id >= self.page_count()?,
                PagerError::InvalidDatabase("invalid deferred free page".into(),)
            );
            self.record_ownership(|wal| wal.retire_deferred_page(page_id))?;
            deferred.pending.insert(page_id);
            return Ok(());
        }
        drop(deferred);
        self.record_ownership(|wal| wal.retire_pages(&[page_id]))?;
        self.cache.remove(page_id);
        let mut freelist = self.freelist_write()?;
        freelist.free(page_id);
        *self.header_dirty_lock()? = true;
        self.superblock_slots_synced
            .store(0, std::sync::atomic::Ordering::Release);
        Ok(())
    }
    pub fn enable_deferred_reclamation(&self) -> Result<(), PagerError> {
        if self
            .deferred_reclamation_enabled
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(());
        }
        let _ownership = self.lock_ownership_mutations();
        self.deferred_reclamation
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?
            .enabled = true;
        self.deferred_reclamation_enabled
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }
    pub fn deferred_reclamation_pages(&self) -> Result<(Vec<u32>, Vec<u32>), PagerError> {
        let deferred = self
            .deferred_reclamation
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        Ok((
            deferred.pending.iter().copied().collect(),
            deferred.published.iter().copied().collect(),
        ))
    }
    pub fn restore_deferred_reclamation(&self, pages: &[u32]) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let count = self.page_count()?;
        crate::bail_if!(
            pages
                .iter()
                .any(|id| *id < FIRST_ALLOCATABLE_PAGE || *id >= count),
            PagerError::InvalidDatabase("invalid persisted deferred free page".into(),)
        );
        let mut deferred = self
            .deferred_reclamation
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        deferred.pending.extend(pages);
        deferred.published.extend(pages);
        deferred.held.extend(pages);
        Ok(())
    }
    pub fn hold_pages(&self, pages: &[u32]) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let count = self.page_count()?;
        let mut deferred = self
            .deferred_reclamation
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        let mut seen = std::collections::HashSet::with_capacity(pages.len());
        crate::bail_if!(
            !deferred.enabled
                || pages.iter().any(|id| {
                    *id < FIRST_ALLOCATABLE_PAGE
                        || *id >= count
                        || deferred.pending.contains(id)
                        || !seen.insert(*id)
                }),
            PagerError::InvalidDatabase("invalid held page".into())
        );
        deferred.pending.extend(pages);
        deferred.held.extend(pages);
        Ok(())
    }
    pub fn name_pages(&self, pages: &[u32]) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let mut deferred = self
            .deferred_reclamation
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        for id in pages {
            if deferred.held.remove(id) {
                deferred.pending.remove(id);
                deferred.published.remove(id);
            }
        }
        Ok(())
    }
    pub fn release_pages(&self, pages: &[u32]) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let mut deferred = self
            .deferred_reclamation
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        for id in pages {
            deferred.held.remove(id);
        }
        Ok(())
    }
    pub fn held_pages(&self) -> Result<Vec<u32>, PagerError> {
        let deferred = self
            .deferred_reclamation
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        Ok(deferred.held.iter().copied().collect())
    }
    pub fn complete_deferred_publication(
        &self,
        retained: &[u32],
        released: &[u32],
    ) -> Result<(), PagerError> {
        self.complete_deferred_publication_inner(retained, released, true)
    }
    pub fn complete_deferred_publication_already_retired(
        &self,
        retained: &[u32],
        released: &[u32],
    ) -> Result<(), PagerError> {
        self.complete_deferred_publication_inner(retained, released, false)
    }
    fn complete_deferred_publication_inner(
        &self,
        retained: &[u32],
        released: &[u32],
        record_retirement_wal: bool,
    ) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let mut deferred = self
            .deferred_reclamation
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        if !released.is_empty() {
            self.free_retired_pages_inner(released, record_retirement_wal)?;
        }
        for id in released {
            deferred.pending.remove(id);
        }
        deferred.published = retained.iter().copied().collect();
        Ok(())
    }
    pub fn record_retirement_intent(&self, pages: &[u32]) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        let page_count = self.page_count()?;
        let mut seen = std::collections::HashSet::with_capacity(pages.len());
        crate::bail_if!(
            pages
                .iter()
                .any(|id| *id < FIRST_ALLOCATABLE_PAGE || *id >= page_count || !seen.insert(*id)),
            PagerError::InvalidDatabase("invalid retirement intent".into(),)
        );
        self.record_ownership(|wal| wal.retire_pages(pages))
    }
    pub fn free_retired_pages(&self, pages: &[u32]) -> Result<(), PagerError> {
        self.free_retired_pages_inner(pages, true)
    }
    pub fn free_already_retired_pages(&self, pages: &[u32]) -> Result<(), PagerError> {
        self.free_retired_pages_inner(pages, false)
    }
    fn free_retired_pages_inner(
        &self,
        pages: &[u32],
        record_retirement_wal: bool,
    ) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        let page_count = self.page_count()?;
        crate::bail_if!(
            pages
                .iter()
                .any(|id| *id < FIRST_ALLOCATABLE_PAGE || *id >= page_count),
            PagerError::InvalidDatabase("invalid retired page range".into(),)
        );
        let mut seen = std::collections::HashSet::with_capacity(pages.len());
        crate::bail_if!(
            pages.iter().any(|id| !seen.insert(*id)),
            PagerError::InvalidDatabase("duplicate retired page".into())
        );
        let mut freelist = self.freelist_write()?;
        crate::bail_if!(
            freelist.contains_any(&seen),
            PagerError::InvalidDatabase("retired page is already free".into(),)
        );
        let mut trunk_id = freelist.trunk_head();
        let mut visited = std::collections::HashSet::new();
        while trunk_id != 0 && !seen.is_empty() {
            crate::bail_if!(
                trunk_id < FIRST_ALLOCATABLE_PAGE
                    || trunk_id >= page_count
                    || !visited.insert(trunk_id),
                PagerError::InvalidDatabase("invalid freelist trunk chain".into(),)
            );
            let trunk = self.read_page(trunk_id)?;
            crate::bail_if!(
                trunk.page_id() != trunk_id,
                PagerError::InvalidDatabase("misdirected freelist trunk".into(),)
            );
            let mut loaded = FreeList::new();
            let next = loaded
                .load_from_trunk(&trunk)
                .map_err(|error| PagerError::InvalidDatabase(format!("Freelist: {error}")))?;
            while let Some(id) = loaded.allocate() {
                crate::bail_if!(
                    id < FIRST_ALLOCATABLE_PAGE || id >= page_count,
                    PagerError::InvalidDatabase("invalid free page range".into(),)
                );
                crate::bail_if!(
                    seen.contains(&id),
                    PagerError::InvalidDatabase("retired page is already free".into(),)
                );
            }
            trunk_id = next.unwrap_or(0);
        }
        if record_retirement_wal {
            self.record_ownership(|wal| wal.retire_pages(pages))?;
        }
        for id in pages {
            self.cache.remove(*id);
        }
        freelist.free_batch(pages);
        *self.header_dirty_lock()? = true;
        self.superblock_slots_synced
            .store(0, std::sync::atomic::Ordering::Release);
        Ok(())
    }
    fn pages_not_in_freelist(
        &self,
        pages: &[u32],
        freelist: &FreeList,
        page_count: u32,
    ) -> Result<std::collections::HashSet<u32>, PagerError> {
        let mut remaining = std::collections::HashSet::with_capacity(pages.len());
        crate::bail_if!(
            pages.iter().any(|id| *id < FIRST_ALLOCATABLE_PAGE
                || *id >= page_count
                || !remaining.insert(*id)),
            PagerError::InvalidDatabase("invalid recovery page set".into(),)
        );
        let requested = remaining.clone();
        freelist
            .remove_existing_from(&requested, &mut remaining)
            .map_err(|error| PagerError::InvalidDatabase(format!("Freelist: {error}")))?;
        let mut trunk_id = freelist.trunk_head();
        let mut visited = std::collections::HashSet::new();
        while trunk_id != 0 {
            crate::bail_if!(
                trunk_id < FIRST_ALLOCATABLE_PAGE
                    || trunk_id >= page_count
                    || !visited.insert(trunk_id),
                PagerError::InvalidDatabase("invalid freelist trunk chain".into(),)
            );
            let trunk = self.read_page(trunk_id)?;
            crate::bail_if!(
                trunk.page_id() != trunk_id,
                PagerError::InvalidDatabase("misdirected freelist trunk".into(),)
            );
            let mut loaded = FreeList::new();
            let next = loaded
                .load_from_trunk(&trunk)
                .map_err(|error| PagerError::InvalidDatabase(format!("Freelist: {error}")))?;
            while let Some(id) = loaded.allocate() {
                crate::bail_if!(
                    id < FIRST_ALLOCATABLE_PAGE || id >= page_count,
                    PagerError::InvalidDatabase("invalid free page range".into(),)
                );
                crate::bail_if!(
                    requested.contains(&id) && !remaining.remove(&id),
                    PagerError::InvalidDatabase("duplicate recovery page".into(),)
                );
            }
            trunk_id = next.unwrap_or(0);
        }
        Ok(remaining)
    }
    pub fn recover_unowned_pages(&self, pages: &[u32]) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        let page_count = self.page_count()?;
        let mut freelist = self.freelist_write()?;
        let remaining = self.pages_not_in_freelist(pages, &freelist, page_count)?;
        if !remaining.is_empty() {
            let mut missing: Vec<_> = remaining.into_iter().collect();
            missing.sort_unstable();
            for id in &missing {
                self.cache.remove(*id);
            }
            freelist.free_batch(&missing);
            *self.header_dirty_lock()? = true;
            self.superblock_slots_synced
                .store(0, std::sync::atomic::Ordering::Release);
        }
        Ok(())
    }
    pub fn validate_owned_pages(&self, pages: &[u32]) -> Result<(), PagerError> {
        let page_count = self.page_count()?;
        let freelist = self.freelist_write()?;
        let absent = self.pages_not_in_freelist(pages, &freelist, page_count)?;
        crate::bail_if!(
            absent.len() != pages.len(),
            PagerError::InvalidDatabase("owned recovery page is free".into(),)
        );
        Ok(())
    }
    fn is_clean_on_disk(&self) -> Result<bool, PagerError> {
        Ok(self.cache.dirty_page_ids(1).is_empty()
            && !*self.header_dirty_lock()?
            && !self.freelist_write()?.is_dirty()
            && !self
                .allocation_reused
                .load(std::sync::atomic::Ordering::Acquire))
    }
    pub fn sync_recovered_allocator(&self) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let result = (|| {
            if !self.is_clean_on_disk()? {
                self.sync()?;
            }
            let _publication = self
                .superblock_publication
                .lock()
                .map_err(|_| PagerError::LockPoisoned)?;
            let synced = self
                .superblock_slots_synced
                .load(std::sync::atomic::Ordering::Acquire) as usize;
            let remaining = reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT.saturating_sub(synced);
            if remaining > 0 {
                let header = self.header_read()?.clone();
                for _ in 0..remaining {
                    self.commit_superblock_locked(|image| {
                        reddb_file::encode_database_header(image, &header)
                            .map_err(|error| PagerError::InvalidDatabase(error.to_string()))
                    })?;
                }
                self.superblock_slots_synced.store(
                    reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT as u8,
                    std::sync::atomic::Ordering::Release,
                );
            }
            Ok(())
        })();
        if result.is_err() {
            self.superblock_slots_synced
                .store(0, std::sync::atomic::Ordering::Release);
            self.writeback_failed
                .store(true, std::sync::atomic::Ordering::Release);
        }
        result
    }
    pub fn free_page_count(&self) -> Result<u32, PagerError> {
        Ok(self.freelist_write()?.total_free())
    }
    pub fn free_page_count_now(&self) -> Option<u32> {
        Some(self.freelist.try_read().ok()?.total_free())
    }
    pub fn has_free_pages(&self) -> Result<bool, PagerError> {
        Ok(!self.freelist_write()?.is_empty())
    }
    pub fn header(&self) -> Result<DatabaseHeader, PagerError> {
        Ok(self.header_read()?.clone())
    }
    pub fn physical_header(&self) -> Result<PhysicalFileHeader, PagerError> {
        Ok(self.header_read()?.physical)
    }
    pub fn update_physical_header(&self, physical: PhysicalFileHeader) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        let mut header = self.header_write()?;
        header.physical = physical;
        *self.header_dirty_lock()? = true;
        Ok(())
    }
    pub fn page_count(&self) -> Result<u32, PagerError> {
        Ok(self.header_read()?.page_count)
    }
    pub fn flush(&self) -> Result<(), PagerError> {
        let _ = self.flush_returning_synced()?;
        Ok(())
    }
    fn flush_returning_synced(&self) -> Result<bool, PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Ok(false);
        }
        let trunks = {
            let mut freelist = self.freelist_write()?;
            if freelist.is_dirty() {
                let mut header = self.header_write()?;
                let trunks = freelist.flush_to_trunks(0, || {
                    let id = header.page_count;
                    header.page_count += 1;
                    id
                });
                header.freelist_head = freelist.trunk_head();
                *self.header_dirty_lock()? = true;
                freelist.mark_clean();
                trunks
            } else {
                Vec::new()
            }
        };
        let mut synced_after_writes = false;
        let batch_active = self.batch_active()?;
        let mut dirty_pages = Vec::new();
        if !trunks.is_empty() && !batch_active {
            let write_res = (|| -> Result<(), PagerError> {
                let mut file = self.file_write()?;
                for trunk in &trunks {
                    pager_io::write_page(&mut *file, trunk.page_id(), trunk)?;
                }
                file.sync_all()?;
                Ok(())
            })();
            if let Err(err) = write_res {
                self.writeback_failed
                    .store(true, std::sync::atomic::Ordering::Release);
                return Err(err);
            }
            for trunk in trunks {
                self.cache.remove(trunk.page_id());
            }
            synced_after_writes = true;
        } else {
            for trunk in trunks {
                let page_id = trunk.page_id();
                if let Some(evicted) = self.cache.insert_dirty(page_id, trunk) {
                    dirty_pages.push((evicted.page_id(), evicted));
                }
            }
        }
        if !dirty_pages.is_empty() {
            synced_after_writes = false;
        }
        for batch in dirty_pages.chunks(Self::FLUSH_BATCH_PAGES) {
            self.write_dirty_page_batch(batch)?;
        }
        self.evictions_written.fetch_add(
            dirty_pages.len() as u64,
            std::sync::atomic::Ordering::SeqCst,
        );
        drop(dirty_pages);
        if self.write_cached_pages(usize::MAX)? != 0 {
            synced_after_writes = false;
        }
        if !batch_active && *self.header_dirty_lock()? {
            self.write_header()?;
            synced_after_writes = true;
        }
        Ok(synced_after_writes)
    }
    const FLUSH_BATCH_PAGES: usize = 256;
    fn write_cached_pages(&self, max: usize) -> Result<usize, PagerError> {
        let mut page_ids = self.cache.dirty_page_ids(max);
        page_ids.sort_unstable();
        let mut written = 0;
        if self.bounded_writeback()? {
            for id in page_ids {
                if let Some(page) = self.cache.flush_dirty_page(id) {
                    self.write_dirty_page_batch(&[(id, page)])?;
                    written += 1;
                }
            }
        } else {
            for ids in page_ids.chunks(Self::FLUSH_BATCH_PAGES) {
                let pages = self.cache.flush_dirty_pages(ids);
                self.write_dirty_page_batch(&pages)?;
                written += pages.len();
            }
        }
        Ok(written)
    }
    fn write_dirty_page_batch(&self, pages: &[(u32, Page)]) -> Result<(), PagerError> {
        if pages.is_empty() {
            return Ok(());
        }
        let result = (|| {
            let max_lsn = pages
                .iter()
                .filter_map(|(_, page)| page.header().ok().map(|header| header.lsn))
                .max()
                .unwrap_or(0);
            if max_lsn > 0 {
                self.wal.flush_until(max_lsn)?;
            }
            self.write_pages_through_dwb(pages)
        })();
        if result.is_err() {
            self.writeback_failed
                .store(true, std::sync::atomic::Ordering::Release);
            for (page_id, _) in pages {
                self.cache.mark_dirty(*page_id);
            }
        }
        result
    }
    pub fn sync(&self) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let mut synced = self.flush_returning_synced()?;
        if self
            .allocation_reused
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            if let Err(error) = self.write_header_and_sync() {
                self.allocation_reused
                    .store(true, std::sync::atomic::Ordering::Release);
                return Err(error);
            }
            synced = true;
        }
        if !synced {
            if let Err(error) = self.file_write()?.sync_all() {
                self.writeback_failed
                    .store(true, std::sync::atomic::Ordering::Release);
                return Err(error.into());
            }
        }
        Ok(())
    }
    pub fn sort_in_memory_freelist_lowest_first(&self) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let mut freelist = self.freelist_write()?;
        freelist.sort_lowest_first_for_allocation();
        Ok(())
    }
    pub fn evacuate_to_tail_guard(&self) -> EvacuateToTailGuard<'_> {
        self.evacuate_to_tail
            .store(true, std::sync::atomic::Ordering::Release);
        EvacuateToTailGuard(&self.evacuate_to_tail)
    }
    pub fn truncate_trailing_free_pages(&self) -> Result<u32, PagerError> {
        self.truncate_trailing_free_pages_inner(false)
    }
    pub fn consolidate_and_truncate_free_pages(&self) -> Result<u32, PagerError> {
        self.truncate_trailing_free_pages_inner(true)
    }
    fn truncate_trailing_free_pages_inner(
        &self,
        consolidate_trunks: bool,
    ) -> Result<u32, PagerError> {
        self.ensure_writeback_available()?;
        if self.config.read_only || self.batch_active()? {
            return Ok(0);
        }
        if !self.is_clean_on_disk()? {
            self.sync()?;
        }
        let _ownership = self.lock_ownership_mutations();
        let old_page_count = self.header_read()?.page_count;
        if old_page_count <= FIRST_ALLOCATABLE_PAGE {
            return Ok(0);
        }
        let mut inspected = {
            let fl = self.freelist_write()?;
            if fl.is_empty() {
                return Ok(0);
            }
            fl.clone()
        };
        let in_memory_before = inspected.in_memory_count();
        let reclaimed_trunks = inspected
            .merge_all_trunks(|id| self.read_page(id).ok())
            .map_err(|e| {
                PagerError::InvalidDatabase(format!("Freelist merge during vacuum: {e}"))
            })?;
        let new_page_count =
            inspected.drain_contiguous_tail(old_page_count, FIRST_ALLOCATABLE_PAGE);
        let exact_total_free = inspected.total_free();
        let needs_consolidate =
            consolidate_trunks && (reclaimed_trunks.len() > 1 || in_memory_before > 0);
        if new_page_count >= old_page_count && !needs_consolidate {
            self.freelist_write()?
                .set_known_total_free(exact_total_free);
            return Ok(0);
        }
        let mut overflow_alloc = false;
        let trunks = inspected.flush_to_trunks_avoiding(0, &reclaimed_trunks, || {
            overflow_alloc = true;
            new_page_count
        });
        crate::bail_if!(
            overflow_alloc,
            PagerError::InvalidDatabase(
                "freelist trunk unexpectedly extended truncated tail".into(),
            )
        );
        inspected.mark_clean();
        let trunk_pairs: Vec<(u32, Page)> = trunks
            .into_iter()
            .map(|page| (page.page_id(), page))
            .collect();
        if !trunk_pairs.is_empty() {
            let overwrites_live_trunk = trunk_pairs
                .iter()
                .any(|(id, _)| reclaimed_trunks.contains(id));
            if !overwrites_live_trunk {
                let write_res = (|| -> Result<(), PagerError> {
                    let mut file = self.file_write()?;
                    for (page_id, page) in &trunk_pairs {
                        pager_io::write_page(&mut *file, *page_id, page)?;
                    }
                    file.sync_all()?;
                    Ok(())
                })();
                if let Err(err) = write_res {
                    self.writeback_failed
                        .store(true, std::sync::atomic::Ordering::Release);
                    return Err(err);
                }
            } else {
                self.write_dirty_page_batch(&trunk_pairs)?;
            }
            for (page_id, _) in &trunk_pairs {
                self.cache.remove(*page_id);
            }
        }
        let updated_header = {
            let mut header = self.header_write()?;
            header.page_count = new_page_count;
            header.freelist_head = inspected.trunk_head();
            *self.header_dirty_lock()? = false;
            *self.freelist_write()? = inspected;
            header.clone()
        };
        {
            let _publication = self
                .superblock_publication
                .lock()
                .map_err(|_| PagerError::LockPoisoned)?;
            for _ in 0..reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
                self.commit_superblock_locked(|image| {
                    reddb_file::encode_database_header(image, &updated_header)
                        .map_err(|error| PagerError::InvalidDatabase(error.to_string()))
                })?;
            }
            self.superblock_slots_synced.store(
                reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT as u8,
                std::sync::atomic::Ordering::Release,
            );
        }
        if new_page_count < old_page_count {
            for page_id in new_page_count..old_page_count {
                self.cache.remove(page_id);
            }
            let new_len = u64::from(new_page_count) * PAGE_SIZE as u64;
            {
                let file = self.file_write()?;
                file.set_len(new_len)?;
                file.sync_all()?;
            }
        }
        Ok(old_page_count - new_page_count)
    }
    pub fn cache_stats(&self) -> super::page_cache::CacheStats {
        self.cache.stats()
    }
    pub fn cache_len(&self) -> usize {
        self.cache.len()
            + if self.config.read_only {
                self.read_only_recovery
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .len()
            } else {
                0
            }
    }
    pub fn page_is_cached(&self, page_id: u32) -> bool {
        self.cache.contains_now(page_id)
    }
    pub fn cache_capacity(&self) -> usize {
        self.cache.capacity()
    }
    pub fn retarget_cache(&self, pages: usize) {
        if let Some(_ownership) = self.ownership_mutations.try_lock() {
            self.cache.retarget(pages);
        }
    }
    pub fn cache_target(&self) -> usize {
        self.cache.target()
    }
    pub fn dirty_page_count(&self) -> usize {
        self.cache.dirty_count()
    }
    pub fn dirty_fraction(&self) -> f64 {
        let capacity = self.cache.target().max(1) as f64;
        (self.cache.dirty_count() as f64 / capacity).min(1.0)
    }
    pub fn flush_some_dirty(&self, max: usize) -> Result<usize, PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only || max == 0 || self.batch_active()? {
            return Ok(0);
        }
        let count = self.write_cached_pages(max)?;
        if count != 0 {
            if let Err(error) = self.file_write()?.sync_data() {
                self.writeback_failed
                    .store(true, std::sync::atomic::Ordering::Release);
                return Err(error.into());
            }
        }
        Ok(count)
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn into_inner(self) -> F {
        self.file
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
    pub fn is_read_only(&self) -> bool {
        self.config.read_only
    }
    pub fn hot_page_ids(&self, max_pages: usize) -> Vec<u32> {
        let total_pages = self.page_count().unwrap_or(0);
        if total_pages <= FIRST_ALLOCATABLE_PAGE || max_pages == 0 {
            return Vec::new();
        }
        let mut ids = self
            .cache
            .hot_page_ids(max_pages.saturating_add(FIRST_ALLOCATABLE_PAGE as usize));
        ids.retain(|&id| id >= FIRST_ALLOCATABLE_PAGE && id < total_pages);
        if ids.len() > max_pages {
            ids.truncate(max_pages);
        }
        ids
    }
    pub fn install_prewarmed_page(&self, page_id: u32, raw_bytes: [u8; PAGE_SIZE]) -> bool {
        let total_pages = self.page_count().unwrap_or(0);
        if page_id < FIRST_ALLOCATABLE_PAGE || page_id >= total_pages {
            return false;
        }
        if self.config.read_only {
            let shadowed = self
                .read_only_recovery
                .read()
                .map(|overlay| overlay.contains_key(&page_id))
                .unwrap_or(true);
            if shadowed {
                return false;
            }
        }
        let Ok(page) = pager_io::check_page(
            Page::from_bytes(raw_bytes),
            page_id,
            self.config.verify_checksums,
        ) else {
            return false;
        };
        if self.config.verify_checksums && page.lsn() != 0 {
            let Ok(checkpoint_lsn) = self.header_read().map(|h| h.checkpoint_lsn) else {
                return false;
            };
            if self
                .wal
                .validate_page_lsn(page.lsn(), checkpoint_lsn)
                .is_err()
            {
                return false;
            }
        }
        self.cache.insert_prewarmed(page_id, page)
    }
    pub fn file_size(&self) -> Result<u64, PagerError> {
        let file = self.file_read()?;
        Ok(file.file_len()?)
    }
    fn clear_dwb_zone(&self) -> Result<(), PagerError> {
        let mut file = self.file_write()?;
        Ok(pager_io::clear_dwb_zone(&mut *file)?)
    }
    pub fn manifest_reference(&self) -> Result<reddb_file::page_proof::PageReference, PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let (_, image) = self.newest_superblock()?;
        reddb_file::file_format::database_header_manifest_reference(&image)
            .map_err(|err| PagerError::InvalidDatabase(err.to_string()))
    }
    pub fn manifest_page_id(&self) -> Result<u32, PagerError> {
        let reference = self.manifest_reference()?;
        Ok(if reference.page_id == 0 {
            1
        } else {
            reference.page_id
        })
    }
    pub fn read_manifest_page(&self) -> Result<Page, PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let root = self.manifest_page_id()?;
        self.read_page(root)
            .map_err(|_| PagerError::ManifestZoneCorrupt(self.path.clone()))
    }
    pub fn publish_manifest_reference(
        &self,
        reference: reddb_file::page_proof::PageReference,
    ) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        crate::bail_if!(
            reference.page_id < FIRST_ALLOCATABLE_PAGE
                || reference.page_id >= self.page_count()?
                || reference.digest == [0; 32]
                || self.header_read()?.required_capabilities
                    & reddb_file::FILE_CAPABILITY_CATALOG_ROOT
                    == 0,
            PagerError::InvalidDatabase("invalid catalog generation publication".into(),)
        );
        let header = self.header_read()?.clone();
        self.wal.generation_published();
        let _publication = self
            .superblock_publication
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        let result = (|| {
            for _ in 0..reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
                self.commit_superblock_locked(|image| {
                    reddb_file::encode_database_header(image, &header)
                        .map_err(|err| PagerError::InvalidDatabase(err.to_string()))?;
                    reddb_file::file_format::set_database_header_manifest_reference(
                        image, reference,
                    )
                    .map_err(|err| PagerError::InvalidDatabase(err.to_string()))
                })?;
            }
            *self.header_dirty_lock()? = false;
            self.superblock_slots_synced.store(
                reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT as u8,
                std::sync::atomic::Ordering::Release,
            );
            Ok(())
        })();
        if result.is_err() {
            self.superblock_slots_synced
                .store(0, std::sync::atomic::Ordering::Release);
            self.writeback_failed
                .store(true, std::sync::atomic::Ordering::Release);
        }
        result
    }
    fn write_pages_through_dwb(&self, pages: &[(u32, Page)]) -> Result<(), PagerError> {
        crate::bail_if!(self.config.read_only, PagerError::ReadOnly);
        self.record_ownership(|wal| wal.flush_page_ownership())?;
        let _publication = self
            .superblock_publication
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        let mut file = self.file_write()?;
        self.ensure_writeback_available()?;
        let result: Result<(), PagerError> = (|| {
            let mut staged = self
                .staged_pages
                .lock()
                .map_err(|_| PagerError::LockPoisoned)?;
            if let Some(batch) = staged.as_mut() {
                for (id, page) in pages {
                    batch.stage(&mut *file, *id, page)?;
                }
                Ok(())
            } else if self.dwb_enabled {
                let mut guarded: Vec<(u32, &Page)> = Vec::new();
                let mut direct = Vec::new();
                for (id, page) in pages {
                    if page.page_type().ok() != Some(PageType::Header)
                        && (self.wal.unpublished_reservation(*id)
                            || self.wal.unpublished_overwrite(*id))
                    {
                        direct.push((*id, page));
                    } else {
                        guarded.push((*id, page));
                    }
                }
                {
                    let mut scratch = self.unpublished_write_buf.lock();
                    pager_io::write_unpublished_pages_with_buf(&mut *file, &direct, &mut scratch)?;
                    if self.config.disk_residency && self.config.cache_size < 1024 {
                        scratch.clear();
                        scratch.shrink_to_fit();
                    }
                }
                Ok(pager_io::write_pages(&mut *file, &guarded, true)?)
            } else {
                Ok(pager_io::write_pages(&mut *file, pages, false)?)
            }
        })();
        if result.is_err() {
            self.writeback_failed
                .store(true, std::sync::atomic::Ordering::Release);
        }
        result
    }
    fn recover_from_dwb_with_superblock(
        &self,
        image: &[u8; SUPERBLOCK_SLOT_SIZE],
        header: &DatabaseHeader,
    ) -> Result<bool, PagerError> {
        let mut file = self.file_write()?;
        crate::bail_if!(
            !self.config.read_only
                && !self.dwb_enabled
                && pager_io::header_requires_dwb_publication(header),
            PagerError::InvalidDatabase(
                "DWB generation authority requires protected page writes".into(),
            )
        );
        if self.config.read_only {
            for (id, page) in pager_io::read_dwb_pages_with_superblock(&mut *file, image, header)? {
                self.install_read_only_page(id, page)?;
            }
            return Ok(false);
        }
        Ok(pager_io::recover_from_dwb_with_superblock(
            &mut *file, image, header,
        )?)
    }
    pub fn restore_read_only_page(&self, page_id: u32, page: Page) -> Result<(), PagerError> {
        crate::bail_if!(
            !self.config.read_only || page_id == 0 || page.page_id() != page_id,
            PagerError::InvalidDatabase("invalid read-only recovery image".into(),)
        );
        page.verify_checksum()?;
        self.install_read_only_page(page_id, page)
    }
    fn install_read_only_page(&self, page_id: u32, page: Page) -> Result<(), PagerError> {
        let mut images = self
            .read_only_recovery
            .write()
            .map_err(|_| PagerError::LockPoisoned)?;
        let limit = self
            .config
            .cache_size
            .max(pager_io::DWB_MAX_PAGES_PER_FRAME);
        crate::bail_if!(
            images.len() >= limit && !images.contains_key(&page_id),
            PagerError::InvalidDatabase("read-only recovery exceeds the page cache budget".into(),)
        );
        images.insert(page_id, page);
        Ok(())
    }
    fn complete_allocation_fence(&self) -> Result<(), PagerError> {
        if self
            .allocation_fence_pending
            .load(std::sync::atomic::Ordering::Acquire)
        {
            let allocator = self.header_read()?.clone();
            for _ in 0..reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
                self.commit_superblock(|image| {
                    use reddb_file::file_format as format;
                    format::set_database_header_page_count(image, allocator.page_count)
                        .and_then(|()| {
                            format::set_database_header_freelist_head(
                                image,
                                allocator.freelist_head,
                            )
                        })
                        .map_err(|error| PagerError::InvalidDatabase(error.to_string()))
                })?;
            }
            self.allocation_fence_pending
                .store(false, std::sync::atomic::Ordering::Release);
        }
        Ok(())
    }
    pub fn write_header_and_sync(&self) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.write_header()
    }
    pub fn set_checkpoint_in_progress(
        &self,
        in_progress: bool,
        target_lsn: u64,
    ) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let mut header = self.header_write()?;
        header.checkpoint_in_progress = in_progress;
        header.checkpoint_target_lsn = target_lsn;
        *self.header_dirty_lock()? = true;
        drop(header);
        self.write_header_and_sync()
    }
    pub fn complete_checkpoint(&self, lsn: u64) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let mut header = self.header_write()?;
        header.checkpoint_lsn = lsn;
        header.checkpoint_in_progress = false;
        header.checkpoint_target_lsn = 0;
        *self.header_dirty_lock()? = true;
        drop(header);
        self.write_header_and_sync()
    }
}

#[cfg(test)]
mod integrity_guidance_tests {
    use super::PagerError;
    use std::path::PathBuf;
    #[test]
    fn damaged_paged_zones_recommend_preserving_files_and_a_verified_backup() {
        for error in [
            PagerError::SuperblockZoneUnrecoverable(PathBuf::from("data.rdb")),
            PagerError::ManifestZoneCorrupt(PathBuf::from("data.rdb")),
            PagerError::DwbZoneCorrupt(PathBuf::from("data.rdb")),
        ] {
            let message = error.to_string();
            assert!(message.contains("Preserve the database"));
            assert!(message.contains("verified backup"));
            assert!(!message.contains("salvage"));
            assert!(!message.contains("SCRUB"));
        }
    }
}

#[cfg(test)]
mod positional_io_tests {
    use super::*;
    use std::io::{self, SeekFrom};
    fn pattern_page(page_id: u32, generation: u64) -> Page {
        let mut page = Page::new(PageType::BTreeLeaf, page_id);
        let content = page.content_mut();
        for (idx, chunk) in content.chunks_exact_mut(8).enumerate() {
            let word = (u64::from(page_id) << 32)
                ^ generation.wrapping_mul(0x9E37_79B9_7F4A_7C15)
                ^ (idx as u64).wrapping_mul(0x517C_C1B7_2722_0A95);
            chunk.copy_from_slice(&word.to_le_bytes());
        }
        page
    }
    fn verify_pattern_page(page: &Page, page_id: u32, generation: u64) {
        assert_eq!(page.page_id(), page_id);
        page.verify_checksum()
            .expect("CRC32 checksum must remain valid");
        let content = page.content();
        for (idx, chunk) in content.chunks_exact(8).enumerate() {
            let expected = (u64::from(page_id) << 32)
                ^ generation.wrapping_mul(0x9E37_79B9_7F4A_7C15)
                ^ (idx as u64).wrapping_mul(0x517C_C1B7_2722_0A95);
            assert_eq!(
                chunk,
                &expected.to_le_bytes(),
                "payload corruption on page {page_id} word {idx}"
            );
        }
    }
    #[cfg(not(target_arch = "wasm32"))]
    struct TempFileGuard(PathBuf);
    #[cfg(not(target_arch = "wasm32"))]
    impl TempFileGuard {
        fn new(label: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "reddb-pager-{label}-{}-{n}.rdb",
                std::process::id()
            ));
            let _ = std::fs::remove_file(&path);
            Self(path)
        }
    }
    #[cfg(not(target_arch = "wasm32"))]
    impl Drop for TempFileGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn concurrent_cold_page_reads_succeed_across_threads_with_crc_verification() {
        use reddb_file::{OpenMode, StdVfs, Vfs};
        use std::sync::{Arc, Barrier};
        const NUM_PAGES: usize = 240;
        const THREADS: usize = 8;
        const READS_PER_THREAD: usize = 600;
        let guard = TempFileGuard::new("concurrent-cold-reads");
        let vfs = StdVfs;
        let page_ids: Vec<u32> = {
            let file = vfs.open(&guard.0, OpenMode::create_keep()).expect("");
            let pager = Pager::open_owned(
                file,
                guard.0.clone(),
                PagerConfig {
                    cache_size: 64,
                    ..Default::default()
                },
                NoWal,
                true,
            )
            .expect("");
            let mut ids = Vec::with_capacity(NUM_PAGES);
            for _ in 0..NUM_PAGES {
                let allocated = pager.allocate_page(PageType::BTreeLeaf).expect("");
                let id = allocated.page_id();
                pager.write_page(id, pattern_page(id, 1)).expect("");
                ids.push(id);
            }
            pager.sync().expect("");
            ids
        };
        let file = vfs.open(&guard.0, OpenMode::read_only()).expect("");
        #[cfg(any(unix, windows))]
        {
            let mut probe = [0u8; PAGE_SIZE];
            assert!(matches!(file.read_exact_at(0, &mut probe), Some(Ok(()))));
        }
        let pager = Arc::new(
            Pager::open_owned(
                file,
                guard.0.clone(),
                PagerConfig {
                    cache_size: 4,
                    read_only: true,
                    verify_checksums: true,
                    double_write: false,
                    ..Default::default()
                },
                NoWal,
                false,
            )
            .expect(""),
        );
        let page_ids = Arc::new(page_ids);
        let barrier = Arc::new(Barrier::new(THREADS));
        let mut handles = Vec::with_capacity(THREADS);
        for tid in 0..THREADS {
            let pager = Arc::clone(&pager);
            let page_ids = Arc::clone(&page_ids);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let mut rng = (tid as u64 + 1).wrapping_mul(0xD1B5_4A32_D192_ED03);
                barrier.wait();
                for step in 0..READS_PER_THREAD {
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    let page_id = page_ids[(rng as usize) % page_ids.len()];
                    if step % 5 == 0 {
                        let page = pager.read_page_no_checksum(page_id).expect("");
                        verify_pattern_page(&page, page_id, 1);
                    } else {
                        let page = pager.read_page(page_id).expect("");
                        verify_pattern_page(&page, page_id, 1);
                    }
                }
            }));
        }
        for handle in handles {
            handle.join().expect("");
        }
    }
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn concurrent_cold_reads_alongside_writes_and_sync_remain_consistent() {
        use reddb_file::{OpenMode, StdVfs, Vfs};
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc, Barrier,
        };
        const INITIAL_PAGES: usize = 200;
        const READER_THREADS: usize = 6;
        const WRITER_ROUNDS: u64 = 16;
        const NEW_PAGES_PER_ROUND: usize = 4;
        let guard = TempFileGuard::new("concurrent-reads-and-writes");
        let vfs = StdVfs;
        let file = vfs.open(&guard.0, OpenMode::create_keep()).expect("");
        let pager = Arc::new(
            Pager::open_owned(
                file,
                guard.0.clone(),
                PagerConfig {
                    cache_size: 8,
                    double_write: true,
                    verify_checksums: true,
                    ..Default::default()
                },
                NoWal,
                true,
            )
            .expect(""),
        );
        let mut committed_ids = Vec::with_capacity(INITIAL_PAGES);
        for _ in 0..INITIAL_PAGES {
            let id = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("")
                .page_id();
            pager.write_page(id, pattern_page(id, 42)).expect("");
            committed_ids.push(id);
        }
        pager.sync().expect("");
        let committed_ids = Arc::new(committed_ids);
        let done = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(READER_THREADS + 1));
        let mut readers = Vec::with_capacity(READER_THREADS);
        for tid in 0..READER_THREADS {
            let pager = Arc::clone(&pager);
            let committed_ids = Arc::clone(&committed_ids);
            let done = Arc::clone(&done);
            let barrier = Arc::clone(&barrier);
            readers.push(std::thread::spawn(move || {
                let mut rng = (tid as u64 + 17).wrapping_mul(0x94D0_49BB_1331_11EB);
                let mut reads = 0usize;
                barrier.wait();
                while !done.load(Ordering::Acquire) || reads < 150 {
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    let page_id = committed_ids[(rng as usize) % committed_ids.len()];
                    let page = pager.read_page(page_id).expect("");
                    verify_pattern_page(&page, page_id, 42);
                    reads += 1;
                }
            }));
        }
        barrier.wait();
        let mut written_new = Vec::new();
        for round in 1..=WRITER_ROUNDS {
            for _ in 0..NEW_PAGES_PER_ROUND {
                let id = pager
                    .allocate_page(PageType::BTreeLeaf)
                    .expect("")
                    .page_id();
                pager
                    .write_page(id, pattern_page(id, 100 + round))
                    .expect("");
                written_new.push((id, 100 + round));
            }
            if round % 4 == 0 {
                pager.sync().expect("");
            }
        }
        pager.sync().expect("");
        done.store(true, Ordering::Release);
        for handle in readers {
            handle.join().expect("");
        }
        for (id, generation) in written_new {
            let page = pager.read_page(id).expect("");
            verify_pattern_page(&page, id, generation);
        }
    }
    #[derive(Default)]
    struct FallbackMemoryFile {
        bytes: std::cell::RefCell<Vec<u8>>,
        position: u64,
    }
    impl VfsFile for FallbackMemoryFile {
        fn try_clone(&self) -> io::Result<Self> {
            Err(io::ErrorKind::Unsupported.into())
        }
        fn file_len(&self) -> io::Result<u64> {
            Ok(self.bytes.borrow().len() as u64)
        }
        fn set_len(&self, len: u64) -> io::Result<()> {
            let len = usize::try_from(len).map_err(|_| io::ErrorKind::InvalidInput)?;
            self.bytes.borrow_mut().resize(len, 0);
            Ok(())
        }
        fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
            let start = usize::try_from(self.position).map_err(|_| io::ErrorKind::InvalidInput)?;
            let mut bytes = self.bytes.borrow_mut();
            if bytes.len() < start + buf.len() {
                bytes.resize(start + buf.len(), 0);
            }
            bytes[start..start + buf.len()].copy_from_slice(buf);
            self.position += buf.len() as u64;
            Ok(())
        }
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let start = usize::try_from(self.position).map_err(|_| io::ErrorKind::InvalidInput)?;
            let bytes = self.bytes.borrow();
            let avail = bytes.len().saturating_sub(start).min(buf.len());
            if avail > 0 {
                buf[..avail].copy_from_slice(&bytes[start..start + avail]);
            }
            self.position += avail as u64;
            Ok(avail)
        }
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.position = match pos {
                SeekFrom::Start(offset) => Some(offset),
                SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
                SeekFrom::End(offset) => self.file_len()?.checked_add_signed(offset),
            }
            .ok_or(io::ErrorKind::InvalidInput)?;
            Ok(self.position)
        }
        fn sync_all(&self) -> io::Result<()> {
            Ok(())
        }
    }
    #[test]
    fn non_positional_vfs_backend_falls_back_cleanly_to_exclusive_reads() {
        let mem = FallbackMemoryFile::default();
        let mut probe = [0u8; 16];
        assert!(mem.read_exact_at(0, &mut probe).is_none());
        let pager = Pager::open_owned(
            mem,
            PathBuf::from("fallback.rdb"),
            PagerConfig {
                cache_size: 2,
                ..Default::default()
            },
            NoWal,
            true,
        )
        .expect("");
        let mut ids = Vec::new();
        for _ in 0..16 {
            let id = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("")
                .page_id();
            pager.write_page(id, pattern_page(id, 7)).expect("");
            ids.push(id);
        }
        pager.sync().expect("");
        let raw = pager.into_inner();
        let reopened = Pager::open_owned(
            raw,
            PathBuf::from("fallback.rdb"),
            PagerConfig {
                cache_size: 2,
                read_only: true,
                double_write: false,
                ..Default::default()
            },
            NoWal,
            false,
        )
        .expect("");
        for &id in &ids {
            let verified = reopened.read_page(id).expect("");
            verify_pattern_page(&verified, id, 7);
            let raw_page = reopened.read_page_no_checksum(id).expect("");
            verify_pattern_page(&raw_page, id, 7);
        }
    }
    #[test]
    fn b114b_direct_stream_overflow_batch_and_prewrite_reopen_parity() {
        use crate::storage::btree::{value_layout, BTree};
        use std::collections::HashSet;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        #[derive(Default)]
        struct TrackingWalState {
            reserved: HashSet<u32>,
            max_reserve_batch: u32,
            reserve_calls: usize,
            flushes: usize,
        }
        #[derive(Clone, Default)]
        struct TrackingOwnershipWal {
            state: Arc<parking_lot::Mutex<TrackingWalState>>,
            published: Arc<AtomicUsize>,
        }
        impl WalBarrier for TrackingOwnershipWal {
            fn flush_until(&self, _lsn: u64) -> std::io::Result<()> {
                Ok(())
            }
            fn reserve_pages(&self, start: u32, count: u32) -> std::io::Result<()> {
                let mut st = self.state.lock();
                st.reserve_calls += 1;
                st.max_reserve_batch = st.max_reserve_batch.max(count);
                for id in start..start + count {
                    st.reserved.insert(id);
                }
                Ok(())
            }
            fn flush_page_ownership(&self) -> std::io::Result<()> {
                self.state.lock().flushes += 1;
                Ok(())
            }
            fn unpublished_reservation(&self, page_id: u32) -> bool {
                self.published.load(Ordering::Acquire) == 0
                    && self.state.lock().reserved.contains(&page_id)
            }
        }
        let wal = TrackingOwnershipWal::default();
        let mem = FallbackMemoryFile::default();
        let pager = Arc::new(
            Pager::open_owned(
                mem,
                PathBuf::from("b114b.rdb"),
                PagerConfig {
                    cache_size: 256,
                    read_only: false,
                    double_write: true,
                    ..Default::default()
                },
                wal.clone(),
                true,
            )
            .expect("open pager"),
        );
        pager
            .enable_deferred_reclamation()
            .expect("enable deferred reclamation");
        let make_payload = |idx: usize, len: usize| -> Vec<u8> {
            let mut out = vec![0u8; len];
            let mut state = (idx as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0xfeed_face;
            for byte in &mut out {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *byte = (state & 0xFF) as u8;
            }
            out
        };
        let tree = BTree::new_verified(Arc::clone(&pager)).expect("verified btree");
        let mut batch1: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(260);
        for i in 0..260usize {
            let key = (i as u64).to_be_bytes().to_vec();
            let val = if i % 25 == 0 {
                make_payload(i, 128)
            } else if i % 40 == 1 {
                make_payload(i, 40 * 1024)
            } else {
                make_payload(i, 8 * 1024)
            };
            batch1.push((key, val));
        }
        tree.bulk_insert_sorted(&batch1)
            .expect("bulk_insert_sorted with direct-stream overflow");
        {
            let st = wal.state.lock();
            assert!(
                st.max_reserve_batch >= 100,
                "expected batched contiguous reserve_pages (>= 100), got max_batch={}",
                st.max_reserve_batch
            );
            assert!(
                st.flushes >= 1,
                "expected flush_page_ownership barrier before direct-stream overflow write"
            );
        }
        let dirty_after_bulk = pager.cache.dirty_count();
        assert!(
            dirty_after_bulk < 64,
            "streamed overflow pages must bypass PageCache (dirty_count={dirty_after_bulk})"
        );
        let mut batch2: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(120);
        for i in 260..380usize {
            let key = (i as u64).to_be_bytes().to_vec();
            let val = if i % 15 == 0 {
                make_payload(i, 200)
            } else {
                make_payload(i, 8 * 1024)
            };
            batch2.push((key, val));
        }
        let val_refs: Vec<&[u8]> = batch2.iter().map(|(_, v)| v.as_slice()).collect();
        let prewritten = value_layout::prewrite_overflow_batch(pager.as_ref(), &val_refs)
            .expect("prewrite_overflow_batch");
        assert!(prewritten.first_oversize.is_none());
        assert!(
            !prewritten.overflow_proofs.is_empty(),
            "expected prewritten overflow page proofs"
        );
        assert_eq!(
            prewritten.overflow_page_ids().len(),
            prewritten.overflow_proofs.len()
        );
        pager.sync_file_data().expect("off-lock sync_file_data");
        tree.attach_prewritten_page_proofs(&prewritten.overflow_proofs)
            .expect("attach_prewritten_page_proofs");
        let preencoded_items: Vec<(&[u8], &[u8])> = prewritten
            .cells
            .iter()
            .map(|(idx, cell)| (batch2[*idx].0.as_slice(), cell.as_slice()))
            .collect();
        tree.bulk_insert_preencoded_sorted(&preencoded_items)
            .expect("bulk_insert_preencoded_sorted");
        let (root_id, proof_root) = tree
            .seal_page_proofs()
            .expect("seal_page_proofs")
            .expect("proof root");
        pager.sync().expect("final pager sync");
        drop(tree);
        let raw = Arc::try_unwrap(pager)
            .ok()
            .expect("sole pager owner")
            .into_inner();
        let reopened_pager = Arc::new(
            Pager::open_owned(
                raw,
                PathBuf::from("b114b.rdb"),
                PagerConfig {
                    cache_size: 64,
                    read_only: true,
                    double_write: false,
                    ..Default::default()
                },
                NoWal,
                false,
            )
            .expect("reopen pager"),
        );
        let reopened_tree =
            BTree::with_verified_root(Arc::clone(&reopened_pager), root_id, proof_root)
                .expect("reopen verified btree");
        for (k, expected_v) in batch1.iter().chain(batch2.iter()) {
            let got = reopened_tree
                .get(k)
                .expect("verified btree get")
                .expect("row must exist after reopen");
            assert_eq!(&got, expected_v, "payload mismatch on reopen");
        }
    }
    #[test]
    fn open_owned_reads_superblock_zone_once_on_clean_dwb_protected_reopen() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        struct CountingSuperblockMemFile {
            inner: FallbackMemoryFile,
            superblock_reads: Arc<AtomicUsize>,
        }
        impl VfsFile for CountingSuperblockMemFile {
            fn try_clone(&self) -> io::Result<Self> {
                Err(io::ErrorKind::Unsupported.into())
            }
            fn file_len(&self) -> io::Result<u64> {
                self.inner.file_len()
            }
            fn set_len(&self, len: u64) -> io::Result<()> {
                self.inner.set_len(len)
            }
            fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
                self.inner.write_all(buf)
            }
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                if self.inner.position < SUPERBLOCK_ZONE_SIZE as u64 && !buf.is_empty() {
                    self.superblock_reads.fetch_add(1, Ordering::Relaxed);
                }
                self.inner.read(buf)
            }
            fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
                self.inner.seek(pos)
            }
            fn sync_all(&self) -> io::Result<()> {
                self.inner.sync_all()
            }
        }
        let mem = FallbackMemoryFile::default();
        let pager = Pager::open_owned(
            mem,
            PathBuf::from("single_sb_open.rdb"),
            PagerConfig {
                cache_size: 16,
                double_write: true,
                read_only: false,
                ..Default::default()
            },
            NoWal,
            true,
        )
        .expect("invariant: create pager");
        pager
            .fence_required_capabilities(reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION)
            .expect("invariant: enable DWB publication capability");
        pager.sync().expect("invariant: sync clean pager");
        let snapshot_bytes = pager.into_inner().bytes.into_inner();
        for read_only in [false, true] {
            let reads = Arc::new(AtomicUsize::new(0));
            let counting = CountingSuperblockMemFile {
                inner: FallbackMemoryFile {
                    bytes: std::cell::RefCell::new(snapshot_bytes.clone()),
                    position: 0,
                },
                superblock_reads: Arc::clone(&reads),
            };
            let pager = Pager::open_owned(
                counting,
                PathBuf::from("single_sb_open.rdb"),
                PagerConfig {
                    cache_size: 16,
                    double_write: !read_only,
                    read_only,
                    ..Default::default()
                },
                NoWal,
                false,
            )
            .expect("invariant: clean DWB-protected reopen succeeds");
            assert_eq!(
                reads.load(Ordering::Relaxed),
                1,
                "clean open (read_only={read_only}) must read superblock zone exactly once"
            );
            assert_ne!(
                pager.required_capabilities()
                    & reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION,
                0
            );
        }
    }
}
