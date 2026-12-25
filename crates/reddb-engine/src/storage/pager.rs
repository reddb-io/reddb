//! Shared pager orchestration over an exclusively owned VFS file.
//!
//! Native and browser use the same cache, allocation fences, freelist, DWB,
//! superblock publication and checkpoint algorithms. Opening/locking files,
//! scheduling, WAL implementation and encryption remain host policy.
//! The owner explicitly calls `sync` before teardown; this low-level pager
//! does not hide I/O failures in a destructor. It is not a transaction API.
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

thread_local! {
    /// `None`: this thread reads pages as usual. `Some(missed)`: it may only
    /// use cached ones, and `missed` says whether it asked for another.
    static CACHED_PAGES_ONLY: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// From this mean time of a page read on, a thread that must not wait leaves
/// the read to another one. Well above what the change of thread costs: a fast
/// disk answers sooner than the other thread starts.
const SLOW_PAGE_READ_NANOS: u64 = 200_000;
/// A longer read counts as this one in the mean, so a single one does not make
/// a disk slow.
const PAGE_READ_NANOS_MAX: u64 = 2_000_000;
/// A disk with a limit of reads or bytes answers fast and then not at all until
/// its next period starts. The mean does not show that. So after a read of this
/// length the disk counts as slow for a hundred times as long: such stops then
/// take at most about 1% of the time of a thread that must not wait.
const PAGE_READ_STOP_NANOS: u64 = 10_000_000;
const SLOW_AFTER_A_STOP_NANOS_MAX: u64 = 10_000_000_000;

/// How long the pages of one file take to come from the disk. Two threads may
/// lose one of their values: it is only an estimate.
#[derive(Default)]
struct PageReadTimes {
    /// Running mean. Reads of sequential scans do not count: they cost less
    /// than others.
    mean: AtomicU64,
    /// Until then, on the clock of the caller, the disk is slow after a stop.
    slow_until: AtomicU64,
}

impl PageReadTimes {
    fn note(&self, took: u64, now: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        let mean = self.mean.load(Relaxed);
        if mean != u64::MAX {
            let took = took.min(PAGE_READ_NANOS_MAX);
            self.mean.store(mean - mean / 16 + took / 16, Relaxed);
        }
        if took >= PAGE_READ_STOP_NANOS {
            let slow_for = took.saturating_mul(100).min(SLOW_AFTER_A_STOP_NANOS_MAX);
            self.slow_until
                .fetch_max(now.saturating_add(slow_for), Relaxed);
        }
    }

    fn slow(&self, now: impl FnOnce() -> u64) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        if self.mean.load(Relaxed) >= SLOW_PAGE_READ_NANOS {
            return true;
        }
        let until = self.slow_until.load(Relaxed);
        until != 0 && now() < until
    }
}

/// Nanoseconds since the first call.
#[cfg(not(target_arch = "wasm32"))]
fn page_read_clock() -> u64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let start = START.get_or_init(std::time::Instant::now);
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// This target has no clock, so no disk is slow.
#[cfg(target_arch = "wasm32")]
fn page_read_clock() -> u64 {
    0
}

/// While this lives and the disk is slow, a page that is not cached is an error
/// on this thread instead of a read. For a thread that must not wait, such as
/// one that serves many connections: it leaves the work to another one.
///
/// Code between the caller and the pager may take a failed read for an absent
/// row, so a result is only valid when [`Self::missed`] is false.
pub struct CachedPagesOnly {
    previous: Option<bool>,
    _thread: std::marker::PhantomData<*const ()>,
}

impl CachedPagesOnly {
    pub fn install() -> Self {
        Self {
            previous: CACHED_PAGES_ONLY.with(|only| only.replace(Some(false))),
            _thread: std::marker::PhantomData,
        }
    }

    pub fn active() -> bool {
        CACHED_PAGES_ONLY.with(|only| only.get().is_some())
    }

    /// Whether a page was refused since [`Self::install`].
    pub fn missed(&self) -> bool {
        Self::page_missed()
    }

    /// [`Self::missed`] for code that does not hold the value. A failed read
    /// is then no fault of the file.
    pub(super) fn page_missed() -> bool {
        CACHED_PAGES_ONLY.with(|only| only.get() == Some(true))
    }
}

impl Drop for CachedPagesOnly {
    fn drop(&mut self) {
        CACHED_PAGES_ONLY.with(|only| only.set(self.previous));
    }
}

/// Pager error types
#[derive(Debug)]
pub enum PagerError {
    /// I/O error
    Io(std::io::Error),
    /// Page error
    Page(PageError),
    /// Invalid database file
    InvalidDatabase(String),
    /// Database is read-only
    ReadOnly,
    /// Page not found
    PageNotFound(u32),
    /// Database is locked
    Locked,
    /// A Mutex or RwLock was poisoned (another thread panicked while holding it)
    LockPoisoned,
    /// Database is encrypted but no key was supplied.
    EncryptionRequired,
    /// Plain (unencrypted) database opened with an encryption key.
    PlainDatabaseRefusesKey,
    /// Encryption key validation failed for an encrypted database.
    InvalidKey,
    /// Both superblock copies failed validation (ADR 0074 §2).
    SuperblockZoneUnrecoverable(PathBuf),
    /// The internal manifest zone failed its checksum (ADR 0074 §2).
    ManifestZoneCorrupt(PathBuf),
    /// The in-file double-write zone failed validation (ADR 0074 §2).
    DwbZoneCorrupt(PathBuf),
    /// The store still carries a retired phase-1 pager sidecar (ADR 0038 §4).
    LegacySidecarStore { sidecar: PathBuf },
    /// The store predates the phase-3 in-file DWB layout marker (ADR 0038 §4).
    LegacyPagedStore { path: PathBuf },
}

/// A contiguous run of database pages reserved for vector-turbo payloads.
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

/// How long a miss lets an eviction write of another thread's epoch finish
/// before it looks again.
const EVICTION_WRITE_POLL: std::time::Duration = std::time::Duration::from_micros(500);

/// Host-independent pager configuration. File creation and ownership are host policy.
#[derive(Debug, Clone)]
pub struct PagerConfig {
    /// Host guarantees immutable published trees and generation-bound resume counters.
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

/// The host's WAL durability barrier, called before publishing dirty page batches.
/// Implementations must make all records through `lsn` durable or return an error.
pub trait WalBarrier {
    fn flush_until(&self, lsn: u64) -> std::io::Result<()>;

    /// A cold page must not claim changes beyond the host's durable WAL.
    /// LSN zero and the completed physical checkpoint need no live WAL handle.
    fn validate_page_lsn(&self, lsn: u64, checkpoint_lsn: u64) -> std::io::Result<()> {
        if lsn <= checkpoint_lsn {
            return Ok(());
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "page LSN has no durable WAL authority",
        ))
    }

    /// A checkpoint host can preserve the first image of an existing page
    /// before the cache accepts an overwrite. Newly reserved pages need no undo.
    fn needs_page_image(&self, _page_id: u32) -> std::io::Result<bool> {
        Ok(false)
    }

    /// Must make the image durable before returning. The pager may evict the
    /// replacement immediately; recording only at flush time is too late.
    fn capture_page_image(&self, _page: &Page) -> std::io::Result<()> {
        Ok(())
    }

    /// Called before pages are removed from allocator ownership. A host may
    /// only queue the record here: `flush_page_ownership` is its durability
    /// point.
    fn reserve_pages(&self, _start: u32, _count: u32) -> std::io::Result<()> {
        Ok(())
    }

    /// Called before any page image or allocator state reaches the file. Must
    /// make every reservation and captured page image recorded so far durable
    /// or return an error, so a page is never written, and the header never
    /// names it, ahead of the record that lets recovery undo it.
    fn flush_page_ownership(&self) -> std::io::Result<()> {
        Ok(())
    }

    /// Called before a persisted free-list trunk is detached from its head.
    fn detach_free_pages(&self, _pages: &[u32]) -> std::io::Result<()> {
        Ok(())
    }

    /// True only while detached free IDs have durable recovery ownership.
    /// No-op callbacks must not authorize moving a whole trunk into RAM.
    fn has_page_ownership_journal(&self) -> std::io::Result<bool> {
        Ok(false)
    }

    /// Called before retired pages enter the free list.
    fn retire_pages(&self, _pages: &[u32]) -> std::io::Result<()> {
        Ok(())
    }

    /// Called for a page freed while reclamation is deferred. Recovery acts
    /// on a retirement only once its generation is published, and nothing is
    /// published before `flush_page_ownership`. So until
    /// `generation_published` a host may only queue this record; from then on
    /// it must be durable before returning, or a crash leaves the page owned
    /// by nobody.
    fn retire_deferred_page(&self, page_id: u32) -> std::io::Result<()> {
        self.retire_pages(&[page_id])
    }

    /// Called before the manifest reference of a new generation is written.
    fn generation_published(&self) {}

    /// Whether `page_id` was reserved for a generation that is not published.
    /// Nothing reads such a page until `sync` and the manifest make it part
    /// of the database, and recovery releases it whatever it holds: a torn
    /// home write of it harms nobody, so it needs no double-write frame.
    fn unpublished_reservation(&self, _page_id: u32) -> bool {
        false
    }

    /// Whether the first image of `page_id` was captured, durably, for a
    /// generation that is not published. Recovery puts every such image back
    /// before it follows a root, and a generation is synced before its
    /// manifest names it: a torn home write of the page's replacement is
    /// undone or was never torn, so it needs no double-write frame either.
    fn unpublished_overwrite(&self, _page_id: u32) -> bool {
        false
    }
}

/// A pager without a WAL may only publish pages whose LSN is zero.
pub struct NoWal;
impl WalBarrier for NoWal {
    fn flush_until(&self, _lsn: u64) -> std::io::Result<()> {
        Err(std::io::Error::other(
            "nonzero page LSN requires a WAL durability barrier",
        ))
    }
}
pub struct Pager<F: VfsFile, W: WalBarrier> {
    /// Database file path
    path: PathBuf,
    /// File handle. Readers take a shared lock for concurrent positional
    /// `pread`/`seek_read` I/O when supported by `F`; writers, file-size
    /// mutations, sync barriers, and non-positional fallbacks take the
    /// exclusive write lock.
    file: RwLock<F>,
    /// Whether mutable pages are protected by the in-file DWB zone.
    dwb_enabled: bool,
    staged_pages: Mutex<Option<pager_io::StagedPageBatch>>,
    /// Lock-free mirror of `staged_pages.is_some()`. Updated only while
    /// holding `self.file.write()`, so any reader holding `self.file.read()`
    /// observes a consistent view without touching `staged_pages`'s mutex.
    staged_pages_active: std::sync::atomic::AtomicBool,
    /// A failed writeback may leave the only complete image in the DWB.
    /// Refuse further writes until reopen has recovered that image.
    writeback_failed: std::sync::atomic::AtomicBool,
    /// Page cache
    cache: PageCache,
    /// Reusable contiguous write buffer (`<= 1 MiB`) shared by unpublished
    /// direct-stream page flushes (`B-114b`), eliminating repeated `1 MiB`
    /// allocations and OS page faults per checkpoint flush batch.
    unpublished_write_buf: parking_lot::Mutex<Vec<u8>>,
    /// Recovery images must survive cache eviction without writing the source.
    read_only_recovery: RwLock<std::collections::HashMap<u32, Page>>,
    /// Free page list
    freelist: RwLock<FreeList>,
    /// Store-managed frees stay unavailable until their removal from the
    /// durable catalog has crossed a publication boundary.
    deferred_reclamation: Mutex<DeferredPageReclamation>,
    /// Evicted dirty images that have reached the file. Equal to the cache's
    /// count of dirty evictions when none is between the cache and the file.
    evictions_written: AtomicU64,
    page_read_times: PageReadTimes,
    /// Excludes page ownership changes while a host publishes an epoch.
    /// Reentrant so the publishing thread can use ordinary pager methods.
    ownership_mutations: parking_lot::ReentrantMutex<()>,
    /// Reused page ownership must reach both superblock copies before a
    /// manifest can refer to those pages, including single-slot recovery.
    allocation_reused: std::sync::atomic::AtomicBool,
    /// A consumed trunk cannot be reused until both header fences succeed.
    allocation_fence_pending: std::sync::atomic::AtomicBool,
    /// When set during a `VACUUM FULL` evacuation pass, `allocate_page` extends
    /// at the tail instead of popping low freelist slots so the subsequent pass
    /// can pack every live tree into the lowest page IDs and truncate cleanly.
    evacuate_to_tail: std::sync::atomic::AtomicBool,
    /// Database header
    header: RwLock<DatabaseHeader>,
    /// Lock-free mirror of `header.required_capabilities` updated whenever the
    /// header is loaded or fenced, avoiding RwLock+clone on every write.
    required_capabilities_cache: AtomicU64,
    /// Serialize read-select-write sequences for the superblock pair.
    superblock_publication: Mutex<()>,
    /// Configuration
    config: PagerConfig,
    /// Dirty flag for header
    header_dirty: Mutex<bool>,
    /// Number of superblock slots (0..=PAGED_SUPERBLOCK_SLOT_COUNT) already
    /// durably mirrored with the exact current `header` state. Reset to 0 on
    /// any header mutation or dirty mark so `sync_recovered_allocator` writes
    /// only the remaining slots instead of redundantly syncing both copies.
    superblock_slots_synced: std::sync::atomic::AtomicU8,
    wal: W,
}

/// RAII guard returned by [`Pager::evacuate_to_tail_guard`]. Clears the
/// tail-evacuation mode automatically when dropped.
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
}

/// The superblock zone occupies the head of page 0 (ADR 0038 §2 phase 1).
const SUPERBLOCK_SLOT_SIZE: usize = reddb_file::PAGED_SUPERBLOCK_SLOT_SIZE;
const SUPERBLOCK_ZONE_SIZE: usize = reddb_file::PAGED_SUPERBLOCK_ZONE_SIZE;
// The phase-3 layout was introduced in 1.0.1. Later file format versions
// must not make existing phase-3 stores look like legacy sidecar stores.
const PHASE3_DWB_ZONE_FILE_VERSION: u32 = 0x0001_0001;

/// The newest valid superblock copy together with its slot image.
pub type NewestSuperblock = (
    reddb_file::PagedSuperblockSelection,
    [u8; SUPERBLOCK_SLOT_SIZE],
);

/// Take the first slot's worth of a freshly-built page-0 image. The database
/// header and the encryption header both live well inside this prefix.
fn superblock_slot_image(page: &[u8; PAGE_SIZE]) -> [u8; SUPERBLOCK_SLOT_SIZE] {
    let mut image = [0u8; SUPERBLOCK_SLOT_SIZE];
    image.copy_from_slice(&page[..SUPERBLOCK_SLOT_SIZE]);
    image
}

impl<F: VfsFile, W: WalBarrier> Pager<F, W> {
    /// Use an already-owned file. The host retains exclusive ownership until
    /// this pager is dropped, and supplies the native WAL/encryption policy.
    /// `create` is explicit: a corrupt or empty existing file is never recreated.
    pub fn open_owned(
        file: F,
        path: PathBuf,
        config: PagerConfig,
        wal: W,
        create: bool,
    ) -> Result<Self, PagerError> {
        if create && file.file_len()? != 0 {
            return Err(PagerError::InvalidDatabase(
                "new pager file is not empty".into(),
            ));
        }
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
            deferred_reclamation: Mutex::new(DeferredPageReclamation::default()),
            evictions_written: AtomicU64::new(0),
            page_read_times: PageReadTimes::default(),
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
            pager.ensure_phase3_dwb_zone_layout()?;
            pager.recover_from_dwb()?;
            pager.load_header()?;
        }
        Ok(pager)
    }

    pub fn wal_barrier(&self) -> &W {
        &self.wal
    }

    /// Lock-free read of `header.required_capabilities`.
    #[inline]
    pub fn required_capabilities(&self) -> u64 {
        self.required_capabilities_cache
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Hold across an entire ownership publication, not just individual
    /// allocation calls. Readers may continue accessing already-published pages.
    pub fn lock_ownership_mutations(&self) -> parking_lot::ReentrantMutexGuard<'_, ()> {
        self.ownership_mutations.lock()
    }

    /// [`Self::read_page`] that never waits: `None` only while a dirty image
    /// another thread's ownership epoch evicted is on its way to the file.
    pub fn try_read_page(&self, page_id: u32) -> Result<Option<Page>, PagerError> {
        Ok(self.try_read_page_observed(page_id)?.map(|(page, _)| page))
    }

    /// Like [`Self::try_read_page`], additionally reporting whether the page
    /// was served from in-RAM cache (`true`) or loaded from storage (`false`).
    pub fn try_read_page_observed(&self, page_id: u32) -> Result<Option<(Page, bool)>, PagerError> {
        super::scan_metrics::record(|m| m.logical_page_reads += 1);
        self.read_page_now(page_id, true, None)
    }

    /// Strategy-aware counterpart of [`Self::try_read_page`].
    pub fn try_read_page_with_strategy(
        &self,
        page_id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<Option<Page>, PagerError> {
        Ok(self
            .try_read_page_with_strategy_observed(page_id, strategy)?
            .map(|(page, _)| page))
    }

    /// Strategy-aware counterpart of [`Self::try_read_page_observed`].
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

    /// Zero-clone non-blocking counterpart of [`Self::try_read_page`] (`M-15` Slice 1).
    pub fn try_with_read_page<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<Option<R>, PagerError> {
        Ok(self
            .try_with_read_page_observed(page_id, read)?
            .map(|(value, _)| value))
    }

    /// Zero-clone non-blocking counterpart of [`Self::try_read_page_observed`]
    /// (`M-15` Slice 1).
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

    /// Between two [`Self::try_read_page`] calls that declined. An eviction
    /// write is a few file syncs.
    pub fn wait_to_retry_read(&self) {
        std::thread::sleep(EVICTION_WRITE_POLL);
    }

    /// A miss while another thread holds the ownership epoch.
    ///
    /// An epoch can last a whole checkpoint, and a reader that waits for it
    /// keeps what it holds until then. A collection whose base that reader
    /// holds is then published again in full, because its delta needs the
    /// base to itself. The reader has no reason to wait: the file holds the
    /// newest image of every page the cache does not, except a page the cache
    /// evicted dirty and whose write has not finished. The cache counts those
    /// as they leave and this pager as they land, so the two counts say
    /// whether one was in between while this read ran.
    ///
    /// Nothing is admitted to the cache. Admission can evict, and an eviction
    /// write belongs to the epoch.
    fn read_outside_epoch(
        &self,
        page_id: u32,
        read: impl FnOnce() -> Result<Page, PagerError>,
    ) -> Result<Option<(Page, bool)>, PagerError> {
        use std::sync::atomic::Ordering;
        let evicted = self.cache.dirty_evictions();
        // After a failed writeback the evicted image is lost and the file is
        // all any reader will get, inside the epoch or not.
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

    /// An interrupted publication must be recovered before any more writes.
    pub fn fence_interrupted_ownership(&self) {
        self.writeback_failed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Run a host operation while holding the exclusive file lock used by
    /// protected page writes. Used for snapshots, forks, and fault-injection tests.
    #[doc(hidden)]
    pub fn with_file<T>(&self, operation: impl FnOnce(&mut F) -> T) -> Result<T, PagerError> {
        Ok(operation(&mut *self.file_write()?))
    }

    /// Run a read-only host operation while holding the shared file read lock
    /// (e.g. OS read-ahead hints) without serializing concurrent page reads.
    #[doc(hidden)]
    pub fn with_file_shared<T>(&self, operation: impl FnOnce(&F) -> T) -> Result<T, PagerError> {
        Ok(operation(&*self.file_read()?))
    }

    /// Initialize a new database
    fn initialize(&self) -> Result<(), PagerError> {
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }

        // Create header page. Page ids 1 and 2 are reserved for fixed
        // metadata/vault pages. ADR 0038 phase 3 reserves the following DWB
        // zone in-file so normal B-tree allocation starts after it.
        let initial_page_count = FIRST_ALLOCATABLE_PAGE;
        let header_page = Page::new_header_page(initial_page_count);
        self.header_write()?.page_count = initial_page_count;

        // Reserve page 0 (the superblock zone) plus the reserved pages so any
        // scan over 0..page_count can read every allocated page in a brand-new
        // database. The zone's own bytes are published below, one slot at a
        // time; this first whole-page write only sizes the file.
        self.write_page_raw(0, &header_page)?;
        let mut metadata_page = Page::new(PageType::Header, 1);
        metadata_page.update_checksum();
        self.write_page_raw(1, &metadata_page)?;
        let mut vault_page = Page::new(PageType::Vault, 2);
        vault_page.update_checksum();
        self.write_page_raw(2, &vault_page)?;
        self.clear_dwb_zone()?;

        // Publish both superblock copies so the ping-pong invariant — one
        // valid copy always survives a crash — holds from the very first
        // update onward, not just from the second.
        let mut slot = superblock_slot_image(header_page.as_bytes());
        self.write_superblock_slot(&mut slot, 0, 1)?;
        self.write_superblock_slot(&mut slot, 1, 2)?;
        self.superblock_slots_synced.store(
            reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT as u8,
            std::sync::atomic::Ordering::Release,
        );

        // Sync to disk
        self.sync()?;

        Ok(())
    }

    /// Acquire a write lock on the header RwLock, mapping poison errors.
    fn header_write(&self) -> Result<std::sync::RwLockWriteGuard<'_, DatabaseHeader>, PagerError> {
        self.superblock_slots_synced
            .store(0, std::sync::atomic::Ordering::Release);
        self.header.write().map_err(|_| PagerError::LockPoisoned)
    }

    /// Acquire a read lock on the header RwLock, mapping poison errors.
    fn header_read(&self) -> Result<std::sync::RwLockReadGuard<'_, DatabaseHeader>, PagerError> {
        self.header.read().map_err(|_| PagerError::LockPoisoned)
    }

    /// Acquire a write lock on the freelist RwLock, mapping poison errors.
    fn freelist_write(&self) -> Result<std::sync::RwLockWriteGuard<'_, FreeList>, PagerError> {
        self.freelist.write().map_err(|_| PagerError::LockPoisoned)
    }

    /// Acquire a shared read lock on the file RwLock, mapping poison errors.
    pub(super) fn file_read(&self) -> Result<std::sync::RwLockReadGuard<'_, F>, PagerError> {
        self.file.read().map_err(|_| PagerError::LockPoisoned)
    }

    /// Acquire an exclusive write lock on the file RwLock, mapping poison errors.
    pub(super) fn file_write(&self) -> Result<std::sync::RwLockWriteGuard<'_, F>, PagerError> {
        self.file.write().map_err(|_| PagerError::LockPoisoned)
    }

    /// Acquire a lock on the header_dirty Mutex, mapping poison errors.
    fn header_dirty_lock(&self) -> Result<std::sync::MutexGuard<'_, bool>, PagerError> {
        self.header_dirty
            .lock()
            .map_err(|_| PagerError::LockPoisoned)
    }

    /// Read the whole superblock zone (both ping-pong copies) from the head of
    /// the file. A file shorter than the zone yields zero-filled tail bytes,
    /// which decode as "slot never written".
    fn read_superblock_zone(&self) -> Result<[u8; SUPERBLOCK_ZONE_SIZE], PagerError> {
        let mut file = self.file_write()?;
        Ok(pager_io::read_superblock_zone(&mut *file)?)
    }

    /// The newest valid superblock copy, with its slot image.
    ///
    /// Both copies invalid is the one unrecoverable superblock state (ADR 0074
    /// §2): the store does not open, and the error names the zone rather
    /// than panicking or silently re-initialising.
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

    fn ensure_phase3_dwb_zone_layout(&self) -> Result<(), PagerError> {
        let (_, image) = self.newest_superblock()?;
        let header = reddb_file::decode_published_database_header(&image)
            .map_err(|err| PagerError::InvalidDatabase(err.to_string()))?;
        if header.is_recovery_read_only() && !self.config.read_only {
            return Err(PagerError::InvalidDatabase(
                "recovered database is read-only; export verified data into a new store".into(),
            ));
        }
        if header.requires_disk_residency() && !self.config.disk_residency && !self.config.read_only
        {
            return Err(PagerError::InvalidDatabase(
                "prepared disk-resident database requires a disk-resident writer".into(),
            ));
        }
        if header.version < PHASE3_DWB_ZONE_FILE_VERSION {
            return Err(PagerError::LegacyPagedStore {
                path: self.path.clone(),
            });
        }
        Ok(())
    }

    /// Seal `slot` for `copy_index`/`generation` and write exactly that slot,
    /// then fsync. The caller guarantees `copy_index` is the stale copy.
    fn write_superblock_slot(
        &self,
        slot: &mut [u8; SUPERBLOCK_SLOT_SIZE],
        copy_index: usize,
        generation: u64,
    ) -> Result<(), PagerError> {
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }
        self.record_ownership(|wal| wal.flush_page_ownership())?;
        let mut file = self.file_write()?;
        self.ensure_writeback_available()?;
        Ok(pager_io::write_superblock_slot(
            &mut *file, slot, copy_index, generation,
        )?)
    }

    /// Publish `mutate`'s edit of the newest slot image into the *stale* copy.
    ///
    /// Reading the newest image first means every byte the pager does not
    /// explicitly rewrite — most importantly the encryption marker and header —
    /// carries forward untouched.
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
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }
        let (newest, mut image) = self.newest_superblock()?;
        mutate(&mut image)?;
        let next_copy = reddb_file::paged_superblock_next_copy(Some(newest));
        self.write_superblock_slot(&mut image, next_copy, newest.generation.saturating_add(1))
    }

    /// Fence a file-format upgrade in both recoverable superblock copies.
    ///
    /// The caller must exclude other mutators while the fence is in progress
    /// and may publish a new mandatory format only after this succeeds. A
    /// failed write fences subsequent mutation until reopen and recovery.
    pub fn fence_file_format_version(&self, version: u32) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }
        if version == reddb_file::file_format::PAGE_RECOVERY_READ_ONLY_FILE_VERSION {
            return Err(PagerError::InvalidDatabase(
                "recovery read-only format is reserved".into(),
            ));
        }
        if !(PHASE3_DWB_ZONE_FILE_VERSION..=reddb_file::PAGE_FILE_VERSION).contains(&version) {
            return Err(PagerError::InvalidDatabase(
                "unsupported file format fence".into(),
            ));
        }
        let current = self.header_read()?.clone();
        if version < current.version {
            return Err(PagerError::InvalidDatabase(
                "file format downgrade is not supported".into(),
            ));
        }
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
        if requires_disk_residency && !self.config.disk_residency {
            return Err(PagerError::InvalidDatabase(
                "disk-residency format requires a disk-resident writer".into(),
            ));
        }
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

    /// Durably enable mandatory reader capabilities before dependent pages exist.
    ///
    /// The set only grows. Both superblock copies cross the fence before this
    /// returns, so a crash can leave a conservatively declared unused feature,
    /// never reachable bytes whose decoder requirement was not published.
    pub fn fence_required_capabilities(&self, capabilities: u64) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }
        let unsupported = capabilities & !reddb_file::FILE_CAPABILITIES_SUPPORTED;
        if unsupported != 0 {
            return Err(PagerError::InvalidDatabase(format!(
                "unsupported required database capabilities: {unsupported:#018x}"
            )));
        }

        let current = self.header_read()?.clone();
        if current.is_recovery_read_only() {
            return Err(PagerError::InvalidDatabase(
                "recovery read-only format cannot enable capabilities".into(),
            ));
        }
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
        if required & reddb_file::FILE_CAPABILITY_DISK_RESIDENCY != 0 && !self.config.disk_residency
        {
            return Err(PagerError::InvalidDatabase(
                "disk-residency capability requires a disk-resident writer".into(),
            ));
        }
        if self.batch_active()? {
            return Err(PagerError::InvalidDatabase(
                "capability publication requires no active prepared batch".into(),
            ));
        }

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
                        if !self.dwb_enabled {
                            return Err(PagerError::InvalidDatabase(
                                "DWB generation authority requires protected page writes".into(),
                            ));
                        }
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

    /// Load the database header from the newest valid superblock copy.
    fn load_header(&self) -> Result<(), PagerError> {
        let (_, image) = self.newest_superblock()?;

        let mut decoded_header = reddb_file::decode_published_database_header(&image)
            .map_err(|err| PagerError::InvalidDatabase(err.to_string()))?;
        // Cache eviction (or DWB recovery) can persist pages before the next
        // superblock publication. After a crash the allocation counter may
        // therefore lag behind live pages already in the file. Reserve the
        // entire physical extent before allocating; never overwrite that tail.
        // A partial last page is reserved too, without treating it as verified.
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

        // Initialize freelist
        {
            let mut freelist = self.freelist_write()?;
            *freelist = FreeList::from_header(freelist_head, 0);
        }

        Ok(())
    }

    /// Publish the in-memory database header as a new superblock generation.
    fn write_header(&self) -> Result<(), PagerError> {
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }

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

    /// Read a page from disk (bypassing cache).
    ///
    /// Uses concurrent shared-lock positional I/O (`pread` on Unix,
    /// `seek_read` on Windows) when supported by `F` and no write batch is
    /// staged, dropping the file lock before CRC32/identity/LSN verification.
    /// Falls back seamlessly to exclusive `seek` + `read_exact` for
    /// non-positional backends (WASM, in-memory mocks) or active write batches.
    fn read_page_raw(&self, page_id: u32) -> Result<Page, PagerError> {
        let page = if !self
            .staged_pages_active
            .load(std::sync::atomic::Ordering::Acquire)
        {
            let file = self.file_read()?;
            // Re-check under the shared file lock: `begin_write_batch` holds
            // `file_write` when activating `staged_pages`, so no batch can
            // become active while `file` is held.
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

    /// Read raw page bytes from disk without CRC32 verification (for encrypted
    /// pages), using concurrent positional I/O when supported.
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
        if self
            .writeback_failed
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(PagerError::Io(std::io::Error::other(
                "page writeback failed; reopen the database to recover before writing",
            )));
        }
        Ok(())
    }

    /// Reject new logical writes after a physical page writeback failed.
    ///
    /// The failed write may have reached disk partially. Reopening lets the
    /// double-write buffer and WAL establish the durable generation before
    /// the database accepts another mutation.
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

    /// Amortize protected eviction over one bounded DWB frame. Keeping the
    /// remaining cache dirty would otherwise pay three fsyncs per victim.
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
        // The admitting write must not join its predecessor's eviction batch.
        // Its image is dirty for readers, but publication still belongs to the
        // caller after the earlier writeback has succeeded.
        ids.retain(|id| Some(*id) != pending_page);
        // Leave room for the already evicted image without reducing a full
        // frame merely because the pending image occupied one candidate slot.
        ids.truncate(pager_io::DWB_MAX_PAGES_PER_FRAME.saturating_sub(1));
        ids.sort_unstable();
        let mut pages = self.cache.flush_dirty_pages(&ids);
        pages.push((page.page_id(), page));
        pages.sort_unstable_by_key(|(id, _)| *id);
        self.write_dirty_page_batch(&pages)
    }

    /// Write a page to disk (bypassing cache)
    fn write_page_raw(&self, page_id: u32, page: &Page) -> Result<(), PagerError> {
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }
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

    /// Read a page (cache-aware)
    pub fn read_page(&self, page_id: u32) -> Result<Page, PagerError> {
        Ok(self.read_page_observed(page_id)?.0)
    }

    /// Read a page (cache-aware), returning `(page, was_cache_hit)` so callers
    /// such as the adaptive cold-scan `ReadStreamPlanner` can decay lookahead on
    /// hot buffer-pool hits without touching shared cache stats locks.
    pub fn read_page_observed(&self, page_id: u32) -> Result<(Page, bool), PagerError> {
        super::scan_metrics::record(|m| m.logical_page_reads += 1);
        loop {
            if let Some(found) = self.read_page_now(page_id, true, None)? {
                return Ok(found);
            }
            self.wait_to_retry_read();
        }
    }

    /// Inspect a page without cloning its 16 KiB buffer on resident hits
    /// (`M-15` Slice 1). Preserves read-only recovery precedence, checksum
    /// verification, dirty eviction, SIEVE touch policy, and single-count
    /// `logical_page_reads` metrics.
    pub fn with_read_page<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<R, PagerError> {
        Ok(self.with_read_page_observed(page_id, read)?.0)
    }

    /// Like [`Self::with_read_page`], additionally reporting whether the page
    /// was served from resident cache/overlay (`true`) or loaded from storage (`false`).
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
        // 1. Read-only recovery overlay has priority over the cache.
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
        // 2. Zero-clone PageCache fast hit (releases shard guards before stats/touch).
        if let Some(value) = self.cache.with_page(page_id, |page| {
            (read.take().expect("borrowed page callback runs once"))(page)
        }) {
            super::scan_metrics::record(|m| m.page_cache_hits += 1);
            super::page_cache::record_borrowed_page_hit(PAGE_SIZE as u64);
            return Ok(Some((value, true)));
        }
        // 3. Cache miss — all cache guards are released; fall back to ordinary I/O
        //    without retrying the initial cache probe or double-counting reads.
        super::page_cache::record_borrowed_page_miss_fallback();
        let Some((page, was_hit)) = self.read_page_after_cache_miss(page_id, true, None)? else {
            return Ok(None);
        };
        let value = (read.take().expect("borrowed page callback runs once"))(&page);
        Ok(Some((value, was_hit)))
    }

    /// Read a page using a bounded [`RingBufferContext`] (`256 KiB` `BulkRead`
    /// ring for sequential scans, preventing cache-pollution eviction of hot
    /// OLTP working sets).
    pub fn read_page_with_strategy(
        &self,
        page_id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<Page, PagerError> {
        Ok(self.read_page_with_strategy_observed(page_id, strategy)?.0)
    }

    /// Like [`Self::read_page_with_strategy`], additionally reporting whether
    /// the page was served from cache (`true`) or loaded from storage (`false`).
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
        // Check cache first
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

    /// From now on this pager takes its disk for a slow one.
    #[doc(hidden)]
    pub fn assume_slow_disk_for_test(&self) {
        self.page_read_times
            .mean
            .store(u64::MAX, std::sync::atomic::Ordering::Relaxed);
    }

    fn read_page_after_cache_miss(
        &self,
        page_id: u32,
        verify: bool,
        mut strategy: Option<&mut RingBufferContext>,
    ) -> Result<Option<(Page, bool)>, PagerError> {
        if CachedPagesOnly::active() && self.page_read_times.slow(page_read_clock) {
            CACHED_PAGES_ONLY.with(|only| only.set(Some(true)));
            return Err(PagerError::Io(std::io::ErrorKind::WouldBlock.into()));
        }
        let single = strategy.is_none();
        let read = || {
            super::scan_metrics::record(|m| m.file_page_reads += 1);
            let started = single.then(page_read_clock);
            let page = if verify {
                self.read_page_raw(page_id)
            } else {
                // The same byte I/O without a page CRC check.
                self.read_page_raw_no_checksum(page_id)
            };
            if let Some(started) = started {
                let now = page_read_clock();
                self.page_read_times.note(now - started, now);
            }
            page
        };

        // A miss can evict and write dirty pages. Keep cache publication
        // inside the same ownership epoch as writers/checkpoints. Hits retain
        // their existing path without taking this guard, and a miss during
        // another thread's epoch takes the page without publishing it.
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

        // Cache miss - read from disk
        let page = read()?;

        // Add to cache
        let evicted_dirty = match strategy {
            Some(ctx) => self
                .cache
                .insert_if_absent_with_strategy(page_id, page.clone(), ctx),
            None => self.cache.insert_if_absent(page_id, page.clone()),
        };
        if let Some(dirty_page) = evicted_dirty {
            // Evicted page was dirty, need to write it back
            self.write_evicted_dirty_page(dirty_page, None)?;
        }

        Ok(Some((page, false)))
    }

    /// Read a page without verifying checksum (for encrypted pages)
    ///
    /// Use this when the page content has its own integrity protection
    /// (e.g., AES-GCM authentication tag for encrypted pages).
    pub fn read_page_no_checksum(&self, page_id: u32) -> Result<Page, PagerError> {
        Ok(self.read_page_no_checksum_observed(page_id)?.0)
    }

    /// Like [`Self::read_page_no_checksum`], additionally reporting whether the
    /// page was served from cache (`true`) or loaded from storage (`false`).
    pub fn read_page_no_checksum_observed(&self, page_id: u32) -> Result<(Page, bool), PagerError> {
        super::scan_metrics::record(|m| m.logical_page_reads += 1);
        loop {
            if let Some(found) = self.read_page_now(page_id, false, None)? {
                return Ok(found);
            }
            self.wait_to_retry_read();
        }
    }

    /// Write a page (cache-aware)
    pub fn write_page(&self, page_id: u32, page: Page) -> Result<(), PagerError> {
        self.write_page_inner(page_id, page, None)
    }

    /// Write a page using a bounded [`RingBufferContext`] (`16 MiB` `BulkWrite`
    /// ring for bulk loads/compactions so dirty writes recycle their own ring
    /// slots instead of evicting the hot OLTP working set).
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
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }

        pager_io::check_page_identity(&page, page_id)?;
        // Raw B-tree clients can also store RER2 envelopes. Fence before a
        // dictionary-bearing leaf is admitted to the cache or ownership WAL.
        let compact = reddb_file::file_format::FILE_CAPABILITY_COMPACT_VALUES;
        if page.right_child() != 0
            && page.page_type()? == PageType::BTreeLeaf
            && self.header_read()?.required_capabilities & compact == 0
        {
            self.fence_required_capabilities(compact)?;
        }
        self.capture_page_before_write(page_id)?;

        // Update checksum
        page.update_checksum();

        // Add to cache and mark dirty. If the cache had to evict one or more
        // dirty entries, write them through immediately — evicted dirty pages
        // will never be flushed otherwise (same bug fixed in `allocate_page`).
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

    /// Write a page without updating checksum (for encrypted pages)
    ///
    /// Use this when the page content has its own integrity protection
    /// (e.g., AES-GCM authentication tag for encrypted pages).
    pub fn write_page_no_checksum(&self, page_id: u32, page: Page) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }

        self.capture_page_before_write(page_id)?;

        // Add to cache and mark dirty (no checksum update). Same
        // eviction-write-through guard as `write_page`.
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

    /// Allocate a new page
    pub fn allocate_page(&self, page_type: PageType) -> Result<Page, PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }

        // Try to get from freelist first
        let page_id = if self.batch_active()? {
            // Prepared frames may extend the file but cannot reuse allocator
            // state whose published roots still name the old ownership.
            let mut header = self.header_write()?;
            let id = header.page_count;
            header.page_count = id
                .checked_add(1)
                .ok_or_else(|| PagerError::InvalidDatabase("page count overflow".into()))?;
            *self.header_dirty_lock()? = true;
            id
        } else {
            let mut freelist = self.freelist_write()?;
            // A previous fence can fail after loading the trunk into memory.
            // Retry it before the fast path can consume any of those pages.
            self.complete_allocation_fence()?;
            let evacuate = self
                .evacuate_to_tail
                .load(std::sync::atomic::Ordering::Acquire);
            let next_mem = if evacuate {
                None
            } else {
                freelist.next_in_memory_page()
            };
            if let Some(id) = next_mem {
                self.record_ownership(|wal| wal.reserve_pages(id, 1))?;
                let id = freelist
                    .allocate()
                    .expect("free page checked while allocator is locked");
                self.allocation_reused
                    .store(true, std::sync::atomic::Ordering::Release);
                id
            } else if !evacuate && freelist.trunk_head() != 0 {
                let trunk_id = freelist.trunk_head();

                let trunk = self.read_page(trunk_id).map_err(|e| match e {
                    PagerError::PageNotFound(_) => {
                        PagerError::InvalidDatabase("Freelist trunk missing".to_string())
                    }
                    other => other,
                })?;
                if trunk.page_id() != trunk_id {
                    return Err(PagerError::InvalidDatabase(
                        "misdirected freelist trunk".into(),
                    ));
                }

                // Persist ownership of every page detached from the trunk
                // before either superblock stops naming that trunk.
                let mut detached = FreeList::new();
                detached
                    .load_from_trunk(&trunk)
                    .map_err(|e| PagerError::InvalidDatabase(format!("Freelist: {e}")))?;
                let mut pages = Vec::new();
                let mut seen = std::collections::HashSet::new();
                let page_count = self.page_count()?;
                while let Some(id) = detached.allocate() {
                    if id < FIRST_ALLOCATABLE_PAGE || id >= page_count || !seen.insert(id) {
                        return Err(PagerError::InvalidDatabase(
                            "invalid freelist trunk page".into(),
                        ));
                    }
                    pages.push(id);
                }
                let mut journaled = false;
                self.record_ownership(|wal| {
                    journaled = wal.has_page_ownership_journal()?;
                    Ok(())
                })?;
                if !journaled {
                    self.allocate_unjournaled_trunk(&mut freelist, trunk, &pages)?
                } else {
                    self.record_ownership(|wal| wal.detach_free_pages(&pages))?;

                    freelist
                        .load_from_trunk(&trunk)
                        .map_err(|e| PagerError::InvalidDatabase(format!("Freelist: {}", e)))?;
                    freelist.sort_lowest_first_for_allocation();
                    let mut header = self.header_write()?;
                    header.freelist_head = freelist.trunk_head();
                    *self.header_dirty_lock()? = true;
                    drop(header);
                    // The consumed trunk itself becomes reusable. Forget its old
                    // allocator role durably before cache eviction can overwrite it.
                    // Keep the allocator locked so another allocator cannot race
                    // ahead of this fence. A failed fence leaves allocation stopped.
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
                    id
                }
            } else {
                // No free pages, extend file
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

        // Write to cache. The evicted page (if any) is dirty by
        // definition — `cache.insert_dirty` only returns `Some` when it
        // had to evict a dirty entry to make room. The previous
        // version dropped that return value, which silently lost
        // writes whenever a freshly-allocated page caused an LRU
        // eviction. This shows up under heavy ingest as
        // "B-tree insert error: Pager error: I/O error: failed to
        // fill whole buffer" later, when something tries to read
        // back the never-flushed page. Mirror `read_page`'s
        // handling: write the evicted page through immediately so
        // the on-disk image stays consistent.
        if let Some(dirty_page) = self.cache.insert_dirty(page_id, page.clone()) {
            self.write_evicted_dirty_page(dirty_page, Some(page_id))?;
        }

        Ok(page)
    }

    /// Allocate `count` pages of `page_type`, invoke `fill(&ids, &mut pages)`
    /// once, checksum once, and persist them in a single batched operation
    /// (`B-114b`).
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

    /// Like [`Self::allocate_initialized_pages`], additionally computing and
    /// returning each page's post-checksum BLAKE3 image digest in one pass
    /// (parallelized when `full` is enabled and `count >= 16`).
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
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }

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
                    let trunk = self.read_page(trunk_id).map_err(|e| match e {
                        PagerError::PageNotFound(_) => {
                            PagerError::InvalidDatabase("Freelist trunk missing".to_string())
                        }
                        other => other,
                    })?;
                    if trunk.page_id() != trunk_id {
                        return Err(PagerError::InvalidDatabase(
                            "misdirected freelist trunk".into(),
                        ));
                    }
                    let mut detached = FreeList::new();
                    detached
                        .load_from_trunk(&trunk)
                        .map_err(|e| PagerError::InvalidDatabase(format!("Freelist: {e}")))?;
                    let mut pages = Vec::new();
                    let mut seen = std::collections::HashSet::new();
                    let page_count = self.page_count()?;
                    while let Some(id) = detached.allocate() {
                        if id < FIRST_ALLOCATABLE_PAGE || id >= page_count || !seen.insert(id) {
                            return Err(PagerError::InvalidDatabase(
                                "invalid freelist trunk page".into(),
                            ));
                        }
                        pages.push(id);
                    }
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
                // Reserve the entire contiguous tail run in ONE ownership call.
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
                if pages.len() >= 16 {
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
                if pages.len() >= 16 {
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
            // Mandatory durability barrier: every page reservation MUST be
            // durable in the ownership WAL before any unpublished page image
            // reaches its home offset in the `.rdb` file.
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

    /// Issue a file data sync without flushing cache or superblocks (used by
    /// off-lock pre-writers that have already streamed unpublished overflow
    /// pages directly to disk, `B-114b`).
    pub fn sync_file_data(&self) -> Result<(), PagerError> {
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Ok(());
        }
        let file = self.file_read()?;
        file.sync_all()?;
        Ok(())
    }

    /// Keep untouched free IDs reachable on disk when no ownership epoch can
    /// recover a detached trunk. Removing one ID costs one protected page write;
    /// checkpoint/replay epochs retain their batched, journaled allocation path.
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
            // The empty trunk itself is the last available page. Fence both
            // superblocks before it can be overwritten as user data.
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

    /// Reserve a contiguous extent of vector pages.
    pub fn reserve_contig_extent(&self, n_pages: u32) -> Result<ExtentId, PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }
        if n_pages == 0 {
            return Err(PagerError::InvalidDatabase(
                "contiguous extent must reserve at least one page".to_string(),
            ));
        }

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

    /// Free a page (return to freelist)
    pub fn free_page(&self, page_id: u32) -> Result<(), PagerError> {
        if self.batch_active()? {
            return Err(PagerError::InvalidDatabase(
                "prepared DWB batches cannot retire published pages".into(),
            ));
        }
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }

        let mut deferred = self
            .deferred_reclamation
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        if deferred.enabled {
            if page_id < FIRST_ALLOCATABLE_PAGE || page_id >= self.page_count()? {
                return Err(PagerError::InvalidDatabase(
                    "invalid deferred free page".into(),
                ));
            }
            // The host waits for this record only once the generation is
            // published: see `WalBarrier::retire_deferred_page`.
            self.record_ownership(|wal| wal.retire_deferred_page(page_id))?;
            // Keep dirty forwarding/empty nodes until publication. An
            // incidental flush must leave the previous root traversable.
            deferred.pending.insert(page_id);
            return Ok(());
        }
        drop(deferred);

        self.record_ownership(|wal| wal.retire_pages(&[page_id]))?;

        // Remove from cache
        self.cache.remove(page_id);

        // Add to freelist
        let mut freelist = self.freelist_write()?;
        freelist.free(page_id);

        *self.header_dirty_lock()? = true;
        self.superblock_slots_synced
            .store(0, std::sync::atomic::Ordering::Release);

        Ok(())
    }

    pub fn enable_deferred_reclamation(&self) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.deferred_reclamation
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?
            .enabled = true;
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
        if pages
            .iter()
            .any(|id| *id < FIRST_ALLOCATABLE_PAGE || *id >= count)
        {
            return Err(PagerError::InvalidDatabase(
                "invalid persisted deferred free page".into(),
            ));
        }
        let mut deferred = self
            .deferred_reclamation
            .lock()
            .map_err(|_| PagerError::LockPoisoned)?;
        deferred.pending.extend(pages);
        deferred.published.extend(pages);
        Ok(())
    }

    /// The caller has durably published a catalog that retains `retained`
    /// and no longer names `released`, after waiting for old tree readers.
    pub fn complete_deferred_publication(
        &self,
        retained: &[u32],
        released: &[u32],
    ) -> Result<(), PagerError> {
        self.complete_deferred_publication_inner(retained, released, true)
    }

    /// Same as [`Self::complete_deferred_publication`], when the caller has
    /// already durably journaled `released` via [`Self::record_retirement_intent`]
    /// in the same ownership epoch before catalog publication.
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

    /// Record the pages whose catalog ownership is about to be retired.
    pub fn record_retirement_intent(&self, pages: &[u32]) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }
        let page_count = self.page_count()?;
        let mut seen = std::collections::HashSet::with_capacity(pages.len());
        if pages
            .iter()
            .any(|id| *id < FIRST_ALLOCATABLE_PAGE || *id >= page_count || !seen.insert(*id))
        {
            return Err(PagerError::InvalidDatabase(
                "invalid retirement intent".into(),
            ));
        }
        self.record_ownership(|wal| wal.retire_pages(pages))
    }

    /// Return a fully validated, unpublished tree generation in one allocator
    /// mutation. Call only after its removal from the manifest is durable.
    pub fn free_retired_pages(&self, pages: &[u32]) -> Result<(), PagerError> {
        self.free_retired_pages_inner(pages, true)
    }

    /// Same as [`Self::free_retired_pages`], when the caller has already
    /// durably journaled every page in `pages` via [`Self::record_retirement_intent`]
    /// in the same ownership epoch prior to manifest publication.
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
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }
        let page_count = self.page_count()?;
        if pages
            .iter()
            .any(|id| *id < FIRST_ALLOCATABLE_PAGE || *id >= page_count)
        {
            return Err(PagerError::InvalidDatabase(
                "invalid retired page range".into(),
            ));
        }
        let mut seen = std::collections::HashSet::with_capacity(pages.len());
        if pages.iter().any(|id| !seen.insert(*id)) {
            return Err(PagerError::InvalidDatabase("duplicate retired page".into()));
        }
        let mut freelist = self.freelist_write()?;
        if freelist.contains_any(&seen) {
            return Err(PagerError::InvalidDatabase(
                "retired page is already free".into(),
            ));
        }
        // Some free pages remain in on-disk trunks until allocation reaches
        // them. Check those too before changing the cache or the allocator.
        // The allocator lock prevents concurrent consumption or publication.
        let mut trunk_id = freelist.trunk_head();
        let mut visited = std::collections::HashSet::new();
        while trunk_id != 0 && !seen.is_empty() {
            if trunk_id < FIRST_ALLOCATABLE_PAGE
                || trunk_id >= page_count
                || !visited.insert(trunk_id)
            {
                return Err(PagerError::InvalidDatabase(
                    "invalid freelist trunk chain".into(),
                ));
            }
            let trunk = self.read_page(trunk_id)?;
            if trunk.page_id() != trunk_id {
                return Err(PagerError::InvalidDatabase(
                    "misdirected freelist trunk".into(),
                ));
            }
            let mut loaded = FreeList::new();
            let next = loaded
                .load_from_trunk(&trunk)
                .map_err(|error| PagerError::InvalidDatabase(format!("Freelist: {error}")))?;
            while let Some(id) = loaded.allocate() {
                if id < FIRST_ALLOCATABLE_PAGE || id >= page_count {
                    return Err(PagerError::InvalidDatabase(
                        "invalid free page range".into(),
                    ));
                }
                if seen.contains(&id) {
                    return Err(PagerError::InvalidDatabase(
                        "retired page is already free".into(),
                    ));
                }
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
        if pages
            .iter()
            .any(|id| *id < FIRST_ALLOCATABLE_PAGE || *id >= page_count || !remaining.insert(*id))
        {
            return Err(PagerError::InvalidDatabase(
                "invalid recovery page set".into(),
            ));
        }
        let requested = remaining.clone();
        freelist
            .remove_existing_from(&requested, &mut remaining)
            .map_err(|error| PagerError::InvalidDatabase(format!("Freelist: {error}")))?;
        let mut trunk_id = freelist.trunk_head();
        let mut visited = std::collections::HashSet::new();
        while trunk_id != 0 {
            if trunk_id < FIRST_ALLOCATABLE_PAGE
                || trunk_id >= page_count
                || !visited.insert(trunk_id)
            {
                return Err(PagerError::InvalidDatabase(
                    "invalid freelist trunk chain".into(),
                ));
            }
            let trunk = self.read_page(trunk_id)?;
            if trunk.page_id() != trunk_id {
                return Err(PagerError::InvalidDatabase(
                    "misdirected freelist trunk".into(),
                ));
            }
            let mut loaded = FreeList::new();
            let next = loaded
                .load_from_trunk(&trunk)
                .map_err(|error| PagerError::InvalidDatabase(format!("Freelist: {error}")))?;
            while let Some(id) = loaded.allocate() {
                if id < FIRST_ALLOCATABLE_PAGE || id >= page_count {
                    return Err(PagerError::InvalidDatabase(
                        "invalid free page range".into(),
                    ));
                }
                if requested.contains(&id) && !remaining.remove(&id) {
                    return Err(PagerError::InvalidDatabase(
                        "duplicate recovery page".into(),
                    ));
                }
            }
            trunk_id = next.unwrap_or(0);
        }
        Ok(remaining)
    }

    /// Add proven-unowned pages to the allocator exactly once during recovery.
    /// The caller must exclude all allocation and publication until this state
    /// has been synced to both superblocks and the journal is completed.
    pub fn recover_unowned_pages(&self, pages: &[u32]) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }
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

    /// Reject a recovery plan if any page it must preserve is already free.
    /// The caller must exclude allocation and freelist mutation during recovery.
    pub fn validate_owned_pages(&self, pages: &[u32]) -> Result<(), PagerError> {
        let page_count = self.page_count()?;
        let freelist = self.freelist_write()?;
        let absent = self.pages_not_in_freelist(pages, &freelist, page_count)?;
        if absent.len() != pages.len() {
            return Err(PagerError::InvalidDatabase(
                "owned recovery page is free".into(),
            ));
        }
        Ok(())
    }

    /// True when no dirty pages, dirty header, dirty freelist, or un-mirrored
    /// allocation reuse remain pending on disk.
    fn is_clean_on_disk(&self) -> Result<bool, PagerError> {
        Ok(self.cache.dirty_page_ids(1).is_empty()
            && !*self.header_dirty_lock()?
            && !self.freelist_write()?.is_dirty()
            && !self
                .allocation_reused
                .load(std::sync::atomic::Ordering::Acquire))
    }

    /// Persist the current allocator in both fallback copies during recovery.
    /// The caller must exclude allocation until journal completion is durable.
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

    /// Get database header
    /// Pages available to the allocator, including pages on unloaded trunks.
    pub fn free_page_count(&self) -> Result<u32, PagerError> {
        Ok(self.freelist_write()?.total_free())
    }

    /// True if any free pages exist in memory or on persisted freelist trunks
    /// (accurate even immediately after reopen before trunks are loaded).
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
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }

        let mut header = self.header_write()?;
        header.physical = physical;
        *self.header_dirty_lock()? = true;
        Ok(())
    }

    /// Get page count
    pub fn page_count(&self) -> Result<u32, PagerError> {
        Ok(self.header_read()?.page_count)
    }

    /// Flush all dirty pages to disk
    pub fn flush(&self) -> Result<(), PagerError> {
        let _ = self.flush_returning_synced()?;
        Ok(())
    }

    /// Flush all dirty pages to disk, returning `true` iff a `file.sync_all()`
    /// barrier already ran after the final write in this flush.
    fn flush_returning_synced(&self) -> Result<bool, PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Ok(false);
        }

        // Persist freelist to trunk pages when dirty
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
            // Every page ID popped from `freelist.free_pages` (or freshly
            // appended beyond `header.page_count`) was already detached &
            // fenced out of both live superblocks before entering `free_pages`.
            // Therefore no live superblock `freelist_head` points to any of
            // these brand-new trunk pages until `write_header()` runs below:
            // writing them straight home + `sync_all()` has zero torn-write
            // hazard and avoids an 8-fsync guarded DWB frame per checkpoint
            // as well as cache eviction of hot data pages.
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
                    // Trunk publication can evict dirty data. Keep it in the same
                    // WAL-first, double-write-protected batch as resident pages.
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

        // Write header if dirty (`commit_superblock` calls `file.sync_all()`).
        if !batch_active && *self.header_dirty_lock()? {
            self.write_header()?;
            synced_after_writes = true;
        }

        Ok(synced_after_writes)
    }

    // 256 images plus one DWB frame use about 5 MiB regardless of cache size.
    const FLUSH_BATCH_PAGES: usize = 256;

    fn write_cached_pages(&self, max: usize) -> Result<usize, PagerError> {
        // Batch dirty IDs, not every resident ID: otherwise a few edits in
        // a mostly clean cache pay a protected write per cache-sized slice.
        // Physical order also avoids arbitrary seeks among each batch's homes.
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
        // Every image's WAL must be durable before its home write, including
        // dirty data evicted while publishing freelist trunks. LSN zero is
        // reserved for pages not produced by a WAL append.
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

    /// Sync file to disk (fsync)
    pub fn sync(&self) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let mut synced = self.flush_returning_synced()?;

        if self
            .allocation_reused
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            // flush published the current allocator in one slot. Mirror that
            // ownership before callers publish roots that use reclaimed pages;
            // recovery through the sibling slot must never allocate them again.
            if let Err(error) = self.write_header_and_sync() {
                self.allocation_reused
                    .store(true, std::sync::atomic::Ordering::Release);
                return Err(error);
            }
            synced = true;
        }

        if !synced {
            let file = self.file_write()?;
            file.sync_all()?;
        }

        Ok(())
    }

    /// Crash-safe physical file shrink: reclaim contiguous free pages at the
    /// tail `[new_page_count..old_page_count)` down to `FIRST_ALLOCATABLE_PAGE`.
    ///
    /// Order of durability barriers:
    /// 1. `self.sync()` guarantees zero dirty cache pages and mirrored allocator state.
    /// 2. Merge persisted trunks into a cloned `FreeList` and compute the contiguous
    ///    free tail. Return `Ok(0)` immediately with zero writes if nothing is free at
    ///    the tail.
    /// 3. Spill remaining `< new_page_count` free pages into trunks hosted exclusively
    ///    on `< new_page_count` pages, DWB-write them, and publish the shrunk
    ///    `header.page_count` + `header.freelist_head` to **both** superblock slots.
    /// 4. Evict `[new_page_count..old_page_count)` from cache and shrink the file via
    ///    `set_len` + `sync_all`.
    ///
    /// Order in-memory free pages so subsequent `allocate_page()` calls pop the
    /// lowest page IDs first (used by `VACUUM FULL` to evacuate high pages so
    /// `truncate_trailing_free_pages()` can physically shrink the `.rdb` file).
    pub fn sort_in_memory_freelist_lowest_first(&self) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let mut freelist = self.freelist_write()?;
        freelist.sort_lowest_first_for_allocation();
        Ok(())
    }

    /// Temporarily force new allocations to extend the file tail instead of
    /// consuming low freelist holes, returning an RAII guard that restores
    /// normal freelist reuse on drop.
    pub fn evacuate_to_tail_guard(&self) -> EvacuateToTailGuard<'_> {
        self.evacuate_to_tail
            .store(true, std::sync::atomic::Ordering::Release);
        EvacuateToTailGuard(&self.evacuate_to_tail)
    }

    /// Flush all dirty pages and mirror any prior allocation reuse before inspecting.
    pub fn truncate_trailing_free_pages(&self) -> Result<u32, PagerError> {
        self.truncate_trailing_free_pages_inner(false)
    }

    /// Merge multi-trunk freelist chains into a single lowest-first trunk order
    /// (so subsequent allocations consume the lowest free page IDs across the
    /// whole file) and physically truncate any contiguous free tail.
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

        // Flush all dirty pages and mirror any prior allocation reuse before inspecting.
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

        // Spill any remaining interior free pages (< new_page_count) to trunks hosted
        // strictly within < new_page_count, preferring pages NOT in `reclaimed_trunks`
        // so live superblock trunks are never overwritten in place unless unavoidable.
        let mut overflow_alloc = false;
        let trunks = inspected.flush_to_trunks_avoiding(0, &reclaimed_trunks, || {
            overflow_alloc = true;
            new_page_count
        });
        if overflow_alloc {
            return Err(PagerError::InvalidDatabase(
                "freelist trunk unexpectedly extended truncated tail".into(),
            ));
        }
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
                // None of these new trunk pages are referenced by either live
                // superblock's `freelist_head` until the superblock pair commits
                // below: direct home write + `sync_all()` is crash-safe without
                // an 8-fsync guarded DWB frame.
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

        // Publish shrunk page_count & freelist_head durably to BOTH superblock slots
        // before physically truncating the file.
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

    /// Get cache statistics
    pub fn cache_stats(&self) -> super::page_cache::CacheStats {
        self.cache.stats()
    }

    /// Pages currently resident in the page cache. Slots are fixed size, so
    /// this times the page size is the cache's memory footprint (ADR 0073 §2).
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

    /// Whether reading this page needs no storage. Never waits; see
    /// [`super::page_cache::PageCache::contains_now`].
    pub fn page_is_cached(&self, page_id: u32) -> bool {
        self.cache.contains_now(page_id)
    }

    /// Preallocated page-cache slots — the sizing this process derived from
    /// its page-cache budget share.
    pub fn cache_capacity(&self) -> usize {
        self.cache.capacity()
    }

    /// Never race a flush that has temporarily marked its images clean.
    pub fn retarget_cache(&self, pages: usize) {
        if let Some(_ownership) = self.ownership_mutations.try_lock() {
            self.cache.retarget(pages);
        }
    }

    pub fn cache_target(&self) -> usize {
        self.cache.target()
    }

    /// Count dirty pages currently in the page cache.
    pub fn dirty_page_count(&self) -> usize {
        self.cache.dirty_count()
    }

    /// Estimated fraction of the page cache holding dirty pages.
    /// Returned in `[0, 1]`. Used by the background writer to
    /// decide when to kick in aggressive flushing.
    pub fn dirty_fraction(&self) -> f64 {
        let capacity = self.cache.target().max(1) as f64;
        (self.cache.dirty_count() as f64 / capacity).min(1.0)
    }

    /// Flush up to `max` dirty pages from the cache. Returns the
    /// number actually written. Background-writer entry point —
    /// reuses the same persistence path as `flush()` but bounded.
    pub fn flush_some_dirty(&self, max: usize) -> Result<usize, PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only || max == 0 || self.batch_active()? {
            return Ok(0);
        }
        let count = self.write_cached_pages(max)?;
        // Unpublished pages can skip the DWB. Drain their data now without
        // publishing the allocator or the manifest ahead of the final sync.
        if count != 0 {
            if let Err(error) = self.file_write()?.sync_data() {
                self.writeback_failed
                    .store(true, std::sync::atomic::Ordering::Release);
                return Err(error.into());
            }
        }
        Ok(count)
    }

    /// Get database file path
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Return the exclusively owned handle. Callers must complete their
    /// publication boundary before consuming the pager.
    pub fn into_inner(self) -> F {
        self.file
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Check if database is read-only
    pub fn is_read_only(&self) -> bool {
        self.config.read_only
    }

    /// Snapshot up to `max_pages` allocatable hot resident page IDs sorted
    /// ascending for cold-start working-set warmup manifests (`M-19`).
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

    /// Validate and install a clean page into the page cache during cold-start
    /// pre-warming without evicting or overwriting existing resident entries.
    ///
    /// Enforces the exact same checksum, page-identity, WAL-LSN authority, and
    /// read-only DWB overlay precedence checks as [`Self::read_page_raw`],
    /// silently skipping any page that fails validation so cold-start pre-warming
    /// can never fail `Pager::open` or bypass integrity/LSN checks.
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

    /// Get file size in bytes
    pub fn file_size(&self) -> Result<u64, PagerError> {
        let file = self.file_read()?;
        Ok(file.file_len()?)
    }

    /// Clear the in-file DWB zone with valid reserved pages.
    fn clear_dwb_zone(&self) -> Result<(), PagerError> {
        let mut file = self.file_write()?;
        Ok(pager_io::clear_dwb_zone(&mut *file)?)
    }

    /// Read catalog authority from the newest sealed slot, independently of the
    /// cached ordinary header fields.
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

    /// Read the sealed catalog root, or page 1 for a legacy bootstrap header.
    ///
    /// ADR 0074 §2: manifest corruption fails the open didactically, naming the
    /// zone — it never falls back to a sidecar and never returns garbage.
    pub fn read_manifest_page(&self) -> Result<Page, PagerError> {
        let _ownership = self.lock_ownership_mutations();
        let root = self.manifest_page_id()?;
        self.read_page(root)
            .map_err(|_| PagerError::ManifestZoneCorrupt(self.path.clone()))
    }

    /// The new catalog and all its children must already be durable. Both
    /// fallback headers stop naming its predecessor before that root is freed.
    pub fn publish_manifest_reference(
        &self,
        reference: reddb_file::page_proof::PageReference,
    ) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }
        if reference.page_id < FIRST_ALLOCATABLE_PAGE
            || reference.page_id >= self.page_count()?
            || reference.digest == [0; 32]
            || self.header_read()?.required_capabilities & reddb_file::FILE_CAPABILITY_CATALOG_ROOT
                == 0
        {
            return Err(PagerError::InvalidDatabase(
                "invalid catalog generation publication".into(),
            ));
        }
        let header = self.header_read()?.clone();
        // From here a crash may find this generation published.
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

    /// Write pages through the double-write buffer for torn page protection.
    ///
    /// 1. Write pages to the in-file DWB zone with a header (magic + count + checksum)
    /// 2. fsync the DWB zone
    /// 3. Write all pages to their final locations in the .rdb file
    /// 4. Clear the DWB zone (marks as consumed)
    fn write_pages_through_dwb(&self, pages: &[(u32, Page)]) -> Result<(), PagerError> {
        if self.config.read_only {
            return Err(PagerError::ReadOnly);
        }
        self.record_ownership(|wal| wal.flush_page_ownership())?;
        // Keep the file locked through staging, home writes and clearing so
        // another page writer cannot interleave with a protected batch.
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
                // A frame costs nine syncs for 63 pages, and a checkpoint
                // writes mostly pages of the generation it is building: nine
                // frames for one that changed 20 small tables. Those pages
                // go straight home; `sync` makes them durable before the
                // manifest names them. So do the published pages a delta
                // rewrites in place: their first images are in the WAL before
                // this write, and recovery restores them for a generation
                // that was not published. A store with 173 tables paid one
                // frame for every 63 of those, most of a second on its disk.
                // The catalog root, the page the manifest will name, keeps
                // its frame. Group adjacent unguarded homes in bounded runs.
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
            // Set this while holding the file lock: a waiting writer must not
            // replace the recovery frame after an interrupted home write.
            self.writeback_failed
                .store(true, std::sync::atomic::Ordering::Release);
        }
        result
    }

    /// Recover from double-write buffer after a crash.
    ///
    /// If the DWB zone contains valid pages, they were written before the crash
    /// interrupted writing to their home locations. Re-apply them.
    fn recover_from_dwb(&self) -> Result<(), PagerError> {
        let mut file = self.file_write()?;
        if !self.config.read_only
            && !self.dwb_enabled
            && pager_io::requires_dwb_publication(&mut *file)?
        {
            return Err(PagerError::InvalidDatabase(
                "DWB generation authority requires protected page writes".into(),
            ));
        }
        if self.config.read_only {
            for (id, page) in pager_io::read_dwb_pages(&mut *file)? {
                // The DWB checksum seals raw bytes, which may be ciphertext.
                // Normal reads check the page checksum; encryption hosts use
                // read_page_no_checksum and authenticate after decrypting.
                self.install_read_only_page(id, page)?;
            }
            return Ok(());
        }
        Ok(pager_io::recover_from_dwb(&mut *file)?)
    }

    /// Install a validated recovery image only in this reader's private view.
    /// The source and ordinary mutation APIs remain read-only. Bound pinned
    /// images by the cache budget (with room for one complete DWB frame).
    pub fn restore_read_only_page(&self, page_id: u32, page: Page) -> Result<(), PagerError> {
        if !self.config.read_only || page_id == 0 || page.page_id() != page_id {
            return Err(PagerError::InvalidDatabase(
                "invalid read-only recovery image".into(),
            ));
        }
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
        if images.len() >= limit && !images.contains_key(&page_id) {
            return Err(PagerError::InvalidDatabase(
                "read-only recovery exceeds the page cache budget".into(),
            ));
        }
        images.insert(page_id, page);
        Ok(())
    }

    /// Finish a consumed trunk's durable ownership change, retaining errors
    /// across allocation attempts until both copies have been synchronized.
    /// Called with the freelist locked when consuming or retrying a trunk.
    fn complete_allocation_fence(&self) -> Result<(), PagerError> {
        if self
            .allocation_fence_pending
            .load(std::sync::atomic::Ordering::Acquire)
        {
            // The checkpoint may already have staged a physical header whose
            // native pages are still dirty. Detach the trunk in both slots
            // without publishing that header or clearing its pending write.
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

    /// Write header and sync to disk (public for checkpointer).
    ///
    /// The superblock write syncs the file after it writes its slot, which
    /// covers everything written before it; a second sync here found nothing
    /// to write and still went to the device.
    pub fn write_header_and_sync(&self) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.write_header()
    }

    /// Set the checkpoint_in_progress flag in the header.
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

    /// Update the checkpoint LSN and clear the in-progress flag.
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
            assert!(message.contains("Preserve the database"), "{message}");
            assert!(message.contains("verified backup"), "{message}");
            assert!(!message.contains("salvage"), "{message}");
            assert!(!message.contains("SCRUB"), "{message}");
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
    fn a_thread_that_must_not_wait_reads_from_a_fast_disk_only() {
        use reddb_file::{OpenMode, StdVfs, Vfs};

        let guard = TempFileGuard::new("slow-disk");
        let open = |create| {
            Pager::open_owned(
                StdVfs
                    .open(&guard.0, OpenMode::create_keep())
                    .expect("open file"),
                guard.0.clone(),
                PagerConfig::default(),
                NoWal,
                create,
            )
            .expect("open pager")
        };
        let pager = open(true);
        let pages: Vec<u32> = (0..4)
            .map(|_| {
                let id = pager
                    .allocate_page(PageType::BTreeLeaf)
                    .expect("allocate page")
                    .page_id();
                pager
                    .write_page(id, pattern_page(id, 1))
                    .expect("write page");
                id
            })
            .collect();
        pager.sync().expect("sync");
        drop(pager);

        let pager = open(false);
        // The real reads of this test must not decide.
        let note = |micros: u64| {
            pager
                .page_read_times
                .note(micros * 1_000, page_read_clock())
        };
        let after_reads_of = |micros| {
            let until = &pager.page_read_times.slow_until;
            until.store(0, std::sync::atomic::Ordering::Relaxed);
            for _ in 0..200 {
                note(micros);
            }
        };
        let read = |page: u32| {
            let cached_only = CachedPagesOnly::install();
            let result = pager.read_page(page);
            assert_eq!(result.is_err(), cached_only.missed());
            result.is_ok()
        };
        after_reads_of(10);
        assert!(read(pages[0]), "a fast disk");
        after_reads_of(10);
        note(5_000);
        assert!(read(pages[1]), "one long read says nothing about the disk");
        after_reads_of(1_000);
        assert!(!read(pages[2]), "a slow disk");
        assert!(read(pages[0]), "a cached page");
        pager.read_page(pages[2]).expect("a thread that may wait");
        after_reads_of(10);
        assert!(read(pages[3]), "the disk is fast again");
    }

    /// A disk with a limit answers fast and then stops until its next period.
    #[test]
    fn a_disk_that_stops_now_and_then_is_slow_for_some_time() {
        const MS: u64 = 1_000_000;
        let times = PageReadTimes::default();
        let fast_reads = |now| {
            for _ in 0..1_000 {
                times.note(MS / 100, now);
            }
        };
        fast_reads(0);
        times.note(90 * MS, 100 * MS);
        fast_reads(200 * MS);
        assert!(times.slow(|| 9_000 * MS), "the next stop may come");
        assert!(!times.slow(|| 9_101 * MS), "no other stop came");
        times.note(60_000 * MS, 70_000 * MS);
        fast_reads(70_000 * MS);
        assert!(times.slow(|| 79_999 * MS));
        assert!(
            !times.slow(|| 80_001 * MS),
            "one stop counts for 10 s at most"
        );
        times.note(9 * MS, 90_000 * MS);
        fast_reads(90_000 * MS);
        assert!(!times.slow(|| 90_001 * MS), "too short for a stop");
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
            let file = vfs
                .open(&guard.0, OpenMode::create_keep())
                .expect("create db file");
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
            .expect("init pager");

            let mut ids = Vec::with_capacity(NUM_PAGES);
            for _ in 0..NUM_PAGES {
                let allocated = pager
                    .allocate_page(PageType::BTreeLeaf)
                    .expect("allocate page");
                let id = allocated.page_id();
                pager
                    .write_page(id, pattern_page(id, 1))
                    .expect("write page");
                ids.push(id);
            }
            pager.sync().expect("sync writer");
            ids
        };

        // Reopen with a tiny cache so random reads overwhelmingly hit cold
        // positional disk I/O concurrently across all 8 threads.
        let file = vfs
            .open(&guard.0, OpenMode::read_only())
            .expect("reopen read-only");
        // Verify positional read path is active on Unix/Windows.
        #[cfg(any(unix, windows))]
        {
            let mut probe = [0u8; PAGE_SIZE];
            assert!(
                matches!(file.read_exact_at(0, &mut probe), Some(Ok(()))),
                "StdFile must support positional read_exact_at on Unix/Windows"
            );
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
            .expect("open reader pager"),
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
                        let page = pager
                            .read_page_no_checksum(page_id)
                            .expect("concurrent no-checksum read");
                        verify_pattern_page(&page, page_id, 1);
                    } else {
                        let page = pager.read_page(page_id).expect("concurrent checksum read");
                        verify_pattern_page(&page, page_id, 1);
                    }
                }
            }));
        }

        for handle in handles {
            handle.join().expect("reader thread should not panic");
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

        let file = vfs
            .open(&guard.0, OpenMode::create_keep())
            .expect("create db file");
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
            .expect("init pager"),
        );

        let mut committed_ids = Vec::with_capacity(INITIAL_PAGES);
        for _ in 0..INITIAL_PAGES {
            let id = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate initial page")
                .page_id();
            pager
                .write_page(id, pattern_page(id, 42))
                .expect("write initial page");
            committed_ids.push(id);
        }
        pager.sync().expect("sync initial pages");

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
                    let page = pager
                        .read_page(page_id)
                        .expect("cold read concurrent with writes");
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
                    .expect("allocate concurrent page")
                    .page_id();
                pager
                    .write_page(id, pattern_page(id, 100 + round))
                    .expect("write concurrent page");
                written_new.push((id, 100 + round));
            }
            if round % 4 == 0 {
                pager.sync().expect("concurrent sync");
            }
        }
        pager.sync().expect("final sync");
        done.store(true, Ordering::Release);

        for handle in readers {
            handle.join().expect("reader thread panicked");
        }

        for (id, generation) in written_new {
            let page = pager.read_page(id).expect("read newly written page");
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
        .expect("open fallback pager");

        let mut ids = Vec::new();
        for _ in 0..16 {
            let id = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate")
                .page_id();
            pager
                .write_page(id, pattern_page(id, 7))
                .expect("write page");
            ids.push(id);
        }
        pager.sync().expect("sync");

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
        .expect("reopen fallback pager");

        for &id in &ids {
            let verified = reopened.read_page(id).expect("fallback verified read");
            verify_pattern_page(&verified, id, 7);
            let raw_page = reopened
                .read_page_no_checksum(id)
                .expect("fallback unverified read");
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

        // Build deterministic incompressible 8 KiB payloads + small inline + 40 KiB multi-page payloads.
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

        // Phase 1: `BTree::bulk_insert_sorted` with 260 rows (mostly 8 KiB overflow + inline + 40 KiB).
        let tree = BTree::new_verified(Arc::clone(&pager)).expect("verified btree");
        let mut batch1: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(260);
        for i in 0..260usize {
            let key = (i as u64).to_be_bytes().to_vec();
            let val = if i % 25 == 0 {
                make_payload(i, 128) // inline raw
            } else if i % 40 == 1 {
                make_payload(i, 40 * 1024) // multi-page overflow chain (3 pages)
            } else {
                make_payload(i, 8 * 1024) // single-page overflow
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
        // Verify PageCache was NOT flooded by the ~260 streamed overflow pages.
        let dirty_after_bulk = pager.cache.dirty_count();
        assert!(
            dirty_after_bulk < 64,
            "streamed overflow pages must bypass PageCache (dirty_count={dirty_after_bulk})"
        );

        // Phase 2: Pre-write overflow batch directly on raw `Pager` (simulating off-lock
        // `prepare_off_lock_sparse_delta`), `sync_file_data`, then attach proofs +
        // `bulk_insert_preencoded_sorted` into the live `BTree`.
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

        // Cold reopen from disk with strict verification and check EVERY SINGLE ROW (380/380).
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
}
