//! PG 19-inspired split `readahead_distance` / `combine_distance` cold-scan
//! read stream and zero-dependency Linux `io_uring` / `preadv` / `posix_fadvise`
//! prefetch executor.
//!
//! ## Architecture
//!
//! Separates two distinct cold-scan I/O levers (mirroring PostgreSQL 19's
//! `read_stream.c` design):
//!
//! 1. **`readahead_distance` (pages):** How far ahead of the scan cursor to
//!    issue asynchronous lookahead I/O. Starts at `1`, ramps exponentially
//!    (`1 -> 2 -> 4 -> ... -> max_readahead_distance`) on consecutive cold
//!    misses, decays (`distance / 2`, min `1`) on buffer-pool hits, and resets
//!    immediately to `1` on random non-sequential jumps so random OLTP point
//!    lookups pay zero wasted prefetch I/O.
//! 2. **`combine_distance` (pages, capped at [`MAX_COMBINE_BYTES`] = 128 KiB):**
//!    How many physically contiguous pages to coalesce into a single batched
//!    `IORING_OP_READ` / `preadv` / `IORING_OP_FADVISE` / `posix_fadvise`
//!    request. Keeping `combine_distance` decoupled from `readahead_distance`
//!    lets fragmented B-tree leaf chains still prefetch multiple independent
//!    leaves in one `io_uring_enter` syscall while contiguous runs merge into
//!    large sequential DMA transfers.
//!
//! ## Portability & Safety
//!
//! - **Linux (`x86_64`, `aarch64`):** Probes a pure-Rust, zero-dependency
//!   `io_uring` ring (`SYS_io_uring_setup = 425`, `SYS_io_uring_enter = 426`,
//!   `IORING_OP_READ = 22`, `IORING_OP_FADVISE = 24`) with automatic fallback
//!   to `preadv` + `posix_fadvise(POSIX_FADV_WILLNEED)` under Docker seccomp
//!   (`EPERM`), older kernels (`ENOSYS`), or `REDDB_READ_IO_URING=0|false|off`.
//! - **macOS / BSD:** Uses `pread` / `preadv` and `fcntl(F_RDADVISE)`.
//! - **Windows / WASI / ESP32 `nano` (`--no-default-features`):** Compiles
//!   cleanly with zero external crates; reads fall back to portable positional
//!   reads (`crate::vfs::file_read_exact_at`) and async prefetch hints become
//!   clean no-ops while preserving full planner and telemetry fidelity.

use std::io;
use std::sync::atomic::Ordering;

#[cfg(not(target_has_atomic = "64"))]
use portable_atomic::AtomicU64;
#[cfg(target_has_atomic = "64")]
use std::sync::atomic::AtomicU64;

/// Maximum bytes coalesced into a single contiguous read or prefetch run (128 KiB).
pub const MAX_COMBINE_BYTES: usize = 128 * 1024;

/// Default page size used when constructing a standalone default [`ReadStreamConfig`].
pub const DEFAULT_STREAM_PAGE_SIZE: usize = 16 * 1024;

/// Active OS I/O backend chosen by [`ReadStreamExecutor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadStreamBackendKind {
    /// Linux `io_uring` batched `IORING_OP_READ` / `IORING_OP_FADVISE`.
    IoUring,
    /// POSIX `preadv` + `posix_fadvise(POSIX_FADV_WILLNEED)` / macOS `F_RDADVISE`.
    PosixPreadvFadvise,
    /// Portable positional read fallback (Windows, WASI, ESP32 `nano`).
    Portable,
}

impl ReadStreamBackendKind {
    /// Stable low-cardinality label for logs and `/metrics`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::IoUring => "io_uring",
            Self::PosixPreadvFadvise => "posix_preadv_fadvise",
            Self::Portable => "portable",
        }
    }
}

/// Split `readahead_distance` / `combine_distance` configuration for a cold-scan
/// [`ReadStreamPlanner`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadStreamConfig {
    /// Maximum lookahead window in pages (`>= 1`).
    pub readahead_distance: usize,
    /// Maximum contiguous pages coalesced into one I/O submission (`>= 1`).
    pub combine_distance: usize,
    /// Fixed storage page size in bytes (`>= 512`).
    pub page_size: usize,
}

impl Default for ReadStreamConfig {
    fn default() -> Self {
        Self {
            readahead_distance: 8,
            combine_distance: 8,
            page_size: DEFAULT_STREAM_PAGE_SIZE,
        }
    }
}

impl ReadStreamConfig {
    /// Construct a validated configuration with `>= 1` page bounds.
    pub const fn new(readahead_distance: usize, combine_distance: usize, page_size: usize) -> Self {
        let safe_page_size = if page_size < 512 { 512 } else { page_size };
        let safe_readahead = if readahead_distance == 0 {
            1
        } else {
            readahead_distance
        };
        let safe_combine = if combine_distance == 0 {
            1
        } else {
            combine_distance
        };
        Self {
            readahead_distance: safe_readahead,
            combine_distance: safe_combine,
            page_size: safe_page_size,
        }
    }

    /// Maximum contiguous pages per single I/O after enforcing [`MAX_COMBINE_BYTES`].
    pub const fn effective_combine_pages(&self) -> usize {
        let safe_page = if self.page_size < 512 {
            512
        } else {
            self.page_size
        };
        let by_bytes = MAX_COMBINE_BYTES / safe_page;
        let cap = if by_bytes == 0 { 1 } else { by_bytes };
        let wanted = if self.combine_distance == 0 {
            1
        } else {
            self.combine_distance
        };
        if wanted < cap {
            wanted
        } else {
            cap
        }
    }
}

/// A physically contiguous span of storage pages ready for a single coalesced I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContiguousRun {
    /// Starting 0-based page identifier.
    pub start_page: u64,
    /// Number of contiguous pages (`>= 1`).
    pub page_count: usize,
}

impl ContiguousRun {
    /// Byte offset of [`Self::start_page`] for `page_size`.
    pub const fn byte_offset(self, page_size: usize) -> u64 {
        self.start_page.saturating_mul(page_size as u64)
    }

    /// Byte length of the contiguous span for `page_size`.
    pub const fn byte_len(self, page_size: usize) -> usize {
        self.page_count.saturating_mul(page_size)
    }
}

/// Coalesce a slice of page IDs into physically contiguous runs, each bounded by
/// `max_combine_pages` (`>= 1`). Preserves input order without sorting so
/// B-tree leaf-chain order is never disturbed.
pub fn coalesce_page_runs(pages: &[u64], max_combine_pages: usize) -> Vec<ContiguousRun> {
    if pages.is_empty() {
        return Vec::new();
    }
    let cap = max_combine_pages.max(1);
    let mut runs = Vec::with_capacity(pages.len());
    let mut current = ContiguousRun {
        start_page: pages[0],
        page_count: 1,
    };
    for &page_id in &pages[1..] {
        let expected_next = current.start_page.saturating_add(current.page_count as u64);
        if page_id == expected_next && current.page_count < cap {
            current.page_count += 1;
        } else {
            runs.push(current);
            current = ContiguousRun {
                start_page: page_id,
                page_count: 1,
            };
        }
    }
    runs.push(current);
    runs
}

/// Immutable telemetry snapshot of read-stream activity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReadStreamSnapshot {
    /// Active backend kind (`io_uring`, `posix_preadv_fadvise`, or `portable`).
    pub backend: Option<ReadStreamBackendKind>,
    /// Current adaptive lookahead distance in pages.
    pub current_distance: usize,
    /// Configured maximum lookahead distance in pages.
    pub max_readahead_distance: usize,
    /// Effective contiguous combine cap in pages (`<= 128 KiB / page_size`).
    pub effective_combine_pages: usize,
    /// Total contiguous runs submitted for prefetch or batched read.
    pub runs_submitted: u64,
    /// Total pages prefetched via async hints.
    pub pages_prefetched: u64,
    /// Total pages read via batched coalesced reads.
    pub pages_read_batched: u64,
    /// Pages saved from separate syscalls by contiguous coalescing (`pages - runs`).
    pub pages_coalesced: u64,
    /// Batches executed via Linux `io_uring`.
    pub io_uring_batches: u64,
    /// Batches executed via `preadv` / `posix_fadvise` / portable fallback.
    pub fallback_batches: u64,
    /// Total SQEs submitted to Linux `io_uring` (`IORING_OP_READ` + `IORING_OP_FADVISE`).
    pub io_uring_submissions: u64,
    /// Total CQEs completed by Linux `io_uring`.
    pub io_uring_completions: u64,
    /// Total times `io_uring` was unavailable or fell back to `preadv`/`fadvise`/portable.
    pub io_uring_fallbacks: u64,
    /// Total coalesced read runs executed via POSIX `preadv` (or portable positional read).
    pub preadv_hits: u64,
    /// Total coalesced prefetch hint runs executed via `posix_fadvise`/`F_RDADVISE`/portable.
    pub fadvise_hits: u64,
    /// Number of cold-miss ramp-up events.
    pub cold_ramps: u64,
    /// Number of hit or random-jump decay events.
    pub decays: u64,
    /// Number of decays triggered specifically by hot buffer-pool cache hits.
    pub cache_hit_decays: u64,
}

/// Lock-free atomic counters updated by [`ReadStreamExecutor`].
#[derive(Default)]
pub struct ReadStreamCounters {
    runs_submitted: AtomicU64,
    pages_prefetched: AtomicU64,
    pages_read_batched: AtomicU64,
    pages_coalesced: AtomicU64,
    io_uring_batches: AtomicU64,
    fallback_batches: AtomicU64,
    io_uring_submissions: AtomicU64,
    io_uring_completions: AtomicU64,
    io_uring_fallbacks: AtomicU64,
    preadv_hits: AtomicU64,
    fadvise_hits: AtomicU64,
}

impl ReadStreamCounters {
    fn record_runs(&self, runs: &[ContiguousRun], is_read: bool, used_io_uring: bool) {
        let run_count = runs.len() as u64;
        let total_pages: u64 = runs.iter().map(|r| r.page_count as u64).sum();
        let coalesced = total_pages.saturating_sub(run_count);
        self.runs_submitted.fetch_add(run_count, Ordering::Relaxed);
        if is_read {
            self.pages_read_batched
                .fetch_add(total_pages, Ordering::Relaxed);
        } else {
            self.pages_prefetched
                .fetch_add(total_pages, Ordering::Relaxed);
        }
        if coalesced > 0 {
            self.pages_coalesced.fetch_add(coalesced, Ordering::Relaxed);
        }
        if used_io_uring {
            self.io_uring_batches.fetch_add(1, Ordering::Relaxed);
            self.io_uring_submissions
                .fetch_add(run_count, Ordering::Relaxed);
            self.io_uring_completions
                .fetch_add(run_count, Ordering::Relaxed);
        } else {
            self.fallback_batches.fetch_add(1, Ordering::Relaxed);
            self.io_uring_fallbacks.fetch_add(1, Ordering::Relaxed);
            if is_read {
                self.preadv_hits.fetch_add(run_count, Ordering::Relaxed);
            } else {
                self.fadvise_hits.fetch_add(run_count, Ordering::Relaxed);
            }
        }
    }
}

/// Adaptive PG 19-style cold-scan planner decoupling `readahead_distance` from
/// `combine_distance`.
#[derive(Debug, Clone)]
pub struct ReadStreamPlanner {
    config: ReadStreamConfig,
    current_distance: usize,
    last_page: Option<u64>,
    cold_ramps: u64,
    decays: u64,
    cache_hit_decays: u64,
}

impl ReadStreamPlanner {
    /// Create a new planner starting conservatively at `current_distance = 1`.
    pub const fn new(config: ReadStreamConfig) -> Self {
        Self {
            config,
            current_distance: 1,
            last_page: None,
            cold_ramps: 0,
            decays: 0,
            cache_hit_decays: 0,
        }
    }

    /// Current configuration.
    pub const fn config(&self) -> ReadStreamConfig {
        self.config
    }

    /// Current adaptive lookahead distance (`1..=config.readahead_distance`).
    pub const fn current_distance(&self) -> usize {
        self.current_distance
    }

    /// Update the entire configuration (for example, after `HardwareEnvelope`
    /// resolution) while clamping `current_distance`.
    pub fn reconfigure(&mut self, config: ReadStreamConfig) {
        self.config = config;
        self.current_distance = self.current_distance.clamp(1, config.readahead_distance);
    }

    /// Dynamically adjust the lookahead ceiling (for example, halving under
    /// `HardwarePosture::Yielding` PSI pressure) without resetting scan history.
    pub fn set_max_readahead_distance(&mut self, max_pages: usize) {
        let clamped = max_pages.max(1);
        self.config.readahead_distance = clamped;
        if self.current_distance > clamped {
            self.current_distance = clamped;
        }
    }

    /// Reset adaptive state (e.g., at the start of a fresh scan or seek).
    pub fn reset(&mut self) {
        self.current_distance = 1;
        self.last_page = None;
    }

    /// Record a cold storage miss for `page_id` and return the updated
    /// lookahead distance.
    ///
    /// - Consecutive sequential or forward-strided misses within the current
    ///   lookahead horizon ramp `current_distance` exponentially
    ///   (`1 -> 2 -> 4 -> ... -> max_readahead_distance`).
    /// - Random jumps outside the lookahead horizon immediately collapse
    ///   `current_distance` back to `1` so random OLTP workloads never trigger
    ///   wasted prefetch I/O.
    pub fn record_miss(&mut self, page_id: u64) -> usize {
        let max_dist = self.config.readahead_distance.max(1);
        if let Some(prev) = self.last_page {
            let forward_delta = page_id.checked_sub(prev);
            let is_sequential_window = matches!(
                forward_delta,
                Some(delta) if delta >= 1 && delta <= (max_dist.max(4) as u64)
            );
            if is_sequential_window {
                let next = self.current_distance.saturating_mul(2).min(max_dist);
                if next > self.current_distance {
                    self.cold_ramps = self.cold_ramps.saturating_add(1);
                }
                self.current_distance = next.max(1);
            } else {
                if self.current_distance > 1 {
                    self.decays = self.decays.saturating_add(1);
                }
                self.current_distance = 1;
            }
        } else {
            self.current_distance = 1;
        }
        self.last_page = Some(page_id);
        self.current_distance
    }

    /// Record a buffer-pool hit, decaying `current_distance` smoothly (`d / 2`,
    /// min `1`) so hot resident scans stop issuing redundant kernel hints.
    pub fn record_hit(&mut self) -> usize {
        if self.current_distance > 1 {
            self.current_distance = (self.current_distance / 2).max(1);
            self.decays = self.decays.saturating_add(1);
            self.cache_hit_decays = self.cache_hit_decays.saturating_add(1);
        }
        self.current_distance
    }

    /// Plan coalesced lookahead runs for an arbitrary slice of upcoming page
    /// IDs (e.g., B-tree leaf chain or bitmap heap scan), bounded by both
    /// `current_distance` and `effective_combine_pages()`.
    pub fn plan_lookahead_runs(&self, upcoming_pages: &[u64]) -> Vec<ContiguousRun> {
        let take = upcoming_pages.len().min(self.current_distance.max(1));
        coalesce_page_runs(
            &upcoming_pages[..take],
            self.config.effective_combine_pages(),
        )
    }

    /// Plan coalesced sequential runs starting at `start_page` for up to
    /// `min(max_pages, current_distance)` pages.
    pub fn plan_sequential_runs(&self, start_page: u64, max_pages: usize) -> Vec<ContiguousRun> {
        let total = max_pages.min(self.current_distance.max(1));
        if total == 0 {
            return Vec::new();
        }
        let combine = self.config.effective_combine_pages();
        let mut runs = Vec::with_capacity(total.div_ceil(combine));
        let mut offset = 0usize;
        while offset < total {
            let count = (total - offset).min(combine);
            runs.push(ContiguousRun {
                start_page: start_page.saturating_add(offset as u64),
                page_count: count,
            });
            offset += count;
        }
        runs
    }

    /// Build a diagnostic snapshot combining planner state with executor counters.
    pub fn snapshot(&self, executor: Option<&ReadStreamExecutor>) -> ReadStreamSnapshot {
        let (
            backend,
            runs_submitted,
            pages_prefetched,
            pages_read_batched,
            pages_coalesced,
            io_uring_batches,
            fallback_batches,
            io_uring_submissions,
            io_uring_completions,
            io_uring_fallbacks,
            preadv_hits,
            fadvise_hits,
        ) = match executor {
            Some(exec) => (
                Some(exec.backend_kind()),
                exec.counters.runs_submitted.load(Ordering::Relaxed),
                exec.counters.pages_prefetched.load(Ordering::Relaxed),
                exec.counters.pages_read_batched.load(Ordering::Relaxed),
                exec.counters.pages_coalesced.load(Ordering::Relaxed),
                exec.counters.io_uring_batches.load(Ordering::Relaxed),
                exec.counters.fallback_batches.load(Ordering::Relaxed),
                exec.counters.io_uring_submissions.load(Ordering::Relaxed),
                exec.counters.io_uring_completions.load(Ordering::Relaxed),
                exec.counters.io_uring_fallbacks.load(Ordering::Relaxed),
                exec.counters.preadv_hits.load(Ordering::Relaxed),
                exec.counters.fadvise_hits.load(Ordering::Relaxed),
            ),
            None => (None, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
        };
        ReadStreamSnapshot {
            backend,
            current_distance: self.current_distance,
            max_readahead_distance: self.config.readahead_distance,
            effective_combine_pages: self.config.effective_combine_pages(),
            runs_submitted,
            pages_prefetched,
            pages_read_batched,
            pages_coalesced,
            io_uring_batches,
            fallback_batches,
            io_uring_submissions,
            io_uring_completions,
            io_uring_fallbacks,
            preadv_hits,
            fadvise_hits,
            cold_ramps: self.cold_ramps,
            decays: self.decays,
            cache_hit_decays: self.cache_hit_decays,
        }
    }
}

// ---------------------------------------------------------------------------
// Linux zero-dependency `io_uring` batched READ / FADVISE backend
// ---------------------------------------------------------------------------

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod linux_uring {
    use super::ContiguousRun;
    use std::io;
    use std::mem::size_of;
    use std::os::unix::io::RawFd;
    use std::ptr;
    use std::sync::atomic::{AtomicU32, Ordering};

    const SYS_IO_URING_SETUP: libc::c_long = 425;
    const SYS_IO_URING_ENTER: libc::c_long = 426;

    const IORING_OFF_SQ_RING: libc::off_t = 0;
    const IORING_OFF_CQ_RING: libc::off_t = 0x8000_0000;
    const IORING_OFF_SQES: libc::off_t = 0x1000_0000;

    const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;
    const IORING_ENTER_GETEVENTS: u32 = 1 << 0;

    // `enum io_uring_op` (frozen Linux UAPI)
    const IORING_OP_NOP: u8 = 0;
    const IORING_OP_READ: u8 = 22;
    const IORING_OP_FADVISE: u8 = 24;

    const POSIX_FADV_WILLNEED: u32 = 3;

    const RING_ENTRIES: u32 = 64;

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct IoSqringOffsets {
        head: u32,
        tail: u32,
        ring_mask: u32,
        ring_entries: u32,
        flags: u32,
        dropped: u32,
        array: u32,
        resv1: u32,
        user_addr: u64,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct IoCqringOffsets {
        head: u32,
        tail: u32,
        ring_mask: u32,
        ring_entries: u32,
        overflow: u32,
        cqes: u32,
        flags: u32,
        resv1: u32,
        user_addr: u64,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct IoUringParams {
        sq_entries: u32,
        cq_entries: u32,
        flags: u32,
        sq_thread_cpu: u32,
        sq_thread_idle: u32,
        features: u32,
        wq_fd: u32,
        resv: [u32; 3],
        sq_off: IoSqringOffsets,
        cq_off: IoCqringOffsets,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct IoUringSqe {
        opcode: u8,
        flags: u8,
        ioprio: u16,
        fd: i32,
        off: u64,
        addr: u64,
        len: u32,
        op_flags: u32,
        user_data: u64,
        buf_index: u16,
        personality: u16,
        splice_fd_in: i32,
        pad2: [u64; 2],
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct IoUringCqe {
        user_data: u64,
        res: i32,
        flags: u32,
    }

    pub(super) struct IoUringReadRing {
        ring_fd: RawFd,
        sq_ring_ptr: *mut u8,
        sq_ring_size: usize,
        cq_ring_ptr: *mut u8,
        cq_ring_size: usize,
        single_mmap: bool,
        sqes_ptr: *mut IoUringSqe,
        sqes_size: usize,
        sq_head_off: usize,
        sq_tail_off: usize,
        sq_mask: u32,
        sq_array_off: usize,
        cq_head_off: usize,
        cq_tail_off: usize,
        cq_mask: u32,
        cq_cqes_off: usize,
        max_batch: usize,
    }

    // SAFETY: Exclusively accessed through `&mut self` (guarded by `Mutex`).
    unsafe impl Send for IoUringReadRing {}

    impl Drop for IoUringReadRing {
        fn drop(&mut self) {
            unsafe {
                if !self.sqes_ptr.is_null() {
                    libc::munmap(self.sqes_ptr.cast(), self.sqes_size);
                }
                if !self.single_mmap && !self.cq_ring_ptr.is_null() {
                    libc::munmap(self.cq_ring_ptr.cast(), self.cq_ring_size);
                }
                if !self.sq_ring_ptr.is_null() {
                    libc::munmap(self.sq_ring_ptr.cast(), self.sq_ring_size);
                }
                if self.ring_fd >= 0 {
                    libc::close(self.ring_fd);
                }
            }
        }
    }

    impl IoUringReadRing {
        pub(super) fn try_probe() -> Option<Self> {
            if env_disabled() {
                return None;
            }
            let mut params = IoUringParams::default();
            let fd = unsafe {
                libc::syscall(
                    SYS_IO_URING_SETUP,
                    RING_ENTRIES as libc::c_uint,
                    &mut params as *mut IoUringParams,
                )
            };
            if fd < 0 {
                return None;
            }
            let ring_fd = fd as RawFd;
            let single_mmap = (params.features & IORING_FEAT_SINGLE_MMAP) != 0;

            let sq_sz =
                (params.sq_off.array as usize) + (params.sq_entries as usize) * size_of::<u32>();
            let cq_sz = (params.cq_off.cqes as usize)
                + (params.cq_entries as usize) * size_of::<IoUringCqe>();
            let sq_ring_size = if single_mmap { sq_sz.max(cq_sz) } else { sq_sz };
            let cq_ring_size = cq_sz;
            let sqes_size = (params.sq_entries as usize) * size_of::<IoUringSqe>();

            let sq_ring_ptr = unsafe {
                libc::mmap(
                    ptr::null_mut(),
                    sq_ring_size,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_POPULATE,
                    ring_fd,
                    IORING_OFF_SQ_RING,
                )
            };
            if sq_ring_ptr == libc::MAP_FAILED {
                unsafe { libc::close(ring_fd) };
                return None;
            }

            let cq_ring_ptr = if single_mmap {
                sq_ring_ptr
            } else {
                let p = unsafe {
                    libc::mmap(
                        ptr::null_mut(),
                        cq_ring_size,
                        libc::PROT_READ | libc::PROT_WRITE,
                        libc::MAP_SHARED | libc::MAP_POPULATE,
                        ring_fd,
                        IORING_OFF_CQ_RING,
                    )
                };
                if p == libc::MAP_FAILED {
                    unsafe {
                        libc::munmap(sq_ring_ptr, sq_ring_size);
                        libc::close(ring_fd);
                    }
                    return None;
                }
                p
            };

            let sqes_ptr = unsafe {
                libc::mmap(
                    ptr::null_mut(),
                    sqes_size,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_POPULATE,
                    ring_fd,
                    IORING_OFF_SQES,
                )
            };
            if sqes_ptr == libc::MAP_FAILED {
                unsafe {
                    if !single_mmap {
                        libc::munmap(cq_ring_ptr, cq_ring_size);
                    }
                    libc::munmap(sq_ring_ptr, sq_ring_size);
                    libc::close(ring_fd);
                }
                return None;
            }

            let sq_mask = unsafe {
                ptr::read(
                    sq_ring_ptr
                        .cast::<u8>()
                        .add(params.sq_off.ring_mask as usize)
                        .cast::<u32>(),
                )
            };
            let cq_mask = unsafe {
                ptr::read(
                    cq_ring_ptr
                        .cast::<u8>()
                        .add(params.cq_off.ring_mask as usize)
                        .cast::<u32>(),
                )
            };
            let mut ring = Self {
                ring_fd,
                sq_ring_ptr: sq_ring_ptr.cast(),
                sq_ring_size,
                cq_ring_ptr: cq_ring_ptr.cast(),
                cq_ring_size,
                single_mmap,
                sqes_ptr: sqes_ptr.cast(),
                sqes_size,
                sq_head_off: params.sq_off.head as usize,
                sq_tail_off: params.sq_off.tail as usize,
                sq_mask,
                sq_array_off: params.sq_off.array as usize,
                cq_head_off: params.cq_off.head as usize,
                cq_tail_off: params.cq_off.tail as usize,
                cq_mask,
                cq_cqes_off: params.cq_off.cqes as usize,
                max_batch: (params.sq_entries as usize)
                    .min(RING_ENTRIES as usize)
                    .max(1),
            };

            // Probe `io_uring_enter` with a no-op to catch seccomp filters that
            // allow setup but reject enter.
            let nop = IoUringSqe {
                opcode: IORING_OP_NOP,
                user_data: 1,
                ..IoUringSqe::default()
            };
            if ring.submit_and_wait(&[nop]).is_err() {
                return None;
            }
            Some(ring)
        }

        fn submit_and_wait(&mut self, sqes: &[IoUringSqe]) -> io::Result<Vec<(u64, i32)>> {
            if sqes.is_empty() {
                return Ok(Vec::new());
            }
            let mut results = Vec::with_capacity(sqes.len());
            for chunk in sqes.chunks(self.max_batch) {
                let sq_head =
                    unsafe { &*(self.sq_ring_ptr.add(self.sq_head_off).cast::<AtomicU32>()) };
                let sq_tail =
                    unsafe { &*(self.sq_ring_ptr.add(self.sq_tail_off).cast::<AtomicU32>()) };
                let _ = sq_head.load(Ordering::Acquire);
                let mut tail = sq_tail.load(Ordering::Relaxed);
                let sq_array = unsafe { self.sq_ring_ptr.add(self.sq_array_off).cast::<u32>() };

                for sqe in chunk {
                    let slot = tail & self.sq_mask;
                    unsafe {
                        ptr::write(self.sqes_ptr.add(slot as usize), *sqe);
                        ptr::write(sq_array.add(slot as usize), slot);
                    }
                    tail = tail.wrapping_add(1);
                }
                sq_tail.store(tail, Ordering::Release);

                let needed = chunk.len() as u32;
                let mut submitted = 0u32;
                let mut reaped = 0u32;
                let cq_head =
                    unsafe { &*(self.cq_ring_ptr.add(self.cq_head_off).cast::<AtomicU32>()) };
                let cq_tail =
                    unsafe { &*(self.cq_ring_ptr.add(self.cq_tail_off).cast::<AtomicU32>()) };
                let cqes_base =
                    unsafe { self.cq_ring_ptr.add(self.cq_cqes_off).cast::<IoUringCqe>() };

                while reaped < needed {
                    let to_submit = needed - submitted;
                    let min_complete = needed - reaped;
                    let rc = unsafe {
                        libc::syscall(
                            SYS_IO_URING_ENTER,
                            self.ring_fd as libc::c_uint,
                            to_submit as libc::c_uint,
                            min_complete as libc::c_uint,
                            IORING_ENTER_GETEVENTS as libc::c_uint,
                            ptr::null::<libc::sigset_t>(),
                            0usize,
                        )
                    };
                    if rc < 0 {
                        let err = io::Error::last_os_error();
                        if err.kind() == io::ErrorKind::Interrupted {
                            continue;
                        }
                        return Err(err);
                    }
                    submitted = submitted.saturating_add(rc as u32).min(needed);

                    let mut head = cq_head.load(Ordering::Relaxed);
                    let c_tail = cq_tail.load(Ordering::Acquire);
                    while head != c_tail && reaped < needed {
                        let cqe =
                            unsafe { ptr::read(cqes_base.add((head & self.cq_mask) as usize)) };
                        results.push((cqe.user_data, cqe.res));
                        head = head.wrapping_add(1);
                        reaped += 1;
                    }
                    cq_head.store(head, Ordering::Release);
                }
            }
            Ok(results)
        }

        pub(super) fn prefetch_runs(
            &mut self,
            fd: RawFd,
            runs: &[ContiguousRun],
            page_size: usize,
        ) -> Result<(), io::Error> {
            let sqes: Vec<IoUringSqe> = runs
                .iter()
                .enumerate()
                .map(|(idx, run)| IoUringSqe {
                    opcode: IORING_OP_FADVISE,
                    fd,
                    off: run.byte_offset(page_size),
                    len: run.byte_len(page_size).min(u32::MAX as usize) as u32,
                    op_flags: POSIX_FADV_WILLNEED,
                    user_data: idx as u64,
                    ..IoUringSqe::default()
                })
                .collect();
            let cqes = self.submit_and_wait(&sqes)?;
            for (_, res) in cqes {
                if res == -libc::EINVAL || res == -libc::ENOSYS || res == -libc::EOPNOTSUPP {
                    return Err(io::Error::from_raw_os_error(-res));
                }
            }
            Ok(())
        }

        pub(super) fn read_runs(
            &mut self,
            fd: RawFd,
            runs: &[ContiguousRun],
            page_size: usize,
            buffers: &mut [Vec<u8>],
        ) -> Result<(), io::Error> {
            debug_assert_eq!(runs.len(), buffers.len());
            let mut sqes = Vec::with_capacity(runs.len());
            for (idx, (run, buf)) in runs.iter().zip(buffers.iter_mut()).enumerate() {
                let len = run.byte_len(page_size);
                buf.resize(len, 0);
                sqes.push(IoUringSqe {
                    opcode: IORING_OP_READ,
                    fd,
                    off: run.byte_offset(page_size),
                    addr: buf.as_mut_ptr() as u64,
                    len: len.min(u32::MAX as usize) as u32,
                    user_data: idx as u64,
                    ..IoUringSqe::default()
                });
            }
            let cqes = self.submit_and_wait(&sqes)?;
            for (idx_u64, res) in cqes {
                let idx = idx_u64 as usize;
                let expected = runs[idx].byte_len(page_size);
                if res < 0 {
                    return Err(io::Error::from_raw_os_error(-res));
                }
                let got = res as usize;
                if got < expected {
                    // Handle rare short read with a follow-up positional loop.
                    let mut done = got;
                    let base_off = runs[idx].byte_offset(page_size);
                    while done < expected {
                        let rem = expected - done;
                        let n = unsafe {
                            libc::pread(
                                fd,
                                buffers[idx][done..].as_mut_ptr().cast(),
                                rem,
                                (base_off + done as u64) as libc::off_t,
                            )
                        };
                        if n < 0 {
                            let err = io::Error::last_os_error();
                            if err.kind() == io::ErrorKind::Interrupted {
                                continue;
                            }
                            return Err(err);
                        }
                        if n == 0 {
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "unexpected EOF during io_uring coalesced page read",
                            ));
                        }
                        done += n as usize;
                    }
                }
            }
            Ok(())
        }
    }

    fn env_disabled() -> bool {
        match std::env::var("REDDB_READ_IO_URING") {
            Ok(v) => matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            ),
            Err(_) => false,
        }
    }
}

/// Batched cold-scan read and async prefetch executor with automatic OS backend
/// negotiation (`io_uring` -> `preadv`/`posix_fadvise`/`F_RDADVISE` -> portable).
pub struct ReadStreamExecutor {
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    uring: Option<linux_uring::IoUringReadRing>,
    counters: ReadStreamCounters,
}

impl Default for ReadStreamExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl ReadStreamExecutor {
    /// Probe the best available read-stream backend for the current host/container.
    pub fn new() -> Self {
        Self {
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            uring: linux_uring::IoUringReadRing::try_probe(),
            counters: ReadStreamCounters::default(),
        }
    }

    /// Active OS I/O backend kind.
    pub fn backend_kind(&self) -> ReadStreamBackendKind {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        {
            if self.uring.is_some() {
                return ReadStreamBackendKind::IoUring;
            }
            return ReadStreamBackendKind::PosixPreadvFadvise;
        }
        #[cfg(all(
            unix,
            not(all(
                target_os = "linux",
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))
        ))]
        {
            ReadStreamBackendKind::PosixPreadvFadvise
        }
        #[cfg(not(unix))]
        {
            ReadStreamBackendKind::Portable
        }
    }

    /// Issue best-effort asynchronous OS read-ahead hints for `runs`.
    ///
    /// On Linux with `io_uring`, all runs are submitted in a single
    /// `io_uring_enter` batch of `IORING_OP_FADVISE(POSIX_FADV_WILLNEED)` SQEs;
    /// otherwise falls back cleanly to coalesced `posix_fadvise` (Linux),
    /// `fcntl(F_RDADVISE)` (macOS), or a no-op (Windows/WASI/ESP32 `nano`).
    #[cfg(not(target_os = "espidf"))]
    pub fn prefetch_runs(
        &mut self,
        file: &std::fs::File,
        runs: &[ContiguousRun],
        page_size: usize,
    ) -> io::Result<()> {
        if runs.is_empty() {
            return Ok(());
        }

        #[cfg(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        {
            use std::os::unix::io::AsRawFd;
            let fd = file.as_raw_fd();
            if let Some(ref mut ring) = self.uring {
                match ring.prefetch_runs(fd, runs, page_size) {
                    Ok(()) => {
                        self.counters.record_runs(runs, false, true);
                        return Ok(());
                    }
                    Err(_) => {
                        // Disable io_uring on unsupported kernel opcode and fall back cleanly.
                        self.uring = None;
                    }
                }
            }
        }

        #[cfg(target_os = "linux")]
        {
            use std::os::unix::io::AsRawFd;
            let fd = file.as_raw_fd();
            for run in runs {
                let off = run.byte_offset(page_size) as libc::off_t;
                let len = run.byte_len(page_size) as libc::off_t;
                let rc = unsafe { libc::posix_fadvise(fd, off, len, libc::POSIX_FADV_WILLNEED) };
                if rc != 0 {
                    return Err(io::Error::from_raw_os_error(rc));
                }
            }
            self.counters.record_runs(runs, false, false);
            return Ok(());
        }

        #[cfg(target_os = "macos")]
        {
            use std::os::unix::io::AsRawFd;
            let fd = file.as_raw_fd();
            for run in runs {
                let radvisory = libc::radvisory {
                    ra_offset: run.byte_offset(page_size) as libc::off_t,
                    ra_count: run.byte_len(page_size).min(i32::MAX as usize) as libc::c_int,
                };
                let _ = unsafe { libc::fcntl(fd, libc::F_RDADVISE, &radvisory) };
            }
            self.counters.record_runs(runs, false, false);
            return Ok(());
        }

        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = (file, page_size);
            self.counters.record_runs(runs, false, false);
            Ok(())
        }
    }

    /// Read all coalesced [`ContiguousRun`]s into contiguous run buffers,
    /// returning one `Vec<u8>` of length `run.byte_len(page_size)` per run.
    ///
    /// On Linux with `io_uring`, all runs execute in a single batched
    /// `io_uring_enter` (`IORING_OP_READ`); otherwise uses `preadv` (Unix) or
    /// `crate::vfs::file_read_exact_at` (Windows/portable).
    #[cfg(not(target_os = "espidf"))]
    pub fn read_runs(
        &mut self,
        file: &std::fs::File,
        runs: &[ContiguousRun],
        page_size: usize,
    ) -> io::Result<Vec<Vec<u8>>> {
        if runs.is_empty() {
            return Ok(Vec::new());
        }
        let mut buffers: Vec<Vec<u8>> = runs
            .iter()
            .map(|r| vec![0u8; r.byte_len(page_size)])
            .collect();

        #[cfg(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        {
            use std::os::unix::io::AsRawFd;
            let fd = file.as_raw_fd();
            if let Some(ref mut ring) = self.uring {
                match ring.read_runs(fd, runs, page_size, &mut buffers) {
                    Ok(()) => {
                        self.counters.record_runs(runs, true, true);
                        return Ok(buffers);
                    }
                    Err(err)
                        if matches!(
                            err.raw_os_error(),
                            Some(libc::ENOSYS | libc::EPERM | libc::EINVAL | libc::EOPNOTSUPP)
                        ) =>
                    {
                        self.uring = None;
                    }
                    Err(err) => return Err(err),
                }
            }
        }

        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            let fd = file.as_raw_fd();
            for (run, buf) in runs.iter().zip(buffers.iter_mut()) {
                let mut done = 0usize;
                let total = buf.len();
                let base_off = run.byte_offset(page_size);
                while done < total {
                    let iov = libc::iovec {
                        iov_base: buf[done..].as_mut_ptr().cast(),
                        iov_len: total - done,
                    };
                    let n = unsafe {
                        libc::preadv(fd, &iov, 1, (base_off + done as u64) as libc::off_t)
                    };
                    if n < 0 {
                        let err = io::Error::last_os_error();
                        if err.kind() == io::ErrorKind::Interrupted {
                            continue;
                        }
                        return Err(err);
                    }
                    if n == 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "unexpected EOF during preadv coalesced page read",
                        ));
                    }
                    done += n as usize;
                }
            }
            self.counters.record_runs(runs, true, false);
            return Ok(buffers);
        }

        #[cfg(not(unix))]
        {
            for (run, buf) in runs.iter().zip(buffers.iter_mut()) {
                let off = run.byte_offset(page_size);
                match crate::vfs::file_read_exact_at(file, off, buf) {
                    Some(res) => res?,
                    None => {
                        return Err(io::Error::new(
                            io::ErrorKind::Unsupported,
                            "positional file reads unavailable on this platform",
                        ));
                    }
                }
            }
            self.counters.record_runs(runs, true, false);
            Ok(buffers)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn sequential_cold_misses_ramp_exponentially_to_readahead_ceiling() {
        let cfg = ReadStreamConfig::new(16, 8, 16 * 1024);
        let mut planner = ReadStreamPlanner::new(cfg);
        assert_eq!(planner.current_distance(), 1);

        assert_eq!(planner.record_miss(10), 1);
        assert_eq!(planner.record_miss(11), 2);
        assert_eq!(planner.record_miss(12), 4);
        assert_eq!(planner.record_miss(13), 8);
        assert_eq!(planner.record_miss(14), 16);
        assert_eq!(planner.record_miss(15), 16);
    }

    #[test]
    fn buffer_pool_hits_decay_distance_and_random_jumps_reset_to_one() {
        let cfg = ReadStreamConfig::new(16, 8, 16 * 1024);
        let mut planner = ReadStreamPlanner::new(cfg);
        for p in 10..=14 {
            planner.record_miss(p);
        }
        assert_eq!(planner.current_distance(), 16);

        assert_eq!(planner.record_hit(), 8);
        assert_eq!(planner.record_hit(), 4);
        assert_eq!(planner.record_hit(), 2);
        assert_eq!(planner.record_hit(), 1);
        assert_eq!(planner.record_hit(), 1);

        // Ramp back up then jump randomly far away -> instant reset to 1.
        planner.record_miss(15);
        planner.record_miss(16);
        planner.record_miss(17);
        assert!(planner.current_distance() >= 4);
        assert_eq!(planner.record_miss(9_999), 1);
    }

    #[test]
    fn combine_distance_caps_contiguous_runs_at_128kib_independently_of_readahead() {
        // 4 KiB pages -> 128 KiB ceiling = 32 pages; request 64 combine -> capped at 32.
        let cfg_4k = ReadStreamConfig::new(32, 64, 4096);
        assert_eq!(cfg_4k.effective_combine_pages(), 32);

        // 16 KiB pages -> 128 KiB ceiling = 8 pages, while readahead_distance stays 24!
        let cfg_16k = ReadStreamConfig::new(24, 32, 16 * 1024);
        assert_eq!(cfg_16k.effective_combine_pages(), 8);

        let mut planner = ReadStreamPlanner::new(cfg_16k);
        for p in 0..=6 {
            planner.record_miss(p);
        }
        assert_eq!(planner.current_distance(), 24);
        let runs = planner.plan_sequential_runs(100, 24);
        assert_eq!(
            runs,
            vec![
                ContiguousRun {
                    start_page: 100,
                    page_count: 8,
                },
                ContiguousRun {
                    start_page: 108,
                    page_count: 8,
                },
                ContiguousRun {
                    start_page: 116,
                    page_count: 8,
                },
            ]
        );
    }

    #[test]
    fn coalesce_preserves_fragmented_btree_leaf_order_while_merging_adjacent_spans() {
        let pages = [10, 11, 12, 40, 41, 7, 8, 9, 10];
        let runs = coalesce_page_runs(&pages, 3);
        assert_eq!(
            runs,
            vec![
                ContiguousRun {
                    start_page: 10,
                    page_count: 3,
                },
                ContiguousRun {
                    start_page: 40,
                    page_count: 2,
                },
                ContiguousRun {
                    start_page: 7,
                    page_count: 3,
                },
                ContiguousRun {
                    start_page: 10,
                    page_count: 1,
                },
            ]
        );
    }

    #[test]
    fn governor_yielding_throttles_max_readahead_distance_live() {
        let cfg = ReadStreamConfig::new(32, 8, 16 * 1024);
        let mut planner = ReadStreamPlanner::new(cfg);
        for p in 0..=6 {
            planner.record_miss(p);
        }
        assert_eq!(planner.current_distance(), 32);
        planner.set_max_readahead_distance(8);
        assert_eq!(planner.current_distance(), 8);
        assert_eq!(planner.plan_sequential_runs(50, 32).len(), 1);
    }

    #[test]
    fn executor_reads_and_prefetches_coalesced_runs_with_exact_byte_parity() {
        let page_size = 4096usize;
        let total_pages = 20u64;
        let mut tmp = tempfile::NamedTempFile::new().expect("temp file");
        for page_id in 0..total_pages {
            let mut page = vec![0u8; page_size];
            for (i, b) in page.iter_mut().enumerate() {
                *b = ((page_id as usize * 31 + i * 7) & 0xFF) as u8;
            }
            tmp.write_all(&page).expect("write page");
        }
        tmp.flush().expect("flush");

        let cfg = ReadStreamConfig::new(16, 4, page_size);
        let mut planner = ReadStreamPlanner::new(cfg);
        for p in 0..=4 {
            planner.record_miss(p);
        }
        let target_pages = [2u64, 3, 4, 5, 10, 11, 15];
        let runs = planner.plan_lookahead_runs(&target_pages);
        assert_eq!(runs.len(), 3);

        let mut exec = ReadStreamExecutor::new();
        exec.prefetch_runs(tmp.as_file(), &runs, page_size)
            .expect("prefetch runs");
        let bufs = exec
            .read_runs(tmp.as_file(), &runs, page_size)
            .expect("read runs");
        assert_eq!(bufs.len(), runs.len());

        for (run, buf) in runs.iter().zip(bufs.iter()) {
            for rel in 0..run.page_count {
                let page_id = run.start_page + rel as u64;
                let slice = &buf[rel * page_size..(rel + 1) * page_size];
                for (i, &b) in slice.iter().enumerate() {
                    let expected = ((page_id as usize * 31 + i * 7) & 0xFF) as u8;
                    assert_eq!(b, expected, "mismatch on page {page_id} byte {i}");
                }
            }
        }

        let snap = planner.snapshot(Some(&exec));
        assert_eq!(snap.pages_prefetched, 7);
        assert_eq!(snap.pages_read_batched, 7);
        assert_eq!(snap.pages_coalesced, 8); // (7 - 3) * 2
        assert_eq!(snap.runs_submitted, 6);
        assert!(snap.io_uring_batches + snap.fallback_batches >= 2);
        match snap.backend {
            Some(ReadStreamBackendKind::IoUring) => {
                assert_eq!(snap.io_uring_submissions, 6);
                assert_eq!(snap.io_uring_completions, 6);
            }
            Some(ReadStreamBackendKind::PosixPreadvFadvise | ReadStreamBackendKind::Portable) => {
                assert_eq!(snap.io_uring_fallbacks, 2);
                assert_eq!(snap.fadvise_hits, 3);
                assert_eq!(snap.preadv_hits, 3);
            }
            None => panic!("expected active backend kind"),
        }

        // Verify hot buffer-pool hit decay counter increments independently.
        let before_hit = planner.current_distance();
        assert!(before_hit > 1);
        planner.record_hit();
        let snap_after = planner.snapshot(Some(&exec));
        assert_eq!(snap_after.cache_hit_decays, 1);
        assert!(snap_after.decays >= 1);
        assert_eq!(snap_after.current_distance, (before_hit / 2).max(1));
    }
}
