//! Bulk-write dirty-page governor (`Wave 5F-A / M-12B`).
//!
//! Large sequential writes (`COPY`, bulk `INSERT`, compaction, checkpoint
//! flushes) can silently accumulate hundreds of megabytes of Linux page-cache
//! dirty pages before the kernel's `vm.dirty_ratio` / `dirty_writeback` timers
//! engage. Inside memory-constrained cgroup v2 containers (e.g. `256 MiB`–`4 GiB`
//! Kubernetes pods or Raspberry Pi 4 nodes), uncontrolled dirty page-cache
//! bursts trigger both latency cliffs (when the kernel freezes all writers to
//! flush) and cgroup v2 OOM kills.
//!
//! This governor tracks process-wide outstanding bulk-write dirty bytes using
//! 128-byte cache-line-isolated atomics against a ceiling of
//! `min(64 MiB, memory_budget / 16)`:
//!
//! - Every kick window (`1–16 MiB`, dynamically tuned by `HardwareGovernor`
//!   posture and storage tier), Linux issues a non-blocking
//!   `sync_file_range(fd, offset, len, SYNC_FILE_RANGE_WRITE)` so the kernel
//!   streams dirty pages to storage smoothly in the background.
//! - If global outstanding dirty bytes exceed the ceiling, the governor applies
//!   gentle backpressure (`sync_data()` / `SYNC_FILE_RANGE_WAIT_BEFORE | WRITE | WAIT_AFTER`)
//!   and drains the dirty watermark before returning.
//! - On non-Linux hosts and ESP32 `nano` (`--no-default-features`), Linux
//!   `sync_file_range` calls compile out to zero-cost no-ops while retaining
//!   clean accounting and backpressure hooks.

#[cfg(not(target_has_atomic = "64"))]
use portable_atomic::{AtomicU64, Ordering};
use std::sync::atomic::AtomicBool;
#[cfg(target_has_atomic = "64")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

/// Independent rollback switch (`v1.62.12`) disabling the process-wide
/// bulk-write dirty-page governor. Defaults to enabled (`false`); setting
/// `REDDB_DISABLE_WRITE_GOVERNOR=1|true|yes|on` makes
/// [`WriteGovernor::record_file_write`] a zero-cost no-op.
pub const DISABLE_WRITE_GOVERNOR_ENV: &str = "REDDB_DISABLE_WRITE_GOVERNOR";

#[inline]
fn parse_disabled_flag(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// Returns `true` when `REDDB_DISABLE_WRITE_GOVERNOR` is set to a truthy value
/// (`1`, `true`, `yes`, `on`).
pub fn write_governor_disabled_by_env() -> bool {
    std::env::var(DISABLE_WRITE_GOVERNOR_ENV)
        .map(|raw| parse_disabled_flag(&raw))
        .unwrap_or(false)
}

/// Hard upper bound for process-wide un-kicked bulk dirty bytes (`64 MiB`).
pub const MAX_DIRTY_CEILING_BYTES: u64 = 64 * 1024 * 1024;

/// Minimum background writeback kick window (`1 MiB`).
pub const MIN_KICK_WINDOW_BYTES: u64 = 1024 * 1024;

/// Default background writeback kick window (`4 MiB`).
pub const DEFAULT_KICK_WINDOW_BYTES: u64 = 4 * 1024 * 1024;

/// Maximum background writeback kick window (`16 MiB`).
pub const MAX_KICK_WINDOW_BYTES: u64 = 16 * 1024 * 1024;

/// Cache-line-isolated (`128 B`) atomic `u64` preventing false sharing across
/// x86 adjacent-line prefetch pairs and 128-byte ARM64 coherency granules.
#[repr(align(128))]
#[derive(Debug)]
struct PaddedAtomicU64(AtomicU64);

impl PaddedAtomicU64 {
    const fn new(value: u64) -> Self {
        Self(AtomicU64::new(value))
    }

    #[inline]
    fn load(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    #[inline]
    fn store(&self, value: u64) {
        self.0.store(value, Ordering::Relaxed);
    }

    #[inline]
    fn fetch_add(&self, delta: u64) -> u64 {
        self.0.fetch_add(delta, Ordering::Relaxed)
    }

    #[inline]
    fn saturating_sub(&self, delta: u64) -> u64 {
        let mut current = self.0.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_sub(delta);
            match self
                .0
                .compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(prev) => return prev,
                Err(observed) => current = observed,
            }
        }
    }
}

/// Compute the default bulk dirty-page ceiling: `min(64 MiB, memory_budget / 16)`.
///
/// Returns `0` only if `memory_budget_bytes == 0` (which disables governing).
#[inline]
pub const fn compute_dirty_ceiling(memory_budget_bytes: u64) -> u64 {
    if memory_budget_bytes == 0 {
        return 0;
    }
    let slice = memory_budget_bytes / 16;
    if slice == 0 {
        1
    } else if slice > MAX_DIRTY_CEILING_BYTES {
        MAX_DIRTY_CEILING_BYTES
    } else {
        slice
    }
}

/// Action taken by [`WriteGovernor::record_file_write`] on a bulk write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteGovernorAction {
    /// Dirty bytes stayed below both the kick window and the ceiling.
    None,
    /// Issued a non-blocking writeback kick (`sync_file_range(WRITE)` on Linux).
    AsyncWritebackKicked { offset: u64, len: u64 },
    /// Exceeded the dirty-page ceiling and applied gentle backpressure sync.
    BackpressureSynced { dirty_before: u64 },
}

/// Point-in-time telemetry snapshot exported to `/metrics` and `red.stats`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WriteGovernorSnapshot {
    pub enabled: bool,
    pub dirty_bytes_outstanding: u64,
    pub ceiling_bytes: u64,
    pub kick_window_bytes: u64,
    pub writeback_kicks_total: u64,
    pub backpressure_stalls_total: u64,
    pub bytes_kicked_total: u64,
    pub bytes_recorded_total: u64,
}

/// Process-wide or scoped bulk-write dirty-page governor.
#[derive(Debug)]
pub struct WriteGovernor {
    disabled: AtomicBool,
    dirty_bytes_outstanding: PaddedAtomicU64,
    pending_since_kick_bytes: PaddedAtomicU64,
    ceiling_bytes: PaddedAtomicU64,
    kick_window_bytes: PaddedAtomicU64,
    writeback_kicks_total: PaddedAtomicU64,
    backpressure_stalls_total: PaddedAtomicU64,
    bytes_kicked_total: PaddedAtomicU64,
    bytes_recorded_total: PaddedAtomicU64,
}

impl WriteGovernor {
    /// Construct a governor sized for `memory_budget_bytes` (`min(64 MiB, budget / 16)`)
    /// and a clamped background kick window (`1..=16 MiB`, or clamped to ceiling).
    pub fn for_memory_budget(memory_budget_bytes: u64, kick_window_bytes: u64) -> Self {
        let ceiling = compute_dirty_ceiling(memory_budget_bytes);
        Self::with_limits(ceiling, kick_window_bytes)
    }

    /// Construct a governor with explicit dirty-byte ceiling and kick window.
    pub fn with_limits(ceiling_bytes: u64, kick_window_bytes: u64) -> Self {
        let clamped_kick = normalize_kick_window(ceiling_bytes, kick_window_bytes);
        Self {
            disabled: AtomicBool::new(false),
            dirty_bytes_outstanding: PaddedAtomicU64::new(0),
            pending_since_kick_bytes: PaddedAtomicU64::new(0),
            ceiling_bytes: PaddedAtomicU64::new(ceiling_bytes),
            kick_window_bytes: PaddedAtomicU64::new(clamped_kick),
            writeback_kicks_total: PaddedAtomicU64::new(0),
            backpressure_stalls_total: PaddedAtomicU64::new(0),
            bytes_kicked_total: PaddedAtomicU64::new(0),
            bytes_recorded_total: PaddedAtomicU64::new(0),
        }
    }

    /// Toggle the independent runtime rollback switch (`true` disables write
    /// accounting, async kicks, and backpressure syncs).
    #[inline]
    pub fn set_disabled(&self, disabled: bool) {
        self.disabled.store(disabled, Ordering::Relaxed);
    }

    /// Returns `true` when this governor is enabled (not disabled via
    /// `REDDB_DISABLE_WRITE_GOVERNOR` / [`Self::set_disabled`] and configured
    /// with a nonzero dirty ceiling).
    #[inline]
    pub fn is_enabled(&self) -> bool {
        !self.disabled.load(Ordering::Relaxed) && self.ceiling_bytes.load() > 0
    }

    /// Dynamically adjust ceiling and kick window (e.g., when `HardwareGovernor`
    /// shifts between `Greedy`, `Balanced`, and `Yielding` postures).
    pub fn reconfigure(&self, ceiling_bytes: u64, kick_window_bytes: u64) {
        let clamped_kick = normalize_kick_window(ceiling_bytes, kick_window_bytes);
        self.ceiling_bytes.store(ceiling_bytes);
        self.kick_window_bytes.store(clamped_kick);
    }

    /// Current configured dirty-page ceiling in bytes (`0` means disabled).
    #[inline]
    pub fn ceiling_bytes(&self) -> u64 {
        self.ceiling_bytes.load()
    }

    /// Current configured background writeback kick window in bytes.
    #[inline]
    pub fn kick_window_bytes(&self) -> u64 {
        self.kick_window_bytes.load()
    }

    /// Credit back `synced_bytes` after an explicit `sync_data()` / `fdatasync()`
    /// performed by the WAL, checkpoint, or compaction writer.
    #[inline]
    pub fn record_explicit_sync(&self, synced_bytes: u64) {
        if synced_bytes > 0 {
            self.dirty_bytes_outstanding.saturating_sub(synced_bytes);
        }
    }

    /// Record a bulk write of `len` bytes at `offset` on `file`.
    ///
    /// - When `dirty_bytes_outstanding` exceeds `ceiling_bytes`, applies gentle
    ///   backpressure (`file.sync_data()` + draining the dirty counter).
    /// - Otherwise, when accumulated bytes since the last kick reach
    ///   `kick_window_bytes`, issues a non-blocking `sync_file_range(WRITE)`
    ///   on Linux (zero-cost no-op syscall on non-Linux / ESP32 `nano`).
    pub fn record_file_write(
        &self,
        file: &std::fs::File,
        offset: u64,
        len: u64,
    ) -> WriteGovernorAction {
        if len == 0 || self.disabled.load(Ordering::Relaxed) {
            return WriteGovernorAction::None;
        }
        let ceiling = self.ceiling_bytes.load();
        if ceiling == 0 {
            return WriteGovernorAction::None;
        }

        self.bytes_recorded_total.fetch_add(len);
        let dirty_after = self
            .dirty_bytes_outstanding
            .fetch_add(len)
            .saturating_add(len);

        if dirty_after >= ceiling {
            self.backpressure_stalls_total.fetch_add(1);
            // Gentle backpressure: flush the active writer's pages to storage
            // so dirty page cache cannot snowball into a cgroup v2 OOM kill.
            let _ = file.sync_data();
            self.pending_since_kick_bytes.store(0);
            // Drain at least half the ceiling (or the full dirty watermark)
            // after `sync_data()` returns so concurrent writers proceed cleanly.
            self.dirty_bytes_outstanding.saturating_sub(dirty_after);
            return WriteGovernorAction::BackpressureSynced {
                dirty_before: dirty_after,
            };
        }

        let kick_window = self.kick_window_bytes.load();
        if kick_window == 0 {
            return WriteGovernorAction::None;
        }
        let pending_after = self
            .pending_since_kick_bytes
            .fetch_add(len)
            .saturating_add(len);
        if pending_after >= kick_window {
            // Reset pending window atomically (best-effort; a concurrent writer
            // may add bytes right after, which simply count toward the next kick).
            self.pending_since_kick_bytes.saturating_sub(pending_after);
            let kick_len = pending_after.min(offset.saturating_add(len));
            let kick_offset = offset.saturating_add(len).saturating_sub(kick_len);
            issue_async_writeback(file, kick_offset, kick_len);
            self.writeback_kicks_total.fetch_add(1);
            self.bytes_kicked_total.fetch_add(kick_len);
            return WriteGovernorAction::AsyncWritebackKicked {
                offset: kick_offset,
                len: kick_len,
            };
        }

        WriteGovernorAction::None
    }

    /// Capture a lock-free telemetry snapshot for `/metrics` and `red.stats`.
    pub fn snapshot(&self) -> WriteGovernorSnapshot {
        WriteGovernorSnapshot {
            enabled: self.is_enabled(),
            dirty_bytes_outstanding: self.dirty_bytes_outstanding.load(),
            ceiling_bytes: self.ceiling_bytes.load(),
            kick_window_bytes: self.kick_window_bytes.load(),
            writeback_kicks_total: self.writeback_kicks_total.load(),
            backpressure_stalls_total: self.backpressure_stalls_total.load(),
            bytes_kicked_total: self.bytes_kicked_total.load(),
            bytes_recorded_total: self.bytes_recorded_total.load(),
        }
    }
}

/// Process-wide shared [`WriteGovernor`] configured at boot from
/// `HardwareEnvelope` and dynamically tuned by `HardwareGovernor`.
pub fn global_write_governor() -> &'static WriteGovernor {
    static GLOBAL: OnceLock<WriteGovernor> = OnceLock::new();
    GLOBAL.get_or_init(|| {
        let gov = WriteGovernor::with_limits(MAX_DIRTY_CEILING_BYTES, DEFAULT_KICK_WINDOW_BYTES);
        gov.set_disabled(write_governor_disabled_by_env());
        gov
    })
}

fn normalize_kick_window(ceiling_bytes: u64, kick_window_bytes: u64) -> u64 {
    if ceiling_bytes == 0 || kick_window_bytes == 0 {
        return 0;
    }
    if ceiling_bytes < MIN_KICK_WINDOW_BYTES {
        kick_window_bytes.min(ceiling_bytes).max(1)
    } else {
        kick_window_bytes
            .clamp(MIN_KICK_WINDOW_BYTES, MAX_KICK_WINDOW_BYTES)
            .min(ceiling_bytes)
    }
}

#[cfg(target_os = "linux")]
fn issue_async_writeback(file: &std::fs::File, offset: u64, len: u64) {
    use std::os::fd::AsRawFd;
    if len == 0 {
        return;
    }
    let fd = file.as_raw_fd();
    let off = i64::try_from(offset).unwrap_or(i64::MAX);
    let nbytes = i64::try_from(len).unwrap_or(i64::MAX);
    // SAFETY: `fd` is borrowed from a live `std::fs::File`; `SYNC_FILE_RANGE_WRITE`
    // is a non-blocking kernel writeback hint that never invalidates memory or fd state.
    unsafe {
        let _ = libc::sync_file_range(fd, off, nbytes, libc::SYNC_FILE_RANGE_WRITE);
    }
}

#[cfg(not(target_os = "linux"))]
#[inline]
fn issue_async_writeback(_file: &std::fs::File, _offset: u64, _len: u64) {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn padded_atomic_is_128_byte_aligned() {
        assert_eq!(std::mem::align_of::<PaddedAtomicU64>(), 128);
        assert!(std::mem::size_of::<PaddedAtomicU64>() >= 128);
    }

    #[test]
    fn dirty_ceiling_obeys_min_64_mib_or_budget_div_16() {
        const MIB: u64 = 1024 * 1024;
        assert_eq!(compute_dirty_ceiling(0), 0);
        assert_eq!(compute_dirty_ceiling(256 * MIB), 16 * MIB);
        assert_eq!(compute_dirty_ceiling(512 * MIB), 32 * MIB);
        assert_eq!(compute_dirty_ceiling(1024 * MIB), 64 * MIB);
        assert_eq!(compute_dirty_ceiling(8 * 1024 * MIB), 64 * MIB);
    }

    #[test]
    fn kicks_async_writeback_and_applies_backpressure_at_ceiling() {
        let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
        tmp.write_all(&vec![0xAB; 64 * 1024]).expect("write");

        let gov = WriteGovernor::with_limits(32 * 1024, 8 * 1024);
        assert_eq!(gov.ceiling_bytes(), 32 * 1024);
        assert_eq!(gov.kick_window_bytes(), 8 * 1024);

        // Below kick window -> None.
        assert_eq!(
            gov.record_file_write(tmp.as_file(), 0, 4 * 1024),
            WriteGovernorAction::None
        );

        // Crossing kick window (8 KiB) -> AsyncWritebackKicked.
        let act = gov.record_file_write(tmp.as_file(), 4 * 1024, 4 * 1024);
        assert_eq!(
            act,
            WriteGovernorAction::AsyncWritebackKicked {
                offset: 0,
                len: 8 * 1024,
            }
        );
        let snap = gov.snapshot();
        assert_eq!(snap.writeback_kicks_total, 1);
        assert_eq!(snap.bytes_kicked_total, 8 * 1024);
        assert_eq!(snap.dirty_bytes_outstanding, 8 * 1024);

        // Explicit sync credits outstanding dirty bytes cleanly.
        gov.record_explicit_sync(4 * 1024);
        assert_eq!(gov.snapshot().dirty_bytes_outstanding, 4 * 1024);

        // Exceeding 32 KiB ceiling -> BackpressureSynced and drains dirty bytes.
        let bp = gov.record_file_write(tmp.as_file(), 8 * 1024, 28 * 1024);
        assert_eq!(
            bp,
            WriteGovernorAction::BackpressureSynced {
                dirty_before: 32 * 1024,
            }
        );
        let snap2 = gov.snapshot();
        assert_eq!(snap2.backpressure_stalls_total, 1);
        assert_eq!(snap2.dirty_bytes_outstanding, 0);
    }

    #[test]
    fn reconfigure_clamps_kick_window_and_allows_disable() {
        const MIB: u64 = 1024 * 1024;
        let gov = WriteGovernor::for_memory_budget(512 * MIB, 4 * MIB);
        assert_eq!(gov.ceiling_bytes(), 32 * MIB);
        assert_eq!(gov.kick_window_bytes(), 4 * MIB);

        // Greedy widens kick window (clamped at 16 MiB).
        gov.reconfigure(64 * MIB, 32 * MIB);
        assert_eq!(gov.ceiling_bytes(), 64 * MIB);
        assert_eq!(gov.kick_window_bytes(), MAX_KICK_WINDOW_BYTES);

        // Yielding tightens ceiling & kick window.
        gov.reconfigure(16 * MIB, 512 * 1024);
        assert_eq!(gov.ceiling_bytes(), 16 * MIB);
        assert_eq!(gov.kick_window_bytes(), MIN_KICK_WINDOW_BYTES);

        // Zero ceiling disables governing cleanly.
        gov.reconfigure(0, 4 * MIB);
        assert_eq!(gov.ceiling_bytes(), 0);
        assert_eq!(gov.kick_window_bytes(), 0);
    }

    #[test]
    fn write_governor_disabled_rollback_bypasses_accounting_and_stalls() {
        assert!(parse_disabled_flag("1"));
        assert!(parse_disabled_flag("TRUE"));
        assert!(parse_disabled_flag(" yes "));
        assert!(parse_disabled_flag("on"));
        assert!(!parse_disabled_flag("0"));
        assert!(!parse_disabled_flag("false"));
        assert!(!parse_disabled_flag(""));

        let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
        tmp.write_all(&vec![0xCD; 16 * 1024]).expect("write");

        let gov = WriteGovernor::with_limits(8 * 1024, 4 * 1024);
        assert!(gov.is_enabled());
        assert!(gov.snapshot().enabled);

        gov.set_disabled(true);
        assert!(!gov.is_enabled());
        assert!(!gov.snapshot().enabled);
        assert_eq!(
            gov.record_file_write(tmp.as_file(), 0, 16 * 1024),
            WriteGovernorAction::None
        );
        let disabled_snap = gov.snapshot();
        assert_eq!(disabled_snap.bytes_recorded_total, 0);
        assert_eq!(disabled_snap.writeback_kicks_total, 0);
        assert_eq!(disabled_snap.backpressure_stalls_total, 0);

        gov.set_disabled(false);
        assert!(gov.is_enabled());
        assert!(matches!(
            gov.record_file_write(tmp.as_file(), 0, 16 * 1024),
            WriteGovernorAction::BackpressureSynced { .. }
        ));
        assert_eq!(gov.snapshot().bytes_recorded_total, 16 * 1024);
    }
}
