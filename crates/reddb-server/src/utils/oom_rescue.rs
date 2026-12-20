//! Pre-touched emergency OOM `Rescue` reserve & per-statement condemnation hook
//! (`Wave 5F-A / M-12B`).
//!
//! Under sudden memory spikes inside cgroup v2 containers, an allocator failure
//! or imminent OOM kill leaves zero headroom to serialize clean client errors,
//! flush WAL headers, or wind down a runaway statement — threatening every
//! healthy sibling session in the process.
//!
//! This module provides two complementary protections with zero `unsafe` code:
//!
//! 1. **Pre-touched Emergency Reserve (`OomRescue`):** reserves
//!    `min(16 MiB, memory_budget / 32)` (skipped on `DeployProfile::Serverless`
//!    and budgets `< 256 MiB`) and faults every 4 KiB page at arm time so the
//!    physical pages are already resident. Under critical memory pressure,
//!    [`OomRescue::release_reserve`] drops the buffer immediately to hand
//!    headroom back to the allocator for orderly error handling, and
//!    [`OomRescue::rearm_reserve`] restores it once pressure subsides.
//! 2. **Per-Statement Condemnation (`StatementCondemnationGuard`):** binds a
//!    lock-free `AtomicBool` condemnation flag to the currently executing
//!    statement so a single runaway query can be condemned and aborted with a
//!    clean `QuotaExceeded` error without affecting sibling sessions.

use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

use crate::api::{RedDBError, RedDBResult};
use crate::storage::profile::DeployProfile;

/// Page stride used to fault every physical page of the rescue reserve (`4 KiB`).
const RESCUE_TOUCH_PAGE_BYTES: usize = 4096;

/// Upper cap for the pre-touched emergency OOM rescue reserve (`16 MiB`).
pub const MAX_OOM_RESCUE_RESERVE_BYTES: usize = 16 * 1024 * 1024;

/// Budgets below `256 MiB` (as well as `DeployProfile::Serverless`) skip the
/// pre-touched rescue reserve to avoid inflating tiny footprints.
pub const MIN_BUDGET_FOR_OOM_RESCUE_BYTES: u64 = 256 * 1024 * 1024;

/// Compute the emergency rescue reserve size: `min(16 MiB, memory_budget / 32)`,
/// returning `0` on `Serverless` or tiny budgets `< 256 MiB`.
pub const fn compute_rescue_reserve_bytes(
    memory_budget_bytes: u64,
    profile: DeployProfile,
) -> usize {
    if matches!(profile, DeployProfile::Serverless)
        || memory_budget_bytes < MIN_BUDGET_FOR_OOM_RESCUE_BYTES
    {
        return 0;
    }
    let slice = memory_budget_bytes / 32;
    let capped = if slice > MAX_OOM_RESCUE_RESERVE_BYTES as u64 {
        MAX_OOM_RESCUE_RESERVE_BYTES
    } else {
        slice as usize
    };
    // Page-align downward so every byte belongs to a complete 4 KiB page.
    capped & !(RESCUE_TOUCH_PAGE_BYTES - 1)
}

/// Telemetry snapshot exported to `/metrics` and `red.stats`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OomRescueSnapshot {
    pub configured_reserve_bytes: usize,
    pub armed_reserve_bytes: usize,
    pub reserve_armed: bool,
    pub rescue_releases_total: u64,
    pub rescue_rearms_total: u64,
    pub statements_condemned_total: u64,
}

/// Cloneable handle allowing a watchdog or governor thread to condemn one
/// specific executing statement without aborting sibling sessions.
#[derive(Debug, Clone)]
pub struct StatementCondemnationToken {
    condemned: Arc<AtomicBool>,
}

impl StatementCondemnationToken {
    /// Whether this statement has been marked condemned.
    #[inline]
    pub fn is_condemned(&self) -> bool {
        self.condemned.load(Ordering::Acquire)
    }

    /// Mark this statement condemned. Returns `true` if this call performed the
    /// `false -> true` transition.
    #[inline]
    pub fn condemn(&self) -> bool {
        !self.condemned.swap(true, Ordering::AcqRel)
    }
}

thread_local! {
    static CURRENT_STATEMENT_CONDEMNED: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
}

/// RAII guard binding a fresh condemnation flag to the executing statement on
/// the current thread and restoring any enclosing flag on drop.
pub struct StatementCondemnationGuard {
    token: StatementCondemnationToken,
    previous: Option<Arc<AtomicBool>>,
}

impl StatementCondemnationGuard {
    /// Obtain a cloneable cross-thread condemnation token for this statement.
    pub fn token(&self) -> StatementCondemnationToken {
        self.token.clone()
    }

    /// Whether this guarded statement has been condemned.
    #[inline]
    pub fn is_condemned(&self) -> bool {
        self.token.is_condemned()
    }
}

impl Drop for StatementCondemnationGuard {
    fn drop(&mut self) {
        let prev = self.previous.take();
        CURRENT_STATEMENT_CONDEMNED.with(|cell| {
            *cell.borrow_mut() = prev;
        });
    }
}

/// Install a fresh per-statement condemnation guard on the current thread.
pub fn install_statement_condemnation() -> StatementCondemnationGuard {
    let flag = Arc::new(AtomicBool::new(false));
    let previous =
        CURRENT_STATEMENT_CONDEMNED.with(|cell| cell.borrow_mut().replace(Arc::clone(&flag)));
    StatementCondemnationGuard {
        token: StatementCondemnationToken { condemned: flag },
        previous,
    }
}

/// Condemn the currently executing statement on this thread, if a guard is active.
/// Returns `true` if a live statement transitioned from healthy to condemned.
pub fn condemn_current_statement() -> bool {
    let transitioned = CURRENT_STATEMENT_CONDEMNED.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(|flag| !flag.swap(true, Ordering::AcqRel))
    });
    if transitioned {
        global_oom_rescue()
            .statements_condemned_total
            .fetch_add(1, Ordering::Relaxed);
    }
    transitioned
}

/// Lock-free check for whether the currently executing statement on this thread
/// has been condemned due to OOM pressure.
#[inline]
pub fn is_current_statement_condemned() -> bool {
    CURRENT_STATEMENT_CONDEMNED.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
    })
}

/// Abort the current statement cleanly if it has been condemned, leaving
/// sibling sessions undisturbed.
#[inline]
pub fn check_current_statement_not_condemned() -> RedDBResult<()> {
    if is_current_statement_condemned() {
        return Err(RedDBError::QuotaExceeded(
            "memory_oom_condemned: statement aborted to preserve process memory headroom"
                .to_string(),
        ));
    }
    Ok(())
}

/// Process-wide or test-scoped emergency OOM rescue reserve manager.
#[derive(Debug)]
pub struct OomRescue {
    configured_reserve_bytes: AtomicUsize,
    reserve_armed: AtomicBool,
    rescue_releases_total: AtomicU64,
    rescue_rearms_total: AtomicU64,
    statements_condemned_total: AtomicU64,
    reserve_buf: Mutex<Option<Vec<u8>>>,
}

impl OomRescue {
    /// Create a rescue manager pre-armed with `reserve_bytes` (`0` disables it).
    pub fn with_reserve_bytes(reserve_bytes: usize) -> Self {
        let aligned = reserve_bytes & !(RESCUE_TOUCH_PAGE_BYTES - 1);
        let buf = allocate_and_touch_reserve(aligned);
        let armed = buf.is_some();
        Self {
            configured_reserve_bytes: AtomicUsize::new(aligned),
            reserve_armed: AtomicBool::new(armed),
            rescue_releases_total: AtomicU64::new(0),
            rescue_rearms_total: AtomicU64::new(0),
            statements_condemned_total: AtomicU64::new(0),
            reserve_buf: Mutex::new(buf),
        }
    }

    /// Configure (or resize) the reserve for a boot memory budget and profile.
    ///
    /// Skips allocation cleanly for `DeployProfile::Serverless` and budgets
    /// below `256 MiB`. In `cfg(test)` builds, `configure_for_budget` records
    /// the computed target size without pre-touching 16 MiB per test process
    /// unless explicitly constructed via [`Self::with_reserve_bytes`].
    pub fn configure_for_budget(&self, memory_budget_bytes: u64, profile: DeployProfile) {
        let target = compute_rescue_reserve_bytes(memory_budget_bytes, profile);
        self.configured_reserve_bytes
            .store(target, Ordering::Relaxed);

        if target == 0 {
            let mut guard = self.reserve_buf.lock();
            if let Some(mut old) = guard.take() {
                let _ = reddb_file::advise_discardable_slice_pmd_safe(&mut old);
            }
            self.reserve_armed.store(false, Ordering::Release);
            return;
        }

        // In production builds, arm immediately so physical pages are resident
        // before any OOM spike occurs. In unit test binaries that spawn many
        // runtimes, keep the target recorded without inflating test RSS.
        #[cfg(not(test))]
        {
            let mut guard = self.reserve_buf.lock();
            if guard.as_ref().is_none_or(|b| b.len() != target) {
                if let Some(mut old) = guard.take() {
                    let _ = reddb_file::advise_discardable_slice_pmd_safe(&mut old);
                }
                *guard = allocate_and_touch_reserve(target);
                self.reserve_armed.store(guard.is_some(), Ordering::Release);
            }
        }
    }

    /// Whether the emergency reserve buffer is currently armed and resident.
    #[inline]
    pub fn is_armed(&self) -> bool {
        self.reserve_armed.load(Ordering::Acquire)
    }

    /// Drop the pre-touched reserve immediately to give the allocator emergency
    /// headroom during critical memory pressure. Returns the number of bytes
    /// released (`0` if already disarmed).
    pub fn release_reserve(&self) -> usize {
        if !self.reserve_armed.load(Ordering::Acquire) {
            return 0;
        }
        let mut guard = self.reserve_buf.lock();
        let Some(mut buf) = guard.take() else {
            self.reserve_armed.store(false, Ordering::Release);
            return 0;
        };
        let freed = buf.len();
        // Return physical pages immediately via PMD-safe half-PMD `MADV_DONTNEED`
        // splitting (CVE-2026-74674 safe; respects `REDDB_DISABLE_PAGEGIVE=1`).
        let _ = reddb_file::advise_discardable_slice_pmd_safe(&mut buf);
        drop(buf);
        self.reserve_armed.store(false, Ordering::Release);
        self.rescue_releases_total.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            freed_bytes = freed,
            "emergency OOM rescue reserve released under critical memory pressure"
        );
        freed
    }

    /// Re-allocate and pre-touch the rescue reserve once memory pressure has
    /// subsided. Returns `true` if the reserve transitioned from disarmed to armed.
    pub fn rearm_reserve(&self) -> bool {
        let target = self.configured_reserve_bytes.load(Ordering::Relaxed);
        if target == 0 || self.reserve_armed.load(Ordering::Acquire) {
            return false;
        }
        let mut guard = self.reserve_buf.lock();
        if guard.is_some() {
            self.reserve_armed.store(true, Ordering::Release);
            return false;
        }
        let Some(buf) = allocate_and_touch_reserve(target) else {
            return false;
        };
        *guard = Some(buf);
        self.reserve_armed.store(true, Ordering::Release);
        self.rescue_rearms_total.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// Condemn a specific statement token and record the telemetry counter.
    pub fn condemn_statement(&self, token: &StatementCondemnationToken) -> bool {
        if token.condemn() {
            self.statements_condemned_total
                .fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Capture a telemetry snapshot for `/metrics` and `red.stats`.
    pub fn snapshot(&self) -> OomRescueSnapshot {
        let configured = self.configured_reserve_bytes.load(Ordering::Relaxed);
        let armed = self.reserve_armed.load(Ordering::Acquire);
        OomRescueSnapshot {
            configured_reserve_bytes: configured,
            armed_reserve_bytes: if armed { configured } else { 0 },
            reserve_armed: armed,
            rescue_releases_total: self.rescue_releases_total.load(Ordering::Relaxed),
            rescue_rearms_total: self.rescue_rearms_total.load(Ordering::Relaxed),
            statements_condemned_total: self.statements_condemned_total.load(Ordering::Relaxed),
        }
    }
}

/// Process-wide shared [`OomRescue`] singleton configured from `HardwareEnvelope`.
pub fn global_oom_rescue() -> &'static OomRescue {
    static GLOBAL: OnceLock<OomRescue> = OnceLock::new();
    GLOBAL.get_or_init(|| OomRescue::with_reserve_bytes(0))
}

fn allocate_and_touch_reserve(bytes: usize) -> Option<Vec<u8>> {
    if bytes == 0 {
        return None;
    }
    let mut buf = Vec::new();
    if buf.try_reserve_exact(bytes).is_err() {
        return None;
    }
    buf.resize(bytes, 0u8);
    // Fault every 4 KiB page explicitly so physical memory is already backed
    // before an emergency OOM event occurs.
    let mut checksum = 0u8;
    for idx in (0..bytes).step_by(RESCUE_TOUCH_PAGE_BYTES) {
        buf[idx] = 0xA5;
        checksum ^= buf[idx];
    }
    std::hint::black_box(checksum);
    Some(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;

    #[test]
    fn rescue_reserve_sizing_obeys_budget_and_skips_serverless() {
        assert_eq!(
            compute_rescue_reserve_bytes(512 * MIB, DeployProfile::Serverless),
            0
        );
        assert_eq!(
            compute_rescue_reserve_bytes(128 * MIB, DeployProfile::Embedded),
            0
        );
        assert_eq!(
            compute_rescue_reserve_bytes(256 * MIB, DeployProfile::Embedded),
            (8 * MIB) as usize
        );
        assert_eq!(
            compute_rescue_reserve_bytes(512 * MIB, DeployProfile::Cluster),
            (16 * MIB) as usize
        );
        assert_eq!(
            compute_rescue_reserve_bytes(8 * GIB, DeployProfile::Cluster),
            MAX_OOM_RESCUE_RESERVE_BYTES
        );
    }

    #[test]
    fn rescue_reserve_arms_releases_and_rearms_cleanly() {
        let rescue = OomRescue::with_reserve_bytes(64 * 1024);
        let s0 = rescue.snapshot();
        assert!(s0.reserve_armed);
        assert_eq!(s0.armed_reserve_bytes, 64 * 1024);
        assert_eq!(s0.rescue_releases_total, 0);

        let freed = rescue.release_reserve();
        assert_eq!(freed, 64 * 1024);
        assert!(!rescue.is_armed());
        assert_eq!(rescue.release_reserve(), 0); // idempotent when disarmed

        let s1 = rescue.snapshot();
        assert!(!s1.reserve_armed);
        assert_eq!(s1.armed_reserve_bytes, 0);
        assert_eq!(s1.rescue_releases_total, 1);

        assert!(rescue.rearm_reserve());
        assert!(!rescue.rearm_reserve()); // idempotent when already armed
        let s2 = rescue.snapshot();
        assert!(s2.reserve_armed);
        assert_eq!(s2.armed_reserve_bytes, 64 * 1024);
        assert_eq!(s2.rescue_rearms_total, 1);
    }

    #[test]
    fn statement_condemnation_isolates_single_runaway_query_from_siblings() {
        let rescue = OomRescue::with_reserve_bytes(0);

        // Runaway statement on main thread.
        let guard_a = install_statement_condemnation();
        let token_a = guard_a.token();
        assert!(!is_current_statement_condemned());
        assert!(check_current_statement_not_condemned().is_ok());

        // Sibling session on another thread remains completely healthy.
        let sibling_ok = std::thread::spawn(move || {
            let _guard_b = install_statement_condemnation();
            assert!(!is_current_statement_condemned());
            check_current_statement_not_condemned().is_ok()
        });

        assert!(rescue.condemn_statement(&token_a));
        assert!(!rescue.condemn_statement(&token_a)); // counted once
        assert!(guard_a.is_condemned());
        assert!(is_current_statement_condemned());
        let err = check_current_statement_not_condemned().expect_err("condemned must fail");
        assert!(matches!(err, RedDBError::QuotaExceeded(_)));
        assert_eq!(rescue.snapshot().statements_condemned_total, 1);

        assert!(sibling_ok.join().expect("sibling thread"));

        // Dropping guard clears thread-local condemnation state.
        drop(guard_a);
        assert!(!is_current_statement_condemned());
        assert!(check_current_statement_not_condemned().is_ok());
    }

    #[test]
    fn release_reserve_invokes_pmd_safe_pagegive_on_multi_pmd_buffer() {
        let before = reddb_file::pagegive_stats_snapshot();
        // 4 MiB covers at least one complete 2 MiB-aligned PMD on any base address.
        let size = 4 * 1024 * 1024;
        let rescue = OomRescue::with_reserve_bytes(size);
        let freed = rescue.release_reserve();
        assert_eq!(freed, size);
        let after = reddb_file::pagegive_stats_snapshot();
        assert!(after.enabled);

        #[cfg(target_os = "linux")]
        {
            assert!(
                after.calls_total > before.calls_total,
                "OomRescue::release_reserve must invoke PMD-safe pagegive on Linux"
            );
            assert!(
                after.pmd_splits_total > before.pmd_splits_total,
                "4 MiB reserve release must split >= 1 full 2 MiB PMD at 1 MiB"
            );
            assert!(
                after.bytes_advised_total >= before.bytes_advised_total + (2 * 1024 * 1024),
                "expected >= 2 MiB advised back to Linux"
            );
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = before;
            let plan = reddb_file::plan_pmd_safe_dontneed_ranges(
                reddb_file::LINUX_PMD_SIZE,
                size,
                reddb_file::DEFAULT_PAGE_SIZE,
                reddb_file::LINUX_PMD_SIZE,
            );
            assert_eq!(plan.pmd_splits, 2);
            assert_eq!(plan.total_bytes, size);
        }
    }
}
