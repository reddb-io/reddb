use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

use crate::api::{RedDBError, RedDBResult};
use crate::storage::profile::DeployProfile;

const RESCUE_TOUCH_PAGE_BYTES: usize = 4096;

pub const MAX_OOM_RESCUE_RESERVE_BYTES: usize = 16 * 1024 * 1024;

pub const MIN_BUDGET_FOR_OOM_RESCUE_BYTES: u64 = 256 * 1024 * 1024;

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
    capped & !(RESCUE_TOUCH_PAGE_BYTES - 1)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OomRescueSnapshot {
    pub configured_reserve_bytes: usize,
    pub armed_reserve_bytes: usize,
    pub reserve_armed: bool,
    pub rescue_releases_total: u64,
    pub rescue_rearms_total: u64,
    pub statements_condemned_total: u64,
}

#[derive(Debug, Clone)]
pub struct StatementCondemnationToken {
    condemned: Arc<AtomicBool>,
}

impl StatementCondemnationToken {
    #[inline]
    pub fn is_condemned(&self) -> bool {
        self.condemned.load(Ordering::Acquire)
    }
    #[inline]
    pub fn condemn(&self) -> bool {
        !self.condemned.swap(true, Ordering::AcqRel)
    }
}

thread_local! {
    static CURRENT_STATEMENT_CONDEMNED: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
}

pub struct StatementCondemnationGuard {
    token: StatementCondemnationToken,
    previous: Option<Arc<AtomicBool>>,
}

impl StatementCondemnationGuard {
    pub fn token(&self) -> StatementCondemnationToken {
        self.token.clone()
    }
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

pub fn install_statement_condemnation() -> StatementCondemnationGuard {
    let flag = Arc::new(AtomicBool::new(false));
    let previous =
        CURRENT_STATEMENT_CONDEMNED.with(|cell| cell.borrow_mut().replace(Arc::clone(&flag)));
    StatementCondemnationGuard {
        token: StatementCondemnationToken { condemned: flag },
        previous,
    }
}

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

#[inline]
pub fn is_current_statement_condemned() -> bool {
    CURRENT_STATEMENT_CONDEMNED.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
    })
}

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

#[derive(Debug)]
pub struct OomRescue {
    configured_reserve_bytes: AtomicUsize,
    policy_epoch: AtomicU64,
    reserve_armed: AtomicBool,
    rescue_releases_total: AtomicU64,
    rescue_rearms_total: AtomicU64,
    statements_condemned_total: AtomicU64,
    reserve_buf: Mutex<Option<Vec<u8>>>,
}

impl OomRescue {
    pub fn with_reserve_bytes(reserve_bytes: usize) -> Self {
        let aligned = reserve_bytes & !(RESCUE_TOUCH_PAGE_BYTES - 1);
        let buf = allocate_and_touch_reserve(aligned);
        let armed = buf.is_some();
        Self {
            configured_reserve_bytes: AtomicUsize::new(aligned),
            policy_epoch: AtomicU64::new(0),
            reserve_armed: AtomicBool::new(armed),
            rescue_releases_total: AtomicU64::new(0),
            rescue_rearms_total: AtomicU64::new(0),
            statements_condemned_total: AtomicU64::new(0),
            reserve_buf: Mutex::new(buf),
        }
    }
    pub fn configure_for_budget(&self, memory_budget_bytes: u64, profile: DeployProfile) {
        let target = compute_rescue_reserve_bytes(memory_budget_bytes, profile);
        let mut guard = self.reserve_buf.lock();
        self.policy_epoch.fetch_add(1, Ordering::AcqRel);
        self.configured_reserve_bytes
            .store(target, Ordering::Relaxed);
        if target == 0 {
            if let Some(mut old) = guard.take() {
                let _ = reddb_file::advise_discardable_slice_pmd_safe(&mut old);
            }
            self.reserve_armed.store(false, Ordering::Release);
            return;
        }
        #[cfg(not(test))]
        {
            if guard.as_ref().is_none_or(|b| b.len() != target) {
                if let Some(mut old) = guard.take() {
                    let _ = reddb_file::advise_discardable_slice_pmd_safe(&mut old);
                }
                *guard = allocate_and_touch_reserve(target);
                self.reserve_armed.store(guard.is_some(), Ordering::Release);
            }
        }
    }
    pub(crate) fn begin_driver_reserve(&self, budget: u64) -> u64 {
        let mut guard = self.reserve_buf.lock();
        let epoch = self.policy_epoch.load(Ordering::Acquire);
        self.grow_for_driver_locked(&mut guard, budget, 0);
        epoch
    }
    pub(crate) fn grow_for_driver(&self, expected_epoch: u64, budget: u64, used: u64) {
        let target = driver_reserve_target(budget, used);
        if target == 0
            || self.policy_epoch.load(Ordering::Acquire) != expected_epoch
            || self.configured_reserve_bytes.load(Ordering::Acquire) >= target
        {
            return;
        }
        let mut guard = self.reserve_buf.lock();
        if self.policy_epoch.load(Ordering::Acquire) != expected_epoch {
            return;
        }
        self.grow_for_driver_locked(&mut guard, budget, used);
    }
    fn grow_for_driver_locked(&self, guard: &mut Option<Vec<u8>>, budget: u64, used: u64) {
        let target = driver_reserve_target(budget, used);
        if target == 0 {
            return;
        }
        let current = self.configured_reserve_bytes.load(Ordering::Relaxed);
        if current >= target || (current != 0 && guard.is_none()) {
            return;
        }
        let buf = guard.get_or_insert_with(Vec::new);
        if !grow_and_touch_reserve(buf, target) {
            return;
        }
        self.configured_reserve_bytes
            .store(target, Ordering::Release);
        self.reserve_armed.store(true, Ordering::Release);
    }
    #[inline]
    pub fn is_armed(&self) -> bool {
        self.reserve_armed.load(Ordering::Acquire)
    }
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
    pub fn rearm_reserve(&self) -> bool {
        if self.reserve_armed.load(Ordering::Acquire) {
            return false;
        }
        let mut guard = self.reserve_buf.lock();
        let target = self.configured_reserve_bytes.load(Ordering::Relaxed);
        if target == 0 {
            return false;
        }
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
    pub fn condemn_statement(&self, token: &StatementCondemnationToken) -> bool {
        if token.condemn() {
            self.statements_condemned_total
                .fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }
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

pub fn global_oom_rescue() -> &'static OomRescue {
    static GLOBAL: OnceLock<OomRescue> = OnceLock::new();
    GLOBAL.get_or_init(|| OomRescue::with_reserve_bytes(0))
}

fn driver_reserve_target(budget: u64, used: u64) -> usize {
    let minimum =
        compute_rescue_reserve_bytes(MIN_BUDGET_FOR_OOM_RESCUE_BYTES, DeployProfile::Embedded);
    let ceiling = compute_rescue_reserve_bytes(budget, DeployProfile::Embedded);
    if used < minimum as u64 {
        minimum.min(ceiling)
    } else {
        ceiling
    }
}

fn allocate_and_touch_reserve(bytes: usize) -> Option<Vec<u8>> {
    if bytes == 0 {
        return None;
    }
    let mut buf = Vec::new();
    grow_and_touch_reserve(&mut buf, bytes).then_some(buf)
}

fn grow_and_touch_reserve(buf: &mut Vec<u8>, bytes: usize) -> bool {
    let previous = buf.len();
    if previous >= bytes {
        return true;
    }
    if buf.try_reserve_exact(bytes - previous).is_err() {
        return false;
    }
    buf.resize(bytes, 0u8);
    let mut checksum = 0u8;
    for idx in (previous..bytes).step_by(RESCUE_TOUCH_PAGE_BYTES) {
        buf[idx] = 0xA5;
        checksum ^= buf[idx];
    }
    std::hint::black_box(checksum);
    true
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
    fn driver_starts_armed_grows_and_never_shrinks_a_shared_reserve() {
        let rescue = OomRescue::with_reserve_bytes(0);
        let epoch = rescue.begin_driver_reserve(128 * MIB);
        assert!(!rescue.is_armed());
        rescue.grow_for_driver(epoch, GIB, 0);
        assert_eq!(rescue.snapshot().armed_reserve_bytes, (8 * MIB) as usize);
        assert_eq!(rescue.release_reserve(), (8 * MIB) as usize);
        rescue.grow_for_driver(epoch, GIB, 8 * MIB);
        assert!(!rescue.is_armed());
        assert!(rescue.rearm_reserve());
        rescue.grow_for_driver(epoch, GIB, 8 * MIB);
        assert_eq!(rescue.snapshot().armed_reserve_bytes, (16 * MIB) as usize);
        rescue.grow_for_driver(epoch, 256 * MIB, 0);
        assert_eq!(rescue.release_reserve(), (16 * MIB) as usize);
        rescue.grow_for_driver(epoch, GIB, 0);
        assert!(!rescue.is_armed());
        assert!(rescue.rearm_reserve());
        assert_eq!(rescue.snapshot().armed_reserve_bytes, (16 * MIB) as usize);
    }
    #[test]
    fn stale_driver_epoch_cannot_override_newer_explicit_policy() {
        let rescue = OomRescue::with_reserve_bytes(0);
        let first_epoch = rescue.begin_driver_reserve(GIB);
        assert_eq!(rescue.snapshot().armed_reserve_bytes, (8 * MIB) as usize);

        rescue.configure_for_budget(512 * MIB, DeployProfile::Serverless);
        assert!(!rescue.is_armed());
        assert_eq!(rescue.snapshot().configured_reserve_bytes, 0);
        rescue.grow_for_driver(first_epoch, GIB, 8 * MIB);
        assert!(!rescue.is_armed());
        assert_eq!(rescue.snapshot().configured_reserve_bytes, 0);

        let second_epoch = rescue.begin_driver_reserve(GIB);
        assert_eq!(rescue.snapshot().armed_reserve_bytes, (8 * MIB) as usize);
        rescue.configure_for_budget(128 * MIB, DeployProfile::Embedded);
        assert!(!rescue.is_armed());
        rescue.grow_for_driver(second_epoch, GIB, 8 * MIB);
        assert!(!rescue.is_armed());
        assert_eq!(rescue.snapshot().configured_reserve_bytes, 0);

        let third_epoch = rescue.begin_driver_reserve(GIB);
        assert_eq!(rescue.snapshot().armed_reserve_bytes, (8 * MIB) as usize);
        rescue.configure_for_budget(256 * MIB, DeployProfile::Embedded);
        assert_eq!(
            rescue.snapshot().configured_reserve_bytes,
            (8 * MIB) as usize
        );
        rescue.grow_for_driver(third_epoch, GIB, 8 * MIB);
        assert_eq!(
            rescue.snapshot().configured_reserve_bytes,
            (8 * MIB) as usize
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
        assert_eq!(rescue.release_reserve(), 0);
        let s1 = rescue.snapshot();
        assert!(!s1.reserve_armed);
        assert_eq!(s1.armed_reserve_bytes, 0);
        assert_eq!(s1.rescue_releases_total, 1);
        assert!(rescue.rearm_reserve());
        assert!(!rescue.rearm_reserve());
        let s2 = rescue.snapshot();
        assert!(s2.reserve_armed);
        assert_eq!(s2.armed_reserve_bytes, 64 * 1024);
        assert_eq!(s2.rescue_rearms_total, 1);
    }
    #[test]
    fn statement_condemnation_isolates_single_runaway_query_from_siblings() {
        let rescue = OomRescue::with_reserve_bytes(0);
        let guard_a = install_statement_condemnation();
        let token_a = guard_a.token();
        assert!(!is_current_statement_condemned());
        assert!(check_current_statement_not_condemned().is_ok());
        let sibling_ok = std::thread::spawn(move || {
            let _guard_b = install_statement_condemnation();
            assert!(!is_current_statement_condemned());
            check_current_statement_not_condemned().is_ok()
        });
        assert!(rescue.condemn_statement(&token_a));
        assert!(!rescue.condemn_statement(&token_a));
        assert!(guard_a.is_condemned());
        assert!(is_current_statement_condemned());
        let err = check_current_statement_not_condemned().expect_err("condemned must fail");
        assert!(matches!(err, RedDBError::QuotaExceeded(_)));
        assert_eq!(rescue.snapshot().statements_condemned_total, 1);
        assert!(sibling_ok.join().expect(""));
        drop(guard_a);
        assert!(!is_current_statement_condemned());
        assert!(check_current_statement_not_condemned().is_ok());
    }
    #[test]
    fn release_reserve_invokes_pmd_safe_pagegive_on_multi_pmd_buffer() {
        let before = reddb_file::pagegive_stats_snapshot();
        let size = 4 * 1024 * 1024;
        let rescue = OomRescue::with_reserve_bytes(size);
        let freed = rescue.release_reserve();
        assert_eq!(freed, size);
        let after = reddb_file::pagegive_stats_snapshot();
        assert!(after.enabled);
        #[cfg(target_os = "linux")]
        {
            assert!(after.calls_total > before.calls_total);
            assert!(after.pmd_splits_total > before.pmd_splits_total);
            assert!(after.bytes_advised_total >= before.bytes_advised_total + (2 * 1024 * 1024));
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
