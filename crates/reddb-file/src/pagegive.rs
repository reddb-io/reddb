//! PMD-safe page give-back utility (`Wave 5F-A / M-12B`).
//!
//! Returning large idle memory regions to Linux via `madvise(..., MADV_DONTNEED)`
//! over a whole 2 MiB-aligned PMD triggers a kernel PTE/TLB shootdown hazard
//! on affected Linux 7.0 kernels (CVE-2026-74674). Splitting any full 2 MiB
//! PMD span at `PMD / 2` (`1 MiB`) avoids whole-PMD collapse/zap while keeping
//! syscall count tiny (`2` syscalls per `2 MiB` instead of `512` per-page calls).
//!
//! On non-Linux hosts and constrained ESP32 `nano` (`--no-default-features`)
//! builds, the advisory syscall compiles to a zero-cost no-op while the
//! deterministic range planner remains testable everywhere.

#[cfg(not(target_has_atomic = "64"))]
use portable_atomic::{AtomicU64, Ordering};
use std::sync::atomic::AtomicU8;
#[cfg(target_has_atomic = "64")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

/// Independent rollback switch (`v1.62.12`) disabling PMD-safe `MADV_DONTNEED`
/// page give-back. Defaults to enabled (`false`); setting
/// `REDDB_DISABLE_PAGEGIVE=1|true|yes|on` turns [`madvise_dontneed_pmd_safe`]
/// and [`advise_discardable_slice_pmd_safe`] into zero-cost no-ops.
pub const DISABLE_PAGEGIVE_ENV: &str = "REDDB_DISABLE_PAGEGIVE";

/// Override state for deterministic rollback controls:
/// `0 = follow cached env`, `1 = force enabled`, `2 = force disabled`.
static PAGEGIVE_DISABLED_OVERRIDE: AtomicU8 = AtomicU8::new(0);

#[cfg(test)]
thread_local! {
    static TEST_PAGEGIVE_DISABLED: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

#[inline]
fn parse_pagegive_disabled_flag(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// Returns `true` when `REDDB_DISABLE_PAGEGIVE` is set to a truthy value
/// (`1`, `true`, `yes`, `on`).
pub fn pagegive_disabled_by_env() -> bool {
    std::env::var(DISABLE_PAGEGIVE_ENV)
        .map(|raw| parse_pagegive_disabled_flag(&raw))
        .unwrap_or(false)
}

/// Returns `true` when PMD-safe page give-back is active (hot-path safe:
/// reads a cached `OnceLock` + relaxed atomic with zero env syscalls).
#[inline]
pub fn pagegive_enabled() -> bool {
    #[cfg(test)]
    if let Some(disabled) = TEST_PAGEGIVE_DISABLED.with(|cell| cell.get()) {
        return !disabled;
    }
    match PAGEGIVE_DISABLED_OVERRIDE.load(Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            static ENV_DISABLED: OnceLock<bool> = OnceLock::new();
            !*ENV_DISABLED.get_or_init(pagegive_disabled_by_env)
        }
    }
}

/// Runtime override for `REDDB_DISABLE_PAGEGIVE` (used by rollback controls
/// and deterministic unit tests without mutating process env vars).
pub fn set_pagegive_disabled_override(disabled: Option<bool>) {
    let code = match disabled {
        None => 0,
        Some(false) => 1,
        Some(true) => 2,
    };
    PAGEGIVE_DISABLED_OVERRIDE.store(code, Ordering::Relaxed);
}

/// Standard base page size (`4 KiB`).
pub const DEFAULT_PAGE_SIZE: usize = 4096;

/// Linux x86_64 / 4 KiB-granule ARM64 PMD size (`2 MiB`).
pub const LINUX_PMD_SIZE: usize = 2 * 1024 * 1024;

/// Half-PMD split stride (`1 MiB`).
pub const LINUX_HALF_PMD_SIZE: usize = LINUX_PMD_SIZE / 2;

static PAGEGIVE_CALLS_TOTAL: AtomicU64 = AtomicU64::new(0);
static PAGEGIVE_PMD_SPLITS_TOTAL: AtomicU64 = AtomicU64::new(0);
static PAGEGIVE_BYTES_ADVISED_TOTAL: AtomicU64 = AtomicU64::new(0);

/// One page-aligned sub-range guaranteed never to cover an entire aligned PMD.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageGiveRange {
    pub start: usize,
    pub len: usize,
}

/// Deterministic plan returned by [`plan_pmd_safe_dontneed_ranges`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PageGivePlan {
    pub ranges: Vec<PageGiveRange>,
    pub pmd_splits: usize,
    pub total_bytes: usize,
}

/// Result of one [`madvise_dontneed_pmd_safe`] invocation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PageGiveReport {
    pub ranges_issued: usize,
    pub pmd_splits_applied: usize,
    pub bytes_advised: usize,
}

/// Cumulative process-wide page give-back telemetry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PageGiveStatsSnapshot {
    pub enabled: bool,
    pub calls_total: u64,
    pub pmd_splits_total: u64,
    pub bytes_advised_total: u64,
}

/// Return cumulative process-wide page give-back counters.
pub fn pagegive_stats_snapshot() -> PageGiveStatsSnapshot {
    PageGiveStatsSnapshot {
        enabled: pagegive_enabled(),
        calls_total: PAGEGIVE_CALLS_TOTAL.load(Ordering::Relaxed),
        pmd_splits_total: PAGEGIVE_PMD_SPLITS_TOTAL.load(Ordering::Relaxed),
        bytes_advised_total: PAGEGIVE_BYTES_ADVISED_TOTAL.load(Ordering::Relaxed),
    }
}

/// Plan page-aligned `MADV_DONTNEED` sub-ranges within `[base, base + len)`
/// such that NO emitted range ever spans a complete `pmd_size`-aligned block.
///
/// Partial leading/trailing pages outside full `page_size` boundaries are
/// trimmed inward so callers can safely pass arbitrary heap buffers without
/// touching neighboring allocations.
pub fn plan_pmd_safe_dontneed_ranges(
    base: usize,
    len: usize,
    page_size: usize,
    pmd_size: usize,
) -> PageGivePlan {
    if len == 0 || page_size == 0 || !page_size.is_power_of_two() {
        return PageGivePlan::default();
    }
    let Some(end_raw) = base.checked_add(len) else {
        return PageGivePlan::default();
    };
    let page_mask = page_size - 1;
    let Some(aligned_start) = base.checked_add(page_mask).map(|v| v & !page_mask) else {
        return PageGivePlan::default();
    };
    let aligned_end = end_raw & !page_mask;
    if aligned_start >= aligned_end {
        return PageGivePlan::default();
    }

    let valid_pmd = pmd_size >= page_size.saturating_mul(2) && pmd_size.is_power_of_two();
    if !valid_pmd {
        let total = aligned_end - aligned_start;
        return PageGivePlan {
            ranges: vec![PageGiveRange {
                start: aligned_start,
                len: total,
            }],
            pmd_splits: 0,
            total_bytes: total,
        };
    }

    let half_pmd = pmd_size / 2;
    let mut ranges = Vec::new();
    let mut pmd_splits = 0usize;
    let mut cur = aligned_start;

    while cur < aligned_end {
        let rem = aligned_end - cur;
        let offset_in_pmd = cur & (pmd_size - 1);
        if offset_in_pmd == 0 && rem >= pmd_size {
            // Whole 2 MiB PMD: split into two 1 MiB halves so no single
            // `MADV_DONTNEED` call covers a complete aligned PMD.
            ranges.push(PageGiveRange {
                start: cur,
                len: half_pmd,
            });
            ranges.push(PageGiveRange {
                start: cur + half_pmd,
                len: pmd_size - half_pmd,
            });
            pmd_splits += 1;
            cur += pmd_size;
        } else {
            // Partial leading or trailing span inside one PMD: strictly < pmd_size.
            let dist_to_next_pmd = pmd_size - offset_in_pmd;
            let chunk = rem.min(dist_to_next_pmd);
            ranges.push(PageGiveRange {
                start: cur,
                len: chunk,
            });
            cur += chunk;
        }
    }

    PageGivePlan {
        ranges,
        pmd_splits,
        total_bytes: aligned_end - aligned_start,
    }
}

/// Issue PMD-safe `madvise(..., MADV_DONTNEED)` calls across `[ptr, ptr + len)`
/// on Linux, splitting every whole 2 MiB PMD at `1 MiB`.
///
/// On non-Linux targets this is a zero-cost no-op returning `Ok(PageGiveReport::default())`.
///
/// # Safety
/// The caller must own the memory region `[ptr, ptr + len)` and accept that on
/// Linux anonymous pages within full interior `page_size` boundaries will be
/// zero-filled on next touch.
#[cfg(target_os = "linux")]
pub unsafe fn madvise_dontneed_pmd_safe(
    ptr: *mut core::ffi::c_void,
    len: usize,
) -> Result<PageGiveReport, i32> {
    if !pagegive_enabled() || ptr.is_null() || len == 0 {
        return Ok(PageGiveReport::default());
    }
    let page_size = os_page_size();
    let plan = plan_pmd_safe_dontneed_ranges(ptr as usize, len, page_size, LINUX_PMD_SIZE);
    if plan.ranges.is_empty() {
        return Ok(PageGiveReport::default());
    }

    let mut advised = 0usize;
    let mut issued = 0usize;
    for r in &plan.ranges {
        // SAFETY: caller guarantees `[ptr, ptr + len)` is owned and `plan` only
        // emits interior page-aligned sub-ranges strictly within `[ptr, ptr + len)`.
        let rc = libc::madvise(r.start as *mut libc::c_void, r.len, libc::MADV_DONTNEED);
        if rc != 0 {
            let errno = std::io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EINVAL);
            return Err(errno);
        }
        issued += 1;
        advised += r.len;
    }

    PAGEGIVE_CALLS_TOTAL.fetch_add(1, Ordering::Relaxed);
    PAGEGIVE_PMD_SPLITS_TOTAL.fetch_add(plan.pmd_splits as u64, Ordering::Relaxed);
    PAGEGIVE_BYTES_ADVISED_TOTAL.fetch_add(advised as u64, Ordering::Relaxed);

    Ok(PageGiveReport {
        ranges_issued: issued,
        pmd_splits_applied: plan.pmd_splits,
        bytes_advised: advised,
    })
}

/// Zero-cost non-Linux no-op mirror of [`madvise_dontneed_pmd_safe`].
///
/// # Safety
/// Same contract as the Linux implementation.
#[cfg(not(target_os = "linux"))]
pub unsafe fn madvise_dontneed_pmd_safe(
    _ptr: *mut core::ffi::c_void,
    _len: usize,
) -> Result<PageGiveReport, i32> {
    let _ = pagegive_enabled();
    Ok(PageGiveReport::default())
}

/// Safe wrapper returning interior pages of an exclusively owned mutable byte
/// slice back to the OS on Linux using PMD-safe `MADV_DONTNEED` splitting.
///
/// Interior pages may become zeroed on Linux; only call on scratch/discardable
/// buffers whose contents are no longer needed.
pub fn advise_discardable_slice_pmd_safe(buf: &mut [u8]) -> Result<PageGiveReport, i32> {
    // SAFETY: `buf` is exclusively borrowed and all bytes in `buf` are valid to
    // overwrite with zeros (discardable scratch buffer contract).
    unsafe { madvise_dontneed_pmd_safe(buf.as_mut_ptr().cast(), buf.len()) }
}

#[cfg(target_os = "linux")]
fn os_page_size() -> usize {
    // SAFETY: `sysconf(_SC_PAGESIZE)` has no preconditions.
    let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    usize::try_from(raw)
        .ok()
        .filter(|&v| v >= DEFAULT_PAGE_SIZE && v.is_power_of_two())
        .unwrap_or(DEFAULT_PAGE_SIZE)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_plan_invariants(
        base: usize,
        len: usize,
        page: usize,
        pmd: usize,
        plan: &PageGivePlan,
    ) {
        let aligned_start = (base + page - 1) & !(page - 1);
        let aligned_end = (base + len) & !(page - 1);
        if aligned_start >= aligned_end {
            assert!(plan.ranges.is_empty());
            assert_eq!(plan.total_bytes, 0);
            return;
        }
        assert_eq!(plan.total_bytes, aligned_end - aligned_start);
        let mut cursor = aligned_start;
        for r in &plan.ranges {
            assert_eq!(r.start, cursor, "ranges must be contiguous");
            assert!(r.len > 0);
            assert_eq!(r.start % page, 0);
            assert_eq!(r.len % page, 0);
            // Critical CVE-2026-74674 invariant: no single range may contain a
            // complete aligned `pmd`-byte block.
            let first_pmd_inside = (r.start + pmd - 1) & !(pmd - 1);
            assert!(
                first_pmd_inside + pmd > r.start + r.len,
                "range [{:#x}, {:#x}) illegally spans full PMD at {:#x}",
                r.start,
                r.start + r.len,
                first_pmd_inside
            );
            cursor += r.len;
        }
        assert_eq!(cursor, aligned_end);
    }

    #[test]
    fn exact_single_pmd_splits_at_half_pmd() {
        let base = 4 * LINUX_PMD_SIZE;
        let plan =
            plan_pmd_safe_dontneed_ranges(base, LINUX_PMD_SIZE, DEFAULT_PAGE_SIZE, LINUX_PMD_SIZE);
        assert_eq!(plan.pmd_splits, 1);
        assert_eq!(
            plan.ranges,
            vec![
                PageGiveRange {
                    start: base,
                    len: LINUX_HALF_PMD_SIZE
                },
                PageGiveRange {
                    start: base + LINUX_HALF_PMD_SIZE,
                    len: LINUX_HALF_PMD_SIZE
                },
            ]
        );
        assert_plan_invariants(
            base,
            LINUX_PMD_SIZE,
            DEFAULT_PAGE_SIZE,
            LINUX_PMD_SIZE,
            &plan,
        );
    }

    #[test]
    fn unaligned_head_multiple_pmds_and_tail_split_cleanly() {
        // 300 KiB unaligned head + 2 full 2 MiB PMDs + 500 KiB unaligned tail.
        let base = LINUX_PMD_SIZE + 123;
        let len = (LINUX_PMD_SIZE - 123) + (2 * LINUX_PMD_SIZE) + 500 * 1024 + 77;
        let plan = plan_pmd_safe_dontneed_ranges(base, len, DEFAULT_PAGE_SIZE, LINUX_PMD_SIZE);
        assert_eq!(plan.pmd_splits, 2);
        // 1 head + 4 half-PMDs + 1 tail = 6 ranges.
        assert_eq!(plan.ranges.len(), 6);
        assert_plan_invariants(base, len, DEFAULT_PAGE_SIZE, LINUX_PMD_SIZE, &plan);
    }

    #[test]
    fn sub_page_range_produces_empty_plan_safely() {
        let plan =
            plan_pmd_safe_dontneed_ranges(4096 + 100, 2000, DEFAULT_PAGE_SIZE, LINUX_PMD_SIZE);
        assert!(plan.ranges.is_empty());
        assert_eq!(plan.total_bytes, 0);
        assert_eq!(plan.pmd_splits, 0);
    }

    #[test]
    fn safe_slice_wrapper_runs_without_error() {
        let mut scratch = vec![0x55u8; 64 * 1024];
        let report = advise_discardable_slice_pmd_safe(&mut scratch).expect("pmd-safe advise");
        #[cfg(not(target_os = "linux"))]
        assert_eq!(report, PageGiveReport::default());
        #[cfg(target_os = "linux")]
        assert!(report.bytes_advised <= scratch.len());
    }

    #[test]
    fn pagegive_rollback_switch_disables_advisory_calls_cleanly() {
        assert!(parse_pagegive_disabled_flag("1"));
        assert!(parse_pagegive_disabled_flag("true"));
        assert!(parse_pagegive_disabled_flag("YES"));
        assert!(parse_pagegive_disabled_flag("on"));
        assert!(!parse_pagegive_disabled_flag("0"));
        assert!(!parse_pagegive_disabled_flag("false"));
        assert!(!parse_pagegive_disabled_flag(""));

        struct ResetGuard;
        impl Drop for ResetGuard {
            fn drop(&mut self) {
                TEST_PAGEGIVE_DISABLED.with(|cell| cell.set(None));
            }
        }
        let _guard = ResetGuard;

        TEST_PAGEGIVE_DISABLED.with(|cell| cell.set(Some(true)));
        assert!(!pagegive_enabled());
        assert!(!pagegive_stats_snapshot().enabled);
        let mut scratch = vec![0xAAu8; 64 * 1024];
        let report =
            advise_discardable_slice_pmd_safe(&mut scratch).expect("disabled advise succeeds");
        assert_eq!(report, PageGiveReport::default());

        TEST_PAGEGIVE_DISABLED.with(|cell| cell.set(Some(false)));
        assert!(pagegive_enabled());
        assert!(pagegive_stats_snapshot().enabled);
    }
}
