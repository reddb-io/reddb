//! Pace cache reclamation, overlay publication and allocator trimming together.
//! Logical pool reclamation and allocator residency are different: a freed row
//! can leave unused pages in malloc arenas after its budget charge is released.
use super::RedDBRuntime;
use crate::storage::memory_pools::MemoryPool;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

static ALLOCATOR_TRIM_HOOK: OnceLock<fn()> = OnceLock::new();

/// Register a process-global allocator trim callback (e.g. `mi_collect(true)`
/// when the binary installs `mimalloc` as its `#[global_allocator]`).
///
/// Invoked under cgroup/memory pressure and after memory-pressure checkpoints
/// so static `musl` + `mimalloc` builds return freed arena pages to the OS
/// instead of letting unused allocator slabs trigger container OOM (`B-46b`).
pub fn register_allocator_trim_hook(hook: fn()) {
    let _ = ALLOCATOR_TRIM_HOOK.set(hook);
}

/// Memory of this process and its limit, without the file pages that the kernel
/// can drop or write to disk when it needs memory. `None`: this system doesn't
/// tell.
#[cfg(target_os = "linux")]
pub(super) fn memory_in_use() -> Option<(u64, u64)> {
    let physical = super::SystemInfo::read_total_memory();
    let or_physical = |limit: u64| {
        if physical > 0 {
            limit.min(physical)
        } else {
            limit
        }
    };
    let membership = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let root = std::path::Path::new("/sys/fs/cgroup");
    if let Some((used, limit)) = usage_at(root, &membership, FilePages::NoneCounts) {
        return Some((used, or_physical(limit)));
    }
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let (_, old_controller) = crate::utils::cgroup_memory::limits();
    let limit = or_physical(old_controller.unwrap_or(u64::MAX));
    (limit < u64::MAX).then_some((anonymous_memory(&status)?, limit))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn memory_in_use() -> Option<(u64, u64)> {
    None
}

#[cfg(any(test, target_os = "linux"))]
fn anonymous_memory(status: &str) -> Option<u64> {
    let line = status.lines().find_map(|l| l.strip_prefix("RssAnon:"))?;
    let kib = line.split_whitespace().next()?.parse::<u64>().ok()?;
    Some(kib * 1024)
}

/// Which file pages count as memory in use.
#[cfg(any(test, target_os = "linux"))]
#[derive(Clone, Copy, PartialEq)]
enum FilePages {
    /// Those that are not on disk yet.
    UnwrittenCount,
    NoneCounts,
}

/// Immediately nudge the active allocator to release unused pages after a
/// memory-pressure checkpoint freed resident segments (`B-46b`).
pub(crate) fn release_unused_pages_now(used: u64, limit: u64) {
    release_unused_pages(used, limit);
}

const CHECK_INTERVAL: Duration = Duration::from_secs(5);
const PROACTIVE_CHECKPOINT_MIN_COOLDOWN: Duration = Duration::from_secs(15);
const PROACTIVE_CHECKPOINT_MAX_COOLDOWN: Duration = Duration::from_secs(60);
const PROACTIVE_CHECKPOINT_COOLDOWN_DUTY_FACTOR: u32 = 5;
const PROACTIVE_PRESSURE_MIN_ROWS: usize = 512;
const PROACTIVE_PRESSURE_MIN_WAL_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PressureCheckpointLevel {
    None,
    /// `>= 75%` of working-set target on `SegmentArena` or `IndexMemory`:
    /// yields to active cluster repair, enforces post-checkpoint cooldown, and
    /// requires a meaningful pending delta so static `IndexMemory` never loops
    /// 1-row checkpoints every 5 s (`B-35b`).
    Proactive,
    /// `>= 90%` of `SegmentArena` share, total budget, or cgroup/host memory:
    /// runs immediately at `threshold = 1` regardless of repair or cooldown
    /// to preserve strict OOM/memory-cap safety (`B-35b`).
    Critical,
}

#[allow(clippy::too_many_arguments)]
fn classify_checkpoint_pressure(
    segment_used: u64,
    segment_share: u64,
    segment_target: u64,
    index_used: u64,
    index_target: u64,
    total_used: u64,
    total_budget: u64,
    external: Option<(u64, u64)>,
) -> PressureCheckpointLevel {
    let pct = |used: u64, limit: u64| -> u128 {
        (u128::from(used) * 100)
            .checked_div(u128::from(limit))
            .unwrap_or(0)
    };
    let critical = (segment_share > 0 && pct(segment_used, segment_share) >= 90)
        || (total_budget > 0 && pct(total_used, total_budget) >= 90)
        || external.is_some_and(|(u, l)| l > 0 && pct(u, l) >= 90);
    if critical {
        return PressureCheckpointLevel::Critical;
    }
    let segment_proactive =
        segment_target > 0 && segment_used >= segment_target - segment_target / 4;
    let index_proactive = index_target > 0 && index_used >= index_target - index_target / 4;
    if segment_proactive || index_proactive {
        PressureCheckpointLevel::Proactive
    } else {
        PressureCheckpointLevel::None
    }
}

fn proactive_checkpoint_cooldown(
    elapsed: Duration,
    before_bytes: u64,
    after_bytes: u64,
) -> Duration {
    let base = elapsed
        .saturating_mul(PROACTIVE_CHECKPOINT_COOLDOWN_DUTY_FACTOR)
        .clamp(
            PROACTIVE_CHECKPOINT_MIN_COOLDOWN,
            PROACTIVE_CHECKPOINT_MAX_COOLDOWN,
        );
    // If a pressure checkpoint freed < 10% of the pressured pools (e.g., static
    // IndexMemory metadata remained resident), double backoff up to 60 s so
    // `AllocatorPressure` never storms every 5 s (`B-35b`).
    let freed = before_bytes.saturating_sub(after_bytes);
    if before_bytes > 0 && freed.saturating_mul(10) < before_bytes {
        base.saturating_mul(2)
            .min(PROACTIVE_CHECKPOINT_MAX_COOLDOWN)
    } else {
        base
    }
}

#[derive(Default)]
pub(super) struct AllocatorPressure {
    next_check: Option<Instant>,
    low_samples: u8,
    retry_checkpoint: Option<Instant>,
    next_proactive_checkpoint: Option<Instant>,
    last_workingset_refault_file: Option<u64>,
}

impl AllocatorPressure {
    pub(super) fn tick(&mut self, runtime: &RedDBRuntime) {
        let now = Instant::now();
        let governor_trim = runtime.hardware_governor().pressure_trim_requested();
        let mut external = None;
        if !self.check(
            now,
            governor_trim,
            || {
                external = cgroup_usage();
                external
            },
            release_unused_pages,
        ) {
            return;
        }
        runtime.refresh_memory_accounting();
        let external_usage = external.or_else(host_usage);
        let file_refault_delta = self.sample_file_refault_delta(cgroup_workingset_refault_file());
        self.adjust_with_pressure_and_refaults(
            runtime,
            external_usage,
            governor_trim,
            file_refault_delta,
        );
        let accounting = runtime.memory_accounting();
        let store = runtime.db().store();
        if store.config().resident_memory_bytes_max.is_none()
            || self.retry_checkpoint.is_some_and(|retry| now < retry)
        {
            return;
        }
        let segment_share = accounting.share_bytes(MemoryPool::SegmentArena);
        let segment_used = accounting.used_bytes(MemoryPool::SegmentArena);
        let segment_target = accounting.working_set_target(segment_share);
        let index_share = accounting.share_bytes(MemoryPool::IndexMemory);
        let index_used = accounting.used_bytes(MemoryPool::IndexMemory);
        let index_target = accounting.working_set_target(index_share);
        let total_used = accounting.total_used_bytes();
        let total_budget = accounting.budget().resolved_bytes;

        let level = classify_checkpoint_pressure(
            segment_used,
            segment_share,
            segment_target,
            index_used,
            index_target,
            total_used,
            total_budget,
            external,
        );
        let before_pool_bytes = segment_used.saturating_add(index_used);
        match level {
            PressureCheckpointLevel::None => {}
            PressureCheckpointLevel::Critical => {
                let started = Instant::now();
                match runtime.checkpoint_pending_delta_critical(1) {
                    Ok(true) => {
                        let elapsed = started.elapsed();
                        runtime.refresh_memory_accounting();
                        release_unused_pages(accounting.total_used_bytes(), total_budget);
                        let after_pool_bytes = accounting
                            .used_bytes(MemoryPool::SegmentArena)
                            .saturating_add(accounting.used_bytes(MemoryPool::IndexMemory));
                        let cooldown = proactive_checkpoint_cooldown(
                            elapsed,
                            before_pool_bytes,
                            after_pool_bytes,
                        );
                        self.next_proactive_checkpoint = Some(Instant::now() + cooldown);
                    }
                    Ok(false) => {}
                    Err(error) => {
                        self.retry_checkpoint = Some(Instant::now() + Duration::from_secs(30));
                        tracing::warn!(%error, "critical memory pressure checkpoint failed");
                    }
                }
            }
            PressureCheckpointLevel::Proactive => {
                if self
                    .next_proactive_checkpoint
                    .is_some_and(|next| now < next)
                    || runtime.cluster_repair_active()
                {
                    return;
                }
                let started = Instant::now();
                match runtime.checkpoint_pending_delta_proactive(
                    PROACTIVE_PRESSURE_MIN_ROWS,
                    PROACTIVE_PRESSURE_MIN_WAL_BYTES,
                ) {
                    Ok(true) => {
                        let elapsed = started.elapsed();
                        runtime.refresh_memory_accounting();
                        release_unused_pages(accounting.total_used_bytes(), total_budget);
                        let after_pool_bytes = accounting
                            .used_bytes(MemoryPool::SegmentArena)
                            .saturating_add(accounting.used_bytes(MemoryPool::IndexMemory));
                        let cooldown = proactive_checkpoint_cooldown(
                            elapsed,
                            before_pool_bytes,
                            after_pool_bytes,
                        );
                        self.next_proactive_checkpoint = Some(Instant::now() + cooldown);
                    }
                    Ok(false) => {}
                    Err(error) => {
                        self.retry_checkpoint = Some(Instant::now() + Duration::from_secs(30));
                        tracing::warn!(%error, "memory pressure checkpoint failed");
                    }
                }
            }
        }
    }

    fn sample_file_refault_delta(&mut self, current: Option<u64>) -> u64 {
        let Some(now_count) = current else {
            return 0;
        };
        let delta = self
            .last_workingset_refault_file
            .map_or(0, |prev| now_count.saturating_sub(prev));
        self.last_workingset_refault_file = Some(now_count);
        delta
    }

    #[cfg(test)]
    fn adjust_with_pressure(
        &mut self,
        runtime: &RedDBRuntime,
        external: Option<(u64, u64)>,
        governor_trim: bool,
    ) {
        self.adjust_with_pressure_and_refaults(runtime, external, governor_trim, 0);
    }

    fn adjust_with_pressure_and_refaults(
        &mut self,
        runtime: &RedDBRuntime,
        external: Option<(u64, u64)>,
        governor_trim: bool,
        file_refault_delta: u64,
    ) {
        let accounting = runtime.memory_accounting();
        let previous = accounting.working_set_quarters();
        let used = accounting.total_used_bytes();
        let limit = accounting.budget().resolved_bytes;
        let effective_external = if governor_trim {
            Some((90, 100))
        } else {
            external
        };
        let quarters = self.next_quarters(previous, (used, limit), effective_external);
        if quarters != previous {
            accounting.set_working_set_quarters(quarters);
            tracing::info!(
                used,
                limit,
                quarters,
                governor_trim,
                "adjusted memory working set"
            );
        }

        let db = runtime.db();
        let hypertables = db.hypertables();
        if quarters < 4 {
            // Drop disposable derived TimeSeries clock-proof hints first under
            // memory pressure; sealed RDCC bytes and SQL projections stay intact.
            hypertables.set_clock_proof_pressure_shed(true);
            let freed = hypertables.evict_clock_proofs();
            if freed > 0 {
                accounting.record_pressure_reclamation(freed as u64);
            }
        } else {
            hypertables.set_clock_proof_pressure_shed(false);
        }
        // Gracefully step down Frozen RDOC document bitmaps under pressure:
        // quarters 3 -> drop numeric planes; 2 -> drop exact masks (keep Page-OR);
        // <= 1 -> evict to 0 B; 4 -> restore normal admission.
        let doc_bitmap_freed = db.shed_doc_bitmap_cache_under_pressure(quarters);
        if doc_bitmap_freed > 0 {
            accounting.record_pressure_reclamation(doc_bitmap_freed as u64);
        }
        // Gracefully shed cached SQ8 quantized vector indexes under pressure:
        // quarters 3 -> 50% LRU trim; 2 -> 25% LRU trim; <= 1 -> evict to 0 B.
        let vector_sq8_freed = db.shed_vector_sq8_cache_under_pressure(quarters);
        if vector_sq8_freed > 0 {
            accounting.record_pressure_reclamation(vector_sq8_freed as u64);
        }
        // Coordinate unified disposable elastic slab pool & SQL projection
        // caches with memory/governor pressure (and give back free slabs first
        // on Linux cgroup v2 `workingset_refault_file` thrashing) without
        // initializing unused pools (`M-14` Stage 3).
        accounting.shed_elastic_accelerators_under_pressure(
            quarters,
            external,
            governor_trim,
            file_refault_delta,
        );

        let cache = runtime.result_blob_cache();
        cache.retarget_l1(
            accounting.working_set_target(cache.config().l1_bytes_max() as u64) as usize,
        );
        // Scale down retained KV watch payloads in the CDC ring under memory
        // pressure and immediately trim excess events (`B-46`).
        let cdc_target = accounting
            .working_set_target(runtime.cdc_kv_payload_budget_bytes() as u64)
            .max(64 * 1024) as usize;
        runtime.inner.cdc.set_max_payload_bytes(cdc_target);
        let store = db.store();
        if let Some(pager) = store.pager() {
            let target = accounting.working_set_target(pager.cache_capacity() as u64);
            pager.retarget_cache(target as usize);
        }
    }

    fn next_quarters(
        &mut self,
        current: u64,
        internal: (u64, u64),
        external: Option<(u64, u64)>,
    ) -> u64 {
        let percent = |(used, limit): (u64, u64)| {
            (u128::from(used) * 100)
                .checked_div(u128::from(limit))
                .unwrap_or(0)
        };
        let pressure = percent(internal).max(external.map_or(0, percent));
        if pressure >= 85 {
            self.low_samples = 0;
            return current.saturating_sub(1).max(1);
        }
        if pressure <= 65 && current < 4 {
            self.low_samples += 1;
            if self.low_samples == 2 {
                self.low_samples = 0;
                return current + 1;
            }
        } else {
            self.low_samples = 0;
        }
        current
    }

    fn check(
        &mut self,
        now: Instant,
        governor_trim: bool,
        usage: impl FnOnce() -> Option<(u64, u64)>,
        release: impl FnOnce(u64, u64),
    ) -> bool {
        if self.next_check.is_some_and(|next| now < next) {
            return false;
        }
        self.next_check = Some(now + CHECK_INTERVAL);
        if let Some((used, limit)) = usage() {
            if governor_trim || (limit > 0 && used >= limit - limit / 4) {
                release(used, limit);
            }
        } else if governor_trim {
            release(0, 0);
        }
        true
    }
}

#[cfg(target_os = "windows")]
fn host_usage() -> Option<(u64, u64)> {
    crate::storage::memory_budget::windows_memory_usage()
}

#[cfg(not(target_os = "windows"))]
fn host_usage() -> Option<(u64, u64)> {
    let total = super::SystemInfo::read_total_memory();
    let available = super::SystemInfo::read_available_memory();
    (available > 0 && total > 0).then_some((total.saturating_sub(available), total))
}

#[cfg(target_os = "linux")]
fn cgroup_usage() -> Option<(u64, u64)> {
    let membership = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    usage_at(
        std::path::Path::new("/sys/fs/cgroup"),
        &membership,
        FilePages::UnwrittenCount,
    )
}

#[cfg(any(test, target_os = "linux"))]
fn usage_at(root: &std::path::Path, membership: &str, pages: FilePages) -> Option<(u64, u64)> {
    let relative = membership
        .lines()
        .find_map(|line| line.strip_prefix("0::"))?;
    let relative = relative.strip_prefix('/')?;
    if std::path::Path::new(relative)
        .components()
        .any(|part| !matches!(part, std::path::Component::Normal(_)))
    {
        return None;
    }
    // A service may inherit its actual ceiling from a parent slice. Compare
    // each controller's own usage with its own limit, including the mount root.
    root.join(relative)
        .ancestors()
        .take_while(|directory| directory.starts_with(root))
        .filter_map(|directory| read_usage(directory, pages))
        .max_by(|&(a, limit_a), &(b, limit_b)| {
            (u128::from(a) * u128::from(limit_b)).cmp(&(u128::from(b) * u128::from(limit_a)))
        })
}

#[cfg(any(test, target_os = "linux"))]
fn read_usage(directory: &std::path::Path, pages: FilePages) -> Option<(u64, u64)> {
    let limit = std::fs::read_to_string(directory.join("memory.max"))
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    let used = std::fs::read_to_string(directory.join("memory.current"))
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    // The kernel gives file pages back when memory is needed, also those read
    // more than once (`active_file`). Counting them would make the server
    // shrink its own caches for good when the data is larger than the memory.
    // Pages that are not on disk yet can't be given back at once.
    let stats = std::fs::read_to_string(directory.join("memory.stat")).unwrap_or_default();
    let stat = |name: &str| {
        stats
            .lines()
            .find_map(|line| {
                line.strip_prefix(name)?
                    .strip_prefix(' ')?
                    .parse::<u64>()
                    .ok()
            })
            .unwrap_or(0)
    };
    let unwritten = match pages {
        FilePages::UnwrittenCount => stat("file_dirty").saturating_add(stat("file_writeback")),
        FilePages::NoneCounts => 0,
    };
    let reclaimable = stat("active_file")
        .saturating_add(stat("inactive_file"))
        .saturating_sub(unwritten);
    (limit > 0).then_some((used.saturating_sub(reclaimable), limit))
}

fn release_unused_pages(used: u64, limit: u64) {
    let _ = release_unused_pages_with(used, limit, ALLOCATOR_TRIM_HOOK.get().copied());
}

fn release_unused_pages_with(used: u64, limit: u64, hook: Option<fn()>) -> bool {
    if let Some(trim) = hook {
        let started = Instant::now();
        trim();
        tracing::debug!(
            used,
            limit,
            elapsed_us = started.elapsed().as_micros(),
            "returned unused allocator pages via registered trim hook"
        );
        return true;
    }
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let started = Instant::now();
        // SAFETY: GNU malloc_trim is thread-safe, takes no pointers and releases
        // only free allocator pages. Live storage and query allocations stay owned.
        let released = unsafe { libc::malloc_trim(0) };
        if released != 0 {
            tracing::debug!(
                used,
                limit,
                elapsed_us = started.elapsed().as_micros(),
                "returned unused allocator pages under cgroup pressure"
            );
            return true;
        }
    }
    let _ = (used, limit);
    false
}

#[cfg(target_os = "linux")]
fn cgroup_workingset_refault_file() -> Option<u64> {
    let membership = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    workingset_refault_file_at(std::path::Path::new("/sys/fs/cgroup"), &membership)
}

#[cfg(any(test, target_os = "linux"))]
fn workingset_refault_file_at(root: &std::path::Path, membership: &str) -> Option<u64> {
    let relative = membership
        .lines()
        .find_map(|line| line.strip_prefix("0::"))?;
    let relative = relative.strip_prefix('/')?;
    if std::path::Path::new(relative)
        .components()
        .any(|part| !matches!(part, std::path::Component::Normal(_)))
    {
        return None;
    }
    root.join(relative)
        .ancestors()
        .take_while(|directory| directory.starts_with(root))
        .filter_map(read_workingset_refault_file)
        .max()
}

#[cfg(any(test, target_os = "linux"))]
fn read_workingset_refault_file(directory: &std::path::Path) -> Option<u64> {
    let stats = std::fs::read_to_string(directory.join("memory.stat")).ok()?;
    stats.lines().find_map(|line| {
        line.strip_prefix("workingset_refault_file ")?
            .trim()
            .parse::<u64>()
            .ok()
    })
}

#[cfg(not(target_os = "linux"))]
fn cgroup_usage() -> Option<(u64, u64)> {
    None
}

#[cfg(not(target_os = "linux"))]
fn cgroup_workingset_refault_file() -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::fs;

    #[test]
    fn adaptive_targets_resize_caches_without_changing_admission_or_decode_limits() {
        let dir = tempfile::tempdir().expect("residency fixture");
        let options = crate::RedDBOptions::persistent(dir.path().join("pressure.rdb"))
            .with_memory_budget(64 * 1024 * 1024);
        let mut runtime = RedDBRuntime::with_options(options).expect("local pager");
        runtime.stop_background_tasks_for_test();
        let mut pressure = AllocatorPressure::default();
        let store = runtime.db().store();
        let pager = store.pager().expect("default pager");
        let capacity = pager.cache_capacity();
        let limit = store.config().resident_memory_bytes_max;
        let accounting = runtime.memory_accounting();
        let budget = accounting.budget().resolved_bytes;
        pressure.adjust_with_pressure(&runtime, Some((90, 100)), false);
        assert!(pager.cache_target() <= capacity * 3 / 4);
        assert_eq!(accounting.working_set_target(1024), 768);
        assert_eq!(store.config().resident_memory_bytes_max, limit);
        assert_eq!(accounting.budget().resolved_bytes, budget);
        pressure.adjust_with_pressure(&runtime, Some((10, 100)), false);
        assert_eq!(accounting.working_set_target(1024), 768);
        pressure.adjust_with_pressure(&runtime, Some((10, 100)), false);
        assert_eq!(pager.cache_target(), capacity);
        assert_eq!(accounting.working_set_target(u64::MAX), u64::MAX);
        // Governor PSI pressure trims working set smoothly even when local usage is low.
        pressure.adjust_with_pressure(&runtime, Some((10, 100)), true);
        assert_eq!(accounting.working_set_target(1024), 768);
    }

    #[test]
    fn adaptive_targets_shrink_hold_and_recover_without_flapping() {
        let mut pressure = AllocatorPressure::default();
        assert_eq!(pressure.next_quarters(4, (85, 100), None), 3);
        assert_eq!(pressure.next_quarters(3, (50, 100), Some((95, 100))), 2);
        assert_eq!(pressure.next_quarters(2, (70, 100), None), 2);
        assert_eq!(pressure.next_quarters(1, (u64::MAX, u64::MAX), None), 1);
        for usage in [65, 66, 65] {
            assert_eq!(pressure.next_quarters(1, (usage, 100), None), 1);
        }
        assert_eq!(pressure.next_quarters(1, (65, 100), None), 2);
        assert_eq!(pressure.next_quarters(4, (0, 100), None), 4);
    }

    #[test]
    fn pressure_reclaims_unused_pages_without_polling_on_every_maintenance_tick() {
        let now = Instant::now();
        let releases = Cell::new(0);
        let mut pressure = AllocatorPressure::default();
        pressure.check(now, false, || Some((75, 100)), |_, _| releases.set(1));
        pressure.check(
            now + Duration::from_millis(200),
            false,
            || panic!("the maintenance hot path must not read controller files"),
            |_, _| panic!("allocator reclamation must be paced"),
        );
        pressure.check(
            now + CHECK_INTERVAL,
            false,
            || Some((99, 100)),
            |_, _| releases.set(2),
        );
        assert_eq!(releases.get(), 2);
    }

    #[test]
    fn missing_unbounded_or_low_usage_never_requests_reclamation() {
        for usage in [None, Some((74, 100)), Some((0, 0)), Some((1, u64::MAX))] {
            AllocatorPressure::default().check(
                Instant::now(),
                false,
                || usage,
                |_, _| panic!("no bounded pressure"),
            );
        }
        // Governor PSI pressure does request allocator trim even when local usage is low.
        let trimmed = Cell::new(false);
        AllocatorPressure::default().check(
            Instant::now(),
            true,
            || Some((20, 100)),
            |_, _| trimmed.set(true),
        );
        assert!(trimmed.get());
    }

    #[test]
    fn reads_the_process_controller_and_the_container_namespace_fallback() {
        let usage = |root, membership| usage_at(root, membership, FilePages::UnwrittenCount);
        let temp = tempfile::tempdir().expect("controller fixture");
        let root = temp.path();
        let own = root.join("user.slice/engine.service");
        fs::create_dir_all(&own).expect("membership");
        fs::write(root.join("memory.max"), "max\n").expect("unbounded host");
        fs::write(own.join("memory.max"), "400\n").expect("process limit");
        fs::write(own.join("memory.current"), "350\n").expect("process usage");
        assert_eq!(
            usage(root, "0::/user.slice/engine.service\n"),
            Some((350, 400))
        );
        fs::write(
            own.join("memory.stat"),
            "anon 100\nfile_dirty 40\nfile_writeback 10\ninactive_file 150\nactive_file 100\n",
        )
        .expect("file cache");
        assert_eq!(
            usage(root, "0::/user.slice/engine.service\n"),
            Some((150, 400))
        );
        assert_eq!(
            usage_at(
                root,
                "0::/user.slice/engine.service
",
                FilePages::NoneCounts
            ),
            Some((100, 400))
        );
        assert_eq!(
            anonymous_memory(
                "VmRSS:	 9 kB
RssAnon:	       3 kB
"
            ),
            Some(3072)
        );
        fs::write(root.join("memory.max"), "400\n").expect("namespace limit");
        fs::write(root.join("memory.current"), "300\n").expect("namespace usage");
        fs::write(root.join("user.slice/memory.max"), "500").expect("parent limit");
        fs::write(root.join("user.slice/memory.current"), "490").expect("parent usage");
        assert_eq!(
            usage(root, "0::/user.slice/engine.service\n"),
            Some((490, 500))
        );
        assert_eq!(usage(root, "0::/missing/host/path\n"), Some((300, 400)));
        assert_eq!(usage(root, "0::/\n"), Some((300, 400)));
        assert_eq!(usage(root, "0::/../../outside\n"), None);
    }

    #[test]
    fn b35b_pressure_classification_separates_proactive_from_critical_and_paces_ineffective_trims()
    {
        const MIB: u64 = 1024 * 1024;

        // Healthy pools (< 75%) -> no pressure checkpoint.
        assert_eq!(
            classify_checkpoint_pressure(
                10 * MIB,
                100 * MIB,
                100 * MIB,
                20 * MIB,
                100 * MIB,
                30 * MIB,
                512 * MIB,
                Some((100 * MIB, 512 * MIB)),
            ),
            PressureCheckpointLevel::None
        );

        // Static IndexMemory sitting at 78% while SegmentArena & total RAM are
        // healthy -> Proactive only (never Critical 1-row bypass).
        assert_eq!(
            classify_checkpoint_pressure(
                5 * MIB,
                100 * MIB,
                100 * MIB,
                78 * MIB,
                100 * MIB,
                83 * MIB,
                512 * MIB,
                Some((150 * MIB, 512 * MIB)),
            ),
            PressureCheckpointLevel::Proactive
        );

        // SegmentArena >= 90% of its share -> Critical (OOM safety).
        assert_eq!(
            classify_checkpoint_pressure(
                90 * MIB,
                100 * MIB,
                100 * MIB,
                10 * MIB,
                100 * MIB,
                100 * MIB,
                512 * MIB,
                None,
            ),
            PressureCheckpointLevel::Critical
        );

        // Cgroup memory >= 90% -> Critical even when logical pool usage is modest.
        assert_eq!(
            classify_checkpoint_pressure(
                10 * MIB,
                100 * MIB,
                100 * MIB,
                10 * MIB,
                100 * MIB,
                20 * MIB,
                512 * MIB,
                Some((461 * MIB, 512 * MIB)),
            ),
            PressureCheckpointLevel::Critical
        );

        // Cooldown pacing: effective reclaim keeps base cooldown (>= 15s),
        // while an ineffective static-IndexMemory checkpoint (< 10% freed)
        // doubles backoff up to 60s so it cannot loop every 5s.
        assert_eq!(
            proactive_checkpoint_cooldown(Duration::from_secs(2), 100 * MIB, 50 * MIB),
            Duration::from_secs(15)
        );
        assert_eq!(
            proactive_checkpoint_cooldown(Duration::from_secs(2), 100 * MIB, 98 * MIB),
            Duration::from_secs(30)
        );
        assert_eq!(
            proactive_checkpoint_cooldown(Duration::from_secs(5), 100 * MIB, 99 * MIB),
            Duration::from_secs(50)
        );
        assert_eq!(
            proactive_checkpoint_cooldown(Duration::from_secs(10), 100 * MIB, 99 * MIB),
            Duration::from_secs(60)
        );
    }

    #[test]
    fn workingset_refault_file_gives_back_free_elastic_slabs_before_evicting_live_tiles() {
        let temp = tempfile::tempdir().expect("cgroup refault fixture");
        let root = temp.path();
        let own = root.join("user.slice/reddb.service");
        fs::create_dir_all(&own).expect("membership");
        fs::write(
            own.join("memory.stat"),
            "anon 100\ninactive_file 200\nworkingset_refault_file 42\n",
        )
        .expect("memory.stat");
        assert_eq!(
            workingset_refault_file_at(root, "0::/user.slice/reddb.service\n"),
            Some(42)
        );

        let mut pressure = AllocatorPressure::default();
        // First sample establishes baseline (0 delta); subsequent increase triggers give-back.
        assert_eq!(pressure.sample_file_refault_delta(Some(42)), 0);
        assert_eq!(pressure.sample_file_refault_delta(Some(42)), 0);
        assert_eq!(pressure.sample_file_refault_delta(Some(57)), 15);

        let dir = tempfile::tempdir().expect("runtime fixture");
        let options = crate::RedDBOptions::persistent(dir.path().join("refault.rdb"))
            .with_memory_budget(512 * 1024 * 1024);
        let mut runtime = RedDBRuntime::with_options(options).expect("runtime");
        runtime.stop_background_tasks_for_test();
        let pool = std::sync::Arc::clone(&runtime.inner.memory_accounting).elastic_slab_pool();
        let tag = crate::storage::elastic_slab::ElasticBoundaryTag::new(
            crate::storage::elastic_slab::ElasticModelKind::Sql,
            1,
        );
        let live_tile = pool.try_acquire_tile(tag).expect("live tile").freeze();
        let idle_tile = pool.try_acquire_tile(tag).expect("idle tile").freeze();
        pool.retire_tile(idle_tile);
        assert_eq!(pool.stats().free_tiles, 1);
        assert_eq!(pool.stats().live_tiles, 2);

        // Healthy nominal RAM (20%) + non-zero workingset_refault_file delta:
        // gives back idle free slab while keeping live tile intact and pool unfrozen.
        pressure.adjust_with_pressure_and_refaults(&runtime, Some((20, 100)), false, 15);
        assert_eq!(pool.stats().free_tiles, 0);
        assert_eq!(pool.stats().live_tiles, 1);
        assert!(!pool.stats().frozen);
        assert!(live_tile.len() == crate::storage::elastic_slab::ELASTIC_TILE_BYTES);

        pool.retire_tile(live_tile);
        pool.drain_all_unpinned();
    }

    #[test]
    fn b46b_registered_allocator_trim_hook_dispatches_on_all_targets() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static CALLS: AtomicUsize = AtomicUsize::new(0);
        fn test_trim() {
            CALLS.fetch_add(1, Ordering::SeqCst);
        }

        let before = CALLS.load(Ordering::SeqCst);
        assert!(release_unused_pages_with(128, 256, Some(test_trim)));
        assert_eq!(CALLS.load(Ordering::SeqCst), before + 1);
    }
}
