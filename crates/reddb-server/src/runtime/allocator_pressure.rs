//! Pace cache reclamation, overlay publication and allocator trimming together.
//! Logical pool reclamation and allocator residency are different: a freed row
//! can leave unused pages in malloc arenas after its budget charge is released.
use super::RedDBRuntime;
use crate::storage::memory_pools::MemoryPool;
use std::time::{Duration, Instant};

const CHECK_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Default)]
pub(super) struct AllocatorPressure {
    next_check: Option<Instant>,
    low_samples: u8,
    retry_checkpoint: Option<Instant>,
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
        self.adjust_with_pressure(runtime, external.or_else(host_usage), governor_trim);
        let accounting = runtime.memory_accounting();
        let store = runtime.db().store();
        if store.config().resident_memory_bytes_max.is_none()
            || self.retry_checkpoint.is_some_and(|retry| now < retry)
        {
            return;
        }
        // A normal checkpoint publishes the overlay and its indexes together.
        // Require pending WAL-backed rows so fixed index metadata alone cannot
        // cause a checkpoint loop. Reader deferrals retain their own backoff.
        let due = [MemoryPool::SegmentArena, MemoryPool::IndexMemory]
            .into_iter()
            .any(|pool| {
                let target = accounting.working_set_target(accounting.share_bytes(pool));
                target > 0 && accounting.used_bytes(pool) >= target - target / 4
            });
        if due {
            if let Err(error) = runtime.checkpoint_pending_delta(1) {
                self.retry_checkpoint = Some(Instant::now() + Duration::from_secs(30));
                tracing::warn!(%error, "memory pressure checkpoint failed");
            }
        }
    }

    fn adjust_with_pressure(
        &mut self,
        runtime: &RedDBRuntime,
        external: Option<(u64, u64)>,
        governor_trim: bool,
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

        let cache = runtime.result_blob_cache();
        cache.retarget_l1(
            accounting.working_set_target(cache.config().l1_bytes_max() as u64) as usize,
        );
        let store = runtime.db().store();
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
    usage_at(std::path::Path::new("/sys/fs/cgroup"), &membership)
}

#[cfg(any(test, target_os = "linux"))]
fn usage_at(root: &std::path::Path, membership: &str) -> Option<(u64, u64)> {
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
        .filter_map(read_usage)
        .max_by(|&(a, limit_a), &(b, limit_b)| {
            (u128::from(a) * u128::from(limit_b)).cmp(&(u128::from(b) * u128::from(limit_a)))
        })
}

#[cfg(any(test, target_os = "linux"))]
fn read_usage(directory: &std::path::Path) -> Option<(u64, u64)> {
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
    // Cold file pages are reclaimable. Counting the whole filesystem cache
    // as resident would permanently throttle a dataset larger than RAM.
    let inactive = std::fs::read_to_string(directory.join("memory.stat"))
        .ok()
        .and_then(|stats| {
            stats
                .lines()
                .find_map(|line| line.strip_prefix("inactive_file ")?.parse::<u64>().ok())
        })
        .unwrap_or(0);
    (limit > 0).then_some((used.saturating_sub(inactive), limit))
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn release_unused_pages(used: u64, limit: u64) {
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
    }
}

#[cfg(not(target_os = "linux"))]
fn cgroup_usage() -> Option<(u64, u64)> {
    None
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn release_unused_pages(_used: u64, _limit: u64) {}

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
        let temp = tempfile::tempdir().expect("controller fixture");
        let root = temp.path();
        let own = root.join("user.slice/engine.service");
        fs::create_dir_all(&own).expect("membership");
        fs::write(root.join("memory.max"), "max\n").expect("unbounded host");
        fs::write(own.join("memory.max"), "400\n").expect("process limit");
        fs::write(own.join("memory.current"), "350\n").expect("process usage");
        assert_eq!(
            usage_at(root, "0::/user.slice/engine.service\n"),
            Some((350, 400))
        );
        fs::write(own.join("memory.stat"), "anon 100\ninactive_file 200\n").expect("file cache");
        assert_eq!(
            usage_at(root, "0::/user.slice/engine.service\n"),
            Some((150, 400))
        );
        fs::write(root.join("memory.max"), "400\n").expect("namespace limit");
        fs::write(root.join("memory.current"), "300\n").expect("namespace usage");
        fs::write(root.join("user.slice/memory.max"), "500").expect("parent limit");
        fs::write(root.join("user.slice/memory.current"), "490").expect("parent usage");
        assert_eq!(
            usage_at(root, "0::/user.slice/engine.service\n"),
            Some((490, 500))
        );
        assert_eq!(usage_at(root, "0::/missing/host/path\n"), Some((300, 400)));
        assert_eq!(usage_at(root, "0::/\n"), Some((300, 400)));
        assert_eq!(usage_at(root, "0::/../../outside\n"), None);
    }
}
