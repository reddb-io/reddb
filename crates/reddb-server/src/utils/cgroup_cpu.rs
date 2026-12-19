//! Process CPU ceilings, including quotas inherited from ancestor cgroups.
//!
//! Mirrors `cgroup_memory.rs` with v2-before-v1 precedence so containerized
//! deployments (`cpu.max` on cgroup v2 or `cpu.cfs_quota_us` / `cpu.cfs_period_us`
//! on cgroup v1) size workers, concurrency gates, and striped WAL lanes to their
//! real CPU allocation rather than the physical host core count.

use std::path::{Component, Path};

/// Which source produced the resolved effective vCPU count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CpuQuotaSource {
    CgroupV2,
    CgroupV1,
    Host,
}

impl CpuQuotaSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CgroupV2 => "cgroup_v2",
            Self::CgroupV1 => "cgroup_v1",
            Self::Host => "host",
        }
    }
}

/// Separate sources preserve v2-before-v1 precedence.
pub(crate) fn limits() -> (Option<f64>, Option<f64>) {
    let membership = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    limits_at(Path::new("/sys/fs/cgroup"), &membership)
}

/// Resolve `(effective_vcpus, source, physical_cpus)` for the running process.
pub(crate) fn resolve_effective_vcpus() -> (f64, CpuQuotaSource, usize) {
    let physical_cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .max(1);
    let (v2, v1) = limits();
    resolve_from_inputs(v2, v1, physical_cpus)
}

pub(crate) fn resolve_from_inputs(
    cgroup_v2_vcpus: Option<f64>,
    cgroup_v1_vcpus: Option<f64>,
    physical_cpus: usize,
) -> (f64, CpuQuotaSource, usize) {
    let physical = physical_cpus.max(1);
    let cap = physical as f64;
    if let Some(quota) = cgroup_v2_vcpus.filter(|v| v.is_finite() && *v > 0.0) {
        return (quota.clamp(0.5, cap), CpuQuotaSource::CgroupV2, physical);
    }
    if let Some(quota) = cgroup_v1_vcpus.filter(|v| v.is_finite() && *v > 0.0) {
        return (quota.clamp(0.5, cap), CpuQuotaSource::CgroupV1, physical);
    }
    (cap, CpuQuotaSource::Host, physical)
}

fn limits_at(root: &Path, membership: &str) -> (Option<f64>, Option<f64>) {
    (
        hierarchy_v2_quota(root, membership),
        hierarchy_v1_quota(&root.join("cpu"), membership),
    )
}

fn hierarchy_v2_quota(root: &Path, membership: &str) -> Option<f64> {
    let relative = membership_path(membership, "")?;
    let mut directory = root.join(relative);
    let mut ceiling: Option<f64> = None;
    loop {
        if let Some(limit) = read_v2_cpu_max(&directory.join("cpu.max")) {
            ceiling = Some(ceiling.map_or(limit, |old| old.min(limit)));
        }
        if directory == root || !directory.pop() {
            return ceiling;
        }
    }
}

fn hierarchy_v1_quota(root: &Path, membership: &str) -> Option<f64> {
    let relative = membership_path(membership, "cpu")?;
    let mut directory = root.join(relative);
    let mut ceiling: Option<f64> = None;
    loop {
        if let Some(limit) = read_v1_cfs_quota(
            &directory.join("cpu.cfs_quota_us"),
            &directory.join("cpu.cfs_period_us"),
        ) {
            ceiling = Some(ceiling.map_or(limit, |old| old.min(limit)));
        }
        if directory == root || !directory.pop() {
            return ceiling;
        }
    }
}

fn membership_path<'a>(membership: &'a str, controller: &str) -> Option<&'a str> {
    let relative = membership.lines().find_map(|line| {
        let mut fields = line.splitn(3, ':');
        let hierarchy = fields.next()?;
        let controllers = fields.next()?;
        let path = fields.next()?;
        let matches = if controller.is_empty() {
            hierarchy == "0" && controllers.is_empty()
        } else {
            controllers.split(',').any(|name| name == controller)
        };
        matches.then_some(path)
    });
    let relative = relative.unwrap_or("/").strip_prefix('/')?;
    if Path::new(relative)
        .components()
        .any(|part| !matches!(part, Component::Normal(_)))
    {
        return None;
    }
    Some(relative)
}

fn read_v2_cpu_max(path: &Path) -> Option<f64> {
    let raw = std::fs::read_to_string(path).ok()?;
    let mut parts = raw.split_whitespace();
    let quota_str = parts.next()?;
    if quota_str == "max" {
        return None;
    }
    let quota: f64 = quota_str.parse().ok()?;
    let period: f64 = parts.next()?.parse().ok()?;
    if quota > 0.0 && period > 0.0 {
        Some(quota / period)
    } else {
        None
    }
}

fn read_v1_cfs_quota(quota_path: &Path, period_path: &Path) -> Option<f64> {
    let quota: i64 = std::fs::read_to_string(quota_path)
        .ok()?
        .trim()
        .parse()
        .ok()?;
    if quota <= 0 {
        return None;
    }
    let period: i64 = std::fs::read_to_string(period_path)
        .ok()?
        .trim()
        .parse()
        .ok()?;
    if period <= 0 {
        return None;
    }
    Some(quota as f64 / period as f64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "reddb-cgroup-cpu-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&path).expect("create isolated fixture");
            Self(path)
        }

        fn write(&self, path: &str, value: &str) {
            let path = self.0.join(path);
            std::fs::create_dir_all(path.parent().expect("fixture parent"))
                .expect("create controller dirs");
            std::fs::write(path, value).expect("write fixture value");
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn v2_detects_inherited_tightest_quota() {
        let fixture = Fixture::new();
        fixture.write("cpu.max", "max 100000\n");
        fixture.write("kubepods/cpu.max", "300000 100000\n");
        fixture.write("kubepods/pod1/cpu.max", "200000 100000\n");
        let (v2, v1) = limits_at(&fixture.0, "0::/kubepods/pod1\n");
        assert_eq!(v2, Some(2.0));
        assert_eq!(v1, None);
    }

    #[test]
    fn v2_ancestor_limit_beats_wider_or_max_child() {
        let fixture = Fixture::new();
        fixture.write("cpu.max", "max 100000");
        fixture.write("slice/cpu.max", "150000 100000");
        fixture.write("slice/pod/cpu.max", "max 100000");
        assert_eq!(limits_at(&fixture.0, "0::/slice/pod\n").0, Some(1.5));
    }

    #[test]
    fn v1_detects_cfs_quota_and_ignores_unlimited() {
        let fixture = Fixture::new();
        fixture.write("cpu/cpu.cfs_quota_us", "-1");
        fixture.write("cpu/cpu.cfs_period_us", "100000");
        fixture.write("cpu/tenant/cpu.cfs_quota_us", "250000");
        fixture.write("cpu/tenant/cpu.cfs_period_us", "100000");
        let (v2, v1) = limits_at(&fixture.0, "4:cpu,cpuacct:/tenant\n");
        assert_eq!(v2, None);
        assert_eq!(v1, Some(2.5));
    }

    #[test]
    fn malformed_traversal_is_rejected() {
        let fixture = Fixture::new();
        fixture.write("outside/cpu.max", "100000 100000");
        fixture.write("root/cpu.max", "max 100000");
        assert_eq!(
            limits_at(&fixture.0.join("root"), "0::/../outside\n"),
            (None, None)
        );
    }

    #[test]
    fn resolve_clamps_quota_to_physical_and_preserves_v2_precedence() {
        assert_eq!(
            resolve_from_inputs(Some(3.0), Some(1.0), 4),
            (3.0, CpuQuotaSource::CgroupV2, 4)
        );
        assert_eq!(
            resolve_from_inputs(Some(16.0), None, 4),
            (4.0, CpuQuotaSource::CgroupV2, 4)
        );
        assert_eq!(
            resolve_from_inputs(Some(0.25), None, 4),
            (0.5, CpuQuotaSource::CgroupV2, 4)
        );
        assert_eq!(
            resolve_from_inputs(None, Some(2.0), 8),
            (2.0, CpuQuotaSource::CgroupV1, 8)
        );
        assert_eq!(
            resolve_from_inputs(None, None, 8),
            (8.0, CpuQuotaSource::Host, 8)
        );
    }
}
