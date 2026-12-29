use std::path::Path;
use std::sync::Once;

pub use crate::utils::cgroup_cpu::CpuQuotaSource;
pub use reddb_file::fs_probe::{FsKind, StorageHardwareProbe, StorageTier};

use crate::storage::memory_budget::MemoryBudget;
use crate::storage::profile::DeployProfile;

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

pub const HTAP_MIN_PARALLEL_ROWS: usize = 8_192;

pub const HTAP_DEFAULT_MORSEL_ROWS: usize = 2_048;

pub const HTAP_MAX_MORSEL_ROWS: usize = 4_096;

pub const HTAP_MAX_PARALLEL_WORKERS: usize = 32;

pub const DISABLE_AUTOTUNED_PAGE_CACHE_BUDGET_ENV: &str =
    "REDDB_DISABLE_AUTOTUNED_PAGE_CACHE_BUDGET";

#[inline]
pub(crate) fn parse_env_truthy(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

pub fn autotuned_page_cache_budget_disabled() -> bool {
    std::env::var(DISABLE_AUTOTUNED_PAGE_CACHE_BUDGET_ENV)
        .ok()
        .is_some_and(|v| parse_env_truthy(&v))
}

pub fn resolve_boot_memory_shares(
    budget: MemoryBudget,
    profile: DeployProfile,
) -> crate::storage::memory_pools::BudgetShares {
    resolve_boot_memory_shares_with_flag(budget, profile, autotuned_page_cache_budget_disabled())
}

pub(crate) fn resolve_boot_memory_shares_with_flag(
    budget: MemoryBudget,
    profile: DeployProfile,
    disable_autotune: bool,
) -> crate::storage::memory_pools::BudgetShares {
    if disable_autotune {
        crate::storage::memory_pools::BudgetShares::resolve(budget, profile)
    } else {
        crate::storage::memory_pools::BudgetShares::resolve_adaptive(budget, profile)
    }
}

pub fn resolve_page_cache_construction_slots(
    budget: MemoryBudget,
    profile: DeployProfile,
    plan: &AutoTuningPlan,
    explicit_cache_pages: Option<usize>,
    disable_autotune: bool,
) -> usize {
    use crate::storage::memory_pools::{
        BudgetShares, BASIS_POINTS_PER_WHOLE, PAGE_CACHE_PAGE_SIZE_BYTES,
    };
    use crate::utils::hardware_governor::HardwareGreedMode;
    use reddb_engine::storage::page_cache::MIN_CACHE_CAPACITY;

    let legacy_shares = BudgetShares::resolve(budget, profile);
    let system_cap_slots = match profile {
        DeployProfile::Serverless => legacy_shares.page_cache_slots(),
        DeployProfile::Embedded | DeployProfile::PrimaryReplica | DeployProfile::Cluster => {
            let max_bytes =
                (budget.resolved_bytes / u64::from(BASIS_POINTS_PER_WHOLE)).saturating_mul(9_500);
            usize::try_from(max_bytes / PAGE_CACHE_PAGE_SIZE_BYTES)
                .unwrap_or(usize::MAX)
                .max(MIN_CACHE_CAPACITY)
        }
    };

    if let Some(explicit) = explicit_cache_pages {
        return explicit.clamp(MIN_CACHE_CAPACITY, system_cap_slots);
    }
    if disable_autotune {
        return legacy_shares.page_cache_slots();
    }
    plan.page_cache_capacity_pages(HardwareGreedMode::Greedy)
        .clamp(MIN_CACHE_CAPACITY, system_cap_slots)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MorselExecutionPlan {
    pub workers: usize,
    pub morsel_rows: usize,
    pub min_parallel_rows: usize,
}

impl MorselExecutionPlan {
    pub const fn single_threaded() -> Self {
        Self {
            workers: 1,
            morsel_rows: HTAP_DEFAULT_MORSEL_ROWS,
            min_parallel_rows: HTAP_MIN_PARALLEL_ROWS,
        }
    }

    pub const fn new(workers: usize, morsel_rows: usize, min_parallel_rows: usize) -> Self {
        let clamped_workers = if workers == 0 {
            1
        } else if workers > HTAP_MAX_PARALLEL_WORKERS {
            HTAP_MAX_PARALLEL_WORKERS
        } else {
            workers
        };
        let clamped_morsel = if morsel_rows == 0 {
            HTAP_DEFAULT_MORSEL_ROWS
        } else {
            morsel_rows
        };
        Self {
            workers: clamped_workers,
            morsel_rows: clamped_morsel,
            min_parallel_rows,
        }
    }

    pub const fn should_parallelize(&self, row_count: usize) -> bool {
        self.workers > 1 && row_count >= self.min_parallel_rows
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct HardwareEnvelope {
    pub effective_vcpus: f64,
    pub cpu_quota_source: CpuQuotaSource,
    pub physical_cpus: usize,
    pub memory_budget: MemoryBudget,
    pub memory_budget_bytes: u64,
    pub storage_tier: StorageTier,
    pub baseline_fsync_us: u64,
    pub hw_queues: usize,
    pub available_disk_bytes: u64,
    pub fs_kind: FsKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoTuningPlan {
    pub tokio_workers: usize,
    pub io_execution_workers: usize,
    pub http_max_handlers: usize,
    pub wal_lanes: usize,
    pub wal_prealloc_bytes: u64,
    pub group_commit_window_us: u64,
    pub checkpoint_wal_trigger_bytes: u64,
    pub snapshot_apply_concurrency: usize,
    pub replication_wal_buffer_bytes: usize,
    pub page_cache_budget_bytes: u64,
    pub query_l2_cache_budget_bytes: u64,
    pub cluster_shipper_concurrency: usize,
    pub readahead_distance: usize,
    pub combine_distance: usize,
    pub htap_parallel_workers: usize,
    pub htap_morsel_rows: usize,
    pub bg_maintenance_low_priority: bool,
}

impl AutoTuningPlan {
    pub const fn effective_readahead_distance(
        &self,
        mode: crate::utils::hardware_governor::HardwareGreedMode,
    ) -> usize {
        let base = if self.readahead_distance == 0 {
            1
        } else {
            self.readahead_distance
        };
        match mode {
            crate::utils::hardware_governor::HardwareGreedMode::Greedy
            | crate::utils::hardware_governor::HardwareGreedMode::Balanced => base,
            crate::utils::hardware_governor::HardwareGreedMode::Yielding => {
                let halved = base / 2;
                if halved < 2 {
                    2
                } else {
                    halved
                }
            }
        }
    }

    pub const fn read_stream_config(
        &self,
        page_size: usize,
        mode: crate::utils::hardware_governor::HardwareGreedMode,
    ) -> reddb_file::read_stream::ReadStreamConfig {
        reddb_file::read_stream::ReadStreamConfig::new(
            self.effective_readahead_distance(mode),
            self.combine_distance,
            page_size,
        )
    }

    pub const fn effective_page_cache_budget_bytes(
        &self,
        mode: crate::utils::hardware_governor::HardwareGreedMode,
    ) -> u64 {
        match mode {
            crate::utils::hardware_governor::HardwareGreedMode::Greedy => {
                self.page_cache_budget_bytes
            }
            crate::utils::hardware_governor::HardwareGreedMode::Balanced => {
                (self.page_cache_budget_bytes / 100) * 85
            }
            crate::utils::hardware_governor::HardwareGreedMode::Yielding => {
                self.page_cache_budget_bytes / 2
            }
        }
    }

    pub const fn page_cache_capacity_pages(
        &self,
        mode: crate::utils::hardware_governor::HardwareGreedMode,
    ) -> usize {
        let page_bytes = crate::storage::memory_pools::PAGE_CACHE_PAGE_SIZE_BYTES;
        let pages = self.effective_page_cache_budget_bytes(mode) / page_bytes;
        if pages == 0 {
            1
        } else if pages > (usize::MAX as u64) {
            usize::MAX
        } else {
            pages as usize
        }
    }

    pub const fn effective_htap_workers(
        &self,
        row_count: usize,
        mode: crate::utils::hardware_governor::HardwareGreedMode,
    ) -> usize {
        if row_count < HTAP_MIN_PARALLEL_ROWS {
            return 1;
        }
        match mode {
            crate::utils::hardware_governor::HardwareGreedMode::Yielding => 1,
            crate::utils::hardware_governor::HardwareGreedMode::Balanced
            | crate::utils::hardware_governor::HardwareGreedMode::Greedy => {
                let morsel = if self.htap_morsel_rows == 0 {
                    HTAP_DEFAULT_MORSEL_ROWS
                } else {
                    self.htap_morsel_rows
                };
                let morsels = row_count.div_ceil(morsel);
                let base = if self.htap_parallel_workers == 0 {
                    1
                } else if self.htap_parallel_workers > HTAP_MAX_PARALLEL_WORKERS {
                    HTAP_MAX_PARALLEL_WORKERS
                } else {
                    self.htap_parallel_workers
                };
                if morsels < base {
                    if morsels == 0 {
                        1
                    } else {
                        morsels
                    }
                } else {
                    base
                }
            }
        }
    }

    pub const fn morsel_execution_plan(
        &self,
        row_count: usize,
        mode: crate::utils::hardware_governor::HardwareGreedMode,
    ) -> MorselExecutionPlan {
        let morsel_rows = if self.htap_morsel_rows == 0 {
            HTAP_DEFAULT_MORSEL_ROWS
        } else {
            self.htap_morsel_rows
        };
        MorselExecutionPlan {
            workers: self.effective_htap_workers(row_count, mode),
            morsel_rows,
            min_parallel_rows: HTAP_MIN_PARALLEL_ROWS,
        }
    }
}

impl HardwareEnvelope {
    pub const fn cpu_quota_source_str(&self) -> &'static str {
        self.cpu_quota_source.as_str()
    }

    pub fn detect(
        memory_budget: MemoryBudget,
        data_path: Option<&Path>,
        run_fsync_probe: bool,
    ) -> Self {
        let (effective_vcpus, cpu_quota_source, physical_cpus) =
            crate::utils::cgroup_cpu::resolve_effective_vcpus();
        let storage = match data_path {
            Some(path) => StorageHardwareProbe::probe_path(path, run_fsync_probe),
            None => StorageHardwareProbe::in_memory(),
        };
        Self::from_parts(
            effective_vcpus,
            cpu_quota_source,
            physical_cpus,
            memory_budget,
            storage,
        )
    }

    pub fn from_parts(
        effective_vcpus: f64,
        cpu_quota_source: CpuQuotaSource,
        physical_cpus: usize,
        memory_budget: MemoryBudget,
        storage: StorageHardwareProbe,
    ) -> Self {
        let physical = physical_cpus.max(1);
        let vcpus = if effective_vcpus.is_finite() && effective_vcpus > 0.0 {
            effective_vcpus.clamp(0.5, physical as f64)
        } else {
            physical as f64
        };
        Self {
            effective_vcpus: vcpus,
            cpu_quota_source,
            physical_cpus: physical,
            memory_budget_bytes: memory_budget.resolved_bytes,
            memory_budget,
            storage_tier: storage.tier,
            baseline_fsync_us: storage.baseline_fsync_us,
            hw_queues: storage.hw_queues.max(1),
            available_disk_bytes: storage.available_disk_bytes,
            fs_kind: storage.fs.kind,
        }
    }

    pub fn derive_tuning_plan(&self, profile: DeployProfile) -> AutoTuningPlan {
        let is_serverless = matches!(profile, DeployProfile::Serverless);
        let vcpus_ceil = self.effective_vcpus.ceil().max(1.0) as usize;

        let tokio_workers = if is_serverless {
            vcpus_ceil.clamp(1, 4)
        } else {
            vcpus_ceil.clamp(2, 16)
        };

        let io_execution_workers = if is_serverless {
            (self.effective_vcpus * 4.0).round().clamp(8.0, 32.0) as usize
        } else {
            (self.effective_vcpus * 8.0).round().clamp(16.0, 128.0) as usize
        };

        let http_max_handlers = (io_execution_workers.saturating_mul(4)).clamp(64, 512);

        let wal_lanes = 1;

        let tight_disk = self.available_disk_bytes > 0 && self.available_disk_bytes < 512 * MIB;
        let wal_prealloc_bytes = if is_serverless {
            2 * MIB
        } else if tight_disk {
            4 * MIB
        } else {
            match self.storage_tier {
                StorageTier::Nvme | StorageTier::Ssd => 16 * MIB,
                StorageTier::SdOrNetwork | StorageTier::Tmpfs => 4 * MIB,
            }
        };

        let group_commit_window_us = match self.storage_tier {
            StorageTier::Tmpfs => 0,
            StorageTier::Nvme => 0,
            StorageTier::Ssd => {
                if self.baseline_fsync_us > 0 && self.baseline_fsync_us < 800 {
                    0
                } else {
                    250
                }
            }
            StorageTier::SdOrNetwork => {
                if self.baseline_fsync_us > 0 {
                    (self.baseline_fsync_us / 4).clamp(500, 2_000)
                } else {
                    1_000
                }
            }
        };

        let mut checkpoint_wal_trigger_bytes = if is_serverless {
            8 * MIB
        } else {
            (self.memory_budget_bytes / 16).clamp(16 * MIB, 256 * MIB)
        };
        if self.available_disk_bytes > 0 {
            let disk_cap = (self.available_disk_bytes / 8).max(4 * MIB);
            checkpoint_wal_trigger_bytes = checkpoint_wal_trigger_bytes.min(disk_cap);
        }

        let snapshot_apply_concurrency = if is_serverless
            || self.memory_budget_bytes <= (3 * GIB) / 2
            || matches!(self.storage_tier, StorageTier::SdOrNetwork)
        {
            1
        } else if self.memory_budget_bytes <= 4 * GIB {
            2
        } else {
            (vcpus_ceil / 2).clamp(2, 4)
        };

        let replication_wal_buffer_bytes = if is_serverless {
            (4 * MIB) as usize
        } else if self.memory_budget_bytes >= 4 * GIB {
            let scaled = (self.memory_budget_bytes / 10).clamp(128 * MIB, 2 * GIB);
            usize::try_from(scaled).unwrap_or((2 * GIB) as usize)
        } else {
            let scaled = (self.memory_budget_bytes / 32).clamp(8 * MIB, 128 * MIB);
            usize::try_from(scaled).unwrap_or((128 * MIB) as usize)
        };

        let adaptive_shares = crate::storage::memory_pools::BudgetShares::resolve_adaptive(
            self.memory_budget,
            profile,
        );
        let page_cache_budget_bytes =
            adaptive_shares.share_bytes(crate::storage::memory_pools::MemoryPool::PageCache);
        let query_l2_cache_budget_bytes =
            adaptive_shares.share_bytes(crate::storage::memory_pools::MemoryPool::QueryBuffers);

        let cluster_shipper_concurrency = if is_serverless {
            2
        } else {
            (vcpus_ceil.saturating_mul(2))
                .clamp(2, 16)
                .min(self.hw_queues.max(4).saturating_mul(2))
        };

        let low_ram = self.memory_budget_bytes < 512 * MIB;
        let readahead_distance = if is_serverless || low_ram {
            4
        } else {
            match self.storage_tier {
                StorageTier::Nvme => (16usize.saturating_add(self.hw_queues.min(16))).clamp(16, 32),
                StorageTier::Ssd => (8usize.saturating_add(self.hw_queues.min(8))).clamp(8, 16),
                StorageTier::SdOrNetwork => {
                    (4usize.saturating_add(self.hw_queues.min(4))).clamp(4, 8)
                }
                StorageTier::Tmpfs => 4,
            }
        };
        let combine_distance = if is_serverless || low_ram {
            8
        } else if matches!(self.storage_tier, StorageTier::SdOrNetwork)
            || self.memory_budget_bytes < GIB
        {
            16
        } else {
            32
        };

        let htap_parallel_workers = if is_serverless {
            1
        } else {
            (self.effective_vcpus.floor() as usize).clamp(1, HTAP_MAX_PARALLEL_WORKERS)
        };
        let htap_morsel_rows = if !is_serverless
            && self.memory_budget_bytes >= 8 * GIB
            && htap_parallel_workers >= 8
        {
            HTAP_MAX_MORSEL_ROWS
        } else {
            HTAP_DEFAULT_MORSEL_ROWS
        };

        AutoTuningPlan {
            tokio_workers,
            io_execution_workers,
            http_max_handlers,
            wal_lanes,
            wal_prealloc_bytes,
            group_commit_window_us,
            checkpoint_wal_trigger_bytes,
            snapshot_apply_concurrency,
            replication_wal_buffer_bytes,
            page_cache_budget_bytes,
            query_l2_cache_budget_bytes,
            cluster_shipper_concurrency,
            readahead_distance,
            combine_distance,
            htap_parallel_workers,
            htap_morsel_rows,
            bg_maintenance_low_priority: true,
        }
    }

    pub fn log_once(&self, plan: &AutoTuningPlan) {
        static LOGGED: Once = Once::new();
        LOGGED.call_once(|| {
            tracing::info!(
                effective_vcpus = self.effective_vcpus,
                cpu_quota_source = self.cpu_quota_source_str(),
                physical_cpus = self.physical_cpus,
                memory_budget_bytes = self.memory_budget_bytes,
                storage_tier = self.storage_tier.as_str(),
                baseline_fsync_us = self.baseline_fsync_us,
                hw_queues = self.hw_queues,
                available_disk_bytes = self.available_disk_bytes,
                fs_kind = self.fs_kind.as_str(),
                tokio_workers = plan.tokio_workers,
                io_execution_workers = plan.io_execution_workers,
                wal_lanes = plan.wal_lanes,
                wal_prealloc_bytes = plan.wal_prealloc_bytes,
                group_commit_window_us = plan.group_commit_window_us,
                checkpoint_wal_trigger_bytes = plan.checkpoint_wal_trigger_bytes,
                snapshot_apply_concurrency = plan.snapshot_apply_concurrency,
                replication_wal_buffer_bytes = plan.replication_wal_buffer_bytes,
                page_cache_budget_bytes = plan.page_cache_budget_bytes,
                query_l2_cache_budget_bytes = plan.query_l2_cache_budget_bytes,
                cluster_shipper_concurrency = plan.cluster_shipper_concurrency,
                readahead_distance = plan.readahead_distance,
                combine_distance = plan.combine_distance,
                htap_parallel_workers = plan.htap_parallel_workers,
                htap_morsel_rows = plan.htap_morsel_rows,
                "hardware envelope and auto-tuning plan resolved"
            );
        });
    }
}

pub fn apply_background_thread_priority() -> bool {
    #[cfg(target_os = "linux")]
    {
        let nice_ok = unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, 10) } == 0;
        const IOPRIO_WHO_PROCESS: libc::c_int = 1;
        const IOPRIO_CLASS_IDLE: libc::c_int = 3;
        const IOPRIO_CLASS_SHIFT: u32 = 13;
        let self_tid: libc::c_int = 0;
        let idle_prio: libc::c_int = IOPRIO_CLASS_IDLE << IOPRIO_CLASS_SHIFT;
        let io_ok = unsafe {
            libc::syscall(
                libc::SYS_ioprio_set,
                IOPRIO_WHO_PROCESS,
                self_tid,
                idle_prio,
            )
        } == 0;
        nice_ok || io_ok
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::Threading::{
            GetCurrentThread, SetThreadPriority, THREAD_PRIORITY_BELOW_NORMAL,
        };
        unsafe { SetThreadPriority(GetCurrentThread(), THREAD_PRIORITY_BELOW_NORMAL) != 0 }
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory_budget::MemoryBudgetSource;
    use reddb_file::fs_probe::FsProfile;

    fn budget(bytes: u64) -> MemoryBudget {
        MemoryBudget {
            resolved_bytes: bytes,
            source: MemoryBudgetSource::CgroupV2,
        }
    }

    #[test]
    fn raspberry_pi_microsd_plan_uses_single_wal_lane_and_adaptive_group_commit() {
        let storage = StorageHardwareProbe {
            fs: FsProfile::from_linux_magic(0xEF53, 4096),
            tier: StorageTier::SdOrNetwork,
            baseline_fsync_us: 6_050,
            hw_queues: 1,
            available_disk_bytes: 16 * GIB,
        };
        let env = HardwareEnvelope::from_parts(
            3.0,
            CpuQuotaSource::CgroupV2,
            4,
            budget(3 * GIB),
            storage,
        );
        let plan = env.derive_tuning_plan(DeployProfile::Embedded);

        assert_eq!(env.cpu_quota_source_str(), "cgroup_v2");
        assert_eq!(plan.tokio_workers, 3);
        assert_eq!(plan.io_execution_workers, 24);
        assert_eq!(plan.http_max_handlers, 96);
        assert_eq!(plan.wal_lanes, 1);
        assert_eq!(plan.wal_prealloc_bytes, 4 * MIB);
        assert_eq!(plan.group_commit_window_us, 1_512);
        assert_eq!(plan.snapshot_apply_concurrency, 1);
        assert_eq!(plan.replication_wal_buffer_bytes, (96 * MIB) as usize);
        assert_eq!(plan.readahead_distance, 5);
        assert_eq!(plan.combine_distance, 16);
        assert!(plan.bg_maintenance_low_priority);
    }

    #[test]
    fn multi_core_nvme_server_uses_single_wal_lane_by_default_and_zero_sleep_leader_election() {
        let storage = StorageHardwareProbe {
            fs: FsProfile::from_linux_magic(0xEF53, 4096),
            tier: StorageTier::Nvme,
            baseline_fsync_us: 320,
            hw_queues: 8,
            available_disk_bytes: 200 * GIB,
        };
        let env =
            HardwareEnvelope::from_parts(8.0, CpuQuotaSource::Host, 8, budget(16 * GIB), storage);
        let plan = env.derive_tuning_plan(DeployProfile::Cluster);

        assert_eq!(plan.tokio_workers, 8);
        assert_eq!(plan.io_execution_workers, 64);
        assert_eq!(plan.wal_lanes, 1);
        assert_eq!(plan.wal_prealloc_bytes, 16 * MIB);
        assert_eq!(plan.group_commit_window_us, 0);
        assert_eq!(plan.checkpoint_wal_trigger_bytes, 256 * MIB);
        assert_eq!(plan.snapshot_apply_concurrency, 4);
        assert_eq!(
            plan.replication_wal_buffer_bytes,
            ((16 * GIB) / 10) as usize
        );
        assert_eq!(plan.page_cache_budget_bytes, 9_964_318_800);
        assert_eq!(plan.query_l2_cache_budget_bytes, 1_717_986_000);
        assert_eq!(plan.cluster_shipper_concurrency, 16);
        assert_eq!(plan.readahead_distance, 24);
        assert_eq!(plan.combine_distance, 32);
        assert_eq!(
            plan.effective_readahead_distance(
                crate::utils::hardware_governor::HardwareGreedMode::Yielding
            ),
            12
        );
        let stream_cfg = plan.read_stream_config(
            16 * 1024,
            crate::utils::hardware_governor::HardwareGreedMode::Greedy,
        );
        assert_eq!(stream_cfg.readahead_distance, 24);
        assert_eq!(stream_cfg.effective_combine_pages(), 8);
    }

    #[test]
    fn serverless_256_mib_stays_strictly_bounded() {
        let storage = StorageHardwareProbe {
            fs: FsProfile::from_linux_magic(0xEF53, 4096),
            tier: StorageTier::Nvme,
            baseline_fsync_us: 400,
            hw_queues: 4,
            available_disk_bytes: 10 * GIB,
        };
        let env = HardwareEnvelope::from_parts(
            2.0,
            CpuQuotaSource::CgroupV2,
            8,
            budget(256 * MIB),
            storage,
        );
        let plan = env.derive_tuning_plan(DeployProfile::Serverless);

        assert_eq!(plan.wal_lanes, 1);
        assert_eq!(plan.wal_prealloc_bytes, 2 * MIB);
        assert_eq!(plan.checkpoint_wal_trigger_bytes, 8 * MIB);
        assert_eq!(plan.snapshot_apply_concurrency, 1);
        assert_eq!(plan.replication_wal_buffer_bytes, (4 * MIB) as usize);
        assert_eq!(plan.cluster_shipper_concurrency, 2);
        assert_eq!(plan.readahead_distance, 4);
        assert_eq!(plan.combine_distance, 8);
    }

    #[test]
    fn tight_disk_caps_wal_prealloc_and_checkpoint_trigger() {
        let storage = StorageHardwareProbe {
            fs: FsProfile::from_linux_magic(0xEF53, 4096),
            tier: StorageTier::Nvme,
            baseline_fsync_us: 250,
            hw_queues: 4,
            available_disk_bytes: 128 * MIB,
        };
        let env =
            HardwareEnvelope::from_parts(4.0, CpuQuotaSource::Host, 4, budget(4 * GIB), storage);
        let plan = env.derive_tuning_plan(DeployProfile::Embedded);

        assert_eq!(plan.wal_prealloc_bytes, 4 * MIB);
        assert_eq!(plan.checkpoint_wal_trigger_bytes, 16 * MIB);
    }

    #[test]
    fn big_ram_32_gib_and_128_gib_auto_scale_page_cache_l2_and_replication_wal() {
        let storage = StorageHardwareProbe {
            fs: FsProfile::from_linux_magic(0xEF53, 4096),
            tier: StorageTier::Nvme,
            baseline_fsync_us: 200,
            hw_queues: 16,
            available_disk_bytes: 500 * GIB,
        };
        let env32 = HardwareEnvelope::from_parts(
            8.0,
            CpuQuotaSource::CgroupV2,
            16,
            budget(32 * GIB),
            storage.clone(),
        );
        let plan32 = env32.derive_tuning_plan(DeployProfile::Cluster);
        assert_eq!(
            plan32.page_cache_budget_bytes,
            ((32 * GIB) / 10_000) * 6_500
        );
        assert_eq!(plan32.query_l2_cache_budget_bytes, 4_466_765_900);
        assert_eq!(plan32.replication_wal_buffer_bytes, (2 * GIB) as usize);
        assert_eq!(
            plan32.effective_page_cache_budget_bytes(
                crate::utils::hardware_governor::HardwareGreedMode::Greedy
            ),
            plan32.page_cache_budget_bytes
        );
        assert_eq!(
            plan32.effective_page_cache_budget_bytes(
                crate::utils::hardware_governor::HardwareGreedMode::Yielding
            ),
            plan32.page_cache_budget_bytes / 2
        );
        assert!(
            plan32.page_cache_capacity_pages(
                crate::utils::hardware_governor::HardwareGreedMode::Greedy
            ) > 1_000_000
        );

        let env8 = HardwareEnvelope::from_parts(
            8.0,
            CpuQuotaSource::CgroupV2,
            16,
            budget(8 * GIB),
            storage,
        );
        let plan8 = env8.derive_tuning_plan(DeployProfile::Cluster);
        assert_eq!(plan8.page_cache_budget_bytes, ((8 * GIB) / 10_000) * 4_500);
        assert_eq!(
            plan8.query_l2_cache_budget_bytes,
            ((8 * GIB) / 10_000) * 1_000
        );
        assert_eq!(
            plan8.replication_wal_buffer_bytes,
            ((8 * GIB) / 10) as usize
        );
    }

    #[test]
    fn htap_morsel_workers_scale_across_vcpus_and_yield_cleanly() {
        use crate::utils::hardware_governor::HardwareGreedMode;

        let storage = StorageHardwareProbe {
            fs: FsProfile::from_linux_magic(0xEF53, 4096),
            tier: StorageTier::Nvme,
            baseline_fsync_us: 200,
            hw_queues: 16,
            available_disk_bytes: 500 * GIB,
        };

        let env64 = HardwareEnvelope::from_parts(
            64.0,
            CpuQuotaSource::Host,
            64,
            budget(64 * GIB),
            storage.clone(),
        );
        let plan64 = env64.derive_tuning_plan(DeployProfile::Cluster);
        assert_eq!(plan64.htap_parallel_workers, 32);
        assert_eq!(plan64.htap_morsel_rows, HTAP_MAX_MORSEL_ROWS);
        assert_eq!(
            plan64.effective_htap_workers(HTAP_MIN_PARALLEL_ROWS - 1, HardwareGreedMode::Greedy),
            1
        );
        assert_eq!(
            plan64.effective_htap_workers(1_000_000, HardwareGreedMode::Yielding),
            1
        );
        assert_eq!(
            plan64.effective_htap_workers(1_000_000, HardwareGreedMode::Greedy),
            32
        );
        assert_eq!(
            plan64.effective_htap_workers(1_000_000, HardwareGreedMode::Balanced),
            32
        );
        assert_eq!(
            plan64.effective_htap_workers(16_384, HardwareGreedMode::Greedy),
            4
        );
        let morsel_plan = plan64.morsel_execution_plan(200_000, HardwareGreedMode::Greedy);
        assert_eq!(morsel_plan.workers, 32);
        assert_eq!(morsel_plan.morsel_rows, HTAP_MAX_MORSEL_ROWS);
        assert!(morsel_plan.should_parallelize(200_000));

        let env4 = HardwareEnvelope::from_parts(
            4.0,
            CpuQuotaSource::CgroupV2,
            16,
            budget(4 * GIB),
            storage.clone(),
        );
        let plan4 = env4.derive_tuning_plan(DeployProfile::Embedded);
        assert_eq!(plan4.htap_parallel_workers, 4);
        assert_eq!(plan4.htap_morsel_rows, HTAP_DEFAULT_MORSEL_ROWS);
        assert_eq!(
            plan4.effective_htap_workers(32_768, HardwareGreedMode::Balanced),
            4
        );

        let plan_sv = env4.derive_tuning_plan(DeployProfile::Serverless);
        assert_eq!(plan_sv.htap_parallel_workers, 1);
        assert_eq!(
            plan_sv.effective_htap_workers(1_000_000, HardwareGreedMode::Greedy),
            1
        );
    }

    #[test]
    fn background_thread_priority_helper_never_panics() {
        let handle = std::thread::spawn(apply_background_thread_priority);
        let _ = handle.join().expect("thread joined cleanly");
    }

    #[test]
    fn adaptive_cache_and_arena_follow_boot_overrides_and_pressure() {
        use crate::storage::memory_pools::{BudgetShares, MemoryAccounting, MemoryPool};

        let profile = DeployProfile::Cluster;
        for (gib, arena, slots) in [
            (4, 1_717_984_000, 78_643),
            (16, 3_435_972_000, 608_173),
            (32, 3_435_972_000, 1_363_148),
            (64, 5_497_557_600, 2_726_297),
        ] {
            let b = budget(gib * GIB);
            let storage = StorageHardwareProbe {
                fs: FsProfile::from_linux_magic(0xEF53, 4096),
                tier: StorageTier::Nvme,
                baseline_fsync_us: 150,
                hw_queues: 16,
                available_disk_bytes: 512 * GIB,
            };
            let env = HardwareEnvelope::from_parts(8.0, CpuQuotaSource::Host, 8, b, storage);
            let plan = env.derive_tuning_plan(profile);
            let capacity =
                |pages, off| resolve_page_cache_construction_slots(b, profile, &plan, pages, off);
            let shares = resolve_boot_memory_shares_with_flag(b, profile, false);
            assert_eq!(shares.share_bytes(MemoryPool::SegmentArena), arena);
            assert_eq!(shares.page_cache_slots(), slots);
            assert_eq!(capacity(None, false), slots);
            let legacy = BudgetShares::resolve(b, profile);
            assert_eq!(
                resolve_boot_memory_shares_with_flag(b, profile, true),
                legacy
            );
            assert_eq!(capacity(None, true), legacy.page_cache_slots());
            let max_pages = usize::try_from(shares.total_share_bytes() / 16_384).unwrap();
            for off in [true, false] {
                assert_eq!(capacity(Some(512), off), 512);
                assert_eq!(capacity(Some(usize::MAX), off), max_pages);
            }

            let accounting = MemoryAccounting::from_shares(b, shares);
            let usable = b.resolved_bytes - accounting.elastic_reserve_bytes();
            assert!(usable <= shares.total_share_bytes());
            assert!(!accounting.try_borrow_elastic(MemoryPool::SegmentArena, usable + 1));
            accounting.apply_governor_posture(3_000, true);
            assert!(!accounting.try_borrow_elastic(MemoryPool::SegmentArena, 1));
            for quarters in [4, 3, 2, 1, 4] {
                accounting.set_working_set_quarters(quarters);
                assert_eq!(accounting.working_set_target(arena), arena * quarters / 4);
                let pages = slots as u64;
                assert_eq!(accounting.working_set_target(pages), pages * quarters / 4);
            }
        }
    }

    #[test]
    fn page_cache_construction_slots_scales_for_big_ram_preserves_overrides_and_rollback() {
        use crate::storage::memory_pools::BudgetShares;
        use crate::utils::hardware_governor::HardwareGreedMode;

        let storage = StorageHardwareProbe {
            fs: FsProfile::from_linux_magic(0xEF53, 4096),
            tier: StorageTier::Nvme,
            baseline_fsync_us: 150,
            hw_queues: 16,
            available_disk_bytes: 512 * GIB,
        };

        let b_sv = budget(256 * MIB);
        let env_sv =
            HardwareEnvelope::from_parts(2.0, CpuQuotaSource::CgroupV2, 8, b_sv, storage.clone());
        let plan_sv = env_sv.derive_tuning_plan(DeployProfile::Serverless);
        let legacy_sv = BudgetShares::resolve(b_sv, DeployProfile::Serverless).page_cache_slots();
        assert_eq!(
            resolve_page_cache_construction_slots(
                b_sv,
                DeployProfile::Serverless,
                &plan_sv,
                None,
                false,
            ),
            legacy_sv
        );
        assert_eq!(
            resolve_page_cache_construction_slots(
                b_sv,
                DeployProfile::Serverless,
                &plan_sv,
                Some(128),
                false,
            ),
            128
        );
        assert_eq!(
            resolve_page_cache_construction_slots(
                b_sv,
                DeployProfile::Serverless,
                &plan_sv,
                Some(500_000),
                false,
            ),
            legacy_sv,
            "serverless cap must never be exceeded by explicit override"
        );

        let b_pi = budget(3 * GIB);
        let env_pi =
            HardwareEnvelope::from_parts(4.0, CpuQuotaSource::Host, 4, b_pi, storage.clone());
        let plan_pi = env_pi.derive_tuning_plan(DeployProfile::Cluster);
        let legacy_pi = BudgetShares::resolve(b_pi, DeployProfile::Cluster).page_cache_slots();
        assert_eq!(
            resolve_page_cache_construction_slots(
                b_pi,
                DeployProfile::Cluster,
                &plan_pi,
                None,
                false,
            ),
            legacy_pi
        );

        let b8 = budget(8 * GIB);
        let env8 =
            HardwareEnvelope::from_parts(8.0, CpuQuotaSource::CgroupV2, 16, b8, storage.clone());
        let plan8 = env8.derive_tuning_plan(DeployProfile::Embedded);
        let legacy8 = BudgetShares::resolve(b8, DeployProfile::Embedded).page_cache_slots();
        let auto8 =
            resolve_page_cache_construction_slots(b8, DeployProfile::Embedded, &plan8, None, false);
        assert_eq!(
            auto8,
            plan8.page_cache_capacity_pages(HardwareGreedMode::Greedy)
        );
        assert!(
            auto8 > legacy8 * 2,
            "8 GiB construction slots {auto8} must exceed 2x legacy {legacy8}"
        );
        assert_eq!(
            resolve_page_cache_construction_slots(b8, DeployProfile::Embedded, &plan8, None, true,),
            legacy8,
            "REDDB_DISABLE_AUTOTUNED_PAGE_CACHE_BUDGET rollback must restore legacy 20% slots"
        );

        let b32 = budget(32 * GIB);
        let env32 = HardwareEnvelope::from_parts(16.0, CpuQuotaSource::CgroupV2, 32, b32, storage);
        let plan32 = env32.derive_tuning_plan(DeployProfile::Cluster);
        let legacy32 = BudgetShares::resolve(b32, DeployProfile::Cluster).page_cache_slots();
        let auto32 = resolve_page_cache_construction_slots(
            b32,
            DeployProfile::Cluster,
            &plan32,
            None,
            false,
        );
        assert_eq!(
            auto32,
            plan32.page_cache_capacity_pages(HardwareGreedMode::Greedy)
        );
        assert!(
            auto32 > legacy32 * 3,
            "32 GiB construction slots {auto32} must exceed 3x legacy {legacy32}"
        );
        assert_eq!(
            resolve_page_cache_construction_slots(
                b32,
                DeployProfile::Cluster,
                &plan32,
                Some(512),
                false,
            ),
            512,
            "explicit user cache_pages override must be preserved verbatim"
        );
        let b64m = budget(64 * MIB);
        let capped = resolve_page_cache_construction_slots(
            b64m,
            DeployProfile::Embedded,
            &plan32,
            Some(10_000_000),
            false,
        );
        assert!(
            (capped as u64) * crate::storage::memory_pools::PAGE_CACHE_PAGE_SIZE_BYTES <= 64 * MIB,
            "oversized explicit override must stay strictly inside process memory budget"
        );

        let shares_auto = resolve_boot_memory_shares_with_flag(b32, DeployProfile::Cluster, false);
        let shares_legacy = resolve_boot_memory_shares_with_flag(b32, DeployProfile::Cluster, true);
        assert!(
            shares_auto.page_cache_slots() > shares_legacy.page_cache_slots() * 3,
            "boot shares must align 1:1 with Big-RAM PageCache construction capacity"
        );
    }
}
