//! Live neighbor-aware runtime hardware governor (`HardwareEnvelope` v2 / `M-12`).
//!
//! Boot-time [`super::HardwareEnvelope`] detects static host/container limits
//! (CPU quota, memory budget, storage tier). This module adds a lightweight
//! periodic runtime feedback loop that samples live Linux kernel contention
//! signals (zero `unsafe` code; graceful no-op fallback on non-Linux hosts):
//!
//! - **Linux PSI (Pressure Stall Information):**
//!   - cgroup-scoped `{cpu,memory,io}.pressure` with `/proc/pressure/{cpu,memory,io}` fallback
//! - **Host scheduler queue depth:**
//!   - `/proc/loadavg` (`1m`/`5m`/`15m` load and `runnable/total` tasks vs `physical_cpus`)
//! - **Cgroup CPU usage & CFS throttling deltas:**
//!   - `/sys/fs/cgroup/cpu.stat` (`usage_usec`, `throttled_usec`, `nr_throttled`)
//!
//! Using asymmetric hysteresis (1-sample fast downshift on pressure, 3-sample
//! calm upshift to prevent oscillation), the governor classifies the runtime
//! into three operational postures:
//!
//! - [`HardwareGreedMode::Greedy`] — uncontended solo host/container: unlocks
//!   maximum safe elastic memory-pool borrowing and full background/IO capacity
//!   so available hardware does not sit idle.
//! - [`HardwareGreedMode::Balanced`] — moderate shared load: keeps conservative
//!   default reserves and steady cache targets.
//! - [`HardwareGreedMode::Yielding`] — contended co-tenant host, CFS quota
//!   throttling, or memory/IO stall pressure: pauses new elastic borrowing,
//!   widens the safety reserve, asks `AllocatorPressure` to trim cold caches
//!   smoothly, and sheds non-critical background housekeeping.
//!
//! Serverless profiles (`DeployProfile::Serverless`) preserve their strict
//! static per-pool memory bounds regardless of governor posture.

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::storage::profile::DeployProfile;
use crate::utils::hardware_envelope::{AutoTuningPlan, HardwareEnvelope, StorageTier};
use crate::utils::oom_rescue::{global_oom_rescue, OomRescueSnapshot};

/// Default interval between live procfs/cgroup reads on `reddb-maintenance`.
pub const GOVERNOR_SAMPLE_INTERVAL: Duration = Duration::from_secs(2);

/// Consecutive calm ticks required before stepping up toward [`HardwareGreedMode::Greedy`].
pub const UPGRADE_HYSTERESIS_SAMPLES: u8 = 3;

/// Reserve basis points (of total memory budget) per posture.
pub const GREEDY_RESERVE_BP: u64 = 1_500; // 15% (capped at 256 MiB)
pub const BALANCED_RESERVE_BP: u64 = 2_000; // 20% (capped at 256 MiB — matches static default)
pub const YIELDING_RESERVE_BP: u64 = 3_000; // 30% (capped at 384 MiB)

/// Parsed Linux PSI (`some` + optional `full`) pressure record.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PsiMetric {
    pub some_avg10: f64,
    pub some_avg60: f64,
    pub some_avg300: f64,
    pub some_total_us: u64,
    pub full_avg10: f64,
    pub full_avg60: f64,
    pub full_avg300: f64,
    pub full_total_us: u64,
}

/// Parsed Linux `/proc/loadavg` record.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct LoadAvgSample {
    pub load_1m: f64,
    pub load_5m: f64,
    pub load_15m: f64,
    pub runnable_tasks: u32,
    pub total_tasks: u32,
}

/// Raw cumulative counters read from Linux cgroup v2 `cpu.stat`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CgroupCpuTick {
    pub usage_usec: u64,
    pub throttled_usec: u64,
    pub nr_throttled: u64,
}

/// Combined host/container telemetry sample fed into [`HardwareGovernor::evaluate_sample`].
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct HostPressureSample {
    pub cpu_psi: Option<PsiMetric>,
    pub memory_psi: Option<PsiMetric>,
    pub io_psi: Option<PsiMetric>,
    pub load_avg: Option<LoadAvgSample>,
    pub cgroup_cpu: Option<CgroupCpuTick>,
}

impl HostPressureSample {
    fn has_any_signal(&self) -> bool {
        self.cpu_psi.is_some()
            || self.memory_psi.is_some()
            || self.io_psi.is_some()
            || self.load_avg.is_some()
            || self.cgroup_cpu.is_some()
    }
}

/// Live resource extraction posture selected by [`HardwareGovernor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum HardwareGreedMode {
    /// Contended neighbor environment, throttling, or memory/IO stalls — shed non-urgent work.
    Yielding = 0,
    /// Moderate multi-tenant activity — balanced reserves and steady working sets.
    Balanced = 1,
    /// Uncontended solo host/container — aggressively utilize available RAM & CPU headroom.
    Greedy = 2,
}

impl HardwareGreedMode {
    /// Stable Prometheus / `red.stats` label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Yielding => "yielding",
            Self::Balanced => "balanced",
            Self::Greedy => "greedy",
        }
    }

    /// Numeric gauge code (`0 = yielding`, `1 = balanced`, `2 = greedy`).
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    const fn from_u8(code: u8) -> Self {
        match code {
            0 => Self::Yielding,
            2 => Self::Greedy,
            _ => Self::Balanced,
        }
    }
}

/// Actionable bottleneck classification surfaced to `/metrics` and `red.stats`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BottleneckHint {
    None,
    UnderutilizedHardware,
    CpuThrottled,
    CpuContended,
    MemoryPressure,
    IoBound,
}

impl BottleneckHint {
    /// Stable Prometheus / `red.stats` label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::UnderutilizedHardware => "underutilized_hardware",
            Self::CpuThrottled => "cpu_throttled",
            Self::CpuContended => "cpu_contended",
            Self::MemoryPressure => "memory_pressure",
            Self::IoBound => "io_bound",
        }
    }
}

/// Actionable posture outputs applied to memory pools, cache trimmers, and maintenance loops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HardwareGovernorPosture {
    pub mode: HardwareGreedMode,
    pub elastic_reserve_bp: u64,
    pub pause_elastic_borrowing: bool,
    pub shed_background_maintenance: bool,
    pub pressure_trim_requested: bool,
    pub target_io_concurrency: usize,
}

/// Read-only observability snapshot exported to `/metrics` and `red.stats`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HardwareGovernorSnapshot {
    pub mode: HardwareGreedMode,
    pub bottleneck_hint: BottleneckHint,
    pub psi_cpu_some_avg10: f64,
    pub psi_mem_some_avg10: f64,
    pub psi_mem_full_avg10: f64,
    pub psi_io_some_avg10: f64,
    pub psi_io_full_avg10: f64,
    pub host_load_1m: f64,
    pub host_runnable_tasks: u32,
    pub host_total_tasks: u32,
    pub cpu_utilization_ratio: f64,
    pub cpu_throttled_ratio: f64,
    pub memory_utilization_ratio: f64,
    pub elastic_reserve_bp: u64,
    pub elastic_borrowing_paused: bool,
    pub background_shed: bool,
    pub pressure_trim_requested: bool,
    pub target_io_concurrency: usize,
    pub samples_collected: u64,
    pub mode_transitions: u64,
}

#[derive(Debug)]
struct GovernorInner {
    last_sample_at: Option<Instant>,
    prev_cpu_tick: Option<CgroupCpuTick>,
    mode: HardwareGreedMode,
    calm_streak: u8,
    snapshot: HardwareGovernorSnapshot,
}

/// Periodic neighbor-aware runtime hardware governor attached to [`crate::RedDBRuntime`].
#[derive(Debug)]
pub struct HardwareGovernor {
    effective_vcpus: f64,
    physical_cpus: usize,
    base_io_concurrency: usize,
    memory_budget_bytes: u64,
    storage_tier: StorageTier,
    is_serverless: bool,
    mode_code: AtomicU8,
    shed_background: AtomicBool,
    pressure_trim: AtomicBool,
    inner: Mutex<GovernorInner>,
}

fn write_governor_params_for_mode(
    mode: HardwareGreedMode,
    memory_budget_bytes: u64,
    storage_tier: StorageTier,
    is_serverless: bool,
) -> (u64, u64) {
    let base_ceiling = reddb_file::compute_dirty_ceiling(memory_budget_bytes);
    if base_ceiling == 0 {
        return (0, 0);
    }
    let tier_kick = match storage_tier {
        StorageTier::SdOrNetwork => reddb_file::MIN_KICK_WINDOW_BYTES,
        StorageTier::Ssd => reddb_file::DEFAULT_KICK_WINDOW_BYTES,
        StorageTier::Nvme | StorageTier::Tmpfs => 8 * 1024 * 1024,
    };
    match mode {
        HardwareGreedMode::Greedy if !is_serverless => {
            let kick = match storage_tier {
                StorageTier::Nvme | StorageTier::Tmpfs => reddb_file::MAX_KICK_WINDOW_BYTES,
                StorageTier::Ssd => 8 * 1024 * 1024,
                StorageTier::SdOrNetwork => 2 * 1024 * 1024,
            };
            (base_ceiling, kick.min(base_ceiling))
        }
        HardwareGreedMode::Yielding => {
            let tight_ceiling =
                (base_ceiling / 2).max(reddb_file::MIN_KICK_WINDOW_BYTES.min(base_ceiling));
            (
                tight_ceiling,
                reddb_file::MIN_KICK_WINDOW_BYTES.min(tight_ceiling),
            )
        }
        _ => (base_ceiling, tier_kick.min(base_ceiling)),
    }
}

impl HardwareGovernor {
    /// Construct a governor initialized cleanly in [`HardwareGreedMode::Balanced`]
    /// until live host signals arrive.
    pub fn new(envelope: &HardwareEnvelope, plan: &AutoTuningPlan, profile: DeployProfile) -> Self {
        let is_serverless = matches!(profile, DeployProfile::Serverless);
        let initial_posture = posture_for_mode(
            HardwareGreedMode::Balanced,
            plan.io_execution_workers,
            envelope.effective_vcpus,
            is_serverless,
        );
        let (dirty_ceiling, kick_window) = write_governor_params_for_mode(
            HardwareGreedMode::Balanced,
            envelope.memory_budget_bytes,
            envelope.storage_tier,
            is_serverless,
        );
        reddb_file::global_write_governor().reconfigure(dirty_ceiling, kick_window);
        global_oom_rescue().configure_for_budget(envelope.memory_budget_bytes, profile);
        let snapshot = HardwareGovernorSnapshot {
            mode: initial_posture.mode,
            bottleneck_hint: BottleneckHint::None,
            psi_cpu_some_avg10: 0.0,
            psi_mem_some_avg10: 0.0,
            psi_mem_full_avg10: 0.0,
            psi_io_some_avg10: 0.0,
            psi_io_full_avg10: 0.0,
            host_load_1m: 0.0,
            host_runnable_tasks: 0,
            host_total_tasks: 0,
            cpu_utilization_ratio: 0.0,
            cpu_throttled_ratio: 0.0,
            memory_utilization_ratio: 0.0,
            elastic_reserve_bp: initial_posture.elastic_reserve_bp,
            elastic_borrowing_paused: initial_posture.pause_elastic_borrowing,
            background_shed: initial_posture.shed_background_maintenance,
            pressure_trim_requested: initial_posture.pressure_trim_requested,
            target_io_concurrency: initial_posture.target_io_concurrency,
            samples_collected: 0,
            mode_transitions: 0,
        };
        Self {
            effective_vcpus: envelope.effective_vcpus.max(0.5),
            physical_cpus: envelope.physical_cpus.max(1),
            base_io_concurrency: plan.io_execution_workers.max(1),
            memory_budget_bytes: envelope.memory_budget_bytes,
            storage_tier: envelope.storage_tier,
            is_serverless,
            mode_code: AtomicU8::new(HardwareGreedMode::Balanced.as_u8()),
            shed_background: AtomicBool::new(false),
            pressure_trim: AtomicBool::new(false),
            inner: Mutex::new(GovernorInner {
                last_sample_at: None,
                prev_cpu_tick: None,
                mode: HardwareGreedMode::Balanced,
                calm_streak: 0,
                snapshot,
            }),
        }
    }

    /// Snapshot of the process-wide bulk-write dirty-page governor.
    pub fn write_governor_snapshot(&self) -> reddb_file::WriteGovernorSnapshot {
        reddb_file::global_write_governor().snapshot()
    }

    /// Snapshot of the process-wide emergency OOM rescue reserve & condemnation counters.
    pub fn oom_rescue_snapshot(&self) -> OomRescueSnapshot {
        global_oom_rescue().snapshot()
    }

    /// Snapshot of process-wide PMD-safe page give-back telemetry.
    pub fn pagegive_stats_snapshot(&self) -> reddb_file::PageGiveStatsSnapshot {
        reddb_file::pagegive_stats_snapshot()
    }

    /// Lock-free current governor mode.
    #[inline]
    pub fn mode(&self) -> HardwareGreedMode {
        HardwareGreedMode::from_u8(self.mode_code.load(Ordering::Relaxed))
    }

    /// Lock-free check for whether non-critical background housekeeping should yield.
    #[inline]
    pub fn should_shed_background(&self) -> bool {
        self.shed_background.load(Ordering::Relaxed)
    }

    /// Lock-free check for whether neighbor/memory PSI requests proactive cache trimming.
    #[inline]
    pub fn pressure_trim_requested(&self) -> bool {
        self.pressure_trim.load(Ordering::Relaxed)
    }

    /// Read the latest governor telemetry snapshot for `/metrics` and `red.stats`.
    pub fn snapshot(&self) -> HardwareGovernorSnapshot {
        self.inner.lock().snapshot
    }

    /// Sample live Linux host/cgroup telemetry if [`GOVERNOR_SAMPLE_INTERVAL`] has
    /// elapsed since the previous tick. Returns `None` between intervals or on
    /// platforms without procfs/cgroup pressure files.
    pub fn tick_live(&self, memory_utilization_ratio: f64) -> Option<HardwareGovernorPosture> {
        let now = Instant::now();
        let elapsed_secs = {
            let mut inner = self.inner.lock();
            if let Some(last) = inner.last_sample_at {
                if now.duration_since(last) < GOVERNOR_SAMPLE_INTERVAL {
                    return None;
                }
                let dt = now.duration_since(last).as_secs_f64();
                inner.last_sample_at = Some(now);
                dt
            } else {
                inner.last_sample_at = Some(now);
                GOVERNOR_SAMPLE_INTERVAL.as_secs_f64()
            }
        };

        let sample = sample_live_host_pressure();
        if !sample.has_any_signal() {
            return None;
        }
        Some(self.evaluate_sample(sample, memory_utilization_ratio, elapsed_secs))
    }

    /// The same number of workers from here on, however busy the machine is.
    #[cfg(test)]
    pub(crate) fn stay_balanced_for_test(&self) {
        let mut inner = self.inner.lock();
        inner.last_sample_at = Some(Instant::now() + Duration::from_secs(3_600));
        inner.mode = HardwareGreedMode::Balanced;
        self.mode_code
            .store(HardwareGreedMode::Balanced.as_u8(), Ordering::Relaxed);
    }

    /// Busy from here on: no live sample is due while the test runs.
    #[cfg(test)]
    pub(crate) fn stay_busy_for_test(&self) {
        let busy = PsiMetric {
            some_avg10: 90.0,
            ..PsiMetric::default()
        };
        self.inner.lock().last_sample_at = Some(Instant::now() + Duration::from_secs(3_600));
        self.evaluate_sample(
            HostPressureSample {
                cpu_psi: Some(busy),
                ..HostPressureSample::default()
            },
            0.0,
            2.0,
        );
        assert!(self.should_shed_background());
    }

    /// Deterministic state-machine evaluation used by both live ticks and unit tests.
    pub fn evaluate_sample(
        &self,
        sample: HostPressureSample,
        memory_utilization_ratio: f64,
        elapsed_secs: f64,
    ) -> HardwareGovernorPosture {
        let mut inner = self.inner.lock();
        let mem_util = if memory_utilization_ratio.is_finite() {
            memory_utilization_ratio.clamp(0.0, 2.0)
        } else {
            0.0
        };

        // Compute live CPU utilization & CFS throttling ratio from consecutive cgroup ticks.
        let (cpu_util_ratio, cpu_throttled_ratio) = match (inner.prev_cpu_tick, sample.cgroup_cpu) {
            (Some(prev), Some(curr)) if elapsed_secs > 0.01 => {
                let d_usage_s = curr.usage_usec.saturating_sub(prev.usage_usec) as f64 / 1e6;
                let d_throt_s =
                    curr.throttled_usec.saturating_sub(prev.throttled_usec) as f64 / 1e6;
                let budget_cpu_s = elapsed_secs * self.effective_vcpus;
                let util = (d_usage_s / budget_cpu_s).clamp(0.0, 4.0);
                let throt = (d_throt_s / budget_cpu_s).clamp(0.0, 1.0);
                (util, throt)
            }
            _ => (
                inner.snapshot.cpu_utilization_ratio,
                inner.snapshot.cpu_throttled_ratio,
            ),
        };
        if sample.cgroup_cpu.is_some() {
            inner.prev_cpu_tick = sample.cgroup_cpu;
        }

        let cpu_psi_some = sample.cpu_psi.map_or(0.0, |p| p.some_avg10);
        let mem_psi_some = sample.memory_psi.map_or(0.0, |p| p.some_avg10);
        let mem_psi_full = sample.memory_psi.map_or(0.0, |p| p.full_avg10);
        let io_psi_some = sample.io_psi.map_or(0.0, |p| p.some_avg10);
        let io_psi_full = sample.io_psi.map_or(0.0, |p| p.full_avg10);
        let (load_1m, runnable, total_tasks) = sample.load_avg.map_or((0.0, 0, 0), |l| {
            (l.load_1m, l.runnable_tasks, l.total_tasks)
        });
        let runnable_ratio = runnable as f64 / self.physical_cpus as f64;

        let desired = classify_desired_mode(
            cpu_psi_some,
            mem_psi_some,
            mem_psi_full,
            io_psi_some,
            io_psi_full,
            cpu_throttled_ratio,
            runnable_ratio,
            mem_util,
        );

        let prev_mode = inner.mode;
        let next_mode = match (prev_mode, desired) {
            // Fast 1-tick downshift whenever pressure appears (zero OOM/thrash delay).
            (HardwareGreedMode::Greedy, HardwareGreedMode::Yielding)
            | (HardwareGreedMode::Balanced, HardwareGreedMode::Yielding) => {
                inner.calm_streak = 0;
                HardwareGreedMode::Yielding
            }
            (HardwareGreedMode::Greedy, HardwareGreedMode::Balanced) => {
                inner.calm_streak = 0;
                HardwareGreedMode::Balanced
            }
            // Hysteretic step-up: require UPGRADE_HYSTERESIS_SAMPLES consecutive calm ticks.
            (HardwareGreedMode::Yielding, HardwareGreedMode::Balanced)
            | (HardwareGreedMode::Yielding, HardwareGreedMode::Greedy) => {
                inner.calm_streak = inner.calm_streak.saturating_add(1);
                if inner.calm_streak >= UPGRADE_HYSTERESIS_SAMPLES {
                    inner.calm_streak = 0;
                    HardwareGreedMode::Balanced
                } else {
                    HardwareGreedMode::Yielding
                }
            }
            (HardwareGreedMode::Balanced, HardwareGreedMode::Greedy) => {
                inner.calm_streak = inner.calm_streak.saturating_add(1);
                if inner.calm_streak >= UPGRADE_HYSTERESIS_SAMPLES {
                    inner.calm_streak = 0;
                    HardwareGreedMode::Greedy
                } else {
                    HardwareGreedMode::Balanced
                }
            }
            // Steady state.
            (same, _) => {
                inner.calm_streak = 0;
                same
            }
        };

        let transitioned = next_mode != prev_mode;
        inner.mode = next_mode;

        let mut posture = posture_for_mode(
            next_mode,
            self.base_io_concurrency,
            self.effective_vcpus,
            self.is_serverless,
        );
        // Only ask `AllocatorPressure` to actively trim cold caches and pause
        // elastic memory borrowing if memory pressure (or Serverless) is
        // actually present. Pure CPU throttling / CFS bursts with abundant RAM
        // must keep disposable elastic accelerators active so repeated scans
        // cut CPU burn instead of evicting projections and re-decoding rows
        // serially (`M-14` `c5`).
        let memory_pressure_yielding = next_mode == HardwareGreedMode::Yielding
            && (mem_psi_some >= 5.0 || mem_psi_full >= 2.0 || mem_util >= 0.80);
        posture.pressure_trim_requested = memory_pressure_yielding;
        posture.pause_elastic_borrowing = self.is_serverless || memory_pressure_yielding;

        let hint = classify_bottleneck_hint(
            cpu_psi_some,
            mem_psi_some,
            io_psi_some,
            cpu_util_ratio,
            cpu_throttled_ratio,
            runnable_ratio,
            mem_util,
            sample.cgroup_cpu.is_some(),
        );

        let samples_collected = inner.snapshot.samples_collected.saturating_add(1);
        let mode_transitions = inner
            .snapshot
            .mode_transitions
            .saturating_add(u64::from(transitioned));

        inner.snapshot = HardwareGovernorSnapshot {
            mode: next_mode,
            bottleneck_hint: hint,
            psi_cpu_some_avg10: cpu_psi_some,
            psi_mem_some_avg10: mem_psi_some,
            psi_mem_full_avg10: mem_psi_full,
            psi_io_some_avg10: io_psi_some,
            psi_io_full_avg10: io_psi_full,
            host_load_1m: load_1m,
            host_runnable_tasks: runnable,
            host_total_tasks: total_tasks,
            cpu_utilization_ratio: cpu_util_ratio,
            cpu_throttled_ratio,
            memory_utilization_ratio: mem_util,
            elastic_reserve_bp: posture.elastic_reserve_bp,
            elastic_borrowing_paused: posture.pause_elastic_borrowing,
            background_shed: posture.shed_background_maintenance,
            pressure_trim_requested: posture.pressure_trim_requested,
            target_io_concurrency: posture.target_io_concurrency,
            samples_collected,
            mode_transitions,
        };

        self.mode_code.store(next_mode.as_u8(), Ordering::Relaxed);
        self.shed_background
            .store(posture.shed_background_maintenance, Ordering::Relaxed);
        self.pressure_trim
            .store(posture.pressure_trim_requested, Ordering::Relaxed);

        // Keep the bulk-write dirty-page governor aligned with live posture.
        if transitioned {
            let (dirty_ceiling, kick_window) = write_governor_params_for_mode(
                next_mode,
                self.memory_budget_bytes,
                self.storage_tier,
                self.is_serverless,
            );
            reddb_file::global_write_governor().reconfigure(dirty_ceiling, kick_window);
        }

        // Release emergency OOM rescue reserve under imminent OOM pressure,
        // and opportunistically re-arm once host memory pressure clears.
        if mem_psi_full >= 5.0 || mem_util >= 0.95 {
            let _ = global_oom_rescue().release_reserve();
        } else if next_mode != HardwareGreedMode::Yielding
            && mem_util < 0.75
            && mem_psi_some < 2.0
            && mem_psi_full < 0.5
        {
            let _ = global_oom_rescue().rearm_reserve();
        }

        if transitioned {
            tracing::info!(
                from = prev_mode.as_str(),
                to = next_mode.as_str(),
                bottleneck = hint.as_str(),
                cpu_psi_some,
                mem_psi_some,
                io_psi_some,
                cpu_throttled_ratio,
                runnable_tasks = runnable,
                "hardware governor mode transition"
            );
        }

        posture
    }
}

#[allow(clippy::too_many_arguments)]
fn classify_desired_mode(
    cpu_psi_some: f64,
    mem_psi_some: f64,
    mem_psi_full: f64,
    io_psi_some: f64,
    io_psi_full: f64,
    cpu_throttled_ratio: f64,
    runnable_ratio: f64,
    mem_util: f64,
) -> HardwareGreedMode {
    if cpu_psi_some >= 20.0
        || mem_psi_some >= 10.0
        || mem_psi_full >= 5.0
        || io_psi_some >= 25.0
        || io_psi_full >= 10.0
        || cpu_throttled_ratio >= 0.10
        || runnable_ratio >= 2.0
        || mem_util >= 0.85
    {
        return HardwareGreedMode::Yielding;
    }

    if cpu_psi_some < 5.0
        && mem_psi_some < 2.0
        && mem_psi_full < 1.0
        && io_psi_some < 10.0
        && cpu_throttled_ratio < 0.02
        && runnable_ratio <= 1.25
        && mem_util < 0.75
    {
        return HardwareGreedMode::Greedy;
    }

    HardwareGreedMode::Balanced
}

#[allow(clippy::too_many_arguments)]
fn classify_bottleneck_hint(
    cpu_psi_some: f64,
    mem_psi_some: f64,
    io_psi_some: f64,
    cpu_util_ratio: f64,
    cpu_throttled_ratio: f64,
    runnable_ratio: f64,
    mem_util: f64,
    has_cpu_util: bool,
) -> BottleneckHint {
    if mem_psi_some >= 10.0 || mem_util >= 0.85 {
        return BottleneckHint::MemoryPressure;
    }
    if cpu_throttled_ratio >= 0.10 {
        return BottleneckHint::CpuThrottled;
    }
    if io_psi_some >= 25.0 {
        return BottleneckHint::IoBound;
    }
    if cpu_psi_some >= 20.0 || runnable_ratio >= 2.0 {
        return BottleneckHint::CpuContended;
    }
    if has_cpu_util
        && cpu_util_ratio < 0.35
        && mem_util < 0.25
        && cpu_psi_some < 5.0
        && io_psi_some < 10.0
        && cpu_throttled_ratio < 0.02
    {
        return BottleneckHint::UnderutilizedHardware;
    }
    BottleneckHint::None
}

fn posture_for_mode(
    mode: HardwareGreedMode,
    base_io_concurrency: usize,
    effective_vcpus: f64,
    is_serverless: bool,
) -> HardwareGovernorPosture {
    let min_safe_concurrency = ((effective_vcpus * 2.0).ceil() as usize)
        .max(4)
        .min(base_io_concurrency);
    match mode {
        HardwareGreedMode::Greedy => HardwareGovernorPosture {
            mode,
            elastic_reserve_bp: GREEDY_RESERVE_BP,
            pause_elastic_borrowing: is_serverless,
            shed_background_maintenance: false,
            pressure_trim_requested: false,
            target_io_concurrency: base_io_concurrency,
        },
        HardwareGreedMode::Balanced => HardwareGovernorPosture {
            mode,
            elastic_reserve_bp: BALANCED_RESERVE_BP,
            pause_elastic_borrowing: is_serverless,
            shed_background_maintenance: false,
            pressure_trim_requested: false,
            target_io_concurrency: base_io_concurrency,
        },
        HardwareGreedMode::Yielding => HardwareGovernorPosture {
            mode,
            elastic_reserve_bp: YIELDING_RESERVE_BP,
            pause_elastic_borrowing: true,
            shed_background_maintenance: true,
            pressure_trim_requested: false,
            target_io_concurrency: (base_io_concurrency / 2).max(min_safe_concurrency),
        },
    }
}

/// Parse a Linux PSI file (`/proc/pressure/{cpu,memory,io}` or cgroup `*.pressure`).
///
/// Format:
/// ```text
/// some avg10=1.25 avg60=0.80 avg300=0.45 total=123456
/// full avg10=0.10 avg60=0.05 avg300=0.01 total=7890
/// ```
pub fn parse_psi_file(content: &str) -> Option<PsiMetric> {
    let mut metric = PsiMetric::default();
    let mut found = false;
    for line in content.lines() {
        let mut parts = line.split_whitespace();
        let Some(kind) = parts.next() else {
            continue;
        };
        if kind != "some" && kind != "full" {
            continue;
        }
        let mut avg10 = None;
        let mut avg60 = None;
        let mut avg300 = None;
        let mut total = None;
        for token in parts {
            let Some((k, v)) = token.split_once('=') else {
                continue;
            };
            match k {
                "avg10" => avg10 = v.parse::<f64>().ok().filter(|n| n.is_finite()),
                "avg60" => avg60 = v.parse::<f64>().ok().filter(|n| n.is_finite()),
                "avg300" => avg300 = v.parse::<f64>().ok().filter(|n| n.is_finite()),
                "total" => total = v.parse::<u64>().ok(),
                _ => {}
            }
        }
        if avg10.is_none() && total.is_none() {
            continue;
        }
        found = true;
        if kind == "some" {
            metric.some_avg10 = avg10.unwrap_or(0.0).max(0.0);
            metric.some_avg60 = avg60.unwrap_or(0.0).max(0.0);
            metric.some_avg300 = avg300.unwrap_or(0.0).max(0.0);
            metric.some_total_us = total.unwrap_or(0);
        } else {
            metric.full_avg10 = avg10.unwrap_or(0.0).max(0.0);
            metric.full_avg60 = avg60.unwrap_or(0.0).max(0.0);
            metric.full_avg300 = avg300.unwrap_or(0.0).max(0.0);
            metric.full_total_us = total.unwrap_or(0);
        }
    }
    found.then_some(metric)
}

/// Parse Linux `/proc/loadavg` (e.g. `0.42 0.38 0.31 2/412 19843`).
pub fn parse_proc_loadavg(content: &str) -> Option<LoadAvgSample> {
    let mut parts = content.split_whitespace();
    let load_1m = parts
        .next()?
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite())?;
    let load_5m = parts
        .next()?
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite())?;
    let load_15m = parts
        .next()?
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite())?;
    let tasks = parts.next()?;
    let (runnable_str, total_str) = tasks.split_once('/')?;
    let runnable_tasks = runnable_str.parse::<u32>().ok()?;
    let total_tasks = total_str.parse::<u32>().ok()?;
    Some(LoadAvgSample {
        load_1m: load_1m.max(0.0),
        load_5m: load_5m.max(0.0),
        load_15m: load_15m.max(0.0),
        runnable_tasks,
        total_tasks,
    })
}

/// Parse Linux cgroup v2 `cpu.stat` (`usage_usec`, `throttled_usec`, `nr_throttled`).
pub fn parse_cgroup_cpu_stat_tick(content: &str) -> Option<CgroupCpuTick> {
    let mut tick = CgroupCpuTick::default();
    let mut found = false;
    for line in content.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else {
            continue;
        };
        let Some(val) = parts.next().and_then(|v| v.parse::<u64>().ok()) else {
            continue;
        };
        match key {
            "usage_usec" => {
                tick.usage_usec = val;
                found = true;
            }
            "throttled_usec" => {
                tick.throttled_usec = val;
                found = true;
            }
            "nr_throttled" => {
                tick.nr_throttled = val;
                found = true;
            }
            _ => {}
        }
    }
    found.then_some(tick)
}

#[cfg(target_os = "linux")]
fn sample_live_host_pressure() -> HostPressureSample {
    let cgroup_dir = resolve_cgroup_v2_dir();
    let read_psi = |name: &str| -> Option<PsiMetric> {
        // Prefer cgroup-scoped PSI when available, falling back to host-wide /proc/pressure/*.
        // Combine max of cgroup and host PSI so co-tenant host pressure is visible even inside
        // a container that isn't itself hitting its own local limit.
        let cg = cgroup_dir
            .as_deref()
            .and_then(|dir| std::fs::read_to_string(dir.join(format!("{name}.pressure"))).ok())
            .and_then(|raw| parse_psi_file(&raw));
        let host = std::fs::read_to_string(format!("/proc/pressure/{name}"))
            .ok()
            .and_then(|raw| parse_psi_file(&raw));
        match (cg, host) {
            (Some(a), Some(b)) => Some(PsiMetric {
                some_avg10: a.some_avg10.max(b.some_avg10),
                some_avg60: a.some_avg60.max(b.some_avg60),
                some_avg300: a.some_avg300.max(b.some_avg300),
                some_total_us: a.some_total_us.max(b.some_total_us),
                full_avg10: a.full_avg10.max(b.full_avg10),
                full_avg60: a.full_avg60.max(b.full_avg60),
                full_avg300: a.full_avg300.max(b.full_avg300),
                full_total_us: a.full_total_us.max(b.full_total_us),
            }),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    };

    let load_avg = std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|raw| parse_proc_loadavg(&raw));

    let cgroup_cpu = cgroup_dir
        .as_deref()
        .and_then(|dir| std::fs::read_to_string(dir.join("cpu.stat")).ok())
        .or_else(|| std::fs::read_to_string("/sys/fs/cgroup/cpu.stat").ok())
        .and_then(|raw| parse_cgroup_cpu_stat_tick(&raw));

    HostPressureSample {
        cpu_psi: read_psi("cpu"),
        memory_psi: read_psi("memory"),
        io_psi: read_psi("io"),
        load_avg,
        cgroup_cpu,
    }
}

#[cfg(target_os = "linux")]
fn resolve_cgroup_v2_dir() -> Option<std::path::PathBuf> {
    let root = std::path::Path::new("/sys/fs/cgroup");
    if let Ok(membership) = std::fs::read_to_string("/proc/self/cgroup") {
        if let Some(rel) = membership
            .lines()
            .find_map(|line| line.strip_prefix("0::"))
            .and_then(|s| s.strip_prefix('/'))
        {
            if !rel.is_empty()
                && !std::path::Path::new(rel)
                    .components()
                    .any(|c| !matches!(c, std::path::Component::Normal(_)))
            {
                let candidate = root.join(rel);
                if candidate.is_dir() {
                    return Some(candidate);
                }
            }
        }
    }
    root.is_dir().then(|| root.to_path_buf())
}

#[cfg(not(target_os = "linux"))]
fn sample_live_host_pressure() -> HostPressureSample {
    HostPressureSample::default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory_budget::{MemoryBudget, MemoryBudgetSource};
    use crate::utils::cgroup_cpu::CpuQuotaSource;
    use crate::utils::hardware_envelope::StorageHardwareProbe;

    const GIB: u64 = 1 << 30;
    const MIB: u64 = 1 << 20;

    fn test_governor(vcpus: f64, phys: usize, profile: DeployProfile) -> HardwareGovernor {
        let budget = MemoryBudget {
            resolved_bytes: if matches!(profile, DeployProfile::Serverless) {
                256 * MIB
            } else {
                3 * GIB
            },
            source: MemoryBudgetSource::CgroupV2,
        };
        let env = HardwareEnvelope::from_parts(
            vcpus,
            CpuQuotaSource::CgroupV2,
            phys,
            budget,
            StorageHardwareProbe::in_memory(),
        );
        let plan = env.derive_tuning_plan(profile);
        HardwareGovernor::new(&env, &plan, profile)
    }

    fn calm_sample(usage_usec: u64, throttled_usec: u64) -> HostPressureSample {
        HostPressureSample {
            cpu_psi: Some(PsiMetric {
                some_avg10: 0.4,
                ..Default::default()
            }),
            memory_psi: Some(PsiMetric {
                some_avg10: 0.0,
                full_avg10: 0.0,
                ..Default::default()
            }),
            io_psi: Some(PsiMetric {
                some_avg10: 1.2,
                full_avg10: 0.0,
                ..Default::default()
            }),
            load_avg: Some(LoadAvgSample {
                load_1m: 0.85,
                load_5m: 0.72,
                load_15m: 0.60,
                runnable_tasks: 2,
                total_tasks: 210,
            }),
            cgroup_cpu: Some(CgroupCpuTick {
                usage_usec,
                throttled_usec,
                nr_throttled: 0,
            }),
        }
    }

    #[test]
    fn parses_linux_psi_loadavg_and_cgroup_cpu_stat() {
        let psi_cpu = parse_psi_file("some avg10=12.34 avg60=5.67 avg300=1.23 total=987654\n")
            .expect("cpu psi");
        assert!((psi_cpu.some_avg10 - 12.34).abs() < 1e-6);
        assert_eq!(psi_cpu.some_total_us, 987_654);
        assert_eq!(psi_cpu.full_avg10, 0.0);

        let psi_mem = parse_psi_file(
            "some avg10=8.50 avg60=3.10 avg300=1.00 total=50000\n\
             full avg10=2.25 avg60=0.90 avg300=0.20 total=12000\n",
        )
        .expect("mem psi");
        assert!((psi_mem.some_avg10 - 8.50).abs() < 1e-6);
        assert!((psi_mem.full_avg10 - 2.25).abs() < 1e-6);
        assert_eq!(psi_mem.full_total_us, 12_000);

        let load = parse_proc_loadavg("1.42 0.98 0.77 5/412 19843\n").expect("loadavg");
        assert!((load.load_1m - 1.42).abs() < 1e-6);
        assert_eq!(load.runnable_tasks, 5);
        assert_eq!(load.total_tasks, 412);

        let tick = parse_cgroup_cpu_stat_tick(
            "usage_usec 4500000\nuser_usec 3800000\nsystem_usec 700000\n\
             nr_periods 100\nnr_throttled 4\nthrottled_usec 250000\n",
        )
        .expect("cpu.stat");
        assert_eq!(tick.usage_usec, 4_500_000);
        assert_eq!(tick.throttled_usec, 250_000);
        assert_eq!(tick.nr_throttled, 4);
    }

    #[test]
    fn solo_uncontended_host_promotes_to_greedy_after_hysteresis_and_flags_underutilization() {
        let gov = test_governor(3.0, 4, DeployProfile::Embedded);
        assert_eq!(gov.mode(), HardwareGreedMode::Balanced);

        // 3 calm ticks at ~15% CPU utilization & 10% RAM utilization -> Greedy + UnderutilizedHardware.
        let p1 = gov.evaluate_sample(calm_sample(1_000_000, 0), 0.10, 2.0);
        assert_eq!(p1.mode, HardwareGreedMode::Balanced);
        let p2 = gov.evaluate_sample(calm_sample(1_900_000, 0), 0.10, 2.0);
        assert_eq!(p2.mode, HardwareGreedMode::Balanced);
        let p3 = gov.evaluate_sample(calm_sample(2_800_000, 0), 0.10, 2.0);
        assert_eq!(p3.mode, HardwareGreedMode::Greedy);
        assert_eq!(p3.elastic_reserve_bp, GREEDY_RESERVE_BP);
        assert!(!p3.pause_elastic_borrowing);
        assert!(!p3.shed_background_maintenance);

        let snap = gov.snapshot();
        assert_eq!(snap.mode, HardwareGreedMode::Greedy);
        assert_eq!(snap.bottleneck_hint, BottleneckHint::UnderutilizedHardware);
        assert_eq!(snap.samples_collected, 3);
        assert_eq!(snap.mode_transitions, 1);
    }

    #[test]
    fn noisy_neighbor_cpu_or_memory_psi_downshifts_immediately_and_recovers_smoothly() {
        let gov = test_governor(3.0, 4, DeployProfile::PrimaryReplica);
        // Reach Greedy first.
        for i in 1..=3 {
            gov.evaluate_sample(calm_sample(i * 4_000_000, 0), 0.40, 2.0);
        }
        assert_eq!(gov.mode(), HardwareGreedMode::Greedy);

        // Sudden neighbor memory + CPU stall -> immediate 1-sample downshift to Yielding.
        let contended = HostPressureSample {
            cpu_psi: Some(PsiMetric {
                some_avg10: 28.0,
                ..Default::default()
            }),
            memory_psi: Some(PsiMetric {
                some_avg10: 14.0,
                full_avg10: 3.0,
                ..Default::default()
            }),
            io_psi: Some(PsiMetric::default()),
            load_avg: Some(LoadAvgSample {
                load_1m: 7.5,
                load_5m: 4.0,
                load_15m: 2.0,
                runnable_tasks: 10,
                total_tasks: 300,
            }),
            cgroup_cpu: Some(CgroupCpuTick {
                usage_usec: 16_000_000,
                throttled_usec: 0,
                nr_throttled: 0,
            }),
        };
        let p = gov.evaluate_sample(contended, 0.65, 2.0);
        assert_eq!(p.mode, HardwareGreedMode::Yielding);
        assert_eq!(p.elastic_reserve_bp, YIELDING_RESERVE_BP);
        assert!(p.pause_elastic_borrowing);
        assert!(p.shed_background_maintenance);
        assert!(p.pressure_trim_requested);
        assert!(gov.should_shed_background());
        assert!(gov.pressure_trim_requested());
        assert_eq!(
            gov.snapshot().bottleneck_hint,
            BottleneckHint::MemoryPressure
        );

        // Recovery requires 3 calm ticks to step Yielding -> Balanced, and 3 more -> Greedy.
        for _ in 0..2 {
            let r = gov.evaluate_sample(calm_sample(18_000_000, 0), 0.40, 2.0);
            assert_eq!(r.mode, HardwareGreedMode::Yielding);
        }
        let r3 = gov.evaluate_sample(calm_sample(20_000_000, 0), 0.40, 2.0);
        assert_eq!(r3.mode, HardwareGreedMode::Balanced);
        assert!(!gov.should_shed_background());
        for _ in 0..2 {
            assert_eq!(
                gov.evaluate_sample(calm_sample(22_000_000, 0), 0.40, 2.0)
                    .mode,
                HardwareGreedMode::Balanced
            );
        }
        assert_eq!(
            gov.evaluate_sample(calm_sample(24_000_000, 0), 0.40, 2.0)
                .mode,
            HardwareGreedMode::Greedy
        );
    }

    #[test]
    fn cfs_throttling_triggers_yielding_with_cpu_throttled_hint() {
        let gov = test_governor(2.0, 8, DeployProfile::Cluster);
        gov.evaluate_sample(calm_sample(1_000_000, 0), 0.30, 2.0);
        // 2s * 2 vCPU = 4s CPU budget; 800ms throttled = 20% throttled ratio (>= 10%).
        let throttled = calm_sample(4_500_000, 800_000);
        let p = gov.evaluate_sample(throttled, 0.30, 2.0);
        assert_eq!(p.mode, HardwareGreedMode::Yielding);
        assert_eq!(gov.snapshot().bottleneck_hint, BottleneckHint::CpuThrottled);
        assert!(
            !p.pressure_trim_requested,
            "CPU throttling alone should not evict caches"
        );
        assert!(
            !p.pause_elastic_borrowing,
            "CPU throttling alone with abundant RAM must not pause elastic accelerators"
        );
    }

    #[test]
    fn serverless_keeps_elastic_borrowing_paused_even_in_greedy_mode() {
        let gov = test_governor(2.0, 4, DeployProfile::Serverless);
        for i in 1..=3 {
            let p = gov.evaluate_sample(calm_sample(i * 1_000_000, 0), 0.20, 2.0);
            assert!(
                p.pause_elastic_borrowing,
                "Serverless must never enable elastic borrowing"
            );
        }
        assert_eq!(gov.mode(), HardwareGreedMode::Greedy);
    }

    #[test]
    fn write_governor_params_adapt_across_postures_and_storage_tiers() {
        const MIB: u64 = 1024 * 1024;
        let budget = 2 * 1024 * MIB; // 2 GiB -> base dirty ceiling 64 MiB

        let (bal_c, bal_k) = write_governor_params_for_mode(
            HardwareGreedMode::Balanced,
            budget,
            StorageTier::Nvme,
            false,
        );
        let (grd_c, grd_k) = write_governor_params_for_mode(
            HardwareGreedMode::Greedy,
            budget,
            StorageTier::Nvme,
            false,
        );
        let (yld_c, yld_k) = write_governor_params_for_mode(
            HardwareGreedMode::Yielding,
            budget,
            StorageTier::Nvme,
            false,
        );

        assert_eq!(bal_c, 64 * MIB);
        assert_eq!(grd_c, 64 * MIB);
        assert_eq!(grd_k, 16 * MIB);
        assert!(grd_k > bal_k);
        assert_eq!(yld_c, 32 * MIB);
        assert_eq!(yld_k, MIB);

        // MicroSD / network storage stays at 1 MiB kick window in Balanced mode.
        let (sd_c, sd_k) = write_governor_params_for_mode(
            HardwareGreedMode::Balanced,
            512 * MIB,
            StorageTier::SdOrNetwork,
            false,
        );
        assert_eq!(sd_c, 32 * MIB);
        assert_eq!(sd_k, MIB);
    }
}
