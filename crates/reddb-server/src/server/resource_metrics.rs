//! Live hardware resource-saturation, `HardwareEnvelope` / `AutoTuningPlan`,
//! and replication projection-efficiency telemetry rendered on `GET /metrics`.
//!
//! Single-source cgroup CPU quota & hardware envelope detection is delegated to
//! [`RedDBRuntime::hardware_envelope`] / [`crate::utils::cgroup_cpu`]. Zero
//! unsafe code; best-effort Linux cgroup v2/v1 and `/proc/self` sampling.

use std::fmt::Write as _;

use crate::runtime::RedDBRuntime;

/// Parsed live cgroup CPU usage & throttle counters (seconds).
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub(crate) struct CgroupCpuUsageSample {
    pub usage_seconds: Option<f64>,
    pub throttled_seconds: Option<f64>,
}

/// Parsed Linux `/proc/self/io` counters.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProcessIoSample {
    pub read_bytes: u64,
    pub write_bytes: u64,
    pub write_syscalls: u64,
}

/// Parse cgroup v2 `cpu.stat` (`usage_usec`, `throttled_usec`).
pub(crate) fn parse_cgroup_v2_cpu_stat(content: &str) -> CgroupCpuUsageSample {
    let mut usage_seconds = None;
    let mut throttled_seconds = None;
    for line in content.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else {
            continue;
        };
        let Some(val) = parts.next().and_then(|v| v.parse::<u64>().ok()) else {
            continue;
        };
        match key {
            "usage_usec" => usage_seconds = Some(val as f64 / 1_000_000.0),
            "throttled_usec" => throttled_seconds = Some(val as f64 / 1_000_000.0),
            _ => {}
        }
    }
    CgroupCpuUsageSample {
        usage_seconds,
        throttled_seconds,
    }
}

/// Parse Linux `/proc/self/io` (`read_bytes`, `write_bytes`, `syscw`).
pub(crate) fn parse_proc_self_io(content: &str) -> Option<ProcessIoSample> {
    let mut sample = ProcessIoSample::default();
    let mut found = false;
    for line in content.lines() {
        let Some((key, raw_val)) = line.split_once(':') else {
            continue;
        };
        let Ok(val) = raw_val.trim().parse::<u64>() else {
            continue;
        };
        match key.trim() {
            "read_bytes" => {
                sample.read_bytes = val;
                found = true;
            }
            "write_bytes" => {
                sample.write_bytes = val;
                found = true;
            }
            "syscw" => {
                sample.write_syscalls = val;
                found = true;
            }
            _ => {}
        }
    }
    found.then_some(sample)
}

/// Parse `VmRSS:` (in KiB) from `/proc/self/status` into bytes.
pub(crate) fn parse_proc_self_vm_rss_bytes(content: &str) -> Option<u64> {
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kib = rest.split_whitespace().next()?.parse::<u64>().ok()?;
            return Some(kib.saturating_mul(1024));
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn sample_cgroup_cpu_usage() -> CgroupCpuUsageSample {
    std::fs::read_to_string("/sys/fs/cgroup/cpu.stat")
        .ok()
        .map(|s| parse_cgroup_v2_cpu_stat(&s))
        .unwrap_or_default()
}

#[cfg(not(target_os = "linux"))]
fn sample_cgroup_cpu_usage() -> CgroupCpuUsageSample {
    CgroupCpuUsageSample::default()
}

#[cfg(target_os = "linux")]
fn sample_cgroup_memory() -> (Option<u64>, Option<u64>) {
    let current = std::fs::read_to_string("/sys/fs/cgroup/memory.current")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .or_else(|| {
            std::fs::read_to_string("/sys/fs/cgroup/memory/memory.usage_in_bytes")
                .ok()
                .and_then(|s| s.trim().parse::<u64>().ok())
        });
    let max = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
        .ok()
        .and_then(|s| {
            let trimmed = s.trim();
            if trimmed == "max" {
                None
            } else {
                trimmed.parse::<u64>().ok()
            }
        })
        .or_else(|| {
            std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
                .ok()
                .and_then(|s| s.trim().parse::<u64>().ok())
                .filter(|&v| v < (1u64 << 60))
        });
    (current, max)
}

#[cfg(not(target_os = "linux"))]
fn sample_cgroup_memory() -> (Option<u64>, Option<u64>) {
    (None, None)
}

#[cfg(target_os = "linux")]
fn sample_process_rss_bytes() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| parse_proc_self_vm_rss_bytes(&s))
}

#[cfg(not(target_os = "linux"))]
fn sample_process_rss_bytes() -> Option<u64> {
    None
}

#[cfg(target_os = "linux")]
fn sample_process_io() -> Option<ProcessIoSample> {
    std::fs::read_to_string("/proc/self/io")
        .ok()
        .and_then(|s| parse_proc_self_io(&s))
}

#[cfg(not(target_os = "linux"))]
fn sample_process_io() -> Option<ProcessIoSample> {
    None
}

/// Render live hardware-saturation, `HardwareEnvelope` / `AutoTuningPlan`,
/// memory-pool, and primary projection metrics in Prometheus / OpenMetrics
/// text format.
pub(crate) fn render_resource_metrics(body: &mut String, runtime: &RedDBRuntime) {
    runtime.refresh_memory_accounting();
    let accounting = runtime.memory_accounting();
    let budget_bytes = accounting.budget().resolved_bytes;
    let total_used = accounting.total_used_bytes();
    let enforcement = accounting.enforcement_snapshot();
    let utilization = if budget_bytes > 0 {
        total_used as f64 / budget_bytes as f64
    } else {
        0.0
    };

    let _ = writeln!(
        body,
        "# HELP reddb_resource_memory_budget_bytes Resolved process memory budget ceiling in bytes."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_memory_budget_bytes gauge");
    let _ = writeln!(body, "reddb_resource_memory_budget_bytes {budget_bytes}");

    let _ = writeln!(
        body,
        "# HELP reddb_resource_memory_used_bytes Total accounted memory currently in use across all pools."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_memory_used_bytes gauge");
    let _ = writeln!(body, "reddb_resource_memory_used_bytes {total_used}");

    let _ = writeln!(
        body,
        "# HELP reddb_resource_memory_high_water_bytes Peak accounted memory observed across all pools."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_memory_high_water_bytes gauge");
    let _ = writeln!(
        body,
        "reddb_resource_memory_high_water_bytes {}",
        enforcement.high_water_bytes
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_memory_utilization_ratio Ratio of accounted memory used to resolved budget (0..1+)."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_memory_utilization_ratio gauge");
    let _ = writeln!(
        body,
        "reddb_resource_memory_utilization_ratio {:.6}",
        utilization
    );

    let pools = accounting.snapshot();
    let _ = writeln!(
        body,
        "# HELP reddb_resource_memory_pool_used_bytes Live memory usage per named pool."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_memory_pool_used_bytes gauge");
    for usage in &pools {
        let _ = writeln!(
            body,
            "reddb_resource_memory_pool_used_bytes{{pool=\"{}\"}} {}",
            usage.pool.as_str(),
            usage.used_bytes
        );
    }

    let _ = writeln!(
        body,
        "# HELP reddb_resource_memory_pool_share_bytes Configured budget share per named pool."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_memory_pool_share_bytes gauge");
    for usage in &pools {
        let _ = writeln!(
            body,
            "reddb_resource_memory_pool_share_bytes{{pool=\"{}\"}} {}",
            usage.pool.as_str(),
            usage.share_bytes
        );
    }

    let _ = writeln!(
        body,
        "# HELP reddb_resource_memory_pool_utilization_ratio Utilization ratio (used/share) per named pool."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_resource_memory_pool_utilization_ratio gauge"
    );
    for usage in &pools {
        let ratio = if usage.share_bytes > 0 {
            usage.used_bytes as f64 / usage.share_bytes as f64
        } else {
            0.0
        };
        let _ = writeln!(
            body,
            "reddb_resource_memory_pool_utilization_ratio{{pool=\"{}\"}} {:.6}",
            usage.pool.as_str(),
            ratio
        );
    }

    let _ = writeln!(
        body,
        "# HELP reddb_resource_memory_admissions_denied_total Admissions denied due to memory budget exhaustion."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_resource_memory_admissions_denied_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_resource_memory_admissions_denied_total {}",
        enforcement.admissions_denied
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_memory_pressure_reclamations_total Pressure-driven cache reclamations triggered."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_resource_memory_pressure_reclamations_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_resource_memory_pressure_reclamations_total {}",
        enforcement.pressure_reclamations_triggered
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_memory_pressure_reclaimed_bytes_total Total bytes reclaimed under memory pressure."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_resource_memory_pressure_reclaimed_bytes_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_resource_memory_pressure_reclaimed_bytes_total {}",
        enforcement.pressure_bytes_reclaimed
    );

    // Boot-probed HardwareEnvelope and derived AutoTuningPlan (single source of truth).
    let envelope = runtime.hardware_envelope();
    let plan = runtime.auto_tuning_plan();

    let _ = writeln!(
        body,
        "# HELP reddb_resource_effective_vcpus Effective vCPU ceiling derived from cgroup quota or host logical CPUs."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_effective_vcpus gauge");
    let _ = writeln!(
        body,
        "reddb_resource_effective_vcpus {:.3}",
        envelope.effective_vcpus
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_physical_cpus Host logical CPU count reported by the OS."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_physical_cpus gauge");
    let _ = writeln!(
        body,
        "reddb_resource_physical_cpus {}",
        envelope.physical_cpus
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_hardware_envelope_info Boot-probed storage tier, filesystem family, and CPU quota source."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_hardware_envelope_info gauge");
    let _ = writeln!(
        body,
        "reddb_resource_hardware_envelope_info{{storage_tier=\"{}\",fs_kind=\"{}\",cpu_quota_source=\"{}\"}} 1",
        envelope.storage_tier.as_str(),
        envelope.fs_kind.as_str(),
        envelope.cpu_quota_source_str()
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_storage_baseline_fsync_microseconds Boot-probed preallocated 4 KiB sync_data() latency in microseconds."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_resource_storage_baseline_fsync_microseconds gauge"
    );
    let _ = writeln!(
        body,
        "reddb_resource_storage_baseline_fsync_microseconds {}",
        envelope.baseline_fsync_us
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_storage_hw_queues Detected backing block-device multi-queue count."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_storage_hw_queues gauge");
    let _ = writeln!(
        body,
        "reddb_resource_storage_hw_queues {}",
        envelope.hw_queues
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_storage_available_bytes Available free disk space on the data volume in bytes."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_storage_available_bytes gauge");
    let _ = writeln!(
        body,
        "reddb_resource_storage_available_bytes {}",
        envelope.available_disk_bytes
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_autotune_wal_lanes Hardware-derived parallel striped WAL lane count."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_autotune_wal_lanes gauge");
    let _ = writeln!(body, "reddb_resource_autotune_wal_lanes {}", plan.wal_lanes);

    let _ = writeln!(
        body,
        "# HELP reddb_resource_autotune_tokio_workers Hardware-derived Tokio runtime worker count."
    );
    let _ = writeln!(body, "# TYPE reddb_resource_autotune_tokio_workers gauge");
    let _ = writeln!(
        body,
        "reddb_resource_autotune_tokio_workers {}",
        plan.tokio_workers
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_autotune_io_execution_workers Hardware-derived synchronous execution worker permits."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_resource_autotune_io_execution_workers gauge"
    );
    let _ = writeln!(
        body,
        "reddb_resource_autotune_io_execution_workers {}",
        plan.io_execution_workers
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_autotune_replication_wal_buffer_bytes Hardware-derived in-memory replication WAL catch-up buffer ceiling."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_resource_autotune_replication_wal_buffer_bytes gauge"
    );
    let _ = writeln!(
        body,
        "reddb_resource_autotune_replication_wal_buffer_bytes {}",
        plan.replication_wal_buffer_bytes
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_autotune_cluster_shipper_concurrency Hardware-derived parallel shard replication shipper concurrency."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_resource_autotune_cluster_shipper_concurrency gauge"
    );
    let _ = writeln!(
        body,
        "reddb_resource_autotune_cluster_shipper_concurrency {}",
        plan.cluster_shipper_concurrency
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_autotune_page_cache_budget_bytes Hardware-derived Big-RAM page-cache budget target in bytes."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_resource_autotune_page_cache_budget_bytes gauge"
    );
    let _ = writeln!(
        body,
        "reddb_resource_autotune_page_cache_budget_bytes {}",
        plan.page_cache_budget_bytes
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_autotune_readahead_distance_pages Hardware-derived PG 19 cold-scan readahead ceiling in pages."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_resource_autotune_readahead_distance_pages gauge"
    );
    let _ = writeln!(
        body,
        "reddb_resource_autotune_readahead_distance_pages {}",
        plan.readahead_distance
    );

    let _ = writeln!(
        body,
        "# HELP reddb_resource_autotune_combine_distance_pages Hardware-derived cold-scan contiguous combine distance in pages."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_resource_autotune_combine_distance_pages gauge"
    );
    let _ = writeln!(
        body,
        "reddb_resource_autotune_combine_distance_pages {}",
        plan.combine_distance
    );

    if let Some(pager) = runtime.db().store().pager() {
        let _ = writeln!(
            body,
            "# HELP reddb_page_cache_capacity_pages Live constructed PageCache slot capacity in pages."
        );
        let _ = writeln!(body, "# TYPE reddb_page_cache_capacity_pages gauge");
        let _ = writeln!(
            body,
            "reddb_page_cache_capacity_pages {}",
            pager.cache_capacity()
        );

        let rs = pager.read_stream_snapshot();
        let backend_label = rs.backend.map(|b| b.as_str()).unwrap_or("none");
        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_backend_info Active OS I/O backend powering cold-scan read streams."
        );
        let _ = writeln!(body, "# TYPE reddb_read_stream_backend_info gauge");
        let _ = writeln!(
            body,
            "reddb_read_stream_backend_info{{backend=\"{backend_label}\"}} 1"
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_current_distance_pages Current live adaptive cold-scan readahead distance in pages."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_read_stream_current_distance_pages gauge"
        );
        let _ = writeln!(
            body,
            "reddb_read_stream_current_distance_pages {}",
            rs.current_distance
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_max_readahead_distance_pages Active lookahead ceiling configured on the pager read stream in pages."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_read_stream_max_readahead_distance_pages gauge"
        );
        let _ = writeln!(
            body,
            "reddb_read_stream_max_readahead_distance_pages {}",
            rs.max_readahead_distance
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_combine_distance_pages Effective contiguous I/O coalescing cap in pages (<= 128 KiB)."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_read_stream_combine_distance_pages gauge"
        );
        let _ = writeln!(
            body,
            "reddb_read_stream_combine_distance_pages {}",
            rs.effective_combine_pages
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_runs_submitted_total Total contiguous page runs submitted for prefetch or batched read."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_read_stream_runs_submitted_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_read_stream_runs_submitted_total {}",
            rs.runs_submitted
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_pages_prefetched_total Total pages prefetched via async read-stream hints."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_read_stream_pages_prefetched_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_read_stream_pages_prefetched_total {}",
            rs.pages_prefetched
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_pages_read_batched_total Total pages loaded via coalesced read-stream reads."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_read_stream_pages_read_batched_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_read_stream_pages_read_batched_total {}",
            rs.pages_read_batched
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_pages_coalesced_total Total pages merged into multi-page runs saving separate syscalls."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_read_stream_pages_coalesced_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_read_stream_pages_coalesced_total {}",
            rs.pages_coalesced
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_io_uring_submissions_total Total SQEs submitted via Linux io_uring read stream."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_read_stream_io_uring_submissions_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_read_stream_io_uring_submissions_total {}",
            rs.io_uring_submissions
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_io_uring_completions_total Total CQEs completed via Linux io_uring read stream."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_read_stream_io_uring_completions_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_read_stream_io_uring_completions_total {}",
            rs.io_uring_completions
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_io_uring_fallbacks_total Total read-stream batches executed via preadv/fadvise/portable fallback."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_read_stream_io_uring_fallbacks_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_read_stream_io_uring_fallbacks_total {}",
            rs.io_uring_fallbacks
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_preadv_hits_total Total coalesced read runs executed via POSIX preadv (or portable fallback)."
        );
        let _ = writeln!(body, "# TYPE reddb_read_stream_preadv_hits_total counter");
        let _ = writeln!(
            body,
            "reddb_read_stream_preadv_hits_total {}",
            rs.preadv_hits
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_fadvise_hits_total Total coalesced prefetch hint runs executed via posix_fadvise/F_RDADVISE/portable."
        );
        let _ = writeln!(body, "# TYPE reddb_read_stream_fadvise_hits_total counter");
        let _ = writeln!(
            body,
            "reddb_read_stream_fadvise_hits_total {}",
            rs.fadvise_hits
        );

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_cold_ramps_total Total sequential cold-miss readahead ramp-up events."
        );
        let _ = writeln!(body, "# TYPE reddb_read_stream_cold_ramps_total counter");
        let _ = writeln!(body, "reddb_read_stream_cold_ramps_total {}", rs.cold_ramps);

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_decays_total Total readahead decay events (buffer-pool hits and random jumps)."
        );
        let _ = writeln!(body, "# TYPE reddb_read_stream_decays_total counter");
        let _ = writeln!(body, "reddb_read_stream_decays_total {}", rs.decays);

        let _ = writeln!(
            body,
            "# HELP reddb_read_stream_cache_hit_decays_total Total readahead decays triggered specifically by buffer-pool cache hits."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_read_stream_cache_hit_decays_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_read_stream_cache_hit_decays_total {}",
            rs.cache_hit_decays
        );
    }

    let gov = runtime.hardware_governor().snapshot();
    let _ = writeln!(
        body,
        "# HELP reddb_governor_greed_mode Live neighbor-aware hardware governor mode (0=yielding, 1=balanced, 2=greedy)."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_greed_mode gauge");
    let _ = writeln!(body, "reddb_governor_greed_mode {}", gov.mode.as_u8());

    let _ = writeln!(
        body,
        "# HELP reddb_governor_bottleneck_info Current actionable hardware bottleneck classification."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_bottleneck_info gauge");
    let _ = writeln!(
        body,
        "reddb_governor_bottleneck_info{{mode=\"{}\",hint=\"{}\"}} 1",
        gov.mode.as_str(),
        gov.bottleneck_hint.as_str()
    );

    let _ = writeln!(
        body,
        "# HELP reddb_governor_psi_cpu_some_avg10 Linux CPU PSI some avg10 percentage."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_psi_cpu_some_avg10 gauge");
    let _ = writeln!(
        body,
        "reddb_governor_psi_cpu_some_avg10 {:.3}",
        gov.psi_cpu_some_avg10
    );

    let _ = writeln!(
        body,
        "# HELP reddb_governor_psi_memory_some_avg10 Linux memory PSI some avg10 percentage."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_psi_memory_some_avg10 gauge");
    let _ = writeln!(
        body,
        "reddb_governor_psi_memory_some_avg10 {:.3}",
        gov.psi_mem_some_avg10
    );

    let _ = writeln!(
        body,
        "# HELP reddb_governor_psi_memory_full_avg10 Linux memory PSI full avg10 percentage."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_psi_memory_full_avg10 gauge");
    let _ = writeln!(
        body,
        "reddb_governor_psi_memory_full_avg10 {:.3}",
        gov.psi_mem_full_avg10
    );

    let _ = writeln!(
        body,
        "# HELP reddb_governor_psi_io_some_avg10 Linux IO PSI some avg10 percentage."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_psi_io_some_avg10 gauge");
    let _ = writeln!(
        body,
        "reddb_governor_psi_io_some_avg10 {:.3}",
        gov.psi_io_some_avg10
    );

    let _ = writeln!(
        body,
        "# HELP reddb_governor_host_load_1m Host 1-minute runnable load average from /proc/loadavg."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_host_load_1m gauge");
    let _ = writeln!(body, "reddb_governor_host_load_1m {:.3}", gov.host_load_1m);

    let _ = writeln!(
        body,
        "# HELP reddb_governor_host_runnable_tasks Current runnable kernel tasks on the host."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_host_runnable_tasks gauge");
    let _ = writeln!(
        body,
        "reddb_governor_host_runnable_tasks {}",
        gov.host_runnable_tasks
    );

    let _ = writeln!(
        body,
        "# HELP reddb_governor_cpu_utilization_ratio Live cgroup CPU utilization ratio relative to effective vCPU quota."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_cpu_utilization_ratio gauge");
    let _ = writeln!(
        body,
        "reddb_governor_cpu_utilization_ratio {:.6}",
        gov.cpu_utilization_ratio
    );

    let _ = writeln!(
        body,
        "# HELP reddb_governor_cpu_throttled_ratio Live cgroup CFS throttled ratio over the last governor window."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_cpu_throttled_ratio gauge");
    let _ = writeln!(
        body,
        "reddb_governor_cpu_throttled_ratio {:.6}",
        gov.cpu_throttled_ratio
    );

    let _ = writeln!(
        body,
        "# HELP reddb_governor_elastic_reserve_bp Active elastic memory pool reserve floor in basis points."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_elastic_reserve_bp gauge");
    let _ = writeln!(
        body,
        "reddb_governor_elastic_reserve_bp {}",
        gov.elastic_reserve_bp
    );

    let _ = writeln!(
        body,
        "# HELP reddb_governor_elastic_borrowing_paused Whether elastic memory borrowing is currently paused (1) or active (0)."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_elastic_borrowing_paused gauge");
    let _ = writeln!(
        body,
        "reddb_governor_elastic_borrowing_paused {}",
        u8::from(gov.elastic_borrowing_paused)
    );

    let _ = writeln!(
        body,
        "# HELP reddb_governor_background_shed Whether non-critical background maintenance is currently yielding (1) or active (0)."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_background_shed gauge");
    let _ = writeln!(
        body,
        "reddb_governor_background_shed {}",
        u8::from(gov.background_shed)
    );

    let _ = writeln!(
        body,
        "# HELP reddb_governor_mode_transitions_total Total hardware governor mode transitions since boot."
    );
    let _ = writeln!(body, "# TYPE reddb_governor_mode_transitions_total counter");
    let _ = writeln!(
        body,
        "reddb_governor_mode_transitions_total {}",
        gov.mode_transitions
    );

    let _ = writeln!(
        body,
        "# HELP reddb_memory_ledger_flushes_total Total per-thread memory ledger slack flushes committed to shared pool atomics."
    );
    let _ = writeln!(body, "# TYPE reddb_memory_ledger_flushes_total counter");
    let _ = writeln!(
        body,
        "reddb_memory_ledger_flushes_total {}",
        accounting.ledger_flushes_total()
    );

    let wgov = runtime.hardware_governor().write_governor_snapshot();
    let _ = writeln!(
        body,
        "# HELP reddb_write_governor_enabled Whether the bulk-write dirty-page governor is enabled (1) or disabled via REDDB_DISABLE_WRITE_GOVERNOR (0)."
    );
    let _ = writeln!(body, "# TYPE reddb_write_governor_enabled gauge");
    let _ = writeln!(
        body,
        "reddb_write_governor_enabled {}",
        u8::from(wgov.enabled)
    );
    let _ = writeln!(
        body,
        "# HELP reddb_write_governor_dirty_bytes Outstanding bulk-write dirty bytes tracked by the write governor."
    );
    let _ = writeln!(body, "# TYPE reddb_write_governor_dirty_bytes gauge");
    let _ = writeln!(
        body,
        "reddb_write_governor_dirty_bytes {}",
        wgov.dirty_bytes_outstanding
    );
    let _ = writeln!(
        body,
        "# HELP reddb_write_governor_ceiling_bytes Active bulk-write dirty-page ceiling in bytes."
    );
    let _ = writeln!(body, "# TYPE reddb_write_governor_ceiling_bytes gauge");
    let _ = writeln!(
        body,
        "reddb_write_governor_ceiling_bytes {}",
        wgov.ceiling_bytes
    );
    let _ = writeln!(
        body,
        "# HELP reddb_write_governor_kick_window_bytes Active background writeback kick window in bytes."
    );
    let _ = writeln!(body, "# TYPE reddb_write_governor_kick_window_bytes gauge");
    let _ = writeln!(
        body,
        "reddb_write_governor_kick_window_bytes {}",
        wgov.kick_window_bytes
    );
    let _ = writeln!(
        body,
        "# HELP reddb_write_governor_kicks_total Total non-blocking dirty-page writeback kicks issued."
    );
    let _ = writeln!(body, "# TYPE reddb_write_governor_kicks_total counter");
    let _ = writeln!(
        body,
        "reddb_write_governor_kicks_total {}",
        wgov.writeback_kicks_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_write_governor_backpressure_stalls_total Total dirty-page ceiling backpressure syncs applied."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_write_governor_backpressure_stalls_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_write_governor_backpressure_stalls_total {}",
        wgov.backpressure_stalls_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_write_governor_bytes_recorded_total Cumulative paged file write bytes recorded by the write governor."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_write_governor_bytes_recorded_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_write_governor_bytes_recorded_total {}",
        wgov.bytes_recorded_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_write_governor_bytes_kicked_total Cumulative bytes kicked to background kernel writeback."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_write_governor_bytes_kicked_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_write_governor_bytes_kicked_total {}",
        wgov.bytes_kicked_total
    );

    let oom = runtime.hardware_governor().oom_rescue_snapshot();
    let _ = writeln!(
        body,
        "# HELP reddb_oom_rescue_reserve_bytes Armed emergency OOM rescue reserve bytes."
    );
    let _ = writeln!(body, "# TYPE reddb_oom_rescue_reserve_bytes gauge");
    let _ = writeln!(
        body,
        "reddb_oom_rescue_reserve_bytes {}",
        oom.armed_reserve_bytes
    );
    let _ = writeln!(
        body,
        "# HELP reddb_oom_rescue_armed Whether the emergency OOM rescue reserve is currently armed (1) or disarmed (0)."
    );
    let _ = writeln!(body, "# TYPE reddb_oom_rescue_armed gauge");
    let _ = writeln!(
        body,
        "reddb_oom_rescue_armed {}",
        u8::from(oom.reserve_armed)
    );
    let _ = writeln!(
        body,
        "# HELP reddb_oom_rescue_releases_total Total emergency OOM rescue reserve releases triggered."
    );
    let _ = writeln!(body, "# TYPE reddb_oom_rescue_releases_total counter");
    let _ = writeln!(
        body,
        "reddb_oom_rescue_releases_total {}",
        oom.rescue_releases_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_oom_rescue_statements_condemned_total Total individual runaway statements condemned to prevent process OOM."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_oom_rescue_statements_condemned_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_oom_rescue_statements_condemned_total {}",
        oom.statements_condemned_total
    );

    let pg = runtime.hardware_governor().pagegive_stats_snapshot();
    let _ = writeln!(
        body,
        "# HELP reddb_pagegive_enabled Whether PMD-safe MADV_DONTNEED page give-back is enabled (1) or disabled via REDDB_DISABLE_PAGEGIVE (0)."
    );
    let _ = writeln!(body, "# TYPE reddb_pagegive_enabled gauge");
    let _ = writeln!(body, "reddb_pagegive_enabled {}", u8::from(pg.enabled));
    let _ = writeln!(
        body,
        "# HELP reddb_pagegive_calls_total Cumulative PMD-safe MADV_DONTNEED page give-back calls."
    );
    let _ = writeln!(body, "# TYPE reddb_pagegive_calls_total counter");
    let _ = writeln!(body, "reddb_pagegive_calls_total {}", pg.calls_total);
    let _ = writeln!(
        body,
        "# HELP reddb_pagegive_pmd_splits_total Cumulative full 2 MiB PMD spans split at 1 MiB for CVE-2026-74674 safety."
    );
    let _ = writeln!(body, "# TYPE reddb_pagegive_pmd_splits_total counter");
    let _ = writeln!(
        body,
        "reddb_pagegive_pmd_splits_total {}",
        pg.pmd_splits_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_pagegive_bytes_advised_total Cumulative bytes advised back to the OS via PMD-safe MADV_DONTNEED."
    );
    let _ = writeln!(body, "# TYPE reddb_pagegive_bytes_advised_total counter");
    let _ = writeln!(
        body,
        "reddb_pagegive_bytes_advised_total {}",
        pg.bytes_advised_total
    );

    let ring = reddb_engine::storage::page_cache::scan_ring_stats_snapshot();
    let _ = writeln!(
        body,
        "# HELP reddb_scan_ring_enabled Whether BufferAccessStrategy scan rings are enabled (1) or disabled via REDDB_DISABLE_SCAN_RING_STRATEGY (0)."
    );
    let _ = writeln!(body, "# TYPE reddb_scan_ring_enabled gauge");
    let _ = writeln!(body, "reddb_scan_ring_enabled {}", u8::from(ring.enabled));
    let _ = writeln!(
        body,
        "# HELP reddb_scan_ring_bulk_read_reads_total Cumulative paged reads served through a BulkRead scan ring."
    );
    let _ = writeln!(body, "# TYPE reddb_scan_ring_bulk_read_reads_total counter");
    let _ = writeln!(
        body,
        "reddb_scan_ring_bulk_read_reads_total {}",
        ring.bulk_read_reads_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_scan_ring_bulk_write_pages_total Cumulative dirty pages admitted through a BulkWrite scan ring."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_scan_ring_bulk_write_pages_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_scan_ring_bulk_write_pages_total {}",
        ring.bulk_write_pages_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_scan_ring_recycled_pages_total Cumulative cold scan-ring pages recycled directly without touching hot OLTP working sets."
    );
    let _ = writeln!(body, "# TYPE reddb_scan_ring_recycled_pages_total counter");
    let _ = writeln!(
        body,
        "reddb_scan_ring_recycled_pages_total {}",
        ring.recycled_pages_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_scan_ring_protected_hot_pages_total Cumulative hot OLTP pages spared from eviction by scan-ring strategies."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_scan_ring_protected_hot_pages_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_scan_ring_protected_hot_pages_total {}",
        ring.protected_hot_pages_total
    );

    let bp = reddb_engine::storage::page_cache::borrowed_page_stats_snapshot();
    let _ = writeln!(
        body,
        "# HELP reddb_borrowed_page_enabled Whether zero-copy borrowed PageCache::with_page hot read hits are enabled (1) or disabled via REDDB_DISABLE_BORROWED_PAGE_HITS (0)."
    );
    let _ = writeln!(body, "# TYPE reddb_borrowed_page_enabled gauge");
    let _ = writeln!(body, "reddb_borrowed_page_enabled {}", u8::from(bp.enabled));
    let _ = writeln!(
        body,
        "# HELP reddb_borrowed_page_hits_total Cumulative hot paged read hits served via zero-clone borrowed PageCache access."
    );
    let _ = writeln!(body, "# TYPE reddb_borrowed_page_hits_total counter");
    let _ = writeln!(
        body,
        "reddb_borrowed_page_hits_total {}",
        bp.borrowed_hits_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_borrowed_page_bytes_clone_avoided_total Cumulative page bytes kept zero-copy by borrowed PageCache read hits."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_borrowed_page_bytes_clone_avoided_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_borrowed_page_bytes_clone_avoided_total {}",
        bp.bytes_clone_avoided_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_borrowed_page_miss_fallbacks_total Cumulative borrowed page lookups that missed cache and fell back to disk load."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_borrowed_page_miss_fallbacks_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_borrowed_page_miss_fallbacks_total {}",
        bp.miss_fallbacks_total
    );

    let wm = crate::storage::engine::pager_warmup::warmup_manifest_stats_snapshot();
    let _ = writeln!(
        body,
        "# HELP reddb_warmup_manifest_enabled Whether cold-start working-set warmup manifests are enabled (1) or disabled via REDDB_DISABLE_WARMUP_MANIFEST (0)."
    );
    let _ = writeln!(body, "# TYPE reddb_warmup_manifest_enabled gauge");
    let _ = writeln!(
        body,
        "reddb_warmup_manifest_enabled {}",
        u8::from(wm.enabled)
    );
    let _ = writeln!(
        body,
        "# HELP reddb_warmup_manifest_saves_total Cumulative cold-start warmup manifests persisted atomically."
    );
    let _ = writeln!(body, "# TYPE reddb_warmup_manifest_saves_total counter");
    let _ = writeln!(body, "reddb_warmup_manifest_saves_total {}", wm.saves_total);
    let _ = writeln!(
        body,
        "# HELP reddb_warmup_manifest_loads_total Cumulative cold-start warmup manifests loaded on pager open."
    );
    let _ = writeln!(body, "# TYPE reddb_warmup_manifest_loads_total counter");
    let _ = writeln!(body, "reddb_warmup_manifest_loads_total {}", wm.loads_total);
    let _ = writeln!(
        body,
        "# HELP reddb_warmup_manifest_pages_prewarmed_total Cumulative hot database pages pre-warmed into PageCache on cold start."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_warmup_manifest_pages_prewarmed_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_warmup_manifest_pages_prewarmed_total {}",
        wm.pages_prewarmed_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_warmup_manifest_bytes_prewarmed_total Cumulative bytes pre-warmed via coalesced read_stream on cold start."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_warmup_manifest_bytes_prewarmed_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_warmup_manifest_bytes_prewarmed_total {}",
        wm.bytes_prewarmed_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_warmup_manifest_corrupt_fallbacks_total Cumulative corrupt or unreadable warmup manifests safely ignored on cold start."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_warmup_manifest_corrupt_fallbacks_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_warmup_manifest_corrupt_fallbacks_total {}",
        wm.corrupt_fallbacks_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_warmup_manifest_last_prewarm_microseconds Duration in microseconds of the most recent cold-start warmup manifest pre-warm pass."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_warmup_manifest_last_prewarm_microseconds gauge"
    );
    let _ = writeln!(
        body,
        "reddb_warmup_manifest_last_prewarm_microseconds {}",
        wm.last_prewarm_us
    );

    let tsc = crate::storage::timeseries::chunk::ts_clock_count_stats_snapshot();
    let tsc_proof_bytes = runtime.db().hypertables().clock_proof_bytes_in_use();
    let _ = writeln!(
        body,
        "# HELP reddb_ts_clock_count_enabled Whether the One-Bit Clock sealed TimeSeries exact COUNT(*) fast path is enabled (1) or disabled via REDDB_DISABLE_TS_CLOCK_COUNT (0)."
    );
    let _ = writeln!(body, "# TYPE reddb_ts_clock_count_enabled gauge");
    let _ = writeln!(
        body,
        "reddb_ts_clock_count_enabled {}",
        u8::from(tsc.enabled)
    );
    let _ = writeln!(
        body,
        "# HELP reddb_ts_clock_count_resolved_total Cumulative sealed TimeSeries block exact COUNT(*) evaluations resolved via One-Bit Clock proof without LZ4 decode."
    );
    let _ = writeln!(body, "# TYPE reddb_ts_clock_count_resolved_total counter");
    let _ = writeln!(
        body,
        "reddb_ts_clock_count_resolved_total {}",
        tsc.resolved_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_ts_clock_count_fallback_total Cumulative sealed TimeSeries block exact COUNT(*) evaluations that fell back to stock LZ4 range decoding."
    );
    let _ = writeln!(body, "# TYPE reddb_ts_clock_count_fallback_total counter");
    let _ = writeln!(
        body,
        "reddb_ts_clock_count_fallback_total {}",
        tsc.fallback_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_ts_clock_count_proofs_built_total Cumulative seal-time or lazy One-Bit Clock proofs constructed."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_ts_clock_count_proofs_built_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_ts_clock_count_proofs_built_total {}",
        tsc.proofs_built_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_ts_clock_count_proofs_evicted_total Cumulative derived One-Bit Clock proofs evicted independently under pressure or chunk drop."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_ts_clock_count_proofs_evicted_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_ts_clock_count_proofs_evicted_total {}",
        tsc.proofs_evicted_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_ts_clock_count_proof_bytes Resident memory footprint of derived One-Bit Clock proofs charged to IndexMemory."
    );
    let _ = writeln!(body, "# TYPE reddb_ts_clock_count_proof_bytes gauge");
    let _ = writeln!(body, "reddb_ts_clock_count_proof_bytes {tsc_proof_bytes}");

    let dbm = crate::storage::doc_bitmap_cache::doc_bitmap_cache_stats_snapshot();
    let dbm_bytes = runtime.db().doc_bitmap_cache_bytes_in_use();
    let dbm_entries = runtime.db().doc_bitmap_cache_entries();
    let _ = writeln!(
        body,
        "# HELP reddb_doc_bitmap_enabled Whether the Frozen RDOC Document Bitmap-Cache pilot is enabled (1) or disabled via REDDB_DISABLE_DOC_BITMAP_CACHE (0)."
    );
    let _ = writeln!(body, "# TYPE reddb_doc_bitmap_enabled gauge");
    let _ = writeln!(body, "reddb_doc_bitmap_enabled {}", u8::from(dbm.enabled));
    let _ = writeln!(
        body,
        "# HELP reddb_doc_bitmap_bytes Resident payload bytes retained by cached Frozen RDOC Document bitmaps charged to IndexMemory."
    );
    let _ = writeln!(body, "# TYPE reddb_doc_bitmap_bytes gauge");
    let _ = writeln!(body, "reddb_doc_bitmap_bytes {dbm_bytes}");
    let _ = writeln!(
        body,
        "# HELP reddb_doc_bitmap_entries Number of collections with an active Frozen RDOC Document bitmap index."
    );
    let _ = writeln!(body, "# TYPE reddb_doc_bitmap_entries gauge");
    let _ = writeln!(body, "reddb_doc_bitmap_entries {dbm_entries}");
    let _ = writeln!(
        body,
        "# HELP reddb_doc_bitmap_learns_total Cumulative Frozen RDOC Document bitmap index builds and replacements completed."
    );
    let _ = writeln!(body, "# TYPE reddb_doc_bitmap_learns_total counter");
    let _ = writeln!(body, "reddb_doc_bitmap_learns_total {}", dbm.learns_total);
    let _ = writeln!(
        body,
        "# HELP reddb_doc_bitmap_hits_total Cumulative Document scans served via Frozen RDOC bitmap pruning (Page-OR, exact masks, or numeric bit-slices)."
    );
    let _ = writeln!(body, "# TYPE reddb_doc_bitmap_hits_total counter");
    let _ = writeln!(body, "reddb_doc_bitmap_hits_total {}", dbm.hits_total);
    let _ = writeln!(
        body,
        "# HELP reddb_doc_bitmap_dense_fallbacks_total Cumulative Document scans that fell back to sequential row scan because >= 75% of base rows survived."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_doc_bitmap_dense_fallbacks_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_doc_bitmap_dense_fallbacks_total {}",
        dbm.dense_fallbacks_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_doc_bitmap_pages_skipped_total Cumulative immutable B-tree leaf pages skipped without reading by Document bitmap pruning."
    );
    let _ = writeln!(body, "# TYPE reddb_doc_bitmap_pages_skipped_total counter");
    let _ = writeln!(
        body,
        "reddb_doc_bitmap_pages_skipped_total {}",
        dbm.pages_skipped_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_doc_bitmap_rows_skipped_total Cumulative base V14 document records skipped without decoding by Document bitmap pruning."
    );
    let _ = writeln!(body, "# TYPE reddb_doc_bitmap_rows_skipped_total counter");
    let _ = writeln!(
        body,
        "reddb_doc_bitmap_rows_skipped_total {}",
        dbm.rows_skipped_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_doc_bitmap_evictions_total Cumulative Document bitmap tier sheds or evictions due to stale generations, budgets, or memory pressure."
    );
    let _ = writeln!(body, "# TYPE reddb_doc_bitmap_evictions_total counter");
    let _ = writeln!(
        body,
        "reddb_doc_bitmap_evictions_total {}",
        dbm.evictions_total
    );

    let geo_env = crate::storage::geo_envelope::geo_envelope_stats_snapshot();
    let _ = writeln!(
        body,
        "# HELP reddb_geo_envelope_enabled Whether Lazy 32-Byte 8-Sided Convex Geo Page-Envelope & Existing-H3 Reuse is enabled (1) or disabled via REDDB_DISABLE_GEO_ENVELOPE (0)."
    );
    let _ = writeln!(body, "# TYPE reddb_geo_envelope_enabled gauge");
    let _ = writeln!(
        body,
        "reddb_geo_envelope_enabled {}",
        u8::from(geo_env.enabled)
    );
    let _ = writeln!(
        body,
        "# HELP reddb_geo_envelope_envelopes_built_total Cumulative 32-byte 8-sided convex leaf geo envelopes constructed lazily."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_geo_envelope_envelopes_built_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_geo_envelope_envelopes_built_total {}",
        geo_env.envelopes_built_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_geo_envelope_probes_total Cumulative spatial queries served via 8-sided convex geo page-envelope pruning."
    );
    let _ = writeln!(body, "# TYPE reddb_geo_envelope_probes_total counter");
    let _ = writeln!(
        body,
        "reddb_geo_envelope_probes_total {}",
        geo_env.probes_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_geo_envelope_pages_pruned_total Cumulative immutable leaf pages skipped by 8-sided convex geo page-envelope pruning."
    );
    let _ = writeln!(body, "# TYPE reddb_geo_envelope_pages_pruned_total counter");
    let _ = writeln!(
        body,
        "reddb_geo_envelope_pages_pruned_total {}",
        geo_env.pages_pruned_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_geo_envelope_rows_pruned_total Cumulative base rows skipped without decoding by 8-sided convex geo page-envelope pruning."
    );
    let _ = writeln!(body, "# TYPE reddb_geo_envelope_rows_pruned_total counter");
    let _ = writeln!(
        body,
        "reddb_geo_envelope_rows_pruned_total {}",
        geo_env.rows_pruned_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_geo_envelope_h3_reuses_total Cumulative spatial queries accelerated by reusing existing stored H3 cells or an existing H3 index."
    );
    let _ = writeln!(body, "# TYPE reddb_geo_envelope_h3_reuses_total counter");
    let _ = writeln!(
        body,
        "reddb_geo_envelope_h3_reuses_total {}",
        geo_env.h3_reuses_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_geo_envelope_h3_pages_pruned_total Cumulative immutable leaf pages skipped by reusing stored H3 cells in 256-bit leaf Blooms."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_geo_envelope_h3_pages_pruned_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_geo_envelope_h3_pages_pruned_total {}",
        geo_env.h3_pages_pruned_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_geo_envelope_hollow_fallbacks_total Cumulative non-selective or hollow-ring spatial queries that gracefully fell back to sequential row scan."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_geo_envelope_hollow_fallbacks_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_geo_envelope_hollow_fallbacks_total {}",
        geo_env.hollow_fallbacks_total
    );

    let vsq = crate::storage::engine::vector_sq8::vector_sq8_stats_snapshot();
    let vsq_bytes = runtime.db().vector_sq8_cache_bytes_in_use();
    let vsq_entries = runtime.db().vector_sq8_cache_entries();
    let vsq_vectors = runtime.db().vector_sq8_cache_vectors();
    let _ = writeln!(
        body,
        "# HELP reddb_vector_simd_kernel_info Active runtime SIMD distance kernel (avx_fma, avx, sse, neon, or scalar)."
    );
    let _ = writeln!(body, "# TYPE reddb_vector_simd_kernel_info gauge");
    let _ = writeln!(
        body,
        "reddb_vector_simd_kernel_info{{kernel=\"{}\"}} 1",
        vsq.simd_kernel
    );
    let _ = writeln!(
        body,
        "# HELP reddb_vector_sq8_enabled Whether the exact-reranked SQ8 vector cache is enabled (1) or disabled via REDDB_DISABLE_VECTOR_SQ8 (0)."
    );
    let _ = writeln!(body, "# TYPE reddb_vector_sq8_enabled gauge");
    let _ = writeln!(body, "reddb_vector_sq8_enabled {}", u8::from(vsq.enabled));
    let _ = writeln!(
        body,
        "# HELP reddb_vector_sq8_bytes Resident payload bytes retained by cached SQ8 vector indexes charged to IndexMemory."
    );
    let _ = writeln!(body, "# TYPE reddb_vector_sq8_bytes gauge");
    let _ = writeln!(body, "reddb_vector_sq8_bytes {vsq_bytes}");
    let _ = writeln!(
        body,
        "# HELP reddb_vector_sq8_entries Number of vector collections with an active cached SQ8 index."
    );
    let _ = writeln!(body, "# TYPE reddb_vector_sq8_entries gauge");
    let _ = writeln!(body, "reddb_vector_sq8_entries {vsq_entries}");
    let _ = writeln!(
        body,
        "# HELP reddb_vector_sq8_vectors Total quantized vectors currently retained in VectorSq8Cache."
    );
    let _ = writeln!(body, "# TYPE reddb_vector_sq8_vectors gauge");
    let _ = writeln!(body, "reddb_vector_sq8_vectors {vsq_vectors}");
    let _ = writeln!(
        body,
        "# HELP reddb_vector_sq8_builds_total Cumulative SQ8 vector index builds published."
    );
    let _ = writeln!(body, "# TYPE reddb_vector_sq8_builds_total counter");
    let _ = writeln!(body, "reddb_vector_sq8_builds_total {}", vsq.builds_total);
    let _ = writeln!(
        body,
        "# HELP reddb_vector_sq8_hits_total Cumulative vector similarity searches served through the cached 4-way tiled SQ8 kernel."
    );
    let _ = writeln!(body, "# TYPE reddb_vector_sq8_hits_total counter");
    let _ = writeln!(body, "reddb_vector_sq8_hits_total {}", vsq.hits_total);
    let _ = writeln!(
        body,
        "# HELP reddb_vector_sq8_candidates_pruned_total Cumulative candidates skipped via SQ8 Cauchy-Schwarz exact lower bounds or approximate overfetch."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_vector_sq8_candidates_pruned_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_vector_sq8_candidates_pruned_total {}",
        vsq.candidates_pruned_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_vector_sq8_exact_reranks_total Cumulative surviving candidates exact-reranked against full FP32 vectors."
    );
    let _ = writeln!(body, "# TYPE reddb_vector_sq8_exact_reranks_total counter");
    let _ = writeln!(
        body,
        "reddb_vector_sq8_exact_reranks_total {}",
        vsq.exact_reranks_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_vector_sq8_evictions_total Cumulative SQ8 vector index evictions due to mutations, LRU budget, or memory pressure."
    );
    let _ = writeln!(body, "# TYPE reddb_vector_sq8_evictions_total counter");
    let _ = writeln!(
        body,
        "reddb_vector_sq8_evictions_total {}",
        vsq.evictions_total
    );

    let shield = runtime.execution_admission().shield_snapshot();
    let _ = writeln!(
        body,
        "# HELP reddb_admission_txn_active Currently active tenant transactions holding a transaction-grain permit."
    );
    let _ = writeln!(body, "# TYPE reddb_admission_txn_active gauge");
    let _ = writeln!(
        body,
        "reddb_admission_txn_active {}",
        shield.transaction.active
    );
    let _ = writeln!(
        body,
        "# HELP reddb_admission_txn_limit Configured concurrent tenant transaction-grain permit limit."
    );
    let _ = writeln!(body, "# TYPE reddb_admission_txn_limit gauge");
    let _ = writeln!(
        body,
        "reddb_admission_txn_limit {}",
        shield.transaction.active_max
    );
    let _ = writeln!(
        body,
        "# HELP reddb_admission_txn_queued Tenant transactions waiting in the bounded FIFO transaction gate."
    );
    let _ = writeln!(body, "# TYPE reddb_admission_txn_queued gauge");
    let _ = writeln!(
        body,
        "reddb_admission_txn_queued {}",
        shield.transaction.queued
    );
    let _ = writeln!(
        body,
        "# HELP reddb_admission_txn_admin_active Active admin/health bypass transactions."
    );
    let _ = writeln!(body, "# TYPE reddb_admission_txn_admin_active gauge");
    let _ = writeln!(
        body,
        "reddb_admission_txn_admin_active {}",
        shield.transaction.admin_active
    );
    let _ = writeln!(
        body,
        "# HELP reddb_admission_txn_rejected_total Transactions rejected due to transaction admission saturation."
    );
    let _ = writeln!(body, "# TYPE reddb_admission_txn_rejected_total counter");
    let _ = writeln!(
        body,
        "reddb_admission_txn_rejected_total {}",
        shield.transaction.rejected_total
    );
    let _ = writeln!(
        body,
        "# HELP reddb_admission_pre_auth_active Active pre-auth handshakes currently executing."
    );
    let _ = writeln!(body, "# TYPE reddb_admission_pre_auth_active gauge");
    let _ = writeln!(
        body,
        "reddb_admission_pre_auth_active {}",
        shield.pre_auth.active
    );
    let _ = writeln!(
        body,
        "# HELP reddb_admission_pre_auth_queued Pre-auth handshakes queued behind the storm shield."
    );
    let _ = writeln!(body, "# TYPE reddb_admission_pre_auth_queued gauge");
    let _ = writeln!(
        body,
        "reddb_admission_pre_auth_queued {}",
        shield.pre_auth.queued
    );
    let _ = writeln!(
        body,
        "# HELP reddb_admission_pre_auth_shed_total Pre-auth handshakes shed due to reconnect storm saturation."
    );
    let _ = writeln!(body, "# TYPE reddb_admission_pre_auth_shed_total counter");
    let _ = writeln!(
        body,
        "reddb_admission_pre_auth_shed_total {}",
        shield.pre_auth.shed_total
    );

    let cpu_usage = sample_cgroup_cpu_usage();
    if let Some(usage_secs) = cpu_usage.usage_seconds {
        let _ = writeln!(
            body,
            "# HELP reddb_resource_cgroup_cpu_usage_seconds_total Cumulative cgroup CPU time consumed in seconds."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_resource_cgroup_cpu_usage_seconds_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_resource_cgroup_cpu_usage_seconds_total {:.6}",
            usage_secs
        );
    }
    if let Some(throttled_secs) = cpu_usage.throttled_seconds {
        let _ = writeln!(
            body,
            "# HELP reddb_resource_cgroup_cpu_throttled_seconds_total Cumulative cgroup CPU throttled time in seconds."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_resource_cgroup_cpu_throttled_seconds_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_resource_cgroup_cpu_throttled_seconds_total {:.6}",
            throttled_secs
        );
    }

    let (cgroup_mem_current, cgroup_mem_limit) = sample_cgroup_memory();
    if let Some(current) = cgroup_mem_current {
        let _ = writeln!(
            body,
            "# HELP reddb_resource_cgroup_memory_current_bytes Current cgroup memory usage in bytes."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_resource_cgroup_memory_current_bytes gauge"
        );
        let _ = writeln!(body, "reddb_resource_cgroup_memory_current_bytes {current}");
    }
    if let Some(limit) = cgroup_mem_limit {
        let _ = writeln!(
            body,
            "# HELP reddb_resource_cgroup_memory_limit_bytes Configured cgroup memory limit in bytes."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_resource_cgroup_memory_limit_bytes gauge"
        );
        let _ = writeln!(body, "reddb_resource_cgroup_memory_limit_bytes {limit}");
    }

    if let Some(rss) = sample_process_rss_bytes() {
        let _ = writeln!(
            body,
            "# HELP reddb_resource_process_rss_bytes Resident set size (VmRSS) of the RedDB process in bytes."
        );
        let _ = writeln!(body, "# TYPE reddb_resource_process_rss_bytes gauge");
        let _ = writeln!(body, "reddb_resource_process_rss_bytes {rss}");
    }

    if let Some(io_sample) = sample_process_io() {
        let _ = writeln!(
            body,
            "# HELP reddb_resource_process_io_read_bytes_total Cumulative physical storage bytes read by the process."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_resource_process_io_read_bytes_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_resource_process_io_read_bytes_total {}",
            io_sample.read_bytes
        );
        let _ = writeln!(
            body,
            "# HELP reddb_resource_process_io_write_bytes_total Cumulative physical storage bytes written by the process."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_resource_process_io_write_bytes_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_resource_process_io_write_bytes_total {}",
            io_sample.write_bytes
        );
        let _ = writeln!(
            body,
            "# HELP reddb_resource_process_io_write_syscalls_total Cumulative write syscalls issued by the process."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_resource_process_io_write_syscalls_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_resource_process_io_write_syscalls_total {}",
            io_sample.write_syscalls
        );
    }

    if let Some(primary) = runtime.primary_replication() {
        let (current_lsn, durable_lsn, syncs_total, records_total) = primary.projection_stats();
        let buffered = current_lsn.saturating_sub(durable_lsn);
        let _ = writeln!(
            body,
            "# HELP reddb_primary_wal_durable_projection_lsn Highest LSN sync_data()-durable in primary WAL segments and spool."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_primary_wal_durable_projection_lsn gauge"
        );
        let _ = writeln!(
            body,
            "reddb_primary_wal_durable_projection_lsn {durable_lsn}"
        );

        let _ = writeln!(
            body,
            "# HELP reddb_primary_wal_projection_buffered_records Outbox-backed logical records buffered in page cache awaiting the next grouped projection sync."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_primary_wal_projection_buffered_records gauge"
        );
        let _ = writeln!(
            body,
            "reddb_primary_wal_projection_buffered_records {buffered}"
        );

        let _ = writeln!(
            body,
            "# HELP reddb_primary_wal_projection_syncs_total Total sync_data() barriers executed on primary WAL projections."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_primary_wal_projection_syncs_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_primary_wal_projection_syncs_total {syncs_total}"
        );

        let _ = writeln!(
            body,
            "# HELP reddb_primary_wal_projection_records_total Total logical replication records projected to primary WAL files."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_primary_wal_projection_records_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_primary_wal_projection_records_total {records_total}"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;

    #[test]
    fn parses_cgroup_v2_cpu_stat() {
        assert_eq!(
            parse_cgroup_v2_cpu_stat(
                "usage_usec 1250000\nuser_usec 900000\nsystem_usec 350000\nthrottled_usec 42000\n"
            ),
            CgroupCpuUsageSample {
                usage_seconds: Some(1.25),
                throttled_seconds: Some(0.042),
            }
        );
    }

    #[test]
    fn parses_proc_self_io_and_vm_rss() {
        let io = parse_proc_self_io(
            "rchar: 100\nwchar: 200\nsyscr: 10\nsyscw: 77\nread_bytes: 4096\nwrite_bytes: 8192\n",
        )
        .expect("io sample");
        assert_eq!(
            io,
            ProcessIoSample {
                read_bytes: 4096,
                write_bytes: 8192,
                write_syscalls: 77,
            }
        );
        assert_eq!(
            parse_proc_self_vm_rss_bytes("Name:\tred\nVmSize:\t123456 kB\nVmRSS:\t42000 kB\n"),
            Some(42000 * 1024)
        );
    }

    #[test]
    fn render_resource_metrics_emits_hardware_envelope_and_autotune_series() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let mut out = String::new();
        render_resource_metrics(&mut out, &runtime);
        assert!(out.contains("reddb_resource_memory_budget_bytes "));
        assert!(out.contains("reddb_resource_memory_utilization_ratio "));
        assert!(out.contains("reddb_resource_memory_pool_used_bytes{pool=\"page_cache\"} "));
        assert!(out.contains("reddb_resource_effective_vcpus "));
        assert!(out.contains("reddb_resource_physical_cpus "));
        assert!(out.contains("reddb_resource_hardware_envelope_info{storage_tier=\""));
        assert!(out.contains("reddb_resource_storage_baseline_fsync_microseconds "));
        assert!(out.contains("reddb_resource_storage_hw_queues "));
        assert!(out.contains("reddb_resource_autotune_wal_lanes "));
        assert!(out.contains("reddb_resource_autotune_tokio_workers "));
        assert!(out.contains("reddb_resource_autotune_replication_wal_buffer_bytes "));
        assert!(out.contains("reddb_resource_autotune_cluster_shipper_concurrency "));
        assert!(out.contains("reddb_governor_greed_mode "));
        assert!(out.contains("reddb_governor_bottleneck_info{mode=\"balanced\",hint=\"none\"} 1"));
        assert!(out.contains("reddb_governor_elastic_reserve_bp 2000"));
        assert!(out.contains("reddb_governor_background_shed 0"));
        assert!(out.contains("reddb_resource_autotune_page_cache_budget_bytes "));
        assert!(out.contains("reddb_resource_autotune_readahead_distance_pages "));
        assert!(out.contains("reddb_resource_autotune_combine_distance_pages "));
    }

    fn parse_prometheus_u64(body: &str, metric: &str) -> u64 {
        let prefix = format!("{metric} ");
        body.lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .unwrap_or_else(|| panic!("missing metric `{metric}` in:\n{body}"))
            .trim()
            .parse::<u64>()
            .unwrap_or_else(|err| panic!("invalid u64 for `{metric}`: {err}"))
    }

    #[test]
    fn runtime_wires_page_cache_override_read_stream_and_live_metrics() {
        use crate::utils::hardware_governor::HardwareGreedMode;

        // 1. Explicit user `with_cache_pages` override is preserved verbatim at PageCache construction.
        let dir_override = tempfile::tempdir().expect("override dir");
        let override_opts = RedDBOptions::persistent(dir_override.path().join("override.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_cache_pages(384)
            .with_bounded_disk_residency(true);
        let rt_override = RedDBRuntime::with_options(override_opts).expect("override runtime");
        let store_override = rt_override.db().store();
        let pager_override = store_override.pager().expect("native pager");
        assert_eq!(
            pager_override.cache_capacity(),
            384,
            "explicit RedDBOptions::with_cache_pages must be honored at PageCache construction"
        );
        drop(rt_override);

        // 2. Default runtime wires HardwareEnvelope PageCache construction capacity +
        //    read_stream config + live hit-decay + nonzero `/metrics` counters.
        let dir = tempfile::tempdir().expect("paged runtime dir");
        let db_path = dir.path().join("wired.rdb");
        let opts = RedDBOptions::persistent(&db_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);

        {
            let seed = RedDBRuntime::with_options(opts.clone()).expect("seed runtime");
            seed.execute_query("CREATE TABLE items (id INTEGER, payload TEXT)")
                .expect("create table");
            let pad = "x".repeat(1024);
            for i in 0..400i64 {
                seed.execute_query_with_params(
                    "INSERT INTO items (id, payload) VALUES ($1, $2)",
                    &[
                        reddb_types::Value::Integer(i),
                        reddb_types::Value::text(format!("{i:04}-{pad}")),
                    ],
                )
                .expect("insert");
            }
            seed.flush().expect("flush pages to disk");
        }

        let runtime = RedDBRuntime::with_options(opts).expect("cold reopen");
        let store = runtime.db().store();
        let pager = store.pager().expect("native pager");
        let plan = runtime.auto_tuning_plan();

        assert_eq!(
            pager.cache_capacity(),
            plan.page_cache_capacity_pages(HardwareGreedMode::Greedy),
            "PageCache construction capacity must match HardwareEnvelope Greedy ceiling"
        );
        let snap_boot = pager.read_stream_snapshot();
        assert_eq!(
            snap_boot.max_readahead_distance,
            plan.effective_readahead_distance(runtime.hardware_governor().mode()),
            "Pager read_stream ceiling must be wired from HardwareEnvelope at runtime boot"
        );
        assert_eq!(
            snap_boot.effective_combine_pages,
            plan.read_stream_config(
                crate::storage::engine::PAGE_SIZE,
                runtime.hardware_governor().mode(),
            )
            .effective_combine_pages(),
            "Pager combine_distance must be wired from HardwareEnvelope at runtime boot"
        );

        // Cold full table scan over multi-leaf paged B-tree exercises live BTreeCursor ->
        // Pager::prefetch_hint -> ReadStreamPlanner/Executor! (Use a predicate so we
        // walk the paged B-tree leaves rather than taking the O(1) metadata count path.)
        let count1 = runtime
            .execute_query("SELECT COUNT(*) FROM items WHERE id >= 0")
            .expect("cold scan");
        assert_eq!(count1.result.records.len(), 1);

        // Second warm scan hits resident PageCache pages, triggering live hit-decay callback!
        let count2 = runtime
            .execute_query("SELECT COUNT(*) FROM items WHERE id >= 0")
            .expect("warm scan");
        assert_eq!(count2.result.records.len(), 1);

        let mut metrics = String::new();
        render_resource_metrics(&mut metrics, &runtime);
        assert_eq!(
            parse_prometheus_u64(&metrics, "reddb_page_cache_capacity_pages"),
            pager.cache_capacity() as u64
        );
        assert_eq!(
            parse_prometheus_u64(&metrics, "reddb_read_stream_max_readahead_distance_pages"),
            snap_boot.max_readahead_distance as u64
        );
        assert!(metrics.contains("reddb_read_stream_backend_info{backend=\""));
        assert!(
            parse_prometheus_u64(&metrics, "reddb_read_stream_runs_submitted_total") > 0,
            "expected nonzero read_stream runs submitted during multi-leaf paged scan:\n{metrics}"
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_read_stream_pages_prefetched_total") > 0,
            "expected nonzero read_stream pages prefetched during multi-leaf paged scan:\n{metrics}"
        );
        let io_uring_sub =
            parse_prometheus_u64(&metrics, "reddb_read_stream_io_uring_submissions_total");
        let fadvise_hits = parse_prometheus_u64(&metrics, "reddb_read_stream_fadvise_hits_total");
        assert!(
            io_uring_sub + fadvise_hits > 0,
            "expected nonzero io_uring submissions or fadvise hits on /metrics"
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_read_stream_cache_hit_decays_total") > 0,
            "expected nonzero cache_hit_decays on /metrics after warm second scan:\n{metrics}"
        );
        assert!(metrics.contains("reddb_read_stream_current_distance_pages "));
        assert!(metrics.contains("reddb_read_stream_io_uring_completions_total "));
        assert!(metrics.contains("reddb_read_stream_io_uring_fallbacks_total "));
        assert!(metrics.contains("reddb_read_stream_preadv_hits_total "));
    }

    #[test]
    fn runtime_wires_write_governor_scan_rings_pagegive_and_live_metrics() {
        let dir = tempfile::tempdir().expect("wiring3 dir");
        let db_path = dir.path().join("wiring3.rdb");
        let opts = RedDBOptions::persistent(&db_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);

        {
            let seed = RedDBRuntime::with_options(opts.clone()).expect("seed runtime");
            seed.execute_query("CREATE TABLE items (id INTEGER, payload TEXT)")
                .expect("create table");
            let pad = "z".repeat(1024);
            for i in 0..320i64 {
                seed.execute_query_with_params(
                    "INSERT INTO items (id, payload) VALUES ($1, $2)",
                    &[
                        reddb_types::Value::Integer(i),
                        reddb_types::Value::text(format!("{i:04}-{pad}")),
                    ],
                )
                .expect("insert");
            }
            seed.flush().expect("flush pages to disk");
        }

        let runtime = RedDBRuntime::with_options(opts).expect("reopen runtime");

        // Exercise live multi-leaf paged B-tree sequential scan (cold + warm)
        // to drive `BufferAccessStrategy::BulkRead` counters on `/metrics`.
        let _ = runtime
            .execute_query("SELECT COUNT(*) FROM items WHERE id >= 0")
            .expect("cold scan");
        let _ = runtime
            .execute_query("SELECT COUNT(*) FROM items WHERE id >= 0")
            .expect("warm scan");

        // Exercise live L1 BlobCache retarget eviction of a >= 64 KiB blob
        // (same code path invoked by `AllocatorPressure` under `HardwareGovernor`
        // `Yielding` pressure) so `pagegive` runs in production too.
        let blob_cache = runtime.result_blob_cache();
        let big_payload = vec![0x5Au8; 128 * 1024];
        let _ = blob_cache.put(
            "wiring3",
            "large_blob",
            crate::storage::cache::blob::BlobCachePut::new(big_payload),
        );
        blob_cache.retarget_l1(0);

        let mut metrics = String::new();
        render_resource_metrics(&mut metrics, &runtime);

        // 1. Write governor wired into live NativePagerFile writes.
        assert_eq!(
            parse_prometheus_u64(&metrics, "reddb_write_governor_enabled"),
            1
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_write_governor_bytes_recorded_total") > 0,
            "expected nonzero reddb_write_governor_bytes_recorded_total:\n{metrics}"
        );
        assert!(metrics.contains("reddb_write_governor_bytes_kicked_total "));

        // 2. BufferAccessStrategy scan rings wired into live BTreeCursor scans.
        assert_eq!(parse_prometheus_u64(&metrics, "reddb_scan_ring_enabled"), 1);
        assert!(
            parse_prometheus_u64(&metrics, "reddb_scan_ring_bulk_read_reads_total") > 0,
            "expected nonzero reddb_scan_ring_bulk_read_reads_total:\n{metrics}"
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_scan_ring_protected_hot_pages_total") > 0,
            "expected nonzero reddb_scan_ring_protected_hot_pages_total:\n{metrics}"
        );
        assert!(metrics.contains("reddb_scan_ring_bulk_write_pages_total "));
        assert!(metrics.contains("reddb_scan_ring_recycled_pages_total "));

        // 3. PMD-safe pagegive telemetry exported cleanly (and nonzero on Linux).
        assert_eq!(parse_prometheus_u64(&metrics, "reddb_pagegive_enabled"), 1);
        assert!(metrics.contains("reddb_pagegive_calls_total "));
        assert!(metrics.contains("reddb_pagegive_pmd_splits_total "));
        assert!(metrics.contains("reddb_pagegive_bytes_advised_total "));
        #[cfg(target_os = "linux")]
        assert!(
            parse_prometheus_u64(&metrics, "reddb_pagegive_calls_total") > 0,
            "expected nonzero reddb_pagegive_calls_total on Linux:\n{metrics}"
        );
    }

    #[test]
    fn runtime_exports_borrowed_page_and_ts_clock_count_live_metrics() {
        let dir = tempfile::tempdir().expect("live metrics dir");
        let db_path = dir.path().join("live-metrics.rdb");
        let opts = RedDBOptions::persistent(&db_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);

        // 1. Seed a paged table + flush so reopen performs live warm B-tree lookups
        //    through borrowed PageCache::with_page hits.
        {
            let seed = RedDBRuntime::with_options(opts.clone()).expect("seed runtime");
            seed.execute_query("CREATE TABLE kv_items (id INTEGER PRIMARY KEY, val TEXT)")
                .expect("create kv_items");
            for i in 0..200i64 {
                seed.execute_query(&format!(
                    "INSERT INTO kv_items (id, val) VALUES ({i}, 'payload-{i:04}')"
                ))
                .expect("insert kv");
            }
            seed.checkpoint().expect("checkpoint paged table");
        }

        let runtime = RedDBRuntime::with_options(opts).expect("reopen runtime");
        runtime
            .execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");

        // Warm paged primary-key lookups exercise live borrowed PageCache::with_page hits.
        for i in 0..32i64 {
            let _ = runtime
                .execute_query(&format!("SELECT val FROM kv_items WHERE id = {i}"))
                .expect("cold pk lookup");
            let _ = runtime
                .execute_query(&format!("SELECT val FROM kv_items WHERE id = {i}"))
                .expect("warm pk lookup");
        }

        // 2. Seed and seal a columnar hypertable with regular/jittered ticks and run COUNT(*).
        runtime
            .execute_query("CREATE HYPERTABLE metrics_clock TIME_COLUMN ts CHUNK_INTERVAL '1s'")
            .expect("create columnar hypertable");
        const BASE_NS: u64 = 1_700_000_000_000_000_000;
        const PERIOD_NS: u64 = 1_000_000;
        let tuples = (0..128u64)
            .map(|i| {
                let jitter = if i % 2 == 0 { 10i64 } else { -10i64 };
                let ts = (BASE_NS + i * PERIOD_NS).wrapping_add_signed(jitter);
                format!("({ts}, {}.0)", i % 10)
            })
            .collect::<Vec<_>>()
            .join(",");
        runtime
            .execute_query(&format!(
                "INSERT INTO metrics_clock (ts, value) VALUES {tuples}"
            ))
            .expect("insert metrics_clock");
        assert_eq!(
            runtime
                .seal_hypertable_chunks("metrics_clock")
                .expect("seal hypertable"),
            1
        );

        let lo = BASE_NS + 10 * PERIOD_NS;
        let hi = BASE_NS + 90 * PERIOD_NS - 1;
        let res = runtime
            .execute_query(&format!(
                "SELECT COUNT(*) AS n FROM metrics_clock WHERE ts >= {lo} AND ts <= {hi}"
            ))
            .expect("clock count query");
        assert_eq!(
            res.result.records[0].get("n"),
            Some(&reddb_types::Value::Integer(80))
        );

        let mut metrics = String::new();
        render_resource_metrics(&mut metrics, &runtime);

        // Borrowed PageCache hot read hit telemetry on /metrics.
        assert_eq!(
            parse_prometheus_u64(&metrics, "reddb_borrowed_page_enabled"),
            1
        );
        let hits = parse_prometheus_u64(&metrics, "reddb_borrowed_page_hits_total");
        let saved = parse_prometheus_u64(&metrics, "reddb_borrowed_page_bytes_clone_avoided_total");
        assert!(
            hits > 0,
            "expected nonzero reddb_borrowed_page_hits_total on /metrics:\n{metrics}"
        );
        assert!(
            saved >= hits * crate::storage::engine::PAGE_SIZE as u64,
            "expected bytes_clone_avoided_total ({saved}) >= hits ({hits}) * PAGE_SIZE"
        );
        assert!(metrics.contains("reddb_borrowed_page_miss_fallbacks_total "));

        // One-Bit Clock sealed TimeSeries COUNT(*) telemetry on /metrics.
        assert_eq!(
            parse_prometheus_u64(&metrics, "reddb_ts_clock_count_enabled"),
            1
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_ts_clock_count_resolved_total") > 0,
            "expected nonzero reddb_ts_clock_count_resolved_total on /metrics:\n{metrics}"
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_ts_clock_count_proofs_built_total") > 0,
            "expected nonzero reddb_ts_clock_count_proofs_built_total on /metrics:\n{metrics}"
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_ts_clock_count_proof_bytes") > 0,
            "expected nonzero reddb_ts_clock_count_proof_bytes on /metrics:\n{metrics}"
        );
        assert!(metrics.contains("reddb_ts_clock_count_fallback_total "));
        assert!(metrics.contains("reddb_ts_clock_count_proofs_evicted_total "));

        // Independent pressure eviction zeroes proof_bytes and increments proofs_evicted_total.
        let freed = runtime.db().hypertables().evict_clock_proofs();
        assert!(freed > 0);
        let mut metrics_after = String::new();
        render_resource_metrics(&mut metrics_after, &runtime);
        assert_eq!(
            parse_prometheus_u64(&metrics_after, "reddb_ts_clock_count_proof_bytes"),
            0
        );
        assert!(
            parse_prometheus_u64(&metrics_after, "reddb_ts_clock_count_proofs_evicted_total") > 0
        );
    }

    #[test]
    fn runtime_exports_doc_bitmap_cache_live_metrics() {
        let dir = tempfile::tempdir().expect("doc bitmap metrics dir");
        let db_path = dir.path().join("doc-bitmap-metrics.rdb");
        let opts = RedDBOptions::persistent(&db_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);

        {
            let seed = RedDBRuntime::with_options(opts.clone()).expect("seed");
            seed.execute_query("CREATE DOCUMENT docs_metrics")
                .expect("create document");
            for i in 0..160i64 {
                let body = format!(r#"{{"score":{},"region":"sp"}}"#, i % 100);
                seed.execute_query(&format!(
                    "INSERT INTO docs_metrics DOCUMENT VALUES ({body})"
                ))
                .expect("insert doc");
            }
            seed.checkpoint().expect("checkpoint docs_metrics");
        }

        let runtime = RedDBRuntime::with_options(opts).expect("reopen");
        runtime
            .execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");

        // 1st query: passive repeat gate; 2nd: learn; 3rd: live bit-slice hit!
        for _ in 0..3 {
            let res = runtime
                .execute_query("SELECT COUNT(*) AS n FROM docs_metrics WHERE score < 5")
                .expect("count docs");
            assert_eq!(
                res.result.records[0].get("n"),
                Some(&reddb_types::Value::Integer(10))
            );
        }

        let mut metrics = String::new();
        render_resource_metrics(&mut metrics, &runtime);
        assert_eq!(
            parse_prometheus_u64(&metrics, "reddb_doc_bitmap_enabled"),
            1
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_doc_bitmap_bytes") > 0,
            "expected nonzero reddb_doc_bitmap_bytes:\n{metrics}"
        );
        assert!(parse_prometheus_u64(&metrics, "reddb_doc_bitmap_entries") >= 1);
        assert!(parse_prometheus_u64(&metrics, "reddb_doc_bitmap_learns_total") > 0);
        assert!(parse_prometheus_u64(&metrics, "reddb_doc_bitmap_hits_total") > 0);
        assert!(parse_prometheus_u64(&metrics, "reddb_doc_bitmap_rows_skipped_total") > 0);
        assert!(metrics.contains("reddb_doc_bitmap_pages_skipped_total "));
        assert!(metrics.contains("reddb_doc_bitmap_dense_fallbacks_total "));
        assert!(metrics.contains("reddb_doc_bitmap_evictions_total "));

        // Pressure shed drops retained bytes cleanly on /metrics.
        let freed = runtime.db().shed_doc_bitmap_cache_under_pressure(1);
        assert!(freed > 0);
        let mut after = String::new();
        render_resource_metrics(&mut after, &runtime);
        assert_eq!(parse_prometheus_u64(&after, "reddb_doc_bitmap_bytes"), 0);
        assert_eq!(parse_prometheus_u64(&after, "reddb_doc_bitmap_entries"), 0);
        assert!(parse_prometheus_u64(&after, "reddb_doc_bitmap_evictions_total") > 0);
    }

    #[test]
    fn runtime_exports_vector_sq8_and_simd_live_metrics() {
        let _lock = crate::storage::engine::vector_sq8::vector_sq8_override_lock();
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_memory_budget(64 * 1024 * 1024),
        )
        .expect("runtime");
        runtime
            .execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        runtime
            .execute_query("CREATE VECTOR vec_metrics DIM 32 METRIC cosine")
            .expect("create vector collection");

        for i in 0..80usize {
            let vals: Vec<String> = (0..32)
                .map(|d| format!("{:.4}", (((i * 17 + d * 13) % 41) as f32) / 20.0 - 1.0))
                .collect();
            runtime
                .execute_query(&format!(
                    "INSERT INTO vec_metrics VECTOR (embedding, content) VALUES ([{}], 'v_{i}')",
                    vals.join(", ")
                ))
                .expect("insert vector");
        }

        let qvals: Vec<String> = (0..32)
            .map(|d| format!("{:.4}", (((7 * 17 + d * 13) % 41) as f32) / 20.0 - 1.0))
            .collect();
        let search_sql = format!(
            "VECTOR SEARCH vec_metrics SIMILAR TO [{}] LIMIT 5",
            qvals.join(", ")
        );
        // 1st query builds SQ8 inline; 2nd query hits 4-way tiled SQ8 + exact-bound pruning!
        for _ in 0..2 {
            let res = runtime.execute_query(&search_sql).expect("vector search");
            assert_eq!(res.result.records.len(), 5);
        }

        let mut metrics = String::new();
        render_resource_metrics(&mut metrics, &runtime);
        let expected_kernel = format!(
            "reddb_vector_simd_kernel_info{{kernel=\"{}\"}} 1",
            crate::storage::engine::simd_distance::simd_level().as_str()
        );
        assert!(
            metrics.contains(&expected_kernel),
            "expected `{expected_kernel}` in /metrics:\n{metrics}"
        );
        assert_eq!(
            parse_prometheus_u64(&metrics, "reddb_vector_sq8_enabled"),
            1
        );
        assert!(parse_prometheus_u64(&metrics, "reddb_vector_sq8_bytes") > 0);
        assert_eq!(
            parse_prometheus_u64(&metrics, "reddb_vector_sq8_entries"),
            1
        );
        assert_eq!(
            parse_prometheus_u64(&metrics, "reddb_vector_sq8_vectors"),
            80
        );
        assert!(parse_prometheus_u64(&metrics, "reddb_vector_sq8_builds_total") > 0);
        assert!(parse_prometheus_u64(&metrics, "reddb_vector_sq8_hits_total") > 0);
        assert!(parse_prometheus_u64(&metrics, "reddb_vector_sq8_candidates_pruned_total") > 0);
        assert!(parse_prometheus_u64(&metrics, "reddb_vector_sq8_exact_reranks_total") > 0);

        // Pressure shed drops SQ8 retained bytes cleanly to 0 on /metrics.
        let freed = runtime.db().shed_vector_sq8_cache_under_pressure(1);
        assert!(freed > 0);
        let mut after = String::new();
        render_resource_metrics(&mut after, &runtime);
        assert_eq!(parse_prometheus_u64(&after, "reddb_vector_sq8_bytes"), 0);
        assert_eq!(parse_prometheus_u64(&after, "reddb_vector_sq8_entries"), 0);
        assert_eq!(parse_prometheus_u64(&after, "reddb_vector_sq8_vectors"), 0);
        assert!(parse_prometheus_u64(&after, "reddb_vector_sq8_evictions_total") > 0);
    }

    #[test]
    fn runtime_exports_warmup_manifest_live_metrics() {
        let _lock = crate::storage::engine::pager_warmup::warmup_manifest_override_lock();
        let dir = tempfile::tempdir().expect("warmup metrics dir");
        let db_path = dir.path().join("serverless-metrics.rdb");
        let opts = RedDBOptions::persistent(&db_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);

        let before = crate::storage::engine::pager_warmup::warmup_manifest_stats_snapshot();
        {
            let seed = RedDBRuntime::with_options(opts.clone()).expect("seed runtime");
            seed.execute_query("CREATE TABLE warmup_items (id INT, val TEXT)")
                .expect("create table");
            for i in 0..120i64 {
                seed.execute_query(&format!(
                    "INSERT INTO warmup_items (id, val) VALUES ({i}, 'payload_{i}')"
                ))
                .expect("insert row");
            }
            seed.checkpoint().expect("checkpoint warmup_items");
            // Warm read so SIEVE marks pages hot before graceful drop persists the manifest.
            let res = seed
                .execute_query("SELECT COUNT(*) AS n FROM warmup_items")
                .expect("warm query");
            assert_eq!(
                res.result.records[0].get("n"),
                Some(&reddb_types::Value::Integer(120))
            );
        }
        assert!(
            crate::storage::engine::pager_warmup::warmup_manifest_path(&db_path).exists(),
            "graceful shutdown must persist <db>.warmup manifest"
        );

        let runtime = RedDBRuntime::with_options(opts).expect("cold reopen runtime");
        let res = runtime
            .execute_query("SELECT COUNT(*) AS n FROM warmup_items")
            .expect("cold query");
        assert_eq!(
            res.result.records[0].get("n"),
            Some(&reddb_types::Value::Integer(120))
        );

        let mut metrics = String::new();
        render_resource_metrics(&mut metrics, &runtime);
        assert_eq!(
            parse_prometheus_u64(&metrics, "reddb_warmup_manifest_enabled"),
            1
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_warmup_manifest_saves_total")
                > before.saves_total,
            "expected warmup manifest saves_total to increment:\n{metrics}"
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_warmup_manifest_loads_total")
                > before.loads_total,
            "expected warmup manifest loads_total to increment on cold open:\n{metrics}"
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_warmup_manifest_pages_prewarmed_total")
                > before.pages_prewarmed_total,
            "expected nonzero pages pre-warmed on cold open:\n{metrics}"
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_warmup_manifest_bytes_prewarmed_total")
                > before.bytes_prewarmed_total,
            "expected nonzero bytes pre-warmed on cold open:\n{metrics}"
        );
        assert!(metrics.contains("reddb_warmup_manifest_corrupt_fallbacks_total "));
        assert!(metrics.contains("reddb_warmup_manifest_last_prewarm_microseconds "));
    }

    #[test]
    fn runtime_exports_geo_envelope_and_h3_reuse_live_metrics() {
        let _doc_lock = crate::storage::doc_bitmap_cache::doc_bitmap_override_lock();
        let _geo_lock = crate::storage::geo_envelope::geo_envelope_override_lock();
        let dir = tempfile::tempdir().expect("geo envelope metrics dir");
        let db_path = dir.path().join("geo-envelope-metrics.rdb");
        let opts = RedDBOptions::persistent(&db_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);

        let cell_nw = crate::geo::h3::lat_lng_to_cell(-23.40, -46.80, 7);
        let cell_ne = crate::geo::h3::lat_lng_to_cell(-23.42, -46.47, 7);
        let pad = "g".repeat(320);

        {
            let seed = RedDBRuntime::with_options(opts.clone()).expect("seed runtime");
            seed.execute_query("CREATE DOCUMENT geo_metrics")
                .expect("create geo_metrics");
            for i in 0..320usize {
                let (lat, lon, h3_cell) = if i < 300 {
                    (-23.40, -46.80, cell_nw)
                } else {
                    (-23.42, -46.47, cell_ne)
                };
                let body = format!(
                    r#"{{"loc":{{"lat":{lat},"lon":{lon}}},"h3_r7":{h3_cell},"pad":"{pad}_{i}"}}"#
                );
                seed.execute_query(&format!("INSERT INTO geo_metrics DOCUMENT VALUES ({body})"))
                    .expect("insert geo doc");
            }
            seed.checkpoint().expect("checkpoint geo_metrics");
        }

        let runtime = RedDBRuntime::with_options(opts).expect("reopen geo_metrics");
        runtime
            .execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");

        let before = crate::storage::geo_envelope::geo_envelope_stats_snapshot();
        // Exercise lazy 8-sided envelope build + probe.
        for _ in 0..3 {
            let res = runtime
                .execute_query(
                    "SELECT COUNT(*) AS n FROM geo_metrics WHERE GEO_WITHIN(loc, POLYGON((-23.44 -46.49), (-23.41 -46.49), (-23.41 -46.46), (-23.44 -46.46)))",
                )
                .expect("geo within count");
            assert_eq!(
                res.result.records[0].get("n"),
                Some(&reddb_types::Value::Integer(20))
            );
        }
        // Exercise hollow/non-selective fallback.
        let all = runtime
            .execute_query(
                "SELECT COUNT(*) AS n FROM geo_metrics WHERE GEO_WITHIN(loc, POLYGON((-24.0 -47.0), (-23.0 -47.0), (-23.0 -46.0), (-24.0 -46.0)))",
            )
            .expect("geo all count");
        assert_eq!(
            all.result.records[0].get("n"),
            Some(&reddb_types::Value::Integer(320))
        );
        // Exercise stored H3 cell Bloom reuse.
        let h3_sql = format!("SELECT COUNT(*) AS n FROM geo_metrics WHERE h3_r7 = {cell_ne}");
        for _ in 0..3 {
            let res = runtime.execute_query(&h3_sql).expect("h3 cell count");
            assert_eq!(
                res.result.records[0].get("n"),
                Some(&reddb_types::Value::Integer(20))
            );
        }

        let mut metrics = String::new();
        render_resource_metrics(&mut metrics, &runtime);
        assert_eq!(
            parse_prometheus_u64(&metrics, "reddb_geo_envelope_enabled"),
            1
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_geo_envelope_envelopes_built_total")
                > before.envelopes_built_total
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_geo_envelope_probes_total") > before.probes_total
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_geo_envelope_pages_pruned_total")
                > before.pages_pruned_total
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_geo_envelope_rows_pruned_total")
                > before.rows_pruned_total
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_geo_envelope_h3_reuses_total")
                > before.h3_reuses_total
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_geo_envelope_h3_pages_pruned_total")
                > before.h3_pages_pruned_total
        );
        assert!(
            parse_prometheus_u64(&metrics, "reddb_geo_envelope_hollow_fallbacks_total")
                > before.hollow_fallbacks_total
        );
    }
}
