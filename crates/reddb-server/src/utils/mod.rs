pub(crate) mod cgroup_cpu;
pub(crate) mod cgroup_memory;
pub mod env_secret;
pub mod file_mode;
pub mod hardware_envelope;
pub mod hardware_governor;
pub mod hex;
pub mod json;
pub mod oom_rescue;
pub mod time;

pub(crate) use env_secret::{
    check_protecting_switches, check_secret_files, empty_admin_token_setting, guarding_secret,
    secret_from_env,
};
pub use env_secret::{conflicting_secret_env, env_with_file_fallback};
pub use hardware_envelope::{
    apply_background_thread_priority, AutoTuningPlan, CpuQuotaSource, HardwareEnvelope,
    MorselExecutionPlan, StorageHardwareProbe, StorageTier, HTAP_DEFAULT_MORSEL_ROWS,
    HTAP_MAX_MORSEL_ROWS, HTAP_MAX_PARALLEL_WORKERS, HTAP_MIN_PARALLEL_ROWS,
};
pub use hardware_governor::{
    BottleneckHint, HardwareGovernor, HardwareGovernorPosture, HardwareGovernorSnapshot,
    HardwareGreedMode,
};
pub use hex::{to_hex, to_hex_prefix};
pub use oom_rescue::{
    check_current_statement_not_condemned, condemn_current_statement, global_oom_rescue,
    install_statement_condemnation, is_current_statement_condemned, OomRescue, OomRescueSnapshot,
    StatementCondemnationGuard, StatementCondemnationToken,
};
pub use time::{now_unix_millis, now_unix_nanos, now_unix_secs};

/// Stack for a background thread that runs checkpoints, backups or queries, or
/// that applies the records of a primary.
/// They can need more than Rust's 2 MiB default, and an overflow aborts the
/// server.
pub(crate) const BACKGROUND_THREAD_STACK_BYTES: usize = 8 * 1024 * 1024;
