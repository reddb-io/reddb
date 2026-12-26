//! Resolution of the HTTP admission and execution knobs.
//!
//! The values are configurable through the standard precedence chain
//! used elsewhere in the boot path:
//!
//!   flag > red.config > env > built-in default
//!
//! Built-in defaults preserve the existing request envelope and add a
//! CPU-sized synchronous execution bound:
//!   - max_handlers      = (2 * num_cpus).clamp(8, 256)
//!   - execution_workers = num_cpus, clamped to max_handlers
//!   - handler_timeout   = 30_000 ms
//!   - retry_after_secs  = 5
//!   - max_inflight_per_principal = min(64, max_handlers - 1)
//!     (issue #934; 0 disables; one slot is reserved when possible)
//!
//! Each knob is validated at parse time and at resolution time so a
//! stale red.config value cannot corrupt the running server.

/// Lower bound for `handler_timeout_ms`. Anything below this is so
/// short the deadline trips on healthy requests; we reject the value.
pub const MIN_HANDLER_TIMEOUT_MS: u64 = 100;
/// Inclusive bounds for `retry_after_secs`. Below 1s means clients
/// hammer the server; above 30s means a transient overload looks like
/// a permanent outage to load balancers.
pub const MIN_RETRY_AFTER_SECS: u64 = 1;
pub const MAX_RETRY_AFTER_SECS: u64 = 30;

/// Built-in default for `max_handlers`. Matches
/// `HttpConnectionLimiter::with_default_cap`.
pub fn default_max_handlers() -> usize {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    (2 * cores).clamp(8, 256)
}

/// Synchronous engine calls are CPU/storage work, not connection work. Keep
/// their default parallelism tied to the CPU budget while the larger
/// `max_handlers` allowance becomes the bounded wait envelope.
pub fn default_execution_workers() -> usize {
    std::thread::available_parallelism()
        .map(|parallelism| parallelism.get())
        .unwrap_or(1)
}

pub const DEFAULT_HANDLER_TIMEOUT_MS: u64 = 30_000;
pub const DEFAULT_RETRY_AFTER_SECS: u64 = 5;

/// Built-in default for `max_inflight_per_principal` (issue #934). Bounds
/// any single principal's concurrent in-flight requests at the async edge so
/// one caller can't drain the whole global handler cap and starve the rest.
/// `0` disables the per-principal cap entirely; a single-tenant deployment
/// can set it there to pay nothing. The effective default is clamped below
/// the global handler envelope when possible so even a one-CPU server keeps
/// one request slot available for another principal.
pub const DEFAULT_MAX_INFLIGHT_PER_PRINCIPAL: usize = 64;

fn default_max_inflight_per_principal(max_handlers: usize) -> usize {
    DEFAULT_MAX_INFLIGHT_PER_PRINCIPAL.min(max_handlers.saturating_sub(1).max(1))
}

/// Validate a `max_handlers` candidate from any source. Returns the
/// value unchanged on success.
pub fn validate_max_handlers(value: usize) -> Result<usize, String> {
    if value == 0 {
        return Err("http max_handlers must be >= 1".to_string());
    }
    Ok(value)
}

pub fn validate_execution_workers(value: usize) -> Result<usize, String> {
    if value == 0 {
        return Err("http execution_workers must be >= 1".to_string());
    }
    Ok(value)
}

/// Validate a `max_inflight_per_principal` candidate (issue #934). Every
/// `usize` is acceptable: a positive value caps each principal's concurrent
/// in-flight requests, and `0` disables the per-principal cap. Present for
/// symmetry with the other knobs so the CLI parser can run all four through
/// the same validated-parse helper.
pub fn validate_max_inflight_per_principal(value: usize) -> Result<usize, String> {
    Ok(value)
}

pub fn validate_handler_timeout_ms(value: u64) -> Result<u64, String> {
    if value < MIN_HANDLER_TIMEOUT_MS {
        return Err(format!(
            "http handler_timeout_ms must be >= {MIN_HANDLER_TIMEOUT_MS}"
        ));
    }
    Ok(value)
}

pub fn validate_retry_after_secs(value: u64) -> Result<u64, String> {
    if !(MIN_RETRY_AFTER_SECS..=MAX_RETRY_AFTER_SECS).contains(&value) {
        return Err(format!(
            "http retry_after_secs must be in [{MIN_RETRY_AFTER_SECS}, {MAX_RETRY_AFTER_SECS}]"
        ));
    }
    Ok(value)
}

/// CLI-layer input. Each pair holds the already-validated value coming
/// from a flag and from an env var, respectively. The resolver applies
/// the `flag > red.config > env > default` precedence using these
/// inputs plus a config-store lookup.
#[derive(Debug, Default, Clone)]
pub struct HttpLimitsCliInput {
    pub max_handlers_flag: Option<usize>,
    pub max_handlers_env: Option<usize>,
    pub execution_workers_flag: Option<usize>,
    pub execution_workers_env: Option<usize>,
    pub handler_timeout_ms_flag: Option<u64>,
    pub handler_timeout_ms_env: Option<u64>,
    pub retry_after_secs_flag: Option<u64>,
    pub retry_after_secs_env: Option<u64>,
    pub max_inflight_per_principal_flag: Option<usize>,
    pub max_inflight_per_principal_env: Option<usize>,
}

/// Resolved values after applying the full precedence chain. Stamped
/// into both the `RedDBServer` and the startup log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpLimitsResolved {
    pub max_handlers: usize,
    /// Maximum synchronous engine calls running concurrently. Values from
    /// configuration are clamped to `max_handlers`, which is the outer
    /// admitted-request envelope.
    pub execution_workers: usize,
    /// More calls beside `execution_workers`, for short writes over RedWire
    /// only. `0` when `execution_workers` was set by hand: then that number is
    /// the whole limit.
    pub write_workers: usize,
    pub handler_timeout_ms: u64,
    pub retry_after_secs: u64,
    /// Per-principal concurrent in-flight cap (issue #934). `0` disables.
    pub max_inflight_per_principal: usize,
}

impl HttpLimitsResolved {
    pub fn builtin_defaults() -> Self {
        let max_handlers = default_max_handlers();
        Self {
            max_handlers,
            execution_workers: default_execution_workers().min(max_handlers),
            write_workers: 0,
            handler_timeout_ms: DEFAULT_HANDLER_TIMEOUT_MS,
            retry_after_secs: DEFAULT_RETRY_AFTER_SECS,
            max_inflight_per_principal: default_max_inflight_per_principal(max_handlers),
        }
    }

    /// Derive HTTP admission and synchronous execution defaults from the
    /// boot-time [`crate::utils::AutoTuningPlan`] (B-30).
    ///
    /// Keeps `ExecutionAdmission` and `HttpConnectionLimiter` aligned with
    /// the cgroup-aware `HardwareEnvelope` instead of falling back to raw
    /// `available_parallelism()`, which capped 4-core nodes at 4 active / 4
    /// queued slots and rejected 8-worker bursts with `execution_queue_full`.
    pub fn from_tuning_plan(plan: &crate::utils::AutoTuningPlan) -> Self {
        let max_handlers = plan.http_max_handlers.max(1);
        let execution_workers = plan.io_execution_workers.max(1).min(max_handlers);
        Self {
            max_handlers,
            execution_workers,
            write_workers: plan
                .write_execution_workers
                .min(max_handlers - execution_workers),
            handler_timeout_ms: DEFAULT_HANDLER_TIMEOUT_MS,
            retry_after_secs: DEFAULT_RETRY_AFTER_SECS,
            max_inflight_per_principal: default_max_inflight_per_principal(max_handlers),
        }
    }
}

/// Apply the `flag > red.config > env > default` chain using static host
/// defaults.
///
/// `config_lookup` is a closure so this function is independent of the
/// runtime/config-store type — keeps the resolver pure and testable.
/// Each lookup returns the raw text value stored under the given key,
/// matching how `set_config_tree` persists scalars.
pub fn resolve_http_limits<F>(input: &HttpLimitsCliInput, config_lookup: F) -> HttpLimitsResolved
where
    F: Fn(&str) -> Option<String>,
{
    resolve_http_limits_with_defaults(input, HttpLimitsResolved::builtin_defaults(), config_lookup)
}

/// Apply the `flag > red.config > env > auto_tuning_plan` chain so servers
/// inherit hardware-probed defaults unless explicitly overridden by operators.
pub fn resolve_http_limits_with_plan<F>(
    input: &HttpLimitsCliInput,
    plan: &crate::utils::AutoTuningPlan,
    config_lookup: F,
) -> HttpLimitsResolved
where
    F: Fn(&str) -> Option<String>,
{
    resolve_http_limits_with_defaults(
        input,
        HttpLimitsResolved::from_tuning_plan(plan),
        config_lookup,
    )
}

fn resolve_http_limits_with_defaults<F>(
    input: &HttpLimitsCliInput,
    defaults: HttpLimitsResolved,
    config_lookup: F,
) -> HttpLimitsResolved
where
    F: Fn(&str) -> Option<String>,
{
    let max_handlers = input
        .max_handlers_flag
        .or_else(|| {
            config_lookup("http.max_handlers")
                .and_then(|raw| raw.parse::<usize>().ok())
                .and_then(|v| validate_max_handlers(v).ok())
        })
        .or(input.max_handlers_env)
        .unwrap_or(defaults.max_handlers);

    let set_execution_workers = input
        .execution_workers_flag
        .or_else(|| {
            config_lookup("http.execution_workers")
                .and_then(|raw| raw.parse::<usize>().ok())
                .and_then(|value| validate_execution_workers(value).ok())
        })
        .or(input.execution_workers_env);
    let execution_workers = set_execution_workers
        .unwrap_or(defaults.execution_workers)
        .min(max_handlers);
    let write_workers = match set_execution_workers {
        Some(_) => 0,
        None => defaults.write_workers.min(max_handlers - execution_workers),
    };

    let handler_timeout_ms = input
        .handler_timeout_ms_flag
        .or_else(|| {
            config_lookup("http.handler_timeout_ms")
                .and_then(|raw| raw.parse::<u64>().ok())
                .and_then(|v| validate_handler_timeout_ms(v).ok())
        })
        .or(input.handler_timeout_ms_env)
        .unwrap_or(defaults.handler_timeout_ms);

    let retry_after_secs = input
        .retry_after_secs_flag
        .or_else(|| {
            config_lookup("http.retry_after_secs")
                .and_then(|raw| raw.parse::<u64>().ok())
                .and_then(|v| validate_retry_after_secs(v).ok())
        })
        .or(input.retry_after_secs_env)
        .unwrap_or(defaults.retry_after_secs);

    let max_inflight_per_principal = input
        .max_inflight_per_principal_flag
        .or_else(|| {
            config_lookup("http.max_inflight_per_principal")
                .and_then(|raw| raw.parse::<usize>().ok())
                .and_then(|v| validate_max_inflight_per_principal(v).ok())
        })
        .or(input.max_inflight_per_principal_env)
        .unwrap_or_else(|| default_max_inflight_per_principal(max_handlers));

    HttpLimitsResolved {
        max_handlers,
        execution_workers,
        write_workers,
        handler_timeout_ms,
        retry_after_secs,
        max_inflight_per_principal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn no_config() -> impl Fn(&str) -> Option<String> {
        |_| None
    }

    fn map_lookup(map: HashMap<&'static str, &'static str>) -> impl Fn(&str) -> Option<String> {
        move |key| map.get(key).map(|v| v.to_string())
    }

    #[test]
    fn defaults_when_nothing_set() {
        let resolved = resolve_http_limits(&HttpLimitsCliInput::default(), no_config());
        assert_eq!(resolved, HttpLimitsResolved::builtin_defaults());
    }

    #[test]
    fn flag_wins_over_env_and_default() {
        let input = HttpLimitsCliInput {
            max_handlers_flag: Some(16),
            max_handlers_env: Some(99),
            execution_workers_flag: Some(4),
            execution_workers_env: Some(12),
            handler_timeout_ms_flag: Some(5_000),
            handler_timeout_ms_env: Some(7_000),
            retry_after_secs_flag: Some(3),
            retry_after_secs_env: Some(7),
            ..Default::default()
        };
        let resolved = resolve_http_limits(&input, no_config());
        assert_eq!(resolved.max_handlers, 16);
        assert_eq!(resolved.execution_workers, 4);
        assert_eq!(resolved.handler_timeout_ms, 5_000);
        assert_eq!(resolved.retry_after_secs, 3);
    }

    #[test]
    fn flag_wins_over_canonical_config() {
        let input = HttpLimitsCliInput {
            max_handlers_flag: Some(16),
            execution_workers_flag: Some(4),
            handler_timeout_ms_flag: Some(5_000),
            retry_after_secs_flag: Some(3),
            ..Default::default()
        };
        let lookup = map_lookup(HashMap::from([
            ("http.max_handlers", "64"),
            ("http.execution_workers", "32"),
            ("http.handler_timeout_ms", "9000"),
            ("http.retry_after_secs", "9"),
        ]));
        let resolved = resolve_http_limits(&input, lookup);
        assert_eq!(resolved.max_handlers, 16);
        assert_eq!(resolved.execution_workers, 4);
        assert_eq!(resolved.handler_timeout_ms, 5_000);
        assert_eq!(resolved.retry_after_secs, 3);
    }

    #[test]
    fn canonical_config_wins_over_env() {
        let input = HttpLimitsCliInput {
            max_handlers_env: Some(99),
            execution_workers_env: Some(12),
            handler_timeout_ms_env: Some(7_000),
            retry_after_secs_env: Some(7),
            ..Default::default()
        };
        let lookup = map_lookup(HashMap::from([
            ("http.max_handlers", "64"),
            ("http.execution_workers", "8"),
            ("http.handler_timeout_ms", "9000"),
            ("http.retry_after_secs", "9"),
        ]));
        let resolved = resolve_http_limits(&input, lookup);
        assert_eq!(resolved.max_handlers, 64);
        assert_eq!(resolved.execution_workers, 8);
        assert_eq!(resolved.handler_timeout_ms, 9_000);
        assert_eq!(resolved.retry_after_secs, 9);
    }

    #[test]
    fn env_wins_over_default() {
        let input = HttpLimitsCliInput {
            max_handlers_env: Some(11),
            execution_workers_env: Some(3),
            handler_timeout_ms_env: Some(1_500),
            retry_after_secs_env: Some(2),
            ..Default::default()
        };
        let resolved = resolve_http_limits(&input, no_config());
        assert_eq!(resolved.max_handlers, 11);
        assert_eq!(resolved.execution_workers, 3);
        assert_eq!(resolved.handler_timeout_ms, 1_500);
        assert_eq!(resolved.retry_after_secs, 2);
    }

    #[test]
    fn invalid_canonical_config_is_ignored_in_favor_of_lower_layers() {
        // Garbage in red.config — must not break boot. Env value wins;
        // if env is absent, default wins.
        let input = HttpLimitsCliInput {
            max_handlers_env: Some(11),
            ..Default::default()
        };
        let lookup = map_lookup(HashMap::from([
            ("http.max_handlers", "0"),        // rejected by validate
            ("http.execution_workers", "0"),   // rejected by validate
            ("http.handler_timeout_ms", "5"),  // rejected by validate
            ("http.retry_after_secs", "9999"), // rejected by validate
        ]));
        let resolved = resolve_http_limits(&input, lookup);
        // max_handlers: red.config invalid -> env (11)
        assert_eq!(resolved.max_handlers, 11);
        assert_eq!(
            resolved.execution_workers,
            HttpLimitsResolved::builtin_defaults()
                .execution_workers
                .min(11)
        );
        // handler_timeout_ms: red.config invalid, no env -> default
        assert_eq!(resolved.handler_timeout_ms, DEFAULT_HANDLER_TIMEOUT_MS);
        // retry_after_secs: red.config invalid, no env -> default
        assert_eq!(resolved.retry_after_secs, DEFAULT_RETRY_AFTER_SECS);
    }

    #[test]
    fn validators_reject_zero_equivalent_values() {
        assert!(validate_max_handlers(0).is_err());
        assert!(validate_max_handlers(1).is_ok());

        assert!(validate_execution_workers(0).is_err());
        assert!(validate_execution_workers(1).is_ok());

        assert!(validate_handler_timeout_ms(0).is_err());
        assert!(validate_handler_timeout_ms(MIN_HANDLER_TIMEOUT_MS - 1).is_err());
        assert!(validate_handler_timeout_ms(MIN_HANDLER_TIMEOUT_MS).is_ok());

        assert!(validate_retry_after_secs(0).is_err());
        assert!(validate_retry_after_secs(MIN_RETRY_AFTER_SECS).is_ok());
        assert!(validate_retry_after_secs(MAX_RETRY_AFTER_SECS).is_ok());
        assert!(validate_retry_after_secs(MAX_RETRY_AFTER_SECS + 1).is_err());
    }

    #[test]
    fn default_max_handlers_in_bounds() {
        let cap = default_max_handlers();
        assert!((8..=256).contains(&cap));
    }

    #[test]
    fn execution_workers_are_positive_and_never_exceed_handler_envelope() {
        let defaults = HttpLimitsResolved::builtin_defaults();
        assert!(defaults.execution_workers >= 1);
        assert!(defaults.execution_workers <= defaults.max_handlers);

        let input = HttpLimitsCliInput {
            max_handlers_flag: Some(2),
            execution_workers_flag: Some(16),
            ..Default::default()
        };
        assert_eq!(
            resolve_http_limits(&input, no_config()).execution_workers,
            2
        );
    }

    #[test]
    fn max_inflight_per_principal_follows_precedence_chain() {
        // default
        let resolved = resolve_http_limits(&HttpLimitsCliInput::default(), no_config());
        assert_eq!(
            resolved.max_inflight_per_principal,
            default_max_inflight_per_principal(resolved.max_handlers)
        );

        let input = HttpLimitsCliInput {
            max_handlers_flag: Some(2),
            ..Default::default()
        };
        assert_eq!(
            resolve_http_limits(&input, no_config()).max_inflight_per_principal,
            1
        );

        // env over default
        let input = HttpLimitsCliInput {
            max_inflight_per_principal_env: Some(17),
            ..Default::default()
        };
        assert_eq!(
            resolve_http_limits(&input, no_config()).max_inflight_per_principal,
            17
        );

        // red.config over env
        let input = HttpLimitsCliInput {
            max_inflight_per_principal_env: Some(17),
            ..Default::default()
        };
        let lookup = map_lookup(HashMap::from([("http.max_inflight_per_principal", "9")]));
        assert_eq!(
            resolve_http_limits(&input, lookup).max_inflight_per_principal,
            9
        );

        // flag over everything
        let input = HttpLimitsCliInput {
            max_inflight_per_principal_flag: Some(3),
            max_inflight_per_principal_env: Some(17),
            ..Default::default()
        };
        let lookup = map_lookup(HashMap::from([("http.max_inflight_per_principal", "9")]));
        assert_eq!(
            resolve_http_limits(&input, lookup).max_inflight_per_principal,
            3
        );
    }

    #[test]
    fn max_inflight_per_principal_zero_disables_and_is_honored() {
        // 0 is a legal value (disables the per-principal cap) and must
        // survive the resolve chain rather than being treated as unset.
        let lookup = map_lookup(HashMap::from([("http.max_inflight_per_principal", "0")]));
        assert_eq!(
            resolve_http_limits(&HttpLimitsCliInput::default(), lookup).max_inflight_per_principal,
            0
        );
        assert!(validate_max_inflight_per_principal(0).is_ok());
    }

    #[test]
    fn b30_resolve_http_limits_with_plan_uses_autotune_defaults_and_honors_overrides() {
        let storage = reddb_file::fs_probe::StorageHardwareProbe {
            fs: reddb_file::fs_probe::FsProfile::from_linux_magic(0xEF53, 4096),
            tier: reddb_file::fs_probe::StorageTier::SdOrNetwork,
            baseline_fsync_us: 1_500,
            hw_queues: 1,
            available_disk_bytes: 32 * 1024 * 1024 * 1024,
        };
        let env = crate::utils::HardwareEnvelope::from_parts(
            4.0,
            crate::utils::CpuQuotaSource::Host,
            4,
            crate::storage::memory_budget::MemoryBudget {
                resolved_bytes: 2 * 1024 * 1024 * 1024,
                source: crate::storage::memory_budget::MemoryBudgetSource::CgroupV2,
            },
            storage,
        );
        let plan = env.derive_tuning_plan(crate::storage::profile::DeployProfile::Embedded);

        let resolved =
            resolve_http_limits_with_plan(&HttpLimitsCliInput::default(), &plan, no_config());
        assert_eq!(resolved.max_handlers, plan.http_max_handlers);
        assert_eq!(
            resolved.execution_workers,
            plan.io_execution_workers.min(plan.http_max_handlers)
        );
        assert!(
            resolved.execution_workers >= 16,
            "4-core node should comfortably admit 8+ concurrent clients without execution_queue_full, got {}",
            resolved.execution_workers
        );
        assert!(resolved.max_handlers > resolved.execution_workers);
        assert_eq!(resolved.write_workers, 96);

        // Whoever sets the number of calls gets that number, also for writes.
        let set = HttpLimitsCliInput {
            execution_workers_flag: Some(32),
            ..Default::default()
        };
        let from_env = HttpLimitsCliInput {
            execution_workers_env: Some(32),
            ..Default::default()
        };
        let from_config = map_lookup(HashMap::from([("http.execution_workers", "32")]));
        for resolved in [
            resolve_http_limits_with_plan(&set, &plan, no_config()),
            resolve_http_limits_with_plan(&from_env, &plan, no_config()),
            resolve_http_limits_with_plan(&HttpLimitsCliInput::default(), &plan, from_config),
        ] {
            assert_eq!(
                (resolved.execution_workers, resolved.write_workers),
                (32, 0)
            );
        }
        // All calls together stay within the handlers.
        let few_handlers = HttpLimitsCliInput {
            max_handlers_flag: Some(40),
            ..Default::default()
        };
        let resolved = resolve_http_limits_with_plan(&few_handlers, &plan, no_config());
        assert_eq!(
            (resolved.execution_workers, resolved.write_workers),
            (32, 8)
        );

        // Explicit CLI flags still take precedence over AutoTuningPlan defaults.
        let overridden = resolve_http_limits_with_plan(
            &HttpLimitsCliInput {
                max_handlers_flag: Some(24),
                execution_workers_flag: Some(12),
                ..Default::default()
            },
            &plan,
            no_config(),
        );
        assert_eq!(overridden.max_handlers, 24);
        assert_eq!(overridden.execution_workers, 12);
    }
}
