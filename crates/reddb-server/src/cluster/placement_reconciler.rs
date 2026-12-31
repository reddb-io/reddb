#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::BTreeMap;
use std::fmt;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use super::placement_advisor::{
    AdvisorAction, AdvisorRecommendation, RangePlacementState, RangePolicyConstraint,
};
use super::placement_apply::{
    PlacementApplyActionOutcome, PlacementApplyReport, PlacementApplyRequest,
    MAX_APPLY_MOVES_LIMIT, MAX_APPLY_SPLITS_LIMIT,
};

pub const ENV_AUTONOMOUS_PLACEMENT_ENABLED: &str = "REDDB_CLUSTER_AUTONOMOUS_PLACEMENT";
pub const ENV_AUTONOMOUS_PLACEMENT_INTERVAL_MS: &str =
    "REDDB_CLUSTER_AUTONOMOUS_PLACEMENT_INTERVAL_MS";
pub const ENV_AUTONOMOUS_PLACEMENT_MAX_MOVES: &str = "REDDB_CLUSTER_AUTONOMOUS_PLACEMENT_MAX_MOVES";
pub const ENV_AUTONOMOUS_PLACEMENT_MAX_SPLITS: &str =
    "REDDB_CLUSTER_AUTONOMOUS_PLACEMENT_MAX_SPLITS";
pub const ENV_AUTONOMOUS_PLACEMENT_MAX_ABORTS: &str =
    "REDDB_CLUSTER_AUTONOMOUS_PLACEMENT_MAX_ABORTS";
pub const ENV_AUTONOMOUS_PLACEMENT_COOLDOWN_MS: &str =
    "REDDB_CLUSTER_AUTONOMOUS_PLACEMENT_COOLDOWN_MS";
pub const ENV_AUTONOMOUS_PLACEMENT_POLICY_ONLY: &str =
    "REDDB_CLUSTER_AUTONOMOUS_PLACEMENT_POLICY_ONLY";

pub const DEFAULT_AUTONOMOUS_PLACEMENT_ENABLED: bool = false;
pub const DEFAULT_RECONCILER_INTERVAL_MS: u64 = 30_000;
pub const MIN_RECONCILER_INTERVAL_MS: u64 = 5_000;
pub const MAX_RECONCILER_INTERVAL_MS: u64 = 3_600_000;
pub const DEFAULT_RECONCILER_MAX_MOVES_PER_CYCLE: usize = 1;
pub const MAX_RECONCILER_MOVES_PER_CYCLE: usize = 4;
pub const DEFAULT_RECONCILER_MAX_SPLITS_PER_CYCLE: usize = 0;
pub const MAX_RECONCILER_SPLITS_PER_CYCLE: usize = 2;
pub const DEFAULT_RECONCILER_MAX_CONSECUTIVE_ABORTS: u32 = 3;
pub const MIN_RECONCILER_MAX_CONSECUTIVE_ABORTS: u32 = 1;
pub const MAX_RECONCILER_MAX_CONSECUTIVE_ABORTS: u32 = 16;
pub const DEFAULT_RECONCILER_CIRCUIT_COOLDOWN_MS: u64 = 300_000;
pub const MIN_RECONCILER_CIRCUIT_COOLDOWN_MS: u64 = 10_000;
pub const MAX_RECONCILER_CIRCUIT_COOLDOWN_MS: u64 = 86_400_000;
pub const DEFAULT_RECONCILER_POLICY_VIOLATIONS_ONLY: bool = false;

const MAX_REPORT_SUMMARY_BYTES: usize = 512;

const _: () = assert!(!DEFAULT_AUTONOMOUS_PLACEMENT_ENABLED);
const _: () = assert!(MIN_RECONCILER_INTERVAL_MS == 5_000);
const _: () = assert!(MAX_RECONCILER_INTERVAL_MS == 3_600_000);
const _: () = assert!(DEFAULT_RECONCILER_INTERVAL_MS >= MIN_RECONCILER_INTERVAL_MS);
const _: () = assert!(DEFAULT_RECONCILER_INTERVAL_MS <= MAX_RECONCILER_INTERVAL_MS);
const _: () = assert!(DEFAULT_RECONCILER_MAX_MOVES_PER_CYCLE <= MAX_RECONCILER_MOVES_PER_CYCLE);
const _: () = assert!(MAX_RECONCILER_MOVES_PER_CYCLE == 4);
const _: () = assert!(MAX_RECONCILER_MOVES_PER_CYCLE <= MAX_APPLY_MOVES_LIMIT);
const _: () = assert!(DEFAULT_RECONCILER_MAX_SPLITS_PER_CYCLE <= MAX_RECONCILER_SPLITS_PER_CYCLE);
const _: () = assert!(MAX_RECONCILER_SPLITS_PER_CYCLE == 2);
const _: () = assert!(MAX_RECONCILER_SPLITS_PER_CYCLE <= MAX_APPLY_SPLITS_LIMIT);
const _: () = assert!(MIN_RECONCILER_MAX_CONSECUTIVE_ABORTS == 1);
const _: () = assert!(MAX_RECONCILER_MAX_CONSECUTIVE_ABORTS == 16);
const _: () = assert!(
    DEFAULT_RECONCILER_MAX_CONSECUTIVE_ABORTS >= MIN_RECONCILER_MAX_CONSECUTIVE_ABORTS
        && DEFAULT_RECONCILER_MAX_CONSECUTIVE_ABORTS <= MAX_RECONCILER_MAX_CONSECUTIVE_ABORTS
);
const _: () = assert!(MIN_RECONCILER_CIRCUIT_COOLDOWN_MS == 10_000);
const _: () = assert!(MAX_RECONCILER_CIRCUIT_COOLDOWN_MS == 86_400_000);
const _: () = assert!(
    DEFAULT_RECONCILER_CIRCUIT_COOLDOWN_MS >= MIN_RECONCILER_CIRCUIT_COOLDOWN_MS
        && DEFAULT_RECONCILER_CIRCUIT_COOLDOWN_MS <= MAX_RECONCILER_CIRCUIT_COOLDOWN_MS
);
const _: () = assert!(!DEFAULT_RECONCILER_POLICY_VIOLATIONS_ONLY);
const _: () = assert!(MAX_REPORT_SUMMARY_BYTES > 0);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutonomousPlacementConfig {
    pub enabled: bool,
    pub interval_ms: u64,
    pub max_moves_per_cycle: usize,
    pub max_splits_per_cycle: usize,
    pub max_consecutive_aborts: u32,
    pub circuit_cooldown_ms: u64,
    pub policy_violations_only: bool,
}

impl Default for AutonomousPlacementConfig {
    fn default() -> Self {
        Self {
            enabled: DEFAULT_AUTONOMOUS_PLACEMENT_ENABLED,
            interval_ms: DEFAULT_RECONCILER_INTERVAL_MS,
            max_moves_per_cycle: DEFAULT_RECONCILER_MAX_MOVES_PER_CYCLE,
            max_splits_per_cycle: DEFAULT_RECONCILER_MAX_SPLITS_PER_CYCLE,
            max_consecutive_aborts: DEFAULT_RECONCILER_MAX_CONSECUTIVE_ABORTS,
            circuit_cooldown_ms: DEFAULT_RECONCILER_CIRCUIT_COOLDOWN_MS,
            policy_violations_only: DEFAULT_RECONCILER_POLICY_VIOLATIONS_ONLY,
        }
    }
}

impl AutonomousPlacementConfig {
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let mut config = Self::default();
        if let Some(raw) = lookup(ENV_AUTONOMOUS_PLACEMENT_ENABLED) {
            config.enabled = parse_bool_env(ENV_AUTONOMOUS_PLACEMENT_ENABLED, &raw)?;
        }
        if let Some(raw) = lookup(ENV_AUTONOMOUS_PLACEMENT_INTERVAL_MS) {
            config.interval_ms = parse_u64_env(ENV_AUTONOMOUS_PLACEMENT_INTERVAL_MS, &raw)?;
        }
        if let Some(raw) = lookup(ENV_AUTONOMOUS_PLACEMENT_MAX_MOVES) {
            config.max_moves_per_cycle = parse_usize_env(ENV_AUTONOMOUS_PLACEMENT_MAX_MOVES, &raw)?;
        }
        if let Some(raw) = lookup(ENV_AUTONOMOUS_PLACEMENT_MAX_SPLITS) {
            config.max_splits_per_cycle =
                parse_usize_env(ENV_AUTONOMOUS_PLACEMENT_MAX_SPLITS, &raw)?;
        }
        if let Some(raw) = lookup(ENV_AUTONOMOUS_PLACEMENT_MAX_ABORTS) {
            config.max_consecutive_aborts =
                parse_u32_env(ENV_AUTONOMOUS_PLACEMENT_MAX_ABORTS, &raw)?;
        }
        if let Some(raw) = lookup(ENV_AUTONOMOUS_PLACEMENT_COOLDOWN_MS) {
            config.circuit_cooldown_ms = parse_u64_env(ENV_AUTONOMOUS_PLACEMENT_COOLDOWN_MS, &raw)?;
        }
        if let Some(raw) = lookup(ENV_AUTONOMOUS_PLACEMENT_POLICY_ONLY) {
            config.policy_violations_only =
                parse_bool_env(ENV_AUTONOMOUS_PLACEMENT_POLICY_ONLY, &raw)?;
        }
        Ok(config.normalized())
    }

    pub fn normalized(self) -> Self {
        let normalized = Self {
            enabled: self.enabled,
            interval_ms: self
                .interval_ms
                .clamp(MIN_RECONCILER_INTERVAL_MS, MAX_RECONCILER_INTERVAL_MS),
            max_moves_per_cycle: self.max_moves_per_cycle.min(MAX_RECONCILER_MOVES_PER_CYCLE),
            max_splits_per_cycle: self
                .max_splits_per_cycle
                .min(MAX_RECONCILER_SPLITS_PER_CYCLE),
            max_consecutive_aborts: self.max_consecutive_aborts.clamp(
                MIN_RECONCILER_MAX_CONSECUTIVE_ABORTS,
                MAX_RECONCILER_MAX_CONSECUTIVE_ABORTS,
            ),
            circuit_cooldown_ms: self.circuit_cooldown_ms.clamp(
                MIN_RECONCILER_CIRCUIT_COOLDOWN_MS,
                MAX_RECONCILER_CIRCUIT_COOLDOWN_MS,
            ),
            policy_violations_only: self.policy_violations_only,
        };
        assert_config_bounds(&normalized);
        normalized
    }
}

fn assert_config_bounds(config: &AutonomousPlacementConfig) {
    assert!(
        (MIN_RECONCILER_INTERVAL_MS..=MAX_RECONCILER_INTERVAL_MS).contains(&config.interval_ms),
        "invariant: reconciler interval_ms must remain within bounded range"
    );
    assert!(
        config.max_moves_per_cycle <= MAX_RECONCILER_MOVES_PER_CYCLE,
        "invariant: reconciler max_moves_per_cycle must not exceed cap"
    );
    assert!(
        config.max_splits_per_cycle <= MAX_RECONCILER_SPLITS_PER_CYCLE,
        "invariant: reconciler max_splits_per_cycle must not exceed cap"
    );
    assert!(
        (MIN_RECONCILER_MAX_CONSECUTIVE_ABORTS..=MAX_RECONCILER_MAX_CONSECUTIVE_ABORTS)
            .contains(&config.max_consecutive_aborts),
        "invariant: reconciler max_consecutive_aborts must remain within bounded range"
    );
    assert!(
        (MIN_RECONCILER_CIRCUIT_COOLDOWN_MS..=MAX_RECONCILER_CIRCUIT_COOLDOWN_MS)
            .contains(&config.circuit_cooldown_ms),
        "invariant: reconciler circuit_cooldown_ms must remain within bounded range"
    );
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum CircuitBreakerState {
    Closed,
    Open {
        tripped_at_ms: u64,
        consecutive_aborts: u32,
        reason: String,
    },
    HalfOpen {
        probe_started_ms: u64,
    },
}

impl CircuitBreakerState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Open { .. } => "open",
            Self::HalfOpen { .. } => "half_open",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CircuitSkipReason {
    Open {
        tripped_at_ms: u64,
        remaining_ms: u64,
        consecutive_aborts: u32,
        reason: String,
    },
    HalfOpenProbeInFlight {
        probe_started_ms: u64,
    },
}

impl fmt::Display for CircuitSkipReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open {
                remaining_ms,
                consecutive_aborts,
                reason,
                ..
            } => write!(
                f,
                "circuit breaker open ({remaining_ms}ms remaining, \
                 consecutive_aborts={consecutive_aborts}): {reason}"
            ),
            Self::HalfOpenProbeInFlight { probe_started_ms } => write!(
                f,
                "circuit breaker half-open probe already in flight (started_at_ms={probe_started_ms})"
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutonomousPlacementCircuitBreaker {
    max_consecutive_aborts: u32,
    circuit_cooldown_ms: u64,
    state: CircuitBreakerState,
    consecutive_aborts: u32,
    trips_total: u64,
}

impl AutonomousPlacementCircuitBreaker {
    pub fn new(max_consecutive_aborts: u32, circuit_cooldown_ms: u64) -> Self {
        assert!(
            max_consecutive_aborts >= MIN_RECONCILER_MAX_CONSECUTIVE_ABORTS,
            "invariant: circuit breaker max_consecutive_aborts must be >= 1"
        );
        assert!(
            circuit_cooldown_ms > 0,
            "invariant: circuit breaker cooldown_ms must be > 0"
        );
        Self {
            max_consecutive_aborts,
            circuit_cooldown_ms,
            state: CircuitBreakerState::Closed,
            consecutive_aborts: 0,
            trips_total: 0,
        }
    }

    pub fn state(&self) -> &CircuitBreakerState {
        &self.state
    }

    pub fn consecutive_aborts(&self) -> u32 {
        self.consecutive_aborts
    }

    pub fn trips_total(&self) -> u64 {
        self.trips_total
    }

    pub fn max_consecutive_aborts(&self) -> u32 {
        self.max_consecutive_aborts
    }

    pub fn circuit_cooldown_ms(&self) -> u64 {
        self.circuit_cooldown_ms
    }

    pub fn reconfigure(&mut self, max_consecutive_aborts: u32, circuit_cooldown_ms: u64) {
        assert!(
            max_consecutive_aborts >= MIN_RECONCILER_MAX_CONSECUTIVE_ABORTS,
            "invariant: circuit breaker max_consecutive_aborts must be >= 1"
        );
        assert!(
            circuit_cooldown_ms > 0,
            "invariant: circuit breaker cooldown_ms must be > 0"
        );
        self.max_consecutive_aborts = max_consecutive_aborts;
        self.circuit_cooldown_ms = circuit_cooldown_ms;
    }

    pub fn cooldown_remaining_ms(&self, now_ms: u64) -> u64 {
        match self.state {
            CircuitBreakerState::Closed | CircuitBreakerState::HalfOpen { .. } => 0,
            CircuitBreakerState::Open { tripped_at_ms, .. } => {
                if now_ms < tripped_at_ms {
                    return self.circuit_cooldown_ms;
                }
                let cooldown_end_ms = tripped_at_ms.saturating_add(self.circuit_cooldown_ms);
                cooldown_end_ms.saturating_sub(now_ms)
            }
        }
    }

    pub fn can_attempt(&mut self, now_ms: u64) -> Result<(), CircuitSkipReason> {
        match self.state {
            CircuitBreakerState::Closed => Ok(()),
            CircuitBreakerState::HalfOpen { probe_started_ms } => {
                Err(CircuitSkipReason::HalfOpenProbeInFlight { probe_started_ms })
            }
            CircuitBreakerState::Open {
                tripped_at_ms,
                consecutive_aborts,
                ref reason,
            } => {
                let cooldown_end_ms = tripped_at_ms.saturating_add(self.circuit_cooldown_ms);
                if now_ms >= tripped_at_ms && now_ms >= cooldown_end_ms {
                    self.state = CircuitBreakerState::HalfOpen {
                        probe_started_ms: now_ms,
                    };
                    Ok(())
                } else {
                    let remaining_ms = if now_ms < tripped_at_ms {
                        self.circuit_cooldown_ms
                    } else {
                        cooldown_end_ms.saturating_sub(now_ms)
                    };
                    Err(CircuitSkipReason::Open {
                        tripped_at_ms,
                        remaining_ms,
                        consecutive_aborts,
                        reason: reason.clone(),
                    })
                }
            }
        }
    }

    pub fn record_cycle_outcome(
        &mut self,
        now_ms: u64,
        _applied: usize,
        failed: usize,
        reason: Option<&str>,
    ) -> bool {
        if failed == 0 {
            self.consecutive_aborts = 0;
            self.state = CircuitBreakerState::Closed;
            assert!(
                matches!(self.state, CircuitBreakerState::Closed) && self.consecutive_aborts == 0,
                "invariant: clean cycle outcome resets circuit breaker to closed"
            );
            return false;
        }
        let was_half_open = matches!(self.state, CircuitBreakerState::HalfOpen { .. });
        let was_open = matches!(self.state, CircuitBreakerState::Open { .. });
        self.consecutive_aborts = self.consecutive_aborts.saturating_add(1);
        let should_trip = was_half_open || self.consecutive_aborts >= self.max_consecutive_aborts;
        if !should_trip {
            return false;
        }
        let default_reason = format!("{failed} placement action(s) failed");
        let detail = reason
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .unwrap_or(&default_reason);
        self.state = CircuitBreakerState::Open {
            tripped_at_ms: now_ms,
            consecutive_aborts: self.consecutive_aborts,
            reason: truncate_bounded_summary(detail, MAX_REPORT_SUMMARY_BYTES),
        };
        if !was_open {
            self.trips_total = self.trips_total.saturating_add(1);
        }
        assert!(
            matches!(self.state, CircuitBreakerState::Open { .. }),
            "invariant: tripped circuit breaker must be in open state"
        );
        true
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum ReconcilerSkipReason {
    Disabled,
    NotLeader,
    LeaseInvalid,
    NotAdmitted,
    PeerDraining,
    CircuitOpen { detail: CircuitSkipReason },
}

impl fmt::Display for ReconcilerSkipReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disabled => f.write_str("autonomous placement reconciler is disabled"),
            Self::NotLeader => f.write_str("node is not the control-plane leader"),
            Self::LeaseInvalid => f.write_str("cluster quorum lease is not valid"),
            Self::NotAdmitted => f.write_str("node is not admitted to the cluster peer set"),
            Self::PeerDraining => {
                f.write_str("cluster peer drain is in progress; deferring autonomous placement")
            }
            Self::CircuitOpen { detail } => write!(f, "{detail}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum ReconcilerCycleDecision {
    Proceed {
        request: PlacementApplyRequest,
        policy_violations_only: bool,
    },
    Skip {
        reason: ReconcilerSkipReason,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ReconcilerCycleOutcome {
    Skipped {
        reason: ReconcilerSkipReason,
        at_ms: u64,
    },
    Executed {
        report: PlacementApplyReport,
        circuit_tripped: bool,
        at_ms: u64,
    },
    Aborted {
        error: String,
        circuit_tripped: bool,
        at_ms: u64,
    },
}

impl ReconcilerCycleOutcome {
    pub fn is_skipped(&self) -> bool {
        matches!(self, Self::Skipped { .. })
    }

    pub fn report(&self) -> Option<&PlacementApplyReport> {
        match self {
            Self::Executed { report, .. } => Some(report),
            Self::Skipped { .. } | Self::Aborted { .. } => None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcilerTelemetrySnapshot {
    pub cycles_total: u64,
    pub cycles_skipped_disabled: u64,
    pub cycles_skipped_not_leader: u64,
    pub cycles_skipped_circuit_open: u64,
    pub cycles_skipped_draining_or_unhealthy: u64,
    pub actions_applied_total: u64,
    pub actions_failed_total: u64,
    pub circuit_trips_total: u64,
    pub last_cycle_ms: Option<u64>,
    pub last_report_summary: Option<String>,
}

#[derive(Debug)]
struct ReconcilerInner {
    config: AutonomousPlacementConfig,
    circuit_breaker: AutonomousPlacementCircuitBreaker,
    telemetry: ReconcilerTelemetrySnapshot,
    cycle_in_progress: bool,
}

#[derive(Debug)]
pub struct AutonomousPlacementReconciler {
    inner: Mutex<ReconcilerInner>,
}

impl Default for AutonomousPlacementReconciler {
    fn default() -> Self {
        Self::new(AutonomousPlacementConfig::default())
    }
}

impl AutonomousPlacementReconciler {
    pub fn new(config: AutonomousPlacementConfig) -> Self {
        let normalized = config.normalized();
        let circuit_breaker = AutonomousPlacementCircuitBreaker::new(
            normalized.max_consecutive_aborts,
            normalized.circuit_cooldown_ms,
        );
        Self {
            inner: Mutex::new(ReconcilerInner {
                config: normalized,
                circuit_breaker,
                telemetry: ReconcilerTelemetrySnapshot::default(),
                cycle_in_progress: false,
            }),
        }
    }

    pub fn from_env() -> Result<Self, String> {
        AutonomousPlacementConfig::from_env().map(Self::new)
    }

    pub fn config(&self) -> AutonomousPlacementConfig {
        self.inner.lock().config
    }

    pub fn update_config(&self, config: AutonomousPlacementConfig) {
        let normalized = config.normalized();
        let mut inner = self.inner.lock();
        inner.config = normalized;
        inner.circuit_breaker.reconfigure(
            normalized.max_consecutive_aborts,
            normalized.circuit_cooldown_ms,
        );
    }

    pub fn telemetry_snapshot(&self) -> ReconcilerTelemetrySnapshot {
        self.inner.lock().telemetry.clone()
    }

    pub fn circuit_breaker_state(&self) -> CircuitBreakerState {
        self.inner.lock().circuit_breaker.state().clone()
    }

    pub fn evaluate_cycle_gate(
        &self,
        now_ms: u64,
        is_leader: bool,
        lease_valid: bool,
        admitted: bool,
        any_draining: bool,
    ) -> Result<(), ReconcilerSkipReason> {
        let mut inner = self.inner.lock();
        evaluate_gate_locked(
            &mut inner,
            now_ms,
            is_leader,
            lease_valid,
            admitted,
            any_draining,
        )
    }

    pub fn build_cycle_apply_request(
        &self,
        expected_catalog_version: u64,
    ) -> PlacementApplyRequest {
        let config = self.inner.lock().config;
        build_request_from_config(config, expected_catalog_version)
    }

    pub fn plan_cycle_decision(
        &self,
        now_ms: u64,
        is_leader: bool,
        lease_valid: bool,
        admitted: bool,
        any_draining: bool,
        expected_catalog_version: u64,
    ) -> ReconcilerCycleDecision {
        let mut inner = self.inner.lock();
        if let Err(reason) = evaluate_gate_locked(
            &mut inner,
            now_ms,
            is_leader,
            lease_valid,
            admitted,
            any_draining,
        ) {
            return ReconcilerCycleDecision::Skip { reason };
        }
        let config = inner.config;
        ReconcilerCycleDecision::Proceed {
            request: build_request_from_config(config, expected_catalog_version),
            policy_violations_only: config.policy_violations_only,
        }
    }

    pub fn filter_recommendations_for_mode(
        &self,
        recs: &[AdvisorRecommendation],
        ranges: &[RangePlacementState],
    ) -> Vec<AdvisorRecommendation> {
        let policy_violations_only = self.inner.lock().config.policy_violations_only;
        filter_recommendations_for_policy_mode(recs, ranges, policy_violations_only)
    }

    pub fn record_cycle_result(&self, now_ms: u64, report: &PlacementApplyReport) -> bool {
        let applied_u64 = u64::try_from(report.applied).unwrap_or(u64::MAX);
        let failed_u64 = u64::try_from(report.failed).unwrap_or(u64::MAX);
        let first_failure = report
            .actions
            .iter()
            .find_map(|action| match &action.outcome {
                PlacementApplyActionOutcome::Failed { error } => Some(error.as_str()),
                PlacementApplyActionOutcome::Applied
                | PlacementApplyActionOutcome::DryRunPlanned
                | PlacementApplyActionOutcome::Skipped { .. } => None,
            });
        let mut inner = self.inner.lock();
        if !inner.cycle_in_progress {
            inner.telemetry.cycles_total = inner.telemetry.cycles_total.saturating_add(1);
        }
        inner.cycle_in_progress = false;
        inner.telemetry.actions_applied_total = inner
            .telemetry
            .actions_applied_total
            .saturating_add(applied_u64);
        inner.telemetry.actions_failed_total = inner
            .telemetry
            .actions_failed_total
            .saturating_add(failed_u64);
        let tripped = inner.circuit_breaker.record_cycle_outcome(
            now_ms,
            report.applied,
            report.failed,
            first_failure,
        );
        inner.telemetry.circuit_trips_total = inner.circuit_breaker.trips_total();
        inner.telemetry.last_cycle_ms = Some(now_ms);
        inner.telemetry.last_report_summary =
            Some(summarize_apply_report(report, first_failure, tripped));
        assert_cycle_counter_invariants(&inner.telemetry);
        assert_eq!(
            inner.telemetry.circuit_trips_total,
            inner.circuit_breaker.trips_total(),
            "invariant: telemetry circuit_trips_total must match circuit breaker state"
        );
        tripped
    }

    pub fn record_cycle_error(&self, now_ms: u64, reason: &str) -> bool {
        let mut inner = self.inner.lock();
        if !inner.cycle_in_progress {
            inner.telemetry.cycles_total = inner.telemetry.cycles_total.saturating_add(1);
        }
        inner.cycle_in_progress = false;
        inner.telemetry.actions_failed_total =
            inner.telemetry.actions_failed_total.saturating_add(1);
        let tripped = inner
            .circuit_breaker
            .record_cycle_outcome(now_ms, 0, 1, Some(reason));
        inner.telemetry.circuit_trips_total = inner.circuit_breaker.trips_total();
        inner.telemetry.last_cycle_ms = Some(now_ms);
        let summary = format!("cycle aborted: {reason}");
        inner.telemetry.last_report_summary =
            Some(truncate_bounded_summary(&summary, MAX_REPORT_SUMMARY_BYTES));
        assert_cycle_counter_invariants(&inner.telemetry);
        tripped
    }

    pub fn status_json(&self, now_ms: u64) -> serde_json::Value {
        let (config, cb_view, telemetry) = {
            let inner = self.inner.lock();
            let detail = inner.circuit_breaker.state().clone();
            let cooldown_remaining_ms = inner.circuit_breaker.cooldown_remaining_ms(now_ms);
            let probe_ready =
                matches!(detail, CircuitBreakerState::Open { .. }) && cooldown_remaining_ms == 0;
            let cb_view = CircuitBreakerStatusView {
                state: detail.as_str(),
                detail,
                consecutive_aborts: inner.circuit_breaker.consecutive_aborts(),
                max_consecutive_aborts: inner.circuit_breaker.max_consecutive_aborts(),
                circuit_cooldown_ms: inner.circuit_breaker.circuit_cooldown_ms(),
                cooldown_remaining_ms,
                probe_ready,
                trips_total: inner.circuit_breaker.trips_total(),
            };
            (inner.config, cb_view, inner.telemetry.clone())
        };
        let snapshot = ReconcilerStatusSnapshot {
            ok: true,
            enabled: config.enabled,
            policy_violations_only: config.policy_violations_only,
            config,
            circuit_breaker: cb_view,
            telemetry,
            observed_at_ms: now_ms,
        };
        let payload = serde_json::to_value(&snapshot)
            .expect("invariant: ReconcilerStatusSnapshot always serializes to JSON");
        assert_eq!(
            payload.get("ok").and_then(serde_json::Value::as_bool),
            Some(true),
            "invariant: autonomous placement status JSON must set ok == true"
        );
        payload
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct CircuitBreakerStatusView {
    state: &'static str,
    detail: CircuitBreakerState,
    consecutive_aborts: u32,
    max_consecutive_aborts: u32,
    circuit_cooldown_ms: u64,
    cooldown_remaining_ms: u64,
    probe_ready: bool,
    trips_total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct ReconcilerStatusSnapshot {
    ok: bool,
    enabled: bool,
    policy_violations_only: bool,
    config: AutonomousPlacementConfig,
    circuit_breaker: CircuitBreakerStatusView,
    telemetry: ReconcilerTelemetrySnapshot,
    observed_at_ms: u64,
}

pub fn filter_recommendations_for_policy_mode(
    recs: &[AdvisorRecommendation],
    ranges: &[RangePlacementState],
    policy_violations_only: bool,
) -> Vec<AdvisorRecommendation> {
    if !policy_violations_only {
        return recs.to_vec();
    }
    let policies_by_range: BTreeMap<(&str, &str), &RangePolicyConstraint> = ranges
        .iter()
        .map(|range| {
            (
                (range.collection.as_str(), range.range_id.as_str()),
                &range.policy,
            )
        })
        .collect();
    recs.iter()
        .filter(|rec| {
            let (collection, range_id, from_region, to_region) = recommendation_regions(rec);
            policies_by_range
                .get(&(collection, range_id))
                .is_some_and(|policy| {
                    recommendation_heals_policy_violation(policy, from_region, to_region)
                })
        })
        .cloned()
        .collect()
}

fn recommendation_regions(rec: &AdvisorRecommendation) -> (&str, &str, &str, &str) {
    match &rec.action {
        AdvisorAction::MoveWhole {
            collection,
            range_id,
            from_region,
            to_region,
            ..
        }
        | AdvisorAction::SplitAndMove {
            collection,
            range_id,
            from_region,
            to_region,
            ..
        } => (
            collection.as_str(),
            range_id.as_str(),
            from_region.as_str(),
            to_region.as_str(),
        ),
    }
}

fn recommendation_heals_policy_violation(
    policy: &RangePolicyConstraint,
    from_region: &str,
    to_region: &str,
) -> bool {
    if from_region == to_region || policy.permitted_owner_regions.is_empty() {
        return false;
    }
    if let Some(fixed_home) = policy.fixed_home.as_deref() {
        return from_region != fixed_home
            && to_region == fixed_home
            && policy.permitted_owner_regions.contains(to_region);
    }
    let source_violates = !policy.permitted_owner_regions.contains(from_region);
    let target_satisfies = policy.permitted_owner_regions.contains(to_region);
    source_violates && target_satisfies
}

fn evaluate_gate_locked(
    inner: &mut ReconcilerInner,
    now_ms: u64,
    is_leader: bool,
    lease_valid: bool,
    admitted: bool,
    any_draining: bool,
) -> Result<(), ReconcilerSkipReason> {
    inner.telemetry.cycles_total = inner.telemetry.cycles_total.saturating_add(1);
    inner.telemetry.last_cycle_ms = Some(now_ms);
    let pre_circuit_skip = if !inner.config.enabled {
        inner.telemetry.cycles_skipped_disabled =
            inner.telemetry.cycles_skipped_disabled.saturating_add(1);
        Some(ReconcilerSkipReason::Disabled)
    } else if !is_leader {
        inner.telemetry.cycles_skipped_not_leader =
            inner.telemetry.cycles_skipped_not_leader.saturating_add(1);
        Some(ReconcilerSkipReason::NotLeader)
    } else if !lease_valid {
        inner.telemetry.cycles_skipped_draining_or_unhealthy = inner
            .telemetry
            .cycles_skipped_draining_or_unhealthy
            .saturating_add(1);
        Some(ReconcilerSkipReason::LeaseInvalid)
    } else if !admitted {
        inner.telemetry.cycles_skipped_draining_or_unhealthy = inner
            .telemetry
            .cycles_skipped_draining_or_unhealthy
            .saturating_add(1);
        Some(ReconcilerSkipReason::NotAdmitted)
    } else if any_draining {
        inner.telemetry.cycles_skipped_draining_or_unhealthy = inner
            .telemetry
            .cycles_skipped_draining_or_unhealthy
            .saturating_add(1);
        Some(ReconcilerSkipReason::PeerDraining)
    } else {
        None
    };
    if let Some(reason) = pre_circuit_skip {
        inner.cycle_in_progress = false;
        inner.telemetry.last_report_summary = Some(truncate_bounded_summary(
            &format!("skipped: {reason}"),
            MAX_REPORT_SUMMARY_BYTES,
        ));
        assert_cycle_counter_invariants(&inner.telemetry);
        return Err(reason);
    }
    if let Err(detail) = inner.circuit_breaker.can_attempt(now_ms) {
        let reason = ReconcilerSkipReason::CircuitOpen { detail };
        inner.cycle_in_progress = false;
        inner.telemetry.cycles_skipped_circuit_open = inner
            .telemetry
            .cycles_skipped_circuit_open
            .saturating_add(1);
        inner.telemetry.last_report_summary = Some(truncate_bounded_summary(
            &format!("skipped: {reason}"),
            MAX_REPORT_SUMMARY_BYTES,
        ));
        assert_cycle_counter_invariants(&inner.telemetry);
        return Err(reason);
    }
    inner.cycle_in_progress = true;
    assert_cycle_counter_invariants(&inner.telemetry);
    Ok(())
}

fn build_request_from_config(
    config: AutonomousPlacementConfig,
    expected_catalog_version: u64,
) -> PlacementApplyRequest {
    assert_config_bounds(&config);
    PlacementApplyRequest {
        collection: None,
        max_moves: Some(config.max_moves_per_cycle),
        max_splits: Some(config.max_splits_per_cycle),
        dry_run: Some(false),
        expected_catalog_version: Some(expected_catalog_version),
    }
}

fn summarize_apply_report(
    report: &PlacementApplyReport,
    first_failure: Option<&str>,
    circuit_tripped: bool,
) -> String {
    let base = format!(
        "catalog_v={}: considered={} applied={} skipped={} failed={}",
        report.catalog_version, report.considered, report.applied, report.skipped, report.failed
    );
    let summary = match (first_failure, circuit_tripped) {
        (Some(err), true) => format!("{base} (circuit_tripped; error={err})"),
        (Some(err), false) => format!("{base} (error={err})"),
        (None, true) => format!("{base} (circuit_tripped)"),
        (None, false) => base,
    };
    truncate_bounded_summary(&summary, MAX_REPORT_SUMMARY_BYTES)
}

fn assert_cycle_counter_invariants(telemetry: &ReconcilerTelemetrySnapshot) {
    let total_skipped = telemetry
        .cycles_skipped_disabled
        .saturating_add(telemetry.cycles_skipped_not_leader)
        .saturating_add(telemetry.cycles_skipped_circuit_open)
        .saturating_add(telemetry.cycles_skipped_draining_or_unhealthy);
    assert!(
        telemetry.cycles_total >= total_skipped,
        "invariant: reconciler cycles_total must be >= total skipped cycles"
    );
}

fn parse_bool_env(name: &str, raw: &str) -> Result<bool, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(format!(
            "invalid boolean value {raw:?} for {name}: expected true/false/1/0/yes/no/on/off"
        )),
    }
}

fn parse_u64_env(name: &str, raw: &str) -> Result<u64, String> {
    raw.trim()
        .parse::<u64>()
        .map_err(|err| format!("invalid u64 value {raw:?} for {name}: {err}"))
}

fn parse_u32_env(name: &str, raw: &str) -> Result<u32, String> {
    raw.trim()
        .parse::<u32>()
        .map_err(|err| format!("invalid u32 value {raw:?} for {name}: {err}"))
}

fn parse_usize_env(name: &str, raw: &str) -> Result<usize, String> {
    raw.trim()
        .parse::<usize>()
        .map_err(|err| format!("invalid usize value {raw:?} for {name}: {err}"))
}

fn truncate_bounded_summary(raw: &str, max_bytes: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.len() <= max_bytes {
        return trimmed.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    trimmed[..end].to_owned()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::cluster::placement_advisor::SimulatedMoveImpact;
    use crate::cluster::placement_apply::{PlacementApplyActionKind, PlacementApplyActionRecord};

    fn region_set(regions: &[&str]) -> BTreeSet<String> {
        regions.iter().map(|region| (*region).to_owned()).collect()
    }

    fn enabled_config() -> AutonomousPlacementConfig {
        AutonomousPlacementConfig {
            enabled: true,
            ..AutonomousPlacementConfig::default()
        }
    }

    fn sample_recommendation(
        collection: &str,
        range_id: &str,
        from_region: &str,
        to_region: &str,
    ) -> AdvisorRecommendation {
        AdvisorRecommendation {
            action: AdvisorAction::MoveWhole {
                collection: collection.to_owned(),
                range_id: range_id.to_owned(),
                from_owner_id: "us-1".to_owned(),
                from_region: from_region.to_owned(),
                to_owner_id: "eu-1".to_owned(),
                to_region: to_region.to_owned(),
            },
            impact: SimulatedMoveImpact {
                current_weighted_rtt_ms: 90.0,
                projected_weighted_rtt_ms: 2.0,
                rtt_improvement_permille: 977,
                current_cross_region_bytes_per_window: 10 * 1024 * 1024,
                projected_cross_region_bytes_per_window: 0,
                migration_copy_bytes: 16 * 1024 * 1024,
                estimated_payback_windows: 1.6,
                sustained_windows_verified: 3,
            },
            source_epoch: 1,
        }
    }

    fn sample_range_state(
        collection: &str,
        range_id: &str,
        owner_region: &str,
        permitted: &[&str],
        fixed_home: Option<&str>,
    ) -> RangePlacementState {
        RangePlacementState {
            collection: collection.to_owned(),
            range_id: range_id.to_owned(),
            current_owner_id: "us-1".to_owned(),
            current_owner_region: owner_region.to_owned(),
            current_epoch: 1,
            size_bytes: 16 * 1024 * 1024,
            last_move_ms: None,
            recent_abort_count: 0,
            policy: RangePolicyConstraint {
                permitted_owner_regions: region_set(permitted),
                fixed_home: fixed_home.map(str::to_owned),
                splittable: true,
            },
        }
    }

    fn sample_action_record(outcome: PlacementApplyActionOutcome) -> PlacementApplyActionRecord {
        PlacementApplyActionRecord {
            collection: "orders".to_owned(),
            range_id: 1,
            action_kind: PlacementApplyActionKind::MoveWhole,
            from_owner_id: "us-1".to_owned(),
            from_region: "us-east".to_owned(),
            to_owner_id: "eu-1".to_owned(),
            to_region: "eu-west".to_owned(),
            source_epoch: 1,
            migration_copy_bytes: 16 * 1024 * 1024,
            outcome,
        }
    }

    #[test]
    fn default_config_is_strictly_opt_in_disabled_and_clamps_bounds() {
        let cfg = AutonomousPlacementConfig::default();
        assert!(!cfg.enabled);
        assert_eq!(cfg.interval_ms, 30_000);
        assert_eq!(cfg.max_moves_per_cycle, 1);
        assert_eq!(cfg.max_splits_per_cycle, 0);
        assert_eq!(cfg.max_consecutive_aborts, 3);
        assert_eq!(cfg.circuit_cooldown_ms, 300_000);
        assert!(!cfg.policy_violations_only);

        let too_low = AutonomousPlacementConfig {
            enabled: true,
            interval_ms: 100,
            max_moves_per_cycle: 0,
            max_splits_per_cycle: 0,
            max_consecutive_aborts: 0,
            circuit_cooldown_ms: 1,
            policy_violations_only: true,
        }
        .normalized();
        assert_eq!(too_low.interval_ms, MIN_RECONCILER_INTERVAL_MS);
        assert_eq!(too_low.max_moves_per_cycle, 0);
        assert_eq!(too_low.max_consecutive_aborts, 1);
        assert_eq!(
            too_low.circuit_cooldown_ms,
            MIN_RECONCILER_CIRCUIT_COOLDOWN_MS
        );

        let too_high = AutonomousPlacementConfig {
            enabled: true,
            interval_ms: u64::MAX,
            max_moves_per_cycle: 99,
            max_splits_per_cycle: 99,
            max_consecutive_aborts: 99,
            circuit_cooldown_ms: u64::MAX,
            policy_violations_only: false,
        }
        .normalized();
        assert_eq!(too_high.interval_ms, MAX_RECONCILER_INTERVAL_MS);
        assert_eq!(too_high.max_moves_per_cycle, MAX_RECONCILER_MOVES_PER_CYCLE);
        assert_eq!(
            too_high.max_splits_per_cycle,
            MAX_RECONCILER_SPLITS_PER_CYCLE
        );
        assert_eq!(
            too_high.max_consecutive_aborts,
            MAX_RECONCILER_MAX_CONSECUTIVE_ABORTS
        );
        assert_eq!(
            too_high.circuit_cooldown_ms,
            MAX_RECONCILER_CIRCUIT_COOLDOWN_MS
        );
    }

    #[test]
    fn env_parsing_handles_valid_values_and_fails_closed_on_invalid_inputs() {
        let valid_env = BTreeMap::from([
            (ENV_AUTONOMOUS_PLACEMENT_ENABLED, "true"),
            (ENV_AUTONOMOUS_PLACEMENT_INTERVAL_MS, "1000"),
            (ENV_AUTONOMOUS_PLACEMENT_MAX_MOVES, "9"),
            (ENV_AUTONOMOUS_PLACEMENT_MAX_SPLITS, "5"),
            (ENV_AUTONOMOUS_PLACEMENT_MAX_ABORTS, "0"),
            (ENV_AUTONOMOUS_PLACEMENT_COOLDOWN_MS, "999999999"),
            (ENV_AUTONOMOUS_PLACEMENT_POLICY_ONLY, "yes"),
        ]);
        let parsed = AutonomousPlacementConfig::from_lookup(|key| {
            valid_env.get(key).map(|value| (*value).to_owned())
        })
        .expect("valid env values parse cleanly");
        assert!(parsed.enabled);
        assert_eq!(parsed.interval_ms, MIN_RECONCILER_INTERVAL_MS);
        assert_eq!(parsed.max_moves_per_cycle, MAX_RECONCILER_MOVES_PER_CYCLE);
        assert_eq!(parsed.max_splits_per_cycle, MAX_RECONCILER_SPLITS_PER_CYCLE);
        assert_eq!(parsed.max_consecutive_aborts, 1);
        assert_eq!(
            parsed.circuit_cooldown_ms,
            MAX_RECONCILER_CIRCUIT_COOLDOWN_MS
        );
        assert!(parsed.policy_violations_only);

        let invalid_cases = [
            (ENV_AUTONOMOUS_PLACEMENT_ENABLED, "maybe"),
            (ENV_AUTONOMOUS_PLACEMENT_ENABLED, ""),
            (ENV_AUTONOMOUS_PLACEMENT_INTERVAL_MS, "-5000"),
            (ENV_AUTONOMOUS_PLACEMENT_MAX_MOVES, "two"),
            (ENV_AUTONOMOUS_PLACEMENT_MAX_SPLITS, "-1"),
            (ENV_AUTONOMOUS_PLACEMENT_MAX_ABORTS, "999999999999"),
            (ENV_AUTONOMOUS_PLACEMENT_COOLDOWN_MS, "five_min"),
            (ENV_AUTONOMOUS_PLACEMENT_POLICY_ONLY, "2"),
        ];
        for (key, bad_value) in invalid_cases {
            let result = AutonomousPlacementConfig::from_lookup(|candidate| {
                (candidate == key).then(|| bad_value.to_owned())
            });
            assert!(
                result.is_err(),
                "invalid value {bad_value:?} for {key} must fail closed"
            );
            assert!(
                !result.unwrap_or_default().enabled,
                "fallback after invalid env must stay disabled"
            );
        }
    }

    #[test]
    fn cycle_gate_enforces_opt_in_leader_lease_admission_and_drain_safety() {
        let disabled = AutonomousPlacementReconciler::default();
        assert_eq!(
            disabled.evaluate_cycle_gate(1_000, true, true, true, false),
            Err(ReconcilerSkipReason::Disabled)
        );
        let disabled_snap = disabled.telemetry_snapshot();
        assert_eq!(disabled_snap.cycles_total, 1);
        assert_eq!(disabled_snap.cycles_skipped_disabled, 1);

        let reconciler = AutonomousPlacementReconciler::new(enabled_config());
        assert_eq!(
            reconciler.evaluate_cycle_gate(2_000, false, true, true, false),
            Err(ReconcilerSkipReason::NotLeader)
        );
        assert_eq!(
            reconciler.evaluate_cycle_gate(3_000, true, false, true, false),
            Err(ReconcilerSkipReason::LeaseInvalid)
        );
        assert_eq!(
            reconciler.evaluate_cycle_gate(4_000, true, true, false, false),
            Err(ReconcilerSkipReason::NotAdmitted)
        );
        assert_eq!(
            reconciler.evaluate_cycle_gate(5_000, true, true, true, true),
            Err(ReconcilerSkipReason::PeerDraining)
        );
        assert_eq!(
            reconciler.evaluate_cycle_gate(6_000, true, true, true, false),
            Ok(())
        );

        let snap = reconciler.telemetry_snapshot();
        assert_eq!(snap.cycles_total, 5);
        assert_eq!(snap.cycles_skipped_disabled, 0);
        assert_eq!(snap.cycles_skipped_not_leader, 1);
        assert_eq!(snap.cycles_skipped_draining_or_unhealthy, 3);
        assert_eq!(snap.cycles_skipped_circuit_open, 0);
        assert_eq!(snap.last_cycle_ms, Some(6_000));
    }

    #[test]
    fn circuit_breaker_kill_trips_blocks_probes_retrips_and_closes_on_recovery() {
        let mut breaker = AutonomousPlacementCircuitBreaker::new(3, 60_000);
        assert_eq!(breaker.state(), &CircuitBreakerState::Closed);
        assert!(breaker.can_attempt(1_000).is_ok());

        assert!(!breaker.record_cycle_outcome(1_000, 0, 1, Some("peer killed #1")));
        assert_eq!(breaker.state(), &CircuitBreakerState::Closed);
        assert_eq!(breaker.consecutive_aborts(), 1);
        assert!(!breaker.record_cycle_outcome(2_000, 0, 1, Some("peer killed #2")));
        assert_eq!(breaker.state(), &CircuitBreakerState::Closed);
        assert_eq!(breaker.consecutive_aborts(), 2);

        assert!(breaker.record_cycle_outcome(3_000, 0, 1, Some("peer killed #3")));
        assert_eq!(breaker.trips_total(), 1);
        assert_eq!(
            breaker.state(),
            &CircuitBreakerState::Open {
                tripped_at_ms: 3_000,
                consecutive_aborts: 3,
                reason: "peer killed #3".to_owned(),
            }
        );

        assert_eq!(
            breaker.can_attempt(2_500),
            Err(CircuitSkipReason::Open {
                tripped_at_ms: 3_000,
                remaining_ms: 60_000,
                consecutive_aborts: 3,
                reason: "peer killed #3".to_owned(),
            })
        );
        assert_eq!(
            breaker.can_attempt(62_999),
            Err(CircuitSkipReason::Open {
                tripped_at_ms: 3_000,
                remaining_ms: 1,
                consecutive_aborts: 3,
                reason: "peer killed #3".to_owned(),
            })
        );

        assert!(breaker.can_attempt(63_000).is_ok());
        assert_eq!(
            breaker.state(),
            &CircuitBreakerState::HalfOpen {
                probe_started_ms: 63_000,
            }
        );
        assert_eq!(
            breaker.can_attempt(63_001),
            Err(CircuitSkipReason::HalfOpenProbeInFlight {
                probe_started_ms: 63_000,
            })
        );

        assert!(breaker.record_cycle_outcome(63_500, 0, 1, Some("probe failed")));
        assert_eq!(breaker.trips_total(), 2);
        assert_eq!(
            breaker.state(),
            &CircuitBreakerState::Open {
                tripped_at_ms: 63_500,
                consecutive_aborts: 4,
                reason: "probe failed".to_owned(),
            }
        );

        assert!(breaker.can_attempt(123_500).is_ok());
        assert_eq!(
            breaker.state(),
            &CircuitBreakerState::HalfOpen {
                probe_started_ms: 123_500,
            }
        );
        assert!(!breaker.record_cycle_outcome(123_600, 0, 0, None));
        assert_eq!(breaker.state(), &CircuitBreakerState::Closed);
        assert_eq!(breaker.consecutive_aborts(), 0);
        assert_eq!(breaker.trips_total(), 2);
    }

    #[test]
    fn policy_violations_only_filter_retains_only_violation_remediating_moves() {
        let ranges = vec![
            sample_range_state("eu_gdpr", "1", "us-east", &["eu-west"], None),
            sample_range_state(
                "fixed_eu",
                "2",
                "us-east",
                &["us-east", "eu-west"],
                Some("eu-west"),
            ),
            sample_range_state("cost_only", "3", "us-east", &["us-east", "eu-west"], None),
            sample_range_state("still_bad", "4", "ap-south", &["eu-west"], None),
            sample_range_state("empty_policy", "5", "us-east", &[], None),
        ];
        let recs = vec![
            sample_recommendation("eu_gdpr", "1", "us-east", "eu-west"),
            sample_recommendation("fixed_eu", "2", "us-east", "eu-west"),
            sample_recommendation("cost_only", "3", "us-east", "eu-west"),
            sample_recommendation("eu_gdpr", "1", "us-east", "us-east"),
            sample_recommendation("still_bad", "4", "ap-south", "us-east"),
            sample_recommendation("empty_policy", "5", "us-east", "eu-west"),
            sample_recommendation("unknown_coll", "9", "us-east", "eu-west"),
        ];

        let all_mode = AutonomousPlacementReconciler::new(enabled_config());
        assert_eq!(
            all_mode
                .filter_recommendations_for_mode(&recs, &ranges)
                .len(),
            recs.len()
        );

        let policy_only = AutonomousPlacementReconciler::new(AutonomousPlacementConfig {
            enabled: true,
            policy_violations_only: true,
            ..AutonomousPlacementConfig::default()
        });
        let retained = policy_only.filter_recommendations_for_mode(&recs, &ranges);
        let retained_ids: Vec<(&str, &str)> = retained
            .iter()
            .map(|rec| {
                let (coll, rid, _, _) = recommendation_regions(rec);
                (coll, rid)
            })
            .collect();
        assert_eq!(retained_ids, vec![("eu_gdpr", "1"), ("fixed_eu", "2")]);
    }

    #[test]
    fn reconciler_request_telemetry_and_status_json_track_full_lifecycle() {
        let reconciler = AutonomousPlacementReconciler::new(AutonomousPlacementConfig {
            enabled: true,
            max_moves_per_cycle: 2,
            max_splits_per_cycle: 1,
            max_consecutive_aborts: 2,
            circuit_cooldown_ms: 15_000,
            policy_violations_only: true,
            ..AutonomousPlacementConfig::default()
        });
        let req = reconciler.build_cycle_apply_request(42);
        assert_eq!(req.collection, None);
        assert_eq!(req.max_moves, Some(2));
        assert_eq!(req.max_splits, Some(1));
        assert_eq!(req.dry_run, Some(false));
        assert_eq!(req.expected_catalog_version, Some(42));

        let decision = reconciler.plan_cycle_decision(10_000, true, true, true, false, 42);
        assert_eq!(
            decision,
            ReconcilerCycleDecision::Proceed {
                request: req,
                policy_violations_only: true,
            }
        );

        let ok_report = PlacementApplyReport::from_actions(
            43,
            false,
            vec![sample_action_record(PlacementApplyActionOutcome::Applied)],
        );
        assert!(!reconciler.record_cycle_result(10_100, &ok_report));
        assert_eq!(reconciler.telemetry_snapshot().cycles_total, 1);
        assert_eq!(reconciler.telemetry_snapshot().actions_applied_total, 1);

        let fail_report = PlacementApplyReport::from_actions(
            43,
            false,
            vec![sample_action_record(PlacementApplyActionOutcome::Failed {
                error: "target unreachable".to_owned(),
            })],
        );
        assert!(!reconciler.record_cycle_result(20_000, &fail_report));
        assert!(reconciler.record_cycle_error(21_000, "catalog cas conflict"));

        assert!(matches!(
            reconciler.evaluate_cycle_gate(25_000, true, true, true, false),
            Err(ReconcilerSkipReason::CircuitOpen { .. })
        ));
        let status = reconciler.status_json(25_000);
        assert_eq!(
            status.get("ok").and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            status.get("enabled").and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            status
                .get("circuit_breaker")
                .and_then(|cb| cb.get("state"))
                .and_then(serde_json::Value::as_str),
            Some("open")
        );
        assert_eq!(
            status
                .get("circuit_breaker")
                .and_then(|cb| cb.get("cooldown_remaining_ms"))
                .and_then(serde_json::Value::as_u64),
            Some(11_000)
        );
        assert_eq!(
            status
                .get("telemetry")
                .and_then(|t| t.get("cycles_skipped_circuit_open"))
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );
        assert_eq!(
            status
                .get("telemetry")
                .and_then(|t| t.get("circuit_trips_total"))
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );
        assert_eq!(
            reconciler
                .status_json(36_000)
                .get("circuit_breaker")
                .and_then(|cb| cb.get("probe_ready"))
                .and_then(serde_json::Value::as_bool),
            Some(true)
        );
    }
}
