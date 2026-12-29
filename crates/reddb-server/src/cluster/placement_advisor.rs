//! Pure offline placement advisor and dry-run simulator (ADR 0089 Step 7).
//!
//! Evaluates sustained write-origin and fresh-read demand, inter-region RTT, target
//! disk capacity, hard residency/fixed-home policy constraints, cooldown/abort backoff,
//! split-vs-whole heuristics, and migration copy payback without ever mutating catalog
//! state.
//!
//! Safety defaults (ADR 0089):
//! - [`AdvisorConfig::auto_apply`] defaults strictly to `false` (simulate/advise-only).
//! - A single remote read or 1-window spike can never trigger a move.
//! - Hard policy (`fixed_home`, `permitted_owner_regions`) is never violated.
//! - Killed, witness, draining, or overloaded nodes are never selected as targets.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

use super::demand_telemetry::{
    DemandTelemetryCollector, RangeDemandSample, RttMatrix, PERMILLE_SCALE,
};
use super::failure_domain::MemberLayoutView;
use super::move_range::{classify_move, MoveKind, SplitPolicy};
use super::placement::RangeLoad;

pub const DEFAULT_PERSISTENCE_WINDOWS_MIN: usize = 3;
pub const DEFAULT_COOLDOWN_MS_MIN: u64 = 15 * 60 * 1_000;
pub const DEFAULT_ABORT_BACKOFF_MULTIPLIER: u32 = 2;
pub const DEFAULT_COOLDOWN_MS_MAX: u64 = 24 * 60 * 60 * 1_000;
pub const DEFAULT_BENEFIT_MARGIN_PERMILLE_MIN: u16 = 150;
pub const DEFAULT_MIGRATION_PAYBACK_WINDOWS_MAX: u32 = 60;
pub const DEFAULT_OPS_PER_WINDOW_MIN: u64 = 100;
pub const DEFAULT_HOT_RANGE_BYTES_SPLIT_THRESHOLD: u64 = 256 * 1024 * 1024;
pub const DEFAULT_HOT_RANGE_OPS_SPLIT_THRESHOLD: u64 = 10_000;
pub const DEFAULT_SPLIT_KEY_SKEW_PERMILLE_MAX: u16 = 900;
pub const DEFAULT_TARGET_CAPACITY_UTILIZATION_PERMILLE_MAX: u16 = 850;
pub const DEFAULT_WRITE_OP_WEIGHT: u64 = 2;
pub const DEFAULT_FRESH_READ_OP_WEIGHT: u64 = 1;

const HALF_RANGE_SHARE_PERMILLE: u16 = 500;
const MAX_ABORT_BACKOFF_EXPONENT: u32 = 32;

const _: () = assert!(DEFAULT_PERSISTENCE_WINDOWS_MIN >= 2);
const _: () = assert!(DEFAULT_ABORT_BACKOFF_MULTIPLIER >= 1);
const _: () = assert!(DEFAULT_COOLDOWN_MS_MAX >= DEFAULT_COOLDOWN_MS_MIN);
const _: () = assert!(DEFAULT_BENEFIT_MARGIN_PERMILLE_MIN <= PERMILLE_SCALE);
const _: () = assert!(DEFAULT_SPLIT_KEY_SKEW_PERMILLE_MAX <= PERMILLE_SCALE);
const _: () = assert!(DEFAULT_TARGET_CAPACITY_UTILIZATION_PERMILLE_MAX > 0);
const _: () = assert!(DEFAULT_TARGET_CAPACITY_UTILIZATION_PERMILLE_MAX <= PERMILLE_SCALE);

/// Configurable thresholds governing the placement advisor simulator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdvisorConfig {
    /// Safety switch: defaults strictly to `false` (simulate/advise-only per ADR 0089).
    /// [`PlacementAdvisor::simulate`] is always pure regardless of this flag.
    pub auto_apply: bool,
    /// Consecutive completed windows required to confirm sustained demand.
    pub persistence_windows_min: usize,
    /// Base per-range cooldown in milliseconds after any move or abort.
    pub cooldown_ms_min: u64,
    /// Exponential backoff base raised to `recent_abort_count`.
    pub abort_backoff_multiplier: u32,
    /// Upper cap on effective cooldown duration after repeated aborts.
    pub cooldown_ms_max: u64,
    /// Minimum weighted RTT reduction in permille (`150` = >= 15.0% improvement).
    pub benefit_margin_permille_min: u16,
    /// Maximum steady-traffic windows allowed for migration copy bytes to pay back.
    pub migration_payback_windows_max: u32,
    /// Minimum total operations required in each sustained window.
    pub ops_per_window_min: u64,
    /// Range byte ceiling above which a splittable range prefers [`AdvisorAction::SplitAndMove`].
    pub hot_range_bytes_split_threshold: u64,
    /// Per-window op count at or above which a splittable range prefers
    /// [`AdvisorAction::SplitAndMove`].
    pub hot_range_ops_split_threshold: u64,
    /// Maximum single-key skew in permille where a small hot range can still split cleanly.
    pub split_key_skew_permille_max: u16,
    /// Maximum projected target disk utilization in permille (`1..=1000`).
    pub target_capacity_utilization_permille_max: u16,
    /// Relative weight assigned to write operations in demand-weighted RTT.
    pub write_op_weight: u64,
    /// Relative weight assigned to fresh-read operations in demand-weighted RTT.
    pub fresh_read_op_weight: u64,
}

impl Default for AdvisorConfig {
    fn default() -> Self {
        Self {
            auto_apply: false,
            persistence_windows_min: DEFAULT_PERSISTENCE_WINDOWS_MIN,
            cooldown_ms_min: DEFAULT_COOLDOWN_MS_MIN,
            abort_backoff_multiplier: DEFAULT_ABORT_BACKOFF_MULTIPLIER,
            cooldown_ms_max: DEFAULT_COOLDOWN_MS_MAX,
            benefit_margin_permille_min: DEFAULT_BENEFIT_MARGIN_PERMILLE_MIN,
            migration_payback_windows_max: DEFAULT_MIGRATION_PAYBACK_WINDOWS_MAX,
            ops_per_window_min: DEFAULT_OPS_PER_WINDOW_MIN,
            hot_range_bytes_split_threshold: DEFAULT_HOT_RANGE_BYTES_SPLIT_THRESHOLD,
            hot_range_ops_split_threshold: DEFAULT_HOT_RANGE_OPS_SPLIT_THRESHOLD,
            split_key_skew_permille_max: DEFAULT_SPLIT_KEY_SKEW_PERMILLE_MAX,
            target_capacity_utilization_permille_max:
                DEFAULT_TARGET_CAPACITY_UTILIZATION_PERMILLE_MAX,
            write_op_weight: DEFAULT_WRITE_OP_WEIGHT,
            fresh_read_op_weight: DEFAULT_FRESH_READ_OP_WEIGHT,
        }
    }
}

/// Decoupled capacity and availability view of one cluster member in a region.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionCapacityView {
    pub region: String,
    pub member_id: String,
    pub used_bytes: u64,
    pub capacity_bytes: u64,
    pub is_active_data: bool,
    pub is_draining: bool,
}

impl RegionCapacityView {
    /// Construct a [`RegionCapacityView`] from a [`MemberLayoutView`] and disk usage counters.
    ///
    /// Returns `None` if the member lacks a `region` failure-domain label. Witnesses,
    /// inactive/killed members, and draining members yield `is_active_data = false`.
    pub fn from_member_layout(
        member: &MemberLayoutView,
        used_bytes: u64,
        capacity_bytes: u64,
    ) -> Option<Self> {
        let region = member.failure_domains.region()?.to_owned();
        Some(Self {
            region,
            member_id: member.node_id.clone(),
            used_bytes,
            capacity_bytes,
            is_active_data: member.is_active_data_member(),
            is_draining: member.is_draining,
        })
    }

    /// Whether this member is legally eligible to receive range ownership.
    pub fn is_eligible_target(&self) -> bool {
        self.is_active_data && !self.is_draining && self.capacity_bytes > 0
    }

    /// Projected disk utilization in permille (`0..=1000`, or `> 1000` if over capacity)
    /// after adding `additional_bytes`. Uses ceiling division so utilization is fail-closed.
    pub fn projected_utilization_permille(&self, additional_bytes: u64) -> Option<u16> {
        if self.capacity_bytes == 0 {
            return None;
        }
        let projected_bytes = u128::from(self.used_bytes) + u128::from(additional_bytes);
        let capacity = u128::from(self.capacity_bytes);
        let permille = projected_bytes
            .saturating_mul(u128::from(PERMILLE_SCALE))
            .div_ceil(capacity);
        Some(u16::try_from(permille).unwrap_or(u16::MAX))
    }

    /// Remaining free bytes after placing `additional_bytes` on this member.
    pub fn projected_free_bytes(&self, additional_bytes: u64) -> u64 {
        let projected_used = self.used_bytes.saturating_add(additional_bytes);
        self.capacity_bytes.saturating_sub(projected_used)
    }
}

/// Hard placement residency and splitting constraints for one range.
///
/// `permitted_owner_regions` is fail-closed: an empty set permits no region moves so
/// unconfigured ranges cannot cross residency boundaries.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangePolicyConstraint {
    pub permitted_owner_regions: BTreeSet<String>,
    pub fixed_home: Option<String>,
    pub splittable: bool,
}

impl RangePolicyConstraint {
    /// Whether `region` is explicitly permitted to own this range.
    pub fn is_owner_region_permitted(&self, region: &str) -> bool {
        self.permitted_owner_regions.contains(region)
    }
}

/// Read-only placement snapshot of one range evaluated by [`PlacementAdvisor::simulate`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangePlacementState {
    pub collection: String,
    pub range_id: String,
    pub current_owner_id: String,
    pub current_owner_region: String,
    pub current_epoch: u64,
    pub size_bytes: u64,
    pub last_move_ms: Option<u64>,
    pub recent_abort_count: u32,
    pub policy: RangePolicyConstraint,
}

/// Recommended placement action produced by a dry-run simulation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdvisorAction {
    MoveWhole {
        collection: String,
        range_id: String,
        from_owner_id: String,
        from_region: String,
        to_owner_id: String,
        to_region: String,
    },
    SplitAndMove {
        collection: String,
        range_id: String,
        from_owner_id: String,
        from_region: String,
        to_owner_id: String,
        to_region: String,
    },
}

/// Quantified dry-run latency, WAN-traffic, and migration payback impact of a recommendation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SimulatedMoveImpact {
    pub current_weighted_rtt_ms: f64,
    pub projected_weighted_rtt_ms: f64,
    pub rtt_improvement_permille: u16,
    pub current_cross_region_bytes_per_window: u64,
    pub projected_cross_region_bytes_per_window: u64,
    pub migration_copy_bytes: u64,
    pub estimated_payback_windows: f64,
    pub sustained_windows_verified: usize,
}

/// One dry-run recommendation pairing the proposed action with its quantified impact.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdvisorRecommendation {
    pub action: AdvisorAction,
    pub impact: SimulatedMoveImpact,
    pub source_epoch: u64,
}

/// Explicit, auditable reason why a range was not recommended for relocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdvisorSkipReason {
    FixedHomeLocked,
    SingleOrLowVolumeDemand,
    NotSustainedAcrossWindows,
    CooldownActive,
    DisallowedByPolicy,
    TargetCapacityExceeded,
    MigrationCostExceedsBenefit,
    NoEligibleTargetInRegion,
    AlreadyOptimal,
    MissingRttTelemetry,
}

impl fmt::Display for AdvisorSkipReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::FixedHomeLocked => "range is pinned to a fixed home region",
            Self::SingleOrLowVolumeDemand => {
                "request volume is below the minimum per-window threshold"
            }
            Self::NotSustainedAcrossWindows => {
                "remote demand is not sustained across the required consecutive windows"
            }
            Self::CooldownActive => "range is within its post-move or abort cooldown",
            Self::DisallowedByPolicy => "candidate target region is disallowed by range policy",
            Self::TargetCapacityExceeded => {
                "all eligible targets in the demanding region exceed capacity cap"
            }
            Self::MigrationCostExceedsBenefit => {
                "migration copy cost or RTT benefit fails threshold"
            }
            Self::NoEligibleTargetInRegion => {
                "no active, non-draining data member exists in target region"
            }
            Self::AlreadyOptimal => "range is already owned in the lowest-latency region",
            Self::MissingRttTelemetry => {
                "inter-region RTT telemetry is incomplete for active traffic"
            }
        };
        f.write_str(message)
    }
}

/// Explainable rejection entry for one evaluated range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectedCandidate {
    pub collection: String,
    pub range_id: String,
    pub reason: AdvisorSkipReason,
}

/// Complete, pure dry-run output of [`PlacementAdvisor::simulate`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdvisorSimulationReport {
    pub simulated_at_ms: u64,
    pub auto_apply_enabled: bool,
    pub recommendations: Vec<AdvisorRecommendation>,
    pub rejected: Vec<RejectedCandidate>,
}

/// Pure offline placement advisor and dry-run simulator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementAdvisor {
    config: AdvisorConfig,
}

impl Default for PlacementAdvisor {
    fn default() -> Self {
        Self::new(AdvisorConfig::default())
    }
}

impl PlacementAdvisor {
    /// Construct a [`PlacementAdvisor`] after validating configuration invariants.
    pub fn new(config: AdvisorConfig) -> Self {
        assert!(
            config.persistence_windows_min >= 1,
            "invariant: persistence_windows_min must be >= 1"
        );
        assert!(
            config.abort_backoff_multiplier >= 1,
            "invariant: abort_backoff_multiplier must be >= 1"
        );
        assert!(
            config.benefit_margin_permille_min <= PERMILLE_SCALE,
            "invariant: benefit_margin_permille_min must be <= 1000"
        );
        assert!(
            config.split_key_skew_permille_max <= PERMILLE_SCALE,
            "invariant: split_key_skew_permille_max must be <= 1000"
        );
        assert!(
            (1..=PERMILLE_SCALE).contains(&config.target_capacity_utilization_permille_max),
            "invariant: target_capacity_utilization_permille_max must be in 1..=1000"
        );
        assert!(
            config.write_op_weight > 0 || config.fresh_read_op_weight > 0,
            "invariant: at least one operation weight must be > 0"
        );
        Self { config }
    }

    /// Borrow the active advisor configuration.
    pub fn config(&self) -> &AdvisorConfig {
        &self.config
    }

    /// Compute the effective cooldown in milliseconds given `recent_abort_count`.
    pub fn effective_cooldown_ms(&self, recent_abort_count: u32) -> u64 {
        if self.config.cooldown_ms_min == 0 {
            return 0;
        }
        let cap_ms = self.config.cooldown_ms_max.max(self.config.cooldown_ms_min);
        let multiplier = u64::from(self.config.abort_backoff_multiplier);
        let mut cooldown_ms = self.config.cooldown_ms_min;
        for _ in 0..recent_abort_count.min(MAX_ABORT_BACKOFF_EXPONENT) {
            cooldown_ms = cooldown_ms.saturating_mul(multiplier).min(cap_ms);
            if cooldown_ms == cap_ms {
                break;
            }
        }
        cooldown_ms
    }

    /// Run a pure dry-run simulation over all `ranges` using `members`, windowed
    /// `telemetry`, and `rtt`. Never mutates catalog or input state.
    pub fn simulate(
        &self,
        now_ms: u64,
        ranges: &[RangePlacementState],
        members: &[RegionCapacityView],
        telemetry: &DemandTelemetryCollector,
        rtt: &RttMatrix,
    ) -> AdvisorSimulationReport {
        let mut recommendations = Vec::new();
        let mut rejected = Vec::new();
        let mut simulated_added_bytes: BTreeMap<String, u64> = BTreeMap::new();

        for range in ranges {
            let ctx = SimulationInputs {
                now_ms,
                members,
                telemetry,
                rtt,
                simulated_added_bytes: &simulated_added_bytes,
            };
            match self.evaluate_range(range, &ctx) {
                Ok(recommendation) => {
                    let target_member = match &recommendation.action {
                        AdvisorAction::MoveWhole { to_owner_id, .. }
                        | AdvisorAction::SplitAndMove { to_owner_id, .. } => to_owner_id,
                    };
                    let added = simulated_added_bytes
                        .entry(target_member.clone())
                        .or_insert(0);
                    *added = added.saturating_add(recommendation.impact.migration_copy_bytes);
                    recommendations.push(recommendation);
                }
                Err(reason) => {
                    rejected.push(RejectedCandidate {
                        collection: range.collection.clone(),
                        range_id: range.range_id.clone(),
                        reason,
                    });
                }
            }
        }

        assert_eq!(
            recommendations.len() + rejected.len(),
            ranges.len(),
            "invariant: every evaluated range must be either recommended or explicitly rejected"
        );

        AdvisorSimulationReport {
            simulated_at_ms: now_ms,
            auto_apply_enabled: self.config.auto_apply,
            recommendations,
            rejected,
        }
    }

    fn evaluate_range(
        &self,
        range: &RangePlacementState,
        ctx: &SimulationInputs<'_>,
    ) -> Result<AdvisorRecommendation, AdvisorSkipReason> {
        if range.policy.fixed_home.is_some() {
            return Err(AdvisorSkipReason::FixedHomeLocked);
        }
        if self.is_cooldown_active(range, ctx.now_ms) {
            return Err(AdvisorSkipReason::CooldownActive);
        }

        let windows = ctx
            .telemetry
            .recent_windows(&range.collection, &range.range_id);
        let tail = self.select_sustained_window_tail(windows)?;
        let current_rtts = self.compute_window_rtts(tail, &range.current_owner_region, ctx.rtt)?;
        let avg_current_rtt_ms = mean_f64(&current_rtts);
        let candidate_regions = collect_candidate_regions(range, tail, ctx.members);
        let scored = self.score_candidate_regions(
            tail,
            &current_rtts,
            avg_current_rtt_ms,
            &candidate_regions,
            ctx.rtt,
        );
        if scored.sustained.is_empty() {
            return Err(scored.fallback_rejection());
        }

        let stats = summarize_window_tail(range, tail);
        let move_kind = self.classify_range_move_kind(range, &stats);
        let migration_copy_bytes = match move_kind {
            MoveKind::Whole => stats.effective_size_bytes,
            MoveKind::Split => stats.effective_size_bytes.div_ceil(2),
        };

        let mut best_rejection: Option<AdvisorSkipReason> = None;
        for candidate in &scored.sustained {
            match self.finalize_candidate(
                range,
                tail,
                ctx,
                &stats,
                move_kind,
                migration_copy_bytes,
                candidate,
            ) {
                Ok(recommendation) => return Ok(recommendation),
                Err(reason) => {
                    if best_rejection.is_none() {
                        best_rejection = Some(reason);
                    }
                }
            }
        }
        Err(best_rejection.unwrap_or(AdvisorSkipReason::AlreadyOptimal))
    }

    fn is_cooldown_active(&self, range: &RangePlacementState, now_ms: u64) -> bool {
        let Some(last_move_ms) = range.last_move_ms else {
            return false;
        };
        if now_ms < last_move_ms {
            return true;
        }
        (now_ms - last_move_ms) < self.effective_cooldown_ms(range.recent_abort_count)
    }

    fn select_sustained_window_tail<'a>(
        &self,
        windows: &'a [RangeDemandSample],
    ) -> Result<&'a [RangeDemandSample], AdvisorSkipReason> {
        let Some(latest) = windows.last() else {
            return Err(AdvisorSkipReason::SingleOrLowVolumeDemand);
        };
        if latest.total_ops() < self.config.ops_per_window_min {
            return Err(AdvisorSkipReason::SingleOrLowVolumeDemand);
        }
        if windows.len() < self.config.persistence_windows_min {
            return Err(AdvisorSkipReason::NotSustainedAcrossWindows);
        }
        let tail = &windows[windows.len() - self.config.persistence_windows_min..];
        if tail
            .iter()
            .any(|sample| sample.total_ops() < self.config.ops_per_window_min)
        {
            return Err(AdvisorSkipReason::NotSustainedAcrossWindows);
        }
        Ok(tail)
    }

    fn compute_window_rtts(
        &self,
        tail: &[RangeDemandSample],
        owner_region: &str,
        rtt: &RttMatrix,
    ) -> Result<Vec<f64>, AdvisorSkipReason> {
        let mut rtts = Vec::with_capacity(tail.len());
        for sample in tail {
            let Some(weighted) = window_weighted_rtt_ms(
                sample,
                owner_region,
                rtt,
                self.config.write_op_weight,
                self.config.fresh_read_op_weight,
            ) else {
                return Err(AdvisorSkipReason::MissingRttTelemetry);
            };
            rtts.push(weighted);
        }
        Ok(rtts)
    }

    fn score_candidate_regions(
        &self,
        tail: &[RangeDemandSample],
        current_rtts: &[f64],
        avg_current_rtt_ms: f64,
        candidate_regions: &BTreeSet<String>,
        rtt: &RttMatrix,
    ) -> CandidateRegionScores {
        let mut sustained = Vec::new();
        let mut had_unsustained = false;
        let mut had_low_margin = false;
        let mut had_missing_rtt = false;

        for region in candidate_regions {
            let Ok(cand_rtts) = self.compute_window_rtts(tail, region, rtt) else {
                had_missing_rtt = true;
                continue;
            };
            let better_windows = cand_rtts
                .iter()
                .zip(current_rtts.iter())
                .filter(|&(cand, cur)| *cand < *cur)
                .count();
            if better_windows == 0 {
                continue;
            }
            if better_windows < tail.len() {
                had_unsustained = true;
                continue;
            }

            let margin_windows = cand_rtts
                .iter()
                .zip(current_rtts.iter())
                .filter(|&(cand, cur)| {
                    ratio_to_permille_u16(*cur - *cand, *cur)
                        >= self.config.benefit_margin_permille_min
                })
                .count();
            let avg_projected_rtt_ms = mean_f64(&cand_rtts);
            let rtt_improvement_permille = ratio_to_permille_u16(
                avg_current_rtt_ms - avg_projected_rtt_ms,
                avg_current_rtt_ms,
            );

            if margin_windows == tail.len()
                && rtt_improvement_permille >= self.config.benefit_margin_permille_min
            {
                sustained.push(ScoredCandidateRegion {
                    region: region.clone(),
                    avg_current_rtt_ms,
                    avg_projected_rtt_ms,
                    rtt_improvement_permille,
                    sustained_windows_verified: margin_windows,
                });
            } else if margin_windows > 0 {
                had_unsustained = true;
            } else {
                had_low_margin = true;
            }
        }

        sustained.sort_by(|left, right| {
            left.avg_projected_rtt_ms
                .total_cmp(&right.avg_projected_rtt_ms)
                .then_with(|| left.region.cmp(&right.region))
        });

        CandidateRegionScores {
            sustained,
            had_unsustained,
            had_low_margin,
            had_missing_rtt,
        }
    }

    fn classify_range_move_kind(
        &self,
        range: &RangePlacementState,
        stats: &WindowTailSummary,
    ) -> MoveKind {
        if !range.policy.splittable {
            return MoveKind::Whole;
        }
        let split_policy = SplitPolicy {
            max_whole_move_bytes: self.config.hot_range_bytes_split_threshold,
            hot_traffic_threshold: self.config.hot_range_ops_split_threshold,
        };
        let load = RangeLoad {
            bytes_used: stats.effective_size_bytes,
            read_ops: stats.avg_fresh_reads_per_window,
            write_ops: stats.avg_writes_per_window,
        };
        if classify_move(load, &split_policy) != MoveKind::Split {
            return MoveKind::Whole;
        }
        let large = stats.effective_size_bytes > self.config.hot_range_bytes_split_threshold;
        let skew_allows_split =
            stats.avg_key_skew_permille <= self.config.split_key_skew_permille_max;
        if large || skew_allows_split {
            MoveKind::Split
        } else {
            MoveKind::Whole
        }
    }

    fn finalize_candidate(
        &self,
        range: &RangePlacementState,
        tail: &[RangeDemandSample],
        ctx: &SimulationInputs<'_>,
        stats: &WindowTailSummary,
        move_kind: MoveKind,
        migration_copy_bytes: u64,
        candidate: &ScoredCandidateRegion,
    ) -> Result<AdvisorRecommendation, AdvisorSkipReason> {
        if !range.policy.is_owner_region_permitted(&candidate.region) {
            return Err(AdvisorSkipReason::DisallowedByPolicy);
        }

        let target = self.select_target_member(
            range,
            &candidate.region,
            ctx.members,
            ctx.simulated_added_bytes,
            migration_copy_bytes,
        )?;

        let (projected_wan_bytes, wan_bytes_saved) = project_wan_bytes_for_move(
            tail,
            &candidate.region,
            stats.current_cross_region_bytes_per_window,
            move_kind,
            stats.avg_key_skew_permille,
        );
        let estimated_payback_windows =
            compute_payback_windows(migration_copy_bytes, wan_bytes_saved);
        if !estimated_payback_windows.is_finite()
            || estimated_payback_windows > f64::from(self.config.migration_payback_windows_max)
        {
            return Err(AdvisorSkipReason::MigrationCostExceedsBenefit);
        }

        let action = build_advisor_action(move_kind, range, target, &candidate.region);
        assert!(
            range.policy.is_owner_region_permitted(&candidate.region),
            "invariant: emitted action target region must be permitted by policy"
        );
        assert!(
            target.is_eligible_target(),
            "invariant: emitted action target must be an active non-draining data member"
        );

        Ok(AdvisorRecommendation {
            action,
            impact: SimulatedMoveImpact {
                current_weighted_rtt_ms: candidate.avg_current_rtt_ms,
                projected_weighted_rtt_ms: candidate.avg_projected_rtt_ms,
                rtt_improvement_permille: candidate.rtt_improvement_permille,
                current_cross_region_bytes_per_window: stats.current_cross_region_bytes_per_window,
                projected_cross_region_bytes_per_window: projected_wan_bytes,
                migration_copy_bytes,
                estimated_payback_windows,
                sustained_windows_verified: candidate.sustained_windows_verified,
            },
            source_epoch: range.current_epoch,
        })
    }

    fn select_target_member<'a>(
        &self,
        range: &RangePlacementState,
        target_region: &str,
        members: &'a [RegionCapacityView],
        simulated_added_bytes: &BTreeMap<String, u64>,
        migration_copy_bytes: u64,
    ) -> Result<&'a RegionCapacityView, AdvisorSkipReason> {
        let eligible_in_region: Vec<&RegionCapacityView> = members
            .iter()
            .filter(|member| {
                member.region == target_region
                    && member.member_id != range.current_owner_id
                    && member.is_eligible_target()
            })
            .collect();
        if eligible_in_region.is_empty() {
            return Err(AdvisorSkipReason::NoEligibleTargetInRegion);
        }

        let mut best: Option<(u16, Reverse<u64>, &'a RegionCapacityView)> = None;
        for member in eligible_in_region {
            let prior_added = simulated_added_bytes
                .get(&member.member_id)
                .copied()
                .unwrap_or(0);
            let total_added = prior_added.saturating_add(migration_copy_bytes);
            let Some(utilization_permille) = member.projected_utilization_permille(total_added)
            else {
                continue;
            };
            if utilization_permille > self.config.target_capacity_utilization_permille_max {
                continue;
            }
            let free_bytes = member.projected_free_bytes(total_added);
            let key = (
                utilization_permille,
                Reverse(free_bytes),
                member.member_id.as_str(),
            );
            if best.is_none_or(|(u, f, m)| key < (u, f, m.member_id.as_str())) {
                best = Some((utilization_permille, Reverse(free_bytes), member));
            }
        }
        best.map(|(_, _, member)| member)
            .ok_or(AdvisorSkipReason::TargetCapacityExceeded)
    }
}

struct SimulationInputs<'a> {
    now_ms: u64,
    members: &'a [RegionCapacityView],
    telemetry: &'a DemandTelemetryCollector,
    rtt: &'a RttMatrix,
    simulated_added_bytes: &'a BTreeMap<String, u64>,
}

struct ScoredCandidateRegion {
    region: String,
    avg_current_rtt_ms: f64,
    avg_projected_rtt_ms: f64,
    rtt_improvement_permille: u16,
    sustained_windows_verified: usize,
}

struct CandidateRegionScores {
    sustained: Vec<ScoredCandidateRegion>,
    had_unsustained: bool,
    had_low_margin: bool,
    had_missing_rtt: bool,
}

impl CandidateRegionScores {
    fn fallback_rejection(&self) -> AdvisorSkipReason {
        if self.had_unsustained {
            AdvisorSkipReason::NotSustainedAcrossWindows
        } else if self.had_low_margin {
            AdvisorSkipReason::MigrationCostExceedsBenefit
        } else if self.had_missing_rtt {
            AdvisorSkipReason::MissingRttTelemetry
        } else {
            AdvisorSkipReason::AlreadyOptimal
        }
    }
}

struct WindowTailSummary {
    effective_size_bytes: u64,
    avg_writes_per_window: u64,
    avg_fresh_reads_per_window: u64,
    avg_key_skew_permille: u16,
    current_cross_region_bytes_per_window: u64,
}

fn build_advisor_action(
    move_kind: MoveKind,
    range: &RangePlacementState,
    target: &RegionCapacityView,
    target_region: &str,
) -> AdvisorAction {
    match move_kind {
        MoveKind::Whole => AdvisorAction::MoveWhole {
            collection: range.collection.clone(),
            range_id: range.range_id.clone(),
            from_owner_id: range.current_owner_id.clone(),
            from_region: range.current_owner_region.clone(),
            to_owner_id: target.member_id.clone(),
            to_region: target_region.to_owned(),
        },
        MoveKind::Split => AdvisorAction::SplitAndMove {
            collection: range.collection.clone(),
            range_id: range.range_id.clone(),
            from_owner_id: range.current_owner_id.clone(),
            from_region: range.current_owner_region.clone(),
            to_owner_id: target.member_id.clone(),
            to_region: target_region.to_owned(),
        },
    }
}

fn summarize_window_tail(
    range: &RangePlacementState,
    tail: &[RangeDemandSample],
) -> WindowTailSummary {
    assert!(!tail.is_empty(), "invariant: sustained tail is non-empty");
    let count = u64::try_from(tail.len()).expect("invariant: tail length fits in u64");
    let count_u128 = u128::from(count);

    let total_writes: u128 = tail.iter().map(|w| u128::from(w.total_writes())).sum();
    let total_reads: u128 = tail.iter().map(|w| u128::from(w.total_fresh_reads())).sum();
    let total_wan: u128 = tail
        .iter()
        .map(|w| u128::from(w.cross_region_wan_bytes))
        .sum();
    let total_skew: u64 = tail
        .iter()
        .map(|w| u64::from(w.key_skew_ratio_permille.min(PERMILLE_SCALE)))
        .sum();

    let latest_reported_size = tail.last().map_or(0, |w| w.range_size_bytes);
    let effective_size_bytes = if range.size_bytes > 0 {
        range.size_bytes
    } else {
        latest_reported_size
    };

    WindowTailSummary {
        effective_size_bytes,
        avg_writes_per_window: u64::try_from(total_writes / count_u128).unwrap_or(u64::MAX),
        avg_fresh_reads_per_window: u64::try_from(total_reads / count_u128).unwrap_or(u64::MAX),
        avg_key_skew_permille: u16::try_from(total_skew / count).unwrap_or(PERMILLE_SCALE),
        current_cross_region_bytes_per_window: u64::try_from(total_wan / count_u128)
            .unwrap_or(u64::MAX),
    }
}

fn collect_candidate_regions(
    range: &RangePlacementState,
    tail: &[RangeDemandSample],
    members: &[RegionCapacityView],
) -> BTreeSet<String> {
    let mut regions = BTreeSet::new();
    for sample in tail {
        for origin in sample.origin_regions() {
            if origin != range.current_owner_region {
                regions.insert(origin.to_owned());
            }
        }
    }
    for member in members {
        if member.region != range.current_owner_region {
            regions.insert(member.region.clone());
        }
    }
    for permitted in &range.policy.permitted_owner_regions {
        if *permitted != range.current_owner_region {
            regions.insert(permitted.clone());
        }
    }
    regions
}

fn window_weighted_rtt_ms(
    sample: &RangeDemandSample,
    owner_region: &str,
    rtt: &RttMatrix,
    write_weight: u64,
    fresh_read_weight: u64,
) -> Option<f64> {
    let mut total_weight: u64 = 0;
    let mut weighted_rtt_sum: f64 = 0.0;

    if write_weight > 0 {
        for (origin, &count) in &sample.writes_by_origin_region {
            if count == 0 {
                continue;
            }
            let hop_rtt_ms = rtt.rtt_ms(origin, owner_region)?;
            let weight = count.saturating_mul(write_weight);
            total_weight = total_weight.saturating_add(weight);
            weighted_rtt_sum += u64_to_f64(weight) * hop_rtt_ms;
        }
    }
    if fresh_read_weight > 0 {
        for (origin, &count) in &sample.fresh_reads_by_origin_region {
            if count == 0 {
                continue;
            }
            let hop_rtt_ms = rtt.rtt_ms(origin, owner_region)?;
            let weight = count.saturating_mul(fresh_read_weight);
            total_weight = total_weight.saturating_add(weight);
            weighted_rtt_sum += u64_to_f64(weight) * hop_rtt_ms;
        }
    }

    if total_weight == 0 {
        return None;
    }
    Some(weighted_rtt_sum / u64_to_f64(total_weight))
}

fn project_wan_bytes_for_move(
    tail: &[RangeDemandSample],
    target_region: &str,
    current_wan_bytes_per_window: u64,
    move_kind: MoveKind,
    avg_key_skew_permille: u16,
) -> (u64, u64) {
    assert!(!tail.is_empty(), "invariant: sustained tail is non-empty");
    let count = u128::from(u64::try_from(tail.len()).expect("invariant: tail length fits in u64"));
    let mut projected_whole_wan_sum: u128 = 0;

    for sample in tail {
        let total_ops = sample.total_ops();
        let total_bytes = sample.total_bytes();
        if total_ops == 0 || total_bytes == 0 {
            continue;
        }
        let local_ops = sample.ops_from_region(target_region);
        let remote_ops = total_ops.saturating_sub(local_ops);
        let projected_window_wan =
            (u128::from(total_bytes) * u128::from(remote_ops)).div_ceil(u128::from(total_ops));
        projected_whole_wan_sum = projected_whole_wan_sum.saturating_add(projected_window_wan);
    }

    let projected_whole_wan = u64::try_from(projected_whole_wan_sum / count).unwrap_or(u64::MAX);
    let whole_reduction = current_wan_bytes_per_window.saturating_sub(projected_whole_wan);
    let moved_share_permille = match move_kind {
        MoveKind::Whole => PERMILLE_SCALE,
        MoveKind::Split => avg_key_skew_permille.clamp(HALF_RANGE_SHARE_PERMILLE, PERMILLE_SCALE),
    };
    let effective_reduction = u64::try_from(
        (u128::from(whole_reduction) * u128::from(moved_share_permille))
            / u128::from(PERMILLE_SCALE),
    )
    .unwrap_or(whole_reduction);
    let projected_wan_bytes = current_wan_bytes_per_window.saturating_sub(effective_reduction);
    (projected_wan_bytes, effective_reduction)
}

fn compute_payback_windows(migration_copy_bytes: u64, wan_bytes_saved_per_window: u64) -> f64 {
    if migration_copy_bytes == 0 {
        return 0.0;
    }
    if wan_bytes_saved_per_window == 0 {
        return f64::INFINITY;
    }
    u64_to_f64(migration_copy_bytes) / u64_to_f64(wan_bytes_saved_per_window)
}

fn mean_f64(values: &[f64]) -> f64 {
    assert!(!values.is_empty(), "invariant: mean requires >= 1 value");
    let count = u64::try_from(values.len()).expect("invariant: slice length fits in u64");
    values.iter().sum::<f64>() / u64_to_f64(count)
}

fn u64_to_f64(value: u64) -> f64 {
    let high = u32::try_from(value >> 32).expect("invariant: shifted u64 high 32 bits fit in u32");
    let low = u32::try_from(value & u64::from(u32::MAX))
        .expect("invariant: masked u64 low 32 bits fit in u32");
    f64::from(high) * 4_294_967_296.0 + f64::from(low)
}

fn ratio_to_permille_u16(numerator: f64, denominator: f64) -> u16 {
    if !numerator.is_finite() || !denominator.is_finite() || numerator <= 0.0 || denominator <= 0.0
    {
        return 0;
    }
    let scaled = (numerator / denominator) * f64::from(PERMILLE_SCALE);
    if scaled >= f64::from(PERMILLE_SCALE) {
        return PERMILLE_SCALE;
    }
    let mut low: u16 = 0;
    let mut high: u16 = PERMILLE_SCALE;
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if f64::from(mid) <= scaled {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    low
}

#[cfg(test)]
mod tests {
    use super::super::failure_domain::FailureDomainMap;
    use super::*;

    const WINDOW_MS: u64 = 60_000;
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;

    fn region_set(regions: &[&str]) -> BTreeSet<String> {
        regions.iter().map(|region| (*region).to_owned()).collect()
    }

    fn standard_rtt() -> RttMatrix {
        let mut rtt = RttMatrix::new(500, 1.0);
        assert!(rtt.record_symmetric_sample("us-east", "eu-west", 90.0));
        assert!(rtt.record_symmetric_sample("us-east", "ap-south", 180.0));
        assert!(rtt.record_symmetric_sample("eu-west", "ap-south", 140.0));
        rtt
    }

    fn member_view(region: &str, id: &str, used_gib: u64, cap_gib: u64) -> RegionCapacityView {
        RegionCapacityView {
            region: region.to_owned(),
            member_id: id.to_owned(),
            used_bytes: used_gib * GIB,
            capacity_bytes: cap_gib * GIB,
            is_active_data: true,
            is_draining: false,
        }
    }

    fn member_layout(
        node_id: &str,
        region: &str,
        is_active: bool,
        is_witness: bool,
        is_draining: bool,
    ) -> MemberLayoutView {
        let spec = format!("region={region},zone={region}-a,host={node_id}-host");
        let failure_domains =
            FailureDomainMap::parse_member_spec(&spec).expect("invariant: valid test domain spec");
        MemberLayoutView {
            node_id: node_id.to_owned(),
            is_witness,
            is_voter: true,
            is_active,
            is_draining,
            grpc_addr: format!("10.0.0.1:{node_id}"),
            failure_domains,
        }
    }

    fn healthy_two_region_members() -> Vec<RegionCapacityView> {
        vec![
            member_view("us-east", "us-1", 20, 100),
            member_view("eu-west", "eu-1", 40, 100),
            member_view("eu-west", "eu-2", 15, 100),
        ]
    }

    fn base_range(range_id: &str, size_bytes: u64, splittable: bool) -> RangePlacementState {
        RangePlacementState {
            collection: "accounts".to_owned(),
            range_id: range_id.to_owned(),
            current_owner_id: "us-1".to_owned(),
            current_owner_region: "us-east".to_owned(),
            current_epoch: 7,
            size_bytes,
            last_move_ms: None,
            recent_abort_count: 0,
            policy: RangePolicyConstraint {
                permitted_owner_regions: region_set(&["us-east", "eu-west"]),
                fixed_home: None,
                splittable,
            },
        }
    }

    fn feed_eu_windows(
        collector: &mut DemandTelemetryCollector,
        range_id: &str,
        windows: u64,
        writes: u64,
        reads: u64,
        wan_bytes: u64,
        size_bytes: u64,
        skew_permille: u16,
    ) -> u64 {
        let mut now_ms = collector.active_window_start_ms();
        for _ in 0..windows {
            assert!(collector.record_write("accounts", range_id, "eu-west", writes));
            assert!(collector.record_fresh_read("accounts", range_id, "eu-west", reads));
            assert!(collector.record_wan_bytes("accounts", range_id, 0, wan_bytes));
            assert!(collector.record_range_stats("accounts", range_id, size_bytes, skew_permille));
            now_ms += WINDOW_MS;
            assert_eq!(collector.roll_window(now_ms), 1);
        }
        now_ms
    }

    #[test]
    fn advisor_defaults_to_simulate_only_and_recommends_move_whole_on_sustained_demand() {
        let advisor = PlacementAdvisor::default();
        assert!(!advisor.config().auto_apply);

        let mut collector = DemandTelemetryCollector::new(WINDOW_MS, 0);
        let now_ms = feed_eu_windows(&mut collector, "r-0", 3, 400, 200, 10 * MIB, 50 * MIB, 200);
        let range = base_range("r-0", 50 * MIB, true);
        let members = healthy_two_region_members();
        let report = advisor.simulate(now_ms, &[range], &members, &collector, &standard_rtt());

        assert!(!report.auto_apply_enabled);
        assert!(report.rejected.is_empty());
        assert_eq!(report.recommendations.len(), 1);

        let rec = &report.recommendations[0];
        assert_eq!(rec.source_epoch, 7);
        assert_eq!(
            rec.action,
            AdvisorAction::MoveWhole {
                collection: "accounts".to_owned(),
                range_id: "r-0".to_owned(),
                from_owner_id: "us-1".to_owned(),
                from_region: "us-east".to_owned(),
                to_owner_id: "eu-2".to_owned(),
                to_region: "eu-west".to_owned(),
            }
        );
        assert!((rec.impact.current_weighted_rtt_ms - 90.0).abs() < 1e-6);
        assert!((rec.impact.projected_weighted_rtt_ms - 1.0).abs() < 1e-6);
        assert_eq!(rec.impact.rtt_improvement_permille, 988);
        assert_eq!(rec.impact.current_cross_region_bytes_per_window, 10 * MIB);
        assert_eq!(rec.impact.projected_cross_region_bytes_per_window, 0);
        assert_eq!(rec.impact.migration_copy_bytes, 50 * MIB);
        assert!((rec.impact.estimated_payback_windows - 5.0).abs() < 1e-6);
        assert_eq!(rec.impact.sustained_windows_verified, 3);
    }

    #[test]
    fn negative_control_single_remote_read_or_one_window_spike_never_triggers_move() {
        let advisor = PlacementAdvisor::default();
        let members = healthy_two_region_members();
        let rtt = standard_rtt();
        let range = base_range("r-0", 32 * MIB, true);

        // Single remote read must never trigger a move.
        let mut single_read = DemandTelemetryCollector::new(WINDOW_MS, 0);
        assert!(single_read.record_fresh_read("accounts", "r-0", "eu-west", 1));
        assert!(single_read.record_wan_bytes("accounts", "r-0", 0, 4_096));
        assert_eq!(single_read.roll_window(WINDOW_MS), 1);

        let report = advisor.simulate(
            WINDOW_MS,
            std::slice::from_ref(&range),
            &members,
            &single_read,
            &rtt,
        );
        assert!(report.recommendations.is_empty());
        assert_eq!(
            report.rejected[0].reason,
            AdvisorSkipReason::SingleOrLowVolumeDemand
        );

        // Massive 1-window spike after 2 local US windows must not trigger a move.
        let mut spike = DemandTelemetryCollector::new(WINDOW_MS, 0);
        for step in 1_u64..=2 {
            assert!(spike.record_write("accounts", "r-0", "us-east", 500));
            assert!(spike.record_wan_bytes("accounts", "r-0", 5 * MIB, 0));
            assert_eq!(spike.roll_window(step * WINDOW_MS), 1);
        }
        assert!(spike.record_write("accounts", "r-0", "eu-west", 50_000));
        assert!(spike.record_wan_bytes("accounts", "r-0", 0, 50 * MIB));
        assert_eq!(spike.roll_window(3 * WINDOW_MS), 1);

        let spike_report = advisor.simulate(3 * WINDOW_MS, &[range], &members, &spike, &rtt);
        assert!(spike_report.recommendations.is_empty());
        assert_eq!(
            spike_report.rejected[0].reason,
            AdvisorSkipReason::NotSustainedAcrossWindows
        );
    }

    #[test]
    fn cooldown_and_exponential_abort_backoff_prevent_ping_ponging() {
        let advisor = PlacementAdvisor::new(AdvisorConfig {
            cooldown_ms_min: 100_000,
            abort_backoff_multiplier: 2,
            cooldown_ms_max: 1_000_000,
            ..AdvisorConfig::default()
        });
        assert_eq!(advisor.effective_cooldown_ms(0), 100_000);
        assert_eq!(advisor.effective_cooldown_ms(1), 200_000);
        assert_eq!(advisor.effective_cooldown_ms(2), 400_000);
        assert_eq!(advisor.effective_cooldown_ms(10), 1_000_000);

        let mut collector = DemandTelemetryCollector::new(WINDOW_MS, 0);
        let now_ms = feed_eu_windows(&mut collector, "r-0", 3, 500, 300, 10 * MIB, 40 * MIB, 100);
        let members = healthy_two_region_members();
        let rtt = standard_rtt();

        let mut range = base_range("r-0", 40 * MIB, true);
        range.last_move_ms = Some(now_ms);
        range.recent_abort_count = 2; // 100_000 * 2^2 = 400_000 ms

        let blocked = advisor.simulate(
            now_ms + 399_999,
            std::slice::from_ref(&range),
            &members,
            &collector,
            &rtt,
        );
        assert!(blocked.recommendations.is_empty());
        assert_eq!(
            blocked.rejected[0].reason,
            AdvisorSkipReason::CooldownActive
        );

        let allowed = advisor.simulate(now_ms + 400_000, &[range], &members, &collector, &rtt);
        assert_eq!(allowed.recommendations.len(), 1);
        assert!(allowed.rejected.is_empty());
    }

    #[test]
    fn fixed_home_and_permitted_owner_regions_are_never_violated() {
        let advisor = PlacementAdvisor::default();
        let mut collector = DemandTelemetryCollector::new(WINDOW_MS, 0);
        let now_ms = feed_eu_windows(
            &mut collector,
            "fixed",
            3,
            1_000,
            1_000,
            20 * MIB,
            20 * MIB,
            100,
        );
        let mut policy_col = DemandTelemetryCollector::new(WINDOW_MS, 0);
        let _ = feed_eu_windows(
            &mut policy_col,
            "us-only",
            3,
            1_000,
            1_000,
            20 * MIB,
            20 * MIB,
            100,
        );

        let members = healthy_two_region_members();
        let rtt = standard_rtt();

        let mut fixed_range = base_range("fixed", 20 * MIB, true);
        fixed_range.policy.fixed_home = Some("us-east".to_owned());
        let fixed_report = advisor.simulate(now_ms, &[fixed_range], &members, &collector, &rtt);
        assert!(fixed_report.recommendations.is_empty());
        assert_eq!(
            fixed_report.rejected[0].reason,
            AdvisorSkipReason::FixedHomeLocked
        );

        // Policy excluding eu-west fails closed with DisallowedByPolicy.
        let mut restricted = base_range("us-only", 20 * MIB, true);
        restricted.policy.permitted_owner_regions = region_set(&["us-east"]);
        let policy_report = advisor.simulate(now_ms, &[restricted], &members, &policy_col, &rtt);
        assert!(policy_report.recommendations.is_empty());
        assert_eq!(
            policy_report.rejected[0].reason,
            AdvisorSkipReason::DisallowedByPolicy
        );
    }

    #[test]
    fn hot_large_splittable_range_prefers_split_and_move_over_move_whole() {
        let advisor = PlacementAdvisor::default();
        let members = healthy_two_region_members();
        let rtt = standard_rtt();

        let mut collector = DemandTelemetryCollector::new(WINDOW_MS, 0);
        let now_ms = feed_eu_windows(
            &mut collector,
            "hot",
            3,
            8_000,
            4_000,
            20 * MIB,
            512 * MIB,
            600,
        );
        let splittable = base_range("hot", 512 * MIB, true);

        let split_report = advisor.simulate(
            now_ms,
            std::slice::from_ref(&splittable),
            &members,
            &collector,
            &rtt,
        );
        assert_eq!(split_report.recommendations.len(), 1);
        let rec = &split_report.recommendations[0];
        assert!(matches!(rec.action, AdvisorAction::SplitAndMove { .. }));
        assert_eq!(rec.impact.migration_copy_bytes, 256 * MIB);
        assert_eq!(rec.impact.projected_cross_region_bytes_per_window, 8 * MIB);

        // Non-splittable range falls back to MoveWhole.
        let mut nonsplittable = splittable;
        nonsplittable.policy.splittable = false;
        let whole_report = advisor.simulate(now_ms, &[nonsplittable], &members, &collector, &rtt);
        assert!(matches!(
            whole_report.recommendations[0].action,
            AdvisorAction::MoveWhole { .. }
        ));
        assert_eq!(
            whole_report.recommendations[0].impact.migration_copy_bytes,
            512 * MIB
        );

        // Small hot range with extreme single-key skew (980 > 900) falls back to MoveWhole.
        let mut skew_col = DemandTelemetryCollector::new(WINDOW_MS, 0);
        let skew_now = feed_eu_windows(
            &mut skew_col,
            "skew",
            3,
            9_000,
            3_000,
            10 * MIB,
            64 * MIB,
            980,
        );
        let skewed = base_range("skew", 64 * MIB, true);
        let skew_report = advisor.simulate(skew_now, &[skewed], &members, &skew_col, &rtt);
        assert!(matches!(
            skew_report.recommendations[0].action,
            AdvisorAction::MoveWhole { .. }
        ));
    }

    #[test]
    fn migration_copy_cost_exceeding_payback_budget_is_rejected() {
        let advisor = PlacementAdvisor::default();
        let mut collector = DemandTelemetryCollector::new(WINDOW_MS, 0);
        // 2 GiB range saving only 1 MiB/window -> 2_048 windows payback (> 60 max).
        let now_ms = feed_eu_windows(&mut collector, "heavy", 3, 300, 200, MIB, 2 * GIB, 200);
        let heavy = base_range("heavy", 2 * GIB, false);

        let report = advisor.simulate(
            now_ms,
            &[heavy],
            &healthy_two_region_members(),
            &collector,
            &standard_rtt(),
        );
        assert!(report.recommendations.is_empty());
        assert_eq!(
            report.rejected[0].reason,
            AdvisorSkipReason::MigrationCostExceedsBenefit
        );
    }

    #[test]
    fn placement_advisor_skips_killed_or_overloaded_region_targets() {
        let advisor = PlacementAdvisor::default();
        let rtt = standard_rtt();
        let mut collector = DemandTelemetryCollector::new(WINDOW_MS, 0);
        let now_ms = feed_eu_windows(&mut collector, "r-0", 3, 600, 400, 10 * MIB, 50 * MIB, 200);
        let range = base_range("r-0", 50 * MIB, true);

        // Kill all active data nodes in eu-west; keep a killed node, draining node, and witness.
        let us_owner = member_layout("us-1", "us-east", true, false, false);
        let eu_killed = member_layout("eu-1", "eu-west", false, false, false);
        let eu_draining = member_layout("eu-2", "eu-west", true, false, true);
        let eu_witness = member_layout("eu-w1", "eu-west", true, true, false);

        let killed_members = vec![
            RegionCapacityView::from_member_layout(&us_owner, 10 * GIB, 100 * GIB)
                .expect("invariant: us-1 has region"),
            RegionCapacityView::from_member_layout(&eu_killed, 10 * GIB, 100 * GIB)
                .expect("invariant: eu-1 has region"),
            RegionCapacityView::from_member_layout(&eu_draining, 10 * GIB, 100 * GIB)
                .expect("invariant: eu-2 has region"),
            RegionCapacityView::from_member_layout(&eu_witness, 0, 100 * GIB)
                .expect("invariant: eu-w1 has region"),
        ];
        let killed_report = advisor.simulate(
            now_ms,
            std::slice::from_ref(&range),
            &killed_members,
            &collector,
            &rtt,
        );
        assert!(killed_report.recommendations.is_empty());
        assert_eq!(
            killed_report.rejected[0].reason,
            AdvisorSkipReason::NoEligibleTargetInRegion
        );

        // Active eu-1 at 86% disk utilization exceeds 85% cap -> TargetCapacityExceeded.
        let eu_active = member_layout("eu-1", "eu-west", true, false, false);
        let overloaded = vec![
            RegionCapacityView::from_member_layout(&us_owner, 10 * GIB, 100 * GIB)
                .expect("invariant: us-1 has region"),
            RegionCapacityView::from_member_layout(&eu_active, 86 * GIB, 100 * GIB)
                .expect("invariant: eu-1 has region"),
        ];
        let overloaded_report = advisor.simulate(
            now_ms,
            std::slice::from_ref(&range),
            &overloaded,
            &collector,
            &rtt,
        );
        assert!(overloaded_report.recommendations.is_empty());
        assert_eq!(
            overloaded_report.rejected[0].reason,
            AdvisorSkipReason::TargetCapacityExceeded
        );

        // Recovering eu-1 with capacity headroom unlocks the dry-run recommendation.
        let healthy = vec![
            RegionCapacityView::from_member_layout(&us_owner, 10 * GIB, 100 * GIB)
                .expect("invariant: us-1 has region"),
            RegionCapacityView::from_member_layout(&eu_active, 20 * GIB, 100 * GIB)
                .expect("invariant: eu-1 has region"),
        ];
        let recovered = advisor.simulate(now_ms, &[range], &healthy, &collector, &rtt);
        assert_eq!(recovered.recommendations.len(), 1);
        assert!(recovered.rejected.is_empty());
    }

    #[test]
    fn simulation_tracks_cumulative_target_capacity_across_ranges() {
        let advisor = PlacementAdvisor::default();
        let rtt = standard_rtt();
        let mut collector = DemandTelemetryCollector::new(WINDOW_MS, 0);
        let mut now_ms = 0;
        for _ in 0..3 {
            for rid in ["r-a", "r-b"] {
                assert!(collector.record_write("accounts", rid, "eu-west", 500));
                assert!(collector.record_wan_bytes("accounts", rid, 0, 200 * MIB));
                assert!(collector.record_range_stats("accounts", rid, 10 * GIB, 200));
            }
            now_ms += WINDOW_MS;
            assert_eq!(collector.roll_window(now_ms), 1);
        }

        // Single eu-west node at 70 GiB / 100 GiB fits one 10 GiB range (80%), not two (90%).
        let members = vec![
            member_view("us-east", "us-1", 30, 100),
            member_view("eu-west", "eu-1", 70, 100),
        ];
        let ranges = vec![
            base_range("r-a", 10 * GIB, false),
            base_range("r-b", 10 * GIB, false),
        ];
        let report = advisor.simulate(now_ms, &ranges, &members, &collector, &rtt);
        assert_eq!(report.recommendations.len(), 1);
        assert_eq!(report.rejected.len(), 1);
        assert_eq!(report.rejected[0].range_id, "r-b");
        assert_eq!(
            report.rejected[0].reason,
            AdvisorSkipReason::TargetCapacityExceeded
        );
    }
}
