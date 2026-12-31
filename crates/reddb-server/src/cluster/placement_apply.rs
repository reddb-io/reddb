use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use reddb_rql::ast::PlacementOptionsSpec;
use serde::{Deserialize, Serialize};

use super::failure_domain::MemberLayoutView;
use super::placement_advisor::{
    AdvisorAction, AdvisorConfig, AdvisorRecommendation, PlacementAdvisor, RangePlacementState,
    RegionCapacityView, DEFAULT_TARGET_CAPACITY_UTILIZATION_PERMILLE_MAX,
};
use super::placement_ddl::{compile_placement_spec, PlacementDdlError};
use super::placement_policy::{
    resolve_effective_policy, validate_policy_against_topology, DurabilityFloor,
    EffectivePlacementPolicy, LegalPlacementPlan, PlacementPolicyLayer, PlacementPolicyStore,
    PolicyLevel, PolicyViolation, POLICY_STORE_SCHEMA_VERSION,
};

pub const DEFAULT_APPLY_MAX_MOVES: usize = 2;
pub const MAX_APPLY_MOVES_LIMIT: usize = 16;
pub const DEFAULT_APPLY_MAX_SPLITS: usize = 1;
pub const MAX_APPLY_SPLITS_LIMIT: usize = 8;
pub const MAX_TRACKED_MOVE_HISTORY_RANGES: usize = 4_096;
pub const DEFAULT_POLICY_DATABASE: &str = "default";

const DEFAULT_SURVIVE_ZONE_REPLICAS: usize = 3;

const _: () = assert!(DEFAULT_APPLY_MAX_MOVES <= MAX_APPLY_MOVES_LIMIT);
const _: () = assert!(DEFAULT_APPLY_MAX_SPLITS <= MAX_APPLY_SPLITS_LIMIT);
const _: () = assert!(MAX_APPLY_MOVES_LIMIT == 16);
const _: () = assert!(MAX_APPLY_SPLITS_LIMIT == 8);
const _: () = assert!(MAX_TRACKED_MOVE_HISTORY_RANGES > 0);
const _: () = assert!(DEFAULT_TARGET_CAPACITY_UTILIZATION_PERMILLE_MAX == 850);

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementApplyRequest {
    #[serde(default)]
    pub collection: Option<String>,
    #[serde(default)]
    pub max_moves: Option<usize>,
    #[serde(default)]
    pub max_splits: Option<usize>,
    #[serde(default)]
    pub dry_run: Option<bool>,
    #[serde(default)]
    pub expected_catalog_version: Option<u64>,
}

impl PlacementApplyRequest {
    pub fn effective_collection(&self) -> Option<&str> {
        self.collection
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
    }

    pub fn effective_max_moves(&self) -> usize {
        self.max_moves
            .unwrap_or(DEFAULT_APPLY_MAX_MOVES)
            .min(MAX_APPLY_MOVES_LIMIT)
    }

    pub fn effective_max_splits(&self) -> usize {
        self.max_splits
            .unwrap_or(DEFAULT_APPLY_MAX_SPLITS)
            .min(MAX_APPLY_SPLITS_LIMIT)
    }

    pub fn is_dry_run(&self) -> bool {
        self.dry_run.unwrap_or(false)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveHistoryEntry {
    pub last_move_ms: Option<u64>,
    pub recent_abort_count: u32,
}

#[derive(Debug, Clone, Default)]
pub struct RangeMoveHistory {
    entries: BTreeMap<(String, String), MoveHistoryEntry>,
}

impl RangeMoveHistory {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_success(&mut self, collection: &str, range_id: &str, now_ms: u64) {
        let collection = collection.trim();
        let range_id = range_id.trim();
        if collection.is_empty() || range_id.is_empty() {
            return;
        }
        let key = (collection.to_owned(), range_id.to_owned());
        self.evict_oldest_if_full(&key);
        self.entries.insert(
            key,
            MoveHistoryEntry {
                last_move_ms: Some(now_ms),
                recent_abort_count: 0,
            },
        );
        assert!(
            self.entries.len() <= MAX_TRACKED_MOVE_HISTORY_RANGES,
            "invariant: range move history stays strictly bounded"
        );
    }

    pub fn record_abort(&mut self, collection: &str, range_id: &str, now_ms: u64) {
        let collection = collection.trim();
        let range_id = range_id.trim();
        if collection.is_empty() || range_id.is_empty() {
            return;
        }
        let key = (collection.to_owned(), range_id.to_owned());
        self.evict_oldest_if_full(&key);
        let entry = self.entries.entry(key).or_default();
        entry.last_move_ms = Some(now_ms);
        entry.recent_abort_count = entry.recent_abort_count.saturating_add(1);
        assert!(
            self.entries.len() <= MAX_TRACKED_MOVE_HISTORY_RANGES,
            "invariant: range move history stays strictly bounded"
        );
    }

    pub fn get(&self, collection: &str, range_id: &str) -> MoveHistoryEntry {
        self.entries
            .get(&(collection.trim().to_owned(), range_id.trim().to_owned()))
            .copied()
            .unwrap_or_default()
    }

    pub fn snapshot(&self) -> BTreeMap<(String, String), MoveHistoryEntry> {
        self.entries.clone()
    }

    fn evict_oldest_if_full(&mut self, incoming_key: &(String, String)) {
        if self.entries.len() < MAX_TRACKED_MOVE_HISTORY_RANGES
            || self.entries.contains_key(incoming_key)
        {
            return;
        }
        let mut oldest_key: Option<(u64, &(String, String))> = None;
        for (key, entry) in &self.entries {
            let ts = entry.last_move_ms.unwrap_or(0);
            if oldest_key.is_none_or(|(best_ts, best_key)| (ts, key) < (best_ts, best_key)) {
                oldest_key = Some((ts, key));
            }
        }
        if let Some((_, key)) = oldest_key {
            let key_owned = key.clone();
            self.entries.remove(&key_owned);
        }
    }
}

pub fn cooldown_remaining_ms(
    entry: MoveHistoryEntry,
    now_ms: u64,
    advisor: &PlacementAdvisor,
) -> Option<u64> {
    let last_move_ms = entry.last_move_ms?;
    let effective_cooldown = advisor.effective_cooldown_ms(entry.recent_abort_count);
    if effective_cooldown == 0 {
        return None;
    }
    if now_ms < last_move_ms {
        return Some(effective_cooldown);
    }
    let elapsed_ms = now_ms - last_move_ms;
    if elapsed_ms < effective_cooldown {
        Some(effective_cooldown - elapsed_ms)
    } else {
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacementApplyActionKind {
    MoveWhole,
    SplitAndMove,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum PlacementApplyActionOutcome {
    Applied,
    DryRunPlanned,
    Skipped { reason: String },
    Failed { error: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementApplyActionRecord {
    pub collection: String,
    pub range_id: u64,
    pub action_kind: PlacementApplyActionKind,
    pub from_owner_id: String,
    pub from_region: String,
    pub to_owner_id: String,
    pub to_region: String,
    pub source_epoch: u64,
    pub migration_copy_bytes: u64,
    pub outcome: PlacementApplyActionOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementApplyReport {
    pub ok: bool,
    pub catalog_version: u64,
    pub dry_run: bool,
    pub considered: usize,
    pub planned: usize,
    pub applied: usize,
    pub skipped: usize,
    pub failed: usize,
    pub actions: Vec<PlacementApplyActionRecord>,
}

impl PlacementApplyReport {
    pub fn from_actions(
        catalog_version: u64,
        dry_run: bool,
        actions: Vec<PlacementApplyActionRecord>,
    ) -> Self {
        let mut planned = 0usize;
        let mut applied = 0usize;
        let mut skipped = 0usize;
        let mut failed = 0usize;
        for action in &actions {
            match action.outcome {
                PlacementApplyActionOutcome::Applied => applied += 1,
                PlacementApplyActionOutcome::DryRunPlanned => planned += 1,
                PlacementApplyActionOutcome::Skipped { .. } => skipped += 1,
                PlacementApplyActionOutcome::Failed { .. } => failed += 1,
            }
        }
        let considered = actions.len();
        assert_eq!(
            considered,
            planned + applied + skipped + failed,
            "invariant: apply report counters must partition considered actions"
        );
        if dry_run {
            assert_eq!(
                applied, 0,
                "invariant: dry-run apply report must never record applied mutations"
            );
        }
        Self {
            ok: failed == 0,
            catalog_version,
            dry_run,
            considered,
            planned,
            applied,
            skipped,
            failed,
            actions,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlacementApplyError {
    CatalogVersionConflict { expected: u64, actual: u64 },
    InvalidRequest(String),
}

impl fmt::Display for PlacementApplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CatalogVersionConflict { expected, actual } => write!(
                f,
                "expected_catalog_version mismatch: expected {expected}, actual {actual}"
            ),
            Self::InvalidRequest(msg) => write!(f, "invalid placement apply request: {msg}"),
        }
    }
}

impl std::error::Error for PlacementApplyError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedGuardedAction {
    pub collection: String,
    pub range_id: u64,
    pub action_kind: PlacementApplyActionKind,
    pub from_owner_id: String,
    pub from_region: String,
    pub to_owner_id: String,
    pub to_region: String,
    pub source_epoch: u64,
    pub migration_copy_bytes: u64,
}

impl PlannedGuardedAction {
    pub fn into_record(self, outcome: PlacementApplyActionOutcome) -> PlacementApplyActionRecord {
        PlacementApplyActionRecord {
            collection: self.collection,
            range_id: self.range_id,
            action_kind: self.action_kind,
            from_owner_id: self.from_owner_id,
            from_region: self.from_region,
            to_owner_id: self.to_owner_id,
            to_region: self.to_region,
            source_epoch: self.source_epoch,
            migration_copy_bytes: self.migration_copy_bytes,
            outcome,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GuardedApplyPlan {
    pub catalog_version: u64,
    pub dry_run: bool,
    pub planned: Vec<PlannedGuardedAction>,
    pub skipped: Vec<PlacementApplyActionRecord>,
}

impl GuardedApplyPlan {
    pub fn into_dry_run_report(self) -> PlacementApplyReport {
        let mut actions = Vec::with_capacity(self.planned.len() + self.skipped.len());
        for item in self.planned {
            actions.push(item.into_record(PlacementApplyActionOutcome::DryRunPlanned));
        }
        actions.extend(self.skipped);
        sort_action_records(&mut actions);
        PlacementApplyReport::from_actions(self.catalog_version, true, actions)
    }
}

pub struct GuardedApplyPlanInputs<'a> {
    pub now_ms: u64,
    pub request: &'a PlacementApplyRequest,
    pub catalog_version: u64,
    pub recommendations: &'a [AdvisorRecommendation],
    pub live_ranges: &'a BTreeMap<(String, u64), RangePlacementState>,
    pub logical_partitions: &'a BTreeMap<(String, u64), Option<String>>,
    pub range_slot_widths: &'a BTreeMap<(String, u64), u16>,
    pub live_members: &'a BTreeMap<String, RegionCapacityView>,
    pub healthy_admitted_members: &'a BTreeSet<String>,
    pub policy_store: &'a PlacementPolicyStore,
    pub database: &'a str,
    pub member_layout_views: &'a [MemberLayoutView],
    pub advisor_config: &'a AdvisorConfig,
}

pub fn plan_guarded_apply(
    inputs: &GuardedApplyPlanInputs<'_>,
) -> Result<GuardedApplyPlan, PlacementApplyError> {
    if let Some(expected) = inputs.request.expected_catalog_version {
        if expected != inputs.catalog_version {
            return Err(PlacementApplyError::CatalogVersionConflict {
                expected,
                actual: inputs.catalog_version,
            });
        }
    }
    let advisor = PlacementAdvisor::new(inputs.advisor_config.clone());
    let max_moves = inputs.request.effective_max_moves();
    let max_splits = inputs.request.effective_max_splits();
    let collection_filter = inputs.request.effective_collection();
    let database = normalize_database_name(inputs.database);

    let mut planned = Vec::new();
    let mut skipped = Vec::new();
    let mut accepted_moves = 0usize;
    let mut accepted_splits = 0usize;
    let mut planned_added_bytes: BTreeMap<String, u64> = BTreeMap::new();

    for recommendation in inputs.recommendations {
        let candidate = match extract_candidate_action(recommendation) {
            Ok(candidate) => candidate,
            Err((record, reason)) => {
                skipped.push(PlacementApplyActionRecord {
                    outcome: PlacementApplyActionOutcome::Skipped { reason },
                    ..record
                });
                continue;
            }
        };
        if let Some(filter) = collection_filter {
            if candidate.collection != filter {
                continue;
            }
        }
        let budget_skip = match candidate.action_kind {
            PlacementApplyActionKind::MoveWhole if accepted_moves >= max_moves => {
                Some(format!("max_moves budget reached ({max_moves})"))
            }
            PlacementApplyActionKind::SplitAndMove if accepted_splits >= max_splits => {
                Some(format!("max_splits budget reached ({max_splits})"))
            }
            _ => None,
        };
        if let Some(reason) = budget_skip {
            skipped.push(candidate.into_record(PlacementApplyActionOutcome::Skipped { reason }));
            continue;
        }
        if let Err(reason) = validate_candidate_against_live_state(
            &candidate,
            inputs,
            &advisor,
            database,
            &planned_added_bytes,
        ) {
            skipped.push(candidate.into_record(PlacementApplyActionOutcome::Skipped { reason }));
            continue;
        }
        let added = planned_added_bytes
            .entry(candidate.to_owner_id.clone())
            .or_insert(0);
        *added = added.saturating_add(candidate.migration_copy_bytes);
        match candidate.action_kind {
            PlacementApplyActionKind::MoveWhole => accepted_moves += 1,
            PlacementApplyActionKind::SplitAndMove => accepted_splits += 1,
        }
        planned.push(candidate);
    }

    assert!(
        accepted_moves <= max_moves && accepted_moves <= MAX_APPLY_MOVES_LIMIT,
        "invariant: planned whole-range moves must stay within max_moves bound"
    );
    assert!(
        accepted_splits <= max_splits && accepted_splits <= MAX_APPLY_SPLITS_LIMIT,
        "invariant: planned split-and-move actions must stay within max_splits bound"
    );

    Ok(GuardedApplyPlan {
        catalog_version: inputs.catalog_version,
        dry_run: inputs.request.is_dry_run(),
        planned,
        skipped,
    })
}

pub fn sort_action_records(actions: &mut [PlacementApplyActionRecord]) {
    actions.sort_unstable_by(|left, right| {
        left.collection
            .cmp(&right.collection)
            .then_with(|| left.range_id.cmp(&right.range_id))
            .then_with(|| left.to_owner_id.cmp(&right.to_owner_id))
    });
}

fn validate_candidate_against_live_state(
    candidate: &PlannedGuardedAction,
    inputs: &GuardedApplyPlanInputs<'_>,
    advisor: &PlacementAdvisor,
    database: &str,
    planned_added_bytes: &BTreeMap<String, u64>,
) -> Result<(), String> {
    let range_key = (candidate.collection.clone(), candidate.range_id);
    let Some(live_range) = inputs.live_ranges.get(&range_key) else {
        return Err("range no longer exists in live catalog".to_owned());
    };
    if live_range.current_owner_id != candidate.from_owner_id {
        return Err(format!(
            "range owner changed since advice generation (expected {}, actual {})",
            candidate.from_owner_id, live_range.current_owner_id
        ));
    }
    if live_range.current_epoch != candidate.source_epoch {
        return Err(format!(
            "range epoch changed since advice generation (expected {}, actual {})",
            candidate.source_epoch, live_range.current_epoch
        ));
    }
    if live_range.current_owner_id == candidate.to_owner_id {
        return Err("range is already owned by target member".to_owned());
    }
    if candidate.action_kind == PlacementApplyActionKind::SplitAndMove {
        if !live_range.policy.splittable {
            return Err("range is marked non-splittable by placement metadata".to_owned());
        }
        if let Some(&slot_width) = inputs.range_slot_widths.get(&range_key) {
            if slot_width < 2 {
                return Err(format!(
                    "range covers fewer than 2 slots ({slot_width}) and cannot be split"
                ));
            }
        }
    }
    let history = MoveHistoryEntry {
        last_move_ms: live_range.last_move_ms,
        recent_abort_count: live_range.recent_abort_count,
    };
    if let Some(remaining_ms) = cooldown_remaining_ms(history, inputs.now_ms, advisor) {
        return Err(format!(
            "range cooldown active ({remaining_ms}ms remaining, recent_aborts={})",
            history.recent_abort_count
        ));
    }
    if !inputs
        .healthy_admitted_members
        .contains(&candidate.to_owner_id)
    {
        return Err(format!(
            "target member `{}` is not healthy, admitted, and active",
            candidate.to_owner_id
        ));
    }
    let Some(target_member) = inputs.live_members.get(&candidate.to_owner_id) else {
        return Err(format!(
            "target member `{}` missing from live capacity view",
            candidate.to_owner_id
        ));
    };
    if !target_member.is_eligible_target() {
        return Err(format!(
            "target member `{}` is ineligible (witness, draining, or zero capacity)",
            candidate.to_owner_id
        ));
    }
    if target_member.region != candidate.to_region {
        return Err(format!(
            "target member `{}` region changed since advice generation (expected {}, actual {})",
            candidate.to_owner_id, candidate.to_region, target_member.region
        ));
    }
    let prior_added = planned_added_bytes
        .get(&candidate.to_owner_id)
        .copied()
        .unwrap_or(0);
    let total_added = prior_added.saturating_add(candidate.migration_copy_bytes);
    let cap_permille = inputs
        .advisor_config
        .target_capacity_utilization_permille_max;
    let Some(projected_permille) = target_member.projected_utilization_permille(total_added) else {
        return Err(format!(
            "target member `{}` has zero reported capacity",
            candidate.to_owner_id
        ));
    };
    if projected_permille > cap_permille {
        return Err(format!(
            "target member `{}` projected capacity utilization ({projected_permille} permille) exceeds cap ({cap_permille} permille)",
            candidate.to_owner_id
        ));
    }
    if live_range.policy.fixed_home.is_some() {
        return Err("range is pinned to a fixed_home region".to_owned());
    }
    if !live_range
        .policy
        .is_owner_region_permitted(&candidate.to_region)
    {
        return Err(format!(
            "target region `{}` disallowed by range placement policy",
            candidate.to_region
        ));
    }
    let partition = inputs
        .logical_partitions
        .get(&range_key)
        .and_then(Option::as_deref);
    let effective = inputs
        .policy_store
        .resolve_effective_policy(database, &candidate.collection, partition)
        .map_err(|err| format!("placement policy invalid: {err}"))?;
    if effective.fixed_home.is_some() {
        return Err("range is pinned to a fixed_home region by effective policy".to_owned());
    }
    if !effective.is_owner_region_permitted(&candidate.to_region) {
        return Err(format!(
            "target region `{}` disallowed by effective placement policy",
            candidate.to_region
        ));
    }
    if !inputs.member_layout_views.is_empty() {
        validate_policy_against_topology(&effective, inputs.member_layout_views)
            .map_err(|err| format!("topology does not satisfy placement policy: {err}"))?;
    }
    Ok(())
}

fn extract_candidate_action(
    recommendation: &AdvisorRecommendation,
) -> Result<PlannedGuardedAction, (PlacementApplyActionRecord, String)> {
    let (action_kind, collection, range_id_str, from_owner_id, from_region, to_owner_id, to_region) =
        match &recommendation.action {
            AdvisorAction::MoveWhole {
                collection,
                range_id,
                from_owner_id,
                from_region,
                to_owner_id,
                to_region,
            } => (
                PlacementApplyActionKind::MoveWhole,
                collection,
                range_id,
                from_owner_id,
                from_region,
                to_owner_id,
                to_region,
            ),
            AdvisorAction::SplitAndMove {
                collection,
                range_id,
                from_owner_id,
                from_region,
                to_owner_id,
                to_region,
            } => (
                PlacementApplyActionKind::SplitAndMove,
                collection,
                range_id,
                from_owner_id,
                from_region,
                to_owner_id,
                to_region,
            ),
        };
    let Ok(range_id) = range_id_str.trim().parse::<u64>() else {
        return Err((
            PlacementApplyActionRecord {
                collection: collection.clone(),
                range_id: 0,
                action_kind,
                from_owner_id: from_owner_id.clone(),
                from_region: from_region.clone(),
                to_owner_id: to_owner_id.clone(),
                to_region: to_region.clone(),
                source_epoch: recommendation.source_epoch,
                migration_copy_bytes: recommendation.impact.migration_copy_bytes,
                outcome: PlacementApplyActionOutcome::Skipped {
                    reason: String::new(),
                },
            },
            format!("invalid numeric range_id {range_id_str:?} in recommendation"),
        ));
    };
    Ok(PlannedGuardedAction {
        collection: collection.clone(),
        range_id,
        action_kind,
        from_owner_id: from_owner_id.clone(),
        from_region: from_region.clone(),
        to_owner_id: to_owner_id.clone(),
        to_region: to_region.clone(),
        source_epoch: recommendation.source_epoch,
        migration_copy_bytes: recommendation.impact.migration_copy_bytes,
    })
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementPolicySpecInput {
    #[serde(default)]
    pub primary_region: Option<String>,
    #[serde(default)]
    pub regions: Option<Vec<String>>,
    #[serde(default)]
    pub owner_regions: Option<Vec<String>>,
    #[serde(default)]
    pub replica_regions: Option<Vec<String>>,
    #[serde(default)]
    pub snapshot_regions: Option<Vec<String>>,
    #[serde(default)]
    pub recovery_regions: Option<Vec<String>>,
    #[serde(default)]
    pub required_regions: Option<Vec<String>>,
    #[serde(default)]
    pub preferred_regions: Option<Vec<String>>,
    #[serde(default)]
    pub preferred_home: Option<String>,
    #[serde(default)]
    pub fixed_home: Option<String>,
    #[serde(default)]
    pub survive: Option<String>,
    #[serde(default)]
    pub locality: Option<String>,
    #[serde(default)]
    pub min_replicas: Option<usize>,
    #[serde(default)]
    pub min_regions: Option<usize>,
    #[serde(default)]
    pub colocate_with: Option<String>,
    #[serde(default)]
    pub spread_key: Option<String>,
    #[serde(default, alias = "min_durability")]
    pub durability_floor: Option<DurabilityFloor>,
}

impl PlacementPolicySpecInput {
    pub fn is_empty(&self) -> bool {
        self.primary_region.is_none()
            && self.regions.is_none()
            && self.owner_regions.is_none()
            && self.replica_regions.is_none()
            && self.snapshot_regions.is_none()
            && self.recovery_regions.is_none()
            && self.required_regions.is_none()
            && self.preferred_regions.is_none()
            && self.preferred_home.is_none()
            && self.fixed_home.is_none()
            && self.survive.is_none()
            && self.locality.is_none()
            && self.min_replicas.is_none()
            && self.min_regions.is_none()
            && self.colocate_with.is_none()
            && self.spread_key.is_none()
            && self.durability_floor.is_none()
    }

    fn is_colocate_only(&self) -> bool {
        self.colocate_with.is_some()
            && self.primary_region.is_none()
            && self.regions.is_none()
            && self.owner_regions.is_none()
            && self.replica_regions.is_none()
            && self.snapshot_regions.is_none()
            && self.recovery_regions.is_none()
            && self.required_regions.is_none()
            && self.preferred_regions.is_none()
            && self.preferred_home.is_none()
            && self.fixed_home.is_none()
            && self.survive.is_none()
            && self.locality.is_none()
            && self.min_replicas.is_none()
            && self.min_regions.is_none()
            && self.spread_key.is_none()
            && self.durability_floor.is_none()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutPlacementPolicyRequest {
    pub level: PolicyLevel,
    #[serde(default)]
    pub database: Option<String>,
    #[serde(default)]
    pub collection: Option<String>,
    #[serde(default)]
    pub partition: Option<String>,
    #[serde(default)]
    pub policy: PlacementPolicySpecInput,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutPlacementPolicyResult {
    pub level: PolicyLevel,
    pub database: String,
    pub collection: Option<String>,
    pub partition: Option<String>,
    pub colocate_with: Option<String>,
    pub effective: EffectivePlacementPolicy,
    pub legal_plan: LegalPlacementPlan,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlacementPolicyApiError {
    InvalidRequest(String),
    Ddl(PlacementDdlError),
    Violation(PolicyViolation),
}

impl fmt::Display for PlacementPolicyApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRequest(msg) => write!(f, "invalid placement policy request: {msg}"),
            Self::Ddl(err) => write!(f, "{err}"),
            Self::Violation(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for PlacementPolicyApiError {}

impl From<PlacementDdlError> for PlacementPolicyApiError {
    fn from(value: PlacementDdlError) -> Self {
        Self::Ddl(value)
    }
}

impl From<PolicyViolation> for PlacementPolicyApiError {
    fn from(value: PolicyViolation) -> Self {
        Self::Violation(value)
    }
}

pub fn apply_put_placement_policy(
    store: &mut PlacementPolicyStore,
    request: &PutPlacementPolicyRequest,
    members: &[MemberLayoutView],
) -> Result<PutPlacementPolicyResult, PlacementPolicyApiError> {
    if request.policy.is_empty() {
        return Err(PlacementPolicyApiError::InvalidRequest(
            "policy must specify at least one placement option".to_owned(),
        ));
    }
    let database = resolve_database_scope(request.database.as_deref())?;
    let (collection, partition) = validate_policy_level_scope(request)?;
    if request.policy.colocate_with.is_some() && request.level != PolicyLevel::Collection {
        return Err(PlacementPolicyApiError::InvalidRequest(
            "colocate_with is only permitted for collection-level placement policies".to_owned(),
        ));
    }

    let parent_min_replicas =
        resolve_parent_min_replicas(store, request.level, &database, collection.as_deref());
    let (layer, colocate_with) = compile_policy_spec_input(&request.policy, parent_min_replicas)?;

    let mut candidate = store.clone();
    let effective = match request.level {
        PolicyLevel::Database => candidate.set_database_policy(&database, layer)?,
        PolicyLevel::Collection => {
            let coll = collection
                .as_deref()
                .expect("invariant: collection scope validated for collection policy");
            if request.policy.is_colocate_only() {
                let target = colocate_with
                    .as_deref()
                    .expect("invariant: colocate-only policy contains validated target");
                let inherited_layer = candidate
                    .collection_policy(&database, coll)
                    .is_none()
                    .then(|| candidate.collection_policy(&database, target).cloned())
                    .flatten();
                if let Some(target_layer) = inherited_layer {
                    candidate.set_collection_policy(&database, coll, target_layer)?;
                }
                candidate.set_colocate_with(&database, coll, target)?;
                candidate.resolve_effective_policy(&database, coll, None)?
            } else {
                let resolved = candidate.set_collection_policy(&database, coll, layer)?;
                if let Some(target) = colocate_with.as_deref() {
                    candidate.set_colocate_with(&database, coll, target)?;
                }
                resolved
            }
        }
        PolicyLevel::Partition => {
            let coll = collection
                .as_deref()
                .expect("invariant: collection scope validated for partition policy");
            let part = partition
                .as_deref()
                .expect("invariant: partition scope validated for partition policy");
            candidate.set_partition_policy(&database, coll, part, layer)?
        }
    };

    let legal_plan = validate_policy_against_topology(&effective, members)?;
    *store = candidate;

    Ok(PutPlacementPolicyResult {
        level: request.level,
        database,
        collection,
        partition,
        colocate_with,
        effective,
        legal_plan,
    })
}

pub fn render_policy_store_json(
    store: &PlacementPolicyStore,
    database: Option<&str>,
    collection: Option<&str>,
    partition: Option<&str>,
) -> Result<serde_json::Value, PlacementPolicyApiError> {
    let db_filter = database.map(str::trim).filter(|s| !s.is_empty());
    let coll_filter = collection.map(str::trim).filter(|s| !s.is_empty());
    let part_filter = partition.map(str::trim).filter(|s| !s.is_empty());
    if part_filter.is_some() && coll_filter.is_none() {
        return Err(PlacementPolicyApiError::InvalidRequest(
            "query parameter `partition` requires `collection`".to_owned(),
        ));
    }
    let serialized = serde_json::to_value(store)
        .expect("invariant: PlacementPolicyStore always serializes to JSON");
    let serde_json::Value::Object(mut obj) = serialized else {
        panic!("invariant: PlacementPolicyStore serializes to a JSON object");
    };
    obj.insert("ok".to_owned(), serde_json::Value::Bool(true));
    obj.entry("schema_version".to_owned())
        .or_insert_with(|| serde_json::Value::from(POLICY_STORE_SCHEMA_VERSION));

    if let Some(coll) = coll_filter {
        let db = db_filter.unwrap_or(DEFAULT_POLICY_DATABASE);
        let effective = store.resolve_effective_policy(db, coll, part_filter)?;
        obj.insert(
            "scope".to_owned(),
            serde_json::json!({
                "database": db,
                "collection": coll,
                "partition": part_filter,
            }),
        );
        obj.insert(
            "effective".to_owned(),
            serde_json::to_value(&effective)
                .expect("invariant: EffectivePlacementPolicy serializes to JSON"),
        );
        obj.insert(
            "colocate_with_target".to_owned(),
            store
                .colocate_with(db, coll)
                .map_or(serde_json::Value::Null, serde_json::Value::from),
        );
    } else if let Some(db) = db_filter {
        let default_layer = PlacementPolicyLayer::default();
        let db_layer = store.database_policy(db).unwrap_or(&default_layer);
        let effective = resolve_effective_policy(db_layer, None, None)?;
        obj.insert(
            "scope".to_owned(),
            serde_json::json!({
                "database": db,
                "collection": serde_json::Value::Null,
                "partition": serde_json::Value::Null,
            }),
        );
        obj.insert(
            "effective".to_owned(),
            serde_json::to_value(&effective)
                .expect("invariant: EffectivePlacementPolicy serializes to JSON"),
        );
    }

    Ok(serde_json::Value::Object(obj))
}

fn compile_policy_spec_input(
    input: &PlacementPolicySpecInput,
    parent_min_replicas: usize,
) -> Result<(PlacementPolicyLayer, Option<String>), PlacementPolicyApiError> {
    let primary_region = merge_primary_and_preferred_home(
        input.primary_region.as_deref(),
        input.preferred_home.as_deref(),
    )?;
    let ast_spec = PlacementOptionsSpec {
        primary_region,
        regions: input.regions.clone(),
        owner_regions: input.owner_regions.clone(),
        replica_regions: input.replica_regions.clone(),
        survive: input.survive.clone(),
        min_replicas: input.min_replicas,
        min_regions: input.min_regions,
        colocate_with: input.colocate_with.clone(),
        locality: input.locality.clone(),
        spread_key: input.spread_key.clone(),
    };

    let (mut layer, colocate_with) = if !ast_spec.is_empty() {
        let compiled = compile_placement_spec(&ast_spec)?;
        let mut layer = compiled.layer;
        if input.min_replicas.is_none()
            && input
                .survive
                .as_deref()
                .is_some_and(|goal| goal.trim().eq_ignore_ascii_case("zone"))
            && parent_min_replicas >= DEFAULT_SURVIVE_ZONE_REPLICAS
        {
            layer.min_replicas = None;
        }
        (layer, compiled.colocate_with)
    } else {
        (PlacementPolicyLayer::default(), None)
    };

    if let Some(raw_fixed) = input.fixed_home.as_deref() {
        layer.fixed_home = Some(validate_region_token("fixed_home", raw_fixed)?);
    }
    if let Some(raw_snapshots) = input.snapshot_regions.as_deref() {
        let (_, set) = validate_region_vec("snapshot_regions", raw_snapshots)?;
        layer.snapshot_regions = Some(set);
    }
    if let Some(raw_recovery) = input.recovery_regions.as_deref() {
        let (_, set) = validate_region_vec("recovery_regions", raw_recovery)?;
        layer.recovery_regions = Some(set);
    }
    if let Some(raw_required) = input.required_regions.as_deref() {
        let (_, mut set) = validate_region_vec("required_regions", raw_required)?;
        if let Some(existing) = layer.required_regions.take() {
            set.extend(existing);
        }
        layer.required_regions = Some(set);
    }
    if let Some(raw_preferred) = input.preferred_regions.as_deref() {
        let (ordered, set) = validate_region_vec("preferred_regions", raw_preferred)?;
        if let Some(allowed) = layer.replica_regions.as_ref() {
            if !set.is_subset(allowed) {
                return Err(PlacementPolicyApiError::InvalidRequest(
                    "preferred_regions must be a subset of permitted replica/regions".to_owned(),
                ));
            }
        }
        layer.preferred_regions = Some(ordered);
    }
    if let Some(floor) = input.durability_floor {
        if let Some(implied) = layer.min_durability {
            if floor < implied {
                return Err(PlacementPolicyApiError::InvalidRequest(format!(
                    "durability_floor `{floor}` conflicts with stronger required durability `{implied}`"
                )));
            }
        }
        layer.min_durability = Some(floor);
    }

    let _ = resolve_effective_policy(&layer, None, None)?;
    Ok((layer, colocate_with))
}

fn merge_primary_and_preferred_home(
    primary_region: Option<&str>,
    preferred_home: Option<&str>,
) -> Result<Option<String>, PlacementPolicyApiError> {
    match (primary_region, preferred_home) {
        (Some(primary), Some(preferred)) => {
            let p1 = validate_region_token("primary_region", primary)?;
            let p2 = validate_region_token("preferred_home", preferred)?;
            if p1 != p2 {
                return Err(PlacementPolicyApiError::InvalidRequest(format!(
                    "conflicting primary_region {p1:?} and preferred_home {p2:?}"
                )));
            }
            Ok(Some(p1))
        }
        (Some(primary), None) => Ok(Some(primary.to_owned())),
        (None, Some(preferred)) => Ok(Some(preferred.to_owned())),
        (None, None) => Ok(None),
    }
}

fn resolve_database_scope(raw: Option<&str>) -> Result<String, PlacementPolicyApiError> {
    match raw {
        None => Ok(DEFAULT_POLICY_DATABASE.to_owned()),
        Some(value) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                Err(PlacementPolicyApiError::InvalidRequest(
                    "database name must not be empty".to_owned(),
                ))
            } else {
                Ok(trimmed.to_owned())
            }
        }
    }
}

fn validate_policy_level_scope(
    request: &PutPlacementPolicyRequest,
) -> Result<(Option<String>, Option<String>), PlacementPolicyApiError> {
    let collection = request
        .collection
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let partition = request
        .partition
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    match request.level {
        PolicyLevel::Database => {
            if collection.is_some() || partition.is_some() {
                return Err(PlacementPolicyApiError::InvalidRequest(
                    "database-level policy must not specify collection or partition".to_owned(),
                ));
            }
            Ok((None, None))
        }
        PolicyLevel::Collection => {
            if collection.is_none() {
                return Err(PlacementPolicyApiError::InvalidRequest(
                    "collection-level policy requires a non-empty `collection`".to_owned(),
                ));
            }
            if partition.is_some() {
                return Err(PlacementPolicyApiError::InvalidRequest(
                    "collection-level policy must not specify `partition`".to_owned(),
                ));
            }
            Ok((collection, None))
        }
        PolicyLevel::Partition => {
            if collection.is_none() || partition.is_none() {
                return Err(PlacementPolicyApiError::InvalidRequest(
                    "partition-level policy requires non-empty `collection` and `partition`"
                        .to_owned(),
                ));
            }
            Ok((collection, partition))
        }
    }
}

fn resolve_parent_min_replicas(
    store: &PlacementPolicyStore,
    level: PolicyLevel,
    database: &str,
    collection: Option<&str>,
) -> usize {
    match level {
        PolicyLevel::Database => 1,
        PolicyLevel::Collection => store
            .database_policy(database)
            .and_then(|layer| resolve_effective_policy(layer, None, None).ok())
            .map_or(1, |policy| policy.min_replicas),
        PolicyLevel::Partition => collection
            .and_then(|coll| store.resolve_effective_policy(database, coll, None).ok())
            .map_or(1, |policy| policy.min_replicas),
    }
}

fn validate_region_token(
    field: &'static str,
    raw: &str,
) -> Result<String, PlacementPolicyApiError> {
    let trimmed = raw.trim();
    let valid = !trimmed.is_empty()
        && trimmed
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'));
    if !valid {
        return Err(PlacementPolicyApiError::InvalidRequest(format!(
            "invalid region {raw:?} in `{field}`: expected non-empty [A-Za-z0-9._-]"
        )));
    }
    Ok(trimmed.to_owned())
}

fn validate_region_vec(
    field: &'static str,
    raw_regions: &[String],
) -> Result<(Vec<String>, BTreeSet<String>), PlacementPolicyApiError> {
    if raw_regions.is_empty() {
        return Err(PlacementPolicyApiError::InvalidRequest(format!(
            "`{field}` must specify at least one region"
        )));
    }
    let mut ordered = Vec::with_capacity(raw_regions.len());
    let mut set = BTreeSet::new();
    for raw in raw_regions {
        let region = validate_region_token(field, raw)?;
        if set.insert(region.clone()) {
            ordered.push(region);
        }
    }
    Ok((ordered, set))
}

fn normalize_database_name(database: &str) -> &str {
    let trimmed = database.trim();
    if trimmed.is_empty() {
        DEFAULT_POLICY_DATABASE
    } else {
        trimmed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::failure_domain::FailureDomainMap;
    use crate::cluster::placement_advisor::{RangePolicyConstraint, SimulatedMoveImpact};

    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;

    fn region_set(regions: &[&str]) -> BTreeSet<String> {
        regions.iter().map(|r| (*r).to_owned()).collect()
    }

    fn member_view(node_id: &str, region: &str, zone: &str) -> MemberLayoutView {
        let fd = FailureDomainMap::from_map(BTreeMap::from([
            ("region".to_owned(), region.to_owned()),
            ("zone".to_owned(), zone.to_owned()),
            ("host".to_owned(), format!("host-{node_id}")),
        ]))
        .expect("invariant: valid test failure domain map");
        MemberLayoutView {
            node_id: node_id.to_owned(),
            is_witness: false,
            is_voter: true,
            is_active: true,
            is_draining: false,
            grpc_addr: format!("10.0.0.1:5001/{node_id}"),
            failure_domains: fd,
        }
    }

    fn standard_layout_views() -> Vec<MemberLayoutView> {
        vec![
            member_view("us-1", "us-east", "us-east-a"),
            member_view("us-2", "us-east", "us-east-b"),
            member_view("eu-1", "eu-west", "eu-west-a"),
            member_view("eu-2", "eu-west", "eu-west-b"),
        ]
    }

    fn sample_impact(copy_bytes: u64) -> SimulatedMoveImpact {
        SimulatedMoveImpact {
            current_weighted_rtt_ms: 90.0,
            projected_weighted_rtt_ms: 12.0,
            rtt_improvement_permille: 866,
            current_cross_region_bytes_per_window: 10 * MIB,
            projected_cross_region_bytes_per_window: MIB,
            migration_copy_bytes: copy_bytes,
            estimated_payback_windows: 2.0,
            sustained_windows_verified: 3,
        }
    }

    fn move_rec(
        collection: &str,
        range_id: u64,
        from_owner: &str,
        from_region: &str,
        to_owner: &str,
        to_region: &str,
        epoch: u64,
        copy_bytes: u64,
    ) -> AdvisorRecommendation {
        AdvisorRecommendation {
            action: AdvisorAction::MoveWhole {
                collection: collection.to_owned(),
                range_id: range_id.to_string(),
                from_owner_id: from_owner.to_owned(),
                from_region: from_region.to_owned(),
                to_owner_id: to_owner.to_owned(),
                to_region: to_region.to_owned(),
            },
            impact: sample_impact(copy_bytes),
            source_epoch: epoch,
        }
    }

    fn split_rec(
        collection: &str,
        range_id: u64,
        from_owner: &str,
        from_region: &str,
        to_owner: &str,
        to_region: &str,
        epoch: u64,
        copy_bytes: u64,
    ) -> AdvisorRecommendation {
        AdvisorRecommendation {
            action: AdvisorAction::SplitAndMove {
                collection: collection.to_owned(),
                range_id: range_id.to_string(),
                from_owner_id: from_owner.to_owned(),
                from_region: from_region.to_owned(),
                to_owner_id: to_owner.to_owned(),
                to_region: to_region.to_owned(),
            },
            impact: sample_impact(copy_bytes),
            source_epoch: epoch,
        }
    }

    fn range_state(
        collection: &str,
        range_id: u64,
        owner_id: &str,
        owner_region: &str,
        epoch: u64,
        last_move_ms: Option<u64>,
        recent_abort_count: u32,
        fixed_home: Option<&str>,
    ) -> RangePlacementState {
        RangePlacementState {
            collection: collection.to_owned(),
            range_id: range_id.to_string(),
            current_owner_id: owner_id.to_owned(),
            current_owner_region: owner_region.to_owned(),
            current_epoch: epoch,
            size_bytes: 16 * MIB,
            last_move_ms,
            recent_abort_count,
            policy: RangePolicyConstraint {
                permitted_owner_regions: region_set(&["us-east", "eu-west"]),
                fixed_home: fixed_home.map(str::to_owned),
                splittable: true,
            },
        }
    }

    fn capacity_view(
        member_id: &str,
        region: &str,
        used_bytes: u64,
        capacity_bytes: u64,
    ) -> RegionCapacityView {
        RegionCapacityView {
            region: region.to_owned(),
            member_id: member_id.to_owned(),
            used_bytes,
            capacity_bytes,
            is_active_data: true,
            is_draining: false,
        }
    }

    #[test]
    fn placement_apply_request_clamps_bounds_and_defaults() {
        let default_req = PlacementApplyRequest::default();
        assert_eq!(default_req.effective_max_moves(), DEFAULT_APPLY_MAX_MOVES);
        assert_eq!(default_req.effective_max_splits(), DEFAULT_APPLY_MAX_SPLITS);
        assert!(!default_req.is_dry_run());
        assert_eq!(default_req.effective_collection(), None);

        let oversized = PlacementApplyRequest {
            collection: Some("  orders  ".to_owned()),
            max_moves: Some(999),
            max_splits: Some(999),
            dry_run: Some(true),
            expected_catalog_version: Some(42),
        };
        assert_eq!(oversized.effective_collection(), Some("orders"));
        assert_eq!(oversized.effective_max_moves(), MAX_APPLY_MOVES_LIMIT);
        assert_eq!(oversized.effective_max_splits(), MAX_APPLY_SPLITS_LIMIT);
        assert!(oversized.is_dry_run());

        let zero_req = PlacementApplyRequest {
            collection: Some("   ".to_owned()),
            max_moves: Some(0),
            max_splits: Some(0),
            dry_run: Some(false),
            expected_catalog_version: None,
        };
        assert_eq!(zero_req.effective_collection(), None);
        assert_eq!(zero_req.effective_max_moves(), 0);
        assert_eq!(zero_req.effective_max_splits(), 0);
    }

    #[test]
    fn placement_apply_expected_catalog_version_mismatch_fails_closed() {
        let req = PlacementApplyRequest {
            expected_catalog_version: Some(7),
            ..PlacementApplyRequest::default()
        };
        let policy_store = PlacementPolicyStore::new();
        let config = AdvisorConfig::default();
        let err = plan_guarded_apply(&GuardedApplyPlanInputs {
            now_ms: 10_000,
            request: &req,
            catalog_version: 9,
            recommendations: &[],
            live_ranges: &BTreeMap::new(),
            logical_partitions: &BTreeMap::new(),
            range_slot_widths: &BTreeMap::new(),
            live_members: &BTreeMap::new(),
            healthy_admitted_members: &BTreeSet::new(),
            policy_store: &policy_store,
            database: DEFAULT_POLICY_DATABASE,
            member_layout_views: &[],
            advisor_config: &config,
        })
        .expect_err("stale expected_catalog_version must fail closed");
        assert_eq!(
            err,
            PlacementApplyError::CatalogVersionConflict {
                expected: 7,
                actual: 9
            }
        );
    }

    #[test]
    fn placement_apply_dry_run_plans_without_mutating_and_respects_budgets() {
        let req = PlacementApplyRequest {
            max_moves: Some(1),
            max_splits: Some(1),
            dry_run: Some(true),
            expected_catalog_version: Some(12),
            collection: None,
        };
        let recs = vec![
            move_rec(
                "orders",
                1,
                "us-1",
                "us-east",
                "eu-1",
                "eu-west",
                3,
                16 * MIB,
            ),
            move_rec(
                "orders",
                2,
                "us-1",
                "us-east",
                "eu-1",
                "eu-west",
                4,
                16 * MIB,
            ),
            split_rec(
                "events",
                1,
                "us-1",
                "us-east",
                "eu-2",
                "eu-west",
                5,
                64 * MIB,
            ),
            split_rec(
                "events",
                2,
                "us-1",
                "us-east",
                "eu-2",
                "eu-west",
                6,
                64 * MIB,
            ),
        ];
        let live_ranges = BTreeMap::from([
            (
                ("orders".to_owned(), 1),
                range_state("orders", 1, "us-1", "us-east", 3, None, 0, None),
            ),
            (
                ("orders".to_owned(), 2),
                range_state("orders", 2, "us-1", "us-east", 4, None, 0, None),
            ),
            (
                ("events".to_owned(), 1),
                range_state("events", 1, "us-1", "us-east", 5, None, 0, None),
            ),
            (
                ("events".to_owned(), 2),
                range_state("events", 2, "us-1", "us-east", 6, None, 0, None),
            ),
        ]);
        let slot_widths = BTreeMap::from([
            (("orders".to_owned(), 1), 128),
            (("orders".to_owned(), 2), 128),
            (("events".to_owned(), 1), 64),
            (("events".to_owned(), 2), 64),
        ]);
        let live_members = BTreeMap::from([
            (
                "us-1".to_owned(),
                capacity_view("us-1", "us-east", 20 * GIB, 100 * GIB),
            ),
            (
                "eu-1".to_owned(),
                capacity_view("eu-1", "eu-west", 20 * GIB, 100 * GIB),
            ),
            (
                "eu-2".to_owned(),
                capacity_view("eu-2", "eu-west", 10 * GIB, 100 * GIB),
            ),
        ]);
        let healthy = BTreeSet::from(["us-1".to_owned(), "eu-1".to_owned(), "eu-2".to_owned()]);
        let policy_store = PlacementPolicyStore::new();
        let views = standard_layout_views();
        let config = AdvisorConfig::default();

        let plan = plan_guarded_apply(&GuardedApplyPlanInputs {
            now_ms: 1_000_000,
            request: &req,
            catalog_version: 12,
            recommendations: &recs,
            live_ranges: &live_ranges,
            logical_partitions: &BTreeMap::new(),
            range_slot_widths: &slot_widths,
            live_members: &live_members,
            healthy_admitted_members: &healthy,
            policy_store: &policy_store,
            database: DEFAULT_POLICY_DATABASE,
            member_layout_views: &views,
            advisor_config: &config,
        })
        .expect("dry-run apply plan succeeds");

        let report = plan.into_dry_run_report();
        assert!(report.ok);
        assert!(report.dry_run);
        assert_eq!(report.catalog_version, 12);
        assert_eq!(report.considered, 4);
        assert_eq!(report.planned, 2);
        assert_eq!(report.applied, 0);
        assert_eq!(report.skipped, 2);
        assert_eq!(report.failed, 0);
    }

    #[test]
    fn placement_apply_cooldown_and_abort_backoff_skip_candidates() {
        let config = AdvisorConfig::default();
        let advisor = PlacementAdvisor::new(config.clone());
        let base_cooldown = advisor.effective_cooldown_ms(0);
        let abort_cooldown = advisor.effective_cooldown_ms(2);
        assert!(abort_cooldown > base_cooldown);

        let mut history = RangeMoveHistory::new();
        history.record_success("orders", "1", 100_000);
        assert_eq!(history.get("orders", "1").recent_abort_count, 0);
        history.record_abort("orders", "2", 100_000);
        history.record_abort("orders", "2", 100_000);
        assert_eq!(history.get("orders", "2").recent_abort_count, 2);

        let now_ms = 100_000 + base_cooldown + 1;
        assert!(cooldown_remaining_ms(history.get("orders", "1"), now_ms, &advisor).is_none());
        assert!(cooldown_remaining_ms(history.get("orders", "2"), now_ms, &advisor).is_some());

        let recs = vec![
            move_rec(
                "orders",
                1,
                "us-1",
                "us-east",
                "eu-1",
                "eu-west",
                1,
                16 * MIB,
            ),
            move_rec(
                "orders",
                2,
                "us-1",
                "us-east",
                "eu-1",
                "eu-west",
                1,
                16 * MIB,
            ),
        ];
        let live_ranges = BTreeMap::from([
            (
                ("orders".to_owned(), 1),
                range_state(
                    "orders",
                    1,
                    "us-1",
                    "us-east",
                    1,
                    history.get("orders", "1").last_move_ms,
                    history.get("orders", "1").recent_abort_count,
                    None,
                ),
            ),
            (
                ("orders".to_owned(), 2),
                range_state(
                    "orders",
                    2,
                    "us-1",
                    "us-east",
                    1,
                    history.get("orders", "2").last_move_ms,
                    history.get("orders", "2").recent_abort_count,
                    None,
                ),
            ),
        ]);
        let live_members = BTreeMap::from([
            (
                "us-1".to_owned(),
                capacity_view("us-1", "us-east", 10 * GIB, 100 * GIB),
            ),
            (
                "eu-1".to_owned(),
                capacity_view("eu-1", "eu-west", 10 * GIB, 100 * GIB),
            ),
        ]);
        let healthy = BTreeSet::from(["us-1".to_owned(), "eu-1".to_owned()]);
        let policy_store = PlacementPolicyStore::new();
        let views = standard_layout_views();
        let req = PlacementApplyRequest {
            max_moves: Some(4),
            dry_run: Some(true),
            ..PlacementApplyRequest::default()
        };
        let plan = plan_guarded_apply(&GuardedApplyPlanInputs {
            now_ms,
            request: &req,
            catalog_version: 5,
            recommendations: &recs,
            live_ranges: &live_ranges,
            logical_partitions: &BTreeMap::new(),
            range_slot_widths: &BTreeMap::new(),
            live_members: &live_members,
            healthy_admitted_members: &healthy,
            policy_store: &policy_store,
            database: DEFAULT_POLICY_DATABASE,
            member_layout_views: &views,
            advisor_config: &config,
        })
        .expect("plan evaluates cleanly");

        assert_eq!(plan.planned.len(), 1);
        assert_eq!(plan.planned[0].range_id, 1);
        assert_eq!(plan.skipped.len(), 1);
        assert_eq!(plan.skipped[0].range_id, 2);
        assert!(matches!(
            &plan.skipped[0].outcome,
            PlacementApplyActionOutcome::Skipped { reason } if reason.contains("cooldown active")
        ));
    }

    #[test]
    fn placement_apply_crash_stale_epoch_and_overloaded_target_fails_closed() {
        let req = PlacementApplyRequest {
            max_moves: Some(8),
            max_splits: Some(4),
            dry_run: Some(true),
            expected_catalog_version: Some(20),
            collection: None,
        };
        let recs = vec![
            // Range 1: crashed & failed over -> epoch bumped from 3 to 4!
            move_rec(
                "orders",
                1,
                "us-1",
                "us-east",
                "eu-1",
                "eu-west",
                3,
                16 * MIB,
            ),
            // Range 2: owner changed from us-1 to us-2 mid-crash recovery!
            move_rec(
                "orders",
                2,
                "us-1",
                "us-east",
                "eu-1",
                "eu-west",
                5,
                16 * MIB,
            ),
            // Range 3: target eu-overloaded is at 86% (>85% cap)!
            move_rec(
                "orders",
                3,
                "us-1",
                "us-east",
                "eu-overloaded",
                "eu-west",
                2,
                16 * MIB,
            ),
            // Range 4: target eu-dead crashed and is not in healthy_admitted_members!
            move_rec(
                "orders",
                4,
                "us-1",
                "us-east",
                "eu-dead",
                "eu-west",
                2,
                16 * MIB,
            ),
            // Range 5: pinned to fixed_home = us-east!
            move_rec(
                "orders",
                5,
                "us-1",
                "us-east",
                "eu-1",
                "eu-west",
                2,
                16 * MIB,
            ),
        ];
        let live_ranges = BTreeMap::from([
            (
                ("orders".to_owned(), 1),
                range_state("orders", 1, "us-1", "us-east", 4, None, 0, None),
            ),
            (
                ("orders".to_owned(), 2),
                range_state("orders", 2, "us-2", "us-east", 5, None, 0, None),
            ),
            (
                ("orders".to_owned(), 3),
                range_state("orders", 3, "us-1", "us-east", 2, None, 0, None),
            ),
            (
                ("orders".to_owned(), 4),
                range_state("orders", 4, "us-1", "us-east", 2, None, 0, None),
            ),
            (
                ("orders".to_owned(), 5),
                range_state("orders", 5, "us-1", "us-east", 2, None, 0, Some("us-east")),
            ),
        ]);
        let live_members = BTreeMap::from([
            (
                "us-1".to_owned(),
                capacity_view("us-1", "us-east", 10 * GIB, 100 * GIB),
            ),
            (
                "eu-1".to_owned(),
                capacity_view("eu-1", "eu-west", 10 * GIB, 100 * GIB),
            ),
            (
                "eu-overloaded".to_owned(),
                capacity_view("eu-overloaded", "eu-west", 86 * GIB, 100 * GIB),
            ),
            (
                "eu-dead".to_owned(),
                capacity_view("eu-dead", "eu-west", 10 * GIB, 100 * GIB),
            ),
        ]);
        let healthy = BTreeSet::from([
            "us-1".to_owned(),
            "eu-1".to_owned(),
            "eu-overloaded".to_owned(),
        ]);
        let policy_store = PlacementPolicyStore::new();
        let views = standard_layout_views();
        let config = AdvisorConfig::default();

        let plan = plan_guarded_apply(&GuardedApplyPlanInputs {
            now_ms: 1_000_000,
            request: &req,
            catalog_version: 20,
            recommendations: &recs,
            live_ranges: &live_ranges,
            logical_partitions: &BTreeMap::new(),
            range_slot_widths: &BTreeMap::new(),
            live_members: &live_members,
            healthy_admitted_members: &healthy,
            policy_store: &policy_store,
            database: DEFAULT_POLICY_DATABASE,
            member_layout_views: &views,
            advisor_config: &config,
        })
        .expect("plan evaluates without error");

        assert!(
            plan.planned.is_empty(),
            "all stale, overloaded, crashed, and pinned candidates must fail closed"
        );
        assert_eq!(plan.skipped.len(), 5);
        let reasons: BTreeMap<u64, String> = plan
            .skipped
            .iter()
            .filter_map(|rec| match &rec.outcome {
                PlacementApplyActionOutcome::Skipped { reason } => {
                    Some((rec.range_id, reason.clone()))
                }
                _ => None,
            })
            .collect();
        assert!(reasons[&1].contains("epoch changed"));
        assert!(reasons[&2].contains("owner changed"));
        assert!(reasons[&3].contains("exceeds cap"));
        assert!(reasons[&4].contains("not healthy"));
        assert!(reasons[&5].contains("fixed_home"));
    }

    #[test]
    fn placement_policy_put_and_get_round_trip_and_invalid_policy_fail_closed() {
        let mut store = PlacementPolicyStore::new();
        let views = standard_layout_views();

        let db_req: PutPlacementPolicyRequest = serde_json::from_value(serde_json::json!({
            "level": "database",
            "database": "default",
            "policy": {
                "regions": ["us-east", "eu-west"],
                "survive": "region",
                "min_replicas": 2,
                "min_regions": 2,
                "spread_key": "region"
            }
        }))
        .expect("valid database policy JSON");
        let db_res = apply_put_placement_policy(&mut store, &db_req, &views)
            .expect("database policy applies");
        assert_eq!(db_res.level, PolicyLevel::Database);
        assert_eq!(
            db_res.effective.min_durability,
            DurabilityFloor::GlobalStrict
        );
        assert_eq!(db_res.effective.min_regions, 2);

        let coll_req: PutPlacementPolicyRequest = serde_json::from_value(serde_json::json!({
            "level": "collection",
            "database": "default",
            "collection": "orders",
            "policy": {
                "primary_region": "eu-west",
                "owner_regions": ["eu-west"],
                "replica_regions": ["us-east", "eu-west"],
                "durability_floor": "global_strict",
                "min_replicas": 2,
                "min_regions": 2,
                "spread_key": "region"
            }
        }))
        .expect("valid collection policy JSON");
        let coll_res = apply_put_placement_policy(&mut store, &coll_req, &views)
            .expect("collection policy applies");
        assert_eq!(
            coll_res.effective.preferred_home.as_deref(),
            Some("eu-west")
        );
        assert_eq!(
            coll_res.effective.owner_regions,
            Some(region_set(&["eu-west"]))
        );

        let rendered = render_policy_store_json(&store, Some("default"), Some("orders"), None)
            .expect("policy store renders JSON");
        assert_eq!(
            rendered.get("ok").and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            rendered
                .get("effective")
                .and_then(|v| v.get("preferred_home"))
                .and_then(serde_json::Value::as_str),
            Some("eu-west")
        );

        // Fail-closed: collection cannot widen residency beyond database regions!
        let widening_req: PutPlacementPolicyRequest = serde_json::from_value(serde_json::json!({
            "level": "collection",
            "database": "default",
            "collection": "illegal_wide",
            "policy": {
                "replica_regions": ["us-east", "eu-west", "ap-south"]
            }
        }))
        .expect("parse widening request");
        let widening_err = apply_put_placement_policy(&mut store, &widening_req, &views)
            .expect_err("widening beyond parent database policy must fail closed");
        assert!(matches!(
            widening_err,
            PlacementPolicyApiError::Violation(PolicyViolation::ResidencyWidening { .. })
        ));
        assert!(store.collection_policy("default", "illegal_wide").is_none());

        // Fail-closed: impossible against single-region topology!
        let single_region_views = vec![member_view("us-1", "us-east", "us-east-a")];
        let mut single_store = PlacementPolicyStore::new();
        let impossible_err =
            apply_put_placement_policy(&mut single_store, &db_req, &single_region_views)
                .expect_err("survive=region on single-region cluster must fail closed");
        assert!(matches!(
            impossible_err,
            PlacementPolicyApiError::Violation(
                PolicyViolation::GlobalStrictRequiresMultipleRegions { .. }
            )
        ));
        assert!(single_store.database_policy("default").is_none());

        // Partition-level policy with fixed_home round-trips cleanly.
        let part_req: PutPlacementPolicyRequest = serde_json::from_value(serde_json::json!({
            "level": "partition",
            "database": "default",
            "collection": "orders",
            "partition": "eu_only",
            "policy": {
                "owner_regions": ["eu-west"],
                "fixed_home": "eu-west"
            }
        }))
        .expect("parse partition policy request");
        let part_res = apply_put_placement_policy(&mut store, &part_req, &views)
            .expect("partition policy applies");
        assert_eq!(part_res.level, PolicyLevel::Partition);
        assert_eq!(part_res.effective.fixed_home.as_deref(), Some("eu-west"));

        // Colocation on collection inherits compatible policy; colocation on partition fails closed.
        let colocate_req: PutPlacementPolicyRequest = serde_json::from_value(serde_json::json!({
            "level": "collection",
            "database": "default",
            "collection": "order_items",
            "policy": {
                "colocate_with": "orders"
            }
        }))
        .expect("parse colocate request");
        let colocate_res = apply_put_placement_policy(&mut store, &colocate_req, &views)
            .expect("colocate_with applies");
        assert_eq!(colocate_res.colocate_with.as_deref(), Some("orders"));

        let bad_part_colocate: PutPlacementPolicyRequest =
            serde_json::from_value(serde_json::json!({
                "level": "partition",
                "database": "default",
                "collection": "orders",
                "partition": "eu_only",
                "policy": {
                    "colocate_with": "order_items"
                }
            }))
            .expect("parse partition colocate request");
        assert!(matches!(
            apply_put_placement_policy(&mut store, &bad_part_colocate, &views),
            Err(PlacementPolicyApiError::InvalidRequest(_))
        ));

        // Fail-closed: durability_floor weaker than survive requirement rejected!
        let bad_durability: PutPlacementPolicyRequest = serde_json::from_value(serde_json::json!({
            "level": "collection",
            "database": "default",
            "collection": "bad_dur",
            "policy": {
                "regions": ["us-east", "eu-west"],
                "survive": "region",
                "durability_floor": "local"
            }
        }))
        .expect("parse conflicting durability request");
        assert!(matches!(
            apply_put_placement_policy(&mut store, &bad_durability, &views),
            Err(PlacementPolicyApiError::InvalidRequest(_))
        ));

        // Fail-closed: partition query without collection rejected!
        let bad_query = render_policy_store_json(&store, Some("default"), None, Some("p1"))
            .expect_err("partition query without collection must fail");
        assert!(matches!(
            bad_query,
            PlacementPolicyApiError::InvalidRequest(_)
        ));
    }
}
