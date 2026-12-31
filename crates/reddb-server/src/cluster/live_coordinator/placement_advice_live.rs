use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};

use super::failure_domains::FailureDomains;
use super::{
    node_id_from_identity, now_epoch_ms, ClusterPeerInfo, LiveClusterCoordinator,
    WireRangeOwnership,
};
use crate::api::RedDBResult;
use crate::cluster::demand_telemetry::{
    DemandTelemetryCollector, RttMatrix, DEFAULT_RTT_SAMPLE_MAX_AGE_MS, DEFAULT_WINDOW_DURATION_MS,
    MAX_TRACKED_RANGES, RTT_OBSERVATION_MODE_PASSIVE,
};
use crate::cluster::failure_domain::{MemberLayoutView, FAILURE_DOMAIN_KEY_REGION};
use crate::cluster::ownership::{
    CollectionId, RangeId, RangeOwnership, RangeRole, ShardOwnershipCatalog,
};
use crate::cluster::placement_advisor::{
    AdvisorConfig, AdvisorRecommendation, AdvisorSimulationReport, HardPlacementConstraints,
    PlacementAdvisor, RangePlacementState, RangePolicyConstraint, RegionCapacityView,
    RejectedCandidate, ADVICE_MODE_DRY_RUN,
};
use crate::cluster::placement_apply::{
    apply_put_placement_policy, cooldown_remaining_ms, plan_guarded_apply,
    render_policy_store_json, sort_action_records, GuardedApplyPlan, GuardedApplyPlanInputs,
    MoveHistoryEntry, PlacementApplyActionKind, PlacementApplyActionOutcome,
    PlacementApplyActionRecord, PlacementApplyError, PlacementApplyReport, PlacementApplyRequest,
    PlacementPolicyApiError, PlannedGuardedAction, PutPlacementPolicyRequest, RangeMoveHistory,
};
use crate::cluster::placement_policy::{EffectivePlacementPolicy, PlacementPolicyStore};
use crate::cluster::placement_reconciler::{
    filter_recommendations_for_policy_mode, AutonomousPlacementConfig,
    AutonomousPlacementReconciler, ReconcilerCycleDecision, ReconcilerCycleOutcome,
};

pub const DEFAULT_ASSUMED_MEMBER_CAPACITY_BYTES: u64 = 1024 * 1024 * 1024 * 1024;
const DEFAULT_ESTIMATED_BYTES_PER_ROW: u64 = 256;
const MAX_TRACKED_MEMBER_STORAGE_ENTRIES: usize = 512;

const DEFAULT_POLICY_DATABASE: &str = "default";
const ATTRIBUTE_SPLITTABLE: &str = "splittable";

const _: () = assert!(DEFAULT_ASSUMED_MEMBER_CAPACITY_BYTES > 0);
const _: () = assert!(DEFAULT_ESTIMATED_BYTES_PER_ROW > 0);
const _: () = assert!(MAX_TRACKED_MEMBER_STORAGE_ENTRIES > 0);
const _: () = assert!(DEFAULT_RTT_SAMPLE_MAX_AGE_MS > 0);
const _: () = assert!(DEFAULT_WINDOW_DURATION_MS > 0);

pub type PlacementAdvisorConfig = AdvisorConfig;

#[derive(Debug)]
pub struct LivePlacementTelemetryHub {
    rtt_matrix: RwLock<RttMatrix>,
    demand: Mutex<DemandTelemetryCollector>,
    move_history: Mutex<RangeMoveHistory>,
    range_sizes_bytes: Mutex<BTreeMap<(String, String), u64>>,
    member_storage_bytes: Mutex<BTreeMap<String, (u64, u64)>>,
    reconciler: AutonomousPlacementReconciler,
}

impl LivePlacementTelemetryHub {
    pub fn new(now_ms: u64) -> Self {
        let reconciler_config = match AutonomousPlacementConfig::from_env() {
            Ok(config) => config,
            Err(err) => {
                tracing::warn!(
                    target: "reddb::cluster",
                    error = %err,
                    "invalid autonomous placement reconciler env config; defaulting to disabled"
                );
                AutonomousPlacementConfig::default()
            }
        };
        Self {
            rtt_matrix: RwLock::new(RttMatrix::default()),
            demand: Mutex::new(DemandTelemetryCollector::new(
                DEFAULT_WINDOW_DURATION_MS,
                now_ms,
            )),
            move_history: Mutex::new(RangeMoveHistory::new()),
            range_sizes_bytes: Mutex::new(BTreeMap::new()),
            member_storage_bytes: Mutex::new(BTreeMap::new()),
            reconciler: AutonomousPlacementReconciler::new(reconciler_config),
        }
    }
    pub fn reconciler(&self) -> &AutonomousPlacementReconciler {
        &self.reconciler
    }
    pub fn record_range_move_success(&self, collection: &str, range_id: u64, now_ms: u64) {
        let range_key = format_range_id(range_id);
        self.move_history
            .lock()
            .record_success(collection, &range_key, now_ms);
    }
    pub fn record_range_move_abort(&self, collection: &str, range_id: u64, now_ms: u64) {
        let range_key = format_range_id(range_id);
        self.move_history
            .lock()
            .record_abort(collection, &range_key, now_ms);
    }
    pub fn range_move_history(&self, collection: &str, range_id: u64) -> MoveHistoryEntry {
        let range_key = format_range_id(range_id);
        self.move_history.lock().get(collection, &range_key)
    }
    pub fn move_history_snapshot(&self) -> BTreeMap<(String, String), MoveHistoryEntry> {
        self.move_history.lock().snapshot()
    }
    pub fn record_range_size_bytes(&self, collection: &str, range_id: u64, size_bytes: u64) {
        let collection = collection.trim();
        if collection.is_empty() {
            return;
        }
        let key = (collection.to_owned(), format_range_id(range_id));
        let mut sizes = self.range_sizes_bytes.lock();
        if sizes.len() >= MAX_TRACKED_RANGES && !sizes.contains_key(&key) {
            if let Some(first_key) = sizes.keys().next().cloned() {
                sizes.remove(&first_key);
            }
        }
        sizes.insert(key, size_bytes);
        assert!(
            sizes.len() <= MAX_TRACKED_RANGES,
            "invariant: tracked range size table must stay bounded"
        );
    }
    pub fn range_size_bytes_snapshot(&self) -> BTreeMap<(String, String), u64> {
        self.range_sizes_bytes.lock().clone()
    }
    pub fn record_member_volume_bytes(
        &self,
        node_id: &str,
        total_bytes: u64,
        available_bytes: u64,
    ) {
        if total_bytes == 0 {
            return;
        }
        let used_bytes = total_bytes.saturating_sub(available_bytes.min(total_bytes));
        self.record_member_storage_bytes(node_id, used_bytes, total_bytes);
    }
    pub fn record_member_storage_bytes(&self, node_id: &str, used_bytes: u64, capacity_bytes: u64) {
        let normalized = node_id.strip_prefix("CN=").unwrap_or(node_id).trim();
        if normalized.is_empty() || capacity_bytes == 0 {
            return;
        }
        let mut storage = self.member_storage_bytes.lock();
        if storage.len() >= MAX_TRACKED_MEMBER_STORAGE_ENTRIES && !storage.contains_key(normalized)
        {
            if let Some(first_key) = storage.keys().next().cloned() {
                storage.remove(&first_key);
            }
        }
        storage.insert(
            normalized.to_owned(),
            (used_bytes.min(capacity_bytes), capacity_bytes),
        );
        assert!(
            storage.len() <= MAX_TRACKED_MEMBER_STORAGE_ENTRIES,
            "invariant: tracked member storage table must stay bounded"
        );
    }
    pub fn member_storage_bytes_snapshot(&self) -> BTreeMap<String, (u64, u64)> {
        self.member_storage_bytes.lock().clone()
    }
    pub fn record_passive_peer_rtt(
        &self,
        local_region: &str,
        peer_region: &str,
        rtt_ms: f64,
        now_ms: u64,
        symmetric: bool,
    ) {
        let local = local_region.trim();
        let peer = peer_region.trim();
        if local.is_empty() || peer.is_empty() || !rtt_ms.is_finite() || rtt_ms < 0.0 {
            return;
        }
        let mut matrix = self.rtt_matrix.write();
        if symmetric {
            let _ = matrix.observe_passive_rtt_symmetric(local, peer, rtt_ms, now_ms);
        } else {
            let _ = matrix.observe_passive_rtt(local, peer, rtt_ms, now_ms);
        }
    }
    pub fn record_range_write(
        &self,
        collection: &str,
        range_id: u64,
        origin_region: &str,
        count: u64,
        now_ms: u64,
    ) {
        let collection = collection.trim();
        let origin_region = origin_region.trim();
        if collection.is_empty() || origin_region.is_empty() || count == 0 {
            return;
        }
        let range_key = format_range_id(range_id);
        let mut collector = self.demand.lock();
        let _ = collector.roll_window(now_ms);
        let _ = collector.record_write(collection, &range_key, origin_region, count);
    }
    pub fn record_range_fresh_read(
        &self,
        collection: &str,
        range_id: u64,
        origin_region: &str,
        count: u64,
        now_ms: u64,
    ) {
        let collection = collection.trim();
        let origin_region = origin_region.trim();
        if collection.is_empty() || origin_region.is_empty() || count == 0 {
            return;
        }
        let range_key = format_range_id(range_id);
        let mut collector = self.demand.lock();
        let _ = collector.roll_window(now_ms);
        let _ = collector.record_fresh_read(collection, &range_key, origin_region, count);
    }
    pub fn record_range_wan_bytes(
        &self,
        collection: &str,
        range_id: u64,
        intra_bytes: u64,
        cross_bytes: u64,
        now_ms: u64,
    ) {
        let collection = collection.trim();
        if collection.is_empty() || (intra_bytes == 0 && cross_bytes == 0) {
            return;
        }
        let range_key = format_range_id(range_id);
        let mut collector = self.demand.lock();
        let _ = collector.roll_window(now_ms);
        let _ = collector.record_wan_bytes(collection, &range_key, intra_bytes, cross_bytes);
    }
    pub fn roll_and_evict(&self, now_ms: u64) {
        {
            let mut collector = self.demand.lock();
            let _ = collector.roll_window(now_ms);
        }
        {
            let mut matrix = self.rtt_matrix.write();
            let _ = matrix.evict_stale(now_ms, DEFAULT_RTT_SAMPLE_MAX_AGE_MS);
        }
    }
    pub fn build_advice_json(
        &self,
        now_ms: u64,
        collection_filter: Option<&str>,
        ranges: &[RangePlacementState],
        members: &[RegionCapacityView],
        config: Option<PlacementAdvisorConfig>,
    ) -> serde_json::Value {
        let normalized_filter = collection_filter
            .map(str::trim)
            .filter(|filter| !filter.is_empty());
        let mut filtered_ranges: Vec<RangePlacementState> = ranges
            .iter()
            .filter(|range| normalized_filter.is_none_or(|filter| range.collection == filter))
            .cloned()
            .collect();
        filtered_ranges.sort_unstable_by(|left, right| {
            left.collection
                .cmp(&right.collection)
                .then_with(|| left.range_id.cmp(&right.range_id))
        });
        let demand_snapshot = {
            let mut collector = self.demand.lock();
            let _ = collector.roll_window(now_ms);
            collector.clone()
        };
        let rtt_snapshot = {
            let mut matrix = self.rtt_matrix.write();
            let _ = matrix.evict_stale(now_ms, DEFAULT_RTT_SAMPLE_MAX_AGE_MS);
            matrix.clone()
        };
        assert!(
            rtt_snapshot.is_passive_only(),
            "invariant: live placement RTT matrix must remain passive_only"
        );
        let mut effective_config = config.unwrap_or_default();
        effective_config.auto_apply = false;
        let advisor = PlacementAdvisor::new(effective_config.clone());
        assert!(
            advisor.is_dry_run_only(),
            "invariant: live placement advice must always run in dry_run mode"
        );
        let advice_json = advisor.placement_advice_json(
            now_ms,
            &filtered_ranges,
            members,
            &demand_snapshot,
            &rtt_snapshot,
        );
        let simulation = advisor.simulate(
            now_ms,
            &filtered_ranges,
            members,
            &demand_snapshot,
            &rtt_snapshot,
        );
        assert!(
            !simulation.auto_apply_enabled,
            "invariant: placement advisor simulation must never enable auto_apply"
        );
        let eligible_member_count = members
            .iter()
            .filter(|member| member.is_eligible_target())
            .count();
        assemble_advice_payload(AdvicePayloadInputs {
            now_ms,
            collection_filter: normalized_filter,
            evaluated_range_count: filtered_ranges.len(),
            eligible_member_count,
            config: &effective_config,
            advice_json,
            rejected: simulation.rejected,
            rtt_matrix_json: rtt_snapshot.snapshot_json(now_ms),
        })
    }
    pub fn simulate_recommendations(
        &self,
        now_ms: u64,
        collection_filter: Option<&str>,
        ranges: &[RangePlacementState],
        members: &[RegionCapacityView],
        config: Option<PlacementAdvisorConfig>,
    ) -> AdvisorSimulationReport {
        let normalized_filter = collection_filter
            .map(str::trim)
            .filter(|filter| !filter.is_empty());
        let mut filtered_ranges: Vec<RangePlacementState> = ranges
            .iter()
            .filter(|range| normalized_filter.is_none_or(|filter| range.collection == filter))
            .cloned()
            .collect();
        filtered_ranges.sort_unstable_by(|left, right| {
            left.collection
                .cmp(&right.collection)
                .then_with(|| left.range_id.cmp(&right.range_id))
        });
        let demand_snapshot = {
            let mut collector = self.demand.lock();
            let _ = collector.roll_window(now_ms);
            collector.clone()
        };
        let rtt_snapshot = {
            let mut matrix = self.rtt_matrix.write();
            let _ = matrix.evict_stale(now_ms, DEFAULT_RTT_SAMPLE_MAX_AGE_MS);
            matrix.clone()
        };
        assert!(
            rtt_snapshot.is_passive_only(),
            "invariant: live placement RTT matrix must remain passive_only"
        );
        let mut effective_config = config.unwrap_or_default();
        effective_config.auto_apply = false;
        let advisor = PlacementAdvisor::new(effective_config);
        let simulation = advisor.simulate(
            now_ms,
            &filtered_ranges,
            members,
            &demand_snapshot,
            &rtt_snapshot,
        );
        assert!(
            !simulation.auto_apply_enabled,
            "invariant: placement advisor simulation must never enable auto_apply"
        );
        simulation
    }
    pub fn rtt_snapshot_json(&self, now_ms: u64) -> serde_json::Value {
        let matrix = self.rtt_matrix.read();
        assert!(
            matrix.is_passive_only(),
            "invariant: live placement RTT matrix must remain passive_only"
        );
        matrix.snapshot_json(now_ms)
    }
}

pub(super) fn build_range_placement_states(
    catalog: &ShardOwnershipCatalog,
    peers: &BTreeMap<String, ClusterPeerInfo>,
    failure_domains: &FailureDomains,
    policy_store: Option<&PlacementPolicyStore>,
    database: &str,
) -> Vec<RangePlacementState> {
    let database_name = normalize_database_name(database);
    let known_regions = collect_known_data_regions(catalog, peers, failure_domains);
    let mut states = Vec::with_capacity(catalog.range_count());
    for range in catalog.entries() {
        let current_owner_id = node_id_from_identity(range.owner());
        let owner_peer = peers.get(&current_owner_id);
        let Some(current_owner_region) =
            resolve_node_region(&current_owner_id, owner_peer, failure_domains)
        else {
            continue;
        };
        let policy = resolve_range_policy_constraint(
            range,
            &current_owner_region,
            &known_regions,
            policy_store,
            database_name,
        );
        states.push(RangePlacementState {
            collection: range.collection().as_str().to_owned(),
            range_id: format_range_id(range.range_id().value()),
            current_owner_id,
            current_owner_region,
            current_epoch: range.epoch().value(),
            size_bytes: 0,
            last_move_ms: None,
            recent_abort_count: 0,
            policy,
        });
    }
    states.sort_unstable_by(|left, right| {
        left.collection
            .cmp(&right.collection)
            .then_with(|| left.range_id.cmp(&right.range_id))
    });
    states
}

pub(super) fn build_region_capacity_views(
    peers: &BTreeMap<String, ClusterPeerInfo>,
    draining_peers: &BTreeSet<String>,
    failure_domains: &FailureDomains,
    member_storage_bytes: Option<&BTreeMap<String, (u64, u64)>>,
) -> Vec<RegionCapacityView> {
    let mut views = Vec::with_capacity(peers.len());
    for (node_id, peer) in peers {
        let Some(region) = resolve_node_region(&peer.node_id, Some(peer), failure_domains)
            .or_else(|| resolve_node_region(node_id, Some(peer), failure_domains))
        else {
            continue;
        };
        let is_draining =
            draining_peers.contains(&peer.node_id) || draining_peers.contains(node_id);
        let is_active_data = !peer.is_witness && !is_draining;
        let (used_bytes, capacity_bytes) = member_storage_bytes
            .and_then(|map| map.get(&peer.node_id).or_else(|| map.get(node_id)).copied())
            .unwrap_or((0, DEFAULT_ASSUMED_MEMBER_CAPACITY_BYTES));
        views.push(RegionCapacityView {
            region,
            member_id: peer.node_id.clone(),
            used_bytes,
            capacity_bytes,
            is_active_data,
            is_draining,
        });
    }
    views.sort_unstable_by(|left, right| {
        left.region
            .cmp(&right.region)
            .then_with(|| left.member_id.cmp(&right.member_id))
    });
    views
}

struct AdvicePayloadInputs<'a> {
    now_ms: u64,
    collection_filter: Option<&'a str>,
    evaluated_range_count: usize,
    eligible_member_count: usize,
    config: &'a AdvisorConfig,
    advice_json: serde_json::Value,
    rejected: Vec<RejectedCandidate>,
    rtt_matrix_json: serde_json::Value,
}

fn assemble_advice_payload(inputs: AdvicePayloadInputs<'_>) -> serde_json::Value {
    let serde_json::Value::Object(mut object) = inputs.advice_json else {
        panic!("invariant: PlacementAdviceReport always serializes to a JSON object");
    };
    let mut rejected = inputs.rejected;
    rejected.sort_unstable_by(|left, right| {
        left.collection
            .cmp(&right.collection)
            .then_with(|| left.range_id.cmp(&right.range_id))
    });
    let skipped_json: Vec<serde_json::Value> = rejected
        .into_iter()
        .map(|entry| {
            let detail = entry.reason.to_string();
            serde_json::json!({
                "collection": entry.collection,
                "range_id": entry.range_id,
                "reason": entry.reason,
                "detail": detail,
            })
        })
        .collect();
    object.insert("ok".to_owned(), serde_json::Value::Bool(true));
    object.insert(
        "mode".to_owned(),
        serde_json::Value::String(ADVICE_MODE_DRY_RUN.to_owned()),
    );
    object.insert("auto_apply".to_owned(), serde_json::Value::Bool(false));
    object.insert(
        "auto_apply_enabled".to_owned(),
        serde_json::Value::Bool(false),
    );
    object.insert(
        "generated_at_ms".to_owned(),
        serde_json::Value::from(inputs.now_ms),
    );
    object.insert(
        "collection_filter".to_owned(),
        inputs
            .collection_filter
            .map_or(serde_json::Value::Null, serde_json::Value::from),
    );
    object.insert(
        "evaluated_range_count".to_owned(),
        serde_json::Value::from(inputs.evaluated_range_count),
    );
    object.insert(
        "eligible_member_count".to_owned(),
        serde_json::Value::from(inputs.eligible_member_count),
    );
    object.insert("rtt_matrix".to_owned(), inputs.rtt_matrix_json);
    object.insert("skipped".to_owned(), serde_json::Value::Array(skipped_json));
    object.insert(
        "guardrails".to_owned(),
        build_guardrails_json(inputs.config),
    );
    let payload = serde_json::Value::Object(object);
    assert_advice_payload_invariants(&payload);
    payload
}

fn build_guardrails_json(config: &AdvisorConfig) -> serde_json::Value {
    serde_json::json!({
        "mode": ADVICE_MODE_DRY_RUN,
        "auto_apply": false,
        "auto_apply_enabled": false,
        "rtt_observation_mode": RTT_OBSERVATION_MODE_PASSIVE,
        "constraints_honored": true,
        "persistence_windows_min": config.persistence_windows_min,
        "cooldown_ms_min": config.cooldown_ms_min,
        "cooldown_ms_max": config.cooldown_ms_max,
        "abort_backoff_multiplier": config.abort_backoff_multiplier,
        "benefit_margin_permille_min": config.benefit_margin_permille_min,
        "migration_payback_windows_max": config.migration_payback_windows_max,
        "ops_per_window_min": config.ops_per_window_min,
        "target_capacity_utilization_permille_max": config.target_capacity_utilization_permille_max,
    })
}

fn assert_advice_payload_invariants(payload: &serde_json::Value) {
    assert_eq!(
        payload.get("ok").and_then(serde_json::Value::as_bool),
        Some(true),
        "invariant: live placement advice payload must set ok == true"
    );
    assert_eq!(
        payload.get("mode").and_then(serde_json::Value::as_str),
        Some(ADVICE_MODE_DRY_RUN),
        "invariant: live placement advice payload must always report mode == dry_run"
    );
    assert_eq!(
        payload
            .get("auto_apply")
            .and_then(serde_json::Value::as_bool),
        Some(false),
        "invariant: live placement advice payload must keep auto_apply == false"
    );
    assert_eq!(
        payload
            .get("auto_apply_enabled")
            .and_then(serde_json::Value::as_bool),
        Some(false),
        "invariant: live placement advice payload must keep auto_apply_enabled == false"
    );
    assert_eq!(
        payload
            .get("constraints_honored")
            .and_then(serde_json::Value::as_bool),
        Some(true),
        "invariant: live placement advice payload must strictly honor hard constraints"
    );
}

fn format_range_id(range_id: u64) -> String {
    range_id.to_string()
}

fn normalize_database_name(database: &str) -> &str {
    let trimmed = database.trim();
    if trimmed.is_empty() {
        DEFAULT_POLICY_DATABASE
    } else {
        trimmed
    }
}

fn resolve_node_region(
    node_id: &str,
    peer: Option<&ClusterPeerInfo>,
    failure_domains: &FailureDomains,
) -> Option<String> {
    let normalized = node_id.strip_prefix("CN=").unwrap_or(node_id).trim();
    if normalized.is_empty() {
        return None;
    }
    if let Some(region) = failure_domains.domain_value(normalized, FAILURE_DOMAIN_KEY_REGION) {
        let trimmed = region.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_owned());
        }
    }
    peer.and_then(|info| info.failure_domains.get(FAILURE_DOMAIN_KEY_REGION))
        .map(|region| region.trim())
        .filter(|region| !region.is_empty())
        .map(str::to_owned)
}

fn collect_known_data_regions(
    catalog: &ShardOwnershipCatalog,
    peers: &BTreeMap<String, ClusterPeerInfo>,
    failure_domains: &FailureDomains,
) -> BTreeSet<String> {
    let mut regions = BTreeSet::new();
    for (node_id, peer) in peers {
        if peer.is_witness {
            continue;
        }
        if let Some(region) = resolve_node_region(&peer.node_id, Some(peer), failure_domains)
            .or_else(|| resolve_node_region(node_id, Some(peer), failure_domains))
        {
            regions.insert(region);
        }
    }
    for range in catalog.entries() {
        let owner_id = node_id_from_identity(range.owner());
        if let Some(region) = resolve_node_region(&owner_id, peers.get(&owner_id), failure_domains)
        {
            regions.insert(region);
        }
        for replica in range.hot_mirror_replicas() {
            let replica_id = node_id_from_identity(replica);
            if let Some(region) =
                resolve_node_region(&replica_id, peers.get(&replica_id), failure_domains)
            {
                regions.insert(region);
            }
        }
    }
    regions
}

fn resolve_range_policy_constraint(
    range: &RangeOwnership,
    current_owner_region: &str,
    known_regions: &BTreeSet<String>,
    policy_store: Option<&PlacementPolicyStore>,
    database: &str,
) -> RangePolicyConstraint {
    let splittable = range
        .placement()
        .attribute(ATTRIBUTE_SPLITTABLE)
        .is_none_or(|raw| !matches!(raw.trim(), "false" | "0"));
    let Some(store) = policy_store else {
        let mut permitted = known_regions.clone();
        permitted.insert(current_owner_region.to_owned());
        return RangePolicyConstraint {
            permitted_owner_regions: permitted,
            fixed_home: None,
            splittable,
        };
    };
    let Ok(effective) = store.resolve_effective_policy(
        database,
        range.collection().as_str(),
        range.logical_partition_id(),
    ) else {
        return RangePolicyConstraint {
            permitted_owner_regions: BTreeSet::new(),
            fixed_home: Some(current_owner_region.to_owned()),
            splittable: false,
        };
    };
    policy_constraint_from_effective(&effective, current_owner_region, known_regions, splittable)
}

fn policy_constraint_from_effective(
    effective: &EffectivePlacementPolicy,
    current_owner_region: &str,
    known_regions: &BTreeSet<String>,
    splittable: bool,
) -> RangePolicyConstraint {
    let allowed_regions = match (&effective.owner_regions, &effective.replica_regions) {
        (Some(owners), Some(replicas)) => owners.intersection(replicas).cloned().collect(),
        (Some(owners), None) => owners.clone(),
        (None, Some(replicas)) => replicas.clone(),
        (None, None) => {
            let mut all = known_regions.clone();
            all.insert(current_owner_region.to_owned());
            all
        }
    };
    let constraints = HardPlacementConstraints {
        pinned_region: effective.fixed_home.clone(),
        required_regions: effective.required_regions.clone().unwrap_or_default(),
        allowed_regions,
    };
    RangePolicyConstraint::from_hard_constraints(&constraints, splittable)
}

fn enrich_range_placement_states(
    states: &mut [RangePlacementState],
    move_history: &BTreeMap<(String, String), MoveHistoryEntry>,
    recorded_sizes: &BTreeMap<(String, String), u64>,
    local_estimated_sizes: &BTreeMap<(String, String), u64>,
) {
    for state in states {
        let key = (state.collection.clone(), state.range_id.clone());
        if let Some(entry) = move_history.get(&key) {
            state.last_move_ms = entry.last_move_ms;
            state.recent_abort_count = entry.recent_abort_count;
        }
        let recorded = recorded_sizes.get(&key).copied().unwrap_or(0);
        let estimated = local_estimated_sizes.get(&key).copied().unwrap_or(0);
        state.size_bytes = if recorded > 0 { recorded } else { estimated };
    }
}

struct LiveAdvisorInputs {
    catalog: ShardOwnershipCatalog,
    catalog_version: u64,
    policy_store: PlacementPolicyStore,
    ranges: Vec<RangePlacementState>,
    members: Vec<RegionCapacityView>,
    healthy_admitted_members: BTreeSet<String>,
    layout_views: Vec<MemberLayoutView>,
}

impl LiveClusterCoordinator {
    pub fn sync_observed_member_storage_bytes(self: &Arc<Self>) {
        let mut probe = crate::json::Map::new();
        self.describe_members(&mut probe);
        if let Some(health_map) = probe
            .get("member_health")
            .and_then(crate::json::Value::as_object)
        {
            for (peer_id, entry) in health_map {
                let Some(fields) = entry.as_object() else {
                    continue;
                };
                let total = fields
                    .get("volume_total_bytes")
                    .and_then(crate::json::Value::as_u64);
                let available = fields
                    .get("volume_available_bytes")
                    .and_then(crate::json::Value::as_u64);
                if let (Some(total_bytes), Some(available_bytes)) = (total, available) {
                    if total_bytes > 0 {
                        self.placement_telemetry.record_member_volume_bytes(
                            peer_id,
                            total_bytes,
                            available_bytes,
                        );
                    }
                }
            }
        }
        self.sync_local_volume_bytes();
    }

    pub fn build_live_placement_advice_json(&self, collection: Option<&str>) -> serde_json::Value {
        self.build_live_placement_advice_json_at(collection, now_epoch_ms())
    }

    pub fn build_live_placement_advice_json_at(
        &self,
        collection: Option<&str>,
        now_ms: u64,
    ) -> serde_json::Value {
        self.sync_from_supervisor_log();
        self.sync_passive_rtt_from_supervisor(now_ms);
        let inputs = self.collect_live_advisor_inputs();
        let payload = self.placement_telemetry.build_advice_json(
            now_ms,
            collection,
            &inputs.ranges,
            &inputs.members,
            None,
        );
        assert_eq!(
            payload
                .get("auto_apply")
                .and_then(serde_json::Value::as_bool),
            Some(false),
            "invariant: live placement advice must always keep auto_apply == false"
        );
        payload
    }

    pub fn get_placement_policies_json(
        &self,
        database: Option<&str>,
        collection: Option<&str>,
        partition: Option<&str>,
    ) -> Result<serde_json::Value, PlacementPolicyApiError> {
        let store = self.placement_policies.read();
        render_policy_store_json(&store, database, collection, partition)
    }

    pub fn put_placement_policy_json(
        &self,
        request: PutPlacementPolicyRequest,
    ) -> Result<serde_json::Value, PlacementPolicyApiError> {
        self.sync_from_supervisor_log();
        let members = self.member_layout_views();
        let (applied, policies_snapshot) = {
            let mut store = self.placement_policies.write();
            let applied = apply_put_placement_policy(&mut store, &request, &members)?;
            let snapshot = render_policy_store_json(
                &store,
                Some(&applied.database),
                applied.collection.as_deref(),
                applied.partition.as_deref(),
            )?;
            (applied, snapshot)
        };
        Ok(serde_json::json!({
            "ok": true,
            "level": applied.level,
            "database": applied.database,
            "collection": applied.collection,
            "partition": applied.partition,
            "colocate_with": applied.colocate_with,
            "effective": applied.effective,
            "legal_plan": applied.legal_plan,
            "policies": policies_snapshot,
        }))
    }

    pub fn autonomous_placement_reconciler(&self) -> &AutonomousPlacementReconciler {
        self.placement_telemetry.reconciler()
    }

    pub fn autonomous_placement_status_json(&self) -> serde_json::Value {
        self.autonomous_placement_status_json_at(now_epoch_ms())
    }

    pub fn autonomous_placement_status_json_at(&self, now_ms: u64) -> serde_json::Value {
        self.placement_telemetry.reconciler().status_json(now_ms)
    }

    pub async fn run_autonomous_placement_cycle(self: &Arc<Self>) -> ReconcilerCycleOutcome {
        self.run_autonomous_placement_cycle_at(now_epoch_ms()).await
    }

    pub async fn run_autonomous_placement_cycle_at(
        self: &Arc<Self>,
        now_ms: u64,
    ) -> ReconcilerCycleOutcome {
        let _pass = self.rebalance_pass.lock().await;
        self.sync_from_supervisor_log();
        let is_leader = self.supervisor.is_control_leader();
        let lease_valid = self.supervisor.has_valid_cluster_lease();
        let admitted = self.peers.read().contains_key(&self.config.node_id);
        let any_draining = !self.draining_peers.read().is_empty();
        let catalog_version = self
            .catalog_snapshot()
            .topology_snapshot()
            .version()
            .value();
        let decision = self.autonomous_placement_reconciler().plan_cycle_decision(
            now_ms,
            is_leader,
            lease_valid,
            admitted,
            any_draining,
            catalog_version,
        );
        let (request, policy_violations_only) = match decision {
            ReconcilerCycleDecision::Skip { reason } => {
                return ReconcilerCycleOutcome::Skipped {
                    reason,
                    at_ms: now_ms,
                };
            }
            ReconcilerCycleDecision::Proceed {
                request,
                policy_violations_only,
            } => (request, policy_violations_only),
        };
        match self
            .apply_placement_advice_guarded_async_at(request, now_ms, policy_violations_only)
            .await
        {
            Ok(report) => {
                let circuit_tripped = self
                    .autonomous_placement_reconciler()
                    .record_cycle_result(now_ms, &report);
                ReconcilerCycleOutcome::Executed {
                    report,
                    circuit_tripped,
                    at_ms: now_ms,
                }
            }
            Err(err) => {
                let error = err.to_string();
                let circuit_tripped = self
                    .autonomous_placement_reconciler()
                    .record_cycle_error(now_ms, &error);
                ReconcilerCycleOutcome::Aborted {
                    error,
                    circuit_tripped,
                    at_ms: now_ms,
                }
            }
        }
    }

    pub fn apply_placement_advice_guarded(
        self: &Arc<Self>,
        request: PlacementApplyRequest,
    ) -> Result<PlacementApplyReport, PlacementApplyError> {
        self.apply_placement_advice_guarded_at(request, now_epoch_ms())
    }

    pub fn apply_placement_advice_guarded_at(
        self: &Arc<Self>,
        request: PlacementApplyRequest,
        now_ms: u64,
    ) -> Result<PlacementApplyReport, PlacementApplyError> {
        let (plan, advisor_config) =
            self.plan_live_guarded_apply(&request, now_ms, |recs, _| recs.to_vec())?;
        if request.is_dry_run() {
            return Ok(plan.into_dry_run_report());
        }
        let advisor = PlacementAdvisor::new(advisor_config);
        let mut actions: Vec<PlacementApplyActionRecord> = plan.skipped;
        for candidate in plan.planned {
            let outcome = self.execute_guarded_candidate(&candidate, now_ms, &advisor);
            actions.push(candidate.into_record(outcome));
        }
        sort_action_records(&mut actions);
        let final_catalog_version = self
            .catalog_snapshot()
            .topology_snapshot()
            .version()
            .value();
        Ok(PlacementApplyReport::from_actions(
            final_catalog_version,
            false,
            actions,
        ))
    }

    async fn apply_placement_advice_guarded_async_at(
        self: &Arc<Self>,
        request: PlacementApplyRequest,
        now_ms: u64,
        policy_violations_only: bool,
    ) -> Result<PlacementApplyReport, PlacementApplyError> {
        let (plan, advisor_config) =
            self.plan_live_guarded_apply(&request, now_ms, |recs, ranges| {
                filter_recommendations_for_policy_mode(recs, ranges, policy_violations_only)
            })?;
        if request.is_dry_run() {
            return Ok(plan.into_dry_run_report());
        }
        let advisor = PlacementAdvisor::new(advisor_config);
        let mut actions: Vec<PlacementApplyActionRecord> = plan.skipped;
        for candidate in plan.planned {
            let outcome = match self.autonomous_cycle_still_safe() {
                Ok(()) => {
                    self.execute_guarded_candidate_async(&candidate, now_ms, &advisor)
                        .await
                }
                Err(reason) => PlacementApplyActionOutcome::Skipped { reason },
            };
            actions.push(candidate.into_record(outcome));
        }
        sort_action_records(&mut actions);
        let final_catalog_version = self
            .catalog_snapshot()
            .topology_snapshot()
            .version()
            .value();
        Ok(PlacementApplyReport::from_actions(
            final_catalog_version,
            false,
            actions,
        ))
    }

    fn autonomous_cycle_still_safe(&self) -> Result<(), String> {
        if !self.supervisor.is_control_leader() {
            return Err("lost control-plane leadership mid-cycle".to_owned());
        }
        if !self.supervisor.has_valid_cluster_lease() {
            return Err("lost valid cluster quorum lease mid-cycle".to_owned());
        }
        if !self.draining_peers.read().is_empty() {
            return Err("operator peer drain started mid-cycle".to_owned());
        }
        Ok(())
    }

    fn plan_live_guarded_apply(
        self: &Arc<Self>,
        request: &PlacementApplyRequest,
        now_ms: u64,
        filter_recommendations: impl FnOnce(
            &[AdvisorRecommendation],
            &[RangePlacementState],
        ) -> Vec<AdvisorRecommendation>,
    ) -> Result<(GuardedApplyPlan, AdvisorConfig), PlacementApplyError> {
        self.sync_from_supervisor_log();
        self.sync_passive_rtt_from_supervisor(now_ms);
        self.sync_observed_member_storage_bytes();
        let inputs = self.collect_live_advisor_inputs();
        if let Some(expected) = request.expected_catalog_version {
            if expected != inputs.catalog_version {
                return Err(PlacementApplyError::CatalogVersionConflict {
                    expected,
                    actual: inputs.catalog_version,
                });
            }
        }
        let advisor_config = AdvisorConfig::default();
        let simulation = self.placement_telemetry.simulate_recommendations(
            now_ms,
            request.effective_collection(),
            &inputs.ranges,
            &inputs.members,
            Some(advisor_config.clone()),
        );
        let filtered_recommendations =
            filter_recommendations(&simulation.recommendations, &inputs.ranges);
        let live_ranges: BTreeMap<(String, u64), RangePlacementState> = inputs
            .ranges
            .iter()
            .filter_map(|state| {
                let rid = state.range_id.parse::<u64>().ok()?;
                Some(((state.collection.clone(), rid), state.clone()))
            })
            .collect();
        let mut logical_partitions: BTreeMap<(String, u64), Option<String>> = BTreeMap::new();
        let mut range_slot_widths: BTreeMap<(String, u64), u16> = BTreeMap::new();
        for range in inputs.catalog.entries() {
            let wire = WireRangeOwnership::from_range(range);
            let key = (
                range.collection().as_str().to_owned(),
                range.range_id().value(),
            );
            logical_partitions.insert(key.clone(), range.logical_partition_id().map(str::to_owned));
            range_slot_widths.insert(key, wire.slot_end.saturating_sub(wire.slot_start));
        }
        let live_members: BTreeMap<String, RegionCapacityView> = inputs
            .members
            .iter()
            .map(|member| (member.member_id.clone(), member.clone()))
            .collect();

        let plan = plan_guarded_apply(&GuardedApplyPlanInputs {
            now_ms,
            request,
            catalog_version: inputs.catalog_version,
            recommendations: &filtered_recommendations,
            live_ranges: &live_ranges,
            logical_partitions: &logical_partitions,
            range_slot_widths: &range_slot_widths,
            live_members: &live_members,
            healthy_admitted_members: &inputs.healthy_admitted_members,
            policy_store: &inputs.policy_store,
            database: DEFAULT_POLICY_DATABASE,
            member_layout_views: &inputs.layout_views,
            advisor_config: &advisor_config,
        })?;
        Ok((plan, advisor_config))
    }

    fn execute_guarded_candidate(
        self: &Arc<Self>,
        candidate: &PlannedGuardedAction,
        now_ms: u64,
        advisor: &PlacementAdvisor,
    ) -> PlacementApplyActionOutcome {
        if let Err(reason) = self.revalidate_candidate_before_execution(candidate, now_ms, advisor)
        {
            return PlacementApplyActionOutcome::Skipped { reason };
        }
        match candidate.action_kind {
            PlacementApplyActionKind::MoveWhole => {
                let result = self.rebalance_range_online_blocking(
                    &candidate.collection,
                    candidate.range_id,
                    &candidate.to_owner_id,
                );
                self.finalize_move_whole_outcome(candidate, now_ms, result)
            }
            PlacementApplyActionKind::SplitAndMove => {
                let result = self.split_range_online_blocking(
                    &candidate.collection,
                    candidate.range_id,
                    Some(&candidate.to_owner_id),
                );
                self.finalize_split_and_move_outcome(candidate, now_ms, result)
            }
        }
    }

    async fn execute_guarded_candidate_async(
        self: &Arc<Self>,
        candidate: &PlannedGuardedAction,
        now_ms: u64,
        advisor: &PlacementAdvisor,
    ) -> PlacementApplyActionOutcome {
        if let Err(reason) = self.revalidate_candidate_before_execution(candidate, now_ms, advisor)
        {
            return PlacementApplyActionOutcome::Skipped { reason };
        }
        match candidate.action_kind {
            PlacementApplyActionKind::MoveWhole => {
                let result = self
                    .rebalance_range_online(
                        &candidate.collection,
                        candidate.range_id,
                        &candidate.to_owner_id,
                    )
                    .await;
                self.finalize_move_whole_outcome(candidate, now_ms, result)
            }
            PlacementApplyActionKind::SplitAndMove => {
                let result = self
                    .split_range_online(
                        &candidate.collection,
                        candidate.range_id,
                        Some(&candidate.to_owner_id),
                    )
                    .await;
                self.finalize_split_and_move_outcome(candidate, now_ms, result)
            }
        }
    }

    fn finalize_move_whole_outcome(
        &self,
        candidate: &PlannedGuardedAction,
        now_ms: u64,
        result: RedDBResult<WireRangeOwnership>,
    ) -> PlacementApplyActionOutcome {
        match result {
            Ok(_moved) => {
                self.placement_telemetry.record_range_move_success(
                    &candidate.collection,
                    candidate.range_id,
                    now_ms,
                );
                PlacementApplyActionOutcome::Applied
            }
            Err(err) => {
                self.placement_telemetry.record_range_move_abort(
                    &candidate.collection,
                    candidate.range_id,
                    now_ms,
                );
                PlacementApplyActionOutcome::Failed {
                    error: err.to_string(),
                }
            }
        }
    }

    fn finalize_split_and_move_outcome(
        &self,
        candidate: &PlannedGuardedAction,
        now_ms: u64,
        result: RedDBResult<(WireRangeOwnership, WireRangeOwnership)>,
    ) -> PlacementApplyActionOutcome {
        match result {
            Ok((_retained, moved)) => {
                self.placement_telemetry.record_range_move_success(
                    &candidate.collection,
                    candidate.range_id,
                    now_ms,
                );
                self.placement_telemetry.record_range_move_success(
                    &candidate.collection,
                    moved.range_id,
                    now_ms,
                );
                PlacementApplyActionOutcome::Applied
            }
            Err(err) => {
                self.placement_telemetry.record_range_move_abort(
                    &candidate.collection,
                    candidate.range_id,
                    now_ms,
                );
                PlacementApplyActionOutcome::Failed {
                    error: err.to_string(),
                }
            }
        }
    }

    fn revalidate_candidate_before_execution(
        &self,
        candidate: &PlannedGuardedAction,
        now_ms: u64,
        advisor: &PlacementAdvisor,
    ) -> Result<(), String> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(&candidate.collection)
            .map_err(|err| format!("invalid collection id: {err}"))?;
        let live_range = self
            .catalog
            .read()
            .range(&coll_id, RangeId::new(candidate.range_id))
            .cloned()
            .ok_or_else(|| "range no longer exists before execution".to_owned())?;
        let live_owner = node_id_from_identity(live_range.owner());
        if live_owner != candidate.from_owner_id {
            return Err(format!(
                "range owner changed before execution (expected {}, actual {live_owner})",
                candidate.from_owner_id
            ));
        }
        if live_range.epoch().value() != candidate.source_epoch {
            return Err(format!(
                "range epoch changed before execution (expected {}, actual {})",
                candidate.source_epoch,
                live_range.epoch().value()
            ));
        }
        if candidate.action_kind == PlacementApplyActionKind::SplitAndMove {
            let wire = WireRangeOwnership::from_range(&live_range);
            if wire.slot_end.saturating_sub(wire.slot_start) < 2 {
                return Err("range has fewer than 2 slots before split execution".to_owned());
            }
        }
        let history = self
            .placement_telemetry
            .range_move_history(&candidate.collection, candidate.range_id);
        if let Some(remaining_ms) = cooldown_remaining_ms(history, now_ms, advisor) {
            return Err(format!(
                "range cooldown active before execution ({remaining_ms}ms remaining)"
            ));
        }
        let target_peer = self
            .peers
            .read()
            .get(&candidate.to_owner_id)
            .cloned()
            .ok_or_else(|| {
                format!(
                    "target member `{}` no longer admitted",
                    candidate.to_owner_id
                )
            })?;
        if target_peer.is_witness || self.is_member_draining(&candidate.to_owner_id) {
            return Err(format!(
                "target member `{}` is witness or draining before execution",
                candidate.to_owner_id
            ));
        }
        let disk_pressured = self.disk_pressured_peers();
        if disk_pressured.contains(&candidate.to_owner_id) {
            return Err(format!(
                "target member `{}` entered disk pressure before execution",
                candidate.to_owner_id
            ));
        }
        let live_views = self.live_member_layout_views();
        if !live_views
            .iter()
            .any(|v| v.node_id == candidate.to_owner_id && v.is_active_data_member())
        {
            return Err(format!(
                "target member `{}` is not active and healthy before execution",
                candidate.to_owner_id
            ));
        }
        let storage = self.collect_live_member_storage_bytes(&disk_pressured);
        let (used_bytes, capacity_bytes) = storage
            .get(&candidate.to_owner_id)
            .copied()
            .unwrap_or((0, DEFAULT_ASSUMED_MEMBER_CAPACITY_BYTES));
        let cap_view = RegionCapacityView {
            region: candidate.to_region.clone(),
            member_id: candidate.to_owner_id.clone(),
            used_bytes,
            capacity_bytes,
            is_active_data: true,
            is_draining: false,
        };
        let cap_max = advisor.config().target_capacity_utilization_permille_max;
        let projected = cap_view
            .projected_utilization_permille(candidate.migration_copy_bytes)
            .unwrap_or(u16::MAX);
        if projected > cap_max {
            return Err(format!(
                "target member `{}` utilization ({projected} permille) exceeds cap ({cap_max})",
                candidate.to_owner_id
            ));
        }
        let effective = self
            .placement_policies
            .read()
            .resolve_effective_policy(
                DEFAULT_POLICY_DATABASE,
                &candidate.collection,
                live_range.logical_partition_id(),
            )
            .map_err(|err| format!("placement policy invalid before execution: {err}"))?;
        if effective.fixed_home.is_some()
            || !effective.is_owner_region_permitted(&candidate.to_region)
        {
            return Err(format!(
                "target region `{}` disallowed by placement policy before execution",
                candidate.to_region
            ));
        }
        Ok(())
    }

    fn collect_live_advisor_inputs(&self) -> LiveAdvisorInputs {
        let catalog = self.catalog_snapshot();
        let catalog_version = catalog.topology_snapshot().version().value();
        let peers = self.peers.read().clone();
        let draining_peers = self.draining_peers.read().clone();
        let failure_domains = self.failure_domains.read().clone();
        let policy_store = self.placement_policies.read().clone();
        let disk_pressured = self.disk_pressured_peers();
        let layout_views = self.live_member_layout_views();
        let active_ids: BTreeSet<String> = layout_views
            .iter()
            .filter(|view| view.is_active)
            .map(|view| view.node_id.clone())
            .collect();
        let healthy_admitted_members: BTreeSet<String> = layout_views
            .iter()
            .filter(|view| view.is_active_data_member() && !disk_pressured.contains(&view.node_id))
            .map(|view| view.node_id.clone())
            .collect();
        let storage_bytes = self.collect_live_member_storage_bytes(&disk_pressured);

        let mut ranges = build_range_placement_states(
            &catalog,
            &peers,
            &failure_domains,
            Some(&policy_store),
            DEFAULT_POLICY_DATABASE,
        );
        let move_history = self.placement_telemetry.move_history_snapshot();
        let recorded_sizes = self.placement_telemetry.range_size_bytes_snapshot();
        let local_sizes = self.estimate_local_range_sizes_bytes(&catalog);
        enrich_range_placement_states(&mut ranges, &move_history, &recorded_sizes, &local_sizes);

        let mut members = build_region_capacity_views(
            &peers,
            &draining_peers,
            &failure_domains,
            Some(&storage_bytes),
        );
        if !active_ids.is_empty() {
            for member in &mut members {
                if !active_ids.contains(&member.member_id) {
                    member.is_active_data = false;
                }
            }
        }

        LiveAdvisorInputs {
            catalog,
            catalog_version,
            policy_store,
            ranges,
            members,
            healthy_admitted_members,
            layout_views,
        }
    }

    fn sync_local_volume_bytes(&self) {
        if let Ok(runtime) = self.runtime_ref() {
            if let Some((total_bytes, available_bytes)) = runtime.local_volume_bytes() {
                if total_bytes > 0 {
                    self.placement_telemetry.record_member_volume_bytes(
                        &self.config.node_id,
                        total_bytes,
                        available_bytes,
                    );
                }
            }
        }
    }

    fn collect_live_member_storage_bytes(
        &self,
        disk_pressured: &BTreeSet<String>,
    ) -> BTreeMap<String, (u64, u64)> {
        self.sync_local_volume_bytes();
        let mut storage = self.placement_telemetry.member_storage_bytes_snapshot();
        for pressured_id in disk_pressured {
            let capacity = storage
                .get(pressured_id)
                .map_or(DEFAULT_ASSUMED_MEMBER_CAPACITY_BYTES, |&(_, cap)| {
                    cap.max(1)
                });
            storage.insert(pressured_id.clone(), (capacity, capacity));
        }
        storage
    }

    fn estimate_local_range_sizes_bytes(
        &self,
        catalog: &ShardOwnershipCatalog,
    ) -> BTreeMap<(String, String), u64> {
        let Ok(runtime) = self.runtime_ref() else {
            return BTreeMap::new();
        };
        let db = runtime.db();
        let store = db.store();
        let mut local_by_collection: BTreeMap<String, Vec<(String, u64)>> = BTreeMap::new();
        for range in catalog.entries() {
            if range.role_of(&self.local_identity) == RangeRole::NoCopy {
                continue;
            }
            let wire = WireRangeOwnership::from_range(range);
            let slot_width = u64::from(wire.slot_end.saturating_sub(wire.slot_start).max(1));
            local_by_collection
                .entry(range.collection().as_str().to_owned())
                .or_default()
                .push((format_range_id(range.range_id().value()), slot_width));
        }
        let mut estimates = BTreeMap::new();
        for (collection, ranges) in local_by_collection {
            let Some(manager) = store.get_collection(&collection) else {
                continue;
            };
            let resident_bytes = manager.memory_bytes();
            let row_count = u64::try_from(manager.count()).unwrap_or(u64::MAX);
            let collection_bytes = if resident_bytes > 0 {
                resident_bytes
            } else {
                row_count.saturating_mul(DEFAULT_ESTIMATED_BYTES_PER_ROW)
            };
            if collection_bytes == 0 {
                continue;
            }
            let total_slots = ranges
                .iter()
                .map(|(_, width)| *width)
                .fold(0_u64, u64::saturating_add)
                .max(1);
            for (range_id, width) in ranges {
                let share = u128::from(collection_bytes)
                    .saturating_mul(u128::from(width))
                    .div_ceil(u128::from(total_slots));
                let range_bytes = u64::try_from(share).unwrap_or(u64::MAX);
                estimates.insert((collection.clone(), range_id), range_bytes);
            }
        }
        estimates
    }
}

pub(super) fn spawn_autonomous_placement_reconciler_loop_on(
    handle: &tokio::runtime::Handle,
    coord: std::sync::Weak<LiveClusterCoordinator>,
) -> tokio::task::JoinHandle<()> {
    handle.spawn(run_autonomous_placement_reconciler_loop(coord))
}

async fn run_autonomous_placement_reconciler_loop(coord: std::sync::Weak<LiveClusterCoordinator>) {
    loop {
        let sleep_ms = {
            let Some(live) = coord.upgrade() else {
                break;
            };
            if live.supervisor().is_stopped() {
                break;
            }
            live.autonomous_placement_reconciler()
                .config()
                .interval_ms
                .max(100)
        };
        tokio::time::sleep(std::time::Duration::from_millis(sleep_ms)).await;
        let Some(live) = coord.upgrade() else {
            break;
        };
        if live.supervisor().is_stopped() {
            break;
        }
        if !live.autonomous_placement_reconciler().config().enabled {
            continue;
        }
        match live.run_autonomous_placement_cycle().await {
            ReconcilerCycleOutcome::Skipped { .. } => {}
            ReconcilerCycleOutcome::Executed {
                report,
                circuit_tripped,
                ..
            } => {
                if report.applied > 0 || report.failed > 0 || circuit_tripped {
                    tracing::info!(
                        target: "reddb::cluster::placement",
                        node_id = %live.node_id(),
                        applied = report.applied,
                        skipped = report.skipped,
                        failed = report.failed,
                        circuit_tripped,
                        catalog_version = report.catalog_version,
                        "autonomous placement reconciler cycle completed"
                    );
                }
            }
            ReconcilerCycleOutcome::Aborted {
                error,
                circuit_tripped,
                ..
            } => {
                tracing::info!(
                    target: "reddb::cluster::placement",
                    node_id = %live.node_id(),
                    error = %error,
                    circuit_tripped,
                    "autonomous placement reconciler cycle aborted"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::live_coordinator::node_identity_for_id;
    use crate::cluster::ownership::{PlacementMetadata, RangeBounds, ShardKeyMode};
    use crate::cluster::placement_policy::PlacementPolicyLayer;
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;
    fn region_set(regions: &[&str]) -> BTreeSet<String> {
        regions.iter().map(|region| (*region).to_owned()).collect()
    }
    fn peer_map() -> BTreeMap<String, ClusterPeerInfo> {
        let mut peers = BTreeMap::new();
        peers.insert(
            "us-1".to_owned(),
            ClusterPeerInfo::data("us-1", "10.0.1.1:5001", "10.0.1.1:8080", "10.0.1.1:7001"),
        );
        peers.insert(
            "eu-1".to_owned(),
            ClusterPeerInfo::data("eu-1", "10.0.2.1:5001", "10.0.2.1:8080", "10.0.2.1:7001"),
        );
        peers.insert(
            "eu-2".to_owned(),
            ClusterPeerInfo::data("eu-2", "10.0.2.2:5001", "10.0.2.2:8080", "10.0.2.2:7001"),
        );
        peers.insert(
            "eu-w1".to_owned(),
            ClusterPeerInfo::witness("eu-w1", "10.0.2.3:5001"),
        );
        peers.insert(
            "eu-drain".to_owned(),
            ClusterPeerInfo::data(
                "eu-drain",
                "10.0.2.4:5001",
                "10.0.2.4:8080",
                "10.0.2.4:7001",
            ),
        );
        peers
    }
    fn standard_failure_domains() -> FailureDomains {
        FailureDomains::parse_strict(
            "us-1=region=us-east:host=h1;\
             eu-1=region=eu-west:host=h2;\
             eu-2=region=eu-west:host=h3;\
             eu-w1=region=eu-west:host=h4;\
             eu-drain=region=eu-west:host=h5",
        )
        .expect("invariant: test failure domains parse cleanly")
    }
    fn standard_storage_bytes() -> BTreeMap<String, (u64, u64)> {
        BTreeMap::from([
            ("us-1".to_owned(), (20 * GIB, 100 * GIB)),
            ("eu-1".to_owned(), (45 * GIB, 100 * GIB)),
            ("eu-2".to_owned(), (10 * GIB, 100 * GIB)),
            ("eu-w1".to_owned(), (0, 100 * GIB)),
            ("eu-drain".to_owned(), (5 * GIB, 100 * GIB)),
        ])
    }
    fn insert_range(
        catalog: &mut ShardOwnershipCatalog,
        collection: &str,
        range_id: u64,
        owner: &str,
        replicas: &[&str],
    ) {
        let coll = CollectionId::new(collection).expect("invariant: valid test collection id");
        let entry = RangeOwnership::establish(
            coll,
            RangeId::new(range_id),
            ShardKeyMode::Hash,
            RangeBounds::full(),
            node_identity_for_id(owner),
            replicas.iter().map(|replica| node_identity_for_id(replica)),
            PlacementMetadata::with_replication_factor(replicas.len() + 1),
        );
        let _ = catalog
            .apply_update(entry)
            .expect("invariant: catalog accepts test range");
    }
    fn record_dominant_eu_windows(
        hub: &LivePlacementTelemetryHub,
        collection: &str,
        range_id: u64,
        timestamps_ms: &[u64],
    ) {
        for &ts in timestamps_ms {
            hub.record_range_write(collection, range_id, "eu-west", 540, ts);
            hub.record_range_fresh_read(collection, range_id, "eu-west", 360, ts);
            hub.record_range_write(collection, range_id, "us-east", 60, ts);
            hub.record_range_fresh_read(collection, range_id, "us-east", 40, ts);
            hub.record_range_wan_bytes(collection, range_id, MIB, 9 * MIB, ts);
        }
    }
    #[test]
    fn end_to_end_passive_rtt_and_multi_region_demand_emits_dry_run_advice() {
        let peers = peer_map();
        let domains = standard_failure_domains();
        let draining = BTreeSet::from(["eu-drain".to_owned()]);
        let storage = standard_storage_bytes();
        let members = build_region_capacity_views(&peers, &draining, &domains, Some(&storage));
        assert_eq!(members.len(), 5);
        assert!(members
            .iter()
            .find(|m| m.member_id == "eu-w1")
            .is_some_and(|m| !m.is_active_data && !m.is_eligible_target()));
        assert!(members
            .iter()
            .find(|m| m.member_id == "eu-drain")
            .is_some_and(|m| m.is_draining && !m.is_active_data && !m.is_eligible_target()));
        let mut catalog = ShardOwnershipCatalog::new();
        insert_range(&mut catalog, "orders", 1, "us-1", &["eu-1"]);
        let mut policy_store = PlacementPolicyStore::new();
        let _ = policy_store
            .set_collection_policy(
                "default",
                "orders",
                PlacementPolicyLayer {
                    owner_regions: Some(region_set(&["us-east", "eu-west"])),
                    ..PlacementPolicyLayer::default()
                },
            )
            .expect("invariant: valid orders policy");
        let ranges = build_range_placement_states(
            &catalog,
            &peers,
            &domains,
            Some(&policy_store),
            "default",
        );
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].collection, "orders");
        assert_eq!(ranges[0].range_id, "1");
        assert_eq!(ranges[0].current_owner_id, "us-1");
        assert_eq!(ranges[0].current_owner_region, "us-east");
        let hub = LivePlacementTelemetryHub::new(0);
        for &ts in &[10_000_u64, 70_000, 130_000] {
            hub.record_passive_peer_rtt("us-east", "eu-west", 90.0, ts, true);
        }
        record_dominant_eu_windows(&hub, "orders", 1, &[10_000, 70_000, 130_000]);
        let requested_config = PlacementAdvisorConfig {
            auto_apply: true,
            ..PlacementAdvisorConfig::default()
        };
        let payload = hub.build_advice_json(
            180_000,
            None,
            &ranges,
            &members,
            Some(requested_config.clone()),
        );
        let repeat =
            hub.build_advice_json(180_000, None, &ranges, &members, Some(requested_config));
        assert_eq!(payload.to_string(), repeat.to_string());
        assert_eq!(
            payload.get("ok").and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            payload.get("mode").and_then(serde_json::Value::as_str),
            Some(ADVICE_MODE_DRY_RUN)
        );
        assert_eq!(
            payload
                .get("auto_apply")
                .and_then(serde_json::Value::as_bool),
            Some(false)
        );
        assert_eq!(
            payload
                .get("auto_apply_enabled")
                .and_then(serde_json::Value::as_bool),
            Some(false)
        );
        assert_eq!(
            payload
                .get("constraints_honored")
                .and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            payload
                .get("evaluated_range_count")
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );
        assert_eq!(
            payload
                .get("eligible_member_count")
                .and_then(serde_json::Value::as_u64),
            Some(3)
        );
        assert_eq!(
            payload
                .get("rtt_matrix")
                .and_then(|value| value.get("mode"))
                .and_then(serde_json::Value::as_str),
            Some(RTT_OBSERVATION_MODE_PASSIVE)
        );
        assert_eq!(
            payload
                .get("rtt_matrix")
                .and_then(|value| value.get("tracked_pair_count"))
                .and_then(serde_json::Value::as_u64),
            Some(2)
        );
        assert_eq!(
            payload
                .get("guardrails")
                .and_then(|value| value.get("auto_apply"))
                .and_then(serde_json::Value::as_bool),
            Some(false)
        );
        let recommendations = payload
            .get("recommendations")
            .and_then(serde_json::Value::as_array)
            .expect("invariant: payload includes recommendations array");
        assert_eq!(recommendations.len(), 1);
        let rec = &recommendations[0];
        assert_eq!(
            rec.get("collection").and_then(serde_json::Value::as_str),
            Some("orders")
        );
        assert_eq!(
            rec.get("range_id").and_then(serde_json::Value::as_str),
            Some("1")
        );
        assert_eq!(
            rec.get("current_owner_region")
                .and_then(serde_json::Value::as_str),
            Some("us-east")
        );
        assert_eq!(
            rec.get("recommended_owner_region")
                .and_then(serde_json::Value::as_str),
            Some("eu-west")
        );
        assert_eq!(
            rec.get("recommended_owner_id")
                .and_then(serde_json::Value::as_str),
            Some("eu-2")
        );
        assert_eq!(
            rec.get("blocked_by_constraint")
                .and_then(serde_json::Value::as_bool),
            Some(false)
        );
        let saving_ms = rec
            .get("estimated_latency_saving_ms")
            .and_then(serde_json::Value::as_f64)
            .expect("invariant: estimated_latency_saving_ms is numeric");
        assert!((saving_ms - 71.2).abs() < 1e-6);
        let skipped = payload
            .get("skipped")
            .and_then(serde_json::Value::as_array)
            .expect("invariant: payload includes skipped array");
        assert!(skipped.is_empty());
    }
    #[test]
    fn hysteresis_and_hard_residency_constraints_block_marginal_and_disallowed_moves() {
        let peers = peer_map();
        let domains = standard_failure_domains();
        let draining = BTreeSet::new();
        let members = build_region_capacity_views(&peers, &draining, &domains, None);
        let mut catalog = ShardOwnershipCatalog::new();
        insert_range(&mut catalog, "marginal", 1, "us-1", &["eu-1"]);
        insert_range(&mut catalog, "pinned_us", 1, "us-1", &["eu-1"]);
        insert_range(&mut catalog, "us_residency", 1, "us-1", &["eu-1"]);
        let mut policy_store = PlacementPolicyStore::new();
        let _ = policy_store
            .set_collection_policy(
                "default",
                "pinned_us",
                PlacementPolicyLayer {
                    owner_regions: Some(region_set(&["us-east", "eu-west"])),
                    fixed_home: Some("us-east".to_owned()),
                    ..PlacementPolicyLayer::default()
                },
            )
            .expect("invariant: valid fixed_home policy");
        let _ = policy_store
            .set_collection_policy(
                "default",
                "us_residency",
                PlacementPolicyLayer {
                    owner_regions: Some(region_set(&["us-east"])),
                    ..PlacementPolicyLayer::default()
                },
            )
            .expect("invariant: valid us-only residency policy");
        let ranges = build_range_placement_states(
            &catalog,
            &peers,
            &domains,
            Some(&policy_store),
            "default",
        );
        assert_eq!(ranges.len(), 3);
        let hub = LivePlacementTelemetryHub::new(0);
        hub.record_passive_peer_rtt("us-east", "eu-west", 90.0, 10_000, true);
        for &ts in &[10_000_u64, 70_000, 130_000] {
            hub.record_range_write("marginal", 1, "eu-west", 520, ts);
            hub.record_range_write("marginal", 1, "us-east", 480, ts);
            hub.record_range_wan_bytes("marginal", 1, 5 * MIB, 5 * MIB, ts);
            hub.record_range_write("pinned_us", 1, "eu-west", 1_000, ts);
            hub.record_range_wan_bytes("pinned_us", 1, 0, 10 * MIB, ts);
            hub.record_range_write("us_residency", 1, "eu-west", 1_000, ts);
            hub.record_range_wan_bytes("us_residency", 1, 0, 10 * MIB, ts);
        }
        let payload = hub.build_advice_json(180_000, None, &ranges, &members, None);
        assert_eq!(
            payload.get("ok").and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            payload.get("mode").and_then(serde_json::Value::as_str),
            Some(ADVICE_MODE_DRY_RUN)
        );
        assert_eq!(
            payload
                .get("auto_apply")
                .and_then(serde_json::Value::as_bool),
            Some(false)
        );
        assert_eq!(
            payload
                .get("constraints_honored")
                .and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            payload
                .get("recommendations")
                .and_then(serde_json::Value::as_array)
                .map(Vec::len),
            Some(0)
        );
        assert_eq!(
            payload
                .get("suppressed_by_hysteresis_count")
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );
        assert_eq!(
            payload
                .get("suppressed_by_constraint_count")
                .and_then(serde_json::Value::as_u64),
            Some(2)
        );
        let skipped = payload
            .get("skipped")
            .and_then(serde_json::Value::as_array)
            .expect("invariant: payload includes skipped array");
        assert_eq!(skipped.len(), 3);
        let reasons_by_collection: BTreeMap<&str, &str> = skipped
            .iter()
            .filter_map(|item| {
                Some((
                    item.get("collection")?.as_str()?,
                    item.get("reason")?.as_str()?,
                ))
            })
            .collect();
        assert_eq!(
            reasons_by_collection.get("marginal"),
            Some(&"MigrationCostExceedsBenefit")
        );
        assert_eq!(
            reasons_by_collection.get("pinned_us"),
            Some(&"FixedHomeLocked")
        );
        assert_eq!(
            reasons_by_collection.get("us_residency"),
            Some(&"DisallowedByPolicy")
        );
    }
    #[test]
    fn collection_filter_isolates_target_collection_cleanly() {
        let peers = peer_map();
        let domains = standard_failure_domains();
        let members = build_region_capacity_views(&peers, &BTreeSet::new(), &domains, None);
        let mut catalog = ShardOwnershipCatalog::new();
        insert_range(&mut catalog, "orders", 1, "us-1", &["eu-1"]);
        insert_range(&mut catalog, "sessions", 1, "us-1", &["eu-1"]);
        let ranges = build_range_placement_states(&catalog, &peers, &domains, None, "default");
        let hub = LivePlacementTelemetryHub::new(0);
        hub.record_passive_peer_rtt("us-east", "eu-west", 90.0, 10_000, true);
        for &ts in &[10_000, 70_000, 130_000] {
            record_dominant_eu_windows(&hub, "orders", 1, &[ts]);
            record_dominant_eu_windows(&hub, "sessions", 1, &[ts]);
        }
        let unfiltered = hub.build_advice_json(180_000, None, &ranges, &members, None);
        assert_eq!(
            unfiltered
                .get("evaluated_range_count")
                .and_then(serde_json::Value::as_u64),
            Some(2)
        );
        assert_eq!(
            unfiltered
                .get("recommendations")
                .and_then(serde_json::Value::as_array)
                .map(Vec::len),
            Some(2)
        );
        assert_eq!(
            unfiltered.get("collection_filter"),
            Some(&serde_json::Value::Null)
        );
        let blank_filter = hub.build_advice_json(180_000, Some("   "), &ranges, &members, None);
        assert_eq!(unfiltered.to_string(), blank_filter.to_string());
        let orders_only = hub.build_advice_json(180_000, Some(" orders "), &ranges, &members, None);
        assert_eq!(
            orders_only
                .get("collection_filter")
                .and_then(serde_json::Value::as_str),
            Some("orders")
        );
        assert_eq!(
            orders_only
                .get("evaluated_range_count")
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );
        let orders_recs = orders_only
            .get("recommendations")
            .and_then(serde_json::Value::as_array)
            .expect("invariant: recommendations array exists");
        assert_eq!(orders_recs.len(), 1);
        assert_eq!(
            orders_recs[0]
                .get("collection")
                .and_then(serde_json::Value::as_str),
            Some("orders")
        );
        let missing = hub.build_advice_json(180_000, Some("nonexistent"), &ranges, &members, None);
        assert_eq!(
            missing.get("ok").and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            missing.get("mode").and_then(serde_json::Value::as_str),
            Some(ADVICE_MODE_DRY_RUN)
        );
        assert_eq!(
            missing
                .get("auto_apply")
                .and_then(serde_json::Value::as_bool),
            Some(false)
        );
        assert_eq!(
            missing
                .get("evaluated_range_count")
                .and_then(serde_json::Value::as_u64),
            Some(0)
        );
        assert_eq!(
            missing
                .get("recommendations")
                .and_then(serde_json::Value::as_array)
                .map(Vec::len),
            Some(0)
        );
    }
    #[test]
    fn stale_rtt_evicts_cleanly_and_invalid_rtt_inputs_are_ignored_fail_closed() {
        let hub = LivePlacementTelemetryHub::new(0);
        hub.record_passive_peer_rtt("", "eu-west", 50.0, 1_000, true);
        hub.record_passive_peer_rtt("us-east", "   ", 50.0, 1_000, false);
        hub.record_passive_peer_rtt("us-east", "eu-west", -0.5, 1_000, true);
        hub.record_passive_peer_rtt("us-east", "eu-west", f64::NAN, 1_000, true);
        hub.record_passive_peer_rtt("us-east", "eu-west", f64::INFINITY, 1_000, true);
        hub.record_passive_peer_rtt("us-east", "eu-west", f64::NEG_INFINITY, 1_000, false);
        let empty_snap = hub.rtt_snapshot_json(1_000);
        assert_eq!(
            empty_snap.get("mode").and_then(serde_json::Value::as_str),
            Some(RTT_OBSERVATION_MODE_PASSIVE)
        );
        assert_eq!(
            empty_snap
                .get("tracked_pair_count")
                .and_then(serde_json::Value::as_u64),
            Some(0)
        );
        hub.record_passive_peer_rtt("us-east", "eu-west", 90.0, 1_000, true);
        hub.record_passive_peer_rtt("us-east", "eu-west", f64::NAN, 2_000, true);
        hub.record_passive_peer_rtt("us-east", "eu-west", -10.0, 2_000, true);
        let valid_snap = hub.rtt_snapshot_json(5_000);
        assert_eq!(
            valid_snap
                .get("tracked_pair_count")
                .and_then(serde_json::Value::as_u64),
            Some(2)
        );
        let pairs = valid_snap
            .get("pairs")
            .and_then(serde_json::Value::as_array)
            .expect("invariant: rtt snapshot includes pairs");
        assert_eq!(pairs.len(), 2);
        assert_eq!(
            pairs[0]
                .get("sample_count")
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );
        let peers = peer_map();
        let domains = standard_failure_domains();
        let members = build_region_capacity_views(&peers, &BTreeSet::new(), &domains, None);
        let mut catalog = ShardOwnershipCatalog::new();
        insert_range(&mut catalog, "orders", 1, "us-1", &["eu-1"]);
        let ranges = build_range_placement_states(&catalog, &peers, &domains, None, "default");
        record_dominant_eu_windows(&hub, "orders", 1, &[190_000, 250_000, 310_000]);
        let expired_now_ms: u64 = 360_000;
        assert!(expired_now_ms.saturating_sub(1_000) > DEFAULT_RTT_SAMPLE_MAX_AGE_MS);
        let stale_payload = hub.build_advice_json(expired_now_ms, None, &ranges, &members, None);
        assert_eq!(
            stale_payload.get("ok").and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            stale_payload
                .get("mode")
                .and_then(serde_json::Value::as_str),
            Some(ADVICE_MODE_DRY_RUN)
        );
        assert_eq!(
            stale_payload
                .get("auto_apply")
                .and_then(serde_json::Value::as_bool),
            Some(false)
        );
        assert_eq!(
            stale_payload
                .get("rtt_matrix")
                .and_then(|value| value.get("tracked_pair_count"))
                .and_then(serde_json::Value::as_u64),
            Some(0)
        );
        assert_eq!(
            stale_payload
                .get("recommendations")
                .and_then(serde_json::Value::as_array)
                .map(Vec::len),
            Some(0)
        );
        let skipped = stale_payload
            .get("skipped")
            .and_then(serde_json::Value::as_array)
            .expect("invariant: stale payload includes skipped array");
        assert_eq!(skipped.len(), 1);
        assert_eq!(
            skipped[0].get("reason").and_then(serde_json::Value::as_str),
            Some("MissingRttTelemetry")
        );
        hub.record_passive_peer_rtt("us-east", "ap-south", 180.0, 400_000, false);
        assert_eq!(
            hub.rtt_snapshot_json(400_000)
                .get("tracked_pair_count")
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );
        hub.roll_and_evict(400_000 + DEFAULT_RTT_SAMPLE_MAX_AGE_MS + 1);
        assert_eq!(
            hub.rtt_snapshot_json(400_000 + DEFAULT_RTT_SAMPLE_MAX_AGE_MS + 1)
                .get("tracked_pair_count")
                .and_then(serde_json::Value::as_u64),
            Some(0)
        );
    }
    #[test]
    fn placement_builders_resolve_peer_fallback_domains_and_partition_policies() {
        let mut peers = BTreeMap::new();
        peers.insert(
            "us-1".to_owned(),
            ClusterPeerInfo::data("us-1", "10.0.1.1:5001", "10.0.1.1:8080", "10.0.1.1:7001"),
        );
        peers.insert(
            "eu-fallback".to_owned(),
            ClusterPeerInfo::data(
                "eu-fallback",
                "10.0.2.9:5001",
                "10.0.2.9:8080",
                "10.0.2.9:7001",
            )
            .with_failure_domains(BTreeMap::from([(
                FAILURE_DOMAIN_KEY_REGION.to_owned(),
                "eu-west".to_owned(),
            )])),
        );
        peers.insert(
            "unlabeled".to_owned(),
            ClusterPeerInfo::data(
                "unlabeled",
                "10.0.9.1:5001",
                "10.0.9.1:8080",
                "10.0.9.1:7001",
            ),
        );
        let domains = FailureDomains::parse_strict("us-1=region=us-east:host=h1")
            .expect("invariant: valid failure domain map");
        let members = build_region_capacity_views(&peers, &BTreeSet::new(), &domains, None);
        assert_eq!(members.len(), 2);
        assert_eq!(members[0].member_id, "eu-fallback");
        assert_eq!(members[0].region, "eu-west");
        assert_eq!(
            members[0].capacity_bytes,
            DEFAULT_ASSUMED_MEMBER_CAPACITY_BYTES
        );
        assert_eq!(members[1].member_id, "us-1");
        assert_eq!(members[1].region, "us-east");
        let mut catalog = ShardOwnershipCatalog::new();
        let events = CollectionId::new("events").expect("invariant: valid collection id");
        let partitioned_range = RangeOwnership::establish(
            events,
            RangeId::new(7),
            ShardKeyMode::Hash,
            RangeBounds::full(),
            node_identity_for_id("us-1"),
            [node_identity_for_id("eu-fallback")],
            PlacementMetadata::with_replication_factor(2).with_attribute("splittable", "false"),
        )
        .with_logical_partition_id("p_us_locked");
        let _ = catalog
            .apply_update(partitioned_range)
            .expect("invariant: catalog accepts partitioned range");
        insert_range(&mut catalog, "unlabeled_coll", 1, "unlabeled", &[]);
        let mut policy_store = PlacementPolicyStore::new();
        let _ = policy_store
            .set_partition_policy(
                "default",
                "events",
                "p_us_locked",
                PlacementPolicyLayer {
                    owner_regions: Some(region_set(&["us-east", "eu-west"])),
                    fixed_home: Some("us-east".to_owned()),
                    ..PlacementPolicyLayer::default()
                },
            )
            .expect("invariant: valid partition policy");
        let states =
            build_range_placement_states(&catalog, &peers, &domains, Some(&policy_store), "");
        assert_eq!(states.len(), 1);
        assert_eq!(states[0].collection, "events");
        assert_eq!(states[0].range_id, "7");
        assert_eq!(states[0].policy.fixed_home.as_deref(), Some("us-east"));
        assert!(!states[0].policy.splittable);
    }

    fn make_live_test_coordinator() -> Arc<LiveClusterCoordinator> {
        let rt = crate::runtime::RedDBRuntime::in_memory()
            .expect("invariant: in-memory runtime initializes");
        let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
            "us-1",
            "http://127.0.0.1:29981",
            vec![
                crate::replication::supervisor::SupervisorPeer::data(
                    "us-1",
                    "http://127.0.0.1:29981",
                ),
                crate::replication::supervisor::SupervisorPeer::data(
                    "eu-1",
                    "http://127.0.0.1:29982",
                ),
            ],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
        let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
        let domains = crate::cluster::failure_domain::FailureDomainMap::parse_cluster_env(
            "us-1=region=us-east:host=h1;eu-1=region=eu-west:host=h2",
        )
        .expect("invariant: test failure domains parse");
        let peers = vec![
            ClusterPeerInfo::data("us-1", "127.0.0.1:29981", "127.0.0.1:28981", ""),
            ClusterPeerInfo::data("eu-1", "127.0.0.1:29982", "127.0.0.1:28982", ""),
        ];
        let coord = LiveClusterCoordinator::new(
            crate::cluster::live_coordinator::ClusterConfig::new(
                "test-live-advisor-wiring",
                "us-1",
                "127.0.0.1:29981",
                "127.0.0.1:28981",
                "",
                peers,
            )
            .with_failure_domains(domains),
            Arc::clone(&sup),
        );
        assert!(coord.runtime.set(rt).is_ok());
        let orders = CollectionId::new("orders").expect("invariant: valid collection id");
        let range = RangeOwnership::establish(
            orders,
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::full(),
            node_identity_for_id("us-1"),
            [node_identity_for_id("eu-1")],
            PlacementMetadata::with_replication_factor(2),
        );
        coord
            .catalog
            .write()
            .apply_update(range)
            .expect("invariant: install test range");
        coord
    }

    #[test]
    fn live_coordinator_advisor_wires_real_policy_volume_bytes_and_move_history() {
        let coord = make_live_test_coordinator();
        let hub = coord.placement_telemetry();
        let base_ms = now_epoch_ms();
        let t0 = base_ms;
        let t1 = base_ms.saturating_add(60_000);
        let t2 = base_ms.saturating_add(120_000);
        let eval_ms = base_ms.saturating_add(180_000);
        hub.record_passive_peer_rtt("us-east", "eu-west", 90.0, t0, true);
        record_dominant_eu_windows(hub, "orders", 1, &[t0, t1, t2]);
        hub.record_member_volume_bytes("us-1", 100 * GIB, 80 * GIB);
        hub.record_member_volume_bytes("eu-1", 100 * GIB, 80 * GIB);
        hub.record_range_size_bytes("orders", 1, 16 * MIB);

        // Baseline: healthy target eu-1 at 20% disk utilization produces recommendation.
        let baseline = coord.build_live_placement_advice_json_at(Some("orders"), eval_ms);
        assert_eq!(
            baseline
                .get("recommendations")
                .and_then(serde_json::Value::as_array)
                .map(Vec::len),
            Some(1)
        );

        // Real range size: huge range (100 GiB copy vs 9 MiB/window WAN) fails payback cap!
        hub.record_range_size_bytes("orders", 1, 100 * GIB);
        let huge_range = coord.build_live_placement_advice_json_at(Some("orders"), eval_ms);
        assert_eq!(
            huge_range
                .get("recommendations")
                .and_then(serde_json::Value::as_array)
                .map(Vec::len),
            Some(0)
        );
        hub.record_range_size_bytes("orders", 1, 16 * MIB);

        // Real volume bytes: eu-1 at 90% utilization (>85% cap) is rejected fail-closed!
        hub.record_member_volume_bytes("eu-1", 100 * GIB, 10 * GIB);
        let overloaded = coord.build_live_placement_advice_json_at(Some("orders"), eval_ms);
        assert_eq!(
            overloaded
                .get("recommendations")
                .and_then(serde_json::Value::as_array)
                .map(Vec::len),
            Some(0)
        );
        let overloaded_skipped = overloaded
            .get("skipped")
            .and_then(serde_json::Value::as_array)
            .expect("invariant: skipped array present");
        assert_eq!(
            overloaded_skipped[0]
                .get("reason")
                .and_then(serde_json::Value::as_str),
            Some("TargetCapacityExceeded")
        );

        // Restore eu-1 headroom, then verify real move/abort cooldown history fires!
        hub.record_member_volume_bytes("eu-1", 100 * GIB, 80 * GIB);
        hub.record_range_move_abort("orders", 1, eval_ms.saturating_sub(1_000));
        let cooled = coord.build_live_placement_advice_json_at(Some("orders"), eval_ms);
        assert_eq!(
            cooled
                .get("recommendations")
                .and_then(serde_json::Value::as_array)
                .map(Vec::len),
            Some(0)
        );
        assert_eq!(
            cooled
                .get("suppressed_by_cooldown_count")
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );

        // Real PlacementPolicyStore: pinning orders to us-east blocks eu-west move via PUT API!
        let put_req: PutPlacementPolicyRequest = serde_json::from_value(serde_json::json!({
            "level": "collection",
            "database": "default",
            "collection": "orders",
            "policy": {
                "owner_regions": ["us-east"],
                "replica_regions": ["us-east", "eu-west"],
                "fixed_home": "us-east"
            }
        }))
        .expect("valid PUT placement policy request");
        let put_res = coord
            .put_placement_policy_json(put_req)
            .expect("PUT placement policy succeeds against live topology");
        assert_eq!(
            put_res.get("ok").and_then(serde_json::Value::as_bool),
            Some(true)
        );
        let get_res = coord
            .get_placement_policies_json(Some("default"), Some("orders"), None)
            .expect("GET placement policies succeeds");
        assert_eq!(
            get_res
                .get("effective")
                .and_then(|e| e.get("fixed_home"))
                .and_then(serde_json::Value::as_str),
            Some("us-east")
        );

        // Advance well past abort cooldown; policy fixed_home must STILL block recommendation!
        let after_cooldown = eval_ms.saturating_add(3_600_000);
        hub.record_passive_peer_rtt("us-east", "eu-west", 90.0, after_cooldown - 180_000, true);
        record_dominant_eu_windows(
            hub,
            "orders",
            1,
            &[
                after_cooldown - 180_000,
                after_cooldown - 120_000,
                after_cooldown - 60_000,
            ],
        );
        let policy_blocked =
            coord.build_live_placement_advice_json_at(Some("orders"), after_cooldown);
        assert_eq!(
            policy_blocked
                .get("recommendations")
                .and_then(serde_json::Value::as_array)
                .map(Vec::len),
            Some(0)
        );
        assert_eq!(
            policy_blocked
                .get("suppressed_by_cooldown_count")
                .and_then(serde_json::Value::as_u64),
            Some(0)
        );
        assert_eq!(
            policy_blocked
                .get("suppressed_by_constraint_count")
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );
    }

    #[test]
    fn live_coordinator_guarded_apply_dry_run_and_catalog_version_conflict() {
        let coord = make_live_test_coordinator();
        let hub = coord.placement_telemetry();
        let base_ms = now_epoch_ms();
        let t0 = base_ms;
        let t1 = base_ms.saturating_add(60_000);
        let t2 = base_ms.saturating_add(120_000);
        let eval_ms = base_ms.saturating_add(180_000);
        hub.record_passive_peer_rtt("us-east", "eu-west", 90.0, t0, true);
        record_dominant_eu_windows(hub, "orders", 1, &[t0, t1, t2]);
        hub.record_member_volume_bytes("us-1", 100 * GIB, 80 * GIB);
        hub.record_member_volume_bytes("eu-1", 100 * GIB, 80 * GIB);

        let actual_version = coord
            .catalog_snapshot()
            .topology_snapshot()
            .version()
            .value();
        let conflict_err = coord
            .apply_placement_advice_guarded_at(
                PlacementApplyRequest {
                    expected_catalog_version: Some(actual_version + 99),
                    dry_run: Some(true),
                    ..PlacementApplyRequest::default()
                },
                eval_ms,
            )
            .expect_err("mismatched expected_catalog_version must conflict");
        assert_eq!(
            conflict_err,
            PlacementApplyError::CatalogVersionConflict {
                expected: actual_version + 99,
                actual: actual_version,
            }
        );

        let dry_report = coord
            .apply_placement_advice_guarded_at(
                PlacementApplyRequest {
                    collection: Some("orders".to_owned()),
                    max_moves: Some(2),
                    max_splits: Some(1),
                    dry_run: Some(true),
                    expected_catalog_version: Some(actual_version),
                },
                eval_ms,
            )
            .expect("dry-run apply succeeds");
        assert!(dry_report.ok);
        assert!(dry_report.dry_run);
        assert_eq!(dry_report.catalog_version, actual_version);
        assert_eq!(dry_report.considered, 1);
        assert_eq!(dry_report.planned, 1);
        assert_eq!(dry_report.applied, 0);
        assert_eq!(
            hub.range_move_history("orders", 1).last_move_ms,
            None,
            "dry-run must not mutate range move history"
        );
    }

    async fn start_two_node_reconciler_cluster(
        label: &str,
    ) -> (
        String,
        String,
        String,
        Arc<LiveClusterCoordinator>,
        Arc<LiveClusterCoordinator>,
        Vec<tokio::task::JoinHandle<()>>,
    ) {
        // Keep `us_id` lexically lower than `eu_id` so `us_id` (`sups[0]`) boots as the
        // initial ShardedCluster seed leader without hitting `eu_id`'s initial leader lease.
        let us_id = format!("{label}-a-us-1");
        let eu_id = format!("{label}-b-eu-1");
        let node_ids = [us_id.clone(), eu_id.clone()];
        let listeners: Vec<std::net::TcpListener> = (0..2)
            .map(|_| {
                std::net::TcpListener::bind("127.0.0.1:0")
                    .expect("invariant: bind ephemeral loopback port")
            })
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|listener| {
                listener
                    .local_addr()
                    .expect("invariant: local addr")
                    .to_string()
            })
            .collect();
        let urls: Vec<String> = addrs.iter().map(|addr| format!("http://{addr}")).collect();
        let domain_spec = format!("{us_id}=region=us-east:host=h1;{eu_id}=region=eu-west:host=h2");
        let mut coords = Vec::with_capacity(2);
        let mut sups = Vec::with_capacity(2);
        let mut runtimes = Vec::with_capacity(2);
        let mut servers = Vec::with_capacity(2);

        for (idx, listener) in listeners.into_iter().enumerate() {
            let rt = crate::runtime::RedDBRuntime::in_memory()
                .expect("invariant: in-memory test runtime");
            let mut sup_cfg =
                crate::replication::supervisor::SupervisorConfig::from_failover_profile(
                    &node_ids[idx],
                    &urls[idx],
                    vec![
                        crate::replication::supervisor::SupervisorPeer::data(&us_id, &urls[0]),
                        crate::replication::supervisor::SupervisorPeer::data(&eu_id, &urls[1]),
                    ],
                    crate::replication::FailoverProfile::AGGRESSIVE,
                )
                .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
            sup_cfg.lease_window_ms = 30_000;
            sup_cfg.lease_safety_margin_ms = 30_000;
            sup_cfg.heartbeat_interval_ms = 3_600_000;
            sup_cfg.election_timeout_base_ms = 3_600_000;
            let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
            let domains =
                crate::cluster::failure_domain::FailureDomainMap::parse_cluster_env(&domain_spec)
                    .expect("invariant: test failure domains parse");
            let peers = vec![
                ClusterPeerInfo::data(&us_id, &urls[0], "", ""),
                ClusterPeerInfo::data(&eu_id, &urls[1], "", ""),
            ];
            let coord = LiveClusterCoordinator::new(
                crate::cluster::live_coordinator::ClusterConfig::new(
                    "test-autonomous-reconciler",
                    &node_ids[idx],
                    &urls[idx],
                    "",
                    "",
                    peers,
                )
                .with_failure_domains(domains)
                .with_failover_unreachable_ms(30_000),
                Arc::clone(&sup),
            );
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("invariant: attach test runtime");
            let server = crate::grpc::RedDBGrpcServer::with_options(
                rt.clone(),
                crate::grpc::GrpcServerOptions {
                    bind_addr: addrs[idx].clone(),
                    tls: None,
                },
                Arc::new(crate::auth::AuthStore::new(crate::auth::AuthConfig {
                    require_auth: false,
                    ..crate::auth::AuthConfig::default()
                })),
            )
            .with_supervisor(Arc::clone(&sup));
            servers.push(tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            }));
            runtimes.push(rt);
            sups.push(sup);
            coords.push(coord);
        }

        for collection in ["orders", "sessions"] {
            let event = super::super::ClusterCatalogEvent::EstablishCollection {
                collection: collection.to_owned(),
                shard_column: "id".to_owned(),
                shard_key_mode: "hash".to_owned(),
                ranges: vec![WireRangeOwnership {
                    collection: collection.to_owned(),
                    range_id: 1,
                    slot_start: 0,
                    slot_end: crate::cluster::slot::PRODUCTION_HASH_SLOT_COUNT,
                    owner_id: us_id.clone(),
                    hot_mirror_replicas: vec![eu_id.clone()],
                    replication_factor: 2,
                    ownership_epoch: 1,
                    catalog_version: 1,
                    shard_key_mode: "hash".to_owned(),
                }],
                time_bucket_ns: None,
            };
            let ddl = format!("CREATE TABLE {collection} (id INT PRIMARY KEY)");
            for (coord, rt) in coords.iter().zip(&runtimes) {
                coord.apply_catalog_event(event.clone());
                let _local = super::super::LocalExecGuard::enter();
                rt.execute_query_with_params(&ddl, &[])
                    .expect("invariant: create test table");
            }
        }

        tokio::task::yield_now().await;
        let _ = sups[0].run_election_round().await;
        assert!(sups[0].is_control_leader());
        for _ in 0..3 {
            sups[0].broadcast_heartbeat_once().await;
        }
        assert!(sups[0].has_valid_cluster_lease());
        assert!(!sups[1].is_control_leader());

        let eu_coord = coords.pop().expect("invariant: eu coordinator present");
        let us_coord = coords.pop().expect("invariant: us coordinator present");
        let eu_url = urls[1].clone();
        (us_id, eu_id, eu_url, us_coord, eu_coord, servers)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_coordinator_autonomous_reconciler_enforces_gates_bounds_and_kill_circuit_trip() {
        use crate::cluster::placement_reconciler::{CircuitBreakerState, ReconcilerSkipReason};

        let (us_id, eu_id, eu_url, us_coord, eu_coord, mut servers) =
            start_two_node_reconciler_cluster("reconciler-live").await;
        let hub = us_coord.placement_telemetry();

        let base_ms = now_epoch_ms();
        us_coord.sync_passive_rtt_from_supervisor(base_ms);
        let t0 = base_ms
            .saturating_add(DEFAULT_RTT_SAMPLE_MAX_AGE_MS)
            .saturating_add(10_000);
        let t1 = t0.saturating_add(60_000);
        let t2 = t0.saturating_add(120_000);
        let eval_ms = t0.saturating_add(180_000);

        for &ts in &[t0, t1, t2] {
            hub.record_passive_peer_rtt("us-east", "eu-west", 90.0, ts, true);
            record_dominant_eu_windows(hub, "orders", 1, &[ts]);
            record_dominant_eu_windows(hub, "sessions", 1, &[ts]);
        }
        hub.record_member_volume_bytes(&us_id, 100 * GIB, 80 * GIB);
        hub.record_member_volume_bytes(&eu_id, 100 * GIB, 80 * GIB);
        hub.record_range_size_bytes("orders", 1, 16 * MIB);
        hub.record_range_size_bytes("sessions", 1, 16 * MIB);

        // 1. Default opt-in gate: disabled by default -> skips without moving any range.
        let disabled_outcome = us_coord.run_autonomous_placement_cycle_at(eval_ms).await;
        assert!(matches!(
            disabled_outcome,
            ReconcilerCycleOutcome::Skipped {
                reason: ReconcilerSkipReason::Disabled,
                ..
            }
        ));
        let disabled_status = us_coord.autonomous_placement_status_json_at(eval_ms);
        assert_eq!(
            disabled_status
                .get("ok")
                .and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            disabled_status
                .get("enabled")
                .and_then(serde_json::Value::as_bool),
            Some(false)
        );
        assert_eq!(
            disabled_status
                .get("telemetry")
                .and_then(|t| t.get("cycles_skipped_disabled"))
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );

        // 2. Leader gate: enabled follower skips with NotLeader.
        eu_coord
            .autonomous_placement_reconciler()
            .update_config(AutonomousPlacementConfig {
                enabled: true,
                max_moves_per_cycle: 1,
                ..AutonomousPlacementConfig::default()
            });
        let follower_outcome = eu_coord.run_autonomous_placement_cycle_at(eval_ms).await;
        assert!(matches!(
            follower_outcome,
            ReconcilerCycleOutcome::Skipped {
                reason: ReconcilerSkipReason::NotLeader,
                ..
            }
        ));

        // 3. Draining gate: enabled leader skips when any peer is draining.
        us_coord
            .autonomous_placement_reconciler()
            .update_config(AutonomousPlacementConfig {
                enabled: true,
                max_moves_per_cycle: 1,
                max_splits_per_cycle: 0,
                max_consecutive_aborts: 1,
                circuit_cooldown_ms: 60_000,
                ..AutonomousPlacementConfig::default()
            });
        us_coord.draining_peers.write().insert(eu_id.clone());
        let draining_outcome = us_coord.run_autonomous_placement_cycle_at(eval_ms).await;
        assert!(matches!(
            draining_outcome,
            ReconcilerCycleOutcome::Skipped {
                reason: ReconcilerSkipReason::PeerDraining,
                ..
            }
        ));
        us_coord.draining_peers.write().remove(&eu_id);

        // 4. Bounded move execution: applies exactly 1 move (`orders`), skips `sessions`.
        let executed = us_coord.run_autonomous_placement_cycle_at(eval_ms).await;
        let report = match executed {
            ReconcilerCycleOutcome::Executed {
                report,
                circuit_tripped,
                ..
            } => {
                assert!(!circuit_tripped);
                report
            }
            other => panic!("expected executed autonomous placement cycle, got {other:?}"),
        };
        assert!(report.ok);
        assert!(!report.dry_run);
        assert_eq!(report.applied, 1);
        assert_eq!(report.skipped, 1);
        assert_eq!(report.failed, 0);

        let catalog = us_coord.catalog_snapshot();
        let orders_coll = CollectionId::new("orders").expect("invariant: valid orders id");
        let sessions_coll = CollectionId::new("sessions").expect("invariant: valid sessions id");
        let orders_owner = catalog
            .range(&orders_coll, RangeId::new(1))
            .map(|range| node_id_from_identity(range.owner()));
        let sessions_owner = catalog
            .range(&sessions_coll, RangeId::new(1))
            .map(|range| node_id_from_identity(range.owner()));
        assert_eq!(orders_owner.as_deref(), Some(eu_id.as_str()));
        assert_eq!(sessions_owner.as_deref(), Some(us_id.as_str()));

        let active_status = us_coord.autonomous_placement_status_json_at(eval_ms);
        assert_eq!(
            active_status
                .get("circuit_breaker")
                .and_then(|cb| cb.get("state"))
                .and_then(serde_json::Value::as_str),
            Some("closed")
        );
        assert_eq!(
            active_status
                .get("telemetry")
                .and_then(|t| t.get("actions_applied_total"))
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );

        // 5. Kill peer `eu-1`: failed transfer of `sessions` trips circuit breaker open.
        us_coord.sync_passive_rtt_from_supervisor(eval_ms);
        let kill_ms = eval_ms.saturating_add(1_000);
        for _ in 0..4 {
            hub.record_passive_peer_rtt("us-east", "eu-west", 90.0, kill_ms, true);
        }
        let eu_server = servers.pop().expect("invariant: eu server task");
        eu_server.abort();
        let _ = eu_server.await;
        // Evict the cached HTTP/2 channel so the next transfer must reconnect to the closed port.
        us_coord.supervisor.evict_peer_channel(&eu_url);

        let failed_cycle = us_coord.run_autonomous_placement_cycle_at(kill_ms).await;
        match failed_cycle {
            ReconcilerCycleOutcome::Executed {
                report,
                circuit_tripped,
                ..
            } => {
                assert!(!report.ok);
                assert_eq!(report.failed, 1);
                assert!(circuit_tripped);
            }
            other => panic!("expected failed autonomous cycle tripping circuit, got {other:?}"),
        }
        assert!(matches!(
            us_coord
                .autonomous_placement_reconciler()
                .circuit_breaker_state(),
            CircuitBreakerState::Open { .. }
        ));

        let open_skip = us_coord
            .run_autonomous_placement_cycle_at(kill_ms.saturating_add(5_000))
            .await;
        assert!(matches!(
            open_skip,
            ReconcilerCycleOutcome::Skipped {
                reason: ReconcilerSkipReason::CircuitOpen { .. },
                ..
            }
        ));
        let tripped_status =
            us_coord.autonomous_placement_status_json_at(kill_ms.saturating_add(5_000));
        assert_eq!(
            tripped_status
                .get("circuit_breaker")
                .and_then(|cb| cb.get("state"))
                .and_then(serde_json::Value::as_str),
            Some("open")
        );
        assert_eq!(
            tripped_status
                .get("telemetry")
                .and_then(|t| t.get("circuit_trips_total"))
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );
        assert_eq!(
            tripped_status
                .get("telemetry")
                .and_then(|t| t.get("cycles_skipped_circuit_open"))
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );

        for server in servers {
            server.abort();
            let _ = server.await;
        }
    }
}
