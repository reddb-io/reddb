use std::collections::{BTreeMap, BTreeSet};

use parking_lot::{Mutex, RwLock};

use super::failure_domains::FailureDomains;
use super::{node_id_from_identity, ClusterPeerInfo};
use crate::cluster::demand_telemetry::{
    DemandTelemetryCollector, RttMatrix, DEFAULT_RTT_SAMPLE_MAX_AGE_MS, DEFAULT_WINDOW_DURATION_MS,
    RTT_OBSERVATION_MODE_PASSIVE,
};
use crate::cluster::failure_domain::FAILURE_DOMAIN_KEY_REGION;
use crate::cluster::ownership::{RangeOwnership, ShardOwnershipCatalog};
use crate::cluster::placement_advisor::{
    AdvisorConfig, HardPlacementConstraints, PlacementAdvisor, RangePlacementState,
    RangePolicyConstraint, RegionCapacityView, RejectedCandidate, ADVICE_MODE_DRY_RUN,
};
use crate::cluster::placement_policy::{EffectivePlacementPolicy, PlacementPolicyStore};

pub const DEFAULT_ASSUMED_MEMBER_CAPACITY_BYTES: u64 = 1024 * 1024 * 1024 * 1024;

const DEFAULT_POLICY_DATABASE: &str = "default";
const ATTRIBUTE_SPLITTABLE: &str = "splittable";

const _: () = assert!(DEFAULT_ASSUMED_MEMBER_CAPACITY_BYTES > 0);
const _: () = assert!(DEFAULT_RTT_SAMPLE_MAX_AGE_MS > 0);
const _: () = assert!(DEFAULT_WINDOW_DURATION_MS > 0);

pub type PlacementAdvisorConfig = AdvisorConfig;

#[derive(Debug)]
pub struct LivePlacementTelemetryHub {
    rtt_matrix: RwLock<RttMatrix>,
    demand: Mutex<DemandTelemetryCollector>,
}

impl LivePlacementTelemetryHub {
    pub fn new(now_ms: u64) -> Self {
        Self {
            rtt_matrix: RwLock::new(RttMatrix::default()),
            demand: Mutex::new(DemandTelemetryCollector::new(
                DEFAULT_WINDOW_DURATION_MS,
                now_ms,
            )),
        }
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
        filtered_ranges.sort_by(|left, right| {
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

    states.sort_by(|left, right| {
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

    views.sort_by(|left, right| {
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
    rejected.sort_by(|left, right| {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::live_coordinator::node_identity_for_id;
    use crate::cluster::ownership::{
        CollectionId, PlacementMetadata, RangeBounds, RangeId, ShardKeyMode,
    };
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
}
