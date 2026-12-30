use std::collections::{BTreeMap, BTreeSet};

use super::failure_domain::{
    validate_collection_placement, LayoutRejection, MemberLayoutView, SpreadLevel,
};
use super::identity::NodeIdentity;
use super::membership::MembershipCatalog;
use super::ownership::{
    CollectionId, PlacementMetadata, RangeBounds, RangeId, RangeOwnership, ShardKeyMode,
    ShardOwnershipCatalog,
};
use super::placement_policy::{EffectivePlacementPolicy, PlacementPolicyStore, PolicyViolation};

pub const NEUTRAL_OPERATOR_WEIGHT: u32 = 100;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct CollectionGroupId(String);

impl CollectionGroupId {
    pub fn new(value: impl Into<String>) -> Result<Self, PlacementAuthorityError> {
        let value = value.into();
        if value.trim().is_empty() {
            return Err(PlacementAuthorityError::EmptyCollectionGroup);
        }
        Ok(Self(value))
    }
}

impl std::fmt::Display for CollectionGroupId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionGroupPlacementAuthority {
    collection_group: CollectionGroupId,
    authority: NodeIdentity,
    collections: BTreeSet<CollectionId>,
}

impl CollectionGroupPlacementAuthority {
    pub fn new(
        collection_group: CollectionGroupId,
        authority: NodeIdentity,
        collections: impl IntoIterator<Item = CollectionId>,
    ) -> Result<Self, PlacementAuthorityError> {
        let collections: BTreeSet<_> = collections.into_iter().collect();
        if collections.is_empty() {
            return Err(PlacementAuthorityError::EmptyCollectionSet {
                collection_group,
                authority,
            });
        }
        Ok(Self {
            collection_group,
            authority,
            collections,
        })
    }

    pub fn collection_group(&self) -> &CollectionGroupId {
        &self.collection_group
    }

    pub fn authority(&self) -> &NodeIdentity {
        &self.authority
    }

    pub fn covers(&self, collection: &CollectionId) -> bool {
        self.collections.contains(collection)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlacementAuthorityCatalog {
    by_collection: BTreeMap<CollectionId, CollectionGroupPlacementAuthority>,
}

impl PlacementAuthorityCatalog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &mut self,
        authority: CollectionGroupPlacementAuthority,
    ) -> Result<(), PlacementAuthorityError> {
        for collection in &authority.collections {
            if let Some(existing) = self.by_collection.get(collection) {
                return Err(PlacementAuthorityError::OverlappingCollection {
                    collection: collection.clone(),
                    existing_group: existing.collection_group.clone(),
                    new_group: authority.collection_group.clone(),
                });
            }
        }
        for collection in &authority.collections {
            self.by_collection
                .insert(collection.clone(), authority.clone());
        }
        Ok(())
    }

    pub fn authority_for(
        &self,
        collection: &CollectionId,
    ) -> Option<&CollectionGroupPlacementAuthority> {
        self.by_collection.get(collection)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlacementAuthorityError {
    EmptyCollectionGroup,
    EmptyCollectionSet {
        collection_group: CollectionGroupId,
        authority: NodeIdentity,
    },
    OverlappingCollection {
        collection: CollectionId,
        existing_group: CollectionGroupId,
        new_group: CollectionGroupId,
    },
    MissingCollectionAuthority {
        collection: CollectionId,
    },
}

impl std::fmt::Display for PlacementAuthorityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyCollectionGroup => write!(f, "collection group id must not be empty"),
            Self::EmptyCollectionSet {
                collection_group,
                authority,
            } => write!(
                f,
                "placement authority {authority} for collection group {collection_group} has no collections"
            ),
            Self::OverlappingCollection {
                collection,
                existing_group,
                new_group,
            } => write!(
                f,
                "collection {collection} is already assigned to collection group {existing_group}, cannot also assign it to {new_group}"
            ),
            Self::MissingCollectionAuthority { collection } => {
                write!(f, "no placement authority for collection {collection}")
            }
        }
    }
}

impl std::error::Error for PlacementAuthorityError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemberCapacity {
    pub usable_disk_bytes: u64,
    pub operator_weight: u32,
}

impl MemberCapacity {
    pub fn new(usable_disk_bytes: u64, operator_weight: u32) -> Self {
        Self {
            usable_disk_bytes,
            operator_weight,
        }
    }

    pub fn with_disk(usable_disk_bytes: u64) -> Self {
        Self::new(usable_disk_bytes, NEUTRAL_OPERATOR_WEIGHT)
    }

    pub fn weighted_capacity(&self) -> u128 {
        self.usable_disk_bytes as u128 * self.operator_weight as u128
            / NEUTRAL_OPERATOR_WEIGHT as u128
    }

    pub fn is_placeable(&self) -> bool {
        self.weighted_capacity() > 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RangeLoad {
    pub bytes_used: u64,
    pub read_ops: u64,
    pub write_ops: u64,
}

impl RangeLoad {
    pub fn idle(bytes_used: u64) -> Self {
        Self {
            bytes_used,
            ..Default::default()
        }
    }

    pub fn traffic(&self) -> u64 {
        self.read_ops.saturating_add(self.write_ops)
    }
}

pub trait PlacementSignals {
    fn member_capacity(&self, member: &NodeIdentity) -> MemberCapacity;

    fn member_attribute(&self, _member: &NodeIdentity, _key: &str) -> Option<&str> {
        None
    }

    fn range_load(&self, collection: &CollectionId, range_id: RangeId) -> RangeLoad;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MoveReason {
    CapacityBalance,
    HotspotRelief,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedMove {
    pub collection: CollectionId,
    pub range_id: RangeId,
    pub from: NodeIdentity,
    pub to: NodeIdentity,
    pub bytes: u64,
    pub reason: MoveReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedReplicaReplacement {
    pub collection: CollectionId,
    pub range_id: RangeId,
    pub replace: NodeIdentity,
    pub with: NodeIdentity,
    pub domain_key: String,
    pub domain_value: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotspotRange {
    pub collection: CollectionId,
    pub range_id: RangeId,
    pub owner: NodeIdentity,
    pub traffic: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RebalancePlan {
    pub moves: Vec<PlannedMove>,
    pub replica_replacements: Vec<PlannedReplicaReplacement>,
    pub hotspots: Vec<HotspotRange>,
    pub warnings: Vec<PlacementWarning>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlacementWarning {
    UnsatisfiedFailureDomainSpread {
        collection: CollectionId,
        range_id: RangeId,
        domain_key: String,
        domain_value: String,
    },
}

impl std::fmt::Display for PlacementWarning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnsatisfiedFailureDomainSpread {
                collection,
                range_id,
                domain_key,
                domain_value,
            } => write!(
                f,
                "WARNING: range {collection}/{range_id} cannot satisfy failure-domain spread for {domain_key}={domain_value}"
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorityScopedPlannedMove {
    pub movement: PlannedMove,
    pub placement_authority: CollectionGroupPlacementAuthority,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuthorityScopedRebalancePlan {
    pub moves: Vec<AuthorityScopedPlannedMove>,
    pub replica_replacements: Vec<PlannedReplicaReplacement>,
    pub hotspots: Vec<HotspotRange>,
    pub warnings: Vec<PlacementWarning>,
}

impl RebalancePlan {
    pub fn is_empty(&self) -> bool {
        self.moves.is_empty()
            && self.replica_replacements.is_empty()
            && self.hotspots.is_empty()
            && self.warnings.is_empty()
    }

    pub fn no_moves(&self) -> bool {
        self.moves.is_empty() && self.replica_replacements.is_empty()
    }

    pub fn capacity_moves(&self) -> impl Iterator<Item = &PlannedMove> {
        self.moves
            .iter()
            .filter(|m| m.reason == MoveReason::CapacityBalance)
    }

    pub fn hotspot_moves(&self) -> impl Iterator<Item = &PlannedMove> {
        self.moves
            .iter()
            .filter(|m| m.reason == MoveReason::HotspotRelief)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PlacementPolicy {
    pub balance_tolerance: f64,
    pub hotspot_load_factor: f64,
}

impl Default for PlacementPolicy {
    fn default() -> Self {
        Self {
            balance_tolerance: 0.10,
            hotspot_load_factor: 2.0,
        }
    }
}

fn fair_share(total_bytes: u64, member_capacity: u128, total_capacity: u128) -> u64 {
    if total_capacity == 0 {
        return 0;
    }
    let share = total_bytes as u128 * member_capacity / total_capacity;
    share.min(u64::MAX as u128) as u64
}

#[derive(Debug, Clone, Default)]
pub struct WeightedPlacementPlanner {
    policy: PlacementPolicy,
}

impl WeightedPlacementPlanner {
    pub fn new(policy: PlacementPolicy) -> Self {
        Self { policy }
    }

    pub fn policy(&self) -> &PlacementPolicy {
        &self.policy
    }

    pub fn plan_rebalance(
        &self,
        membership: &MembershipCatalog,
        ownership: &ShardOwnershipCatalog,
        signals: &impl PlacementSignals,
    ) -> RebalancePlan {
        let mut state = ClusterState::observe(membership, ownership, signals, &self.policy);
        let (replica_replacements, warnings) =
            state.plan_failure_domain_spread(membership, ownership, signals);
        let mut moves = state.plan_capacity_moves(&self.policy);
        let (hotspots, hotspot_moves) = state.plan_hotspot_moves(&self.policy);
        moves.extend(hotspot_moves);
        RebalancePlan {
            moves,
            replica_replacements,
            hotspots,
            warnings,
        }
    }

    pub fn plan_rebalance_scoped(
        &self,
        membership: &MembershipCatalog,
        ownership: &ShardOwnershipCatalog,
        signals: &impl PlacementSignals,
        authorities: &PlacementAuthorityCatalog,
    ) -> Result<AuthorityScopedRebalancePlan, PlacementAuthorityError> {
        let plan = self.plan_rebalance(membership, ownership, signals);
        let mut moves = Vec::with_capacity(plan.moves.len());
        for movement in plan.moves {
            let placement_authority = authorities
                .authority_for(&movement.collection)
                .ok_or_else(|| PlacementAuthorityError::MissingCollectionAuthority {
                    collection: movement.collection.clone(),
                })?
                .clone();
            moves.push(AuthorityScopedPlannedMove {
                movement,
                placement_authority,
            });
        }
        Ok(AuthorityScopedRebalancePlan {
            moves,
            replica_replacements: plan.replica_replacements,
            hotspots: plan.hotspots,
            warnings: plan.warnings,
        })
    }
}

struct ClusterState {
    eligible: Vec<NodeIdentity>,
    weighted_capacity: BTreeMap<NodeIdentity, u128>,
    total_capacity: u128,
    total_bytes: u64,
    ranges: BTreeMap<(CollectionId, RangeId), RangeFacts>,
    owner_of: BTreeMap<(CollectionId, RangeId), NodeIdentity>,
    origin_owner: BTreeMap<(CollectionId, RangeId), NodeIdentity>,
    used: BTreeMap<NodeIdentity, u64>,
    load: BTreeMap<NodeIdentity, u64>,
    moved: std::collections::BTreeSet<(CollectionId, RangeId)>,
}

#[derive(Clone, Copy)]
struct RangeFacts {
    bytes: u64,
    traffic: u64,
}

impl ClusterState {
    fn observe(
        membership: &MembershipCatalog,
        ownership: &ShardOwnershipCatalog,
        signals: &impl PlacementSignals,
        _policy: &PlacementPolicy,
    ) -> Self {
        let mut weighted_capacity = BTreeMap::new();
        let mut eligible = Vec::new();
        let mut total_capacity: u128 = 0;
        for member in membership.placement_eligible_members() {
            let id = member.identity().clone();
            let cap = signals.member_capacity(&id).weighted_capacity();
            if cap == 0 {
                continue;
            }
            total_capacity += cap;
            weighted_capacity.insert(id.clone(), cap);
            eligible.push(id);
        }

        let eligible_set: std::collections::BTreeSet<&NodeIdentity> = eligible.iter().collect();

        let mut ranges = BTreeMap::new();
        let mut owner_of = BTreeMap::new();
        let mut origin_owner = BTreeMap::new();
        let mut used: BTreeMap<NodeIdentity, u64> =
            eligible.iter().map(|id| (id.clone(), 0)).collect();
        let mut load: BTreeMap<NodeIdentity, u64> =
            eligible.iter().map(|id| (id.clone(), 0)).collect();
        let mut total_bytes: u64 = 0;

        for entry in ownership.entries() {
            let owner = entry.owner().clone();
            if !eligible_set.contains(&owner) {
                continue;
            }
            let key = (entry.collection().clone(), entry.range_id());
            let load_facts = signals.range_load(entry.collection(), entry.range_id());
            ranges.insert(
                key.clone(),
                RangeFacts {
                    bytes: load_facts.bytes_used,
                    traffic: load_facts.traffic(),
                },
            );
            *used.get_mut(&owner).unwrap() += load_facts.bytes_used;
            *load.get_mut(&owner).unwrap() += load_facts.traffic();
            total_bytes = total_bytes.saturating_add(load_facts.bytes_used);
            owner_of.insert(key.clone(), owner.clone());
            origin_owner.insert(key, owner);
        }

        Self {
            eligible,
            weighted_capacity,
            total_capacity,
            total_bytes,
            ranges,
            owner_of,
            origin_owner,
            used,
            load,
            moved: std::collections::BTreeSet::new(),
        }
    }

    fn plan_failure_domain_spread(
        &self,
        membership: &MembershipCatalog,
        ownership: &ShardOwnershipCatalog,
        signals: &impl PlacementSignals,
    ) -> (Vec<PlannedReplicaReplacement>, Vec<PlacementWarning>) {
        let mut replacements = Vec::new();
        let mut warnings = Vec::new();

        for range in ownership.entries() {
            let Some(domain_key) = failure_domain_key(range.placement()) else {
                continue;
            };
            let mut used_domains: BTreeMap<String, NodeIdentity> = BTreeMap::new();
            let owner_domain = signals.member_attribute(range.owner(), domain_key);
            if let Some(domain) = owner_domain {
                used_domains.insert(domain.to_string(), range.owner().clone());
            }
            let mut selected_replacements = BTreeSet::new();

            for replica in range.replicas() {
                let Some(domain) = signals.member_attribute(replica, domain_key) else {
                    continue;
                };
                if used_domains.contains_key(domain) {
                    let mut retained_domains =
                        copy_domains_except(range, replica, domain_key, signals);
                    retained_domains.extend(used_domains.keys().cloned());
                    if let Some(candidate) = select_spread_replacement(
                        range,
                        &retained_domains,
                        &selected_replacements,
                        domain_key,
                        membership,
                        signals,
                    ) {
                        if let Some(candidate_domain) =
                            signals.member_attribute(&candidate, domain_key)
                        {
                            used_domains.insert(candidate_domain.to_string(), candidate.clone());
                        }
                        selected_replacements.insert(candidate.clone());
                        replacements.push(PlannedReplicaReplacement {
                            collection: range.collection().clone(),
                            range_id: range.range_id(),
                            replace: replica.clone(),
                            with: candidate,
                            domain_key: domain_key.to_string(),
                            domain_value: domain.to_string(),
                        });
                    } else {
                        warnings.push(PlacementWarning::UnsatisfiedFailureDomainSpread {
                            collection: range.collection().clone(),
                            range_id: range.range_id(),
                            domain_key: domain_key.to_string(),
                            domain_value: domain.to_string(),
                        });
                    }
                    continue;
                }
                used_domains.insert(domain.to_string(), replica.clone());
            }
        }

        (replacements, warnings)
    }

    fn fair(&self, member: &NodeIdentity) -> u64 {
        let cap = self.weighted_capacity.get(member).copied().unwrap_or(0);
        fair_share(self.total_bytes, cap, self.total_capacity)
    }

    fn ranges_owned_by(&self, member: &NodeIdentity) -> Vec<(CollectionId, RangeId)> {
        self.owner_of
            .iter()
            .filter(|(key, owner)| *owner == member && !self.moved.contains(*key))
            .map(|(key, _)| key.clone())
            .collect()
    }

    fn apply_move(&mut self, key: &(CollectionId, RangeId), to: &NodeIdentity) {
        let facts = self.ranges[key];
        let from = self.owner_of[key].clone();
        *self.used.get_mut(&from).unwrap() -= facts.bytes;
        *self.load.get_mut(&from).unwrap() -= facts.traffic;
        *self.used.get_mut(to).unwrap() += facts.bytes;
        *self.load.get_mut(to).unwrap() += facts.traffic;
        self.owner_of.insert(key.clone(), to.clone());
        self.moved.insert(key.clone());
    }

    fn plan_capacity_moves(&mut self, policy: &PlacementPolicy) -> Vec<PlannedMove> {
        let mut planned = Vec::new();
        if self.total_capacity == 0 || self.eligible.len() < 2 {
            return planned;
        }
        while let Some(source) = self.most_over(policy) {
            let Some(target) = self.most_under(&source) else {
                break;
            };

            let dev_src = self.deviation(&source);
            let dev_tgt = self.deviation(&target);
            let worst_before = dev_src.abs().max(dev_tgt.abs());
            let mut best: Option<((CollectionId, RangeId), f64)> = None;
            for key in self.ranges_owned_by(&source) {
                let s = self.ranges[&key].bytes as f64;
                let after = (dev_src - s).abs().max((dev_tgt + s).abs());
                let better = match &best {
                    None => true,
                    Some((_, best_after)) => after < *best_after,
                };
                if better {
                    best = Some((key, after));
                }
            }

            let Some((key, worst_after)) = best else {
                break;
            };
            if worst_after >= worst_before {
                break;
            }

            let bytes = self.ranges[&key].bytes;
            let from = self.origin_owner[&key].clone();
            self.apply_move(&key, &target);
            planned.push(PlannedMove {
                collection: key.0,
                range_id: key.1,
                from,
                to: target,
                bytes,
                reason: MoveReason::CapacityBalance,
            });
        }

        planned
    }

    fn deviation(&self, member: &NodeIdentity) -> f64 {
        self.used.get(member).copied().unwrap_or(0) as f64 - self.fair(member) as f64
    }

    fn most_over(&self, policy: &PlacementPolicy) -> Option<NodeIdentity> {
        self.eligible
            .iter()
            .filter(|id| {
                let used = self.used.get(*id).copied().unwrap_or(0) as f64;
                let fair = self.fair(id) as f64;
                used > fair * (1.0 + policy.balance_tolerance) && used > fair
            })
            .max_by(|a, b| {
                self.deviation(a)
                    .partial_cmp(&self.deviation(b))
                    .unwrap()
                    .then_with(|| b.cmp(a))
            })
            .cloned()
    }

    fn most_under(&self, source: &NodeIdentity) -> Option<NodeIdentity> {
        self.eligible
            .iter()
            .filter(|id| *id != source && self.deviation(id) < 0.0)
            .min_by(|a, b| {
                self.deviation(a)
                    .partial_cmp(&self.deviation(b))
                    .unwrap()
                    .then_with(|| a.cmp(b))
            })
            .cloned()
    }

    fn plan_hotspot_moves(
        &mut self,
        policy: &PlacementPolicy,
    ) -> (Vec<HotspotRange>, Vec<PlannedMove>) {
        let mut hotspots = Vec::new();
        let mut moves = Vec::new();

        let range_count = self.ranges.len();
        if range_count == 0 {
            return (hotspots, moves);
        }
        let total_traffic: u64 = self.ranges.values().map(|f| f.traffic).sum();
        let mean = total_traffic as f64 / range_count as f64;
        let threshold = mean * policy.hotspot_load_factor;
        if mean <= 0.0 {
            return (hotspots, moves);
        }
        let mut hot: Vec<((CollectionId, RangeId), u64)> = self
            .ranges
            .iter()
            .filter(|(_, f)| f.traffic as f64 > threshold)
            .map(|(key, f)| (key.clone(), f.traffic))
            .collect();
        hot.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        for (key, traffic) in hot {
            let owner = self.owner_of[&key].clone();
            hotspots.push(HotspotRange {
                collection: key.0.clone(),
                range_id: key.1,
                owner: self.origin_owner[&key].clone(),
                traffic,
            });
            if self.moved.contains(&key) || self.ranges_owned_by(&owner).len() < 2 {
                continue;
            }

            let facts = self.ranges[&key];
            let owner_load = self.load.get(&owner).copied().unwrap_or(0);
            let target = self
                .eligible
                .iter()
                .filter(|id| **id != owner)
                .filter(|id| {
                    let used = self.used.get(*id).copied().unwrap_or(0);
                    let fair = self.fair(id) as f64;
                    (used + facts.bytes) as f64 <= fair * (1.0 + policy.balance_tolerance)
                })
                .filter(|id| {
                    let tgt_load = self.load.get(*id).copied().unwrap_or(0);
                    tgt_load + facts.traffic < owner_load
                })
                .min_by(|a, b| {
                    let la = self.load.get(*a).copied().unwrap_or(0);
                    let lb = self.load.get(*b).copied().unwrap_or(0);
                    la.cmp(&lb).then_with(|| a.cmp(b))
                })
                .cloned();

            if let Some(target) = target {
                let from = self.origin_owner[&key].clone();
                self.apply_move(&key, &target);
                moves.push(PlannedMove {
                    collection: key.0,
                    range_id: key.1,
                    from,
                    to: target,
                    bytes: facts.bytes,
                    reason: MoveReason::HotspotRelief,
                });
            }
        }

        (hotspots, moves)
    }
}

fn failure_domain_key(placement: &PlacementMetadata) -> Option<&str> {
    placement
        .attribute("failure_domain")
        .or_else(|| placement.attribute("failure-domain"))
}

fn copy_domains_except(
    range: &super::ownership::RangeOwnership,
    excluded: &NodeIdentity,
    domain_key: &str,
    signals: &impl PlacementSignals,
) -> BTreeSet<String> {
    let mut domains = BTreeSet::new();
    if range.owner() != excluded {
        if let Some(domain) = signals.member_attribute(range.owner(), domain_key) {
            domains.insert(domain.to_string());
        }
    }
    for replica in range.replicas() {
        if replica == excluded {
            continue;
        }
        if let Some(domain) = signals.member_attribute(replica, domain_key) {
            domains.insert(domain.to_string());
        }
    }
    domains
}

fn select_spread_replacement(
    range: &super::ownership::RangeOwnership,
    retained_domains: &BTreeSet<String>,
    selected_replacements: &BTreeSet<NodeIdentity>,
    domain_key: &str,
    membership: &MembershipCatalog,
    signals: &impl PlacementSignals,
) -> Option<NodeIdentity> {
    membership
        .placement_eligible_members()
        .map(super::membership::ClusterMember::identity)
        .filter(|id| {
            range.owner() != *id
                && !range.replicas().contains(id)
                && !selected_replacements.contains(id)
        })
        .find(|id| {
            signals
                .member_attribute(id, domain_key)
                .is_some_and(|domain| !retained_domains.contains(domain))
        })
        .cloned()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedRangeSpec {
    pub range_id: RangeId,
    pub shard_key_mode: ShardKeyMode,
    pub bounds: RangeBounds,
    pub range_bounds: Option<RangeBounds>,
    pub logical_partition_id: Option<String>,
}

impl PlannedRangeSpec {
    pub fn new(range_id: RangeId, shard_key_mode: ShardKeyMode, bounds: RangeBounds) -> Self {
        Self {
            range_id,
            shard_key_mode,
            bounds,
            range_bounds: None,
            logical_partition_id: None,
        }
    }

    pub fn with_range_bounds(mut self, bounds: RangeBounds) -> Self {
        self.range_bounds = Some(bounds);
        self
    }

    pub fn with_logical_partition_id(mut self, partition_id: impl Into<String>) -> Self {
        let id = partition_id.into();
        self.logical_partition_id = (!id.trim().is_empty()).then_some(id);
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionPlacementPlan {
    pub database: String,
    pub collection: CollectionId,
    pub colocated_with: Option<CollectionId>,
    pub ranges: Vec<RangeOwnership>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CollectionPlacementError {
    EmptyRangeSpecs {
        collection: CollectionId,
    },
    DuplicateRangeId {
        collection: CollectionId,
        range_id: RangeId,
    },
    OverlappingRangeSpecs {
        collection: CollectionId,
        left: RangeId,
        right: RangeId,
    },
    InvalidNodeIdentity {
        node_id: String,
    },
    PolicyViolation(PolicyViolation),
    LayoutRejection(LayoutRejection),
    ColocationParentMissing {
        collection: CollectionId,
        parent_collection: CollectionId,
    },
    ColocationRangeCountMismatch {
        collection: CollectionId,
        parent_collection: CollectionId,
        expected: usize,
        actual: usize,
    },
    ColocationBoundaryMismatch {
        collection: CollectionId,
        parent_collection: CollectionId,
        range_index: usize,
        reason: String,
    },
    ColocationPlacementUnsatisfied {
        collection: CollectionId,
        parent_collection: CollectionId,
        range_id: RangeId,
        reason: String,
    },
    InsufficientPlacementCapacity {
        collection: CollectionId,
        range_id: RangeId,
        reason: String,
    },
}

impl std::fmt::Display for CollectionPlacementError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyRangeSpecs { collection } => {
                write!(f, "collection {collection} requires >= 1 range spec")
            }
            Self::DuplicateRangeId {
                collection,
                range_id,
            } => write!(
                f,
                "duplicate range_id {range_id} in collection {collection}"
            ),
            Self::OverlappingRangeSpecs {
                collection,
                left,
                right,
            } => write!(
                f,
                "range specs {left} and {right} overlap in collection {collection}"
            ),
            Self::InvalidNodeIdentity { node_id } => {
                write!(f, "invalid cluster node identity {node_id:?}")
            }
            Self::PolicyViolation(err) => write!(f, "policy violation: {err}"),
            Self::LayoutRejection(err) => write!(f, "layout rejection: {err}"),
            Self::ColocationParentMissing {
                collection,
                parent_collection,
            } => write!(
                f,
                "cannot colocate {collection} with {parent_collection}: parent has no placed ranges"
            ),
            Self::ColocationRangeCountMismatch {
                collection,
                parent_collection,
                expected,
                actual,
            } => write!(
                f,
                "cannot colocate {collection} with {parent_collection}: \
                 parent has {expected} ranges, child declared {actual}"
            ),
            Self::ColocationBoundaryMismatch {
                collection,
                parent_collection,
                range_index,
                reason,
            } => write!(
                f,
                "cannot colocate {collection} with {parent_collection} \
                 at range {range_index}: {reason}"
            ),
            Self::ColocationPlacementUnsatisfied {
                collection,
                parent_collection,
                range_id,
                reason,
            } => write!(
                f,
                "colocated range {collection}/{range_id} (parent {parent_collection}) \
                 violates placement policy: {reason}"
            ),
            Self::InsufficientPlacementCapacity {
                collection,
                range_id,
                reason,
            } => write!(
                f,
                "cannot place {collection}/{range_id} without degrading policy: {reason}"
            ),
        }
    }
}

impl std::error::Error for CollectionPlacementError {}

pub fn plan_collection_placement_with_policy(
    database: &str,
    collection: &CollectionId,
    range_specs: &[PlannedRangeSpec],
    policy_store: &PlacementPolicyStore,
    ownership: &ShardOwnershipCatalog,
    members: &[MemberLayoutView],
) -> Result<CollectionPlacementPlan, CollectionPlacementError> {
    let sorted_specs = validate_and_sort_range_specs(collection, range_specs)?;
    if let Some(parent_name) = policy_store
        .resolve_colocation_root(database, collection.as_str())
        .map_err(CollectionPlacementError::PolicyViolation)?
    {
        return plan_colocated_collection(
            database,
            collection,
            &parent_name,
            &sorted_specs,
            policy_store,
            ownership,
            members,
        );
    }

    let mut placed_ranges = Vec::with_capacity(sorted_specs.len());
    for (range_index, spec) in sorted_specs.iter().enumerate() {
        let policy = policy_store
            .resolve_effective_policy(
                database,
                collection.as_str(),
                spec.logical_partition_id.as_deref(),
            )
            .map_err(CollectionPlacementError::PolicyViolation)?;
        let spread_level = policy.spread_level();
        let spread_key = spread_level.as_ref().map(SpreadLevel::as_key);
        validate_collection_placement(
            members,
            policy.replication_factor(),
            spread_key,
            policy.replica_regions.as_ref(),
        )
        .map_err(CollectionPlacementError::LayoutRejection)?;

        let (owner_view, mirror_views) = select_policy_compliant_copies(
            collection,
            spec.range_id,
            &policy,
            spread_level.as_ref(),
            members,
            range_index,
        )?;
        let owner = parse_node_identity(&owner_view.node_id)?;
        let mut replicas = Vec::with_capacity(mirror_views.len());
        for mirror in mirror_views {
            replicas.push(parse_node_identity(&mirror.node_id)?);
        }
        let entry = build_placed_range_ownership(
            collection,
            spec,
            owner,
            replicas,
            policy.replication_factor(),
            spread_level.as_ref(),
        );
        placed_ranges.push(entry);
    }

    Ok(CollectionPlacementPlan {
        database: database.to_owned(),
        collection: collection.clone(),
        colocated_with: None,
        ranges: placed_ranges,
    })
}

fn validate_and_sort_range_specs(
    collection: &CollectionId,
    range_specs: &[PlannedRangeSpec],
) -> Result<Vec<PlannedRangeSpec>, CollectionPlacementError> {
    if range_specs.is_empty() {
        return Err(CollectionPlacementError::EmptyRangeSpecs {
            collection: collection.clone(),
        });
    }
    let mut seen_ids = BTreeSet::new();
    for spec in range_specs {
        if !seen_ids.insert(spec.range_id) {
            return Err(CollectionPlacementError::DuplicateRangeId {
                collection: collection.clone(),
                range_id: spec.range_id,
            });
        }
    }
    let mut sorted = range_specs.to_vec();
    sorted.sort_by(|left, right| {
        let left_key = left.range_bounds.as_ref().unwrap_or(&left.bounds);
        let right_key = right.range_bounds.as_ref().unwrap_or(&right.bounds);
        left_key
            .cmp(right_key)
            .then_with(|| left.bounds.cmp(&right.bounds))
            .then_with(|| left.range_id.cmp(&right.range_id))
    });
    for pair in sorted.windows(2) {
        if pair[0].bounds.overlaps(&pair[1].bounds) {
            return Err(CollectionPlacementError::OverlappingRangeSpecs {
                collection: collection.clone(),
                left: pair[0].range_id,
                right: pair[1].range_id,
            });
        }
        if let (Some(lb), Some(rb)) = (&pair[0].range_bounds, &pair[1].range_bounds) {
            if lb.overlaps(rb) {
                return Err(CollectionPlacementError::OverlappingRangeSpecs {
                    collection: collection.clone(),
                    left: pair[0].range_id,
                    right: pair[1].range_id,
                });
            }
        }
    }
    Ok(sorted)
}

fn plan_colocated_collection(
    database: &str,
    collection: &CollectionId,
    parent_name: &str,
    sorted_specs: &[PlannedRangeSpec],
    policy_store: &PlacementPolicyStore,
    ownership: &ShardOwnershipCatalog,
    members: &[MemberLayoutView],
) -> Result<CollectionPlacementPlan, CollectionPlacementError> {
    let parent_collection = CollectionId::new(parent_name).map_err(|_| {
        CollectionPlacementError::PolicyViolation(PolicyViolation::ImpossibleAgainstTopology {
            reason: format!("invalid colocation parent name {parent_name:?}"),
        })
    })?;
    let mut parent_ranges: Vec<&RangeOwnership> =
        ownership.ranges_for(&parent_collection).collect();
    if parent_ranges.is_empty() {
        return Err(CollectionPlacementError::ColocationParentMissing {
            collection: collection.clone(),
            parent_collection,
        });
    }
    parent_ranges.sort_by(|left, right| {
        let left_key = left.range_bounds().unwrap_or_else(|| left.bounds());
        let right_key = right.range_bounds().unwrap_or_else(|| right.bounds());
        left_key
            .cmp(right_key)
            .then_with(|| left.bounds().cmp(right.bounds()))
            .then_with(|| left.range_id().cmp(&right.range_id()))
    });
    if parent_ranges.len() != sorted_specs.len() {
        return Err(CollectionPlacementError::ColocationRangeCountMismatch {
            collection: collection.clone(),
            parent_collection,
            expected: parent_ranges.len(),
            actual: sorted_specs.len(),
        });
    }

    let mut placed_ranges = Vec::with_capacity(sorted_specs.len());
    for (range_index, (parent, child_spec)) in
        parent_ranges.iter().zip(sorted_specs.iter()).enumerate()
    {
        verify_colocated_boundary_match(
            collection,
            &parent_collection,
            range_index,
            parent,
            child_spec,
        )?;
        let policy = policy_store
            .resolve_effective_policy(
                database,
                collection.as_str(),
                child_spec.logical_partition_id.as_deref(),
            )
            .map_err(CollectionPlacementError::PolicyViolation)?;
        verify_parent_copies_satisfy_policy(
            collection,
            &parent_collection,
            child_spec.range_id,
            parent,
            &policy,
            members,
        )?;
        let spread_level = policy.spread_level();
        let entry = build_placed_range_ownership(
            collection,
            child_spec,
            parent.owner().clone(),
            parent.replicas().to_vec(),
            policy.replication_factor().max(1 + parent.replicas().len()),
            spread_level.as_ref(),
        );
        assert_eq!(
            entry.owner(),
            parent.owner(),
            "invariant: colocated child owner must match parent owner"
        );
        assert_eq!(
            entry.replicas(),
            parent.replicas(),
            "invariant: colocated child replicas must match parent replicas"
        );
        placed_ranges.push(entry);
    }

    Ok(CollectionPlacementPlan {
        database: database.to_owned(),
        collection: collection.clone(),
        colocated_with: Some(parent_collection),
        ranges: placed_ranges,
    })
}

fn verify_colocated_boundary_match(
    collection: &CollectionId,
    parent_collection: &CollectionId,
    range_index: usize,
    parent: &RangeOwnership,
    child: &PlannedRangeSpec,
) -> Result<(), CollectionPlacementError> {
    let mismatch = |reason: String| CollectionPlacementError::ColocationBoundaryMismatch {
        collection: collection.clone(),
        parent_collection: parent_collection.clone(),
        range_index,
        reason,
    };
    if parent.shard_key_mode() != child.shard_key_mode {
        return Err(mismatch(format!(
            "shard_key_mode {:?} != {:?}",
            parent.shard_key_mode(),
            child.shard_key_mode
        )));
    }
    if parent.bounds() != &child.bounds {
        return Err(mismatch(format!(
            "bounds {} != {}",
            parent.bounds(),
            child.bounds
        )));
    }
    if parent.range_bounds() != child.range_bounds.as_ref() {
        return Err(mismatch(format!(
            "explicit range_bounds {:?} != {:?}",
            parent.range_bounds(),
            child.range_bounds
        )));
    }
    if parent.logical_partition_id() != child.logical_partition_id.as_deref() {
        return Err(mismatch(format!(
            "logical_partition_id {:?} != {:?}",
            parent.logical_partition_id(),
            child.logical_partition_id
        )));
    }
    Ok(())
}

fn verify_parent_copies_satisfy_policy(
    collection: &CollectionId,
    parent_collection: &CollectionId,
    range_id: RangeId,
    parent: &RangeOwnership,
    policy: &EffectivePlacementPolicy,
    members: &[MemberLayoutView],
) -> Result<(), CollectionPlacementError> {
    let fail = |reason: String| CollectionPlacementError::ColocationPlacementUnsatisfied {
        collection: collection.clone(),
        parent_collection: parent_collection.clone(),
        range_id,
        reason,
    };
    let total_copies = 1 + parent.replicas().len();
    if total_copies < policy.replication_factor() {
        return Err(fail(format!(
            "parent copy count ({total_copies}) is below required RF ({})",
            policy.replication_factor()
        )));
    }
    let owner_view = find_active_member(parent.owner(), members).ok_or_else(|| {
        fail(format!(
            "parent owner {} is not an active non-witness, non-draining data member",
            parent.owner()
        ))
    })?;
    if let Some(fixed_home) = policy.fixed_home.as_deref() {
        if owner_view.failure_domains.region() != Some(fixed_home) {
            return Err(fail(format!(
                "parent owner {} is outside fixed_home {fixed_home:?}",
                parent.owner()
            )));
        }
    }
    if let Some(owner_region) = owner_view.failure_domains.region() {
        if !policy.is_owner_region_permitted(owner_region) {
            return Err(fail(format!(
                "parent owner region {owner_region:?} is not permitted by policy"
            )));
        }
    } else if policy.owner_regions.is_some() || policy.replica_regions.is_some() {
        return Err(fail(format!(
            "parent owner {} lacks region label required by residency policy",
            parent.owner()
        )));
    }

    let mut copy_views = Vec::with_capacity(total_copies);
    copy_views.push(owner_view);
    for replica in parent.replicas() {
        let view = find_active_member(replica, members).ok_or_else(|| {
            fail(format!(
                "parent replica {replica} is not an active non-witness, non-draining data member"
            ))
        })?;
        if let Some(region) = view.failure_domains.region() {
            if !policy.is_replica_region_permitted(region) {
                return Err(fail(format!(
                    "parent replica region {region:?} is not permitted by policy"
                )));
            }
        } else if policy.replica_regions.is_some() {
            return Err(fail(format!(
                "parent replica {replica} lacks region label required by residency policy"
            )));
        }
        copy_views.push(view);
    }

    let covered_regions: BTreeSet<&str> = copy_views
        .iter()
        .filter_map(|m| m.failure_domains.region())
        .collect();
    if policy.min_regions > 1 && covered_regions.len() < policy.min_regions {
        return Err(fail(format!(
            "parent copies span {} regions, below min_regions ({})",
            covered_regions.len(),
            policy.min_regions
        )));
    }
    if let Some(required) = policy.required_regions.as_ref() {
        for req in required {
            if !covered_regions.contains(req.as_str()) {
                return Err(fail(format!(
                    "parent copies do not cover required region {req:?}"
                )));
            }
        }
    }
    if let Some(spread) = policy.spread_level() {
        let key = spread.as_key();
        let mut seen_domains = BTreeSet::new();
        for view in &copy_views {
            let Some(val) = view.failure_domains.domain_value(key) else {
                return Err(fail(format!(
                    "member {:?} missing required failure domain {key:?}",
                    view.node_id
                )));
            };
            if !seen_domains.insert(val) {
                return Err(fail(format!(
                    "parent copies duplicate spread domain {key}={val}"
                )));
            }
        }
    }
    Ok(())
}

fn select_policy_compliant_copies<'a>(
    collection: &CollectionId,
    range_id: RangeId,
    policy: &EffectivePlacementPolicy,
    spread_level: Option<&SpreadLevel>,
    members: &'a [MemberLayoutView],
    range_index: usize,
) -> Result<(&'a MemberLayoutView, Vec<&'a MemberLayoutView>), CollectionPlacementError> {
    let fail = |reason: String| CollectionPlacementError::InsufficientPlacementCapacity {
        collection: collection.clone(),
        range_id,
        reason,
    };
    let rf = policy.replication_factor();
    if rf < policy.min_regions {
        return Err(fail(format!(
            "replication_factor ({rf}) is below min_regions ({})",
            policy.min_regions
        )));
    }
    let replica_pool: Vec<&MemberLayoutView> = members
        .iter()
        .filter(|m| {
            m.is_active_data_member()
                && policy.replica_regions.as_ref().is_none_or(|allowed| {
                    m.failure_domains
                        .region()
                        .is_some_and(|reg| allowed.contains(reg))
                })
        })
        .collect();
    let available_regions: BTreeSet<&str> = replica_pool
        .iter()
        .filter_map(|m| m.failure_domains.region())
        .collect();
    if policy.min_regions > 1 && available_regions.len() < policy.min_regions {
        return Err(fail(format!(
            "only {} active data regions available, require min_regions={}",
            available_regions.len(),
            policy.min_regions
        )));
    }
    if let Some(required) = policy.required_regions.as_ref() {
        if rf < required.len() {
            return Err(fail(format!(
                "replication_factor ({rf}) cannot cover {} required regions",
                required.len()
            )));
        }
        for reg in required {
            if !available_regions.contains(reg.as_str()) {
                return Err(fail(format!(
                    "required region {reg:?} has no active non-witness, non-draining data member"
                )));
            }
        }
    }

    let owner_pool: Vec<&MemberLayoutView> = replica_pool
        .iter()
        .copied()
        .filter(|m| match policy.fixed_home.as_deref() {
            Some(fixed) => m.failure_domains.region() == Some(fixed),
            None => policy.owner_regions.as_ref().is_none_or(|allowed| {
                m.failure_domains
                    .region()
                    .is_some_and(|reg| allowed.contains(reg))
            }),
        })
        .collect();
    if owner_pool.is_empty() {
        return Err(fail(
            "no eligible active data members for range owner".to_owned(),
        ));
    }

    let ordered_owners = order_owner_pool_for_range(&owner_pool, policy, range_index);
    let spread_key = spread_level.map(SpreadLevel::as_key);
    let mut last_err = String::from("no owner can satisfy policy and failure-domain spread");

    for owner in ordered_owners {
        match select_mirrors_for_policy_owner(owner, &replica_pool, policy, spread_key) {
            Ok(mirrors) => {
                assert_eq!(
                    1 + mirrors.len(),
                    rf,
                    "invariant: placed copies must equal replication_factor"
                );
                let covered: BTreeSet<&str> = std::iter::once(owner)
                    .chain(mirrors.iter().copied())
                    .filter_map(|m| m.failure_domains.region())
                    .collect();
                if policy.min_regions > 1 {
                    assert!(
                        covered.len() >= policy.min_regions,
                        "invariant: placed copies must cover >= min_regions"
                    );
                }
                if let Some(required) = policy.required_regions.as_ref() {
                    assert!(
                        required.iter().all(|r| covered.contains(r.as_str())),
                        "invariant: placed copies must cover every required_region"
                    );
                }
                return Ok((owner, mirrors));
            }
            Err(err) => last_err = err,
        }
    }
    Err(fail(last_err))
}

fn order_owner_pool_for_range<'a>(
    owner_pool: &[&'a MemberLayoutView],
    policy: &EffectivePlacementPolicy,
    range_index: usize,
) -> Vec<&'a MemberLayoutView> {
    let mut tiers: Vec<Vec<&'a MemberLayoutView>> = Vec::new();
    let mut assigned_ids: BTreeSet<&str> = BTreeSet::new();

    if let Some(fixed) = policy.fixed_home.as_deref() {
        let mut group: Vec<&MemberLayoutView> = owner_pool
            .iter()
            .copied()
            .filter(|m| m.failure_domains.region() == Some(fixed))
            .collect();
        group.sort_by(|l, r| l.node_id.cmp(&r.node_id));
        if !group.is_empty() {
            let offset = range_index % group.len();
            group.rotate_left(offset);
            tiers.push(group);
        }
        return tiers.into_iter().flatten().collect();
    }

    let mut priority_regions: Vec<&str> = Vec::new();
    if let Some(pref_home) = policy.preferred_home.as_deref() {
        priority_regions.push(pref_home);
    }
    for pref in &policy.preferred_regions {
        if !priority_regions.contains(&pref.as_str()) {
            priority_regions.push(pref.as_str());
        }
    }

    if priority_regions.is_empty() {
        let mut all = owner_pool.to_vec();
        all.sort_by(|l, r| {
            l.failure_domains
                .region()
                .cmp(&r.failure_domains.region())
                .then_with(|| l.node_id.cmp(&r.node_id))
        });
        if !all.is_empty() {
            let offset = range_index % all.len();
            all.rotate_left(offset);
        }
        return all;
    }

    for reg in priority_regions {
        let mut group: Vec<&MemberLayoutView> = owner_pool
            .iter()
            .copied()
            .filter(|m| m.failure_domains.region() == Some(reg))
            .collect();
        group.sort_by(|l, r| l.node_id.cmp(&r.node_id));
        if !group.is_empty() {
            for m in &group {
                assigned_ids.insert(m.node_id.as_str());
            }
            if tiers.is_empty() {
                let offset = range_index % group.len();
                group.rotate_left(offset);
            }
            tiers.push(group);
        }
    }

    let mut rest: Vec<&MemberLayoutView> = owner_pool
        .iter()
        .copied()
        .filter(|m| !assigned_ids.contains(m.node_id.as_str()))
        .collect();
    rest.sort_by(|l, r| {
        l.failure_domains
            .region()
            .cmp(&r.failure_domains.region())
            .then_with(|| l.node_id.cmp(&r.node_id))
    });
    if !rest.is_empty() {
        if tiers.is_empty() {
            let offset = range_index % rest.len();
            rest.rotate_left(offset);
        }
        tiers.push(rest);
    }
    tiers.into_iter().flatten().collect()
}

fn select_mirrors_for_policy_owner<'a>(
    owner: &'a MemberLayoutView,
    replica_pool: &[&'a MemberLayoutView],
    policy: &EffectivePlacementPolicy,
    spread_key: Option<&str>,
) -> Result<Vec<&'a MemberLayoutView>, String> {
    let needed = policy.replication_factor().saturating_sub(1);
    if needed == 0 {
        return Ok(Vec::new());
    }
    let mut candidates: Vec<&MemberLayoutView> = replica_pool
        .iter()
        .copied()
        .filter(|m| m.node_id != owner.node_id)
        .collect();
    candidates.sort_by(|l, r| l.node_id.cmp(&r.node_id));

    let mut chosen_ids: BTreeSet<&str> = BTreeSet::from([owner.node_id.as_str()]);
    let mut used_regions: BTreeSet<&str> = owner.failure_domains.region().into_iter().collect();
    let mut used_spread: BTreeSet<&str> = BTreeSet::new();
    if let Some(key) = spread_key {
        let Some(dom) = owner.failure_domains.domain_value(key) else {
            return Err(format!(
                "owner {:?} lacks failure domain label {key:?}",
                owner.node_id
            ));
        };
        used_spread.insert(dom);
    }
    let mut used_hosts: BTreeSet<&str> = owner.failure_domains.host().into_iter().collect();
    let mut used_disks: BTreeSet<&str> = owner.failure_domains.disk().into_iter().collect();
    let mut chosen: Vec<&MemberLayoutView> = Vec::with_capacity(needed);

    let missing_required: Vec<&str> = policy
        .required_regions
        .as_ref()
        .map(|req| {
            req.iter()
                .map(String::as_str)
                .filter(|r| !used_regions.contains(*r))
                .collect()
        })
        .unwrap_or_default();

    for req_region in missing_required {
        if chosen.len() >= needed {
            return Err(format!(
                "replication_factor ({}) cannot cover required region {req_region:?}",
                policy.replication_factor()
            ));
        }
        let selected = pick_policy_mirror(
            &candidates,
            &chosen_ids,
            &used_regions,
            &used_spread,
            &used_hosts,
            &used_disks,
            spread_key,
            &policy.preferred_regions,
            Some(req_region),
            false,
        )
        .ok_or_else(|| {
            format!("no eligible mirror in required region {req_region:?} satisfying spread")
        })?;
        record_policy_mirror(
            selected,
            spread_key,
            &mut chosen_ids,
            &mut used_regions,
            &mut used_spread,
            &mut used_hosts,
            &mut used_disks,
            &mut chosen,
        );
    }

    while chosen.len() < needed && policy.min_regions > 1 && used_regions.len() < policy.min_regions
    {
        let selected = pick_policy_mirror(
            &candidates,
            &chosen_ids,
            &used_regions,
            &used_spread,
            &used_hosts,
            &used_disks,
            spread_key,
            &policy.preferred_regions,
            None,
            true,
        )
        .ok_or_else(|| {
            format!(
                "cannot reach min_regions ({}) while satisfying strict failure-domain spread",
                policy.min_regions
            )
        })?;
        record_policy_mirror(
            selected,
            spread_key,
            &mut chosen_ids,
            &mut used_regions,
            &mut used_spread,
            &mut used_hosts,
            &mut used_disks,
            &mut chosen,
        );
    }

    while chosen.len() < needed {
        let selected = pick_policy_mirror(
            &candidates,
            &chosen_ids,
            &used_regions,
            &used_spread,
            &used_hosts,
            &used_disks,
            spread_key,
            &policy.preferred_regions,
            None,
            false,
        )
        .ok_or_else(|| {
            format!(
                "cannot select {} mirrors satisfying strict failure-domain spread",
                needed
            )
        })?;
        record_policy_mirror(
            selected,
            spread_key,
            &mut chosen_ids,
            &mut used_regions,
            &mut used_spread,
            &mut used_hosts,
            &mut used_disks,
            &mut chosen,
        );
    }

    Ok(chosen)
}

fn pick_policy_mirror<'a>(
    candidates: &[&'a MemberLayoutView],
    chosen_ids: &BTreeSet<&str>,
    used_regions: &BTreeSet<&str>,
    used_spread: &BTreeSet<&str>,
    used_hosts: &BTreeSet<&str>,
    used_disks: &BTreeSet<&str>,
    spread_key: Option<&str>,
    preferred_regions: &[String],
    only_region: Option<&str>,
    require_new_region: bool,
) -> Option<&'a MemberLayoutView> {
    candidates
        .iter()
        .copied()
        .filter(|c| !chosen_ids.contains(c.node_id.as_str()))
        .filter(|c| only_region.is_none_or(|reg| c.failure_domains.region() == Some(reg)))
        .filter(|c| {
            !require_new_region
                || c.failure_domains
                    .region()
                    .is_some_and(|reg| !used_regions.contains(reg))
        })
        .filter(|c| {
            spread_key.is_none_or(|k| {
                c.failure_domains
                    .domain_value(k)
                    .is_some_and(|dom| !used_spread.contains(dom))
            })
        })
        .min_by_key(|&c| {
            let pref_rank = c
                .failure_domains
                .region()
                .and_then(|reg| preferred_regions.iter().position(|p| p == reg))
                .unwrap_or(usize::MAX);
            let region_reuse = u8::from(
                c.failure_domains
                    .region()
                    .is_some_and(|reg| used_regions.contains(reg)),
            );
            let host_reuse = u8::from(
                c.failure_domains
                    .host()
                    .is_some_and(|h| used_hosts.contains(h)),
            );
            let disk_reuse = u8::from(
                c.failure_domains
                    .disk()
                    .is_some_and(|d| used_disks.contains(d)),
            );
            (
                pref_rank,
                region_reuse,
                host_reuse * 2 + disk_reuse,
                c.node_id.as_str(),
            )
        })
}

fn record_policy_mirror<'a>(
    selected: &'a MemberLayoutView,
    spread_key: Option<&str>,
    chosen_ids: &mut BTreeSet<&'a str>,
    used_regions: &mut BTreeSet<&'a str>,
    used_spread: &mut BTreeSet<&'a str>,
    used_hosts: &mut BTreeSet<&'a str>,
    used_disks: &mut BTreeSet<&'a str>,
    chosen: &mut Vec<&'a MemberLayoutView>,
) {
    chosen_ids.insert(selected.node_id.as_str());
    chosen.push(selected);
    if let Some(reg) = selected.failure_domains.region() {
        used_regions.insert(reg);
    }
    if let Some(key) = spread_key {
        let dom = selected
            .failure_domains
            .domain_value(key)
            .expect("invariant: selected mirror passed spread filter");
        assert!(
            used_spread.insert(dom),
            "invariant: spread_key domain must be distinct across copies"
        );
    }
    if let Some(h) = selected.failure_domains.host() {
        used_hosts.insert(h);
    }
    if let Some(d) = selected.failure_domains.disk() {
        used_disks.insert(d);
    }
}

fn build_placed_range_ownership(
    collection: &CollectionId,
    spec: &PlannedRangeSpec,
    owner: NodeIdentity,
    replicas: Vec<NodeIdentity>,
    replication_factor: usize,
    spread_level: Option<&SpreadLevel>,
) -> RangeOwnership {
    let mut placement = PlacementMetadata::with_replication_factor(replication_factor);
    if let Some(spread) = spread_level {
        placement = placement.with_attribute("failure_domain", spread.as_key());
    }
    let mut entry = RangeOwnership::establish(
        collection.clone(),
        spec.range_id,
        spec.shard_key_mode,
        spec.bounds.clone(),
        owner,
        replicas,
        placement,
    );
    if let Some(rb) = spec.range_bounds.clone() {
        entry = entry.with_range_bounds(rb);
    }
    if let Some(pid) = spec.logical_partition_id.clone() {
        entry = entry.with_logical_partition_id(pid);
    }
    entry
}

fn parse_node_identity(node_id: &str) -> Result<NodeIdentity, CollectionPlacementError> {
    NodeIdentity::from_certificate_subject(node_id).map_err(|_| {
        CollectionPlacementError::InvalidNodeIdentity {
            node_id: node_id.to_owned(),
        }
    })
}

fn find_active_member<'a>(
    identity: &NodeIdentity,
    members: &'a [MemberLayoutView],
) -> Option<&'a MemberLayoutView> {
    members.iter().find(|m| {
        m.is_active_data_member() && node_identity_matches_member_id(identity, &m.node_id)
    })
}

fn node_identity_matches_member_id(identity: &NodeIdentity, member_id: &str) -> bool {
    let id = identity.as_str();
    id == member_id
        || id.strip_prefix("CN=") == Some(member_id)
        || member_id.strip_prefix("CN=") == Some(id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::membership::{ClusterId, ClusterMember, MemberKind};
    use crate::cluster::ownership::{PlacementMetadata, RangeBounds, RangeOwnership, ShardKeyMode};
    use std::collections::HashMap;

    fn ident(cn: &str) -> NodeIdentity {
        NodeIdentity::from_certificate_subject(cn).unwrap()
    }

    fn collection(name: &str) -> CollectionId {
        CollectionId::new(name).unwrap()
    }

    fn data_member(cn: &str) -> ClusterMember {
        ClusterMember::joined_empty(ident(cn), MemberKind::Data)
    }

    fn membership(members: &[&str]) -> MembershipCatalog {
        MembershipCatalog::new(
            ClusterId::new("cluster-x").unwrap(),
            members.iter().map(|m| data_member(m)),
        )
    }

    fn catalog(owners: &[&str]) -> (ShardOwnershipCatalog, CollectionId) {
        let orders = collection("orders");
        let mut catalog = ShardOwnershipCatalog::new();
        for (i, owner) in owners.iter().enumerate() {
            let lower = vec![i as u8];
            let upper = vec![i as u8 + 1];
            let bounds = RangeBounds::new(
                crate::cluster::ownership::RangeBound::key(lower),
                crate::cluster::ownership::RangeBound::key(upper),
            )
            .unwrap();
            catalog
                .apply_update(RangeOwnership::establish(
                    orders.clone(),
                    RangeId::new(i as u64 + 1),
                    ShardKeyMode::Hash,
                    bounds,
                    ident(owner),
                    Vec::<NodeIdentity>::new(),
                    PlacementMetadata::with_replication_factor(1),
                ))
                .unwrap();
        }
        (catalog, orders)
    }

    fn catalog_with_replicas(
        owner: &str,
        replicas: &[&str],
        placement: PlacementMetadata,
    ) -> (ShardOwnershipCatalog, CollectionId) {
        let orders = collection("orders");
        let mut catalog = ShardOwnershipCatalog::new();
        catalog
            .apply_update(RangeOwnership::establish(
                orders.clone(),
                RangeId::new(1),
                ShardKeyMode::Hash,
                RangeBounds::full(),
                ident(owner),
                replicas.iter().map(|replica| ident(replica)),
                placement,
            ))
            .unwrap();
        (catalog, orders)
    }

    struct FakeSignals {
        default_capacity: MemberCapacity,
        capacity: HashMap<NodeIdentity, MemberCapacity>,
        load: HashMap<u64, RangeLoad>,
        member_attributes: HashMap<(NodeIdentity, String), String>,
        default_bytes: u64,
    }

    impl FakeSignals {
        fn uniform(disk: u64, default_bytes: u64) -> Self {
            Self {
                default_capacity: MemberCapacity::with_disk(disk),
                capacity: HashMap::new(),
                load: HashMap::new(),
                member_attributes: HashMap::new(),
                default_bytes,
            }
        }

        fn with_capacity(mut self, cn: &str, cap: MemberCapacity) -> Self {
            self.capacity.insert(ident(cn), cap);
            self
        }

        fn with_load(mut self, range_id: u64, load: RangeLoad) -> Self {
            self.load.insert(range_id, load);
            self
        }

        fn with_member_attribute(mut self, cn: &str, key: &str, value: &str) -> Self {
            self.member_attributes
                .insert((ident(cn), key.to_string()), value.to_string());
            self
        }
    }

    impl PlacementSignals for FakeSignals {
        fn member_capacity(&self, member: &NodeIdentity) -> MemberCapacity {
            self.capacity
                .get(member)
                .copied()
                .unwrap_or(self.default_capacity)
        }

        fn range_load(&self, _collection: &CollectionId, range_id: RangeId) -> RangeLoad {
            self.load
                .get(&range_id.value())
                .copied()
                .unwrap_or_else(|| RangeLoad::idle(self.default_bytes))
        }

        fn member_attribute(&self, member: &NodeIdentity, key: &str) -> Option<&str> {
            self.member_attributes
                .get(&(member.clone(), key.to_string()))
                .map(String::as_str)
        }
    }

    #[test]
    fn weighted_capacity_scales_disk_by_operator_weight() {
        assert_eq!(MemberCapacity::with_disk(1_000).weighted_capacity(), 1_000);
        assert_eq!(MemberCapacity::new(1_000, 200).weighted_capacity(), 2_000);
        assert_eq!(MemberCapacity::new(1_000, 50).weighted_capacity(), 500);
        assert!(!MemberCapacity::with_disk(0).is_placeable());
        assert!(MemberCapacity::with_disk(1).is_placeable());
    }

    #[test]
    fn homogeneous_cluster_is_balanced_and_plans_nothing() {
        let planner = WeightedPlacementPlanner::default();
        let members = membership(&["CN=node-a", "CN=node-b", "CN=node-c"]);
        let (catalog, _orders) = catalog(&["CN=node-a", "CN=node-b", "CN=node-c"]);
        let signals = FakeSignals::uniform(1_000_000, 100);

        let plan = planner.plan_rebalance(&members, &catalog, &signals);
        assert!(plan.is_empty(), "balanced homogeneous cluster is a no-op");
    }

    #[test]
    fn homogeneous_cluster_with_skew_spreads_ranges() {
        let planner = WeightedPlacementPlanner::default();
        let members = membership(&["CN=node-a", "CN=node-b", "CN=node-c"]);
        let (catalog, _orders) = catalog(&["CN=node-a", "CN=node-a", "CN=node-a"]);
        let signals = FakeSignals::uniform(1_000_000, 100);

        let plan = planner.plan_rebalance(&members, &catalog, &signals);
        assert_eq!(
            plan.capacity_moves().count(),
            2,
            "two ranges move off node-a"
        );
        for mv in plan.capacity_moves() {
            assert_eq!(mv.from, ident("CN=node-a"));
            assert_ne!(mv.to, ident("CN=node-a"));
            assert_eq!(mv.reason, MoveReason::CapacityBalance);
        }
        let targets: std::collections::BTreeSet<_> =
            plan.capacity_moves().map(|m| m.to.clone()).collect();
        assert_eq!(targets.len(), 2);
    }

    #[test]
    fn scoped_plan_identifies_the_collection_group_placement_authority() {
        let planner = WeightedPlacementPlanner::default();
        let members = membership(&["CN=node-a", "CN=node-b"]);
        let (catalog, _orders) = catalog(&["CN=node-a", "CN=node-a", "CN=node-a"]);
        let signals = FakeSignals::uniform(1_000, 100);
        let mut authorities = PlacementAuthorityCatalog::new();
        let group = CollectionGroupId::new("commerce").unwrap();
        let authority = CollectionGroupPlacementAuthority::new(
            group.clone(),
            ident("CN=pa-commerce"),
            [collection("orders"), collection("payments")],
        )
        .unwrap();
        authorities.register(authority).unwrap();

        let plan = planner
            .plan_rebalance_scoped(&members, &catalog, &signals, &authorities)
            .unwrap();

        assert!(
            !plan.moves.is_empty(),
            "skewed ownership should plan movement"
        );
        for planned in &plan.moves {
            assert_eq!(planned.placement_authority.collection_group(), &group);
            assert_eq!(
                planned.placement_authority.authority(),
                &ident("CN=pa-commerce")
            );
            assert_eq!(planned.movement.collection, collection("orders"));
        }
    }

    #[test]
    fn heterogeneous_disk_weights_apportion_by_capacity() {
        let planner = WeightedPlacementPlanner::default();
        let members = membership(&["CN=node-big", "CN=node-small"]);
        let (catalog, _orders) = catalog(&[
            "CN=node-small",
            "CN=node-small",
            "CN=node-small",
            "CN=node-small",
            "CN=node-small",
            "CN=node-small",
        ]);
        let signals = FakeSignals::uniform(1_000, 100)
            .with_capacity("CN=node-big", MemberCapacity::with_disk(4_000))
            .with_capacity("CN=node-small", MemberCapacity::with_disk(1_000));

        let plan = planner.plan_rebalance(&members, &catalog, &signals);
        assert!(!plan.no_moves(), "imbalanced cluster must plan moves");
        let to_big = plan
            .capacity_moves()
            .filter(|m| m.to == ident("CN=node-big"))
            .count();
        assert!(
            (4..=5).contains(&to_big),
            "node-big should receive ~4/5 of 6 ranges, got {to_big}"
        );
        for mv in plan.capacity_moves() {
            assert_eq!(mv.from, ident("CN=node-small"));
            assert_eq!(mv.to, ident("CN=node-big"));
        }
    }

    #[test]
    fn operator_weight_biases_placement_without_more_disk() {
        let planner = WeightedPlacementPlanner::default();
        let members = membership(&["CN=node-pref", "CN=node-plain"]);
        let (catalog, _orders) = catalog(&[
            "CN=node-plain",
            "CN=node-plain",
            "CN=node-plain",
            "CN=node-plain",
        ]);
        let signals = FakeSignals::uniform(1_000, 100)
            .with_capacity("CN=node-pref", MemberCapacity::new(1_000, 300));

        let plan = planner.plan_rebalance(&members, &catalog, &signals);
        let to_pref = plan
            .capacity_moves()
            .filter(|m| m.to == ident("CN=node-pref"))
            .count();
        assert!(
            to_pref >= 2,
            "higher operator weight pulls more ranges, got {to_pref}"
        );
    }

    #[test]
    fn failure_domain_spread_wins_over_marginal_weight_difference() {
        let planner = WeightedPlacementPlanner::default();
        let members = membership(&["CN=node-a", "CN=node-b", "CN=node-c"]);
        let placement =
            PlacementMetadata::with_replication_factor(2).with_attribute("failure_domain", "zone");
        let (catalog, _orders) = catalog_with_replicas("CN=node-a", &["CN=node-b"], placement);
        let signals = FakeSignals::uniform(1_000, 100)
            .with_capacity("CN=node-b", MemberCapacity::new(1_000, 110))
            .with_capacity("CN=node-c", MemberCapacity::new(1_000, 100))
            .with_member_attribute("CN=node-a", "zone", "zone-1")
            .with_member_attribute("CN=node-b", "zone", "zone-1")
            .with_member_attribute("CN=node-c", "zone", "zone-2");

        let plan = planner.plan_rebalance(&members, &catalog, &signals);

        assert_eq!(plan.replica_replacements.len(), 1);
        let replacement = &plan.replica_replacements[0];
        assert_eq!(replacement.collection, collection("orders"));
        assert_eq!(replacement.range_id, RangeId::new(1));
        assert_eq!(replacement.replace, ident("CN=node-b"));
        assert_eq!(replacement.with, ident("CN=node-c"));
        assert!(
            plan.warnings.is_empty(),
            "satisfiable spread is not degraded"
        );
    }

    #[test]
    fn unsatisfiable_failure_domain_spread_warns_and_keeps_coplacement() {
        let planner = WeightedPlacementPlanner::default();
        let members = membership(&["CN=node-a", "CN=node-b"]);
        let placement =
            PlacementMetadata::with_replication_factor(2).with_attribute("failure_domain", "zone");
        let (catalog, _orders) = catalog_with_replicas("CN=node-a", &["CN=node-b"], placement);
        let signals = FakeSignals::uniform(1_000, 100)
            .with_member_attribute("CN=node-a", "zone", "zone-1")
            .with_member_attribute("CN=node-b", "zone", "zone-1");

        let plan = planner.plan_rebalance(&members, &catalog, &signals);

        assert!(
            plan.replica_replacements.is_empty(),
            "no distinct-domain member exists"
        );
        assert_eq!(plan.warnings.len(), 1);
        assert_eq!(
            plan.warnings[0],
            PlacementWarning::UnsatisfiedFailureDomainSpread {
                collection: collection("orders"),
                range_id: RangeId::new(1),
                domain_key: "zone".to_string(),
                domain_value: "zone-1".to_string(),
            }
        );
        let warning = plan.warnings[0].to_string();
        assert!(
            warning.contains("orders/1"),
            "warning names range: {warning}"
        );
        assert!(
            warning.contains("zone=zone-1"),
            "warning names violated domain: {warning}"
        );
    }

    #[test]
    fn failure_domain_spread_is_restored_after_distinct_domain_join() {
        let planner = WeightedPlacementPlanner::default();
        let placement =
            PlacementMetadata::with_replication_factor(2).with_attribute("failure_domain", "zone");
        let (catalog, _orders) = catalog_with_replicas("CN=node-a", &["CN=node-b"], placement);
        let signals = FakeSignals::uniform(1_000, 100)
            .with_member_attribute("CN=node-a", "zone", "zone-1")
            .with_member_attribute("CN=node-b", "zone", "zone-1")
            .with_member_attribute("CN=node-c", "zone", "zone-2");

        let before_join =
            planner.plan_rebalance(&membership(&["CN=node-a", "CN=node-b"]), &catalog, &signals);
        assert!(before_join.replica_replacements.is_empty());
        assert_eq!(before_join.warnings.len(), 1);

        let after_join = planner.plan_rebalance(
            &membership(&["CN=node-a", "CN=node-b", "CN=node-c"]),
            &catalog,
            &signals,
        );

        assert!(after_join.warnings.is_empty());
        assert_eq!(after_join.replica_replacements.len(), 1);
        assert_eq!(
            after_join.replica_replacements[0].replace,
            ident("CN=node-b")
        );
        assert_eq!(after_join.replica_replacements[0].with, ident("CN=node-c"));
    }

    #[test]
    fn expanding_disk_changes_weight_and_next_plan_without_moving_data() {
        let planner = WeightedPlacementPlanner::default();
        let members = membership(&["CN=node-a", "CN=node-b"]);
        let (catalog, orders) = catalog(&[
            "CN=node-a",
            "CN=node-a",
            "CN=node-a",
            "CN=node-a",
            "CN=node-a",
            "CN=node-a",
        ]);
        let before_signals = FakeSignals::uniform(1_000, 100)
            .with_capacity("CN=node-a", MemberCapacity::with_disk(3_000))
            .with_capacity("CN=node-b", MemberCapacity::with_disk(1_000));
        let before = planner.plan_rebalance(&members, &catalog, &before_signals);
        let before_to_b = before
            .capacity_moves()
            .filter(|m| m.to == ident("CN=node-b"))
            .count();
        let small = MemberCapacity::with_disk(1_000);
        let expanded = MemberCapacity::with_disk(8_000);
        assert!(
            expanded.weighted_capacity() > small.weighted_capacity(),
            "expanding disk raises placement weight",
        );
        let after_signals = FakeSignals::uniform(1_000, 100)
            .with_capacity("CN=node-a", MemberCapacity::with_disk(3_000))
            .with_capacity("CN=node-b", expanded);
        let after = planner.plan_rebalance(&members, &catalog, &after_signals);
        let after_to_b = after
            .capacity_moves()
            .filter(|m| m.to == ident("CN=node-b"))
            .count();
        assert!(
            after_to_b > before_to_b,
            "expanded disk pulls more ranges on the next plan ({before_to_b} -> {after_to_b})",
        );
        for i in 1..=6 {
            let range = catalog.range(&orders, RangeId::new(i)).unwrap();
            assert_eq!(
                range.owner(),
                &ident("CN=node-a"),
                "range {i} stayed on node-a; planning moved nothing",
            );
        }
    }

    #[test]
    fn hotspot_traffic_identifies_secondary_candidate() {
        let planner = WeightedPlacementPlanner::default();
        let members = membership(&["CN=node-a", "CN=node-b", "CN=node-c"]);
        let (catalog, _orders) = catalog(&["CN=node-a", "CN=node-a", "CN=node-b", "CN=node-c"]);
        let signals = FakeSignals::uniform(0, 0)
            .with_capacity("CN=node-a", MemberCapacity::with_disk(2_000))
            .with_capacity("CN=node-b", MemberCapacity::with_disk(1_000))
            .with_capacity("CN=node-c", MemberCapacity::with_disk(1_000))
            .with_load(
                1,
                RangeLoad {
                    bytes_used: 2,
                    read_ops: 1_000,
                    write_ops: 1_000,
                },
            )
            .with_load(
                2,
                RangeLoad {
                    bytes_used: 38,
                    read_ops: 300,
                    write_ops: 0,
                },
            )
            .with_load(
                3,
                RangeLoad {
                    bytes_used: 20,
                    read_ops: 100,
                    write_ops: 0,
                },
            )
            .with_load(
                4,
                RangeLoad {
                    bytes_used: 20,
                    read_ops: 100,
                    write_ops: 0,
                },
            );

        let plan = planner.plan_rebalance(&members, &catalog, &signals);
        assert_eq!(plan.capacity_moves().count(), 0, "capacity is balanced");
        assert_eq!(plan.hotspots.len(), 1, "the hot range is surfaced");
        assert_eq!(plan.hotspots[0].range_id, RangeId::new(1));
        assert_eq!(plan.hotspots[0].owner, ident("CN=node-a"));
        assert_eq!(plan.hotspots[0].traffic, 2_000);
        let relief: Vec<_> = plan.hotspot_moves().collect();
        assert_eq!(relief.len(), 1, "a relief move is planned");
        assert_eq!(relief[0].range_id, RangeId::new(1));
        assert_eq!(relief[0].from, ident("CN=node-a"));
        assert_eq!(
            relief[0].to,
            ident("CN=node-b"),
            "quietest target, tie -> lowest id"
        );
        assert_eq!(relief[0].reason, MoveReason::HotspotRelief);
    }

    #[test]
    fn no_hotspot_when_traffic_is_even() {
        let planner = WeightedPlacementPlanner::default();
        let members = membership(&["CN=node-a", "CN=node-b", "CN=node-c"]);
        let (catalog, _orders) = catalog(&["CN=node-a", "CN=node-b", "CN=node-c"]);
        let signals = FakeSignals::uniform(1_000_000, 100)
            .with_load(
                1,
                RangeLoad {
                    bytes_used: 10,
                    read_ops: 100,
                    write_ops: 100,
                },
            )
            .with_load(
                2,
                RangeLoad {
                    bytes_used: 10,
                    read_ops: 100,
                    write_ops: 100,
                },
            )
            .with_load(
                3,
                RangeLoad {
                    bytes_used: 10,
                    read_ops: 100,
                    write_ops: 100,
                },
            );

        let plan = planner.plan_rebalance(&members, &catalog, &signals);
        assert!(plan.is_empty(), "balanced, even-traffic cluster is a no-op");
    }

    #[test]
    fn planning_never_mutates_the_catalog() {
        let planner = WeightedPlacementPlanner::default();
        let members = membership(&["CN=node-a", "CN=node-b"]);
        let (catalog, orders) = catalog(&["CN=node-a", "CN=node-a", "CN=node-a", "CN=node-a"]);
        let signals = FakeSignals::uniform(1_000, 100);
        let before: Vec<_> = (1..=4)
            .map(|i| {
                let r = catalog.range(&orders, RangeId::new(i)).unwrap();
                (r.owner().clone(), r.epoch(), r.version())
            })
            .collect();

        let plan = planner.plan_rebalance(&members, &catalog, &signals);
        assert!(!plan.no_moves(), "skewed cluster does plan moves");
        for (i, snap) in before.iter().enumerate() {
            let r = catalog.range(&orders, RangeId::new(i as u64 + 1)).unwrap();
            assert_eq!(&(r.owner().clone(), r.epoch(), r.version()), snap);
        }
    }

    #[test]
    fn draining_owner_ranges_are_left_to_the_drain_flow() {
        let planner = WeightedPlacementPlanner::default();
        let mut members = membership(&["CN=node-a", "CN=node-b"]);
        members.begin_drain(&ident("CN=node-a"));
        let (catalog, _orders) = catalog(&["CN=node-a", "CN=node-a", "CN=node-a"]);
        let signals = FakeSignals::uniform(1_000, 100);

        let plan = planner.plan_rebalance(&members, &catalog, &signals);
        assert!(
            plan.no_moves(),
            "draining owner's ranges are not rebalanced"
        );
    }

    #[test]
    fn single_member_cluster_plans_nothing() {
        let planner = WeightedPlacementPlanner::default();
        let members = membership(&["CN=node-a"]);
        let (catalog, _orders) = catalog(&["CN=node-a", "CN=node-a"]);
        let signals = FakeSignals::uniform(1_000, 100);

        let plan = planner.plan_rebalance(&members, &catalog, &signals);
        assert!(
            plan.no_moves(),
            "nowhere to move ranges in a one-member cluster"
        );
    }

    fn layout_member(node_id: &str, port: u16, spec: &str, is_witness: bool) -> MemberLayoutView {
        MemberLayoutView {
            node_id: node_id.to_owned(),
            is_witness,
            is_voter: true,
            is_active: true,
            is_draining: false,
            grpc_addr: format!("10.0.1.1:{port}"),
            failure_domains: crate::cluster::failure_domain::FailureDomainMap::parse_member_spec(
                spec,
            )
            .expect("invariant: valid test failure domain spec"),
        }
    }

    fn region_set(list: &[&str]) -> BTreeSet<String> {
        list.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn plan_collection_placement_with_policy_honors_regions_rf_spread_and_partitions() {
        let mut draining = layout_member(
            "eu-drain",
            5007,
            "region=eu-west,zone=eu-c,host=h7,disk=d7",
            false,
        );
        draining.is_draining = true;
        let members = vec![
            layout_member(
                "us-1",
                5001,
                "region=us-east,zone=us-a,host=h1,disk=d1",
                false,
            ),
            layout_member(
                "us-2",
                5002,
                "region=us-east,zone=us-b,host=h2,disk=d2",
                false,
            ),
            layout_member(
                "eu-1",
                5003,
                "region=eu-west,zone=eu-a,host=h3,disk=d3",
                false,
            ),
            layout_member(
                "eu-2",
                5004,
                "region=eu-west,zone=eu-b,host=h4,disk=d4",
                false,
            ),
            layout_member(
                "ap-1",
                5005,
                "region=ap-south,zone=ap-a,host=h5,disk=d5",
                false,
            ),
            layout_member(
                "ap-w",
                5006,
                "region=ap-south,zone=ap-w,host=h6,disk=d6",
                true,
            ),
            draining,
        ];

        let mut store = PlacementPolicyStore::new();
        store
            .set_database_policy(
                "prod",
                crate::cluster::placement_policy::PlacementPolicyLayer {
                    replica_regions: Some(region_set(&["us-east", "eu-west", "ap-south"])),
                    required_regions: Some(region_set(&["us-east", "eu-west"])),
                    preferred_regions: Some(vec!["us-east".to_owned(), "eu-west".to_owned()]),
                    min_replicas: Some(3),
                    min_regions: Some(2),
                    spread_key: Some("zone".to_owned()),
                    ..crate::cluster::placement_policy::PlacementPolicyLayer::default()
                },
            )
            .expect("invariant: db policy valid");
        store
            .set_partition_policy(
                "prod",
                "accounts",
                "eu:p0",
                crate::cluster::placement_policy::PlacementPolicyLayer {
                    owner_regions: Some(region_set(&["eu-west"])),
                    fixed_home: Some("eu-west".to_owned()),
                    ..crate::cluster::placement_policy::PlacementPolicyLayer::default()
                },
            )
            .expect("invariant: eu partition policy valid");

        let accounts = collection("accounts");
        let specs = vec![
            PlannedRangeSpec::new(
                RangeId::new(1),
                ShardKeyMode::Hash,
                RangeBounds::new(
                    crate::cluster::ownership::RangeBound::key([0x00, 0x00]),
                    crate::cluster::ownership::RangeBound::key([0x20, 0x00]),
                )
                .expect("bounds"),
            )
            .with_range_bounds(
                RangeBounds::new(
                    crate::cluster::ownership::RangeBound::key(b"eu:00"),
                    crate::cluster::ownership::RangeBound::key(b"eu:ff"),
                )
                .expect("rb"),
            )
            .with_logical_partition_id("eu:p0"),
            PlannedRangeSpec::new(
                RangeId::new(2),
                ShardKeyMode::Hash,
                RangeBounds::new(
                    crate::cluster::ownership::RangeBound::key([0x20, 0x00]),
                    crate::cluster::ownership::RangeBound::key([0x40, 0x00]),
                )
                .expect("bounds"),
            )
            .with_range_bounds(
                RangeBounds::new(
                    crate::cluster::ownership::RangeBound::key(b"us:00"),
                    crate::cluster::ownership::RangeBound::key(b"us:ff"),
                )
                .expect("rb"),
            )
            .with_logical_partition_id("us:p0"),
        ];

        let catalog = ShardOwnershipCatalog::new();
        let plan = plan_collection_placement_with_policy(
            "prod", &accounts, &specs, &store, &catalog, &members,
        )
        .expect("invariant: policy-compliant placement succeeds");
        assert_eq!(plan.colocated_with, None);
        assert_eq!(plan.ranges.len(), 2);

        let by_id: BTreeMap<&str, &MemberLayoutView> =
            members.iter().map(|m| (m.node_id.as_str(), m)).collect();
        for range in &plan.ranges {
            assert_eq!(1 + range.replicas().len(), 3, "exact RF=3");
            let mut zones = BTreeSet::new();
            let mut regions = BTreeSet::new();
            for node in std::iter::once(range.owner()).chain(range.replicas().iter()) {
                let view = by_id[node.as_str()];
                assert!(view.is_active_data_member(), "never place on witness/drain");
                zones.insert(view.failure_domains.zone().expect("zone"));
                regions.insert(view.failure_domains.region().expect("region"));
            }
            assert_eq!(zones.len(), 3, "strict SpreadLevel::Zone across 3 copies");
            assert!(regions.contains("us-east") && regions.contains("eu-west"));
        }
        assert_eq!(
            by_id[plan.ranges[0].owner().as_str()]
                .failure_domains
                .region(),
            Some("eu-west")
        );
        assert_eq!(
            by_id[plan.ranges[1].owner().as_str()]
                .failure_domains
                .region(),
            Some("us-east")
        );

        let without_eu: Vec<MemberLayoutView> = members
            .iter()
            .cloned()
            .map(|mut m| {
                if m.failure_domains.region() == Some("eu-west") {
                    m.is_active = false;
                }
                m
            })
            .collect();
        assert!(matches!(
            plan_collection_placement_with_policy(
                "prod",
                &accounts,
                &specs,
                &store,
                &catalog,
                &without_eu,
            ),
            Err(CollectionPlacementError::InsufficientPlacementCapacity { .. })
        ));
    }

    fn two_range_account_specs(id0: u64, id1: u64) -> Vec<PlannedRangeSpec> {
        vec![
            PlannedRangeSpec::new(
                RangeId::new(id0),
                ShardKeyMode::Hash,
                RangeBounds::new(
                    crate::cluster::ownership::RangeBound::Min,
                    crate::cluster::ownership::RangeBound::key([0x20, 0x00]),
                )
                .expect("b0"),
            )
            .with_logical_partition_id("p0"),
            PlannedRangeSpec::new(
                RangeId::new(id1),
                ShardKeyMode::Hash,
                RangeBounds::new(
                    crate::cluster::ownership::RangeBound::key([0x20, 0x00]),
                    crate::cluster::ownership::RangeBound::Max,
                )
                .expect("b1"),
            )
            .with_logical_partition_id("p1"),
        ]
    }

    fn colocation_test_fixture() -> (Vec<MemberLayoutView>, PlacementPolicyStore) {
        let members = vec![
            layout_member(
                "us-1",
                5001,
                "region=us-east,zone=us-a,host=h1,disk=d1",
                false,
            ),
            layout_member(
                "us-2",
                5002,
                "region=us-east,zone=us-b,host=h2,disk=d2",
                false,
            ),
            layout_member(
                "eu-1",
                5003,
                "region=eu-west,zone=eu-a,host=h3,disk=d3",
                false,
            ),
            layout_member(
                "eu-2",
                5004,
                "region=eu-west,zone=eu-b,host=h4,disk=d4",
                false,
            ),
        ];
        let mut store = PlacementPolicyStore::new();
        store
            .set_database_policy(
                "prod",
                crate::cluster::placement_policy::PlacementPolicyLayer {
                    replica_regions: Some(region_set(&["us-east", "eu-west"])),
                    required_regions: Some(region_set(&["us-east", "eu-west"])),
                    min_replicas: Some(3),
                    min_regions: Some(2),
                    spread_key: Some("zone".to_owned()),
                    ..crate::cluster::placement_policy::PlacementPolicyLayer::default()
                },
            )
            .expect("invariant: db policy valid");
        store
            .set_colocate_with("prod", "ai_credit_ledger", "accounts")
            .expect("invariant: colocate ai_credit_ledger -> accounts");
        store
            .set_colocate_with("prod", "agent_vectors", "agent_memories")
            .expect("invariant: colocate agent_vectors -> agent_memories");
        (members, store)
    }

    #[test]
    fn plan_collection_placement_with_policy_colocates_accounts_and_agent_memories() {
        let (members, store) = colocation_test_fixture();
        let accounts = collection("accounts");
        let ledger = collection("ai_credit_ledger");
        let memories = collection("agent_memories");
        let vectors = collection("agent_vectors");
        let mut ownership = ShardOwnershipCatalog::new();

        let account_specs = two_range_account_specs(10, 11);
        let parent_plan = plan_collection_placement_with_policy(
            "prod",
            &accounts,
            &account_specs,
            &store,
            &ownership,
            &members,
        )
        .expect("invariant: parent accounts places cleanly");
        for entry in &parent_plan.ranges {
            ownership
                .apply_update(entry.clone())
                .expect("invariant: admit parent range");
        }

        let ledger_specs = two_range_account_specs(110, 111);
        let child_plan = plan_collection_placement_with_policy(
            "prod",
            &ledger,
            &ledger_specs,
            &store,
            &ownership,
            &members,
        )
        .expect("invariant: colocated child places cleanly");
        assert_eq!(child_plan.colocated_with, Some(accounts));
        assert_eq!(child_plan.ranges.len(), parent_plan.ranges.len());
        for (parent_range, child_range) in parent_plan.ranges.iter().zip(child_plan.ranges.iter()) {
            assert_eq!(child_range.owner(), parent_range.owner());
            assert_eq!(child_range.replicas(), parent_range.replicas());
            assert_eq!(child_range.bounds(), parent_range.bounds());
            assert_eq!(
                child_range.logical_partition_id(),
                parent_range.logical_partition_id()
            );
        }

        let mem_specs = vec![PlannedRangeSpec::new(
            RangeId::new(20),
            ShardKeyMode::Ordered,
            RangeBounds::new(
                crate::cluster::ownership::RangeBound::key(b"org:a"),
                crate::cluster::ownership::RangeBound::key(b"org:z"),
            )
            .expect("mem bounds"),
        )
        .with_logical_partition_id("org_az")];
        let mem_plan = plan_collection_placement_with_policy(
            "prod", &memories, &mem_specs, &store, &ownership, &members,
        )
        .expect("invariant: agent_memories places cleanly");
        ownership
            .apply_update(mem_plan.ranges[0].clone())
            .expect("invariant: admit agent_memories");
        let vec_specs = vec![PlannedRangeSpec::new(
            RangeId::new(200),
            ShardKeyMode::Ordered,
            mem_specs[0].bounds.clone(),
        )
        .with_logical_partition_id("org_az")];
        let vec_plan = plan_collection_placement_with_policy(
            "prod", &vectors, &vec_specs, &store, &ownership, &members,
        )
        .expect("invariant: agent_vectors colocates onto agent_memories");
        assert_eq!(vec_plan.ranges[0].owner(), mem_plan.ranges[0].owner());
        assert_eq!(vec_plan.ranges[0].replicas(), mem_plan.ranges[0].replicas());
    }

    #[test]
    fn plan_collection_placement_with_policy_rejects_colocation_drift_and_missing_parent() {
        let (members, store) = colocation_test_fixture();
        let accounts = collection("accounts");
        let ledger = collection("ai_credit_ledger");
        let account_specs = two_range_account_specs(10, 11);
        let ledger_specs = two_range_account_specs(110, 111);
        let mut ownership = ShardOwnershipCatalog::new();

        assert_eq!(
            plan_collection_placement_with_policy(
                "prod",
                &ledger,
                &ledger_specs,
                &store,
                &ownership,
                &members,
            ),
            Err(CollectionPlacementError::ColocationParentMissing {
                collection: ledger.clone(),
                parent_collection: accounts.clone(),
            })
        );

        let parent_plan = plan_collection_placement_with_policy(
            "prod",
            &accounts,
            &account_specs,
            &store,
            &ownership,
            &members,
        )
        .expect("invariant: parent accounts places cleanly");
        for entry in &parent_plan.ranges {
            ownership
                .apply_update(entry.clone())
                .expect("invariant: admit parent range");
        }

        assert_eq!(
            plan_collection_placement_with_policy(
                "prod",
                &ledger,
                &ledger_specs[..1],
                &store,
                &ownership,
                &members,
            ),
            Err(CollectionPlacementError::ColocationRangeCountMismatch {
                collection: ledger.clone(),
                parent_collection: accounts,
                expected: 2,
                actual: 1,
            })
        );

        let shifted_specs = vec![
            PlannedRangeSpec::new(
                RangeId::new(110),
                ShardKeyMode::Hash,
                RangeBounds::new(
                    crate::cluster::ownership::RangeBound::Min,
                    crate::cluster::ownership::RangeBound::key([0x10, 0x00]),
                )
                .expect("shifted0"),
            )
            .with_logical_partition_id("p0"),
            PlannedRangeSpec::new(
                RangeId::new(111),
                ShardKeyMode::Hash,
                RangeBounds::new(
                    crate::cluster::ownership::RangeBound::key([0x10, 0x00]),
                    crate::cluster::ownership::RangeBound::Max,
                )
                .expect("shifted1"),
            )
            .with_logical_partition_id("p1"),
        ];
        assert!(matches!(
            plan_collection_placement_with_policy(
                "prod",
                &ledger,
                &shifted_specs,
                &store,
                &ownership,
                &members,
            ),
            Err(CollectionPlacementError::ColocationBoundaryMismatch { range_index: 0, .. })
        ));
    }
}
