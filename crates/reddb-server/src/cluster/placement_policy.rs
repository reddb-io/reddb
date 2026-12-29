//! Hierarchical placement policy resolution and topology admission (ADR 0089).
//!
//! Placement policy follows an explicit `database -> collection -> partition`
//! hierarchy. Descendants may only narrow permitted residency regions and may
//! only strengthen durability and minimum replica count. Impossible policies
//! are rejected before any bytes move.
//!
//! This module is pure (no filesystem, clock, or network I/O) and builds
//! directly on [`super::failure_domain`].

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

use super::failure_domain::{
    select_strict_spread_mirrors, validate_collection_placement, LayoutRejection, MemberLayoutView,
    SpreadLevel,
};

const MIN_GLOBAL_STRICT_REGIONS: usize = 2;
const MIN_GLOBAL_STRICT_REPLICAS: usize = 2;

const _: () = assert!(MIN_GLOBAL_STRICT_REGIONS == 2);
const _: () = assert!(MIN_GLOBAL_STRICT_REPLICAS == 2);

/// Ordered durability floor from weakest (`Local`) to strongest (`GlobalStrict`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DurabilityFloor {
    Local,
    RemoteWal,
    RegionalQuorum,
    GlobalAsync,
    GlobalStrict,
}

impl fmt::Display for DurabilityFloor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Local => "local",
            Self::RemoteWal => "remote_wal",
            Self::RegionalQuorum => "regional_quorum",
            Self::GlobalAsync => "global_async",
            Self::GlobalStrict => "global_strict",
        })
    }
}

/// Scope level in the placement policy inheritance hierarchy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyLevel {
    Database,
    Collection,
    Partition,
}

impl fmt::Display for PolicyLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Database => "database",
            Self::Collection => "collection",
            Self::Partition => "partition",
        })
    }
}

/// Placement role constrained by a region residency allow-list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacementRole {
    Owner,
    Replica,
    Snapshot,
    Recovery,
}

impl fmt::Display for PlacementRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Owner => "owner",
            Self::Replica => "replica",
            Self::Snapshot => "snapshot",
            Self::Recovery => "recovery",
        })
    }
}

/// Partial placement policy declared at database, collection, or partition level.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementPolicyLayer {
    pub owner_regions: Option<BTreeSet<String>>,
    pub replica_regions: Option<BTreeSet<String>>,
    pub snapshot_regions: Option<BTreeSet<String>>,
    pub recovery_regions: Option<BTreeSet<String>>,
    pub preferred_home: Option<String>,
    pub fixed_home: Option<String>,
    pub min_durability: Option<DurabilityFloor>,
    pub min_replicas: Option<usize>,
    pub spread_key: Option<String>,
}

/// Fully resolved and validated placement policy after inheritance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectivePlacementPolicy {
    pub owner_regions: Option<BTreeSet<String>>,
    pub replica_regions: Option<BTreeSet<String>>,
    pub snapshot_regions: Option<BTreeSet<String>>,
    pub recovery_regions: Option<BTreeSet<String>>,
    pub preferred_home: Option<String>,
    pub fixed_home: Option<String>,
    pub min_durability: DurabilityFloor,
    pub min_replicas: usize,
    pub spread_key: Option<String>,
}

impl EffectivePlacementPolicy {
    pub fn is_owner_region_permitted(&self, region: &str) -> bool {
        let owner_ok = self
            .owner_regions
            .as_ref()
            .is_none_or(|allowed| allowed.contains(region));
        owner_ok && self.is_replica_region_permitted(region)
    }

    pub fn is_replica_region_permitted(&self, region: &str) -> bool {
        self.replica_regions
            .as_ref()
            .is_none_or(|allowed| allowed.contains(region))
    }
}

/// Deterministic, policy-compliant owner and mirror selection against live topology.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegalPlacementPlan {
    pub owner_node_id: String,
    pub owner_region: Option<String>,
    pub mirror_node_ids: Vec<String>,
    pub replica_regions_covered: BTreeSet<String>,
    pub eligible_owner_regions: BTreeSet<String>,
    pub eligible_replica_regions: BTreeSet<String>,
    pub durability: DurabilityFloor,
    pub replication_factor: usize,
}

/// Exhaustive typed rejection for invalid inheritance or impossible placement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyViolation {
    EmptyPermittedRegions {
        role: PlacementRole,
    },
    ResidencyWidening {
        level: PolicyLevel,
        role: PlacementRole,
        illegal_regions: BTreeSet<String>,
    },
    DurabilityWeakening {
        level: PolicyLevel,
        parent: DurabilityFloor,
        child: DurabilityFloor,
    },
    ReplicaCountWeakening {
        level: PolicyLevel,
        parent: usize,
        child: usize,
    },
    FixedHomeNotPermitted {
        home: String,
        allowed_owner_regions: BTreeSet<String>,
    },
    PreferredHomeNotPermitted {
        home: String,
        allowed_owner_regions: BTreeSet<String>,
    },
    FixedHomeChangedByChild {
        parent_home: String,
        child_home: String,
    },
    GlobalStrictRequiresMultipleRegions {
        available_regions: BTreeSet<String>,
    },
    ImpossibleAgainstTopology {
        reason: String,
    },
}

impl fmt::Display for PolicyViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyPermittedRegions { role } => {
                write!(f, "permitted {role} regions set must not be empty")
            }
            Self::ResidencyWidening {
                level,
                role,
                illegal_regions,
            } => write!(
                f,
                "{level} policy widens permitted {role} regions: [{}]",
                join_regions(illegal_regions)
            ),
            Self::DurabilityWeakening {
                level,
                parent,
                child,
            } => write!(f, "{level} weakens durability from {parent} to {child}"),
            Self::ReplicaCountWeakening {
                level,
                parent,
                child,
            } => write!(f, "{level} weakens min_replicas from {parent} to {child}"),
            Self::FixedHomeNotPermitted {
                home,
                allowed_owner_regions,
            } => write!(
                f,
                "fixed_home {home:?} not in allowed owner regions [{}]",
                join_regions(allowed_owner_regions)
            ),
            Self::PreferredHomeNotPermitted {
                home,
                allowed_owner_regions,
            } => write!(
                f,
                "preferred_home {home:?} not in allowed owner regions [{}]",
                join_regions(allowed_owner_regions)
            ),
            Self::FixedHomeChangedByChild {
                parent_home,
                child_home,
            } => write!(
                f,
                "child cannot change fixed_home from {parent_home:?} to {child_home:?}"
            ),
            Self::GlobalStrictRequiresMultipleRegions { available_regions } => write!(
                f,
                "global_strict requires >= {MIN_GLOBAL_STRICT_REGIONS} replica regions \
                 with active durable data members; available: [{}]",
                join_regions(available_regions)
            ),
            Self::ImpossibleAgainstTopology { reason } => {
                write!(f, "placement policy impossible against topology: {reason}")
            }
        }
    }
}

impl std::error::Error for PolicyViolation {}

/// Resolve `database -> collection -> partition` layers into an
/// [`EffectivePlacementPolicy`].
///
/// Descendants may only narrow region residency (`child <= parent`) and may
/// only strengthen durability (`child >= parent`) and `min_replicas`
/// (`child >= parent`). Constraints are never silently dropped or weakened.
pub fn resolve_effective_policy(
    database: &PlacementPolicyLayer,
    collection: Option<&PlacementPolicyLayer>,
    partition: Option<&PlacementPolicyLayer>,
) -> Result<EffectivePlacementPolicy, PolicyViolation> {
    let mut state = PolicyAccumulator::default();
    state.apply_layer(PolicyLevel::Database, database)?;
    if let Some(layer) = collection {
        state.apply_layer(PolicyLevel::Collection, layer)?;
    }
    if let Some(layer) = partition {
        state.apply_layer(PolicyLevel::Partition, layer)?;
    }
    state.finalize()
}

/// Validate an [`EffectivePlacementPolicy`] against live cluster member views
/// and return a deterministic [`LegalPlacementPlan`].
///
/// Fails closed before any bytes move when witnesses, draining/inactive nodes,
/// missing spread domains, or insufficient regions for `GlobalStrict` make the
/// policy impossible.
pub fn validate_policy_against_topology(
    policy: &EffectivePlacementPolicy,
    members: &[MemberLayoutView],
) -> Result<LegalPlacementPlan, PolicyViolation> {
    if policy.min_replicas == 0 {
        return Err(impossible("min_replicas must be >= 1"));
    }
    if policy.min_durability == DurabilityFloor::GlobalStrict
        && policy.min_replicas < MIN_GLOBAL_STRICT_REPLICAS
    {
        return Err(impossible(format!(
            "global_strict requires min_replicas >= {MIN_GLOBAL_STRICT_REPLICAS}, got {}",
            policy.min_replicas
        )));
    }
    ensure_unique_node_ids(members)?;

    let replica_pool: Vec<&MemberLayoutView> = members
        .iter()
        .filter(|m| m.is_active_data_member() && region_matches(m, policy.replica_regions.as_ref()))
        .collect();
    let eligible_replica_regions = collect_member_regions(&replica_pool);
    if policy.min_durability == DurabilityFloor::GlobalStrict
        && eligible_replica_regions.len() < MIN_GLOBAL_STRICT_REGIONS
    {
        return Err(PolicyViolation::GlobalStrictRequiresMultipleRegions {
            available_regions: eligible_replica_regions,
        });
    }
    validate_recovery_members(policy, members)?;

    let owner_pool: Vec<&MemberLayoutView> = replica_pool
        .iter()
        .copied()
        .filter(|m| region_matches(m, policy.owner_regions.as_ref()))
        .collect();
    if owner_pool.is_empty() {
        return Err(impossible(describe_empty_owner_pool(policy)));
    }
    let eligible_owner_regions = collect_member_regions(&owner_pool);
    if let Some(fixed_home) = policy.fixed_home.as_deref() {
        if !eligible_owner_regions.contains(fixed_home) {
            return Err(impossible(format!(
                "fixed_home {fixed_home:?} has no active non-witness, non-draining data members"
            )));
        }
    }

    validate_collection_placement(
        members,
        policy.min_replicas,
        policy.spread_key.as_deref(),
        policy.replica_regions.as_ref(),
    )
    .map_err(layout_rejection_to_violation)?;

    select_legal_plan(
        policy,
        members,
        &owner_pool,
        &replica_pool,
        eligible_owner_regions,
        eligible_replica_regions,
    )
}

#[derive(Default)]
struct PolicyAccumulator {
    owner_regions: Option<BTreeSet<String>>,
    replica_regions: Option<BTreeSet<String>>,
    snapshot_regions: Option<BTreeSet<String>>,
    recovery_regions: Option<BTreeSet<String>>,
    preferred_home: Option<String>,
    fixed_home: Option<String>,
    min_durability: Option<DurabilityFloor>,
    min_replicas: Option<usize>,
    spread_key: Option<String>,
}

impl PolicyAccumulator {
    fn apply_layer(
        &mut self,
        level: PolicyLevel,
        layer: &PlacementPolicyLayer,
    ) -> Result<(), PolicyViolation> {
        self.owner_regions = merge_regions(
            level,
            PlacementRole::Owner,
            self.owner_regions.as_ref(),
            layer.owner_regions.as_ref(),
        )?;
        self.replica_regions = merge_regions(
            level,
            PlacementRole::Replica,
            self.replica_regions.as_ref(),
            layer.replica_regions.as_ref(),
        )?;
        self.snapshot_regions = merge_regions(
            level,
            PlacementRole::Snapshot,
            self.snapshot_regions.as_ref(),
            layer.snapshot_regions.as_ref(),
        )?;
        self.recovery_regions = merge_regions(
            level,
            PlacementRole::Recovery,
            self.recovery_regions.as_ref(),
            layer.recovery_regions.as_ref(),
        )?;
        if let Some(child) = layer.min_durability {
            if let Some(parent) = self.min_durability {
                if child < parent {
                    return Err(PolicyViolation::DurabilityWeakening {
                        level,
                        parent,
                        child,
                    });
                }
            }
            self.min_durability = Some(child);
        }
        if let Some(child) = layer.min_replicas {
            if child == 0 {
                return Err(impossible(format!(
                    "{level} policy requires min_replicas >= 1"
                )));
            }
            if let Some(parent) = self.min_replicas {
                if child < parent {
                    return Err(PolicyViolation::ReplicaCountWeakening {
                        level,
                        parent,
                        child,
                    });
                }
            }
            self.min_replicas = Some(child);
        }
        self.apply_homes_and_spread(level, layer)
    }

    fn apply_homes_and_spread(
        &mut self,
        level: PolicyLevel,
        layer: &PlacementPolicyLayer,
    ) -> Result<(), PolicyViolation> {
        if let Some(raw_fixed) = layer.fixed_home.as_deref() {
            let child_home = validate_region_label(level, PlacementRole::Owner, raw_fixed)?;
            if let Some(parent_home) = self.fixed_home.as_deref() {
                if parent_home != child_home {
                    return Err(PolicyViolation::FixedHomeChangedByChild {
                        parent_home: parent_home.to_owned(),
                        child_home,
                    });
                }
            } else {
                self.fixed_home = Some(child_home);
            }
        }
        if let Some(raw_preferred) = layer.preferred_home.as_deref() {
            self.preferred_home = Some(validate_region_label(
                level,
                PlacementRole::Owner,
                raw_preferred,
            )?);
        }
        if let Some(raw_spread) = layer.spread_key.as_deref() {
            let parsed = SpreadLevel::parse(raw_spread).map_err(|_| {
                impossible(format!("{level} has invalid spread_key {raw_spread:?}"))
            })?;
            self.spread_key = Some(parsed.as_key().to_owned());
        }
        Ok(())
    }

    fn finalize(self) -> Result<EffectivePlacementPolicy, PolicyViolation> {
        let min_durability = self.min_durability.unwrap_or(DurabilityFloor::Local);
        let min_replicas = match self.min_replicas {
            Some(count)
                if min_durability == DurabilityFloor::GlobalStrict
                    && count < MIN_GLOBAL_STRICT_REPLICAS =>
            {
                return Err(impossible(format!(
                    "global_strict requires min_replicas >= \
                     {MIN_GLOBAL_STRICT_REPLICAS}, got {count}"
                )));
            }
            Some(count) => count,
            None if min_durability == DurabilityFloor::GlobalStrict => MIN_GLOBAL_STRICT_REPLICAS,
            None => 1,
        };
        if min_durability == DurabilityFloor::GlobalStrict {
            if let Some(replicas) = self.replica_regions.as_ref() {
                if replicas.len() < MIN_GLOBAL_STRICT_REGIONS {
                    return Err(PolicyViolation::GlobalStrictRequiresMultipleRegions {
                        available_regions: replicas.clone(),
                    });
                }
            }
        }
        let allowed_owner = intersect_owner_and_replica_regions(
            self.owner_regions.as_ref(),
            self.replica_regions.as_ref(),
        )?;
        if let Some(allowed) = allowed_owner.as_ref() {
            if let Some(home) = self.fixed_home.as_ref() {
                if !allowed.contains(home) {
                    return Err(PolicyViolation::FixedHomeNotPermitted {
                        home: home.clone(),
                        allowed_owner_regions: allowed.clone(),
                    });
                }
            }
            if let Some(home) = self.preferred_home.as_ref() {
                if !allowed.contains(home) {
                    return Err(PolicyViolation::PreferredHomeNotPermitted {
                        home: home.clone(),
                        allowed_owner_regions: allowed.clone(),
                    });
                }
            }
        }
        Ok(EffectivePlacementPolicy {
            owner_regions: self.owner_regions,
            replica_regions: self.replica_regions,
            snapshot_regions: self.snapshot_regions,
            recovery_regions: self.recovery_regions,
            preferred_home: self.preferred_home,
            fixed_home: self.fixed_home,
            min_durability,
            min_replicas,
            spread_key: self.spread_key,
        })
    }
}

fn select_legal_plan(
    policy: &EffectivePlacementPolicy,
    all_members: &[MemberLayoutView],
    owner_pool: &[&MemberLayoutView],
    replica_pool: &[&MemberLayoutView],
    eligible_owner_regions: BTreeSet<String>,
    eligible_replica_regions: BTreeSet<String>,
) -> Result<LegalPlacementPlan, PolicyViolation> {
    let ordered_owners = order_owner_candidates(owner_pool, &eligible_owner_regions, policy);
    let mut last_failure = String::from("no legal owner and mirror assignment found");
    for owner in ordered_owners {
        match plan_mirrors_for_owner(owner, all_members, replica_pool, policy) {
            Ok((mirror_node_ids, replica_regions_covered)) => {
                assert_eq!(
                    mirror_node_ids.len() + 1,
                    policy.min_replicas,
                    "invariant: total placed copies must equal min_replicas"
                );
                if policy.min_durability == DurabilityFloor::GlobalStrict {
                    assert!(
                        replica_regions_covered.len() >= MIN_GLOBAL_STRICT_REGIONS,
                        "invariant: global_strict placement must span >= 2 regions"
                    );
                }
                return Ok(LegalPlacementPlan {
                    owner_node_id: owner.node_id.clone(),
                    owner_region: owner.failure_domains.region().map(ToOwned::to_owned),
                    mirror_node_ids,
                    replica_regions_covered,
                    eligible_owner_regions,
                    eligible_replica_regions,
                    durability: policy.min_durability,
                    replication_factor: policy.min_replicas,
                });
            }
            Err(reason) => last_failure = reason,
        }
    }
    Err(impossible(last_failure))
}

fn merge_regions(
    level: PolicyLevel,
    role: PlacementRole,
    parent: Option<&BTreeSet<String>>,
    child: Option<&BTreeSet<String>>,
) -> Result<Option<BTreeSet<String>>, PolicyViolation> {
    let Some(raw_child) = child else {
        return Ok(parent.cloned());
    };
    if raw_child.is_empty() {
        return Err(PolicyViolation::EmptyPermittedRegions { role });
    }
    let mut normalized = BTreeSet::new();
    for region in raw_child {
        normalized.insert(validate_region_label(level, role, region)?);
    }
    if let Some(parent_set) = parent {
        let illegal_regions: BTreeSet<String> =
            normalized.difference(parent_set).cloned().collect();
        if !illegal_regions.is_empty() {
            return Err(PolicyViolation::ResidencyWidening {
                level,
                role,
                illegal_regions,
            });
        }
    }
    Ok(Some(normalized))
}

fn validate_region_label(
    level: PolicyLevel,
    role: PlacementRole,
    raw: &str,
) -> Result<String, PolicyViolation> {
    let trimmed = raw.trim();
    let valid = !trimmed.is_empty()
        && trimmed
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'));
    if !valid {
        return Err(impossible(format!(
            "{level} policy specifies invalid {role} region {raw:?}"
        )));
    }
    Ok(trimmed.to_owned())
}

fn intersect_owner_and_replica_regions(
    owner_regions: Option<&BTreeSet<String>>,
    replica_regions: Option<&BTreeSet<String>>,
) -> Result<Option<BTreeSet<String>>, PolicyViolation> {
    match (owner_regions, replica_regions) {
        (Some(owners), Some(replicas)) => {
            let intersection: BTreeSet<String> = owners.intersection(replicas).cloned().collect();
            if intersection.is_empty() {
                return Err(impossible(format!(
                    "owner regions [{}] do not intersect replica regions [{}]",
                    join_regions(owners),
                    join_regions(replicas)
                )));
            }
            Ok(Some(intersection))
        }
        (Some(owners), None) => Ok(Some(owners.clone())),
        (None, Some(replicas)) => Ok(Some(replicas.clone())),
        (None, None) => Ok(None),
    }
}

fn ensure_unique_node_ids(members: &[MemberLayoutView]) -> Result<(), PolicyViolation> {
    let mut seen = BTreeSet::new();
    for member in members {
        if !seen.insert(member.node_id.as_str()) {
            return Err(impossible(format!(
                "duplicate node_id {:?}",
                member.node_id
            )));
        }
    }
    Ok(())
}

fn validate_recovery_members(
    policy: &EffectivePlacementPolicy,
    members: &[MemberLayoutView],
) -> Result<(), PolicyViolation> {
    let Some(allowed) = policy.recovery_regions.as_ref() else {
        return Ok(());
    };
    let has_member = members
        .iter()
        .any(|m| m.is_active_data_member() && region_matches(m, Some(allowed)));
    if !has_member {
        return Err(impossible(format!(
            "no active data members in recovery regions [{}]",
            join_regions(allowed)
        )));
    }
    Ok(())
}

fn region_matches(member: &MemberLayoutView, allowed: Option<&BTreeSet<String>>) -> bool {
    match allowed {
        None => true,
        Some(set) => member
            .failure_domains
            .region()
            .is_some_and(|region| set.contains(region)),
    }
}

fn collect_member_regions(members: &[&MemberLayoutView]) -> BTreeSet<String> {
    members
        .iter()
        .filter_map(|m| m.failure_domains.region().map(ToOwned::to_owned))
        .collect()
}

fn describe_empty_owner_pool(policy: &EffectivePlacementPolicy) -> String {
    match policy.owner_regions.as_ref() {
        Some(allowed) => format!(
            "no active non-witness, non-draining data members in owner regions [{}]",
            join_regions(allowed)
        ),
        None => String::from("no active non-witness, non-draining data members available"),
    }
}

fn order_owner_candidates<'a>(
    owner_pool: &[&'a MemberLayoutView],
    eligible_owner_regions: &BTreeSet<String>,
    policy: &EffectivePlacementPolicy,
) -> Vec<&'a MemberLayoutView> {
    if let Some(fixed) = policy.fixed_home.as_deref() {
        let mut pinned: Vec<&'a MemberLayoutView> = owner_pool
            .iter()
            .copied()
            .filter(|m| m.failure_domains.region() == Some(fixed))
            .collect();
        pinned.sort_by(|l, r| l.node_id.cmp(&r.node_id));
        return pinned;
    }

    let mut region_order: Vec<&str> = Vec::with_capacity(eligible_owner_regions.len());
    if let Some(preferred) = policy.preferred_home.as_deref() {
        if eligible_owner_regions.contains(preferred) {
            region_order.push(preferred);
        }
    }
    for region in eligible_owner_regions {
        if !region_order.contains(&region.as_str()) {
            region_order.push(region.as_str());
        }
    }

    let mut ordered: Vec<&'a MemberLayoutView> = Vec::with_capacity(owner_pool.len());
    for region in region_order {
        let mut group: Vec<&'a MemberLayoutView> = owner_pool
            .iter()
            .copied()
            .filter(|m| m.failure_domains.region() == Some(region))
            .collect();
        group.sort_by(|l, r| l.node_id.cmp(&r.node_id));
        ordered.extend(group);
    }
    let mut unlabeled: Vec<&'a MemberLayoutView> = owner_pool
        .iter()
        .copied()
        .filter(|m| m.failure_domains.region().is_none())
        .collect();
    unlabeled.sort_by(|l, r| l.node_id.cmp(&r.node_id));
    ordered.extend(unlabeled);
    ordered
}

fn plan_mirrors_for_owner(
    owner: &MemberLayoutView,
    all_members: &[MemberLayoutView],
    replica_pool: &[&MemberLayoutView],
    policy: &EffectivePlacementPolicy,
) -> Result<(Vec<String>, BTreeSet<String>), String> {
    let by_id: BTreeMap<&str, &MemberLayoutView> = replica_pool
        .iter()
        .copied()
        .map(|m| (m.node_id.as_str(), m))
        .collect();
    let strict_mirrors = select_strict_spread_mirrors(
        &owner.node_id,
        all_members,
        policy.min_replicas,
        policy.spread_key.as_deref(),
        policy.replica_regions.as_ref(),
    )
    .map_err(|rejection| rejection.to_string())?;

    let covered = covered_regions(owner, &strict_mirrors, &by_id);
    if policy.min_durability != DurabilityFloor::GlobalStrict
        || covered.len() >= MIN_GLOBAL_STRICT_REGIONS
    {
        return Ok((strict_mirrors, covered));
    }

    let global_mirrors = select_global_strict_mirrors(
        owner,
        replica_pool,
        policy.min_replicas,
        policy.spread_key.as_deref(),
    )?;
    let global_covered = covered_regions(owner, &global_mirrors, &by_id);
    if global_covered.len() < MIN_GLOBAL_STRICT_REGIONS {
        return Err(String::from("global_strict could not cover >= 2 regions"));
    }
    Ok((global_mirrors, global_covered))
}

fn covered_regions(
    owner: &MemberLayoutView,
    mirror_ids: &[String],
    by_id: &BTreeMap<&str, &MemberLayoutView>,
) -> BTreeSet<String> {
    let mut regions: BTreeSet<String> = owner
        .failure_domains
        .region()
        .map(ToOwned::to_owned)
        .into_iter()
        .collect();
    for id in mirror_ids {
        if let Some(region) = by_id
            .get(id.as_str())
            .and_then(|m| m.failure_domains.region())
        {
            regions.insert(region.to_owned());
        }
    }
    regions
}

fn select_global_strict_mirrors(
    owner: &MemberLayoutView,
    replica_pool: &[&MemberLayoutView],
    replication_factor: usize,
    spread_key: Option<&str>,
) -> Result<Vec<String>, String> {
    let Some(owner_region) = owner.failure_domains.region() else {
        return Err(format!(
            "owner {:?} lacks region for global_strict",
            owner.node_id
        ));
    };
    let needed = replication_factor
        .checked_sub(1)
        .expect("invariant: global_strict replication_factor >= 2");
    let mut candidates: Vec<&MemberLayoutView> = replica_pool
        .iter()
        .copied()
        .filter(|m| m.node_id != owner.node_id)
        .collect();
    candidates.sort_by(|l, r| l.node_id.cmp(&r.node_id));

    let mut chosen_ids: BTreeSet<&str> = BTreeSet::from([owner.node_id.as_str()]);
    let mut used_spread: BTreeSet<&str> = spread_key
        .map(|k| {
            owner
                .failure_domains
                .domain_value(k)
                .expect("invariant: owner spread verified")
        })
        .into_iter()
        .collect();
    let mut used_hosts: BTreeSet<&str> = owner.failure_domains.host().into_iter().collect();
    let mut used_disks: BTreeSet<&str> = owner.failure_domains.disk().into_iter().collect();
    let mut chosen = Vec::with_capacity(needed);

    for step in 0..needed {
        let exclude = (step == 0).then_some(owner_region);
        let selected = candidates
            .iter()
            .copied()
            .filter(|c| !chosen_ids.contains(c.node_id.as_str()))
            .filter(|c| {
                exclude.is_none_or(|ex| c.failure_domains.region().is_some_and(|r| r != ex))
            })
            .filter(|c| {
                spread_key.is_none_or(|k| {
                    let dom = c
                        .failure_domains
                        .domain_value(k)
                        .expect("invariant: spread label");
                    !used_spread.contains(dom)
                })
            })
            .min_by_key(|c| {
                let h = u8::from(
                    c.failure_domains
                        .host()
                        .is_some_and(|v| used_hosts.contains(v)),
                );
                let d = u8::from(
                    c.failure_domains
                        .disk()
                        .is_some_and(|v| used_disks.contains(v)),
                );
                h * 2 + d
            })
            .ok_or_else(|| {
                format!("cannot satisfy global_strict mirrors outside {owner_region:?}")
            })?;

        chosen_ids.insert(selected.node_id.as_str());
        chosen.push(selected.node_id.clone());
        if let Some(k) = spread_key {
            let dom = selected
                .failure_domains
                .domain_value(k)
                .expect("invariant: spread label");
            assert!(
                used_spread.insert(dom),
                "invariant: spread_key domain must be distinct"
            );
        }
        if let Some(h) = selected.failure_domains.host() {
            used_hosts.insert(h);
        }
        if let Some(d) = selected.failure_domains.disk() {
            used_disks.insert(d);
        }
    }
    Ok(chosen)
}

fn impossible(reason: impl Into<String>) -> PolicyViolation {
    PolicyViolation::ImpossibleAgainstTopology {
        reason: reason.into(),
    }
}

fn layout_rejection_to_violation(rejection: LayoutRejection) -> PolicyViolation {
    impossible(rejection.to_string())
}

fn join_regions(regions: &BTreeSet<String>) -> String {
    regions.iter().cloned().collect::<Vec<_>>().join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::failure_domain::FailureDomainMap;

    fn regions(list: &[&str]) -> BTreeSet<String> {
        list.iter().map(|r| (*r).to_owned()).collect()
    }

    fn member(node_id: &str, port: u16, spec: &str, is_witness: bool) -> MemberLayoutView {
        MemberLayoutView {
            node_id: node_id.to_owned(),
            is_witness,
            is_voter: true,
            is_active: true,
            is_draining: false,
            grpc_addr: format!("10.0.0.1:{port}"),
            failure_domains: FailureDomainMap::parse_member_spec(spec)
                .expect("invariant: valid test failure domain spec"),
        }
    }

    fn layer(
        owner: Option<&[&str]>,
        replica: Option<&[&str]>,
        durability: Option<DurabilityFloor>,
        min_replicas: Option<usize>,
    ) -> PlacementPolicyLayer {
        PlacementPolicyLayer {
            owner_regions: owner.map(regions),
            replica_regions: replica.map(regions),
            min_durability: durability,
            min_replicas,
            ..PlacementPolicyLayer::default()
        }
    }

    #[test]
    fn durability_floor_ordering_matches_adr0089() {
        assert!(DurabilityFloor::Local < DurabilityFloor::RemoteWal);
        assert!(DurabilityFloor::RemoteWal < DurabilityFloor::RegionalQuorum);
        assert!(DurabilityFloor::RegionalQuorum < DurabilityFloor::GlobalAsync);
        assert!(DurabilityFloor::GlobalAsync < DurabilityFloor::GlobalStrict);
    }

    #[test]
    fn resolve_policy_allows_narrowing_and_strengthening_across_hierarchy() {
        let mut db = layer(
            Some(&["us-east", "eu-west", "ap-south"]),
            Some(&["us-east", "eu-west", "ap-south"]),
            Some(DurabilityFloor::RegionalQuorum),
            Some(2),
        );
        db.snapshot_regions = Some(regions(&["us-east", "eu-west"]));
        db.recovery_regions = Some(regions(&["us-east", "eu-west"]));
        db.preferred_home = Some("us-east".to_owned());
        db.spread_key = Some("zone".to_owned());

        let mut coll = layer(
            Some(&["us-east", "eu-west"]),
            Some(&["us-east", "eu-west"]),
            Some(DurabilityFloor::GlobalAsync),
            Some(3),
        );
        coll.recovery_regions = Some(regions(&["eu-west"]));
        coll.preferred_home = Some("eu-west".to_owned());

        let mut part = layer(
            Some(&["eu-west"]),
            None,
            Some(DurabilityFloor::GlobalStrict),
            Some(3),
        );
        part.snapshot_regions = Some(regions(&["eu-west"]));
        part.fixed_home = Some("eu-west".to_owned());

        let eff = resolve_effective_policy(&db, Some(&coll), Some(&part))
            .expect("invariant: valid narrowing and strengthening succeeds");
        assert_eq!(eff.owner_regions, Some(regions(&["eu-west"])));
        assert_eq!(eff.replica_regions, Some(regions(&["us-east", "eu-west"])));
        assert_eq!(eff.snapshot_regions, Some(regions(&["eu-west"])));
        assert_eq!(eff.recovery_regions, Some(regions(&["eu-west"])));
        assert_eq!(eff.fixed_home.as_deref(), Some("eu-west"));
        assert_eq!(eff.min_durability, DurabilityFloor::GlobalStrict);
        assert_eq!(eff.min_replicas, 3);
        assert_eq!(eff.spread_key.as_deref(), Some("zone"));
        assert!(eff.is_owner_region_permitted("eu-west"));
        assert!(!eff.is_owner_region_permitted("us-east"));
        assert!(eff.is_replica_region_permitted("us-east"));
    }

    #[test]
    fn resolve_policy_rejects_widening_weakening_and_home_violations() {
        let mut base = layer(
            Some(&["eu-west", "eu-central"]),
            Some(&["eu-west", "eu-central"]),
            Some(DurabilityFloor::RegionalQuorum),
            Some(3),
        );
        base.fixed_home = Some("eu-west".to_owned());

        assert_eq!(
            resolve_effective_policy(&layer(Some(&[]), None, None, None), None, None),
            Err(PolicyViolation::EmptyPermittedRegions {
                role: PlacementRole::Owner,
            })
        );
        assert_eq!(
            resolve_effective_policy(
                &base,
                Some(&layer(Some(&["eu-west", "us-east"]), None, None, None)),
                None,
            ),
            Err(PolicyViolation::ResidencyWidening {
                level: PolicyLevel::Collection,
                role: PlacementRole::Owner,
                illegal_regions: regions(&["us-east"]),
            })
        );
        assert_eq!(
            resolve_effective_policy(
                &base,
                None,
                Some(&layer(None, Some(&["eu-west", "ap-south"]), None, None)),
            ),
            Err(PolicyViolation::ResidencyWidening {
                level: PolicyLevel::Partition,
                role: PlacementRole::Replica,
                illegal_regions: regions(&["ap-south"]),
            })
        );
        assert_eq!(
            resolve_effective_policy(
                &base,
                Some(&layer(None, None, Some(DurabilityFloor::RemoteWal), None)),
                None,
            ),
            Err(PolicyViolation::DurabilityWeakening {
                level: PolicyLevel::Collection,
                parent: DurabilityFloor::RegionalQuorum,
                child: DurabilityFloor::RemoteWal,
            })
        );
        assert_eq!(
            resolve_effective_policy(&base, Some(&layer(None, None, None, Some(2))), None),
            Err(PolicyViolation::ReplicaCountWeakening {
                level: PolicyLevel::Collection,
                parent: 3,
                child: 2,
            })
        );

        let moved_fixed = PlacementPolicyLayer {
            fixed_home: Some("eu-central".to_owned()),
            ..PlacementPolicyLayer::default()
        };
        assert_eq!(
            resolve_effective_policy(&base, Some(&moved_fixed), None),
            Err(PolicyViolation::FixedHomeChangedByChild {
                parent_home: "eu-west".to_owned(),
                child_home: "eu-central".to_owned(),
            })
        );

        let mut bad_fixed = layer(Some(&["eu-west"]), None, None, None);
        bad_fixed.fixed_home = Some("us-east".to_owned());
        assert_eq!(
            resolve_effective_policy(&bad_fixed, None, None),
            Err(PolicyViolation::FixedHomeNotPermitted {
                home: "us-east".to_owned(),
                allowed_owner_regions: regions(&["eu-west"]),
            })
        );

        let mut bad_pref = layer(Some(&["eu-west"]), None, None, None);
        bad_pref.preferred_home = Some("us-east".to_owned());
        assert_eq!(
            resolve_effective_policy(&bad_pref, None, None),
            Err(PolicyViolation::PreferredHomeNotPermitted {
                home: "us-east".to_owned(),
                allowed_owner_regions: regions(&["eu-west"]),
            })
        );

        let single_strict = layer(
            None,
            Some(&["eu-west"]),
            Some(DurabilityFloor::GlobalStrict),
            Some(3),
        );
        assert_eq!(
            resolve_effective_policy(&single_strict, None, None),
            Err(PolicyViolation::GlobalStrictRequiresMultipleRegions {
                available_regions: regions(&["eu-west"]),
            })
        );
    }

    #[test]
    fn validate_topology_enforces_global_strict_witness_drain_and_home_rules() {
        let mut draining = member("zz-drain", 5005, "region=eu-west,zone=eu-b,host=h5", false);
        draining.is_draining = true;

        // aa-* sort before zz-1 so the GlobalStrict remote-mirror path is exercised.
        let members = [
            member(
                "aa-1",
                5001,
                "region=us-east,zone=us-a,host=h1,disk=d1",
                false,
            ),
            member(
                "aa-2",
                5002,
                "region=us-east,zone=us-b,host=h2,disk=d2",
                false,
            ),
            member(
                "aa-3",
                5003,
                "region=us-east,zone=us-c,host=h3,disk=d3",
                false,
            ),
            member(
                "zz-1",
                5004,
                "region=eu-west,zone=eu-a,host=h4,disk=d4",
                false,
            ),
            draining,
            member(
                "ap-w",
                5006,
                "region=ap-south,zone=ap-a,host=h6,disk=d6",
                true,
            ),
        ];

        let mut strict_layer = layer(
            Some(&["us-east", "eu-west"]),
            Some(&["us-east", "eu-west"]),
            Some(DurabilityFloor::GlobalStrict),
            Some(3),
        );
        strict_layer.preferred_home = Some("us-east".to_owned());
        strict_layer.spread_key = Some("zone".to_owned());
        let strict = resolve_effective_policy(&strict_layer, None, None)
            .expect("invariant: strict resolves");

        let plan = validate_policy_against_topology(&strict, &members)
            .expect("invariant: strict succeeds across us-east and eu-west");
        assert_eq!(plan.owner_node_id, "aa-1");
        assert!(plan.mirror_node_ids.iter().any(|id| id == "zz-1"));
        assert!(!plan.mirror_node_ids.iter().any(|id| id == "zz-drain"));
        assert!(!plan.mirror_node_ids.iter().any(|id| id == "ap-w"));
        assert_eq!(
            plan.replica_regions_covered,
            regions(&["us-east", "eu-west"])
        );

        // Witness-only region cannot satisfy owner_regions or GlobalStrict second region.
        let witness_owner =
            resolve_effective_policy(&layer(Some(&["ap-south"]), None, None, Some(1)), None, None)
                .expect("invariant: policy resolves");
        assert!(matches!(
            validate_policy_against_topology(&witness_owner, &members),
            Err(PolicyViolation::ImpossibleAgainstTopology { .. })
        ));
        let witness_strict = resolve_effective_policy(
            &layer(
                Some(&["us-east"]),
                Some(&["us-east", "ap-south"]),
                Some(DurabilityFloor::GlobalStrict),
                Some(2),
            ),
            None,
            None,
        )
        .expect("invariant: resolves statically");
        assert_eq!(
            validate_policy_against_topology(&witness_strict, &members),
            Err(PolicyViolation::GlobalStrictRequiresMultipleRegions {
                available_regions: regions(&["us-east"]),
            })
        );

        // Preferred home falls back to legal active owner; fixed_home fails closed.
        let mut pref = layer(
            Some(&["ap-south", "eu-west"]),
            Some(&["ap-south", "eu-west"]),
            None,
            Some(1),
        );
        pref.preferred_home = Some("ap-south".to_owned());
        let fallback = validate_policy_against_topology(
            &resolve_effective_policy(&pref, None, None).expect("invariant: resolves"),
            &members,
        )
        .expect("invariant: falls back to eu-west");
        assert_eq!(fallback.owner_region.as_deref(), Some("eu-west"));

        let mut pinned = layer(
            Some(&["ap-south", "eu-west"]),
            Some(&["ap-south", "eu-west"]),
            None,
            Some(1),
        );
        pinned.fixed_home = Some("ap-south".to_owned());
        assert!(matches!(
            validate_policy_against_topology(
                &resolve_effective_policy(&pinned, None, None).expect("invariant: resolves"),
                &members,
            ),
            Err(PolicyViolation::ImpossibleAgainstTopology { .. })
        ));
    }

    #[test]
    fn placement_policy_rejects_impossible_placement_after_region_kill() {
        let mut members = [
            member(
                "us-1",
                5001,
                "region=us-east,zone=us-a,host=h1,disk=d1",
                false,
            ),
            member(
                "us-2",
                5002,
                "region=us-east,zone=us-b,host=h2,disk=d2",
                false,
            ),
            member(
                "us-3",
                5003,
                "region=us-east,zone=us-c,host=h3,disk=d3",
                false,
            ),
            member(
                "eu-1",
                5004,
                "region=eu-west,zone=eu-a,host=h4,disk=d4",
                false,
            ),
            member(
                "eu-2",
                5005,
                "region=eu-west,zone=eu-b,host=h5,disk=d5",
                false,
            ),
            member(
                "ap-w",
                5006,
                "region=ap-south,zone=ap-a,host=h6,disk=d6",
                true,
            ),
        ];

        let mut strict_layer = layer(
            Some(&["us-east", "eu-west"]),
            Some(&["us-east", "eu-west", "ap-south"]),
            Some(DurabilityFloor::GlobalStrict),
            Some(3),
        );
        strict_layer.preferred_home = Some("us-east".to_owned());
        strict_layer.spread_key = Some("zone".to_owned());
        let global_strict = resolve_effective_policy(&strict_layer, None, None)
            .expect("invariant: global_strict resolves");

        let mut eu_layer = layer(
            Some(&["eu-west"]),
            Some(&["eu-west", "us-east"]),
            Some(DurabilityFloor::RegionalQuorum),
            Some(2),
        );
        eu_layer.fixed_home = Some("eu-west".to_owned());
        let eu_pinned =
            resolve_effective_policy(&eu_layer, None, None).expect("invariant: eu_pinned resolves");

        assert_eq!(
            validate_policy_against_topology(&global_strict, &members)
                .expect("invariant: valid before region kill")
                .replica_regions_covered,
            regions(&["us-east", "eu-west"])
        );
        assert_eq!(
            validate_policy_against_topology(&eu_pinned, &members)
                .expect("invariant: valid before region kill")
                .owner_region
                .as_deref(),
            Some("eu-west")
        );

        // Kill all replicas in eu-west; witness in ap-south + 3 us-east nodes fail closed.
        for node in &mut members {
            if node.failure_domains.region() == Some("eu-west") {
                node.is_active = false;
            }
        }
        assert_eq!(
            validate_policy_against_topology(&global_strict, &members),
            Err(PolicyViolation::GlobalStrictRequiresMultipleRegions {
                available_regions: regions(&["us-east"]),
            })
        );
        assert!(matches!(
            validate_policy_against_topology(&eu_pinned, &members),
            Err(PolicyViolation::ImpossibleAgainstTopology { .. })
        ));
    }
}
