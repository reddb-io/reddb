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

/// Canonical JSON persistence schema version for [`PlacementPolicyStore`].
pub const POLICY_STORE_SCHEMA_VERSION: u32 = 1;

const _: () = assert!(MIN_GLOBAL_STRICT_REGIONS == 2);
const _: () = assert!(MIN_GLOBAL_STRICT_REPLICAS == 2);
const _: () = assert!(POLICY_STORE_SCHEMA_VERSION == 1);

fn default_min_regions() -> usize {
    1
}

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
    #[serde(default)]
    pub required_regions: Option<BTreeSet<String>>,
    #[serde(default)]
    pub preferred_regions: Option<Vec<String>>,
    pub preferred_home: Option<String>,
    pub fixed_home: Option<String>,
    pub min_durability: Option<DurabilityFloor>,
    pub min_replicas: Option<usize>,
    #[serde(default)]
    pub min_regions: Option<usize>,
    pub spread_key: Option<String>,
}

/// Fully resolved and validated placement policy after inheritance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectivePlacementPolicy {
    pub owner_regions: Option<BTreeSet<String>>,
    pub replica_regions: Option<BTreeSet<String>>,
    pub snapshot_regions: Option<BTreeSet<String>>,
    pub recovery_regions: Option<BTreeSet<String>>,
    #[serde(default)]
    pub required_regions: Option<BTreeSet<String>>,
    #[serde(default)]
    pub preferred_regions: Vec<String>,
    pub preferred_home: Option<String>,
    pub fixed_home: Option<String>,
    pub min_durability: DurabilityFloor,
    pub min_replicas: usize,
    #[serde(default = "default_min_regions")]
    pub min_regions: usize,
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

    pub fn replication_factor(&self) -> usize {
        self.min_replicas
    }

    pub fn spread_level(&self) -> Option<SpreadLevel> {
        self.spread_key
            .as_deref()
            .and_then(|key| SpreadLevel::parse(key).ok())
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
    RequiredRegionsDropped {
        level: PolicyLevel,
        dropped_regions: BTreeSet<String>,
    },
    RequiredRegionNotPermitted {
        region: String,
        allowed_replica_regions: BTreeSet<String>,
    },
    PreferredRegionNotPermitted {
        region: String,
        allowed_replica_regions: BTreeSet<String>,
    },
    MinRegionsWeakening {
        level: PolicyLevel,
        parent: usize,
        child: usize,
    },
    ColocationCycle {
        database: String,
        cycle: Vec<String>,
    },
    ColocationTargetNotFound {
        database: String,
        collection: String,
        target_collection: String,
    },
    IncompatibleColocationPolicy {
        database: String,
        collection: String,
        target_collection: String,
        reason: String,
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
            Self::RequiredRegionsDropped {
                level,
                dropped_regions,
            } => write!(
                f,
                "{level} policy drops parent required regions: [{}]",
                join_regions(dropped_regions)
            ),
            Self::RequiredRegionNotPermitted {
                region,
                allowed_replica_regions,
            } => write!(
                f,
                "required region {region:?} not in permitted replica regions [{}]",
                join_regions(allowed_replica_regions)
            ),
            Self::PreferredRegionNotPermitted {
                region,
                allowed_replica_regions,
            } => write!(
                f,
                "preferred region {region:?} not in permitted replica regions [{}]",
                join_regions(allowed_replica_regions)
            ),
            Self::MinRegionsWeakening {
                level,
                parent,
                child,
            } => write!(f, "{level} weakens min_regions from {parent} to {child}"),
            Self::ColocationCycle { database, cycle } => write!(
                f,
                "colocation cycle in database {database:?}: {}",
                cycle.join(" -> ")
            ),
            Self::ColocationTargetNotFound {
                database,
                collection,
                target_collection,
            } => write!(
                f,
                "colocation target {target_collection:?} for {database}.{collection} does not exist"
            ),
            Self::IncompatibleColocationPolicy {
                database,
                collection,
                target_collection,
                reason,
            } => write!(
                f,
                "cannot colocate {database}.{collection} with {target_collection}: {reason}"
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
/// missing spread domains, missing required regions, or insufficient regions
/// for `min_regions` / `GlobalStrict` make the policy impossible.
pub fn validate_policy_against_topology(
    policy: &EffectivePlacementPolicy,
    members: &[MemberLayoutView],
) -> Result<LegalPlacementPlan, PolicyViolation> {
    if policy.min_replicas == 0 {
        return Err(impossible("min_replicas must be >= 1"));
    }
    if policy.min_regions == 0 {
        return Err(impossible("min_regions must be >= 1"));
    }
    if policy.min_durability == DurabilityFloor::GlobalStrict
        && policy.min_replicas < MIN_GLOBAL_STRICT_REPLICAS
    {
        return Err(impossible(format!(
            "global_strict requires min_replicas >= {MIN_GLOBAL_STRICT_REPLICAS}, got {}",
            policy.min_replicas
        )));
    }
    if policy.min_replicas < policy.min_regions {
        return Err(impossible(format!(
            "min_replicas ({}) cannot satisfy min_regions ({})",
            policy.min_replicas, policy.min_regions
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
    if policy.min_regions > 1 && eligible_replica_regions.len() < policy.min_regions {
        return Err(impossible(format!(
            "min_regions requires >= {} replica regions with active durable data members; \
             available: [{}]",
            policy.min_regions,
            join_regions(&eligible_replica_regions)
        )));
    }
    if let Some(required) = policy.required_regions.as_ref() {
        if policy.min_replicas < required.len() {
            return Err(impossible(format!(
                "min_replicas ({}) cannot cover {} required regions",
                policy.min_replicas,
                required.len()
            )));
        }
        for region in required {
            if !eligible_replica_regions.contains(region) {
                return Err(impossible(format!(
                    "required region {region:?} has no active non-witness, \
                     non-draining data members"
                )));
            }
        }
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

/// Typed codec and state-validation errors for [`PlacementPolicyStore`] persistence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyStoreCodecError {
    EncodeFailed(String),
    DecodeFailed(String),
    UnsupportedSchemaVersion { expected: u32, found: u32 },
    InvalidStoreState(PolicyViolation),
}

impl fmt::Display for PolicyStoreCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EncodeFailed(msg) => write!(f, "failed to encode placement policy store: {msg}"),
            Self::DecodeFailed(msg) => write!(f, "failed to decode placement policy store: {msg}"),
            Self::UnsupportedSchemaVersion { expected, found } => write!(
                f,
                "unsupported placement policy store schema_version {found} (expected {expected})"
            ),
            Self::InvalidStoreState(err) => {
                write!(f, "invalid placement policy store state: {err}")
            }
        }
    }
}

impl std::error::Error for PolicyStoreCodecError {}

/// Durable hierarchical placement-policy registry (`database -> collection -> partition`)
/// plus fail-closed `colocate_with` co-location group graph (ADR 0089 Step 3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementPolicyStore {
    schema_version: u32,
    databases: BTreeMap<String, PlacementPolicyLayer>,
    collections: BTreeMap<String, BTreeMap<String, PlacementPolicyLayer>>,
    partitions: BTreeMap<String, BTreeMap<String, BTreeMap<String, PlacementPolicyLayer>>>,
    colocate_with: BTreeMap<String, BTreeMap<String, String>>,
}

impl Default for PlacementPolicyStore {
    fn default() -> Self {
        Self::new()
    }
}

impl PlacementPolicyStore {
    /// Construct an empty policy store at [`POLICY_STORE_SCHEMA_VERSION`].
    pub fn new() -> Self {
        Self {
            schema_version: POLICY_STORE_SCHEMA_VERSION,
            databases: BTreeMap::new(),
            collections: BTreeMap::new(),
            partitions: BTreeMap::new(),
            colocate_with: BTreeMap::new(),
        }
    }

    /// Declared database-level policy layer, if configured.
    pub fn database_policy(&self, database: &str) -> Option<&PlacementPolicyLayer> {
        self.databases.get(database)
    }

    /// Declared collection-level policy layer, if configured.
    pub fn collection_policy(
        &self,
        database: &str,
        collection: &str,
    ) -> Option<&PlacementPolicyLayer> {
        self.collections
            .get(database)
            .and_then(|collections| collections.get(collection))
    }

    /// Declared partition-level policy layer, if configured.
    pub fn partition_policy(
        &self,
        database: &str,
        collection: &str,
        partition: &str,
    ) -> Option<&PlacementPolicyLayer> {
        self.partitions
            .get(database)
            .and_then(|collections| collections.get(collection))
            .and_then(|partitions| partitions.get(partition))
    }

    /// Immediate `colocate_with` target collection declared for `(database, collection)`.
    pub fn colocate_with(&self, database: &str, collection: &str) -> Option<&str> {
        self.colocate_with
            .get(database)
            .and_then(|links| links.get(collection))
            .map(String::as_str)
    }

    /// Register or update a database-level policy layer atomically (fail-closed if any
    /// descendant collection, partition, or co-location binding becomes invalid).
    pub fn set_database_policy(
        &mut self,
        database: impl Into<String>,
        policy: PlacementPolicyLayer,
    ) -> Result<EffectivePlacementPolicy, PolicyViolation> {
        let database = validate_scope_name("database", &database.into())?;
        let effective = resolve_effective_policy(&policy, None, None)?;
        let mut candidate = self.clone();
        candidate.databases.insert(database.clone(), policy);
        candidate.validate_database_state(&database)?;
        *self = candidate;
        Ok(effective)
    }

    /// Register or update a collection-level policy layer atomically (fail-closed on
    /// inheritance widening/weakening, invalid partitions, or incompatible co-location).
    pub fn set_collection_policy(
        &mut self,
        database: impl Into<String>,
        collection: impl Into<String>,
        policy: PlacementPolicyLayer,
    ) -> Result<EffectivePlacementPolicy, PolicyViolation> {
        let database = validate_scope_name("database", &database.into())?;
        let collection = validate_scope_name("collection", &collection.into())?;
        let mut candidate = self.clone();
        candidate
            .collections
            .entry(database.clone())
            .or_default()
            .insert(collection.clone(), policy);
        candidate.validate_database_state(&database)?;
        let effective = candidate.resolve_effective_policy(&database, &collection, None)?;
        *self = candidate;
        Ok(effective)
    }

    /// Register or update a partition-level policy layer atomically (fail-closed on
    /// inheritance widening or weakening).
    pub fn set_partition_policy(
        &mut self,
        database: impl Into<String>,
        collection: impl Into<String>,
        partition: impl Into<String>,
        policy: PlacementPolicyLayer,
    ) -> Result<EffectivePlacementPolicy, PolicyViolation> {
        let database = validate_scope_name("database", &database.into())?;
        let collection = validate_scope_name("collection", &collection.into())?;
        let partition = validate_scope_name("partition", &partition.into())?;
        let mut candidate = self.clone();
        candidate
            .partitions
            .entry(database.clone())
            .or_default()
            .entry(collection.clone())
            .or_default()
            .insert(partition.clone(), policy);
        let effective =
            candidate.resolve_effective_policy(&database, &collection, Some(&partition))?;
        *self = candidate;
        Ok(effective)
    }

    /// Bind `(database, collection)` to co-locate with `target_collection`.
    ///
    /// Fails closed on self-colocation (`A -> A`), multi-hop cycles (`A -> B -> A`),
    /// or incompatible effective placement constraints (`required_regions`, `min_regions`,
    /// `replication_factor`, residency allow-lists, durability, `fixed_home`, or `spread_key`).
    pub fn set_colocate_with(
        &mut self,
        database: impl Into<String>,
        collection: impl Into<String>,
        target_collection: impl Into<String>,
    ) -> Result<(), PolicyViolation> {
        let database = validate_scope_name("database", &database.into())?;
        let collection = validate_scope_name("collection", &collection.into())?;
        let target_collection =
            validate_scope_name("target_collection", &target_collection.into())?;
        let mut candidate = self.clone();
        candidate
            .colocate_with
            .entry(database.clone())
            .or_default()
            .insert(collection, target_collection);
        candidate.validate_database_state(&database)?;
        *self = candidate;
        Ok(())
    }

    /// Bind `(database, collection)` to co-locate with `target_collection` while
    /// also verifying that `target_collection` (and any transitive root) exists in
    /// `known_collections`.
    pub fn set_colocate_with_validated(
        &mut self,
        database: impl Into<String>,
        collection: impl Into<String>,
        target_collection: impl Into<String>,
        known_collections: &BTreeSet<String>,
    ) -> Result<(), PolicyViolation> {
        let database = validate_scope_name("database", &database.into())?;
        let collection = validate_scope_name("collection", &collection.into())?;
        let target_collection =
            validate_scope_name("target_collection", &target_collection.into())?;
        if !known_collections.contains(&target_collection) {
            return Err(PolicyViolation::ColocationTargetNotFound {
                database,
                collection,
                target_collection,
            });
        }
        let mut candidate = self.clone();
        candidate
            .colocate_with
            .entry(database.clone())
            .or_default()
            .insert(collection, target_collection);
        candidate.validate_database_state(&database)?;
        candidate.validate_colocation_targets(&database, known_collections)?;
        *self = candidate;
        Ok(())
    }

    /// Validate all `colocate_with` bindings in `database` against `known_collections`
    /// plus cycle and constraint-compatibility invariants.
    pub fn validate_colocation_targets(
        &self,
        database: &str,
        known_collections: &BTreeSet<String>,
    ) -> Result<(), PolicyViolation> {
        self.validate_database_state(database)?;
        if let Some(links) = self.colocate_with.get(database) {
            for (collection, target) in links {
                if !known_collections.contains(target) {
                    return Err(PolicyViolation::ColocationTargetNotFound {
                        database: database.to_owned(),
                        collection: collection.clone(),
                        target_collection: target.clone(),
                    });
                }
            }
        }
        Ok(())
    }

    /// Remove a collection's `colocate_with` binding, returning the prior target if any.
    pub fn clear_colocate_with(&mut self, database: &str, collection: &str) -> Option<String> {
        let removed = self
            .colocate_with
            .get_mut(database)
            .and_then(|links| links.remove(collection));
        if self
            .colocate_with
            .get(database)
            .is_some_and(BTreeMap::is_empty)
        {
            self.colocate_with.remove(database);
        }
        removed
    }

    /// Resolve the ultimate co-location root collection for `(database, collection)`.
    /// Returns `Ok(None)` if `collection` has no `colocate_with` binding.
    pub fn resolve_colocation_root(
        &self,
        database: &str,
        collection: &str,
    ) -> Result<Option<String>, PolicyViolation> {
        let Some(links) = self.colocate_with.get(database) else {
            return Ok(None);
        };
        detect_colocation_root(database, collection, links)
    }

    /// Return all collections in `database` sharing the co-location group rooted at
    /// `root_collection` (empty if no child co-locates onto `root_collection`).
    pub fn colocation_group_members(
        &self,
        database: &str,
        root_collection: &str,
    ) -> Result<BTreeSet<String>, PolicyViolation> {
        let mut members = BTreeSet::new();
        let Some(links) = self.colocate_with.get(database) else {
            return Ok(members);
        };
        for child in links.keys() {
            if let Some(root) = detect_colocation_root(database, child, links)? {
                if root == root_collection {
                    members.insert(root_collection.to_owned());
                    members.insert(child.clone());
                }
            }
        }
        Ok(members)
    }

    /// Resolve effective policy across `database -> collection -> partition`.
    pub fn resolve_effective_policy(
        &self,
        database: &str,
        collection: &str,
        partition: Option<&str>,
    ) -> Result<EffectivePlacementPolicy, PolicyViolation> {
        let default_db = PlacementPolicyLayer::default();
        let db_layer = self.database_policy(database).unwrap_or(&default_db);
        let coll_layer = self.collection_policy(database, collection);
        let part_layer = partition.and_then(|p| self.partition_policy(database, collection, p));
        resolve_effective_policy(db_layer, coll_layer, part_layer)
    }

    /// Validate every stored database, collection, partition, and co-location invariant.
    pub fn validate_all(&self) -> Result<(), PolicyViolation> {
        let mut all_databases: BTreeSet<&str> = BTreeSet::new();
        for db in self.databases.keys() {
            validate_scope_name("database", db)?;
            all_databases.insert(db.as_str());
        }
        for (db, colls) in &self.collections {
            validate_scope_name("database", db)?;
            for coll in colls.keys() {
                validate_scope_name("collection", coll)?;
            }
            all_databases.insert(db.as_str());
        }
        for (db, colls) in &self.partitions {
            validate_scope_name("database", db)?;
            for (coll, parts) in colls {
                validate_scope_name("collection", coll)?;
                for part in parts.keys() {
                    validate_scope_name("partition", part)?;
                }
            }
            all_databases.insert(db.as_str());
        }
        for (db, links) in &self.colocate_with {
            validate_scope_name("database", db)?;
            for (coll, target) in links {
                validate_scope_name("collection", coll)?;
                validate_scope_name("target_collection", target)?;
            }
            all_databases.insert(db.as_str());
        }
        for db in all_databases {
            self.validate_database_state(db)?;
        }
        Ok(())
    }

    /// Encode this store into deterministic canonical JSON bytes for durable catalog storage.
    pub fn encode_json_bytes(&self) -> Result<Vec<u8>, PolicyStoreCodecError> {
        if self.schema_version != POLICY_STORE_SCHEMA_VERSION {
            return Err(PolicyStoreCodecError::UnsupportedSchemaVersion {
                expected: POLICY_STORE_SCHEMA_VERSION,
                found: self.schema_version,
            });
        }
        self.validate_all()
            .map_err(PolicyStoreCodecError::InvalidStoreState)?;
        ::serde_json::to_vec(self)
            .map_err(|err| PolicyStoreCodecError::EncodeFailed(err.to_string()))
    }

    /// Decode and fail-closed validate a [`PlacementPolicyStore`] from JSON bytes.
    pub fn decode_json_bytes(bytes: &[u8]) -> Result<Self, PolicyStoreCodecError> {
        let store: Self = ::serde_json::from_slice(bytes)
            .map_err(|err| PolicyStoreCodecError::DecodeFailed(err.to_string()))?;
        if store.schema_version != POLICY_STORE_SCHEMA_VERSION {
            return Err(PolicyStoreCodecError::UnsupportedSchemaVersion {
                expected: POLICY_STORE_SCHEMA_VERSION,
                found: store.schema_version,
            });
        }
        store
            .validate_all()
            .map_err(PolicyStoreCodecError::InvalidStoreState)?;
        Ok(store)
    }

    fn validate_database_state(&self, database: &str) -> Result<(), PolicyViolation> {
        if let Some(db_layer) = self.databases.get(database) {
            resolve_effective_policy(db_layer, None, None)?;
        }
        if let Some(colls) = self.collections.get(database) {
            for collection in colls.keys() {
                self.resolve_effective_policy(database, collection, None)?;
            }
        }
        if let Some(colls) = self.partitions.get(database) {
            for (collection, parts) in colls {
                for partition in parts.keys() {
                    self.resolve_effective_policy(database, collection, Some(partition))?;
                }
            }
        }
        if let Some(links) = self.colocate_with.get(database) {
            for (collection, target) in links {
                let root = detect_colocation_root(database, collection, links)?
                    .expect("invariant: registered colocation edge resolves to a root");
                let child_policy = self.resolve_effective_policy(database, collection, None)?;
                let target_policy = self.resolve_effective_policy(database, target, None)?;
                check_colocation_policy_compatibility(
                    database,
                    collection,
                    target,
                    &child_policy,
                    &target_policy,
                )?;
                if root != *target {
                    let root_policy = self.resolve_effective_policy(database, &root, None)?;
                    check_colocation_policy_compatibility(
                        database,
                        collection,
                        &root,
                        &child_policy,
                        &root_policy,
                    )?;
                }
            }
        }
        Ok(())
    }
}

fn validate_scope_name(kind: &str, raw: &str) -> Result<String, PolicyViolation> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(impossible(format!("{kind} name must not be empty")));
    }
    Ok(trimmed.to_owned())
}

fn detect_colocation_root(
    database: &str,
    start: &str,
    links: &BTreeMap<String, String>,
) -> Result<Option<String>, PolicyViolation> {
    let Some(first_target) = links.get(start) else {
        return Ok(None);
    };
    let mut path = vec![start.to_owned()];
    let mut visited = BTreeSet::from([start]);
    let mut current = first_target.as_str();
    for _ in 0..=links.len() {
        path.push(current.to_owned());
        if !visited.insert(current) {
            return Err(PolicyViolation::ColocationCycle {
                database: database.to_owned(),
                cycle: path,
            });
        }
        match links.get(current) {
            Some(next) => current = next.as_str(),
            None => return Ok(Some(current.to_owned())),
        }
    }
    Err(PolicyViolation::ColocationCycle {
        database: database.to_owned(),
        cycle: path,
    })
}

fn check_colocation_policy_compatibility(
    database: &str,
    collection: &str,
    target_collection: &str,
    child: &EffectivePlacementPolicy,
    target: &EffectivePlacementPolicy,
) -> Result<(), PolicyViolation> {
    let mismatch = |reason: String| PolicyViolation::IncompatibleColocationPolicy {
        database: database.to_owned(),
        collection: collection.to_owned(),
        target_collection: target_collection.to_owned(),
        reason,
    };
    if child.required_regions != target.required_regions {
        return Err(mismatch(format!(
            "required_regions differ ({:?} vs {:?})",
            child.required_regions, target.required_regions
        )));
    }
    if child.min_regions != target.min_regions {
        return Err(mismatch(format!(
            "min_regions differ ({} vs {})",
            child.min_regions, target.min_regions
        )));
    }
    if child.min_replicas != target.min_replicas {
        return Err(mismatch(format!(
            "replication_factor differs ({} vs {})",
            child.min_replicas, target.min_replicas
        )));
    }
    if child.owner_regions != target.owner_regions {
        return Err(mismatch(format!(
            "owner_regions differ ({:?} vs {:?})",
            child.owner_regions, target.owner_regions
        )));
    }
    if child.replica_regions != target.replica_regions {
        return Err(mismatch(format!(
            "replica_regions differ ({:?} vs {:?})",
            child.replica_regions, target.replica_regions
        )));
    }
    if child.min_durability != target.min_durability {
        return Err(mismatch(format!(
            "min_durability differs ({} vs {})",
            child.min_durability, target.min_durability
        )));
    }
    if child.fixed_home != target.fixed_home {
        return Err(mismatch(format!(
            "fixed_home differs ({:?} vs {:?})",
            child.fixed_home, target.fixed_home
        )));
    }
    if child.spread_key != target.spread_key {
        return Err(mismatch(format!(
            "spread_key differs ({:?} vs {:?})",
            child.spread_key, target.spread_key
        )));
    }
    Ok(())
}

#[derive(Default)]
struct PolicyAccumulator {
    owner_regions: Option<BTreeSet<String>>,
    replica_regions: Option<BTreeSet<String>>,
    snapshot_regions: Option<BTreeSet<String>>,
    recovery_regions: Option<BTreeSet<String>>,
    required_regions: Option<BTreeSet<String>>,
    preferred_regions: Vec<String>,
    preferred_home: Option<String>,
    fixed_home: Option<String>,
    min_durability: Option<DurabilityFloor>,
    min_replicas: Option<usize>,
    min_regions: Option<usize>,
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
        self.apply_required_and_preferred_regions(level, layer)?;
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
        if let Some(child) = layer.min_regions {
            if child == 0 {
                return Err(impossible(format!(
                    "{level} policy requires min_regions >= 1"
                )));
            }
            if let Some(parent) = self.min_regions {
                if child < parent {
                    return Err(PolicyViolation::MinRegionsWeakening {
                        level,
                        parent,
                        child,
                    });
                }
            }
            self.min_regions = Some(child);
        }
        self.apply_homes_and_spread(level, layer)
    }

    fn apply_required_and_preferred_regions(
        &mut self,
        level: PolicyLevel,
        layer: &PlacementPolicyLayer,
    ) -> Result<(), PolicyViolation> {
        if let Some(raw_required) = layer.required_regions.as_ref() {
            if raw_required.is_empty() {
                return Err(PolicyViolation::EmptyPermittedRegions {
                    role: PlacementRole::Replica,
                });
            }
            let mut normalized = BTreeSet::new();
            for region in raw_required {
                normalized.insert(validate_region_label(
                    level,
                    PlacementRole::Replica,
                    region,
                )?);
            }
            if let Some(parent_required) = self.required_regions.as_ref() {
                let dropped: BTreeSet<String> =
                    parent_required.difference(&normalized).cloned().collect();
                if !dropped.is_empty() {
                    return Err(PolicyViolation::RequiredRegionsDropped {
                        level,
                        dropped_regions: dropped,
                    });
                }
            }
            self.required_regions = Some(normalized);
        }
        if let Some(raw_preferred) = layer.preferred_regions.as_ref() {
            let mut deduped = Vec::with_capacity(raw_preferred.len());
            let mut seen = BTreeSet::new();
            for region in raw_preferred {
                let label = validate_region_label(level, PlacementRole::Replica, region)?;
                if seen.insert(label.clone()) {
                    deduped.push(label);
                }
            }
            self.preferred_regions = deduped;
        }
        Ok(())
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
        let base_min_regions = if min_durability == DurabilityFloor::GlobalStrict {
            MIN_GLOBAL_STRICT_REGIONS
        } else {
            1
        };
        let required_region_count = self.required_regions.as_ref().map_or(0, BTreeSet::len);
        let min_regions = self
            .min_regions
            .unwrap_or(base_min_regions)
            .max(base_min_regions)
            .max(required_region_count);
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
            Some(count) if count < min_regions => {
                return Err(impossible(format!(
                    "min_replicas ({count}) cannot satisfy min_regions ({min_regions})"
                )));
            }
            Some(count) => count,
            None => min_regions.max(1),
        };
        if let Some(replicas) = self.replica_regions.as_ref() {
            if min_durability == DurabilityFloor::GlobalStrict
                && replicas.len() < MIN_GLOBAL_STRICT_REGIONS
            {
                return Err(PolicyViolation::GlobalStrictRequiresMultipleRegions {
                    available_regions: replicas.clone(),
                });
            }
            if replicas.len() < min_regions {
                return Err(impossible(format!(
                    "min_regions ({min_regions}) exceeds permitted replica regions [{}]",
                    join_regions(replicas)
                )));
            }
            if let Some(required) = self.required_regions.as_ref() {
                for region in required {
                    if !replicas.contains(region) {
                        return Err(PolicyViolation::RequiredRegionNotPermitted {
                            region: region.clone(),
                            allowed_replica_regions: replicas.clone(),
                        });
                    }
                }
            }
            for region in &self.preferred_regions {
                if !replicas.contains(region) {
                    return Err(PolicyViolation::PreferredRegionNotPermitted {
                        region: region.clone(),
                        allowed_replica_regions: replicas.clone(),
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
            required_regions: self.required_regions,
            preferred_regions: self.preferred_regions,
            preferred_home: self.preferred_home,
            fixed_home: self.fixed_home,
            min_durability,
            min_replicas,
            min_regions,
            spread_key: self.spread_key,
        })
    }
}

fn select_legal_plan<'a>(
    policy: &EffectivePlacementPolicy,
    all_members: &'a [MemberLayoutView],
    owner_pool: &[&'a MemberLayoutView],
    replica_pool: &[&'a MemberLayoutView],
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
                if policy.min_regions > 1 || policy.required_regions.is_some() {
                    assert!(
                        replica_regions_covered.len() >= policy.min_regions,
                        "invariant: placement must span >= min_regions"
                    );
                }
                if let Some(required) = policy.required_regions.as_ref() {
                    assert!(
                        required.is_subset(&replica_regions_covered),
                        "invariant: placement must cover every required region"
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
    for preferred in &policy.preferred_regions {
        if eligible_owner_regions.contains(preferred.as_str())
            && !region_order.contains(&preferred.as_str())
        {
            region_order.push(preferred.as_str());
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

fn plan_mirrors_for_owner<'a>(
    owner: &'a MemberLayoutView,
    all_members: &'a [MemberLayoutView],
    replica_pool: &[&'a MemberLayoutView],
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
    let required_satisfied = policy
        .required_regions
        .as_ref()
        .is_none_or(|req| req.is_subset(&covered));
    let min_regions_satisfied = policy.min_regions <= 1 || covered.len() >= policy.min_regions;
    if required_satisfied && min_regions_satisfied {
        return Ok((strict_mirrors, covered));
    }

    let multi_mirrors = select_multi_region_mirrors(owner, replica_pool, policy)?;
    let multi_covered = covered_regions(owner, &multi_mirrors, &by_id);
    if policy.min_regions > 1 && multi_covered.len() < policy.min_regions {
        return Err(format!(
            "placement could not cover >= {} regions",
            policy.min_regions
        ));
    }
    if let Some(required) = policy.required_regions.as_ref() {
        if !required.is_subset(&multi_covered) {
            return Err(format!(
                "placement could not cover required regions [{}]",
                join_regions(required)
            ));
        }
    }
    Ok((multi_mirrors, multi_covered))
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

fn select_multi_region_mirrors<'a>(
    owner: &'a MemberLayoutView,
    replica_pool: &[&'a MemberLayoutView],
    policy: &EffectivePlacementPolicy,
) -> Result<Vec<String>, String> {
    let needed = policy.min_replicas.saturating_sub(1);
    if needed == 0 {
        return Ok(Vec::new());
    }
    let spread_key = policy.spread_key.as_deref();
    let mut candidates: Vec<&MemberLayoutView> = replica_pool
        .iter()
        .copied()
        .filter(|m| m.node_id != owner.node_id)
        .collect();
    candidates.sort_by(|l, r| l.node_id.cmp(&r.node_id));

    let mut chosen_ids: BTreeSet<&str> = BTreeSet::from([owner.node_id.as_str()]);
    let mut used_regions: BTreeSet<&str> = owner.failure_domains.region().into_iter().collect();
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
                "insufficient replication_factor ({}) to cover required region {req_region:?}",
                policy.min_replicas
            ));
        }
        let selected = pick_mirror_candidate(
            &candidates,
            &chosen_ids,
            &used_spread,
            &used_hosts,
            &used_disks,
            spread_key,
            &policy.preferred_regions,
            Some(req_region),
            None,
        )
        .ok_or_else(|| {
            format!("cannot satisfy required region {req_region:?} with strict domain spread")
        })?;
        record_chosen_mirror(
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
        let selected = pick_mirror_candidate(
            &candidates,
            &chosen_ids,
            &used_spread,
            &used_hosts,
            &used_disks,
            spread_key,
            &policy.preferred_regions,
            None,
            Some(&used_regions),
        )
        .ok_or_else(|| {
            format!(
                "cannot satisfy min_regions ({}) with strict domain spread",
                policy.min_regions
            )
        })?;
        record_chosen_mirror(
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
        let selected = pick_mirror_candidate(
            &candidates,
            &chosen_ids,
            &used_spread,
            &used_hosts,
            &used_disks,
            spread_key,
            &policy.preferred_regions,
            None,
            None,
        )
        .ok_or_else(|| {
            format!(
                "cannot satisfy replication_factor ({}) with strict domain spread",
                policy.min_replicas
            )
        })?;
        record_chosen_mirror(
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

fn pick_mirror_candidate<'a>(
    candidates: &[&'a MemberLayoutView],
    chosen_ids: &BTreeSet<&str>,
    used_spread: &BTreeSet<&str>,
    used_hosts: &BTreeSet<&str>,
    used_disks: &BTreeSet<&str>,
    spread_key: Option<&str>,
    preferred_regions: &[String],
    only_region: Option<&str>,
    exclude_regions: Option<&BTreeSet<&str>>,
) -> Option<&'a MemberLayoutView> {
    candidates
        .iter()
        .copied()
        .filter(|c| !chosen_ids.contains(c.node_id.as_str()))
        .filter(|c| only_region.is_none_or(|reg| c.failure_domains.region() == Some(reg)))
        .filter(|c| {
            exclude_regions.is_none_or(|ex| {
                c.failure_domains
                    .region()
                    .is_some_and(|reg| !ex.contains(reg))
            })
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
        .min_by_key(|&c| {
            let pref_rank = c
                .failure_domains
                .region()
                .and_then(|reg| preferred_regions.iter().position(|p| p == reg))
                .unwrap_or(usize::MAX);
            let host_penalty = u8::from(
                c.failure_domains
                    .host()
                    .is_some_and(|v| used_hosts.contains(v)),
            );
            let disk_penalty = u8::from(
                c.failure_domains
                    .disk()
                    .is_some_and(|v| used_disks.contains(v)),
            );
            (
                pref_rank,
                host_penalty * 2 + disk_penalty,
                c.node_id.as_str(),
            )
        })
}

fn record_chosen_mirror<'a>(
    selected: &'a MemberLayoutView,
    spread_key: Option<&str>,
    chosen_ids: &mut BTreeSet<&'a str>,
    used_regions: &mut BTreeSet<&'a str>,
    used_spread: &mut BTreeSet<&'a str>,
    used_hosts: &mut BTreeSet<&'a str>,
    used_disks: &mut BTreeSet<&'a str>,
    chosen: &mut Vec<String>,
) {
    chosen_ids.insert(selected.node_id.as_str());
    chosen.push(selected.node_id.clone());
    if let Some(reg) = selected.failure_domains.region() {
        used_regions.insert(reg);
    }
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

    #[test]
    fn policy_store_resolves_hierarchy_and_enforces_fail_closed_colocation() {
        let mut store = PlacementPolicyStore::new();
        let db_layer = PlacementPolicyLayer {
            owner_regions: Some(regions(&["us-east", "eu-west", "ap-south"])),
            replica_regions: Some(regions(&["us-east", "eu-west", "ap-south"])),
            required_regions: Some(regions(&["us-east"])),
            preferred_regions: Some(vec!["us-east".to_owned(), "eu-west".to_owned()]),
            min_durability: Some(DurabilityFloor::RegionalQuorum),
            min_replicas: Some(3),
            min_regions: Some(2),
            spread_key: Some("zone".to_owned()),
            ..PlacementPolicyLayer::default()
        };
        store
            .set_database_policy("prod", db_layer.clone())
            .expect("invariant: valid database policy accepted");
        assert_eq!(store.database_policy("prod"), Some(&db_layer));

        let coll_layer = PlacementPolicyLayer {
            owner_regions: Some(regions(&["us-east", "eu-west"])),
            replica_regions: Some(regions(&["us-east", "eu-west"])),
            required_regions: Some(regions(&["us-east", "eu-west"])),
            min_replicas: Some(3),
            min_regions: Some(2),
            ..PlacementPolicyLayer::default()
        };
        store
            .set_collection_policy("prod", "accounts", coll_layer.clone())
            .expect("invariant: accounts collection policy accepted");
        store
            .set_collection_policy("prod", "ai_credit_ledger", coll_layer.clone())
            .expect("invariant: ledger collection policy accepted");
        assert_eq!(
            store.collection_policy("prod", "accounts"),
            Some(&coll_layer)
        );

        let part_layer = PlacementPolicyLayer {
            owner_regions: Some(regions(&["eu-west"])),
            fixed_home: Some("eu-west".to_owned()),
            ..PlacementPolicyLayer::default()
        };
        store
            .set_partition_policy("prod", "accounts", "eu:2026", part_layer.clone())
            .expect("invariant: partition override accepted");
        assert_eq!(
            store.partition_policy("prod", "accounts", "eu:2026"),
            Some(&part_layer)
        );

        let eff = store
            .resolve_effective_policy("prod", "accounts", Some("eu:2026"))
            .expect("invariant: effective hierarchy resolves");
        assert_eq!(eff.owner_regions, Some(regions(&["eu-west"])));
        assert_eq!(eff.required_regions, Some(regions(&["us-east", "eu-west"])));
        assert_eq!(eff.min_regions, 2);
        assert_eq!(eff.replication_factor(), 3);
        assert_eq!(eff.spread_level(), Some(SpreadLevel::Zone));

        // Reject self-colocation (A -> A).
        assert!(matches!(
            store.set_colocate_with("prod", "accounts", "accounts"),
            Err(PolicyViolation::ColocationCycle { .. })
        ));

        // Valid co-location with known collection registry succeeds.
        let known = regions(&["accounts", "ai_credit_ledger", "settlements"]);
        store
            .set_colocate_with_validated("prod", "ai_credit_ledger", "accounts", &known)
            .expect("invariant: compatible colocation accepted");
        assert_eq!(
            store.colocate_with("prod", "ai_credit_ledger"),
            Some("accounts")
        );
        assert_eq!(
            store
                .resolve_colocation_root("prod", "ai_credit_ledger")
                .expect("invariant: resolves root"),
            Some("accounts".to_owned())
        );

        // Reject cycle A -> B -> A.
        assert!(matches!(
            store.set_colocate_with("prod", "accounts", "ai_credit_ledger"),
            Err(PolicyViolation::ColocationCycle { .. })
        ));

        // Reject 3-node cycle settlements -> ai_credit_ledger -> accounts -> settlements.
        store
            .set_collection_policy("prod", "settlements", coll_layer)
            .expect("invariant: settlements policy accepted");
        store
            .set_colocate_with_validated("prod", "settlements", "ai_credit_ledger", &known)
            .expect("invariant: transitive colocation accepted");
        assert_eq!(
            store
                .resolve_colocation_root("prod", "settlements")
                .expect("invariant: resolves transitive root"),
            Some("accounts".to_owned())
        );
        assert_eq!(
            store
                .colocation_group_members("prod", "accounts")
                .expect("invariant: group members resolve"),
            regions(&["accounts", "ai_credit_ledger", "settlements"])
        );
        assert!(matches!(
            store.set_colocate_with("prod", "accounts", "settlements"),
            Err(PolicyViolation::ColocationCycle { .. })
        ));

        // Reject non-existent target collection when validated against known collections.
        assert_eq!(
            store.set_colocate_with_validated("prod", "ai_credit_ledger", "ghost_table", &known),
            Err(PolicyViolation::ColocationTargetNotFound {
                database: "prod".to_owned(),
                collection: "ai_credit_ledger".to_owned(),
                target_collection: "ghost_table".to_owned(),
            })
        );
        let dropped_target_set = regions(&["ai_credit_ledger", "settlements"]);
        assert_eq!(
            store.validate_colocation_targets("prod", &dropped_target_set),
            Err(PolicyViolation::ColocationTargetNotFound {
                database: "prod".to_owned(),
                collection: "ai_credit_ledger".to_owned(),
                target_collection: "accounts".to_owned(),
            })
        );

        // Reject incompatible placement constraints (different RF, min_regions, required_regions).
        let diff_rf = PlacementPolicyLayer {
            owner_regions: Some(regions(&["us-east", "eu-west"])),
            replica_regions: Some(regions(&["us-east", "eu-west"])),
            required_regions: Some(regions(&["us-east", "eu-west"])),
            min_replicas: Some(4),
            min_regions: Some(2),
            ..PlacementPolicyLayer::default()
        };
        store
            .set_collection_policy("prod", "high_rf", diff_rf)
            .expect("invariant: high_rf policy accepted");
        assert!(matches!(
            store.set_colocate_with("prod", "high_rf", "accounts"),
            Err(PolicyViolation::IncompatibleColocationPolicy { .. })
        ));

        let diff_required = PlacementPolicyLayer {
            owner_regions: Some(regions(&["us-east", "eu-west", "ap-south"])),
            replica_regions: Some(regions(&["us-east", "eu-west", "ap-south"])),
            required_regions: Some(regions(&["us-east", "ap-south"])),
            min_replicas: Some(3),
            min_regions: Some(2),
            ..PlacementPolicyLayer::default()
        };
        store
            .set_collection_policy("prod", "ap_ledger", diff_required)
            .expect("invariant: ap_ledger policy accepted");
        assert!(matches!(
            store.set_colocate_with("prod", "ap_ledger", "accounts"),
            Err(PolicyViolation::IncompatibleColocationPolicy { .. })
        ));

        let diff_min_regions = PlacementPolicyLayer {
            owner_regions: Some(regions(&["us-east", "eu-west", "ap-south"])),
            replica_regions: Some(regions(&["us-east", "eu-west", "ap-south"])),
            required_regions: Some(regions(&["us-east", "eu-west"])),
            min_replicas: Some(3),
            min_regions: Some(3),
            ..PlacementPolicyLayer::default()
        };
        store
            .set_collection_policy("prod", "tri_region", diff_min_regions)
            .expect("invariant: tri_region policy accepted");
        assert!(matches!(
            store.set_colocate_with("prod", "tri_region", "accounts"),
            Err(PolicyViolation::IncompatibleColocationPolicy { .. })
        ));

        // Mutating a co-located parent policy so it diverges from children fails atomically.
        let bumped_parent = PlacementPolicyLayer {
            owner_regions: Some(regions(&["us-east", "eu-west"])),
            replica_regions: Some(regions(&["us-east", "eu-west"])),
            required_regions: Some(regions(&["us-east", "eu-west"])),
            min_replicas: Some(5),
            min_regions: Some(2),
            ..PlacementPolicyLayer::default()
        };
        assert!(matches!(
            store.set_collection_policy("prod", "accounts", bumped_parent),
            Err(PolicyViolation::IncompatibleColocationPolicy { .. })
        ));
        assert_eq!(
            store
                .resolve_effective_policy("prod", "accounts", None)
                .expect("invariant: rejected mutation left store intact")
                .replication_factor(),
            3
        );

        assert_eq!(
            store.clear_colocate_with("prod", "settlements"),
            Some("ai_credit_ledger".to_owned())
        );
        assert_eq!(store.colocate_with("prod", "settlements"), None);
    }

    #[test]
    fn policy_store_json_codec_is_deterministic_and_fail_closed() {
        let base_db = PlacementPolicyLayer {
            replica_regions: Some(regions(&["us-east", "eu-west"])),
            required_regions: Some(regions(&["us-east", "eu-west"])),
            preferred_regions: Some(vec!["eu-west".to_owned(), "us-east".to_owned()]),
            min_replicas: Some(3),
            min_regions: Some(2),
            ..PlacementPolicyLayer::default()
        };

        let mut store_a = PlacementPolicyStore::new();
        store_a
            .set_database_policy("alpha", base_db.clone())
            .expect("invariant: alpha db");
        store_a
            .set_database_policy("beta", base_db.clone())
            .expect("invariant: beta db");
        store_a
            .set_colocate_with("alpha", "ai_credit_ledger", "accounts")
            .expect("invariant: colocate");

        // Populate in reverse order and assert byte-identical JSON output.
        let mut store_b = PlacementPolicyStore::default();
        store_b
            .set_database_policy("beta", base_db.clone())
            .expect("invariant: beta db");
        store_b
            .set_database_policy("alpha", base_db)
            .expect("invariant: alpha db");
        store_b
            .set_colocate_with("alpha", "ai_credit_ledger", "accounts")
            .expect("invariant: colocate");

        let bytes_a = store_a
            .encode_json_bytes()
            .expect("invariant: encode store_a");
        let bytes_b = store_b
            .encode_json_bytes()
            .expect("invariant: encode store_b");
        assert_eq!(bytes_a, bytes_b, "JSON persistence must be deterministic");

        let decoded = PlacementPolicyStore::decode_json_bytes(&bytes_a)
            .expect("invariant: decode round-trips cleanly");
        assert_eq!(decoded, store_a);

        // Tampered JSON containing a co-location cycle fails closed on decode.
        let cyclic_json = br#"{
            "schema_version": 1,
            "databases": {},
            "collections": {},
            "partitions": {},
            "colocate_with": {"prod": {"a": "b", "b": "a"}}
        }"#;
        assert!(matches!(
            PlacementPolicyStore::decode_json_bytes(cyclic_json),
            Err(PolicyStoreCodecError::InvalidStoreState(
                PolicyViolation::ColocationCycle { .. }
            ))
        ));

        // Unsupported schema version fails closed on decode.
        let bad_version = br#"{
            "schema_version": 99,
            "databases": {},
            "collections": {},
            "partitions": {},
            "colocate_with": {}
        }"#;
        assert_eq!(
            PlacementPolicyStore::decode_json_bytes(bad_version),
            Err(PolicyStoreCodecError::UnsupportedSchemaVersion {
                expected: POLICY_STORE_SCHEMA_VERSION,
                found: 99,
            })
        );
    }

    #[test]
    fn required_regions_and_min_regions_enforce_residency_without_degradation() {
        let members = [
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
                "eu-1",
                5003,
                "region=eu-west,zone=eu-a,host=h3,disk=d3",
                false,
            ),
            member(
                "ap-1",
                5004,
                "region=ap-south,zone=ap-a,host=h4,disk=d4",
                false,
            ),
        ];

        let policy = resolve_effective_policy(
            &PlacementPolicyLayer {
                replica_regions: Some(regions(&["us-east", "eu-west", "ap-south"])),
                required_regions: Some(regions(&["eu-west", "ap-south"])),
                preferred_regions: Some(vec!["us-east".to_owned(), "eu-west".to_owned()]),
                min_replicas: Some(3),
                min_regions: Some(3),
                spread_key: Some("zone".to_owned()),
                ..PlacementPolicyLayer::default()
            },
            None,
            None,
        )
        .expect("invariant: valid multi-region policy resolves");

        let plan = validate_policy_against_topology(&policy, &members)
            .expect("invariant: topology satisfies required_regions + min_regions");
        assert_eq!(plan.owner_region.as_deref(), Some("us-east"));
        assert_eq!(
            plan.replica_regions_covered,
            regions(&["us-east", "eu-west", "ap-south"])
        );

        // Dropping a parent required_region or weakening min_regions in child fails closed.
        let parent = PlacementPolicyLayer {
            required_regions: Some(regions(&["us-east", "eu-west"])),
            min_regions: Some(2),
            min_replicas: Some(2),
            ..PlacementPolicyLayer::default()
        };
        assert_eq!(
            resolve_effective_policy(
                &parent,
                Some(&PlacementPolicyLayer {
                    required_regions: Some(regions(&["us-east"])),
                    ..PlacementPolicyLayer::default()
                }),
                None,
            ),
            Err(PolicyViolation::RequiredRegionsDropped {
                level: PolicyLevel::Collection,
                dropped_regions: regions(&["eu-west"]),
            })
        );
        assert_eq!(
            resolve_effective_policy(
                &parent,
                Some(&PlacementPolicyLayer {
                    min_regions: Some(1),
                    ..PlacementPolicyLayer::default()
                }),
                None,
            ),
            Err(PolicyViolation::MinRegionsWeakening {
                level: PolicyLevel::Collection,
                parent: 2,
                child: 1,
            })
        );
    }
}
