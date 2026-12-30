//! The global shard ownership catalog (issue #989, PRD #987, ADR 0037).
//!
//! The shard ownership catalog is the **source of truth for range routing and
//! failover** in a multi-writer cluster. Per the glossary it is *"explicit,
//! versioned RedDB catalog state that records shard/range bounds, current writer
//! owner, replicas, and ownership epoch/version"* and — crucially — it is
//! *"special global control-plane state replicated to all data members rather
//! than sharded like ordinary user collections"*.
//!
//! That last point shapes the whole module. The catalog is the thing that tells
//! you *where* a collection's data lives, so it cannot itself be located by the
//! same user-data sharding it describes — that would be circular. Instead every
//! data member holds a full [`ShardOwnershipCatalog`] replica and routes against
//! it locally ([`ShardOwnershipCatalog::route`]). Replication is modelled as
//! shipping versioned [`RangeOwnership`] entries that each member applies through
//! the same [`apply_update`](ShardOwnershipCatalog::apply_update) path that the
//! Supervisor leader writes through — and that path rejects stale versions, so a
//! late or out-of-order replica update can never overwrite newer ownership.
//!
//! ## What the catalog records
//!
//! One [`RangeOwnership`] entry per owned shard/range carries everything routing
//! and fencing need:
//!
//! * [`CollectionId`] + [`RangeId`] — *which* range of *which* collection.
//! * [`ShardKeyMode`] — [`Hash`](ShardKeyMode::Hash) (the default, for uniform
//!   distribution) or [`Ordered`](ShardKeyMode::Ordered) (declared when range
//!   locality and ordered scans matter more than hotspot resistance).
//! * [`RangeBounds`] — the half-open `[lower, upper)` partition this entry owns.
//! * `owner` ([`NodeIdentity`]) + `replicas` — the current single writer for the
//!   range and its read/catch-up copies.
//! * [`OwnershipEpoch`] + [`CatalogVersion`] — the fencing epoch (bumped on owner
//!   change so a stale old owner is fenced) and the monotonic write version
//!   (bumped on *every* accepted update so stale writes are rejected).
//! * [`PlacementMetadata`] — replication factor and free-form placement
//!   attributes (region/zone/weight) the rebalancer reads.
//!
//! Ownership changes are produced as *transitions* — new entries built with
//! [`RangeOwnership::transfer_to`] / [`update_replicas`](RangeOwnership::update_replicas)
//! / [`update_placement`](RangeOwnership::update_placement) — never arbitrary row
//! edits, matching ADR 0037's "transitions, not arbitrary row edits".
//!
//! Everything here is a pure data model with no I/O, so the routing, versioning,
//! and replication story is exercised deterministically.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::identity::NodeIdentity;
use super::slot::hash_shard_key_to_range_key;

/// A user collection's stable identity, as recorded in the catalog.
///
/// The catalog is keyed by collection (and range within it); this is the
/// collection's own name, not a shard-routed handle. Resolving a
/// [`CollectionId`] to its ranges needs only the catalog itself — no user-data
/// sharding — which is what lets the catalog be the thing that *bootstraps*
/// routing.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CollectionId(String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionIdError;

impl std::fmt::Display for CollectionIdError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "collection id is empty")
    }
}

impl std::error::Error for CollectionIdError {}

impl CollectionId {
    /// Build a collection id from a non-empty name.
    pub fn new(value: impl AsRef<str>) -> Result<Self, CollectionIdError> {
        let value = value.as_ref().trim();
        if value.is_empty() {
            return Err(CollectionIdError);
        }
        Ok(Self(value.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for CollectionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Stable identity for the collection group that one Placement Authority owns.
///
/// A group is the control-plane sharding unit for placement decisions. Related
/// collections can share a group so they stay in one authority domain; a large
/// collection can instead be the group's only member when it needs isolated
/// placement policy.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CollectionGroupId(String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionGroupIdError;

impl std::fmt::Display for CollectionGroupIdError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "collection group id is empty")
    }
}

impl std::error::Error for CollectionGroupIdError {}

impl CollectionGroupId {
    /// Build a collection group id from a non-empty name.
    pub fn new(value: impl AsRef<str>) -> Result<Self, CollectionGroupIdError> {
        let value = value.as_ref().trim();
        if value.is_empty() {
            return Err(CollectionGroupIdError);
        }
        Ok(Self(value.to_string()))
    }

    pub fn for_collection(collection: &CollectionId) -> Self {
        Self(collection.as_str().to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for CollectionGroupId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// One Placement Authority assignment for a non-overlapping collection-catalog
/// slice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionGroupAuthority {
    group: CollectionGroupId,
    authority: NodeIdentity,
    slices: Vec<AuthorityCatalogSlice>,
}

/// One range-bounded shard ownership catalog slice published by a Placement
/// Authority.
#[derive(Debug, Clone, PartialEq, Eq)]
struct AuthorityCatalogSlice {
    collection: CollectionId,
    bounds: RangeBounds,
}

impl CollectionGroupAuthority {
    /// Assign `collections` to one group owned by `authority`.
    pub fn new(
        group: CollectionGroupId,
        authority: NodeIdentity,
        collections: impl IntoIterator<Item = CollectionId>,
    ) -> Result<Self, PlacementAuthorityError> {
        let collections = collections.into_iter().collect::<BTreeSet<_>>();
        if collections.is_empty() {
            return Err(PlacementAuthorityError::EmptyCatalogSlice { group });
        }
        let slices = collections
            .into_iter()
            .map(|collection| AuthorityCatalogSlice {
                collection,
                bounds: RangeBounds::full(),
            })
            .collect();
        Ok(Self {
            group,
            authority,
            slices,
        })
    }

    /// Assign explicit range-bounded catalog slices to one group.
    pub fn with_slices(
        group: CollectionGroupId,
        authority: NodeIdentity,
        slices: impl IntoIterator<Item = (CollectionId, RangeBounds)>,
    ) -> Result<Self, PlacementAuthorityError> {
        let slices = slices
            .into_iter()
            .map(|(collection, bounds)| AuthorityCatalogSlice { collection, bounds })
            .collect::<Vec<_>>();
        if slices.is_empty() {
            return Err(PlacementAuthorityError::EmptyCatalogSlice { group });
        }
        Ok(Self {
            group,
            authority,
            slices,
        })
    }

    pub fn group(&self) -> &CollectionGroupId {
        &self.group
    }

    pub fn authority(&self) -> &NodeIdentity {
        &self.authority
    }

    pub fn collections(&self) -> impl Iterator<Item = &CollectionId> {
        self.slices.iter().map(|slice| &slice.collection)
    }

    pub fn slices(&self) -> impl Iterator<Item = (&CollectionId, &RangeBounds)> {
        self.slices
            .iter()
            .map(|slice| (&slice.collection, &slice.bounds))
    }

    fn overlaps(&self, other: &CollectionGroupAuthority) -> Option<(CollectionId, RangeBounds)> {
        for existing in &self.slices {
            for attempted in &other.slices {
                if existing.collection == attempted.collection {
                    if let Some(overlap) = existing.bounds.intersection(&attempted.bounds) {
                        return Some((existing.collection.clone(), overlap));
                    }
                }
            }
        }
        None
    }
}

/// Why a Placement Authority assignment was rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlacementAuthorityError {
    /// A group assignment must publish at least one collection in its catalog
    /// slice.
    EmptyCatalogSlice { group: CollectionGroupId },
    /// The group already has exactly one Placement Authority.
    DuplicateCollectionGroup { group: CollectionGroupId },
    /// Two Placement Authority assignments would own the same collection-catalog
    /// slice.
    OverlappingCatalogSlice {
        collection: CollectionId,
        existing_group: CollectionGroupId,
        existing_authority: NodeIdentity,
        attempted_group: CollectionGroupId,
        attempted_authority: NodeIdentity,
        overlap: RangeBounds,
    },
}

impl std::fmt::Display for PlacementAuthorityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyCatalogSlice { group } => {
                write!(f, "collection group {group} has an empty catalog slice")
            }
            Self::DuplicateCollectionGroup { group } => {
                write!(
                    f,
                    "collection group {group} already has a placement authority"
                )
            }
            Self::OverlappingCatalogSlice {
                collection,
                existing_group,
                existing_authority,
                attempted_group,
                attempted_authority,
                overlap,
            } => write!(
                f,
                "placement authority {attempted_authority} for group {attempted_group} overlaps placement authority {existing_authority} for group {existing_group} on {collection}{overlap}"
            ),
        }
    }
}

impl std::error::Error for PlacementAuthorityError {}

/// Placement Authority assignments keyed by Collection group.
#[derive(Debug, Clone, Default)]
pub struct PlacementAuthorityCatalog {
    assignments: BTreeMap<CollectionGroupId, CollectionGroupAuthority>,
}

impl PlacementAuthorityCatalog {
    /// An empty Placement Authority catalog.
    pub fn new() -> Self {
        Self::default()
    }

    /// Publish one group-owned, non-overlapping collection-catalog slice.
    pub fn assign(
        &mut self,
        assignment: CollectionGroupAuthority,
    ) -> Result<(), PlacementAuthorityError> {
        self.validate_assignment(&assignment)?;
        self.assignments
            .insert(assignment.group().clone(), assignment);
        Ok(())
    }

    pub fn authority_for_group(
        &self,
        group: &CollectionGroupId,
    ) -> Option<&CollectionGroupAuthority> {
        self.assignments.get(group)
    }

    pub fn authority_for_collection(
        &self,
        collection: &CollectionId,
    ) -> Option<&CollectionGroupAuthority> {
        self.assignments.values().find(|assignment| {
            assignment
                .slices
                .iter()
                .any(|slice| &slice.collection == collection)
        })
    }

    /// Replace one group with the two assignments produced by a collection-group
    /// split. Both replacements are checked against each other and all surviving
    /// assignments before mutation.
    pub fn split_collection_group_slice(
        &mut self,
        retired_group: &CollectionGroupId,
        retained: CollectionGroupAuthority,
        carved: CollectionGroupAuthority,
    ) -> Result<(), PlacementAuthorityError> {
        self.replace_assignments([retired_group], [retained, carved])
    }

    /// Replace multiple adjacent group slices with one merged assignment.
    pub fn merge_collection_group_slices<'a>(
        &mut self,
        retired_groups: impl IntoIterator<Item = &'a CollectionGroupId>,
        merged: CollectionGroupAuthority,
    ) -> Result<(), PlacementAuthorityError> {
        self.replace_assignments(retired_groups, [merged])
    }

    /// Replace a source group with its retained slice plus a reassigned slice.
    pub fn reassign_collection_group_slice(
        &mut self,
        retired_group: &CollectionGroupId,
        retained: CollectionGroupAuthority,
        reassigned: CollectionGroupAuthority,
    ) -> Result<(), PlacementAuthorityError> {
        self.replace_assignments([retired_group], [retained, reassigned])
    }

    /// Administrative replacement uses the same invariant checker as ordinary
    /// placement transitions; force may bypass operator policy, not catalog
    /// integrity.
    pub fn force_replace_assignments<'a>(
        &mut self,
        retired_groups: impl IntoIterator<Item = &'a CollectionGroupId>,
        replacements: impl IntoIterator<Item = CollectionGroupAuthority>,
    ) -> Result<(), PlacementAuthorityError> {
        self.replace_assignments(retired_groups, replacements)
    }

    fn validate_assignment(
        &self,
        assignment: &CollectionGroupAuthority,
    ) -> Result<(), PlacementAuthorityError> {
        if self.assignments.contains_key(assignment.group()) {
            return Err(PlacementAuthorityError::DuplicateCollectionGroup {
                group: assignment.group().clone(),
            });
        }
        for existing in self.assignments.values() {
            if let Some((collection, overlap)) = existing.overlaps(assignment) {
                return Err(PlacementAuthorityError::OverlappingCatalogSlice {
                    collection,
                    existing_group: existing.group().clone(),
                    existing_authority: existing.authority().clone(),
                    attempted_group: assignment.group().clone(),
                    attempted_authority: assignment.authority().clone(),
                    overlap,
                });
            }
        }
        Ok(())
    }

    fn replace_assignments<'a>(
        &mut self,
        retired_groups: impl IntoIterator<Item = &'a CollectionGroupId>,
        replacements: impl IntoIterator<Item = CollectionGroupAuthority>,
    ) -> Result<(), PlacementAuthorityError> {
        let retired_groups = retired_groups.into_iter().cloned().collect::<BTreeSet<_>>();
        let replacements = replacements.into_iter().collect::<Vec<_>>();
        let mut next = self
            .assignments
            .iter()
            .filter(|(group, _)| !retired_groups.contains(group))
            .map(|(group, assignment)| (group.clone(), assignment.clone()))
            .collect::<BTreeMap<_, _>>();

        for replacement in replacements {
            if let Some(existing) = next.get(replacement.group()) {
                if let Some((collection, overlap)) = existing.overlaps(&replacement) {
                    return Err(PlacementAuthorityError::OverlappingCatalogSlice {
                        collection,
                        existing_group: existing.group().clone(),
                        existing_authority: existing.authority().clone(),
                        attempted_group: replacement.group().clone(),
                        attempted_authority: replacement.authority().clone(),
                        overlap,
                    });
                }
                if existing.authority() != replacement.authority() {
                    return Err(PlacementAuthorityError::DuplicateCollectionGroup {
                        group: replacement.group().clone(),
                    });
                }
                let mut merged = existing.clone();
                merged.slices.extend(replacement.slices);
                next.insert(merged.group().clone(), merged);
                continue;
            }
            for existing in next.values() {
                if let Some((collection, overlap)) = existing.overlaps(&replacement) {
                    return Err(PlacementAuthorityError::OverlappingCatalogSlice {
                        collection,
                        existing_group: existing.group().clone(),
                        existing_authority: existing.authority().clone(),
                        attempted_group: replacement.group().clone(),
                        attempted_authority: replacement.authority().clone(),
                        overlap,
                    });
                }
            }
            next.insert(replacement.group().clone(), replacement);
        }

        self.assignments = next;
        Ok(())
    }
}

/// Stable identity of the Placement Authority that publishes a collection group.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PlacementAuthorityId(String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementAuthorityIdError;

impl std::fmt::Display for PlacementAuthorityIdError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "placement authority id is empty")
    }
}

impl std::error::Error for PlacementAuthorityIdError {}

impl PlacementAuthorityId {
    pub fn new(value: impl AsRef<str>) -> Result<Self, PlacementAuthorityIdError> {
        let value = value.as_ref().trim();
        if value.is_empty() {
            return Err(PlacementAuthorityIdError);
        }
        Ok(Self(value.to_string()))
    }

    pub fn default_global() -> Self {
        Self("global-placement-authority".to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for PlacementAuthorityId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Stable identifier for one shard/range within a collection.
///
/// Ranges are owned at sub-collection granularity (ADR 0037), so a collection
/// can have many of these — each is one independently-owned, independently-routed
/// partition. The id is stable across ownership transitions: moving a range to a
/// new owner keeps its [`RangeId`] and bumps its epoch/version, it does not mint
/// a new range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RangeId(u64);

impl RangeId {
    pub fn new(value: u64) -> Self {
        Self(value)
    }

    pub fn value(self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for RangeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Collection-level partitioning mode for shard/range ownership.
///
/// Per the glossary, *"Hash mode is the default for uniform distribution;
/// ordered mode is declared when range locality and ordered scans matter more
/// than automatic hotspot resistance."* The mode is fixed per collection: every
/// range of a collection shares its mode, and an entry whose mode disagrees with
/// its collection's declared mode is rejected
/// ([`CatalogError::ShardKeyModeMismatch`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ShardKeyMode {
    /// Uniform hash distribution — the default. Bounds are over hash tokens.
    #[default]
    Hash,
    /// Ordered key ranges, declared for range locality / ordered scans. Bounds
    /// are over the ordered shard key itself.
    Ordered,
}

/// One edge of a [`RangeBounds`].
///
/// Bounds are byte strings so the same type serves both shard key modes: a
/// [`Hash`](ShardKeyMode::Hash) range bounds hash-token bytes, an
/// [`Ordered`](ShardKeyMode::Ordered) range bounds the ordered key bytes
/// directly. [`Min`](RangeBound::Min)/[`Max`](RangeBound::Max) are the open ends
/// of the keyspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RangeBound {
    /// The open low end of the keyspace (everything is `>= Min`).
    Min,
    /// A concrete boundary key.
    Key(Vec<u8>),
    /// The open high end of the keyspace (everything is `< Max`).
    Max,
}

impl RangeBound {
    /// A boundary at the given key bytes.
    pub fn key(bytes: impl Into<Vec<u8>>) -> Self {
        RangeBound::Key(bytes.into())
    }

    /// Total order over keyspace positions: `Min < every Key < Max`, with keys
    /// compared lexicographically. This is what makes both `contains` and
    /// `overlaps` plain comparisons.
    fn position(&self) -> Position<'_> {
        match self {
            RangeBound::Min => Position::Min,
            RangeBound::Key(k) => Position::Key(k),
            RangeBound::Max => Position::Max,
        }
    }
}

impl Ord for RangeBound {
    fn cmp(&self, other: &Self) -> Ordering {
        self.position().cmp(&other.position())
    }
}

impl PartialOrd for RangeBound {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl std::fmt::Display for RangeBound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Min => f.write_str("Min"),
            Self::Max => f.write_str("Max"),
            Self::Key(bytes) => {
                f.write_str("0x")?;
                for byte in bytes {
                    write!(f, "{byte:02x}")?;
                }
                Ok(())
            }
        }
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Position<'a> {
    Min,
    Key(&'a [u8]),
    Max,
}

/// The half-open `[lower, upper)` partition a range owns.
///
/// Half-open bounds tile the keyspace without gaps or double-cover: adjacent
/// ranges share a boundary key that belongs to exactly one of them. `lower` must
/// be strictly below `upper`, so an empty or inverted range cannot be
/// constructed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeBounds {
    lower: RangeBound,
    upper: RangeBound,
}

impl Ord for RangeBounds {
    fn cmp(&self, other: &Self) -> Ordering {
        self.lower
            .cmp(&other.lower)
            .then_with(|| self.upper.cmp(&other.upper))
    }
}

impl PartialOrd for RangeBounds {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeBoundsError;

impl std::fmt::Display for RangeBoundsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "range lower bound must be strictly below the upper bound"
        )
    }
}

impl std::error::Error for RangeBoundsError {}

impl RangeBounds {
    /// Bounds from an explicit `[lower, upper)` pair. Errors if the range would
    /// be empty or inverted (`lower >= upper`).
    pub fn new(lower: RangeBound, upper: RangeBound) -> Result<Self, RangeBoundsError> {
        if lower.position() >= upper.position() {
            return Err(RangeBoundsError);
        }
        Ok(Self { lower, upper })
    }

    /// The whole keyspace, `[Min, Max)` — a single range covering a collection.
    pub fn full() -> Self {
        Self {
            lower: RangeBound::Min,
            upper: RangeBound::Max,
        }
    }

    pub fn lower(&self) -> &RangeBound {
        &self.lower
    }

    pub fn upper(&self) -> &RangeBound {
        &self.upper
    }

    /// Does `key` fall inside this half-open range? Lower bound inclusive, upper
    /// bound exclusive — the routing predicate.
    pub fn contains(&self, key: &[u8]) -> bool {
        let key = Position::Key(key);
        self.lower.position() <= key && key < self.upper.position()
    }

    /// Do these two ranges share any key? Used to keep a collection's ranges
    /// non-overlapping so routing resolves to exactly one owner.
    pub fn overlaps(&self, other: &RangeBounds) -> bool {
        self.lower.position() < other.upper.position()
            && other.lower.position() < self.upper.position()
    }

    /// The exact half-open range shared by these bounds, if any.
    pub fn intersection(&self, other: &RangeBounds) -> Option<RangeBounds> {
        if !self.overlaps(other) {
            return None;
        }
        let lower = if self.lower.position() >= other.lower.position() {
            self.lower.clone()
        } else {
            other.lower.clone()
        };
        let upper = if self.upper.position() <= other.upper.position() {
            self.upper.clone()
        } else {
            other.upper.clone()
        };
        Some(RangeBounds { lower, upper })
    }

    /// Split this `[lower, upper)` range at `at` into a lower child
    /// `[lower, at)` and an upper child `[at, upper)`. The split point must fall
    /// **strictly inside** the range (`lower < at < upper`); a point at or
    /// outside a bound would carve off an empty child and is rejected with
    /// [`RangeBoundsError`]. The two children tile the original exactly — no gap,
    /// no overlap — which is what lets a [split-and-move](super::move_range) shrink
    /// the retained child and create the moved child without making routing
    /// ambiguous.
    pub fn split_at(&self, at: &[u8]) -> Result<(RangeBounds, RangeBounds), RangeBoundsError> {
        let at_pos = Position::Key(at);
        if at_pos <= self.lower.position() || at_pos >= self.upper.position() {
            return Err(RangeBoundsError);
        }
        let lower = RangeBounds {
            lower: self.lower.clone(),
            upper: RangeBound::key(at.to_vec()),
        };
        let upper = RangeBounds {
            lower: RangeBound::key(at.to_vec()),
            upper: self.upper.clone(),
        };
        Ok((lower, upper))
    }
}

impl std::fmt::Display for RangeBounds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}, {})", self.lower, self.upper)
    }
}

/// Monotonic write version of a single catalog entry.
///
/// Every accepted update to a range bumps its version. An update that does not
/// strictly advance the version is stale and is rejected — this is the
/// compare-and-advance rule that makes catalog replication safe regardless of
/// delivery order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct CatalogVersion(u64);

impl CatalogVersion {
    /// The version a range is created at.
    pub fn initial() -> Self {
        Self(1)
    }

    pub fn value(self) -> u64 {
        self.0
    }

    fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl std::fmt::Display for CatalogVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Fencing epoch for a range's write authority.
///
/// Distinct from [`CatalogVersion`]: the version advances on *any* catalog edit,
/// but the epoch advances only when **write authority moves** (a new owner). A
/// WAL/logical record stamped with an epoch older than the catalog's current
/// epoch is from a fenced old owner and must be rejected (ADR 0037, "fencing is
/// enforced below routing").
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct OwnershipEpoch(u64);

impl OwnershipEpoch {
    /// The epoch a range is created at.
    pub fn initial() -> Self {
        Self(1)
    }

    pub fn value(self) -> u64 {
        self.0
    }

    fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl std::fmt::Display for OwnershipEpoch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Placement metadata the rebalancer reads when planning transitions.
///
/// The MVP carries the range's replication factor plus a free-form attribute map
/// for region/zone/operator-weight hints. It is descriptive control-plane data,
/// not an authorization source.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlacementMetadata {
    replication_factor: usize,
    attributes: BTreeMap<String, String>,
}

impl PlacementMetadata {
    /// Placement with a target replication factor and no attributes.
    pub fn with_replication_factor(replication_factor: usize) -> Self {
        Self {
            replication_factor,
            attributes: BTreeMap::new(),
        }
    }

    /// Attach a placement attribute (e.g. `region` → `us-east-1`).
    pub fn with_attribute(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.attributes.insert(key.into(), value.into());
        self
    }

    pub fn replication_factor(&self) -> usize {
        self.replication_factor
    }

    pub fn attribute(&self, key: &str) -> Option<&str> {
        self.attributes.get(key).map(String::as_str)
    }
}

/// One owned shard/range: the catalog's unit of routing and fencing.
///
/// An entry is self-describing — it carries its collection, range id, mode,
/// bounds, owner, replicas, epoch, version, and placement — so a data member
/// that receives it by replication can route and fence without consulting any
/// other state. New ownership states are produced as *transitions* off an
/// existing entry ([`transfer_to`](Self::transfer_to),
/// [`update_replicas`](Self::update_replicas),
/// [`update_placement`](Self::update_placement)), each of which advances the
/// version — and, for an owner change, the fencing epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeOwnership {
    collection: CollectionId,
    collection_group: CollectionGroupId,
    placement_authority: PlacementAuthorityId,
    range_id: RangeId,
    shard_key_mode: ShardKeyMode,
    bounds: RangeBounds,
    range_bounds: Option<RangeBounds>,
    logical_partition_id: Option<String>,
    owner: NodeIdentity,
    replicas: Vec<NodeIdentity>,
    compressed_archive_replicas: Vec<NodeIdentity>,
    epoch: OwnershipEpoch,
    version: CatalogVersion,
    placement: PlacementMetadata,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotMirrorCandidate {
    node: NodeIdentity,
    durable_lsn: u64,
}

impl HotMirrorCandidate {
    pub fn new(node: NodeIdentity, durable_lsn: u64) -> Self {
        Self { node, durable_lsn }
    }

    pub fn node(&self) -> &NodeIdentity {
        &self.node
    }

    pub fn durable_lsn(&self) -> u64 {
        self.durable_lsn
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HotMirrorPromotionRefusal {
    NotReplica {
        candidate: NodeIdentity,
        role: RangeRole,
    },
    WatermarkNotCovered {
        candidate_lsn: u64,
        watermark: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotMirrorPromotion {
    previous: RangeOwnership,
    promoted: RangeOwnership,
}

impl HotMirrorPromotion {
    pub fn previous(&self) -> &RangeOwnership {
        &self.previous
    }

    pub fn promoted(&self) -> &RangeOwnership {
        &self.promoted
    }
}

impl RangeOwnership {
    /// The initial ownership state for a freshly created range: version and
    /// epoch both at their [`initial`](CatalogVersion::initial) values.
    #[allow(clippy::too_many_arguments)]
    pub fn establish(
        collection: CollectionId,
        range_id: RangeId,
        shard_key_mode: ShardKeyMode,
        bounds: RangeBounds,
        owner: NodeIdentity,
        replicas: impl IntoIterator<Item = NodeIdentity>,
        placement: PlacementMetadata,
    ) -> Self {
        let collection_group = CollectionGroupId::for_collection(&collection);
        Self {
            collection,
            collection_group,
            placement_authority: PlacementAuthorityId::default_global(),
            range_id,
            shard_key_mode,
            bounds,
            range_bounds: None,
            logical_partition_id: None,
            owner,
            replicas: replicas.into_iter().collect(),
            compressed_archive_replicas: Vec::new(),
            epoch: OwnershipEpoch::initial(),
            version: CatalogVersion::initial(),
            placement,
        }
    }

    pub fn collection(&self) -> &CollectionId {
        &self.collection
    }

    pub fn collection_group(&self) -> &CollectionGroupId {
        &self.collection_group
    }

    pub fn placement_authority(&self) -> &PlacementAuthorityId {
        &self.placement_authority
    }

    pub fn range_id(&self) -> RangeId {
        self.range_id
    }

    pub fn shard_key_mode(&self) -> ShardKeyMode {
        self.shard_key_mode
    }

    pub fn bounds(&self) -> &RangeBounds {
        &self.bounds
    }

    /// Explicit ordered byte [`RangeBounds`] attached for partition-aware routing
    /// and pruned scatter (ADR 0089 Step 3).
    pub fn range_bounds(&self) -> Option<&RangeBounds> {
        self.range_bounds.as_ref()
    }

    /// Logical partition identifier owning this physical range, if assigned.
    pub fn logical_partition_id(&self) -> Option<&str> {
        self.logical_partition_id.as_deref()
    }

    pub fn owner(&self) -> &NodeIdentity {
        &self.owner
    }

    pub fn replicas(&self) -> &[NodeIdentity] {
        &self.replicas
    }

    /// Promotable hot mirrors for this range. These are caught-up copies that
    /// may become owner through a fenced promotion; they are not write
    /// authorities while listed here.
    pub fn hot_mirror_replicas(&self) -> &[NodeIdentity] {
        &self.replicas
    }

    /// Restore-only compressed archive replicas. These copies are retained for
    /// recovery and must not be treated as promotion candidates until a later
    /// validation step proves them usable.
    pub fn compressed_archive_replicas(&self) -> &[NodeIdentity] {
        &self.compressed_archive_replicas
    }

    pub fn epoch(&self) -> OwnershipEpoch {
        self.epoch
    }

    pub fn version(&self) -> CatalogVersion {
        self.version
    }

    pub fn placement(&self) -> &PlacementMetadata {
        &self.placement
    }

    pub fn with_collection_group(mut self, collection_group: CollectionGroupId) -> Self {
        self.collection_group = collection_group;
        self
    }

    pub fn with_placement_authority(mut self, placement_authority: PlacementAuthorityId) -> Self {
        self.placement_authority = placement_authority;
        self
    }

    /// Attach explicit ordered byte [`RangeBounds`] for partition-aware routing
    /// and pruned scatter without changing ownership epoch or catalog version.
    pub fn with_range_bounds(mut self, bounds: RangeBounds) -> Self {
        self.range_bounds = Some(bounds);
        self
    }

    /// Attach a non-empty logical partition identifier to this physical range.
    /// Blank or whitespace-only values are rejected to `None` (fail-closed).
    pub fn with_logical_partition_id(mut self, partition_id: impl Into<String>) -> Self {
        let id = partition_id.into();
        self.logical_partition_id = (!id.trim().is_empty()).then_some(id);
        self
    }

    /// A transition that moves write authority to `new_owner` with `new_replicas`.
    /// Advances **both** the version (it is a catalog write) and the ownership
    /// epoch (write authority moved, so any old owner is fenced).
    pub fn transfer_to(
        &self,
        new_owner: NodeIdentity,
        new_replicas: impl IntoIterator<Item = NodeIdentity>,
    ) -> Self {
        Self {
            owner: new_owner,
            replicas: new_replicas.into_iter().collect(),
            epoch: self.epoch.next(),
            version: self.version.next(),
            ..self.clone()
        }
    }

    /// Promote a hot mirror only if it is a current replica and its durable
    /// frontier covers the range commit watermark. The accepted path delegates
    /// to [`transfer_to`](Self::transfer_to), so publishing the promotion bumps
    /// the ownership epoch before the new owner can pass the write gate.
    pub fn promote_hot_mirror(
        &self,
        candidate: &HotMirrorCandidate,
        commit_watermark: u64,
    ) -> Result<HotMirrorPromotion, HotMirrorPromotionRefusal> {
        let role = self.role_of(candidate.node());
        if role != RangeRole::Replica {
            return Err(HotMirrorPromotionRefusal::NotReplica {
                candidate: candidate.node().clone(),
                role,
            });
        }
        if candidate.durable_lsn() < commit_watermark {
            return Err(HotMirrorPromotionRefusal::WatermarkNotCovered {
                candidate_lsn: candidate.durable_lsn(),
                watermark: commit_watermark,
            });
        }

        let new_replicas = std::iter::once(self.owner().clone())
            .chain(
                self.replicas()
                    .iter()
                    .filter(|replica| *replica != candidate.node())
                    .cloned(),
            )
            .collect::<Vec<_>>();
        Ok(HotMirrorPromotion {
            previous: self.clone(),
            promoted: self.transfer_to(candidate.node().clone(), new_replicas),
        })
    }

    /// A transition that changes only the replica set. Advances the version but
    /// **not** the epoch: write authority did not move, so no owner is fenced.
    pub fn update_replicas(&self, new_replicas: impl IntoIterator<Item = NodeIdentity>) -> Self {
        Self {
            replicas: new_replicas.into_iter().collect(),
            version: self.version.next(),
            ..self.clone()
        }
    }

    /// A transition that changes the restore-only archive replica set. Advances
    /// the version but not the epoch because write authority did not move.
    pub fn with_compressed_archive_replicas(
        &self,
        archive_replicas: impl IntoIterator<Item = NodeIdentity>,
    ) -> Self {
        Self {
            compressed_archive_replicas: archive_replicas.into_iter().collect(),
            version: self.version.next(),
            ..self.clone()
        }
    }

    /// A transition that changes both non-owner replica roles together.
    pub fn update_replica_roles(
        &self,
        hot_mirror_replicas: impl IntoIterator<Item = NodeIdentity>,
        compressed_archive_replicas: impl IntoIterator<Item = NodeIdentity>,
    ) -> Self {
        Self {
            replicas: hot_mirror_replicas.into_iter().collect(),
            compressed_archive_replicas: compressed_archive_replicas.into_iter().collect(),
            version: self.version.next(),
            ..self.clone()
        }
    }

    /// A transition that changes only placement metadata. Advances the version
    /// but not the epoch.
    pub fn update_placement(&self, placement: PlacementMetadata) -> Self {
        Self {
            placement,
            version: self.version.next(),
            ..self.clone()
        }
    }

    /// A transition that **re-bounds** the range without moving write authority —
    /// the retained-child step of a range split, which narrows this entry to the
    /// keys its owner keeps while a sibling entry takes the carved-off subrange.
    /// Advances the version but **not** the epoch: the same owner keeps writing
    /// the retained keys, so no one is fenced.
    pub fn with_bounds(&self, bounds: RangeBounds) -> Self {
        Self {
            bounds,
            version: self.version.next(),
            ..self.clone()
        }
    }

    /// This node's [`RangeRole`] for *this* range (issue #990).
    ///
    /// A data member is the single writer ([`Owner`](RangeRole::Owner)) of a
    /// range, holds a read/catch-up copy ([`Replica`](RangeRole::Replica)), or
    /// holds no copy at all ([`NoCopy`](RangeRole::NoCopy)). The role is
    /// per-range, not a global node role: the same node can be owner of one
    /// range, replica of another, and uninvolved in a third — which is why this
    /// is the input to the ownership-aware public-write gate rather than the
    /// instance-wide [`WriteGate`](crate::runtime::write_gate::WriteGate).
    pub fn role_of(&self, node: &NodeIdentity) -> RangeRole {
        if self.owner == *node {
            RangeRole::Owner
        } else if self.replicas.iter().any(|replica| replica == node) {
            RangeRole::Replica
        } else if self
            .compressed_archive_replicas
            .iter()
            .any(|archive_replica| archive_replica == node)
        {
            RangeRole::ArchiveReplica
        } else {
            RangeRole::NoCopy
        }
    }

    /// This node's non-owner replica role for this range, if it has one.
    pub fn replica_role_of(&self, node: &NodeIdentity) -> Option<ReplicaRole> {
        if self.replicas.iter().any(|replica| replica == node) {
            Some(ReplicaRole::HotMirror)
        } else if self
            .compressed_archive_replicas
            .iter()
            .any(|replica| replica == node)
        {
            Some(ReplicaRole::CompressedArchive)
        } else {
            None
        }
    }

    fn validate_replica_roles(&self) -> Result<(), CatalogError> {
        let mut seen = BTreeSet::new();
        for replica in &self.replicas {
            if replica == &self.owner || !seen.insert(replica) {
                return Err(CatalogError::InvalidReplicaRoles {
                    collection: self.collection.clone(),
                    range_id: self.range_id,
                });
            }
        }
        for replica in &self.compressed_archive_replicas {
            if replica == &self.owner || !seen.insert(replica) {
                return Err(CatalogError::InvalidReplicaRoles {
                    collection: self.collection.clone(),
                    range_id: self.range_id,
                });
            }
        }
        Ok(())
    }
}

/// The explicit role of a non-owner range replica.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaRole {
    /// A caught-up copy that can be considered for fenced promotion. It is not a
    /// write authority until promotion installs it as owner.
    HotMirror,
    /// A compressed restore copy. It is restore-only until separate validation
    /// proves it can safely rejoin the hot set.
    CompressedArchive,
}

impl ReplicaRole {
    pub fn is_promotion_candidate(self) -> bool {
        matches!(self, ReplicaRole::HotMirror)
    }

    pub fn is_restore_only(self) -> bool {
        matches!(self, ReplicaRole::CompressedArchive)
    }
}

/// A data member's role for one specific range (issue #990, PRD #987).
///
/// Distinguishes the three positions a node can hold relative to a range, which
/// the ownership-aware write gate
/// ([`admit_public_write`](ShardOwnershipCatalog::admit_public_write)) turns
/// into an allow/reject decision: only the current [`Owner`](Self::Owner) may
/// take a *public* write for the range; a [`Replica`](Self::Replica) and a
/// [`NoCopy`](Self::NoCopy) node both reject it and the caller must route to the
/// owner. (A replica still applies the owner's changes through the privileged
/// internal apply path — that path is gated by the range-authority fence from
/// issue #991, not by this public gate.)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeRole {
    /// The current single writer for the range — the only role a public write
    /// may land on.
    Owner,
    /// Holds a read/catch-up copy but is not the writer. Public writes are
    /// rejected and routed to the owner; replicated changes still flow in via
    /// the privileged internal apply path.
    Replica,
    /// Holds a compressed archive copy. Archive replicas are recovery sources
    /// only after restore, checksum validation, and watermark validation.
    ArchiveReplica,
    /// Holds no copy of the range at all.
    NoCopy,
}

impl RangeRole {
    /// Whether this role may accept a *public* write for the range. Only the
    /// owner may; replica and no-copy may not.
    pub fn may_write_public(self) -> bool {
        matches!(self, RangeRole::Owner)
    }

    pub fn is_direct_promotion_candidate(self) -> bool {
        matches!(self, RangeRole::Replica)
    }

    fn label(self) -> &'static str {
        match self {
            RangeRole::Owner => "owner",
            RangeRole::Replica => "replica",
            RangeRole::ArchiveReplica => "archive-replica",
            RangeRole::NoCopy => "no-copy",
        }
    }
}

/// Whether an accepted update created a new range or advanced an existing one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateOutcome {
    /// The range did not exist and was created at this version.
    Created,
    /// An existing range advanced to a newer version.
    Updated,
}

/// Why a catalog update was rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    /// The update's version did not strictly advance the range's current
    /// version — a stale or out-of-order write. Carries both versions so the
    /// caller (or a replica) can see how far behind it was.
    StaleVersion {
        collection: CollectionId,
        range_id: RangeId,
        current: CatalogVersion,
        attempted: CatalogVersion,
    },
    /// The entry's shard key mode disagrees with the collection's declared mode.
    /// A collection is hash- *or* ordered-partitioned, never both.
    ShardKeyModeMismatch {
        collection: CollectionId,
        declared: ShardKeyMode,
        attempted: ShardKeyMode,
    },
    /// Creating this range would overlap an existing range of the same
    /// collection, which would make routing ambiguous.
    OverlappingRange {
        collection: CollectionId,
        existing: RangeId,
        attempted: RangeId,
    },
    /// The owner was also listed as a non-owner replica, or one node appeared in
    /// more than one replica role. That would blur the single-writer invariant.
    InvalidReplicaRoles {
        collection: CollectionId,
        range_id: RangeId,
    },
}

impl std::fmt::Display for CatalogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StaleVersion {
                collection,
                range_id,
                current,
                attempted,
            } => write!(
                f,
                "stale catalog update for {collection}/{range_id}: current version {current}, attempted {attempted}"
            ),
            Self::ShardKeyModeMismatch {
                collection,
                declared,
                attempted,
            } => write!(
                f,
                "collection {collection} is declared {declared:?} but range uses {attempted:?}"
            ),
            Self::OverlappingRange {
                collection,
                existing,
                attempted,
            } => write!(
                f,
                "range {attempted} overlaps existing range {existing} of collection {collection}"
            ),
            Self::InvalidReplicaRoles {
                collection,
                range_id,
            } => write!(
                f,
                "range {range_id} of collection {collection} has invalid replica role metadata"
            ),
        }
    }
}

impl std::error::Error for CatalogError {}

/// Why an ownership-aware *public* write was rejected (issue #990).
///
/// This is a **routing/ownership** error, deliberately distinct from the
/// instance-wide read-only rejection raised by
/// [`WriteGate`](crate::runtime::write_gate::WriteGate): a replica/non-holder
/// rejecting a public write is not "this node is read-only", it is "this node is
/// not the authority for *this range* — route to the owner". Crucially, none of
/// these rejections fall back to the privileged internal replica-apply path; a
/// public write that is not for this node's owned range never reaches storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RangeWriteReject {
    /// No range of the collection covers the routed key, so the write cannot be
    /// placed. The caller must (re)resolve routing against a fresher catalog.
    NoRange { collection: CollectionId },
    /// This node holds the range but is not its owner (a [`Replica`]), or holds
    /// no copy at all ([`NoCopy`]). Either way a public write must be routed to
    /// `owner`, never applied locally.
    ///
    /// [`Replica`]: RangeRole::Replica
    /// [`NoCopy`]: RangeRole::NoCopy
    NotOwner {
        collection: CollectionId,
        range_id: RangeId,
        role: RangeRole,
        owner: NodeIdentity,
    },
    /// This node *is* the range owner, but the write was authorised under an
    /// ownership epoch that no longer matches the catalog — a write fenced out
    /// because ownership has since moved (its epoch advanced). Carries both
    /// epochs so the caller can see how far the routing decision was behind.
    StaleEpoch {
        collection: CollectionId,
        range_id: RangeId,
        expected: OwnershipEpoch,
        current: OwnershipEpoch,
    },
}

impl std::fmt::Display for RangeWriteReject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoRange { collection } => write!(
                f,
                "no range of collection {collection} covers the routed key — re-resolve routing"
            ),
            Self::NotOwner {
                collection,
                range_id,
                role,
                owner,
            } => write!(
                f,
                "this node is {} of {collection}/{range_id}, not its owner — route the write to {owner}",
                role.label()
            ),
            Self::StaleEpoch {
                collection,
                range_id,
                expected,
                current,
            } => write!(
                f,
                "stale ownership epoch for {collection}/{range_id}: write authorised under epoch {expected}, current is {current}"
            ),
        }
    }
}

impl std::error::Error for RangeWriteReject {}

/// The global shard ownership catalog held by every data member.
///
/// This single type plays both roles in ADR 0037's model: it is the authoritative
/// state the Cluster Supervisor leader writes through, and it is the replica each
/// data member holds and routes against. Both write through
/// [`apply_update`](Self::apply_update), so the stale-version rejection that
/// makes leader writes versioned is the *same* rule that makes replica
/// application order-independent. Nothing here needs user-data sharding to find
/// an entry: ranges are indexed per collection by `RangeId` and by sorted
/// non-overlapping bounds so routing ([`route`](Self::route)) and overlap checks
/// run in `O(log R_coll)` via binary search.
#[derive(Debug, Clone)]
struct IndexedRangeBound {
    bounds: RangeBounds,
    range_id: RangeId,
}

#[derive(Debug, Clone, Default)]
struct CollectionRanges {
    /// Ranges keyed by `RangeId` so `ranges_for` and `entries` iterate in
    /// exact `RangeId` order without scanning unrelated collections.
    by_id: BTreeMap<RangeId, RangeOwnership>,
    /// Non-overlapping range bounds sorted by `bounds.lower` (and therefore
    /// strictly increasing in `bounds.upper`) for `O(log R_coll)` routing and
    /// `O(log R_coll)` sibling-overlap checks.
    by_bounds: Vec<IndexedRangeBound>,
    /// Non-overlapping explicit partition `range_bounds` sorted by `lower` for
    /// `O(log R_coll)` ordered-key routing and overlap checks.
    by_explicit_bounds: Vec<IndexedRangeBound>,
}

fn overlapping_in_index(
    index: &[IndexedRangeBound],
    bounds: &RangeBounds,
    self_id: RangeId,
) -> Option<RangeId> {
    let new_lower = bounds.lower().position();
    let new_upper = bounds.upper().position();
    let start = index.partition_point(|existing| existing.bounds.upper().position() <= new_lower);
    for existing in &index[start..] {
        if existing.bounds.lower().position() >= new_upper {
            break;
        }
        if existing.range_id != self_id {
            return Some(existing.range_id);
        }
    }
    None
}

fn replace_indexed_bound(
    index: &mut Vec<IndexedRangeBound>,
    range_id: RangeId,
    old_lower: Option<&RangeBound>,
    new_bounds: Option<&RangeBounds>,
) {
    if let Some(old_lower) = old_lower {
        let old_pos = old_lower.position();
        let old_idx = index
            .binary_search_by(|b| b.bounds.lower().position().cmp(&old_pos))
            .ok()
            .filter(|&idx| index[idx].range_id == range_id)
            .or_else(|| index.iter().position(|b| b.range_id == range_id));
        if let Some(idx) = old_idx {
            index.remove(idx);
        }
    }
    if let Some(new_bounds) = new_bounds {
        let insert_idx =
            index.partition_point(|b| b.bounds.lower().position() < new_bounds.lower().position());
        index.insert(
            insert_idx,
            IndexedRangeBound {
                bounds: new_bounds.clone(),
                range_id,
            },
        );
    }
}

#[derive(Debug, Clone, Default)]
pub struct ShardOwnershipCatalog {
    /// Declared shard key mode per collection. A collection is recorded here the
    /// moment its first range is created (or via [`declare_collection`]).
    ///
    /// [`declare_collection`]: Self::declare_collection
    collections: BTreeMap<CollectionId, ShardKeyMode>,
    ranges: BTreeMap<CollectionId, CollectionRanges>,
    total_ranges: usize,
}

impl ShardOwnershipCatalog {
    /// An empty catalog — a cluster with no collections placed yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Declare a collection's shard key mode up front. Hash is the default, so
    /// this is mainly how an operator opts a collection into
    /// [`Ordered`](ShardKeyMode::Ordered) mode before any range exists. Declaring
    /// the same mode twice is idempotent; redeclaring a different mode for a
    /// collection that already has a mode is a [`ShardKeyModeMismatch`].
    ///
    /// [`ShardKeyModeMismatch`]: CatalogError::ShardKeyModeMismatch
    pub fn declare_collection(
        &mut self,
        collection: CollectionId,
        mode: ShardKeyMode,
    ) -> Result<(), CatalogError> {
        match self.collections.get(&collection) {
            Some(&declared) if declared != mode => Err(CatalogError::ShardKeyModeMismatch {
                collection,
                declared,
                attempted: mode,
            }),
            _ => {
                self.collections.insert(collection, mode);
                Ok(())
            }
        }
    }

    /// The declared shard key mode of `collection`, if it has any ranges or was
    /// explicitly declared.
    pub fn shard_key_mode(&self, collection: &CollectionId) -> Option<ShardKeyMode> {
        self.collections.get(collection).copied()
    }

    /// Apply a versioned ownership update — the single write path for both leader
    /// writes and replica application.
    ///
    /// Creation (the range does not yet exist) auto-declares the collection's
    /// mode from the entry and checks the new range does not overlap a sibling.
    /// Updating an existing range requires the entry's version to **strictly
    /// advance** the current version; anything else is a
    /// [`StaleVersion`](CatalogError::StaleVersion) rejection that leaves the
    /// catalog untouched. Either way the entry's mode must match the collection's
    /// declared mode.
    pub fn apply_update(&mut self, entry: RangeOwnership) -> Result<UpdateOutcome, CatalogError> {
        entry.validate_replica_roles()?;

        // Mode must agree with the collection (auto-declared on first range).
        match self.collections.get(entry.collection()) {
            Some(&declared) if declared != entry.shard_key_mode() => {
                return Err(CatalogError::ShardKeyModeMismatch {
                    collection: entry.collection().clone(),
                    declared,
                    attempted: entry.shard_key_mode(),
                });
            }
            _ => {}
        }

        let range_id = entry.range_id();
        let existing_current = self
            .ranges
            .get(entry.collection())
            .and_then(|coll| coll.by_id.get(&range_id));
        match existing_current {
            Some(current) => {
                if entry.version() <= current.version() {
                    return Err(CatalogError::StaleVersion {
                        collection: entry.collection().clone(),
                        range_id,
                        current: current.version(),
                        attempted: entry.version(),
                    });
                }
                if let Some(existing) = self.overlapping_sibling(&entry) {
                    return Err(CatalogError::OverlappingRange {
                        collection: entry.collection().clone(),
                        existing,
                        attempted: range_id,
                    });
                }
                let old_lower =
                    (current.bounds() != entry.bounds()).then(|| current.bounds().lower().clone());
                let explicit_changed = current.range_bounds() != entry.range_bounds();
                let old_explicit_lower = explicit_changed
                    .then(|| current.range_bounds().map(|b| b.lower().clone()))
                    .flatten();
                let collection = entry.collection().clone();
                let mode = entry.shard_key_mode();
                self.collections.insert(collection.clone(), mode);
                let coll = self.ranges.entry(collection).or_default();
                if let Some(old_lower) = old_lower {
                    replace_indexed_bound(
                        &mut coll.by_bounds,
                        range_id,
                        Some(&old_lower),
                        Some(entry.bounds()),
                    );
                }
                if explicit_changed {
                    replace_indexed_bound(
                        &mut coll.by_explicit_bounds,
                        range_id,
                        old_explicit_lower.as_ref(),
                        entry.range_bounds(),
                    );
                }
                coll.by_id.insert(range_id, entry);
                Ok(UpdateOutcome::Updated)
            }
            None => {
                // Creating a range: it must not overlap any sibling range of the
                // same collection, or routing would be ambiguous.
                if let Some(existing) = self.overlapping_sibling(&entry) {
                    return Err(CatalogError::OverlappingRange {
                        collection: entry.collection().clone(),
                        existing,
                        attempted: range_id,
                    });
                }
                let collection = entry.collection().clone();
                let mode = entry.shard_key_mode();
                self.collections.insert(collection.clone(), mode);
                let coll = self.ranges.entry(collection).or_default();
                replace_indexed_bound(&mut coll.by_bounds, range_id, None, Some(entry.bounds()));
                if let Some(explicit) = entry.range_bounds() {
                    replace_indexed_bound(
                        &mut coll.by_explicit_bounds,
                        range_id,
                        None,
                        Some(explicit),
                    );
                }
                coll.by_id.insert(range_id, entry);
                self.total_ranges += 1;
                Ok(UpdateOutcome::Created)
            }
        }
    }

    fn overlapping_sibling(&self, entry: &RangeOwnership) -> Option<RangeId> {
        let coll = self.ranges.get(entry.collection())?;
        if let Some(existing) =
            overlapping_in_index(&coll.by_bounds, entry.bounds(), entry.range_id())
        {
            return Some(existing);
        }
        if let Some(explicit) = entry.range_bounds() {
            return overlapping_in_index(&coll.by_explicit_bounds, explicit, entry.range_id());
        }
        None
    }

    /// The current ownership of one range, addressed directly by identity — no
    /// routing required, because the catalog is what routing is built on.
    pub fn range(&self, collection: &CollectionId, range_id: RangeId) -> Option<&RangeOwnership> {
        self.ranges.get(collection)?.by_id.get(&range_id)
    }

    /// Every range of `collection`, in range-id order.
    pub fn ranges_for<'a>(
        &'a self,
        collection: &CollectionId,
    ) -> impl Iterator<Item = &'a RangeOwnership> {
        self.ranges
            .get(collection)
            .into_iter()
            .flat_map(|coll| coll.by_id.values())
    }

    /// Route a normalized range key to the range that owns it — the catalog read
    /// every routing decision makes. Returns the owning [`RangeOwnership`] (whose
    /// `owner`, `epoch`, and `replicas` the caller uses to send and fence the
    /// write), or `None` if no range covers the key yet.
    pub fn route(&self, collection: &CollectionId, key: &[u8]) -> Option<&RangeOwnership> {
        let coll = self.ranges.get(collection)?;
        let idx = coll
            .by_bounds
            .partition_point(|entry| entry.bounds.lower().position() <= Position::Key(key));
        let candidate = coll.by_bounds.get(idx.checked_sub(1)?)?;
        if candidate.bounds.contains(key) {
            coll.by_id.get(&candidate.range_id)
        } else {
            None
        }
    }

    /// Route a logical shard key according to the collection's declared mode.
    ///
    /// Ordered collections route the shard key bytes directly. Hash collections
    /// first map the shard key into a stable hash slot and route that slot's
    /// range key through the same `collection -> range` catalog.
    pub fn route_shard_key(
        &self,
        collection: &CollectionId,
        shard_key: &[u8],
    ) -> Option<&RangeOwnership> {
        match self.shard_key_mode(collection)? {
            ShardKeyMode::Ordered => self.route(collection, shard_key),
            ShardKeyMode::Hash => {
                let range_key = hash_shard_key_to_range_key(shard_key);
                self.route(collection, &range_key)
            }
        }
    }

    /// Route an order-preserving encoded key to its owning range (ADR 0089 Step 3).
    ///
    /// When ranges of `collection` carry explicit [`RangeOwnership::range_bounds`],
    /// matches strictly against those explicit byte bounds in `O(log R_coll)` time
    /// (failing closed with `None` if no explicit bound covers `encoded_key`).
    /// When ranges carry no explicit `range_bounds`, falls back to
    /// [`Self::route_shard_key`] (direct ordered bounds for `Ordered` collections
    /// or legacy BLAKE3 hash-slot routing for `Hash` collections).
    pub fn route_ordered_key(
        &self,
        collection: &CollectionId,
        encoded_key: &[u8],
    ) -> Option<&RangeOwnership> {
        let coll = self.ranges.get(collection)?;
        if !coll.by_explicit_bounds.is_empty() {
            let idx = coll.by_explicit_bounds.partition_point(|entry| {
                entry.bounds.lower().position() <= Position::Key(encoded_key)
            });
            let candidate = coll.by_explicit_bounds.get(idx.checked_sub(1)?)?;
            return candidate
                .bounds
                .contains(encoded_key)
                .then(|| coll.by_id.get(&candidate.range_id))
                .flatten();
        }
        self.route_shard_key(collection, encoded_key)
    }

    /// Return all ranges of `collection` intersecting `query_bounds` in canonical
    /// ascending bound order (tie-broken by [`RangeId`]) for exact pruned scatter.
    ///
    /// - Ranges with explicit [`RangeOwnership::range_bounds`] are included iff
    ///   their explicit bounds intersect `query_bounds`.
    /// - Ranges without explicit `range_bounds` in [`ShardKeyMode::Ordered`]
    ///   collections are included iff their primary [`RangeOwnership::bounds`]
    ///   intersect `query_bounds`.
    /// - Ranges without explicit `range_bounds` in [`ShardKeyMode::Hash`]
    ///   collections (unpartitioned or legacy hash-only) are always included so
    ///   ordered range queries never miss rows.
    pub fn ranges_overlapping_bounds(
        &self,
        collection: &CollectionId,
        query_bounds: &RangeBounds,
    ) -> Vec<&RangeOwnership> {
        let Some(coll) = self.ranges.get(collection) else {
            return Vec::new();
        };
        let mut matched: Vec<&RangeOwnership> = coll
            .by_id
            .values()
            .filter(|range| {
                if let Some(explicit) = range.range_bounds() {
                    explicit.overlaps(query_bounds)
                } else if range.shard_key_mode() == ShardKeyMode::Ordered {
                    range.bounds().overlaps(query_bounds)
                } else {
                    true
                }
            })
            .collect();
        matched.sort_by(|left, right| {
            let left_bounds = left.range_bounds().unwrap_or_else(|| left.bounds());
            let right_bounds = right.range_bounds().unwrap_or_else(|| right.bounds());
            left_bounds
                .cmp(right_bounds)
                .then_with(|| left.range_id().cmp(&right.range_id()))
        });
        matched
    }

    /// This node's [`RangeRole`] for a directly-addressed range (issue #990).
    /// Returns `None` when no such range exists in the catalog — distinct from
    /// [`NoCopy`](RangeRole::NoCopy), which means the range exists but this node
    /// holds no copy of it.
    pub fn role_at(
        &self,
        node: &NodeIdentity,
        collection: &CollectionId,
        range_id: RangeId,
    ) -> Option<RangeRole> {
        self.range(collection, range_id)
            .map(|range| range.role_of(node))
    }

    /// Ownership-aware gate for a **public** write (issue #990, PRD #987).
    ///
    /// Routes `key` to its range, then admits the write only when `node` is the
    /// range's current [`Owner`](RangeRole::Owner) **and** `expected_epoch`
    /// matches the range's current ownership epoch. On success returns the owned
    /// [`RangeOwnership`] (so the caller can proceed with the write against the
    /// authoritative epoch); otherwise a [`RangeWriteReject`] explaining why.
    ///
    /// This is the public surface's gate — the counterpart of the instance-wide
    /// [`WriteGate`](crate::runtime::write_gate::WriteGate) for multi-writer,
    /// per-range ownership. The internal replica-apply path does **not** consult
    /// it: replicated changes flow into a replica through the privileged apply
    /// path (fenced by issue #991's range-authority watermark), so a node that
    /// rejects a *public* write here can still legitimately apply the owner's
    /// replicated changes for the very same range.
    pub fn admit_public_write(
        &self,
        node: &NodeIdentity,
        collection: &CollectionId,
        key: &[u8],
        expected_epoch: OwnershipEpoch,
    ) -> Result<&RangeOwnership, RangeWriteReject> {
        let range =
            self.route_shard_key(collection, key)
                .ok_or_else(|| RangeWriteReject::NoRange {
                    collection: collection.clone(),
                })?;
        let role = range.role_of(node);
        if !role.may_write_public() {
            return Err(RangeWriteReject::NotOwner {
                collection: collection.clone(),
                range_id: range.range_id(),
                role,
                owner: range.owner().clone(),
            });
        }
        if expected_epoch != range.epoch() {
            return Err(RangeWriteReject::StaleEpoch {
                collection: collection.clone(),
                range_id: range.range_id(),
                expected: expected_epoch,
                current: range.epoch(),
            });
        }
        Ok(range)
    }

    /// Total number of owned ranges across all collections.
    pub fn range_count(&self) -> usize {
        self.total_ranges
    }

    /// All ranges, in `(collection, range_id)` order — the full catalog content
    /// a joining member adopts as its starting replica
    /// (see [`ControlPlaneSnapshot`](super::join::ControlPlaneSnapshot)).
    pub fn entries(&self) -> impl Iterator<Item = &RangeOwnership> {
        self.ranges.values().flat_map(|coll| coll.by_id.values())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collection(name: &str) -> CollectionId {
        CollectionId::new(name).unwrap()
    }

    fn ident(cn: &str) -> NodeIdentity {
        NodeIdentity::from_certificate_subject(cn).unwrap()
    }

    fn bounds(lower: &[u8], upper: &[u8]) -> RangeBounds {
        RangeBounds::new(RangeBound::key(lower), RangeBound::key(upper)).unwrap()
    }

    /// A hash range over `[lower, Max)` owned by `owner`.
    fn hash_range(coll: &CollectionId, id: u64, bnds: RangeBounds, owner: &str) -> RangeOwnership {
        RangeOwnership::establish(
            coll.clone(),
            RangeId::new(id),
            ShardKeyMode::Hash,
            bnds,
            ident(owner),
            [ident("CN=replica-1")],
            PlacementMetadata::with_replication_factor(3),
        )
    }

    fn single_hash_slot_bounds(key: &[u8]) -> RangeBounds {
        let slot = super::super::slot::hash_shard_key_to_slot(key);
        let lower = RangeBound::key(slot.range_key());
        let upper = match slot.value().checked_add(1) {
            Some(next) if next < super::super::slot::PRODUCTION_HASH_SLOT_COUNT => {
                RangeBound::key(super::super::slot::HashSlot::new(next).unwrap().range_key())
            }
            _ => RangeBound::Max,
        };
        RangeBounds::new(lower, upper).unwrap()
    }

    #[test]
    fn hot_mirror_behind_commit_watermark_cannot_be_promoted() {
        let orders = collection("orders");
        let current = hash_range(&orders, 1, RangeBounds::full(), "CN=owner-a");
        let candidate = HotMirrorCandidate::new(ident("CN=replica-1"), 99);

        assert_eq!(
            current.promote_hot_mirror(&candidate, 100),
            Err(HotMirrorPromotionRefusal::WatermarkNotCovered {
                candidate_lsn: 99,
                watermark: 100,
            }),
        );
    }

    #[test]
    fn hot_mirror_covering_watermark_can_be_selected_for_promotion() {
        let orders = collection("orders");
        let current = hash_range(&orders, 1, RangeBounds::full(), "CN=owner-a");
        let candidate = HotMirrorCandidate::new(ident("CN=replica-1"), 100);

        let promotion = current.promote_hot_mirror(&candidate, 100).unwrap();

        assert_eq!(promotion.previous(), &current);
        assert_eq!(promotion.promoted().owner(), &ident("CN=replica-1"));
        assert_eq!(promotion.promoted().epoch(), current.epoch().next());
        assert_eq!(
            promotion.promoted().role_of(&ident("CN=owner-a")),
            RangeRole::Replica,
        );
    }

    #[test]
    fn hot_mirror_promotion_publishes_epoch_before_durable_writes() {
        let orders = collection("orders");
        let key = b"order-7";
        let current = hash_range(&orders, 1, single_hash_slot_bounds(key), "CN=owner-a");
        let old_epoch = current.epoch();
        let promotion = current
            .promote_hot_mirror(&HotMirrorCandidate::new(ident("CN=replica-1"), 120), 100)
            .unwrap();
        let new_epoch = promotion.promoted().epoch();
        let mut catalog = ShardOwnershipCatalog::new();
        catalog.apply_update(current).unwrap();
        catalog.apply_update(promotion.promoted().clone()).unwrap();

        assert_eq!(
            catalog
                .admit_public_write(&ident("CN=replica-1"), &orders, key, old_epoch)
                .unwrap_err(),
            RangeWriteReject::StaleEpoch {
                collection: orders.clone(),
                range_id: RangeId::new(1),
                expected: old_epoch,
                current: new_epoch,
            },
        );
        assert!(catalog
            .admit_public_write(&ident("CN=replica-1"), &orders, key, new_epoch)
            .is_ok());
    }

    #[test]
    fn hot_mirror_promotion_fences_old_owner_by_epoch() {
        let orders = collection("orders");
        let key = b"order-7";
        let current = hash_range(&orders, 1, single_hash_slot_bounds(key), "CN=owner-a");
        let old_epoch = current.epoch();
        let promotion = current
            .promote_hot_mirror(&HotMirrorCandidate::new(ident("CN=replica-1"), 120), 100)
            .unwrap();
        let mut catalog = ShardOwnershipCatalog::new();
        catalog.apply_update(current).unwrap();
        catalog.apply_update(promotion.promoted().clone()).unwrap();

        assert_eq!(
            catalog
                .admit_public_write(&ident("CN=owner-a"), &orders, key, old_epoch)
                .unwrap_err(),
            RangeWriteReject::NotOwner {
                collection: orders,
                range_id: RangeId::new(1),
                role: RangeRole::Replica,
                owner: ident("CN=replica-1"),
            },
        );
    }

    #[test]
    fn empty_catalog_creation() {
        let catalog = ShardOwnershipCatalog::new();
        assert_eq!(catalog.range_count(), 0);
        assert!(catalog.shard_key_mode(&collection("orders")).is_none());
    }

    #[test]
    fn hash_is_the_default_shard_key_mode() {
        // The first range of a collection auto-declares its mode; a range built
        // with the default mode lands the collection in Hash mode.
        assert_eq!(ShardKeyMode::default(), ShardKeyMode::Hash);

        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        catalog
            .apply_update(hash_range(&orders, 1, RangeBounds::full(), "CN=node-a"))
            .unwrap();
        assert_eq!(catalog.shard_key_mode(&orders), Some(ShardKeyMode::Hash));
    }

    #[test]
    fn hash_range_entry_routes_to_owner() {
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");

        // Two hash token ranges split at 0x80.
        catalog
            .apply_update(hash_range(
                &orders,
                1,
                RangeBounds::new(RangeBound::Min, RangeBound::key([0x80])).unwrap(),
                "CN=node-a",
            ))
            .unwrap();
        catalog
            .apply_update(hash_range(
                &orders,
                2,
                RangeBounds::new(RangeBound::key([0x80]), RangeBound::Max).unwrap(),
                "CN=node-b",
            ))
            .unwrap();

        // Routing reads expose the owner for a key without any user-data sharding.
        assert_eq!(
            catalog.route(&orders, &[0x10]).unwrap().owner(),
            &ident("CN=node-a")
        );
        assert_eq!(
            catalog.route(&orders, &[0x80]).unwrap().owner(),
            &ident("CN=node-b")
        );
        assert_eq!(
            catalog.route(&orders, &[0xff]).unwrap().owner(),
            &ident("CN=node-b")
        );
        // The routing read also exposes replicas and fencing epoch.
        let r = catalog.route(&orders, &[0x10]).unwrap();
        assert_eq!(r.replicas(), &[ident("CN=replica-1")]);
        assert_eq!(r.epoch(), OwnershipEpoch::initial());
    }

    #[test]
    fn hash_mode_routes_logical_shard_key_through_hash_slot() {
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        let key = b"tenant:42";
        catalog
            .apply_update(hash_range(
                &orders,
                1,
                single_hash_slot_bounds(key),
                "CN=node-a",
            ))
            .unwrap();

        let routed = catalog
            .route_shard_key(&orders, key)
            .expect("hash slot range covers the logical shard key");
        assert_eq!(routed.owner(), &ident("CN=node-a"));
    }

    #[test]
    fn ordered_mode_can_be_declared_and_routed() {
        let mut catalog = ShardOwnershipCatalog::new();
        let events = collection("events");
        catalog
            .declare_collection(events.clone(), ShardKeyMode::Ordered)
            .unwrap();
        assert_eq!(catalog.shard_key_mode(&events), Some(ShardKeyMode::Ordered));

        // Ordered ranges bound the ordered key itself: [a, m) and [m, z).
        catalog
            .apply_update(RangeOwnership::establish(
                events.clone(),
                RangeId::new(1),
                ShardKeyMode::Ordered,
                bounds(b"a", b"m"),
                ident("CN=node-a"),
                [],
                PlacementMetadata::with_replication_factor(3),
            ))
            .unwrap();
        catalog
            .apply_update(RangeOwnership::establish(
                events.clone(),
                RangeId::new(2),
                ShardKeyMode::Ordered,
                bounds(b"m", b"z"),
                ident("CN=node-b"),
                [],
                PlacementMetadata::with_replication_factor(3),
            ))
            .unwrap();

        assert_eq!(
            catalog.route(&events, b"alpha").unwrap().owner(),
            &ident("CN=node-a")
        );
        assert_eq!(
            catalog.route(&events, b"mike").unwrap().owner(),
            &ident("CN=node-b")
        );
        // A key outside every declared range routes nowhere.
        assert!(catalog.route(&events, b"zzz").is_none());
    }

    #[test]
    fn declaring_a_conflicting_mode_is_rejected() {
        let mut catalog = ShardOwnershipCatalog::new();
        let events = collection("events");
        catalog
            .declare_collection(events.clone(), ShardKeyMode::Ordered)
            .unwrap();
        // Redeclaring the same mode is fine.
        catalog
            .declare_collection(events.clone(), ShardKeyMode::Ordered)
            .unwrap();
        // A different mode is a mismatch.
        let err = catalog
            .declare_collection(events.clone(), ShardKeyMode::Hash)
            .unwrap_err();
        assert_eq!(
            err,
            CatalogError::ShardKeyModeMismatch {
                collection: events.clone(),
                declared: ShardKeyMode::Ordered,
                attempted: ShardKeyMode::Hash,
            }
        );
        // And a range whose mode disagrees with the declared collection is rejected.
        let err = catalog
            .apply_update(hash_range(&events, 1, RangeBounds::full(), "CN=node-a"))
            .unwrap_err();
        assert!(matches!(err, CatalogError::ShardKeyModeMismatch { .. }));
    }

    #[test]
    fn version_bumps_on_owner_transfer_and_epoch_fences() {
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        catalog
            .apply_update(hash_range(&orders, 1, RangeBounds::full(), "CN=node-a"))
            .unwrap();

        let current = catalog.range(&orders, RangeId::new(1)).unwrap();
        assert_eq!(current.version(), CatalogVersion::initial());
        assert_eq!(current.epoch(), OwnershipEpoch::initial());

        // Owner transfer advances both version and fencing epoch.
        let moved = current.transfer_to(ident("CN=node-b"), [ident("CN=node-a")]);
        let outcome = catalog.apply_update(moved).unwrap();
        assert_eq!(outcome, UpdateOutcome::Updated);

        let after = catalog.range(&orders, RangeId::new(1)).unwrap();
        assert_eq!(after.owner(), &ident("CN=node-b"));
        assert_eq!(after.version().value(), 2);
        assert_eq!(after.epoch().value(), 2); // old owner is now fenced

        // A replica-set change advances the version but NOT the epoch.
        let replicas_changed = after.update_replicas([ident("CN=node-c")]);
        catalog.apply_update(replicas_changed).unwrap();
        let after2 = catalog.range(&orders, RangeId::new(1)).unwrap();
        assert_eq!(after2.version().value(), 3);
        assert_eq!(after2.epoch().value(), 2); // write authority did not move
        assert_eq!(after2.replicas(), &[ident("CN=node-c")]);
    }

    #[test]
    fn stale_update_is_rejected_and_leaves_catalog_unchanged() {
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        catalog
            .apply_update(hash_range(&orders, 1, RangeBounds::full(), "CN=node-a"))
            .unwrap();

        let v1 = catalog.range(&orders, RangeId::new(1)).unwrap().clone();
        // Advance to v2.
        catalog
            .apply_update(v1.transfer_to(ident("CN=node-b"), []))
            .unwrap();
        assert_eq!(
            catalog.range(&orders, RangeId::new(1)).unwrap().owner(),
            &ident("CN=node-b")
        );

        // Re-applying the original v1 entry (and even a fresh v1-versioned write)
        // is stale: version 1 does not advance past the current version 2.
        let err = catalog.apply_update(v1.clone()).unwrap_err();
        assert_eq!(
            err,
            CatalogError::StaleVersion {
                collection: orders.clone(),
                range_id: RangeId::new(1),
                current: CatalogVersion::initial().next(),
                attempted: CatalogVersion::initial(),
            }
        );
        // The stale write did not roll ownership back.
        assert_eq!(
            catalog.range(&orders, RangeId::new(1)).unwrap().owner(),
            &ident("CN=node-b")
        );
        assert_eq!(
            catalog
                .range(&orders, RangeId::new(1))
                .unwrap()
                .version()
                .value(),
            2
        );
    }

    #[test]
    fn overlapping_range_creation_is_rejected() {
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        catalog
            .apply_update(hash_range(
                &orders,
                1,
                bounds(&[0x00], &[0x80]),
                "CN=node-a",
            ))
            .unwrap();
        // A new range overlapping [0x00, 0x80) is ambiguous for routing.
        let err = catalog
            .apply_update(hash_range(
                &orders,
                2,
                bounds(&[0x40], &[0xc0]),
                "CN=node-b",
            ))
            .unwrap_err();
        assert_eq!(
            err,
            CatalogError::OverlappingRange {
                collection: orders.clone(),
                existing: RangeId::new(1),
                attempted: RangeId::new(2),
            }
        );
        assert_eq!(catalog.range_count(), 1);
    }

    #[test]
    fn overlapping_range_update_is_rejected() {
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        catalog
            .apply_update(hash_range(
                &orders,
                1,
                bounds(&[0x00], &[0x80]),
                "CN=node-a",
            ))
            .unwrap();
        catalog
            .apply_update(hash_range(
                &orders,
                2,
                RangeBounds::new(RangeBound::key([0x80]), RangeBound::Max).unwrap(),
                "CN=node-b",
            ))
            .unwrap();

        let widened = catalog
            .range(&orders, RangeId::new(1))
            .unwrap()
            .with_bounds(bounds(&[0x00], &[0xc0]));
        let err = catalog.apply_update(widened).unwrap_err();
        assert_eq!(
            err,
            CatalogError::OverlappingRange {
                collection: orders.clone(),
                existing: RangeId::new(2),
                attempted: RangeId::new(1),
            }
        );
        assert_eq!(
            catalog.range(&orders, RangeId::new(1)).unwrap().bounds(),
            &bounds(&[0x00], &[0x80])
        );
    }

    #[test]
    fn catalog_replicates_to_data_members_with_read_visibility() {
        // Leader writes the catalog; a data member holds its own replica and
        // applies the same versioned updates — no user-data sharding involved.
        let orders = collection("orders");
        let mut leader = ShardOwnershipCatalog::new();
        let mut data_member = ShardOwnershipCatalog::new();

        // Leader creates a range; ship the entry to the data member.
        let create = hash_range(&orders, 1, RangeBounds::full(), "CN=node-a");
        leader.apply_update(create.clone()).unwrap();
        assert_eq!(
            data_member.apply_update(create).unwrap(),
            UpdateOutcome::Created
        );

        // The data member can route locally to the same owner the leader has.
        assert_eq!(
            data_member.route(&orders, b"any-key").unwrap().owner(),
            &ident("CN=node-a")
        );

        // Leader transfers ownership; replicate the v2 entry.
        let v2 = leader
            .range(&orders, RangeId::new(1))
            .unwrap()
            .transfer_to(ident("CN=node-b"), []);
        leader.apply_update(v2.clone()).unwrap();
        assert_eq!(
            data_member.apply_update(v2.clone()).unwrap(),
            UpdateOutcome::Updated
        );
        assert_eq!(
            data_member.route(&orders, b"any-key").unwrap().owner(),
            &ident("CN=node-b")
        );

        // Out-of-order / duplicate replication: re-delivering v2 after it is
        // applied is stale on the replica and rejected, so it stays consistent.
        let err = data_member.apply_update(v2).unwrap_err();
        assert!(matches!(err, CatalogError::StaleVersion { .. }));
        assert_eq!(
            data_member
                .range(&orders, RangeId::new(1))
                .unwrap()
                .version()
                .value(),
            2
        );
    }

    #[test]
    fn collection_group_scope_is_owned_by_one_placement_authority() {
        let group = CollectionGroupId::new("commerce").unwrap();
        let assignment = CollectionGroupAuthority::new(
            group.clone(),
            ident("CN=placement-authority-a"),
            [collection("orders"), collection("order_items")],
        )
        .unwrap();
        let mut catalog = PlacementAuthorityCatalog::new();

        catalog.assign(assignment.clone()).unwrap();

        assert_eq!(
            catalog.authority_for_group(&group).unwrap().authority(),
            &ident("CN=placement-authority-a")
        );
        assert_eq!(
            catalog
                .authority_for_collection(&collection("orders"))
                .unwrap(),
            &assignment
        );

        let err = catalog
            .assign(
                CollectionGroupAuthority::new(
                    group.clone(),
                    ident("CN=placement-authority-b"),
                    [collection("invoices")],
                )
                .unwrap(),
            )
            .unwrap_err();
        assert_eq!(
            err,
            PlacementAuthorityError::DuplicateCollectionGroup {
                group: group.clone(),
            }
        );
    }

    #[test]
    fn collection_group_catalog_slices_do_not_overlap() {
        let commerce = CollectionGroupId::new("commerce").unwrap();
        let analytics = CollectionGroupId::new("analytics-events").unwrap();
        let support = CollectionGroupId::new("support").unwrap();
        let orders = collection("orders");
        let order_items = collection("order_items");
        let events = collection("events");
        let tickets = collection("tickets");
        let mut catalog = PlacementAuthorityCatalog::new();

        // Related collections intentionally share one authority domain.
        catalog
            .assign(
                CollectionGroupAuthority::new(
                    commerce.clone(),
                    ident("CN=placement-authority-a"),
                    [orders.clone(), order_items],
                )
                .unwrap(),
            )
            .unwrap();
        assert_eq!(
            catalog.authority_for_collection(&orders).unwrap().group(),
            &commerce
        );

        // A large collection can be isolated as its own group.
        catalog
            .assign(
                CollectionGroupAuthority::new(
                    analytics.clone(),
                    ident("CN=placement-authority-b"),
                    [events.clone()],
                )
                .unwrap(),
            )
            .unwrap();
        assert_eq!(
            catalog.authority_for_collection(&events).unwrap().group(),
            &analytics
        );

        let err = catalog
            .assign(
                CollectionGroupAuthority::new(
                    support.clone(),
                    ident("CN=placement-authority-c"),
                    [tickets, events.clone()],
                )
                .unwrap(),
            )
            .unwrap_err();
        assert_eq!(
            err,
            PlacementAuthorityError::OverlappingCatalogSlice {
                collection: events,
                existing_group: analytics,
                existing_authority: ident("CN=placement-authority-b"),
                attempted_group: support,
                attempted_authority: ident("CN=placement-authority-c"),
                overlap: RangeBounds::full(),
            }
        );
    }

    #[test]
    fn placement_authority_creation_rejects_overlapping_range_slice() {
        let orders = collection("orders");
        let commerce = CollectionGroupId::new("commerce").unwrap();
        let support = CollectionGroupId::new("support").unwrap();
        let mut catalog = PlacementAuthorityCatalog::new();
        catalog
            .assign(
                CollectionGroupAuthority::with_slices(
                    commerce.clone(),
                    ident("CN=placement-authority-a"),
                    [(orders.clone(), bounds(b"a", b"m"))],
                )
                .unwrap(),
            )
            .unwrap();

        let err = catalog
            .assign(
                CollectionGroupAuthority::with_slices(
                    support.clone(),
                    ident("CN=placement-authority-b"),
                    [(orders.clone(), bounds(b"h", b"z"))],
                )
                .unwrap(),
            )
            .unwrap_err();

        assert_eq!(
            err,
            PlacementAuthorityError::OverlappingCatalogSlice {
                collection: orders,
                existing_group: commerce,
                existing_authority: ident("CN=placement-authority-a"),
                attempted_group: support,
                attempted_authority: ident("CN=placement-authority-b"),
                overlap: bounds(b"h", b"m"),
            }
        );
    }

    #[test]
    fn placement_authority_split_rejects_overlapping_replacement() {
        let orders = collection("orders");
        let commerce = CollectionGroupId::new("commerce").unwrap();
        let archive = CollectionGroupId::new("archive").unwrap();
        let mut catalog = PlacementAuthorityCatalog::new();
        catalog
            .assign(
                CollectionGroupAuthority::with_slices(
                    commerce.clone(),
                    ident("CN=placement-authority-a"),
                    [(orders.clone(), bounds(b"a", b"z"))],
                )
                .unwrap(),
            )
            .unwrap();

        let err = catalog
            .split_collection_group_slice(
                &commerce,
                CollectionGroupAuthority::with_slices(
                    commerce.clone(),
                    ident("CN=placement-authority-a"),
                    [(orders.clone(), bounds(b"a", b"n"))],
                )
                .unwrap(),
                CollectionGroupAuthority::with_slices(
                    archive.clone(),
                    ident("CN=placement-authority-b"),
                    [(orders.clone(), bounds(b"m", b"z"))],
                )
                .unwrap(),
            )
            .unwrap_err();

        assert_eq!(
            err,
            PlacementAuthorityError::OverlappingCatalogSlice {
                collection: orders,
                existing_group: commerce,
                existing_authority: ident("CN=placement-authority-a"),
                attempted_group: archive,
                attempted_authority: ident("CN=placement-authority-b"),
                overlap: bounds(b"m", b"n"),
            }
        );
    }

    #[test]
    fn placement_authority_merge_rejects_overlap_with_surviving_authority() {
        let orders = collection("orders");
        let commerce = CollectionGroupId::new("commerce").unwrap();
        let archive = CollectionGroupId::new("archive").unwrap();
        let support = CollectionGroupId::new("support").unwrap();
        let mut catalog = PlacementAuthorityCatalog::new();
        catalog
            .assign(
                CollectionGroupAuthority::with_slices(
                    commerce.clone(),
                    ident("CN=placement-authority-a"),
                    [(orders.clone(), bounds(b"a", b"m"))],
                )
                .unwrap(),
            )
            .unwrap();
        catalog
            .assign(
                CollectionGroupAuthority::with_slices(
                    archive.clone(),
                    ident("CN=placement-authority-b"),
                    [(orders.clone(), bounds(b"m", b"t"))],
                )
                .unwrap(),
            )
            .unwrap();
        catalog
            .assign(
                CollectionGroupAuthority::with_slices(
                    support.clone(),
                    ident("CN=placement-authority-c"),
                    [(orders.clone(), bounds(b"t", b"z"))],
                )
                .unwrap(),
            )
            .unwrap();

        let err = catalog
            .merge_collection_group_slices(
                [&commerce, &archive],
                CollectionGroupAuthority::with_slices(
                    commerce.clone(),
                    ident("CN=placement-authority-a"),
                    [(orders.clone(), bounds(b"a", b"u"))],
                )
                .unwrap(),
            )
            .unwrap_err();

        assert_eq!(
            err,
            PlacementAuthorityError::OverlappingCatalogSlice {
                collection: orders,
                existing_group: support,
                existing_authority: ident("CN=placement-authority-c"),
                attempted_group: commerce,
                attempted_authority: ident("CN=placement-authority-a"),
                overlap: bounds(b"t", b"u"),
            }
        );
    }

    #[test]
    fn placement_authority_reassign_rejects_overlapping_target_slice() {
        let orders = collection("orders");
        let commerce = CollectionGroupId::new("commerce").unwrap();
        let archive = CollectionGroupId::new("archive").unwrap();
        let mut catalog = PlacementAuthorityCatalog::new();
        catalog
            .assign(
                CollectionGroupAuthority::with_slices(
                    commerce.clone(),
                    ident("CN=placement-authority-a"),
                    [(orders.clone(), bounds(b"a", b"m"))],
                )
                .unwrap(),
            )
            .unwrap();
        catalog
            .assign(
                CollectionGroupAuthority::with_slices(
                    archive.clone(),
                    ident("CN=placement-authority-b"),
                    [(orders.clone(), bounds(b"m", b"z"))],
                )
                .unwrap(),
            )
            .unwrap();

        let err = catalog
            .reassign_collection_group_slice(
                &commerce,
                CollectionGroupAuthority::with_slices(
                    commerce.clone(),
                    ident("CN=placement-authority-a"),
                    [(orders.clone(), bounds(b"a", b"h"))],
                )
                .unwrap(),
                CollectionGroupAuthority::with_slices(
                    archive.clone(),
                    ident("CN=placement-authority-b"),
                    [(orders.clone(), bounds(b"h", b"n"))],
                )
                .unwrap(),
            )
            .unwrap_err();

        assert_eq!(
            err,
            PlacementAuthorityError::OverlappingCatalogSlice {
                collection: orders,
                existing_group: archive.clone(),
                existing_authority: ident("CN=placement-authority-b"),
                attempted_group: archive,
                attempted_authority: ident("CN=placement-authority-b"),
                overlap: bounds(b"m", b"n"),
            }
        );
    }

    #[test]
    fn forced_placement_authority_replacement_still_rejects_overlap() {
        let orders = collection("orders");
        let commerce = CollectionGroupId::new("commerce").unwrap();
        let archive = CollectionGroupId::new("archive").unwrap();
        let support = CollectionGroupId::new("support").unwrap();
        let mut catalog = PlacementAuthorityCatalog::new();
        catalog
            .assign(
                CollectionGroupAuthority::with_slices(
                    commerce.clone(),
                    ident("CN=placement-authority-a"),
                    [(orders.clone(), bounds(b"a", b"m"))],
                )
                .unwrap(),
            )
            .unwrap();
        catalog
            .assign(
                CollectionGroupAuthority::with_slices(
                    archive.clone(),
                    ident("CN=placement-authority-b"),
                    [(orders.clone(), bounds(b"m", b"z"))],
                )
                .unwrap(),
            )
            .unwrap();

        let err = catalog
            .force_replace_assignments(
                [&commerce],
                [CollectionGroupAuthority::with_slices(
                    support.clone(),
                    ident("CN=placement-authority-root"),
                    [(orders.clone(), bounds(b"h", b"t"))],
                )
                .unwrap()],
            )
            .unwrap_err();

        assert_eq!(
            err,
            PlacementAuthorityError::OverlappingCatalogSlice {
                collection: orders,
                existing_group: archive,
                existing_authority: ident("CN=placement-authority-b"),
                attempted_group: support,
                attempted_authority: ident("CN=placement-authority-root"),
                overlap: bounds(b"m", b"t"),
            }
        );
    }

    #[test]
    fn range_bounds_reject_empty_or_inverted() {
        assert!(RangeBounds::new(RangeBound::key([0x10]), RangeBound::key([0x10])).is_err());
        assert!(RangeBounds::new(RangeBound::key([0x20]), RangeBound::key([0x10])).is_err());
        assert!(RangeBounds::new(RangeBound::Max, RangeBound::Min).is_err());
        assert!(RangeBounds::full().contains(b"anything"));
    }

    // ---------------------------------------------------------------
    // Issue #990 — per-range role model and ownership-aware write gate.
    // ---------------------------------------------------------------

    /// A range owned by `owner` with an explicit replica set.
    fn range_with(
        coll: &CollectionId,
        id: u64,
        bnds: RangeBounds,
        owner: &str,
        replicas: &[&str],
    ) -> RangeOwnership {
        RangeOwnership::establish(
            coll.clone(),
            RangeId::new(id),
            ShardKeyMode::Hash,
            bnds,
            ident(owner),
            replicas.iter().map(|r| ident(r)).collect::<Vec<_>>(),
            PlacementMetadata::with_replication_factor(3),
        )
    }

    #[test]
    fn role_of_distinguishes_owner_replica_and_no_copy() {
        let orders = collection("orders");
        let range = range_with(&orders, 1, RangeBounds::full(), "CN=node-a", &["CN=node-b"]);

        assert_eq!(range.role_of(&ident("CN=node-a")), RangeRole::Owner);
        assert_eq!(range.role_of(&ident("CN=node-b")), RangeRole::Replica);
        assert_eq!(range.role_of(&ident("CN=node-c")), RangeRole::NoCopy);
        assert!(RangeRole::Owner.may_write_public());
        assert!(!RangeRole::Replica.may_write_public());
        assert!(!RangeRole::NoCopy.may_write_public());
    }

    #[test]
    fn replica_role_metadata_distinguishes_hot_mirror_and_archive() {
        let orders = collection("orders");
        let range = range_with(&orders, 1, RangeBounds::full(), "CN=node-a", &["CN=node-b"])
            .with_compressed_archive_replicas([ident("CN=node-c")]);

        assert_eq!(range.hot_mirror_replicas(), &[ident("CN=node-b")]);
        assert_eq!(range.compressed_archive_replicas(), &[ident("CN=node-c")]);
        assert_eq!(
            range.replica_role_of(&ident("CN=node-b")),
            Some(ReplicaRole::HotMirror)
        );
        assert_eq!(
            range.replica_role_of(&ident("CN=node-c")),
            Some(ReplicaRole::CompressedArchive)
        );
        assert!(ReplicaRole::HotMirror.is_promotion_candidate());
        assert!(!ReplicaRole::CompressedArchive.is_promotion_candidate());
        assert!(ReplicaRole::CompressedArchive.is_restore_only());
    }

    #[test]
    fn catalog_rejects_owner_or_duplicate_replica_roles() {
        let orders = collection("orders");
        let mut catalog = ShardOwnershipCatalog::new();

        let owner_also_hot =
            range_with(&orders, 1, RangeBounds::full(), "CN=node-a", &["CN=node-a"]);
        assert!(matches!(
            catalog.apply_update(owner_also_hot).unwrap_err(),
            CatalogError::InvalidReplicaRoles { .. }
        ));

        let owner_also_archive = range_with(&orders, 1, RangeBounds::full(), "CN=node-a", &[])
            .with_compressed_archive_replicas([ident("CN=node-a")]);
        assert!(matches!(
            catalog.apply_update(owner_also_archive).unwrap_err(),
            CatalogError::InvalidReplicaRoles { .. }
        ));

        let duplicate_hot_and_archive =
            range_with(&orders, 1, RangeBounds::full(), "CN=node-a", &["CN=node-b"])
                .with_compressed_archive_replicas([ident("CN=node-b")]);
        assert!(matches!(
            catalog.apply_update(duplicate_hot_and_archive).unwrap_err(),
            CatalogError::InvalidReplicaRoles { .. }
        ));
    }

    #[test]
    fn role_is_per_range_not_a_global_node_role() {
        // node-a owns range 1 and is only a replica of range 2 — the same node
        // holds different roles for different ranges of the same collection.
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        catalog
            .apply_update(range_with(
                &orders,
                1,
                RangeBounds::new(RangeBound::Min, RangeBound::key([0x80])).unwrap(),
                "CN=node-a",
                &["CN=node-b"],
            ))
            .unwrap();
        catalog
            .apply_update(range_with(
                &orders,
                2,
                RangeBounds::new(RangeBound::key([0x80]), RangeBound::Max).unwrap(),
                "CN=node-b",
                &["CN=node-a"],
            ))
            .unwrap();

        let node_a = ident("CN=node-a");
        assert_eq!(
            catalog.role_at(&node_a, &orders, RangeId::new(1)),
            Some(RangeRole::Owner)
        );
        assert_eq!(
            catalog.role_at(&node_a, &orders, RangeId::new(2)),
            Some(RangeRole::Replica)
        );
        // A range that does not exist is None, not NoCopy.
        assert_eq!(catalog.role_at(&node_a, &orders, RangeId::new(99)), None);
        // And a collection nobody placed yet routes nowhere.
        assert_eq!(
            catalog.role_at(&node_a, &collection("ghost"), RangeId::new(1)),
            None
        );
    }

    #[test]
    fn public_write_admitted_on_owner_at_matching_epoch() {
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        catalog
            .apply_update(range_with(
                &orders,
                1,
                RangeBounds::full(),
                "CN=node-a",
                &["CN=node-b"],
            ))
            .unwrap();

        let admitted = catalog
            .admit_public_write(
                &ident("CN=node-a"),
                &orders,
                b"k",
                OwnershipEpoch::initial(),
            )
            .expect("owner at current epoch may write");
        assert_eq!(admitted.owner(), &ident("CN=node-a"));
        assert_eq!(admitted.range_id(), RangeId::new(1));
    }

    #[test]
    fn public_write_uses_hash_slot_routing_for_hash_collections() {
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        let key = b"tenant:42";
        catalog
            .apply_update(hash_range(
                &orders,
                1,
                single_hash_slot_bounds(key),
                "CN=node-a",
            ))
            .unwrap();

        let admitted = catalog
            .admit_public_write(&ident("CN=node-a"), &orders, key, OwnershipEpoch::initial())
            .expect("hash owner admits write routed by shard-key slot");
        assert_eq!(admitted.range_id(), RangeId::new(1));
    }

    #[test]
    fn public_write_rejected_on_replica_with_routing_error() {
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        catalog
            .apply_update(range_with(
                &orders,
                1,
                RangeBounds::full(),
                "CN=node-a",
                &["CN=node-b"],
            ))
            .unwrap();

        // node-b holds a copy but is a replica — a public write must be routed
        // to the owner, not applied locally.
        let err = catalog
            .admit_public_write(
                &ident("CN=node-b"),
                &orders,
                b"k",
                OwnershipEpoch::initial(),
            )
            .unwrap_err();
        match err {
            RangeWriteReject::NotOwner {
                role, ref owner, ..
            } => {
                assert_eq!(role, RangeRole::Replica);
                assert_eq!(owner, &ident("CN=node-a"));
            }
            other => panic!("expected NotOwner(Replica), got {other:?}"),
        }
        // The rejection names the owner so the caller can re-route.
        assert!(err.to_string().contains("route the write to"));
    }

    #[test]
    fn public_write_rejected_on_no_copy_holder() {
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        catalog
            .apply_update(range_with(
                &orders,
                1,
                RangeBounds::full(),
                "CN=node-a",
                &["CN=node-b"],
            ))
            .unwrap();

        // node-c holds no copy of the range at all.
        let err = catalog
            .admit_public_write(
                &ident("CN=node-c"),
                &orders,
                b"k",
                OwnershipEpoch::initial(),
            )
            .unwrap_err();
        match err {
            RangeWriteReject::NotOwner { role, .. } => assert_eq!(role, RangeRole::NoCopy),
            other => panic!("expected NotOwner(NoCopy), got {other:?}"),
        }
    }

    #[test]
    fn public_write_rejected_on_stale_ownership_epoch() {
        // Ownership moved a→b and back to a, advancing the epoch twice. A write
        // the routing layer authorised under the original epoch must be fenced
        // even though node-a is, once again, the current owner.
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        let v1 = range_with(&orders, 1, RangeBounds::full(), "CN=node-a", &["CN=node-b"]);
        let original_epoch = v1.epoch();
        catalog.apply_update(v1.clone()).unwrap();

        let v2 = v1.transfer_to(ident("CN=node-b"), [ident("CN=node-a")]);
        catalog.apply_update(v2.clone()).unwrap();
        let v3 = v2.transfer_to(ident("CN=node-a"), [ident("CN=node-b")]);
        catalog.apply_update(v3.clone()).unwrap();

        // node-a is the current owner again, but at a newer epoch.
        assert_ne!(original_epoch, v3.epoch());
        let err = catalog
            .admit_public_write(&ident("CN=node-a"), &orders, b"k", original_epoch)
            .unwrap_err();
        match err {
            RangeWriteReject::StaleEpoch {
                expected, current, ..
            } => {
                assert_eq!(expected, original_epoch);
                assert_eq!(current, v3.epoch());
            }
            other => panic!("expected StaleEpoch, got {other:?}"),
        }
        // The same owner at the *current* epoch is admitted.
        assert!(catalog
            .admit_public_write(&ident("CN=node-a"), &orders, b"k", v3.epoch())
            .is_ok());
    }

    #[test]
    fn public_write_rejected_when_no_range_covers_the_key() {
        let catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        let err = catalog
            .admit_public_write(
                &ident("CN=node-a"),
                &orders,
                b"k",
                OwnershipEpoch::initial(),
            )
            .unwrap_err();
        assert!(matches!(err, RangeWriteReject::NoRange { .. }));
    }

    #[test]
    fn internal_apply_path_stays_privileged_for_a_public_write_replica() {
        // A node that rejects a *public* write because it is only a replica must
        // still admit the owner's replicated changes through the privileged
        // internal apply path — that path is gated by issue #991's range
        // authority fence, not by this public ownership gate.
        use crate::replication::cdc::{ChangeOperation, ChangeRecord, RangeAuthority};

        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        catalog
            .apply_update(range_with(
                &orders,
                7,
                RangeBounds::full(),
                "CN=node-a",
                &["CN=node-b"],
            ))
            .unwrap();

        // Public gate: node-b is a replica → rejected, never reaches storage.
        assert!(matches!(
            catalog
                .admit_public_write(
                    &ident("CN=node-b"),
                    &orders,
                    b"k",
                    OwnershipEpoch::initial()
                )
                .unwrap_err(),
            RangeWriteReject::NotOwner {
                role: RangeRole::Replica,
                ..
            }
        ));

        // Internal apply: the owner's replicated change for the same range is
        // admitted by the range-authority fence on the replica.
        let record = ChangeRecord {
            term: 1,
            lsn: 1,
            timestamp: 0,
            operation: ChangeOperation::Insert,
            collection: orders.as_str().to_string(),
            entity_id: 1,
            entity_kind: "row".to_string(),
            entity_bytes: Some(vec![1]),
            metadata: None,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        }
        .with_range_authority(7, OwnershipEpoch::initial().value());
        let fence = RangeAuthority {
            range_id: 7,
            min_term: 1,
            min_ownership_epoch: OwnershipEpoch::initial().value(),
        };
        assert!(
            fence.admit(&record).is_ok(),
            "replica internal apply must remain privileged for the owner's changes"
        );
    }

    #[test]
    fn binary_search_hash_routing_matches_linear_scan_across_1024_ranges_and_splits() {
        use super::super::slot::{HashSlot, PRODUCTION_HASH_SLOT_COUNT};

        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        let events = collection("events");
        let range_count: u16 = 1_024;
        let width: u16 = PRODUCTION_HASH_SLOT_COUNT / range_count; // 16 slots per range

        // Insert 1,024 ranges for `orders` in non-monotonic order to exercise sorted
        // index insertion, plus 128 ranges for a second collection `events`.
        for idx in (0..range_count).rev() {
            let start = idx * width;
            let end = start + width;
            let lower = if start == 0 {
                RangeBound::Min
            } else {
                RangeBound::key(HashSlot::new(start).unwrap().range_key())
            };
            let upper = if end == PRODUCTION_HASH_SLOT_COUNT {
                RangeBound::Max
            } else {
                RangeBound::key(HashSlot::new(end).unwrap().range_key())
            };
            let owner = format!("CN=node-{}", idx % 7);
            catalog
                .apply_update(hash_range(
                    &orders,
                    u64::from(idx) + 1,
                    RangeBounds::new(lower, upper).unwrap(),
                    &owner,
                ))
                .unwrap();
        }
        for idx in 0..128u16 {
            let start = idx * 128;
            let end = start + 128;
            let lower = RangeBound::key(HashSlot::new(start).unwrap().range_key());
            let upper = if end == PRODUCTION_HASH_SLOT_COUNT {
                RangeBound::Max
            } else {
                RangeBound::key(HashSlot::new(end).unwrap().range_key())
            };
            catalog
                .apply_update(hash_range(
                    &events,
                    u64::from(idx) + 1,
                    RangeBounds::new(lower, upper).unwrap(),
                    "CN=events-owner",
                ))
                .unwrap();
        }

        assert_eq!(catalog.range_count(), 1_024 + 128);
        assert_eq!(catalog.ranges_for(&orders).count(), 1_024);
        assert_eq!(catalog.ranges_for(&events).count(), 128);

        // Verify exact equivalence to linear scan on boundary slots 0, 16_383,
        // every range edge, and thousands of logical shard keys.
        for slot_val in [
            0u16,
            1,
            15,
            16,
            17,
            8_191,
            8_192,
            16_367,
            16_368,
            PRODUCTION_HASH_SLOT_COUNT - 1,
        ] {
            let key = HashSlot::new(slot_val).unwrap().range_key();
            let binary = catalog.route(&orders, &key).expect("slot must route");
            let linear = catalog
                .ranges_for(&orders)
                .find(|r| r.bounds().contains(&key))
                .expect("linear scan must route");
            assert_eq!(binary.range_id(), linear.range_id());
            assert_eq!(binary.owner(), linear.owner());
        }

        for k in 0..2_048u32 {
            let shard_key = format!("order-key-{k}");
            let range_key = hash_shard_key_to_range_key(shard_key.as_bytes());
            let binary = catalog
                .route_shard_key(&orders, shard_key.as_bytes())
                .expect("shard key must route");
            let linear = catalog
                .ranges_for(&orders)
                .find(|r| r.bounds().contains(&range_key))
                .expect("linear must route");
            assert_eq!(binary.range_id(), linear.range_id());
        }

        // Split range 513 ([8192, 8208)) at slot 8200 into retained [8192, 8200)
        // and carved sibling range 5000 [8200, 8208).
        let target_id = RangeId::new(513);
        let original = catalog.range(&orders, target_id).unwrap().clone();
        let split_key = HashSlot::new(8_200).unwrap().range_key();
        let (retained_bounds, carved_bounds) = original.bounds().split_at(&split_key).unwrap();
        catalog
            .apply_update(original.with_bounds(retained_bounds))
            .unwrap();
        catalog
            .apply_update(hash_range(&orders, 5_000, carved_bounds, "CN=split-owner"))
            .unwrap();

        assert_eq!(catalog.range_count(), 1_025 + 128);
        assert_eq!(
            catalog
                .route(&orders, &HashSlot::new(8_199).unwrap().range_key())
                .unwrap()
                .range_id(),
            target_id
        );
        let carved = catalog
            .route(&orders, &HashSlot::new(8_200).unwrap().range_key())
            .unwrap();
        assert_eq!(carved.range_id(), RangeId::new(5_000));
        assert_eq!(carved.owner(), &ident("CN=split-owner"));
        assert_eq!(
            catalog
                .route(&orders, &HashSlot::new(8_207).unwrap().range_key())
                .unwrap()
                .range_id(),
            RangeId::new(5_000)
        );
        assert_eq!(
            catalog
                .route(&orders, &HashSlot::new(8_208).unwrap().range_key())
                .unwrap()
                .range_id(),
            RangeId::new(514)
        );

        // Overlapping sibling creation and widening must still be rejected.
        let overlap_new = hash_range(
            &orders,
            9_999,
            RangeBounds::new(
                RangeBound::key(HashSlot::new(8_198).unwrap().range_key()),
                RangeBound::key(HashSlot::new(8_202).unwrap().range_key()),
            )
            .unwrap(),
            "CN=rogue",
        );
        assert!(matches!(
            catalog.apply_update(overlap_new),
            Err(CatalogError::OverlappingRange {
                attempted,
                ..
            }) if attempted == RangeId::new(9_999)
        ));

        let widened_retained = catalog.range(&orders, target_id).unwrap().with_bounds(
            RangeBounds::new(
                RangeBound::key(HashSlot::new(8_192).unwrap().range_key()),
                RangeBound::key(HashSlot::new(8_201).unwrap().range_key()),
            )
            .unwrap(),
        );
        assert!(matches!(
            catalog.apply_update(widened_retained),
            Err(CatalogError::OverlappingRange {
                existing,
                attempted,
                ..
            }) if existing == RangeId::new(5_000) && attempted == target_id
        ));

        // Verify `ranges_for` yields RangeId order and `entries` yields (collection, range_id) order.
        let order_ids: Vec<u64> = catalog
            .ranges_for(&orders)
            .map(|r| r.range_id().value())
            .collect();
        assert!(order_ids.windows(2).all(|w| w[0] < w[1]));
        let entry_keys: Vec<(String, u64)> = catalog
            .entries()
            .map(|r| (r.collection().as_str().to_string(), r.range_id().value()))
            .collect();
        assert!(entry_keys.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn range_ownership_explicit_bounds_and_logical_partition_survive_transitions() {
        let metrics = collection("metrics");
        let explicit = bounds(b"eu\0\0a", b"eu\0\0z");
        let initial = hash_range(&metrics, 10, RangeBounds::full(), "CN=eu-1")
            .with_range_bounds(explicit.clone())
            .with_logical_partition_id("eu:h0");

        assert_eq!(initial.range_bounds(), Some(&explicit));
        assert_eq!(initial.logical_partition_id(), Some("eu:h0"));

        let blank_partition = hash_range(&metrics, 11, RangeBounds::full(), "CN=eu-1")
            .with_logical_partition_id("   ");
        assert_eq!(blank_partition.logical_partition_id(), None);
        assert_eq!(blank_partition.range_bounds(), None);

        let moved = initial.transfer_to(ident("CN=eu-2"), [ident("CN=eu-1")]);
        assert_eq!(moved.range_bounds(), Some(&explicit));
        assert_eq!(moved.logical_partition_id(), Some("eu:h0"));

        let updated_replicas = moved.update_replicas([ident("CN=eu-3")]);
        assert_eq!(updated_replicas.range_bounds(), Some(&explicit));
        assert_eq!(updated_replicas.logical_partition_id(), Some("eu:h0"));

        let updated_placement =
            updated_replicas.update_placement(PlacementMetadata::with_replication_factor(2));
        assert_eq!(updated_placement.range_bounds(), Some(&explicit));
        assert_eq!(updated_placement.logical_partition_id(), Some("eu:h0"));
    }

    #[test]
    fn route_ordered_key_uses_explicit_bounds_and_falls_back_to_hash_slots() {
        let mut catalog = ShardOwnershipCatalog::new();
        let metrics = collection("metrics");
        // Ranges have distinct slot bounds and explicit ordered byte range_bounds.
        let r_eu = hash_range(&metrics, 1, bounds(&[0x00, 0x00], &[0x20, 0x00]), "CN=eu-1")
            .with_range_bounds(bounds(b"eu:0000", b"eu:9999"))
            .with_logical_partition_id("eu:h0");
        let r_us = hash_range(&metrics, 2, bounds(&[0x20, 0x00], &[0x40, 0x00]), "CN=us-1")
            .with_range_bounds(bounds(b"us:0000", b"us:9999"))
            .with_logical_partition_id("us:h0");
        catalog
            .apply_update(r_eu)
            .expect("invariant: eu range inserts");
        catalog
            .apply_update(r_us)
            .expect("invariant: us range inserts");

        let eu_hit = catalog
            .route_ordered_key(&metrics, b"eu:1234")
            .expect("invariant: eu key matches explicit bounds");
        assert_eq!(eu_hit.range_id(), RangeId::new(1));
        assert_eq!(eu_hit.logical_partition_id(), Some("eu:h0"));

        let us_hit = catalog
            .route_ordered_key(&metrics, b"us:0000")
            .expect("invariant: us lower bound is inclusive");
        assert_eq!(us_hit.range_id(), RangeId::new(2));

        // Half-open upper bound is exclusive and fails closed (no hash fallback).
        assert!(catalog.route_ordered_key(&metrics, b"eu:9999").is_none());
        assert!(catalog.route_ordered_key(&metrics, b"ap:0001").is_none());

        // Legacy hash collection without explicit range_bounds falls back to hash slots.
        let legacy = collection("legacy_orders");
        let shard_key = b"tenant:99";
        catalog
            .apply_update(hash_range(
                &legacy,
                7,
                single_hash_slot_bounds(shard_key),
                "CN=node-h",
            ))
            .expect("invariant: legacy hash range inserts");
        let legacy_hit = catalog
            .route_ordered_key(&legacy, shard_key)
            .expect("invariant: legacy hash collection routes via hash slot fallback");
        assert_eq!(legacy_hit.range_id(), RangeId::new(7));
        assert_eq!(legacy_hit.owner(), &ident("CN=node-h"));

        // Unknown collection returns None.
        assert!(catalog
            .route_ordered_key(&collection("missing"), b"any")
            .is_none());
    }

    #[test]
    fn ranges_overlapping_bounds_prunes_explicit_and_ordered_ranges_canonically() {
        let mut catalog = ShardOwnershipCatalog::new();
        let events = collection("events");
        // Insert out of bound order (higher range_id holds earlier keyspace) to verify
        // canonical ascending bound ordering in the returned slice.
        let r_late = hash_range(&events, 10, bounds(&[0x20, 0x00], &[0x40, 0x00]), "CN=n2")
            .with_range_bounds(bounds(b"m", b"z"))
            .with_logical_partition_id("p_mz");
        let r_early = hash_range(&events, 30, bounds(&[0x00, 0x00], &[0x10, 0x00]), "CN=n0")
            .with_range_bounds(bounds(b"a", b"g"))
            .with_logical_partition_id("p_ag");
        let r_mid = hash_range(&events, 20, bounds(&[0x10, 0x00], &[0x20, 0x00]), "CN=n1")
            .with_range_bounds(bounds(b"g", b"m"))
            .with_logical_partition_id("p_gm");
        for entry in [r_late, r_early, r_mid] {
            catalog
                .apply_update(entry)
                .expect("invariant: disjoint explicit ranges insert");
        }

        // Exact half-open slice [g, m) touches only range 20 (neither [a, g) nor [m, z)).
        let only_mid = catalog.ranges_overlapping_bounds(&events, &bounds(b"g", b"m"));
        let only_mid_ids: Vec<u64> = only_mid.iter().map(|r| r.range_id().value()).collect();
        assert_eq!(only_mid_ids, vec![20]);

        // Span [f, n) overlaps all three, returned in canonical ascending bound order.
        let all_three = catalog.ranges_overlapping_bounds(&events, &bounds(b"f", b"n"));
        let all_three_ids: Vec<u64> = all_three.iter().map(|r| r.range_id().value()).collect();
        assert_eq!(all_three_ids, vec![30, 20, 10]);

        // Unbounded full scan returns all ranges canonically.
        let full = catalog.ranges_overlapping_bounds(&events, &RangeBounds::full());
        let full_ids: Vec<u64> = full.iter().map(|r| r.range_id().value()).collect();
        assert_eq!(full_ids, vec![30, 20, 10]);

        // Query strictly after all ranges prunes to empty.
        assert!(catalog
            .ranges_overlapping_bounds(&events, &bounds(b"z", b"zz"))
            .is_empty());

        // Legacy hash-only collection without explicit range_bounds safely scatters all ranges.
        let hash_only = collection("hash_only");
        catalog
            .apply_update(hash_range(
                &hash_only,
                2,
                RangeBounds::new(RangeBound::key([0x20, 0x00]), RangeBound::Max)
                    .expect("invariant: valid bounds"),
                "CN=hb",
            ))
            .expect("invariant: hash range 2 inserts");
        catalog
            .apply_update(hash_range(
                &hash_only,
                1,
                RangeBounds::new(RangeBound::Min, RangeBound::key([0x20, 0x00]))
                    .expect("invariant: valid bounds"),
                "CN=ha",
            ))
            .expect("invariant: hash range 1 inserts");
        let scattered = catalog.ranges_overlapping_bounds(&hash_only, &bounds(b"a", b"b"));
        let scattered_ids: Vec<u64> = scattered.iter().map(|r| r.range_id().value()).collect();
        assert_eq!(scattered_ids, vec![1, 2]);

        // Ordered collection without explicit range_bounds prunes using primary bounds.
        let ordered = collection("ordered_logs");
        catalog
            .apply_update(RangeOwnership::establish(
                ordered.clone(),
                RangeId::new(50),
                ShardKeyMode::Ordered,
                bounds(b"a", b"m"),
                ident("CN=oa"),
                [],
                PlacementMetadata::with_replication_factor(1),
            ))
            .expect("invariant: ordered range 50 inserts");
        catalog
            .apply_update(RangeOwnership::establish(
                ordered.clone(),
                RangeId::new(51),
                ShardKeyMode::Ordered,
                bounds(b"m", b"z"),
                ident("CN=ob"),
                [],
                PlacementMetadata::with_replication_factor(1),
            ))
            .expect("invariant: ordered range 51 inserts");
        let ordered_hit = catalog.ranges_overlapping_bounds(&ordered, &bounds(b"b", b"c"));
        let ordered_ids: Vec<u64> = ordered_hit.iter().map(|r| r.range_id().value()).collect();
        assert_eq!(ordered_ids, vec![50]);
    }

    #[test]
    fn overlapping_explicit_range_bounds_are_rejected_on_create_and_update() {
        let mut catalog = ShardOwnershipCatalog::new();
        let metrics = collection("metrics");
        let r1 = hash_range(&metrics, 1, bounds(&[0x00, 0x00], &[0x20, 0x00]), "CN=a")
            .with_range_bounds(bounds(b"a", b"m"));
        catalog
            .apply_update(r1.clone())
            .expect("invariant: first explicit range inserts");

        // Disjoint primary slot bounds, but overlapping explicit range_bounds -> rejected.
        let r2_bad = hash_range(&metrics, 2, bounds(&[0x20, 0x00], &[0x40, 0x00]), "CN=b")
            .with_range_bounds(bounds(b"k", b"z"));
        assert_eq!(
            catalog.apply_update(r2_bad),
            Err(CatalogError::OverlappingRange {
                collection: metrics.clone(),
                existing: RangeId::new(1),
                attempted: RangeId::new(2),
            })
        );

        // Non-overlapping explicit bounds succeeds.
        let r2_ok = hash_range(&metrics, 2, bounds(&[0x20, 0x00], &[0x40, 0x00]), "CN=b")
            .with_range_bounds(bounds(b"m", b"z"));
        catalog
            .apply_update(r2_ok)
            .expect("invariant: disjoint explicit range 2 inserts");

        // Widening range 1's explicit range_bounds into range 2 is rejected.
        let r1_widened = r1
            .update_replicas([ident("CN=replica-2")])
            .with_range_bounds(bounds(b"a", b"n"));
        assert_eq!(
            catalog.apply_update(r1_widened),
            Err(CatalogError::OverlappingRange {
                collection: metrics.clone(),
                existing: RangeId::new(2),
                attempted: RangeId::new(1),
            })
        );

        // Shrinking range 1's explicit range_bounds is accepted and updates the index.
        let r1_shrunk = r1
            .update_replicas([ident("CN=replica-2")])
            .with_range_bounds(bounds(b"a", b"f"));
        catalog
            .apply_update(r1_shrunk)
            .expect("invariant: disjoint shrink updates index");
        assert!(catalog.route_ordered_key(&metrics, b"g").is_none());
        assert_eq!(
            catalog
                .route_ordered_key(&metrics, b"b")
                .expect("invariant: key in [a, f) routes")
                .range_id(),
            RangeId::new(1)
        );
    }
}
