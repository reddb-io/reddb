use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::identity::NodeIdentity;
use crate::slot::hash_shard_key_to_range_key;

pub fn cmp_range_ownership_by_bounds(left: &RangeOwnership, right: &RangeOwnership) -> Ordering {
    let left_key = left.range_bounds().unwrap_or_else(|| left.bounds());
    let right_key = right.range_bounds().unwrap_or_else(|| right.bounds());
    left_key
        .cmp(right_key)
        .then_with(|| left.bounds().cmp(right.bounds()))
        .then_with(|| left.range_id().cmp(&right.range_id()))
}

pub fn cmp_range_ownership_ref_by_bounds(
    left: &&RangeOwnership,
    right: &&RangeOwnership,
) -> Ordering {
    cmp_range_ownership_by_bounds(left, right)
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionGroupAuthority {
    group: CollectionGroupId,
    authority: NodeIdentity,
    slices: Vec<AuthorityCatalogSlice>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AuthorityCatalogSlice {
    collection: CollectionId,
    bounds: RangeBounds,
}

impl CollectionGroupAuthority {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlacementAuthorityError {
    EmptyCatalogSlice {
        group: CollectionGroupId,
    },
    DuplicateCollectionGroup {
        group: CollectionGroupId,
    },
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

#[derive(Debug, Clone, Default)]
pub struct PlacementAuthorityCatalog {
    assignments: BTreeMap<CollectionGroupId, CollectionGroupAuthority>,
}

impl PlacementAuthorityCatalog {
    pub fn new() -> Self {
        Self::default()
    }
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
    pub fn split_collection_group_slice(
        &mut self,
        retired_group: &CollectionGroupId,
        retained: CollectionGroupAuthority,
        carved: CollectionGroupAuthority,
    ) -> Result<(), PlacementAuthorityError> {
        self.replace_assignments([retired_group], [retained, carved])
    }
    pub fn merge_collection_group_slices<'a>(
        &mut self,
        retired_groups: impl IntoIterator<Item = &'a CollectionGroupId>,
        merged: CollectionGroupAuthority,
    ) -> Result<(), PlacementAuthorityError> {
        self.replace_assignments(retired_groups, [merged])
    }
    pub fn reassign_collection_group_slice(
        &mut self,
        retired_group: &CollectionGroupId,
        retained: CollectionGroupAuthority,
        reassigned: CollectionGroupAuthority,
    ) -> Result<(), PlacementAuthorityError> {
        self.replace_assignments([retired_group], [retained, reassigned])
    }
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ShardKeyMode {
    #[default]
    Hash,
    Ordered,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RangeBound {
    Min,
    Key(Vec<u8>),
    Max,
}

impl RangeBound {
    pub fn key(bytes: impl Into<Vec<u8>>) -> Self {
        RangeBound::Key(bytes.into())
    }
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
    pub fn new(lower: RangeBound, upper: RangeBound) -> Result<Self, RangeBoundsError> {
        if lower.position() >= upper.position() {
            return Err(RangeBoundsError);
        }
        Ok(Self { lower, upper })
    }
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
    pub fn contains(&self, key: &[u8]) -> bool {
        let key = Position::Key(key);
        self.lower.position() <= key && key < self.upper.position()
    }
    pub fn overlaps(&self, other: &RangeBounds) -> bool {
        self.lower.position() < other.upper.position()
            && other.lower.position() < self.upper.position()
    }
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
    pub fn merge_adjacent(&self, right: &RangeBounds) -> Result<RangeBounds, RangeBoundsError> {
        match (&self.upper, &right.lower) {
            (RangeBound::Key(left_end), RangeBound::Key(right_start))
                if left_end == right_start =>
            {
                RangeBounds::new(self.lower.clone(), right.upper.clone())
            }
            _ => Err(RangeBoundsError),
        }
    }
}

impl std::fmt::Display for RangeBounds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}, {})", self.lower, self.upper)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct CatalogVersion(u64);

impl CatalogVersion {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct OwnershipEpoch(u64);

impl OwnershipEpoch {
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

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlacementMetadata {
    replication_factor: usize,
    attributes: BTreeMap<String, String>,
}

impl PlacementMetadata {
    pub fn with_replication_factor(replication_factor: usize) -> Self {
        Self {
            replication_factor,
            attributes: BTreeMap::new(),
        }
    }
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
    pub fn range_bounds(&self) -> Option<&RangeBounds> {
        self.range_bounds.as_ref()
    }
    pub fn logical_partition_id(&self) -> Option<&str> {
        self.logical_partition_id.as_deref()
    }
    pub fn owner(&self) -> &NodeIdentity {
        &self.owner
    }
    pub fn replicas(&self) -> &[NodeIdentity] {
        &self.replicas
    }
    pub fn hot_mirror_replicas(&self) -> &[NodeIdentity] {
        &self.replicas
    }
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
    pub fn with_range_bounds(mut self, bounds: RangeBounds) -> Self {
        self.range_bounds = Some(bounds);
        self
    }
    pub fn with_logical_partition_id(mut self, partition_id: impl Into<String>) -> Self {
        let id = partition_id.into();
        self.logical_partition_id = (!id.trim().is_empty()).then_some(id);
        self
    }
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
    pub fn update_replicas(&self, new_replicas: impl IntoIterator<Item = NodeIdentity>) -> Self {
        Self {
            replicas: new_replicas.into_iter().collect(),
            version: self.version.next(),
            ..self.clone()
        }
    }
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
    pub fn update_placement(&self, placement: PlacementMetadata) -> Self {
        Self {
            placement,
            version: self.version.next(),
            ..self.clone()
        }
    }
    pub fn with_bounds(&self, bounds: RangeBounds) -> Self {
        Self {
            bounds,
            version: self.version.next(),
            ..self.clone()
        }
    }
    pub fn with_merged_bounds(
        &self,
        bounds: RangeBounds,
        absorbed_epoch: OwnershipEpoch,
        absorbed_version: CatalogVersion,
    ) -> Self {
        Self {
            bounds,
            epoch: self.epoch.max(absorbed_epoch).next(),
            version: self.version.max(absorbed_version).next(),
            ..self.clone()
        }
    }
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaRole {
    HotMirror,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeRole {
    Owner,
    Replica,
    ArchiveReplica,
    NoCopy,
}

impl RangeRole {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateOutcome {
    Created,
    Updated,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    StaleVersion {
        collection: CollectionId,
        range_id: RangeId,
        current: CatalogVersion,
        attempted: CatalogVersion,
    },
    ShardKeyModeMismatch {
        collection: CollectionId,
        declared: ShardKeyMode,
        attempted: ShardKeyMode,
    },
    OverlappingRange {
        collection: CollectionId,
        existing: RangeId,
        attempted: RangeId,
    },
    InvalidReplicaRoles {
        collection: CollectionId,
        range_id: RangeId,
    },
    UnknownRange {
        collection: CollectionId,
        range_id: RangeId,
    },
    InvalidMerge {
        collection: CollectionId,
        surviving: RangeId,
        absorbed: RangeId,
        reason: String,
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
            Self::UnknownRange {
                collection,
                range_id,
            } => write!(f, "range {range_id} of collection {collection} does not exist"),
            Self::InvalidMerge {
                collection,
                surviving,
                absorbed,
                reason,
            } => write!(
                f,
                "invalid range merge on {collection} ({surviving} absorbing {absorbed}): {reason}"
            ),
        }
    }
}

impl std::error::Error for CatalogError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RangeWriteReject {
    NoRange {
        collection: CollectionId,
    },
    NotOwner {
        collection: CollectionId,
        range_id: RangeId,
        role: RangeRole,
        owner: NodeIdentity,
    },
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

#[derive(Debug, Clone)]
struct IndexedRangeBound {
    bounds: RangeBounds,
    range_id: RangeId,
}

#[derive(Debug, Clone, Default)]
struct CollectionRanges {
    by_id: BTreeMap<RangeId, RangeOwnership>,
    by_bounds: Vec<IndexedRangeBound>,
    by_explicit_bounds: Vec<IndexedRangeBound>,
}

fn overlapping_in_index(
    index: &[IndexedRangeBound],
    bounds: &RangeBounds,
    self_id: RangeId,
) -> Option<RangeId> {
    overlapping_in_index_excluding(index, bounds, self_id, self_id)
}

fn overlapping_in_index_excluding(
    index: &[IndexedRangeBound],
    bounds: &RangeBounds,
    exclude_a: RangeId,
    exclude_b: RangeId,
) -> Option<RangeId> {
    let new_lower = bounds.lower().position();
    let new_upper = bounds.upper().position();
    let start = index.partition_point(|existing| existing.bounds.upper().position() <= new_lower);
    for existing in &index[start..] {
        if existing.bounds.lower().position() >= new_upper {
            break;
        }
        if existing.range_id != exclude_a && existing.range_id != exclude_b {
            return Some(existing.range_id);
        }
    }
    None
}

fn validate_merged_range_bounds(
    collection: &CollectionId,
    surviving: &RangeOwnership,
    existing_surviving: &RangeOwnership,
    existing_absorbed: &RangeOwnership,
) -> Result<(), CatalogError> {
    let surviving_id = surviving.range_id();
    let absorbed_id = existing_absorbed.range_id();
    let expected_bounds = existing_surviving
        .bounds()
        .merge_adjacent(existing_absorbed.bounds())
        .or_else(|_| {
            existing_absorbed
                .bounds()
                .merge_adjacent(existing_surviving.bounds())
        })
        .map_err(|_| CatalogError::InvalidMerge {
            collection: collection.clone(),
            surviving: surviving_id,
            absorbed: absorbed_id,
            reason: String::from("ranges are not contiguous and cannot be merged"),
        })?;
    if surviving.bounds() != &expected_bounds {
        return Err(CatalogError::InvalidMerge {
            collection: collection.clone(),
            surviving: surviving_id,
            absorbed: absorbed_id,
            reason: format!(
                "surviving bounds {} do not match contiguous union {expected_bounds}",
                surviving.bounds()
            ),
        });
    }
    match (
        existing_surviving.range_bounds(),
        existing_absorbed.range_bounds(),
    ) {
        (Some(left_exp), Some(right_exp)) => {
            let expected_explicit = left_exp
                .merge_adjacent(right_exp)
                .or_else(|_| right_exp.merge_adjacent(left_exp))
                .map_err(|_| CatalogError::InvalidMerge {
                    collection: collection.clone(),
                    surviving: surviving_id,
                    absorbed: absorbed_id,
                    reason: String::from("explicit range_bounds are not contiguous"),
                })?;
            if surviving.range_bounds() != Some(&expected_explicit) {
                return Err(CatalogError::InvalidMerge {
                    collection: collection.clone(),
                    surviving: surviving_id,
                    absorbed: absorbed_id,
                    reason: format!(
                        "surviving explicit range_bounds must match contiguous union \
                         {expected_explicit}"
                    ),
                });
            }
        }
        (None, None) => {
            if surviving.range_bounds().is_some() {
                return Err(CatalogError::InvalidMerge {
                    collection: collection.clone(),
                    surviving: surviving_id,
                    absorbed: absorbed_id,
                    reason: String::from("unexpected explicit range_bounds on merged range"),
                });
            }
        }
        _ => {
            return Err(CatalogError::InvalidMerge {
                collection: collection.clone(),
                surviving: surviving_id,
                absorbed: absorbed_id,
                reason: String::from("cannot merge ranges with mismatched explicit range_bounds"),
            });
        }
    }
    Ok(())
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
    collections: BTreeMap<CollectionId, ShardKeyMode>,
    ranges: BTreeMap<CollectionId, CollectionRanges>,
    total_ranges: usize,
}

impl ShardOwnershipCatalog {
    pub fn new() -> Self {
        Self::default()
    }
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
    pub fn shard_key_mode(&self, collection: &CollectionId) -> Option<ShardKeyMode> {
        self.collections.get(collection).copied()
    }
    pub fn apply_update(&mut self, entry: RangeOwnership) -> Result<UpdateOutcome, CatalogError> {
        entry.validate_replica_roles()?;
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
    pub fn apply_merge(
        &mut self,
        surviving: RangeOwnership,
        absorbed_range_id: RangeId,
    ) -> Result<(), CatalogError> {
        surviving.validate_replica_roles()?;
        let collection = surviving.collection().clone();
        match self.collections.get(&collection) {
            Some(&declared) if declared != surviving.shard_key_mode() => {
                return Err(CatalogError::ShardKeyModeMismatch {
                    collection,
                    declared,
                    attempted: surviving.shard_key_mode(),
                });
            }
            _ => {}
        }
        let surviving_id = surviving.range_id();
        if surviving_id == absorbed_range_id {
            return Err(CatalogError::InvalidMerge {
                collection,
                surviving: surviving_id,
                absorbed: absorbed_range_id,
                reason: String::from("cannot merge a range with itself"),
            });
        }
        let coll = self
            .ranges
            .get(&collection)
            .ok_or_else(|| CatalogError::UnknownRange {
                collection: collection.clone(),
                range_id: surviving_id,
            })?;
        let existing_surviving =
            coll.by_id
                .get(&surviving_id)
                .ok_or_else(|| CatalogError::UnknownRange {
                    collection: collection.clone(),
                    range_id: surviving_id,
                })?;
        let existing_absorbed =
            coll.by_id
                .get(&absorbed_range_id)
                .ok_or_else(|| CatalogError::UnknownRange {
                    collection: collection.clone(),
                    range_id: absorbed_range_id,
                })?;
        if surviving.version() <= existing_surviving.version() {
            return Err(CatalogError::StaleVersion {
                collection,
                range_id: surviving_id,
                current: existing_surviving.version(),
                attempted: surviving.version(),
            });
        }
        let max_existing_epoch = existing_surviving.epoch().max(existing_absorbed.epoch());
        if surviving.epoch() <= max_existing_epoch {
            return Err(CatalogError::InvalidMerge {
                collection,
                surviving: surviving_id,
                absorbed: absorbed_range_id,
                reason: format!(
                    "surviving epoch {} must strictly exceed max merged epoch {max_existing_epoch}",
                    surviving.epoch()
                ),
            });
        }
        validate_merged_range_bounds(
            &collection,
            &surviving,
            existing_surviving,
            existing_absorbed,
        )?;
        if let Some(existing) = overlapping_in_index_excluding(
            &coll.by_bounds,
            surviving.bounds(),
            surviving_id,
            absorbed_range_id,
        ) {
            return Err(CatalogError::OverlappingRange {
                collection,
                existing,
                attempted: surviving_id,
            });
        }
        if let Some(explicit) = surviving.range_bounds() {
            if let Some(existing) = overlapping_in_index_excluding(
                &coll.by_explicit_bounds,
                explicit,
                surviving_id,
                absorbed_range_id,
            ) {
                return Err(CatalogError::OverlappingRange {
                    collection,
                    existing,
                    attempted: surviving_id,
                });
            }
        }
        let absorbed_old_lower = existing_absorbed.bounds().lower().clone();
        let absorbed_old_explicit_lower =
            existing_absorbed.range_bounds().map(|b| b.lower().clone());
        let surviving_old_lower = existing_surviving.bounds().lower().clone();
        let surviving_old_explicit_lower =
            existing_surviving.range_bounds().map(|b| b.lower().clone());

        let coll = self
            .ranges
            .get_mut(&collection)
            .expect("invariant: collection validated above");
        replace_indexed_bound(
            &mut coll.by_bounds,
            absorbed_range_id,
            Some(&absorbed_old_lower),
            None,
        );
        if let Some(ref old_exp) = absorbed_old_explicit_lower {
            replace_indexed_bound(
                &mut coll.by_explicit_bounds,
                absorbed_range_id,
                Some(old_exp),
                None,
            );
        }
        let removed = coll.by_id.remove(&absorbed_range_id);
        assert!(
            removed.is_some(),
            "invariant: absorbed range existed immediately before removal"
        );
        replace_indexed_bound(
            &mut coll.by_bounds,
            surviving_id,
            Some(&surviving_old_lower),
            Some(surviving.bounds()),
        );
        if surviving_old_explicit_lower.is_some() || surviving.range_bounds().is_some() {
            replace_indexed_bound(
                &mut coll.by_explicit_bounds,
                surviving_id,
                surviving_old_explicit_lower.as_ref(),
                surviving.range_bounds(),
            );
        }
        coll.by_id.insert(surviving_id, surviving);
        self.total_ranges = self
            .total_ranges
            .checked_sub(1)
            .expect("invariant: total_ranges must be >= 1 when removing absorbed range");
        Ok(())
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
    pub fn range(&self, collection: &CollectionId, range_id: RangeId) -> Option<&RangeOwnership> {
        self.ranges.get(collection)?.by_id.get(&range_id)
    }
    pub fn ranges_for<'a>(
        &'a self,
        collection: &CollectionId,
    ) -> impl Iterator<Item = &'a RangeOwnership> {
        self.ranges
            .get(collection)
            .into_iter()
            .flat_map(|coll| coll.by_id.values())
    }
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
        matched.sort_unstable_by(|left, right| {
            let left_bounds = left.range_bounds().unwrap_or_else(|| left.bounds());
            let right_bounds = right.range_bounds().unwrap_or_else(|| right.bounds());
            left_bounds
                .cmp(right_bounds)
                .then_with(|| left.range_id().cmp(&right.range_id()))
        });
        matched
    }
    pub fn role_at(
        &self,
        node: &NodeIdentity,
        collection: &CollectionId,
        range_id: RangeId,
    ) -> Option<RangeRole> {
        self.range(collection, range_id)
            .map(|range| range.role_of(node))
    }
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
    pub fn range_count(&self) -> usize {
        self.total_ranges
    }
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
        let slot = crate::slot::hash_shard_key_to_slot(key);
        let lower = RangeBound::key(slot.range_key());
        let upper = match slot.value().checked_add(1) {
            Some(next) if next < crate::slot::PRODUCTION_HASH_SLOT_COUNT => {
                RangeBound::key(crate::slot::HashSlot::new(next).unwrap().range_key())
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
        let routed = catalog.route_shard_key(&orders, key).expect("");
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
        assert!(catalog.route(&events, b"zzz").is_none());
    }
    #[test]
    fn declaring_a_conflicting_mode_is_rejected() {
        let mut catalog = ShardOwnershipCatalog::new();
        let events = collection("events");
        catalog
            .declare_collection(events.clone(), ShardKeyMode::Ordered)
            .unwrap();
        catalog
            .declare_collection(events.clone(), ShardKeyMode::Ordered)
            .unwrap();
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
        let moved = current.transfer_to(ident("CN=node-b"), [ident("CN=node-a")]);
        let outcome = catalog.apply_update(moved).unwrap();
        assert_eq!(outcome, UpdateOutcome::Updated);
        let after = catalog.range(&orders, RangeId::new(1)).unwrap();
        assert_eq!(after.owner(), &ident("CN=node-b"));
        assert_eq!(after.version().value(), 2);
        assert_eq!(after.epoch().value(), 2);
        let replicas_changed = after.update_replicas([ident("CN=node-c")]);
        catalog.apply_update(replicas_changed).unwrap();
        let after2 = catalog.range(&orders, RangeId::new(1)).unwrap();
        assert_eq!(after2.version().value(), 3);
        assert_eq!(after2.epoch().value(), 2);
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
        catalog
            .apply_update(v1.transfer_to(ident("CN=node-b"), []))
            .unwrap();
        assert_eq!(
            catalog.range(&orders, RangeId::new(1)).unwrap().owner(),
            &ident("CN=node-b")
        );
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
        let orders = collection("orders");
        let mut leader = ShardOwnershipCatalog::new();
        let mut data_member = ShardOwnershipCatalog::new();
        let create = hash_range(&orders, 1, RangeBounds::full(), "CN=node-a");
        leader.apply_update(create.clone()).unwrap();
        assert_eq!(
            data_member.apply_update(create).unwrap(),
            UpdateOutcome::Created
        );
        assert_eq!(
            data_member.route(&orders, b"any-key").unwrap().owner(),
            &ident("CN=node-a")
        );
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
        assert_eq!(catalog.role_at(&node_a, &orders, RangeId::new(99)), None);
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
            .expect("");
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
            .expect("");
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
            other => panic!("{other:?}"),
        }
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
            other => panic!("{other:?}"),
        }
    }
    #[test]
    fn public_write_rejected_on_stale_ownership_epoch() {
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        let v1 = range_with(&orders, 1, RangeBounds::full(), "CN=node-a", &["CN=node-b"]);
        let original_epoch = v1.epoch();
        catalog.apply_update(v1.clone()).unwrap();
        let v2 = v1.transfer_to(ident("CN=node-b"), [ident("CN=node-a")]);
        catalog.apply_update(v2.clone()).unwrap();
        let v3 = v2.transfer_to(ident("CN=node-a"), [ident("CN=node-b")]);
        catalog.apply_update(v3.clone()).unwrap();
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
            other => panic!("{other:?}"),
        }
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
    fn binary_search_hash_routing_matches_linear_scan_across_1024_ranges_and_splits() {
        use crate::slot::{HashSlot, PRODUCTION_HASH_SLOT_COUNT};
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        let events = collection("events");
        let range_count: u16 = 1_024;
        let width: u16 = PRODUCTION_HASH_SLOT_COUNT / range_count;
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
            let binary = catalog.route(&orders, &key).expect("");
            let linear = catalog
                .ranges_for(&orders)
                .find(|r| r.bounds().contains(&key))
                .expect("");
            assert_eq!(binary.range_id(), linear.range_id());
            assert_eq!(binary.owner(), linear.owner());
        }
        for k in 0..2_048u32 {
            let shard_key = format!("order-key-{k}");
            let range_key = hash_shard_key_to_range_key(shard_key.as_bytes());
            let binary = catalog
                .route_shard_key(&orders, shard_key.as_bytes())
                .expect("");
            let linear = catalog
                .ranges_for(&orders)
                .find(|r| r.bounds().contains(&range_key))
                .expect("");
            assert_eq!(binary.range_id(), linear.range_id());
        }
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
        let r_eu = hash_range(&metrics, 1, bounds(&[0x00, 0x00], &[0x20, 0x00]), "CN=eu-1")
            .with_range_bounds(bounds(b"eu:0000", b"eu:9999"))
            .with_logical_partition_id("eu:h0");
        let r_us = hash_range(&metrics, 2, bounds(&[0x20, 0x00], &[0x40, 0x00]), "CN=us-1")
            .with_range_bounds(bounds(b"us:0000", b"us:9999"))
            .with_logical_partition_id("us:h0");
        catalog.apply_update(r_eu).expect("");
        catalog.apply_update(r_us).expect("");
        let eu_hit = catalog.route_ordered_key(&metrics, b"eu:1234").expect("");
        assert_eq!(eu_hit.range_id(), RangeId::new(1));
        assert_eq!(eu_hit.logical_partition_id(), Some("eu:h0"));
        let us_hit = catalog.route_ordered_key(&metrics, b"us:0000").expect("");
        assert_eq!(us_hit.range_id(), RangeId::new(2));
        assert!(catalog.route_ordered_key(&metrics, b"eu:9999").is_none());
        assert!(catalog.route_ordered_key(&metrics, b"ap:0001").is_none());
        let legacy = collection("legacy_orders");
        let shard_key = b"tenant:99";
        catalog
            .apply_update(hash_range(
                &legacy,
                7,
                single_hash_slot_bounds(shard_key),
                "CN=node-h",
            ))
            .expect("");
        let legacy_hit = catalog.route_ordered_key(&legacy, shard_key).expect("");
        assert_eq!(legacy_hit.range_id(), RangeId::new(7));
        assert_eq!(legacy_hit.owner(), &ident("CN=node-h"));
        assert!(catalog
            .route_ordered_key(&collection("missing"), b"any")
            .is_none());
    }
    #[test]
    fn ranges_overlapping_bounds_prunes_explicit_and_ordered_ranges_canonically() {
        let mut catalog = ShardOwnershipCatalog::new();
        let events = collection("events");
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
            catalog.apply_update(entry).expect("");
        }
        let only_mid = catalog.ranges_overlapping_bounds(&events, &bounds(b"g", b"m"));
        let only_mid_ids: Vec<u64> = only_mid.iter().map(|r| r.range_id().value()).collect();
        assert_eq!(only_mid_ids, vec![20]);
        let all_three = catalog.ranges_overlapping_bounds(&events, &bounds(b"f", b"n"));
        let all_three_ids: Vec<u64> = all_three.iter().map(|r| r.range_id().value()).collect();
        assert_eq!(all_three_ids, vec![30, 20, 10]);
        let full = catalog.ranges_overlapping_bounds(&events, &RangeBounds::full());
        let full_ids: Vec<u64> = full.iter().map(|r| r.range_id().value()).collect();
        assert_eq!(full_ids, vec![30, 20, 10]);
        assert!(catalog
            .ranges_overlapping_bounds(&events, &bounds(b"z", b"zz"))
            .is_empty());
        let hash_only = collection("hash_only");
        catalog
            .apply_update(hash_range(
                &hash_only,
                2,
                RangeBounds::new(RangeBound::key([0x20, 0x00]), RangeBound::Max).expect(""),
                "CN=hb",
            ))
            .expect("");
        catalog
            .apply_update(hash_range(
                &hash_only,
                1,
                RangeBounds::new(RangeBound::Min, RangeBound::key([0x20, 0x00])).expect(""),
                "CN=ha",
            ))
            .expect("");
        let scattered = catalog.ranges_overlapping_bounds(&hash_only, &bounds(b"a", b"b"));
        let scattered_ids: Vec<u64> = scattered.iter().map(|r| r.range_id().value()).collect();
        assert_eq!(scattered_ids, vec![1, 2]);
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
            .expect("");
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
            .expect("");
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
        catalog.apply_update(r1.clone()).expect("");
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
        let r2_ok = hash_range(&metrics, 2, bounds(&[0x20, 0x00], &[0x40, 0x00]), "CN=b")
            .with_range_bounds(bounds(b"m", b"z"));
        catalog.apply_update(r2_ok).expect("");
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
        let r1_shrunk = r1
            .update_replicas([ident("CN=replica-2")])
            .with_range_bounds(bounds(b"a", b"f"));
        catalog.apply_update(r1_shrunk).expect("");
        assert!(catalog.route_ordered_key(&metrics, b"g").is_none());
        assert_eq!(
            catalog
                .route_ordered_key(&metrics, b"b")
                .expect("")
                .range_id(),
            RangeId::new(1)
        );
    }
    #[test]
    fn range_bounds_merge_adjacent_accepts_contiguous_and_rejects_gaps_or_swapped_order() {
        let (left, right) = RangeBounds::full().split_at(b"m").expect("split");
        let merged = left.merge_adjacent(&right).expect("contiguous merge");
        assert_eq!(merged, RangeBounds::full());

        // Swapped order, gap, overlap, and unbounded full merges must fail.
        assert!(right.merge_adjacent(&left).is_err());
        assert!(bounds(b"a", b"g")
            .merge_adjacent(&bounds(b"m", b"z"))
            .is_err());
        assert!(bounds(b"a", b"n")
            .merge_adjacent(&bounds(b"m", b"z"))
            .is_err());
        assert!(RangeBounds::full()
            .merge_adjacent(&RangeBounds::full())
            .is_err());
    }
    #[test]
    fn catalog_split_then_merge_roundtrip_restores_full_keyspace_range() {
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        let initial = RangeOwnership::establish(
            orders.clone(),
            RangeId::new(1),
            ShardKeyMode::Ordered,
            RangeBounds::full(),
            ident("CN=node-a"),
            [ident("CN=node-b")],
            PlacementMetadata::with_replication_factor(2),
        );
        catalog.apply_update(initial.clone()).expect("initial");

        let (left_bounds, right_bounds) = initial.bounds().split_at(b"m").expect("split");
        catalog
            .apply_update(initial.with_bounds(left_bounds))
            .expect("shrink left");
        catalog
            .apply_update(RangeOwnership::establish(
                orders.clone(),
                RangeId::new(2),
                ShardKeyMode::Ordered,
                right_bounds,
                ident("CN=node-a"),
                [ident("CN=node-b")],
                PlacementMetadata::with_replication_factor(2),
            ))
            .expect("insert right");
        assert_eq!(catalog.range_count(), 2);

        let left = catalog
            .range(&orders, RangeId::new(1))
            .expect("left")
            .clone();
        let right = catalog
            .range(&orders, RangeId::new(2))
            .expect("right")
            .clone();
        let merged_bounds = left.bounds().merge_adjacent(right.bounds()).expect("merge");

        // Stale epoch (equal to existing max) must be rejected without mutating catalog.
        let stale_epoch_surviving = left.with_bounds(merged_bounds.clone());
        assert!(matches!(
            catalog.apply_merge(stale_epoch_surviving, RangeId::new(2)),
            Err(CatalogError::InvalidMerge { .. })
        ));
        assert_eq!(catalog.range_count(), 2);

        // Valid merge restores exact [Min, Max) full-keyspace coverage with bumped epoch/version.
        let surviving = left.with_merged_bounds(merged_bounds, right.epoch(), right.version());
        catalog
            .apply_merge(surviving, RangeId::new(2))
            .expect("merge succeeds");
        assert_eq!(catalog.range_count(), 1);
        assert!(catalog.range(&orders, RangeId::new(2)).is_none());
        let restored = catalog.range(&orders, RangeId::new(1)).expect("restored");
        assert_eq!(restored.bounds(), &RangeBounds::full());
        assert!(restored.epoch() > left.epoch());
        assert_eq!(
            catalog.route(&orders, b"a").expect("route a").range_id(),
            RangeId::new(1)
        );
        assert_eq!(
            catalog.route(&orders, b"z").expect("route z").range_id(),
            RangeId::new(1)
        );
    }
    #[test]
    fn catalog_apply_merge_rejects_non_adjacent_self_and_missing_ranges() {
        let mut catalog = ShardOwnershipCatalog::new();
        let events = collection("events");
        let r1 = RangeOwnership::establish(
            events.clone(),
            RangeId::new(1),
            ShardKeyMode::Ordered,
            RangeBounds::new(RangeBound::Min, RangeBound::key(b"g".to_vec())).expect("bounds"),
            ident("CN=node-a"),
            [],
            PlacementMetadata::with_replication_factor(1),
        );
        let r2 = RangeOwnership::establish(
            events.clone(),
            RangeId::new(2),
            ShardKeyMode::Ordered,
            bounds(b"g", b"m"),
            ident("CN=node-a"),
            [],
            PlacementMetadata::with_replication_factor(1),
        );
        let r3 = RangeOwnership::establish(
            events.clone(),
            RangeId::new(3),
            ShardKeyMode::Ordered,
            RangeBounds::new(RangeBound::key(b"m".to_vec()), RangeBound::Max).expect("bounds"),
            ident("CN=node-a"),
            [],
            PlacementMetadata::with_replication_factor(1),
        );
        for r in [&r1, &r2, &r3] {
            catalog.apply_update(r.clone()).expect("apply");
        }

        // Self-merge rejected.
        let self_attempt = r1.with_merged_bounds(r1.bounds().clone(), r1.epoch(), r1.version());
        assert!(matches!(
            catalog.apply_merge(self_attempt, RangeId::new(1)),
            Err(CatalogError::InvalidMerge { .. })
        ));

        // Non-adjacent r1 + r3 rejected.
        let non_adj = r1.with_merged_bounds(RangeBounds::full(), r3.epoch(), r3.version());
        assert!(matches!(
            catalog.apply_merge(non_adj, RangeId::new(3)),
            Err(CatalogError::InvalidMerge { .. })
        ));

        // Missing absorbed range rejected.
        let missing = r1.with_merged_bounds(RangeBounds::full(), r1.epoch(), r1.version());
        assert!(matches!(
            catalog.apply_merge(missing, RangeId::new(99)),
            Err(CatalogError::UnknownRange { .. })
        ));

        // Right-surviving merge (r3 absorbs r2 -> [g, Max)) also works and updates by_bounds.
        let union_23 = r2.bounds().merge_adjacent(r3.bounds()).expect("union");
        let surviving_r3 = r3.with_merged_bounds(union_23, r2.epoch(), r2.version());
        catalog
            .apply_merge(surviving_r3, RangeId::new(2))
            .expect("right-surviving merge");
        assert_eq!(catalog.range_count(), 2);
        assert!(catalog.range(&events, RangeId::new(2)).is_none());
        assert_eq!(
            catalog.route(&events, b"h").expect("route h").range_id(),
            RangeId::new(3)
        );
        assert_eq!(
            catalog.route(&events, b"z").expect("route z").range_id(),
            RangeId::new(3)
        );
    }
}
