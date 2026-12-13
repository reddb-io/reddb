//! Topology refresh and routing-hint client contract (issue #994, PRD #987, ADR 0037).
//!
//! Any-node routing ([`plan_route`](ShardOwnershipCatalog::plan_route), issue
//! #993) lets a request land on any data member and still do something correct.
//! This module is the *client-facing* half of that story: the contract a driver
//! uses to learn the cluster's shape, route directly to range owners, and stay
//! correct as ownership moves. Three mechanisms, in strict priority of authority:
//!
//! 1. **Polling** is the baseline and the source of authority. A driver fetches a
//!    [`TopologySnapshot`] — every range's bounds, owner, replicas, ownership
//!    epoch, and catalog version — and caches it in a [`ClientTopology`]. This is
//!    the only path that establishes *authoritative* topology, and a driver that
//!    only ever polls is always eventually correct.
//!
//! 2. **Routing hints** ([`RoutingHint`](super::routing::RoutingHint), carried on
//!    a redirect response from issue #993) are an *advisory correction*. When a
//!    write reaches a stale owner the response names the current owner+epoch; the
//!    driver applies that hint to stop hammering the stale node, but the hint is
//!    explicitly **not** authoritative — it cannot introduce ranges, it carries no
//!    replica set, and applying one raises [`needs_refresh`](ClientTopology::needs_refresh)
//!    so the driver knows to reconcile against an authoritative poll. This is
//!    ADR 0037's "stale ownership responses remain the mandatory correctness path"
//!    expressed on the client: correctness never *depends* on a hint, a hint only
//!    *accelerates* convergence.
//!
//! 3. **Push / subscription updates** ([`TopologyUpdate`]) are an optional
//!    accelerator where the transport supports them. A pushed snapshot or
//!    single-range delta flows through the *same monotonic apply path* as a poll,
//!    so a driver that misses a push is never wrong — the next poll (or the next
//!    redirect hint) carries it forward. Push is never mandatory for correctness.
//!
//! Like the rest of the cluster module this is a pure data/decision layer with no
//! I/O: [`topology_snapshot`](ShardOwnershipCatalog::topology_snapshot) projects a
//! catalog into a driver-facing payload, and [`ClientTopology`] models exactly how
//! a driver folds polls, hints, and pushes together. The transport that serialises
//! a snapshot onto the wire or pushes a delta is a separate concern on top.

use std::collections::BTreeMap;

use super::identity::NodeIdentity;
use super::ownership::{
    CatalogVersion, CollectionGroupId, CollectionId, OwnershipEpoch, PlacementAuthorityId,
    RangeBounds, RangeId, RangeOwnership, ReplicaRole, ShardKeyMode, ShardOwnershipCatalog,
};
use super::routing::RoutingHint;
use super::slot::hash_shard_key_to_range_key;
use crate::replication::{ReceivedSignal, SignalPlaneMessage};

/// What authority a topology/serving-graph projection carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopologyAuthority {
    /// Consumable by routers and drivers, but never sufficient to authorize a
    /// durable write without the owner-side epoch fence.
    RoutingMetadataOnly,
}

/// One range's routing metadata as a driver sees it.
///
/// Carries everything a driver needs to route a key directly to its owner and
/// fence the write at the right epoch: the half-open [`bounds`](Self::bounds) for
/// client-side range routing, the [`owner`](Self::owner) to send to, the
/// [`replicas`](Self::replicas) for read fan-out, the [`epoch`](Self::epoch) to
/// stamp a write at, and the [`version`](Self::version) used to decide whether an
/// incoming update is newer than what is cached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopologyRange {
    collection: CollectionId,
    collection_group: CollectionGroupId,
    placement_authority: PlacementAuthorityId,
    range_id: RangeId,
    shard_key_mode: ShardKeyMode,
    bounds: RangeBounds,
    owner: NodeIdentity,
    replicas: Vec<NodeIdentity>,
    compressed_archive_replicas: Vec<NodeIdentity>,
    epoch: OwnershipEpoch,
    version: CatalogVersion,
}

impl TopologyRange {
    fn from_ownership(range: &RangeOwnership) -> Self {
        Self {
            collection: range.collection().clone(),
            collection_group: range.collection_group().clone(),
            placement_authority: range.placement_authority().clone(),
            range_id: range.range_id(),
            shard_key_mode: range.shard_key_mode(),
            bounds: range.bounds().clone(),
            owner: range.owner().clone(),
            replicas: range.hot_mirror_replicas().to_vec(),
            compressed_archive_replicas: range.compressed_archive_replicas().to_vec(),
            epoch: range.epoch(),
            version: range.version(),
        }
    }

    accessors! {
        collection: &CollectionId,
        collection_group: &CollectionGroupId,
        placement_authority: &PlacementAuthorityId,
        range_id: RangeId,
        shard_key_mode: ShardKeyMode,
        bounds: &RangeBounds,
        owner: &NodeIdentity,
    }

    pub fn range_owner(&self) -> &NodeIdentity {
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

    pub fn promotion_candidates(&self) -> &[NodeIdentity] {
        &self.replicas
    }

    /// The epoch a driver should stamp a write to this range at — the same epoch
    /// the owner's [`admit_public_write`](ShardOwnershipCatalog::admit_public_write)
    /// gate will check (issue #990).
    pub fn epoch(&self) -> OwnershipEpoch {
        self.epoch
    }

    pub fn version(&self) -> CatalogVersion {
        self.version
    }

    fn key(&self) -> (CollectionId, RangeId) {
        (self.collection.clone(), self.range_id)
    }
}

/// A point-in-time, driver-facing projection of the ownership catalog — the
/// payload a topology poll returns.
///
/// The [`version`](Self::version) is the snapshot's high-water mark: the
/// **maximum** catalog version across its ranges (or [`CatalogVersion::initial`]
/// for an empty cluster). It is monotonic, but not a complete generation number:
/// two different ranges can independently advance to the same version. Drivers
/// therefore use it as a cheap stale-snapshot guard and still compare per-range
/// content for same-version full refreshes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopologySnapshot {
    version: CatalogVersion,
    ranges: Vec<TopologyRange>,
}

impl TopologySnapshot {
    /// The authority level carried by this serving graph projection.
    pub fn authority(&self) -> TopologyAuthority {
        TopologyAuthority::RoutingMetadataOnly
    }

    /// The snapshot generation — the high-water catalog version across its ranges.
    pub fn version(&self) -> CatalogVersion {
        self.version
    }

    /// Every range in the snapshot, in `(collection, range_id)` order.
    pub fn ranges(&self) -> &[TopologyRange] {
        &self.ranges
    }

    /// Look up one range by identity.
    pub fn range(&self, collection: &CollectionId, range_id: RangeId) -> Option<&TopologyRange> {
        self.ranges
            .iter()
            .find(|r| r.collection() == collection && r.range_id() == range_id)
    }

    /// Route a normalized range key to the range that owns it, by the same
    /// half-open containment predicate the server uses.
    pub fn route(&self, collection: &CollectionId, key: &[u8]) -> Option<&TopologyRange> {
        self.ranges
            .iter()
            .find(|r| r.collection() == collection && r.bounds().contains(key))
    }

    /// Route a logical shard key through the collection's shard-key mode.
    pub fn route_shard_key(
        &self,
        collection: &CollectionId,
        shard_key: &[u8],
    ) -> Option<&TopologyRange> {
        match self.shard_key_mode(collection)? {
            ShardKeyMode::Ordered => self.route(collection, shard_key),
            ShardKeyMode::Hash => {
                let range_key = hash_shard_key_to_range_key(shard_key);
                self.route(collection, &range_key)
            }
        }
    }

    fn shard_key_mode(&self, collection: &CollectionId) -> Option<ShardKeyMode> {
        self.ranges
            .iter()
            .find(|range| range.collection() == collection)
            .map(TopologyRange::shard_key_mode)
    }
}

impl ShardOwnershipCatalog {
    /// Project the catalog into a driver-facing [`TopologySnapshot`] — the payload
    /// a topology poll serves (issue #994).
    ///
    /// The snapshot carries every range's bounds, owner, replicas, ownership
    /// epoch, and catalog version, and stamps a generation
    /// ([`version`](TopologySnapshot::version)) drivers use to tell a newer
    /// snapshot from a stale one.
    pub fn topology_snapshot(&self) -> TopologySnapshot {
        let ranges: Vec<TopologyRange> =
            self.entries().map(TopologyRange::from_ownership).collect();
        let version = ranges
            .iter()
            .map(TopologyRange::version)
            .max()
            .unwrap_or_else(CatalogVersion::initial);
        TopologySnapshot { version, ranges }
    }
}

/// The result of folding a polled or pushed snapshot/delta into a [`ClientTopology`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshOutcome {
    /// The incoming data was strictly newer and was adopted; `ranges_changed`
    /// ranges were added or advanced.
    Applied { ranges_changed: usize },
    /// The incoming data was not newer than what is cached and was ignored — the
    /// monotonicity guard that makes out-of-order and duplicate delivery safe.
    Ignored,
}

impl RefreshOutcome {
    pub fn was_applied(self) -> bool {
        matches!(self, RefreshOutcome::Applied { .. })
    }
}

/// The result of applying an advisory [`RoutingHint`](super::routing::RoutingHint)
/// correction to a [`ClientTopology`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HintOutcome {
    /// The hint named a newer owner/epoch for a known range; the cached owner was
    /// corrected and [`needs_refresh`](ClientTopology::needs_refresh) was raised.
    Corrected,
    /// The cache already held this range at or beyond the hint's version; nothing
    /// changed (an authoritative apply had already overtaken the hint).
    AlreadyCurrent,
    /// The hint named a range the cache does not know. A hint is never
    /// authoritative enough to *introduce* a range, so no range was created;
    /// [`needs_refresh`](ClientTopology::needs_refresh) was raised so the driver
    /// polls for the authoritative topology.
    UnknownRange,
}

/// A topology change delivered over a push / subscription transport.
///
/// Both variants flow through the same monotonic apply path as a poll
/// ([`ClientTopology::apply_update`]), so a missed or out-of-order push is never a
/// correctness problem — it is only a missed *acceleration*.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopologyUpdate {
    /// A full snapshot push — identical in effect to a poll.
    Full(TopologySnapshot),
    /// A single range advanced; carries just that range's new metadata.
    Range(TopologyRange),
}

/// A driver's cached view of cluster topology, and the contract for keeping it
/// correct (issue #994).
///
/// Holds the ranges the driver believes in, the authoritative
/// [`version`](Self::version) of the last *polled or pushed* snapshot, and a
/// [`needs_refresh`](Self::needs_refresh) flag that is raised whenever the driver
/// is running on an advisory hint correction rather than authoritative topology.
///
/// The three inputs compose by authority: [`apply_refresh`](Self::apply_refresh)
/// and [`apply_update`](Self::apply_update) are authoritative and monotonic;
/// [`apply_hint`](Self::apply_hint) is advisory and only ever corrects a *known*
/// range's owner/epoch. Authority always wins — an authoritative apply that is
/// newer overwrites a prior hint correction and clears `needs_refresh`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientTopology {
    version: CatalogVersion,
    ranges: BTreeMap<(CollectionId, RangeId), TopologyRange>,
    needs_refresh: bool,
}

impl ClientTopology {
    /// Seed a cache from an initial topology poll.
    pub fn from_snapshot(snapshot: TopologySnapshot) -> Self {
        let mut cache = Self {
            version: snapshot.version(),
            ranges: BTreeMap::new(),
            needs_refresh: false,
        };
        for range in snapshot.ranges {
            cache.ranges.insert(range.key(), range);
        }
        cache
    }

    /// The authoritative generation of this cache — the version of the most recent
    /// snapshot or range delta adopted. Advisory hint corrections do **not** move
    /// it, so it always reflects authoritative topology.
    pub fn version(&self) -> CatalogVersion {
        self.version
    }

    /// Whether the cache is running on an advisory hint correction and should poll
    /// for authoritative topology. Raised by [`apply_hint`](Self::apply_hint);
    /// cleared by an authoritative [`apply_refresh`](Self::apply_refresh) (or a
    /// full-snapshot [`apply_update`](Self::apply_update)).
    pub fn needs_refresh(&self) -> bool {
        self.needs_refresh
    }

    /// The cached range owning a normalized range key.
    pub fn route(&self, collection: &CollectionId, key: &[u8]) -> Option<&TopologyRange> {
        self.ranges
            .values()
            .find(|r| r.collection() == collection && r.bounds().contains(key))
    }

    /// The owner a driver should send a request for `key` to — the routing answer.
    pub fn resolve(&self, collection: &CollectionId, key: &[u8]) -> Option<&NodeIdentity> {
        self.route_shard_key(collection, key)
            .map(TopologyRange::owner)
    }

    /// The cached range owning a logical shard key.
    pub fn route_shard_key(
        &self,
        collection: &CollectionId,
        shard_key: &[u8],
    ) -> Option<&TopologyRange> {
        match self.shard_key_mode(collection)? {
            ShardKeyMode::Ordered => self.route(collection, shard_key),
            ShardKeyMode::Hash => {
                let range_key = hash_shard_key_to_range_key(shard_key);
                self.route(collection, &range_key)
            }
        }
    }

    fn shard_key_mode(&self, collection: &CollectionId) -> Option<ShardKeyMode> {
        self.ranges
            .values()
            .find(|range| range.collection() == collection)
            .map(TopologyRange::shard_key_mode)
    }

    /// One cached range by identity.
    pub fn range(&self, collection: &CollectionId, range_id: RangeId) -> Option<&TopologyRange> {
        self.ranges.get(&(collection.clone(), range_id))
    }

    /// Adopt a freshly polled snapshot — the authoritative refresh path.
    ///
    /// Monotonic: the snapshot is adopted if its generation advances the cache's
    /// authoritative [`version`](Self::version), or if it carries same-generation
    /// range content that does not roll any cached range backwards. An adopted
    /// snapshot replaces the cached ranges wholesale and clears
    /// [`needs_refresh`](Self::needs_refresh); an older or duplicate one is
    /// [`Ignored`](RefreshOutcome::Ignored).
    pub fn apply_refresh(&mut self, snapshot: TopologySnapshot) -> RefreshOutcome {
        if !self.ranges.is_empty() && snapshot.version() < self.version {
            return RefreshOutcome::Ignored;
        }
        if self.snapshot_rolls_back_any_range(&snapshot) {
            return RefreshOutcome::Ignored;
        }
        let mut changed = 0usize;
        let mut next: BTreeMap<(CollectionId, RangeId), TopologyRange> = BTreeMap::new();
        for range in snapshot.ranges {
            let key = range.key();
            if self.ranges.get(&key) != Some(&range) {
                changed += 1;
            }
            next.insert(key, range);
        }
        if !self.ranges.is_empty() && snapshot.version <= self.version && changed == 0 {
            return RefreshOutcome::Ignored;
        }
        self.ranges = next;
        self.version = snapshot.version;
        self.needs_refresh = false;
        RefreshOutcome::Applied {
            ranges_changed: changed,
        }
    }

    fn snapshot_rolls_back_any_range(&self, snapshot: &TopologySnapshot) -> bool {
        snapshot.ranges().iter().any(|incoming| {
            self.ranges
                .get(&incoming.key())
                .is_some_and(|current| incoming.version() < current.version())
        })
    }

    /// Fold a pushed topology update in — the optional push/subscription path.
    ///
    /// A [`Full`](TopologyUpdate::Full) push is exactly an
    /// [`apply_refresh`](Self::apply_refresh). A [`Range`](TopologyUpdate::Range)
    /// delta advances a single range when its version is newer than the cached
    /// one (and bumps the authoritative version to match), or is
    /// [`Ignored`](RefreshOutcome::Ignored) when it is not newer. Because both go
    /// through the same monotonic guard, a missed push is never a correctness
    /// problem — a later poll or delta carries the change forward.
    pub fn apply_update(&mut self, update: TopologyUpdate) -> RefreshOutcome {
        match update {
            TopologyUpdate::Full(snapshot) => self.apply_refresh(snapshot),
            TopologyUpdate::Range(range) => {
                let key = range.key();
                if self
                    .ranges
                    .get(&key)
                    .is_some_and(|current| range.version() <= current.version())
                {
                    return RefreshOutcome::Ignored;
                }
                if range.version() > self.version {
                    self.version = range.version();
                }
                self.ranges.insert(key, range);
                RefreshOutcome::Applied { ranges_changed: 1 }
            }
        }
    }

    /// Apply an advisory routing-hint correction from a redirect response — the
    /// stale-ownership correctness path (issue #993, ADR 0037).
    ///
    /// A hint is **not** authoritative: it can only correct the owner/epoch of a
    /// range the cache already knows, and only when it is strictly newer than the
    /// cached range. On a correction the cached owner/epoch/version advance (the
    /// known bounds are kept; the replica set is left as-is because a hint carries
    /// none) and [`needs_refresh`](Self::needs_refresh) is raised so the driver
    /// reconciles against an authoritative poll. A hint for an unknown range
    /// creates nothing — it only raises `needs_refresh`.
    pub fn apply_hint(&mut self, hint: &RoutingHint) -> HintOutcome {
        let key = (hint.collection().clone(), hint.range_id());
        match self.ranges.get_mut(&key) {
            Some(range) => {
                if hint.version() <= range.version {
                    return HintOutcome::AlreadyCurrent;
                }
                range.owner = hint.owner().clone();
                range.epoch = hint.epoch();
                range.version = hint.version();
                self.needs_refresh = true;
                HintOutcome::Corrected
            }
            None => {
                self.needs_refresh = true;
                HintOutcome::UnknownRange
            }
        }
    }

    /// Consume signal-plane messages and refresh through the normal authoritative
    /// topology path when a peer reports a newer ownership-catalog version.
    ///
    /// The signal is only a trigger: it does not mutate cached ownership itself.
    /// Stale, duplicate, missing, or non-catalog signals are ignored, and the
    /// snapshot returned by `refresh` is still applied through the same monotonic
    /// [`apply_refresh`](Self::apply_refresh) guard as an ordinary poll.
    pub fn refresh_on_newer_catalog_signal(
        &mut self,
        signals: impl IntoIterator<Item = ReceivedSignal>,
        mut refresh: impl FnMut() -> TopologySnapshot,
    ) -> Option<RefreshOutcome> {
        for signal in signals {
            let SignalPlaneMessage::CatalogVersionHint(hint) = signal.message else {
                continue;
            };
            if hint.ownership_catalog_version > self.version.value() {
                return Some(self.apply_refresh(refresh()));
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::ownership::{PlacementMetadata, RangeBound, ShardKeyMode};
    use crate::cluster::routing::{RequestOperation, RouteDecision, RoutedRequest, RoutingPolicy};

    fn collection(name: &str) -> CollectionId {
        CollectionId::new(name).unwrap()
    }

    fn ident(cn: &str) -> NodeIdentity {
        NodeIdentity::from_certificate_subject(cn).unwrap()
    }

    fn full_range(coll: &CollectionId, id: u64, owner: &str, replicas: &[&str]) -> RangeOwnership {
        RangeOwnership::establish(
            coll.clone(),
            RangeId::new(id),
            ShardKeyMode::Hash,
            RangeBounds::full(),
            ident(owner),
            replicas.iter().map(|r| ident(r)),
            PlacementMetadata::with_replication_factor(3),
        )
    }

    fn split_range(
        coll: &CollectionId,
        id: u64,
        lower: RangeBound,
        upper: RangeBound,
        owner: &str,
    ) -> RangeOwnership {
        RangeOwnership::establish(
            coll.clone(),
            RangeId::new(id),
            ShardKeyMode::Ordered,
            RangeBounds::new(lower, upper).unwrap(),
            ident(owner),
            Vec::<NodeIdentity>::new(),
            PlacementMetadata::with_replication_factor(1),
        )
    }

    fn two_part_catalog(parts: &CollectionId) -> ShardOwnershipCatalog {
        catalog_with([
            split_range(
                parts,
                1,
                RangeBound::Min,
                RangeBound::key(b"m"),
                "CN=node-a",
            ),
            split_range(
                parts,
                2,
                RangeBound::key(b"m"),
                RangeBound::Max,
                "CN=node-b",
            ),
        ])
    }

    fn single_hash_slot_bounds(key: &[u8]) -> RangeBounds {
        let slot = super::super::slot::hash_shard_key_to_slot(key);
        let upper = match slot.value().checked_add(1) {
            Some(next) if next < super::super::slot::PRODUCTION_HASH_SLOT_COUNT => {
                RangeBound::key(super::super::slot::HashSlot::new(next).unwrap().range_key())
            }
            _ => RangeBound::Max,
        };
        RangeBounds::new(RangeBound::key(slot.range_key()), upper).unwrap()
    }

    fn catalog_with(ranges: impl IntoIterator<Item = RangeOwnership>) -> ShardOwnershipCatalog {
        let mut catalog = ShardOwnershipCatalog::new();
        for range in ranges {
            catalog.apply_update(range).unwrap();
        }
        catalog
    }

    fn transfer(
        cat: &mut ShardOwnershipCatalog,
        coll: &CollectionId,
        id: u64,
        to: &str,
        replicas: &[&str],
    ) {
        let cur = cat.range(coll, RangeId::new(id)).unwrap().clone();
        cat.apply_update(cur.transfer_to(ident(to), replicas.iter().map(|r| ident(r))))
            .unwrap();
    }

    fn tx_hint(cat: &ShardOwnershipCatalog, from: &str, coll: &CollectionId) -> RoutingHint {
        let req = RoutedRequest::new(coll.clone(), b"k".to_vec(), RequestOperation::Transaction);
        match cat.plan_route(&ident(from), &req, &RoutingPolicy::forwarding()) {
            RouteDecision::Redirect { hint, .. } => hint,
            other => panic!("expected Redirect, got {other:?}"),
        }
    }

    #[test]
    fn snapshot_metadata_replica_roles_transitions_and_client_routing() {
        let orders = collection("orders");
        let base_cat = catalog_with([full_range(&orders, 1, "CN=node-a", &["CN=node-b"])]);
        let snap = base_cat.topology_snapshot();
        assert_eq!(
            (snap.version(), snap.ranges().len()),
            (CatalogVersion::initial(), 1)
        );
        let r = snap.route(&orders, b"any-key").unwrap();
        assert_eq!(
            (r.owner(), r.replicas(), r.epoch(), r.range_id()),
            (
                &ident("CN=node-a"),
                &[ident("CN=node-b")][..],
                OwnershipEpoch::initial(),
                RangeId::new(1)
            )
        );

        // Explicit replica roles + group/authority projection across transitions.
        let mut role_cat = catalog_with([full_range(&orders, 1, "CN=node-a", &["CN=node-b"])
            .with_collection_group(CollectionGroupId::new("commerce").unwrap())
            .with_placement_authority(PlacementAuthorityId::new("pa-commerce-1").unwrap())
            .with_compressed_archive_replicas([ident("CN=node-c")])]);
        let rsnap = role_cat.topology_snapshot();
        assert_eq!(rsnap.authority(), TopologyAuthority::RoutingMetadataOnly);
        let rr = rsnap.route(&orders, b"any-key").unwrap();
        assert_eq!(
            (
                rr.owner(),
                rr.range_owner(),
                rr.collection_group(),
                rr.placement_authority()
            ),
            (
                &ident("CN=node-a"),
                &ident("CN=node-a"),
                &CollectionGroupId::new("commerce").unwrap(),
                &PlacementAuthorityId::new("pa-commerce-1").unwrap()
            )
        );
        assert_eq!(
            (
                rr.hot_mirror_replicas(),
                rr.compressed_archive_replicas(),
                rr.promotion_candidates()
            ),
            (
                &[ident("CN=node-b")][..],
                &[ident("CN=node-c")][..],
                &[ident("CN=node-b")][..]
            )
        );
        assert_eq!(
            (
                rr.replica_role_of(&ident("CN=node-b")),
                rr.replica_role_of(&ident("CN=node-c"))
            ),
            (
                Some(ReplicaRole::HotMirror),
                Some(ReplicaRole::CompressedArchive)
            )
        );

        transfer(&mut role_cat, &orders, 1, "CN=node-b", &["CN=node-a"]);
        let cur = role_cat.range(&orders, RangeId::new(1)).unwrap().clone();
        role_cat
            .apply_update(cur.update_replica_roles([ident("CN=node-a")], [ident("CN=node-d")]))
            .unwrap();
        let proj = role_cat
            .topology_snapshot()
            .range(&orders, RangeId::new(1))
            .unwrap()
            .clone();
        assert_eq!(
            (
                proj.range_owner(),
                proj.hot_mirror_replicas(),
                proj.compressed_archive_replicas(),
                proj.placement_authority()
            ),
            (
                &ident("CN=node-b"),
                &[ident("CN=node-a")][..],
                &[ident("CN=node-d")][..],
                &PlacementAuthorityId::new("pa-commerce-1").unwrap()
            )
        );

        // Multi-range ordered routing + hash shard-key slot routing.
        let parts = collection("parts");
        let psnap = two_part_catalog(&parts).topology_snapshot();
        assert_eq!(
            (
                psnap.route(&parts, b"apple").unwrap().owner(),
                psnap.route(&parts, b"zebra").unwrap().owner()
            ),
            (&ident("CN=node-a"), &ident("CN=node-b"))
        );

        let key = b"tenant:42";
        let slot_cat = catalog_with([RangeOwnership::establish(
            orders.clone(),
            RangeId::new(1),
            ShardKeyMode::Hash,
            single_hash_slot_bounds(key),
            ident("CN=node-a"),
            Vec::<NodeIdentity>::new(),
            PlacementMetadata::with_replication_factor(1),
        )]);
        let client = ClientTopology::from_snapshot(slot_cat.topology_snapshot());
        assert!(!client.needs_refresh());
        assert_eq!(
            client.route_shard_key(&orders, key).unwrap().owner(),
            &ident("CN=node-a")
        );
        assert_eq!(client.resolve(&orders, key).unwrap(), &ident("CN=node-a"));
    }

    #[test]
    fn monotonic_refresh_same_generation_updates_and_rollback_protection() {
        // Basic monotonic refresh & duplicate no-op.
        let orders = collection("orders");
        let mut cat = catalog_with([full_range(&orders, 1, "CN=node-a", &["CN=node-b"])]);
        let mut client = ClientTopology::from_snapshot(cat.topology_snapshot());
        let v1 = client.version();
        transfer(&mut cat, &orders, 1, "CN=node-b", &["CN=node-a"]);
        let fresh = cat.topology_snapshot();
        assert!(fresh.version() > v1);
        assert_eq!(
            client.apply_refresh(fresh.clone()),
            RefreshOutcome::Applied { ranges_changed: 1 }
        );
        assert_eq!(client.resolve(&orders, b"k").unwrap(), &ident("CN=node-b"));
        assert_eq!(client.apply_refresh(fresh), RefreshOutcome::Ignored);

        // Same-generation snapshot with another range changed applies; conflicting fork cannot roll back.
        let parts = collection("parts");
        let base = two_part_catalog(&parts);
        let mut live = base.clone();
        let mut fork = base;
        let mut c_parts = ClientTopology::from_snapshot(live.topology_snapshot());

        transfer(&mut live, &parts, 1, "CN=node-c", &[]);
        assert_eq!(
            c_parts.apply_refresh(live.topology_snapshot()),
            RefreshOutcome::Applied { ranges_changed: 1 }
        );
        assert_eq!(
            c_parts.resolve(&parts, b"apple").unwrap(),
            &ident("CN=node-c")
        );

        // Fork only moved range 2 (range 1 is still v1) -> rejected so range 1 never rolls back.
        transfer(&mut fork, &parts, 2, "CN=node-d", &[]);
        let fork_snap = fork.topology_snapshot();
        assert_eq!(fork_snap.version(), c_parts.version());
        assert_eq!(c_parts.apply_refresh(fork_snap), RefreshOutcome::Ignored);
        assert_eq!(
            (
                c_parts.resolve(&parts, b"apple").unwrap(),
                c_parts.resolve(&parts, b"zebra").unwrap()
            ),
            (&ident("CN=node-c"), &ident("CN=node-b"))
        );

        // Live moves range 2 as well (same max version, no rollback) -> applied!
        transfer(&mut live, &parts, 2, "CN=node-d", &[]);
        let same_gen = live.topology_snapshot();
        assert_eq!(same_gen.version(), c_parts.version());
        assert_eq!(
            c_parts.apply_refresh(same_gen),
            RefreshOutcome::Applied { ranges_changed: 1 }
        );
        assert_eq!(
            c_parts.resolve(&parts, b"zebra").unwrap(),
            &ident("CN=node-d")
        );
    }

    #[test]
    fn advisory_hints_are_bounded_and_reconciled_by_authoritative_poll() {
        let orders = collection("orders");
        let mut cat = catalog_with([full_range(&orders, 1, "CN=node-a", &["CN=node-b"])]);
        let early_hint = tx_hint(&cat, "CN=node-b", &orders);
        let mut client = ClientTopology::from_snapshot(cat.topology_snapshot());

        transfer(&mut cat, &orders, 1, "CN=node-b", &["CN=node-a"]);
        assert_eq!(client.resolve(&orders, b"k").unwrap(), &ident("CN=node-a"));

        // Redirect hint corrects routing, flags needs_refresh; authoritative poll clears flag & restores replicas.
        let hint = tx_hint(&cat, "CN=node-a", &orders);
        assert_eq!(client.apply_hint(&hint), HintOutcome::Corrected);
        assert_eq!(client.resolve(&orders, b"k").unwrap(), &ident("CN=node-b"));
        assert!(client.needs_refresh());
        assert!(client.apply_refresh(cat.topology_snapshot()).was_applied());
        assert!(!client.needs_refresh());
        assert_eq!(
            client.range(&orders, RangeId::new(1)).unwrap().replicas(),
            &[ident("CN=node-a")]
        );

        // Stale early hint is ignored once authoritative cache is ahead.
        assert_eq!(client.apply_hint(&early_hint), HintOutcome::AlreadyCurrent);
        assert_eq!(client.resolve(&orders, b"k").unwrap(), &ident("CN=node-b"));
        assert!(!client.needs_refresh());

        // Hint for unknown range never invents topology, only raises needs_refresh.
        let other = collection("other");
        let foreign = catalog_with([full_range(&other, 9, "CN=node-z", &[])]);
        assert_eq!(
            client.apply_hint(&tx_hint(&foreign, "CN=node-b", &other)),
            HintOutcome::UnknownRange
        );
        assert!(client.range(&other, RangeId::new(9)).is_none() && client.needs_refresh());
    }

    #[test]
    fn push_updates_handle_full_delta_missed_and_out_of_order_delivery() {
        // Full snapshot push & missed-push fallback via hint + poll.
        let orders = collection("orders");
        let mut cat = catalog_with([full_range(&orders, 1, "CN=node-a", &["CN=node-b"])]);
        let mut c_full = ClientTopology::from_snapshot(cat.topology_snapshot());
        let mut c_miss = c_full.clone();
        transfer(&mut cat, &orders, 1, "CN=node-b", &["CN=node-a"]);
        let full_push = TopologyUpdate::Full(cat.topology_snapshot());
        assert!(c_full.apply_update(full_push).was_applied());
        assert_eq!(c_full.resolve(&orders, b"k").unwrap(), &ident("CN=node-b"));

        // c_miss dropped the push -> converges via redirect hint + baseline poll.
        assert_eq!(c_miss.resolve(&orders, b"k").unwrap(), &ident("CN=node-a"));
        assert_eq!(
            c_miss.apply_hint(&tx_hint(&cat, "CN=node-a", &orders)),
            HintOutcome::Corrected
        );
        assert_eq!(c_miss.resolve(&orders, b"k").unwrap(), &ident("CN=node-b"));
        assert!(
            c_miss.needs_refresh()
                && c_miss.apply_refresh(cat.topology_snapshot()).was_applied()
                && !c_miss.needs_refresh()
        );

        // Single-range delta push advances only target range.
        let parts = collection("parts");
        let mut pcat = two_part_catalog(&parts);
        let mut pc = ClientTopology::from_snapshot(pcat.topology_snapshot());
        transfer(&mut pcat, &parts, 2, "CN=node-c", &[]);
        let moved = pcat
            .topology_snapshot()
            .range(&parts, RangeId::new(2))
            .unwrap()
            .clone();
        assert_eq!(
            pc.apply_update(TopologyUpdate::Range(moved)),
            RefreshOutcome::Applied { ranges_changed: 1 }
        );
        assert_eq!(
            (
                pc.resolve(&parts, b"apple").unwrap(),
                pc.resolve(&parts, b"zebra").unwrap()
            ),
            (&ident("CN=node-a"), &ident("CN=node-c"))
        );

        // Out-of-order delta pushes: v3 arrives before v2; late v2 is ignored.
        let mut ocat = catalog_with([full_range(&orders, 1, "CN=node-a", &["CN=node-b"])]);
        let mut oc = ClientTopology::from_snapshot(ocat.topology_snapshot());
        transfer(&mut ocat, &orders, 1, "CN=node-b", &["CN=node-a"]);
        let push_v2 = ocat
            .topology_snapshot()
            .range(&orders, RangeId::new(1))
            .unwrap()
            .clone();
        transfer(&mut ocat, &orders, 1, "CN=node-c", &["CN=node-b"]);
        let push_v3 = ocat
            .topology_snapshot()
            .range(&orders, RangeId::new(1))
            .unwrap()
            .clone();
        assert!(oc
            .apply_update(TopologyUpdate::Range(push_v3))
            .was_applied());
        assert_eq!(oc.resolve(&orders, b"k").unwrap(), &ident("CN=node-c"));
        assert_eq!(
            oc.apply_update(TopologyUpdate::Range(push_v2)),
            RefreshOutcome::Ignored
        );
        assert_eq!(oc.resolve(&orders, b"k").unwrap(), &ident("CN=node-c"));
    }
}
