#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Pure, zero-IO cluster protocol version negotiation and capability gating.
//!
//! Tracks each admitted cluster peer's advertised `[min_version, max_version]` protocol range and
//! capability set so mixed-version rolling upgrades safely negotiate the highest mutually
//! supported protocol version (`min(peer.max_version)`), gate newer capabilities off until every
//! peer supports them, enforce the `N-1` rolling-upgrade skew window, and protect a monotonic
//! cluster-wide protocol floor against accidental downgrades.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

/// Monotonic cluster wire/behavior protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ClusterProtocolVersion(pub u32);

/// Original cluster Raft control plane and mirror replication baseline.
pub const V1_BASELINE: ClusterProtocolVersion = ClusterProtocolVersion(1);
/// Distributed 2PC / Parallel Commits, `WatchTopology` streaming, and `LIST` partitioning.
pub const V2_DIST_TXN_AND_TOPOLOGY: ClusterProtocolVersion = ClusterProtocolVersion(2);
/// HLC follower reads (`AS OF SYSTEM TIME`), advisory gossip, cluster backup, distributed joins,
/// and Google F1 online schema changes.
pub const V3_FOLLOWER_READS_AND_DIST_SQL: ClusterProtocolVersion = ClusterProtocolVersion(3);
/// Multi-Raft data plane, cluster changefeeds, multi-way distributed joins, and online range
/// merges.
pub const V4_MULTI_RAFT_CHANGEFEED_MERGE: ClusterProtocolVersion = ClusterProtocolVersion(4);
/// Highest protocol version understood by this binary.
pub const CURRENT_CLUSTER_PROTOCOL_VERSION: ClusterProtocolVersion = V4_MULTI_RAFT_CHANGEFEED_MERGE;
/// Lowest protocol version accepted by this binary.
pub const MIN_SUPPORTED_CLUSTER_PROTOCOL_VERSION: ClusterProtocolVersion = V1_BASELINE;

impl ClusterProtocolVersion {
    pub const V1_BASELINE: Self = V1_BASELINE;
    pub const V2_DIST_TXN_AND_TOPOLOGY: Self = V2_DIST_TXN_AND_TOPOLOGY;
    pub const V3_FOLLOWER_READS_AND_DIST_SQL: Self = V3_FOLLOWER_READS_AND_DIST_SQL;
    pub const V4_MULTI_RAFT_CHANGEFEED_MERGE: Self = V4_MULTI_RAFT_CHANGEFEED_MERGE;
    pub const CURRENT: Self = CURRENT_CLUSTER_PROTOCOL_VERSION;
    pub const MIN_SUPPORTED: Self = MIN_SUPPORTED_CLUSTER_PROTOCOL_VERSION;

    #[inline]
    pub const fn new(version: u32) -> Self {
        Self(version)
    }

    #[inline]
    pub const fn as_u32(self) -> u32 {
        self.0
    }
}

impl fmt::Display for ClusterProtocolVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v{}", self.0)
    }
}

const _: () = assert!(V1_BASELINE.0 == 1);
const _: () = assert!(V2_DIST_TXN_AND_TOPOLOGY.0 == 2);
const _: () = assert!(V3_FOLLOWER_READS_AND_DIST_SQL.0 == 3);
const _: () = assert!(V4_MULTI_RAFT_CHANGEFEED_MERGE.0 == 4);
const _: () =
    assert!(MIN_SUPPORTED_CLUSTER_PROTOCOL_VERSION.0 <= CURRENT_CLUSTER_PROTOCOL_VERSION.0);

/// Named cluster protocol capability gated behind an effective negotiated protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterCapability {
    DistributedTxn2Pc,
    ParallelCommits1Rtt,
    WatchTopology,
    FollowerReadsHlc,
    AdvisoryGossip,
    ClusterBackupPitr,
    DistributedJoin,
    OnlineSchemaChangeF1,
    MultiWayJoin,
    RangeMerge,
    ClusterChangefeed,
    MultiRaftDataPlane,
    #[serde(other)]
    Unknown,
}

/// Canonical ordered list of all known protocol capabilities supported by this binary.
pub const ALL_KNOWN_CAPABILITIES: &[ClusterCapability] = &[
    ClusterCapability::DistributedTxn2Pc,
    ClusterCapability::ParallelCommits1Rtt,
    ClusterCapability::WatchTopology,
    ClusterCapability::FollowerReadsHlc,
    ClusterCapability::AdvisoryGossip,
    ClusterCapability::ClusterBackupPitr,
    ClusterCapability::DistributedJoin,
    ClusterCapability::OnlineSchemaChangeF1,
    ClusterCapability::MultiWayJoin,
    ClusterCapability::RangeMerge,
    ClusterCapability::ClusterChangefeed,
    ClusterCapability::MultiRaftDataPlane,
];

impl ClusterCapability {
    /// Minimum cluster protocol version required before this capability may be activated.
    #[inline]
    pub const fn min_protocol_version(self) -> ClusterProtocolVersion {
        match self {
            Self::DistributedTxn2Pc | Self::ParallelCommits1Rtt | Self::WatchTopology => {
                V2_DIST_TXN_AND_TOPOLOGY
            }
            Self::FollowerReadsHlc
            | Self::AdvisoryGossip
            | Self::ClusterBackupPitr
            | Self::DistributedJoin
            | Self::OnlineSchemaChangeF1 => V3_FOLLOWER_READS_AND_DIST_SQL,
            Self::MultiWayJoin
            | Self::RangeMerge
            | Self::ClusterChangefeed
            | Self::MultiRaftDataPlane => V4_MULTI_RAFT_CHANGEFEED_MERGE,
            Self::Unknown => ClusterProtocolVersion(u32::MAX),
        }
    }

    /// Returns `true` for capabilities known to this binary (`false` for `Unknown`).
    #[inline]
    pub const fn is_known(self) -> bool {
        !matches!(self, Self::Unknown)
    }

    /// Stable snake_case identifier matching serde serialization.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DistributedTxn2Pc => "distributed_txn2_pc",
            Self::ParallelCommits1Rtt => "parallel_commits1_rtt",
            Self::WatchTopology => "watch_topology",
            Self::FollowerReadsHlc => "follower_reads_hlc",
            Self::AdvisoryGossip => "advisory_gossip",
            Self::ClusterBackupPitr => "cluster_backup_pitr",
            Self::DistributedJoin => "distributed_join",
            Self::OnlineSchemaChangeF1 => "online_schema_change_f1",
            Self::MultiWayJoin => "multi_way_join",
            Self::RangeMerge => "range_merge",
            Self::ClusterChangefeed => "cluster_changefeed",
            Self::MultiRaftDataPlane => "multi_raft_data_plane",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for ClusterCapability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Returns the set of all known capabilities unlocked at protocol version `v`.
pub fn capabilities_for_version(v: ClusterProtocolVersion) -> BTreeSet<ClusterCapability> {
    ALL_KNOWN_CAPABILITIES
        .iter()
        .copied()
        .filter(|cap| cap.min_protocol_version() <= v)
        .collect()
}

/// Protocol version range and capabilities advertised by a single cluster node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeProtocolAdvertisement {
    pub node_id: String,
    pub min_version: ClusterProtocolVersion,
    pub max_version: ClusterProtocolVersion,
    pub capabilities: BTreeSet<ClusterCapability>,
    pub binary_version: String,
    pub advertised_at_ms: u64,
}

impl NodeProtocolAdvertisement {
    /// Builds an advertisement for a node running the current binary protocol range.
    pub fn for_current_binary(
        node_id: impl Into<String>,
        binary_version: impl Into<String>,
        advertised_at_ms: u64,
    ) -> Self {
        Self::for_version_range(
            node_id,
            MIN_SUPPORTED_CLUSTER_PROTOCOL_VERSION,
            CURRENT_CLUSTER_PROTOCOL_VERSION,
            binary_version,
            advertised_at_ms,
        )
    }

    /// Builds an advertisement for a node supporting `[min_version, max_version]` with all
    /// standard capabilities up through `max_version`.
    pub fn for_version_range(
        node_id: impl Into<String>,
        min_version: ClusterProtocolVersion,
        max_version: ClusterProtocolVersion,
        binary_version: impl Into<String>,
        advertised_at_ms: u64,
    ) -> Self {
        Self {
            node_id: node_id.into(),
            min_version,
            max_version,
            capabilities: capabilities_for_version(max_version),
            binary_version: binary_version.into(),
            advertised_at_ms,
        }
    }
}

/// Failure modes while validating peer protocol advertisements, skew windows, or capability gates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProtocolCompatibilityError {
    UnsupportedVersionRange {
        node_id: String,
        min_version: ClusterProtocolVersion,
        max_version: ClusterProtocolVersion,
        cluster_floor: ClusterProtocolVersion,
        reason: String,
    },
    VersionSkewExceedsWindow {
        min_max_version: ClusterProtocolVersion,
        max_max_version: ClusterProtocolVersion,
        max_skew: u32,
    },
    CapabilityNotActive {
        capability: ClusterCapability,
        required_version: ClusterProtocolVersion,
        effective_version: Option<ClusterProtocolVersion>,
    },
    NoAdmittedPeers,
}

impl fmt::Display for ProtocolCompatibilityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersionRange {
                node_id,
                min_version,
                max_version,
                cluster_floor,
                reason,
            } => write!(
                f,
                "node `{node_id}` protocol range [{min_version}, {max_version}] is incompatible \
                 with cluster floor {cluster_floor}: {reason}"
            ),
            Self::VersionSkewExceedsWindow {
                min_max_version,
                max_max_version,
                max_skew,
            } => write!(
                f,
                "cluster protocol skew between {min_max_version} and {max_max_version} exceeds \
                 allowed rolling-upgrade window of {max_skew}"
            ),
            Self::CapabilityNotActive {
                capability,
                required_version,
                effective_version,
            } => match effective_version {
                Some(effective) => write!(
                    f,
                    "cluster capability `{capability}` requires {required_version} and all peers' \
                     support (effective cluster protocol is {effective})"
                ),
                None => write!(
                    f,
                    "cluster capability `{capability}` requires {required_version} but no \
                     compatible effective protocol version is active"
                ),
            },
            Self::NoAdmittedPeers => {
                write!(f, "no admitted peers in cluster protocol negotiation state")
            }
        }
    }
}

impl std::error::Error for ProtocolCompatibilityError {}

/// Serializable snapshot of cluster-wide protocol version negotiation state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtocolClusterSummary {
    pub effective_version: Option<ClusterProtocolVersion>,
    pub floor_version: ClusterProtocolVersion,
    pub peer_count: usize,
    pub min_peer_max_version: Option<ClusterProtocolVersion>,
    pub max_peer_max_version: Option<ClusterProtocolVersion>,
    pub rolling_upgrade_n_minus_1_ok: bool,
    pub active_capabilities: BTreeSet<ClusterCapability>,
    pub peers: Vec<NodeProtocolAdvertisement>,
}

/// Pure, zero-IO cluster protocol version state machine and rolling-upgrade gatekeeper.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterProtocolState {
    peers: BTreeMap<String, NodeProtocolAdvertisement>,
    floor_version: ClusterProtocolVersion,
}

impl Default for ClusterProtocolState {
    fn default() -> Self {
        Self::new()
    }
}

impl ClusterProtocolState {
    /// Creates an empty protocol state anchored at `MIN_SUPPORTED_CLUSTER_PROTOCOL_VERSION`.
    pub fn new() -> Self {
        Self {
            peers: BTreeMap::new(),
            floor_version: MIN_SUPPORTED_CLUSTER_PROTOCOL_VERSION,
        }
    }

    /// Creates an empty protocol state anchored at a persisted/ratcheted `floor_version`.
    pub fn with_floor_version(
        floor_version: ClusterProtocolVersion,
    ) -> Result<Self, ProtocolCompatibilityError> {
        if floor_version < MIN_SUPPORTED_CLUSTER_PROTOCOL_VERSION {
            return Err(ProtocolCompatibilityError::UnsupportedVersionRange {
                node_id: String::from("<cluster>"),
                min_version: floor_version,
                max_version: floor_version,
                cluster_floor: MIN_SUPPORTED_CLUSTER_PROTOCOL_VERSION,
                reason: String::from("protocol floor must be at least v1"),
            });
        }
        Ok(Self {
            peers: BTreeMap::new(),
            floor_version,
        })
    }

    pub fn floor_version(&self) -> ClusterProtocolVersion {
        self.floor_version
    }

    pub fn peers(&self) -> &BTreeMap<String, NodeProtocolAdvertisement> {
        &self.peers
    }

    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Monotonically ratchets the persisted cluster protocol floor upward.
    ///
    /// Rejects downgrades below the current floor and rejects floors above the currently
    /// negotiated effective version when peers are admitted.
    pub fn ratchet_floor(
        &mut self,
        target_floor: ClusterProtocolVersion,
    ) -> Result<ClusterProtocolVersion, ProtocolCompatibilityError> {
        if target_floor < self.floor_version {
            return Err(ProtocolCompatibilityError::UnsupportedVersionRange {
                node_id: String::from("<cluster>"),
                min_version: target_floor,
                max_version: target_floor,
                cluster_floor: self.floor_version,
                reason: String::from("cannot downgrade ratcheted cluster protocol floor"),
            });
        }
        if !self.peers.is_empty() {
            let effective = self.effective_version().ok_or_else(|| {
                ProtocolCompatibilityError::UnsupportedVersionRange {
                    node_id: String::from("<cluster>"),
                    min_version: target_floor,
                    max_version: target_floor,
                    cluster_floor: self.floor_version,
                    reason: String::from("no mutually compatible effective version among peers"),
                }
            })?;
            if target_floor > effective {
                return Err(ProtocolCompatibilityError::UnsupportedVersionRange {
                    node_id: String::from("<cluster>"),
                    min_version: target_floor,
                    max_version: target_floor,
                    cluster_floor: self.floor_version,
                    reason: format!(
                        "cannot ratchet floor to {target_floor} while effective cluster version \
                         is {effective}"
                    ),
                });
            }
        }
        self.floor_version = target_floor;
        Ok(self.floor_version)
    }

    /// Ratchets the persisted floor upward to match the currently negotiated effective version.
    pub fn ratchet_floor_to_effective(
        &mut self,
    ) -> Result<ClusterProtocolVersion, ProtocolCompatibilityError> {
        if self.peers.is_empty() {
            return Err(ProtocolCompatibilityError::NoAdmittedPeers);
        }
        let effective = self.effective_version().ok_or_else(|| {
            ProtocolCompatibilityError::UnsupportedVersionRange {
                node_id: String::from("<cluster>"),
                min_version: self.floor_version,
                max_version: self.floor_version,
                cluster_floor: self.floor_version,
                reason: String::from("no mutually compatible effective version among peers"),
            }
        })?;
        self.ratchet_floor(effective)
    }

    /// Inserts or refreshes a peer's protocol advertisement after validating compatibility with
    /// both the ratcheted cluster floor and all other admitted peers.
    pub fn upsert_peer(
        &mut self,
        adv: NodeProtocolAdvertisement,
    ) -> Result<(), ProtocolCompatibilityError> {
        self.validate_peer_advertisement(&adv)?;
        self.peers.insert(adv.node_id.clone(), adv);
        Ok(())
    }

    /// Removes a peer from the protocol negotiation set.
    pub fn remove_peer(&mut self, node_id: &str) -> Option<NodeProtocolAdvertisement> {
        self.peers.remove(node_id)
    }

    /// Negotiated effective protocol version across all admitted peers:
    /// `min(p.max_version for p in peers)`, returning `None` if no peers are admitted, if peer
    /// `[min_version, max_version]` intervals have no common intersection, or if the intersection
    /// falls below `floor_version`.
    pub fn effective_version(&self) -> Option<ClusterProtocolVersion> {
        let (highest_min, lowest_max, _) = self.version_bounds()?;
        if highest_min <= lowest_max && lowest_max >= self.floor_version {
            Some(lowest_max)
        } else {
            None
        }
    }

    /// Active capability set: intersection of all admitted peers' advertised capabilities
    /// (excluding `Unknown`), restricted to capabilities whose `min_protocol_version()` is at or
    /// below the negotiated `effective_version()`.
    pub fn active_capabilities(&self) -> BTreeSet<ClusterCapability> {
        let Some(effective) = self.effective_version() else {
            return BTreeSet::new();
        };
        let mut iter = self.peers.values();
        let Some(first) = iter.next() else {
            return BTreeSet::new();
        };
        let mut active: BTreeSet<ClusterCapability> = first
            .capabilities
            .iter()
            .copied()
            .filter(|cap| cap.is_known() && cap.min_protocol_version() <= effective)
            .collect();
        for peer in iter {
            active.retain(|cap| peer.capabilities.contains(cap));
        }
        active
    }

    /// Validates the rolling-upgrade skew window (for `N-1` rolling upgrades, pass `max_skew = 1`):
    /// - `max(p.max_version) - min(p.max_version) <= max_skew`
    /// - `max(p.min_version) <= effective_version`
    /// - `effective_version >= floor_version`
    pub fn validate_rolling_upgrade_window(
        &self,
        max_skew: u32,
    ) -> Result<ClusterProtocolVersion, ProtocolCompatibilityError> {
        let Some((highest_min, lowest_max, highest_max)) = self.version_bounds() else {
            return Err(ProtocolCompatibilityError::NoAdmittedPeers);
        };
        if highest_max.0.saturating_sub(lowest_max.0) > max_skew {
            return Err(ProtocolCompatibilityError::VersionSkewExceedsWindow {
                min_max_version: lowest_max,
                max_max_version: highest_max,
                max_skew,
            });
        }
        if highest_min > lowest_max || lowest_max < self.floor_version {
            return Err(ProtocolCompatibilityError::UnsupportedVersionRange {
                node_id: String::from("<cluster>"),
                min_version: highest_min,
                max_version: lowest_max,
                cluster_floor: self.floor_version,
                reason: String::from(
                    "peer protocol ranges have no valid version at or above cluster floor",
                ),
            });
        }
        Ok(lowest_max)
    }

    /// Enforces that `cap` is currently active across the entire cluster.
    pub fn require_capability(
        &self,
        cap: ClusterCapability,
    ) -> Result<(), ProtocolCompatibilityError> {
        if self.peers.is_empty() {
            return Err(ProtocolCompatibilityError::NoAdmittedPeers);
        }
        if cap.is_known() && self.active_capabilities().contains(&cap) {
            return Ok(());
        }
        Err(ProtocolCompatibilityError::CapabilityNotActive {
            capability: cap,
            required_version: cap.min_protocol_version(),
            effective_version: self.effective_version(),
        })
    }

    /// Builds a structured summary of current protocol negotiation state.
    pub fn summary(&self) -> ProtocolClusterSummary {
        let bounds = self.version_bounds();
        ProtocolClusterSummary {
            effective_version: self.effective_version(),
            floor_version: self.floor_version,
            peer_count: self.peers.len(),
            min_peer_max_version: bounds.map(|(_, lowest_max, _)| lowest_max),
            max_peer_max_version: bounds.map(|(_, _, highest_max)| highest_max),
            rolling_upgrade_n_minus_1_ok: self.validate_rolling_upgrade_window(1).is_ok(),
            active_capabilities: self.active_capabilities(),
            peers: self.peers.values().cloned().collect(),
        }
    }

    /// Renders `summary()` as a JSON value suitable for admin/diagnostics endpoints.
    pub fn summary_json(&self) -> serde_json::Value {
        serde_json::to_value(self.summary())
            .expect("invariant: ProtocolClusterSummary serialization is infallible")
    }

    fn version_bounds(
        &self,
    ) -> Option<(
        ClusterProtocolVersion,
        ClusterProtocolVersion,
        ClusterProtocolVersion,
    )> {
        let mut iter = self.peers.values();
        let first = iter.next()?;
        let mut highest_min = first.min_version;
        let mut lowest_max = first.max_version;
        let mut highest_max = first.max_version;
        for peer in iter {
            highest_min = highest_min.max(peer.min_version);
            lowest_max = lowest_max.min(peer.max_version);
            highest_max = highest_max.max(peer.max_version);
        }
        Some((highest_min, lowest_max, highest_max))
    }

    fn validate_peer_advertisement(
        &self,
        adv: &NodeProtocolAdvertisement,
    ) -> Result<(), ProtocolCompatibilityError> {
        if adv.node_id.trim().is_empty() {
            return Err(ProtocolCompatibilityError::UnsupportedVersionRange {
                node_id: adv.node_id.clone(),
                min_version: adv.min_version,
                max_version: adv.max_version,
                cluster_floor: self.floor_version,
                reason: String::from("node_id must not be empty"),
            });
        }
        if adv.min_version < MIN_SUPPORTED_CLUSTER_PROTOCOL_VERSION
            || adv.min_version > adv.max_version
        {
            return Err(ProtocolCompatibilityError::UnsupportedVersionRange {
                node_id: adv.node_id.clone(),
                min_version: adv.min_version,
                max_version: adv.max_version,
                cluster_floor: self.floor_version,
                reason: String::from("min_version must be >= v1 and <= max_version"),
            });
        }
        if adv.max_version < self.floor_version {
            return Err(ProtocolCompatibilityError::UnsupportedVersionRange {
                node_id: adv.node_id.clone(),
                min_version: adv.min_version,
                max_version: adv.max_version,
                cluster_floor: self.floor_version,
                reason: format!(
                    "peer max_version {} is below ratcheted cluster floor {}",
                    adv.max_version, self.floor_version
                ),
            });
        }
        let mut highest_min = adv.min_version;
        let mut lowest_max = adv.max_version;
        for (existing_id, peer) in &self.peers {
            if existing_id == &adv.node_id {
                continue;
            }
            highest_min = highest_min.max(peer.min_version);
            lowest_max = lowest_max.min(peer.max_version);
        }
        if highest_min > lowest_max {
            return Err(ProtocolCompatibilityError::UnsupportedVersionRange {
                node_id: adv.node_id.clone(),
                min_version: adv.min_version,
                max_version: adv.max_version,
                cluster_floor: self.floor_version,
                reason: format!(
                    "no overlapping protocol version with admitted peers (required >= \
                     {highest_min}, upper bound {lowest_max})"
                ),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer_adv(
        node_id: &str,
        min_v: ClusterProtocolVersion,
        max_v: ClusterProtocolVersion,
    ) -> NodeProtocolAdvertisement {
        NodeProtocolAdvertisement::for_version_range(
            node_id,
            min_v,
            max_v,
            format!("1.65.{}-test", max_v.as_u32()),
            1_700_000_000_000,
        )
    }

    #[test]
    fn homogeneous_v4_cluster_activates_all_capabilities() {
        let mut state = ClusterProtocolState::new();
        for node in ["node-a", "node-b", "node-c"] {
            state
                .upsert_peer(NodeProtocolAdvertisement::for_current_binary(
                    node,
                    "1.65.0",
                    1_700_000_000_000,
                ))
                .expect("v4 peer should be admitted");
        }
        assert_eq!(
            state.effective_version(),
            Some(V4_MULTI_RAFT_CHANGEFEED_MERGE)
        );
        assert_eq!(
            state.validate_rolling_upgrade_window(1),
            Ok(V4_MULTI_RAFT_CHANGEFEED_MERGE)
        );
        let active = state.active_capabilities();
        assert_eq!(active.len(), ALL_KNOWN_CAPABILITIES.len());
        for &cap in ALL_KNOWN_CAPABILITIES {
            assert!(
                state.require_capability(cap).is_ok(),
                "expected {cap} to be active"
            );
        }
        let json = state.summary_json();
        assert_eq!(json["effective_version"], serde_json::json!(4));
        assert_eq!(json["floor_version"], serde_json::json!(1));
        assert_eq!(json["peer_count"], serde_json::json!(3));
        assert_eq!(
            json["rolling_upgrade_n_minus_1_ok"],
            serde_json::json!(true)
        );
    }

    #[test]
    fn mixed_v3_and_v4_rolling_upgrade_gates_v4_capabilities_until_complete() {
        let mut state = ClusterProtocolState::new();
        state
            .upsert_peer(peer_adv(
                "node-a",
                V1_BASELINE,
                V4_MULTI_RAFT_CHANGEFEED_MERGE,
            ))
            .expect("node-a admitted");
        state
            .upsert_peer(peer_adv(
                "node-b",
                V1_BASELINE,
                V3_FOLLOWER_READS_AND_DIST_SQL,
            ))
            .expect("node-b admitted");
        state
            .upsert_peer(peer_adv(
                "node-c",
                V1_BASELINE,
                V4_MULTI_RAFT_CHANGEFEED_MERGE,
            ))
            .expect("node-c admitted");

        assert_eq!(
            state.effective_version(),
            Some(V3_FOLLOWER_READS_AND_DIST_SQL)
        );
        assert_eq!(
            state.validate_rolling_upgrade_window(1),
            Ok(V3_FOLLOWER_READS_AND_DIST_SQL)
        );

        // V2 and V3 capabilities remain active during v3 -> v4 rolling upgrade.
        assert!(state
            .require_capability(ClusterCapability::DistributedTxn2Pc)
            .is_ok());
        assert!(state
            .require_capability(ClusterCapability::FollowerReadsHlc)
            .is_ok());
        assert!(state
            .require_capability(ClusterCapability::OnlineSchemaChangeF1)
            .is_ok());

        // V4-only capabilities must stay gated off until node-b finishes upgrading.
        for v4_cap in [
            ClusterCapability::MultiWayJoin,
            ClusterCapability::RangeMerge,
            ClusterCapability::ClusterChangefeed,
            ClusterCapability::MultiRaftDataPlane,
        ] {
            let err = state
                .require_capability(v4_cap)
                .expect_err("v4 capability must be gated in v3+v4 mixed cluster");
            assert_eq!(
                err,
                ProtocolCompatibilityError::CapabilityNotActive {
                    capability: v4_cap,
                    required_version: V4_MULTI_RAFT_CHANGEFEED_MERGE,
                    effective_version: Some(V3_FOLLOWER_READS_AND_DIST_SQL),
                }
            );
        }

        // Complete rolling upgrade on node-b -> effective advances to v4 and unlocks v4 caps.
        state
            .upsert_peer(peer_adv(
                "node-b",
                V1_BASELINE,
                V4_MULTI_RAFT_CHANGEFEED_MERGE,
            ))
            .expect("node-b upgrade admitted");
        assert_eq!(
            state.effective_version(),
            Some(V4_MULTI_RAFT_CHANGEFEED_MERGE)
        );
        assert!(state
            .require_capability(ClusterCapability::RangeMerge)
            .is_ok());
        assert!(state
            .require_capability(ClusterCapability::MultiRaftDataPlane)
            .is_ok());
    }

    #[test]
    fn skew_violation_v2_plus_v4_rejected_for_n_minus_1_window() {
        let mut state = ClusterProtocolState::new();
        state
            .upsert_peer(peer_adv("node-old", V1_BASELINE, V2_DIST_TXN_AND_TOPOLOGY))
            .expect("v2 node admitted");
        state
            .upsert_peer(peer_adv(
                "node-new",
                V1_BASELINE,
                V4_MULTI_RAFT_CHANGEFEED_MERGE,
            ))
            .expect("v4 node admitted with overlapping [v1, v2]");

        assert_eq!(state.effective_version(), Some(V2_DIST_TXN_AND_TOPOLOGY));
        assert_eq!(
            state.validate_rolling_upgrade_window(1),
            Err(ProtocolCompatibilityError::VersionSkewExceedsWindow {
                min_max_version: V2_DIST_TXN_AND_TOPOLOGY,
                max_max_version: V4_MULTI_RAFT_CHANGEFEED_MERGE,
                max_skew: 1,
            })
        );
        assert_eq!(
            state.validate_rolling_upgrade_window(2),
            Ok(V2_DIST_TXN_AND_TOPOLOGY)
        );
        assert!(!state.summary().rolling_upgrade_n_minus_1_ok);
    }

    #[test]
    fn unknown_future_capability_deserializes_forward_compatibly_and_is_excluded() {
        let raw = serde_json::json!({
            "node_id": "node-future",
            "min_version": 3,
            "max_version": 4,
            "capabilities": [
                "distributed_txn2_pc",
                "range_merge",
                "future_quantum_consensus_v9"
            ],
            "binary_version": "2.0.0",
            "advertised_at_ms": 1_700_000_000_123_u64
        });
        let adv: NodeProtocolAdvertisement =
            serde_json::from_value(raw).expect("forward-compat deserialization must succeed");
        assert!(adv.capabilities.contains(&ClusterCapability::Unknown));
        assert!(adv.capabilities.contains(&ClusterCapability::RangeMerge));
        assert!(adv
            .capabilities
            .contains(&ClusterCapability::DistributedTxn2Pc));

        let mut state = ClusterProtocolState::new();
        state.upsert_peer(adv).expect("future peer admitted");
        let active = state.active_capabilities();
        assert!(!active.contains(&ClusterCapability::Unknown));
        assert!(active.contains(&ClusterCapability::RangeMerge));
        assert!(matches!(
            state.require_capability(ClusterCapability::Unknown),
            Err(ProtocolCompatibilityError::CapabilityNotActive {
                capability: ClusterCapability::Unknown,
                ..
            })
        ));
    }

    #[test]
    fn capability_as_str_matches_serde_snake_case() {
        for &cap in ALL_KNOWN_CAPABILITIES {
            let serialized =
                serde_json::to_string(&cap).expect("capability serialization must succeed");
            assert_eq!(serialized, format!("\"{}\"", cap.as_str()));
            let roundtrip: ClusterCapability =
                serde_json::from_str(&serialized).expect("capability roundtrip must succeed");
            assert_eq!(roundtrip, cap);
        }
    }

    #[test]
    fn ratchet_floor_protects_against_downgrade_and_stale_peers() {
        let mut state = ClusterProtocolState::new();
        state
            .upsert_peer(peer_adv(
                "node-a",
                V1_BASELINE,
                V3_FOLLOWER_READS_AND_DIST_SQL,
            ))
            .expect("node-a admitted");
        state
            .upsert_peer(peer_adv(
                "node-b",
                V1_BASELINE,
                V4_MULTI_RAFT_CHANGEFEED_MERGE,
            ))
            .expect("node-b admitted");

        // Cannot ratchet floor to v4 while node-a is still at v3.
        assert!(matches!(
            state.ratchet_floor(V4_MULTI_RAFT_CHANGEFEED_MERGE),
            Err(ProtocolCompatibilityError::UnsupportedVersionRange { .. })
        ));
        assert_eq!(
            state.ratchet_floor_to_effective(),
            Ok(V3_FOLLOWER_READS_AND_DIST_SQL)
        );
        assert_eq!(state.floor_version(), V3_FOLLOWER_READS_AND_DIST_SQL);

        // Downgrading floor below v3 is rejected.
        assert!(matches!(
            state.ratchet_floor(V2_DIST_TXN_AND_TOPOLOGY),
            Err(ProtocolCompatibilityError::UnsupportedVersionRange { .. })
        ));

        // Admitting a v2 peer below ratcheted v3 floor is rejected.
        assert!(matches!(
            state.upsert_peer(peer_adv(
                "node-stale",
                V1_BASELINE,
                V2_DIST_TXN_AND_TOPOLOGY
            )),
            Err(ProtocolCompatibilityError::UnsupportedVersionRange { .. })
        ));

        // Upgrade node-a to v4, ratchet floor to v4, and verify a v3 peer can no longer join.
        state
            .upsert_peer(peer_adv(
                "node-a",
                V1_BASELINE,
                V4_MULTI_RAFT_CHANGEFEED_MERGE,
            ))
            .expect("node-a upgraded");
        assert_eq!(
            state.ratchet_floor(V4_MULTI_RAFT_CHANGEFEED_MERGE),
            Ok(V4_MULTI_RAFT_CHANGEFEED_MERGE)
        );
        assert!(matches!(
            state.upsert_peer(peer_adv(
                "node-v3",
                V1_BASELINE,
                V3_FOLLOWER_READS_AND_DIST_SQL
            )),
            Err(ProtocolCompatibilityError::UnsupportedVersionRange { .. })
        ));
    }

    #[test]
    fn empty_state_disjoint_ranges_and_partial_capability_intersection() {
        let mut state = ClusterProtocolState::new();
        assert_eq!(state.effective_version(), None);
        assert!(state.active_capabilities().is_empty());
        assert_eq!(
            state.validate_rolling_upgrade_window(1),
            Err(ProtocolCompatibilityError::NoAdmittedPeers)
        );
        assert_eq!(
            state.require_capability(ClusterCapability::WatchTopology),
            Err(ProtocolCompatibilityError::NoAdmittedPeers)
        );

        // Disjoint version intervals are rejected on upsert.
        state
            .upsert_peer(peer_adv("node-a", V1_BASELINE, V2_DIST_TXN_AND_TOPOLOGY))
            .expect("node-a admitted");
        assert!(matches!(
            state.upsert_peer(peer_adv(
                "node-b",
                V3_FOLLOWER_READS_AND_DIST_SQL,
                V4_MULTI_RAFT_CHANGEFEED_MERGE
            )),
            Err(ProtocolCompatibilityError::UnsupportedVersionRange { .. })
        ));
        state.remove_peer("node-a");

        // Capability intersection excludes a capability missing from any admitted peer.
        let full = peer_adv("node-1", V1_BASELINE, V4_MULTI_RAFT_CHANGEFEED_MERGE);
        let mut without_multi_raft =
            peer_adv("node-2", V1_BASELINE, V4_MULTI_RAFT_CHANGEFEED_MERGE);
        without_multi_raft
            .capabilities
            .remove(&ClusterCapability::MultiRaftDataPlane);
        state.upsert_peer(full).expect("node-1 admitted");
        state
            .upsert_peer(without_multi_raft)
            .expect("node-2 admitted");
        assert!(state
            .require_capability(ClusterCapability::RangeMerge)
            .is_ok());
        assert!(matches!(
            state.require_capability(ClusterCapability::MultiRaftDataPlane),
            Err(ProtocolCompatibilityError::CapabilityNotActive {
                capability: ClusterCapability::MultiRaftDataPlane,
                ..
            })
        ));
    }
}
