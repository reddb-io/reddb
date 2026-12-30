//! Live Raft-equivalent Supervisor engine for automatic failover, lease
//! self-fencing, Witness voting, SignalPlane transport, and control-plane log
//! replication (ADR 0030 / ADR 0052 / ADR 0058 / ADR 0073).
//!
//! Every data-bearing node runs [`SupervisorNode`] alongside [`RedDBRuntime`]
//! and exposes [`reddb_grpc_proto::supervisor::red_db_supervisor_server::RedDbSupervisorServer`]
//! on the same gRPC listener as `RedDbServer`.
//!
//! Witness nodes (`--role witness`) construct [`SupervisorNode::new_witness`]
//! with [`RuntimeProfile::Witness`] and mount ONLY `RedDbSupervisorServer` —
//! never booting [`RedDBRuntime`], a pager, or a `.rdb` database file.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use reddb_file::control_store::DurableControlPlaneLogState;
use reddb_file::{
    DurableControlPlaneEntry, DurableControlPlaneKind, FileControlPlaneLog, FileTermStore,
    FileWatermarkStore,
};
use reddb_grpc_proto::supervisor::red_db_supervisor_client::RedDbSupervisorClient;
use reddb_grpc_proto::supervisor::{
    ClusterArchiveShardDeleteReply, ClusterArchiveShardDeleteRequest,
    ClusterArchiveShardFetchReply, ClusterArchiveShardFetchRequest, ClusterArchiveShardStoreReply,
    ClusterArchiveShardStoreRequest, ClusterBackfillRangeReply, ClusterBackfillRangeRequest,
    ClusterBulkForwardReply, ClusterBulkForwardRequest, ClusterDdlSyncReply, ClusterDdlSyncRequest,
    ClusterExportRangeArchiveReply, ClusterExportRangeArchiveRequest, ClusterForwardReply,
    ClusterForwardRequest, ClusterRangeBatchReply, ClusterRangeBatchRequest, ClusterRangeWalReply,
    ClusterRangeWalRequest, ClusterTopologyReply, ClusterTopologyRequest,
    SupervisorControlPlaneEntry, SupervisorControlPlaneProposal, SupervisorControlPlaneReply,
    SupervisorHeartbeatReply, SupervisorHeartbeatRequest, SupervisorSignalFrame,
    SupervisorSignalMessage, SupervisorSignalReply, SupervisorStatusReply,
    SupervisorSwitchoverReply, SupervisorSwitchoverRequest, SupervisorVoteReply,
    SupervisorVoteRequest,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};
use tonic::transport::Endpoint;
use tonic::Request;

use crate::cluster::voter_reconfig::{
    VoterConfig, VoterMember, VoterReconfigError, VoterReconfigMachine, VoterReconfigPhase,
    VoterReconfigPolicy, VoterReconfigTransition,
};
use crate::cluster::{ClusterVoterIdentity, NodeIdentity, SystemRangeOwnerProof};
use crate::replication::election::{
    quorum_threshold, randomized_election_timeout, ElectionCoordinator, ElectionOutcome,
    ElectionRequest, ElectionTransport, FileLastVoteStore, LastVote, LastVoteStore, Member,
    MemberKind, RefusalReason, VoteDecision, VoteRequest, Voter,
};
use crate::replication::request_auth::ReplicaRequestAuth;
use crate::replication::signal_plane::{
    CatalogVersionHint, LivenessObservation, LivenessStatus, LoadBucket, LoadMetricSample,
    MemberHealthInput, ReceivedSignal, SignalPlaneMessage, TopologyHint,
};
use crate::replication::witness::{RuntimeProfile, WitnessSupervisor};
use crate::replication::{FailoverProfile, ReplicationRole};
use crate::runtime::RedDBRuntime;

const MAX_RECEIVED_SIGNALS: usize = 512;
const DEFAULT_RPC_TIMEOUT_MS: u64 = 1_000;

/// Durable control-plane payload serialized into
/// [`DurableControlPlaneKind::MembershipChange`] entries in
/// [`FileControlPlaneLog`] (ADR 0052 / ADR 0089 Step 5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoterReconfigLogEntry {
    pub config: VoterConfig,
    pub phase: VoterReconfigPhase,
    pub policy: VoterReconfigPolicy,
    pub peer_addrs: BTreeMap<String, String>,
}

/// Point-in-time snapshot of a supervisor's live voter reconfiguration state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoterReconfigSnapshot {
    pub active_config: VoterConfig,
    pub phase: VoterReconfigPhase,
    pub config_index: u64,
    pub committed_index: u64,
    pub policy: VoterReconfigPolicy,
    pub pending_learners: BTreeMap<String, VoterMember>,
    pub peer_addrs: BTreeMap<String, String>,
}

/// Format a [`VoterReconfigError`] prefixed with its exact variant name so
/// control-plane RPC replies and HTTP error mappers preserve structured
/// rejection reasons without proto changes.
pub fn format_voter_reconfig_error(err: &VoterReconfigError) -> String {
    let tag = match err {
        VoterReconfigError::ConcurrentReconfigInFlight { .. } => "ConcurrentReconfigInFlight",
        VoterReconfigError::LearnerNotCaughtUp { .. } => "LearnerNotCaughtUp",
        VoterReconfigError::ZeroVoters => "ZeroVoters",
        VoterReconfigError::WitnessOnlyCluster => "WitnessOnlyCluster",
        VoterReconfigError::EvenVoterCount { .. } => "EvenVoterCount",
        VoterReconfigError::LeaderNotInNewConfig { .. } => "LeaderNotInNewConfig",
        VoterReconfigError::CannotSurviveSingleRegionLoss { .. } => "CannotSurviveSingleRegionLoss",
        VoterReconfigError::InvalidMember { .. } => "InvalidMember",
        VoterReconfigError::MissingRegion { .. } => "MissingRegion",
        VoterReconfigError::InsufficientQuorum => "InsufficientQuorum",
        VoterReconfigError::CandidateNotElectable { .. } => "CandidateNotElectable",
        VoterReconfigError::InvalidTransition { .. } => "InvalidTransition",
    };
    format!("{tag}: {err}")
}

/// One voting peer known to the supervisor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupervisorPeer {
    pub id: String,
    pub addr: String,
    pub kind: MemberKind,
}

impl SupervisorPeer {
    pub fn data(id: impl Into<String>, addr: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            addr: normalize_endpoint_addr(&addr.into()),
            kind: MemberKind::Data,
        }
    }

    pub fn witness(id: impl Into<String>, addr: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            addr: normalize_endpoint_addr(&addr.into()),
            kind: MemberKind::Witness,
        }
    }

    pub fn to_member(&self) -> Member {
        match self.kind {
            MemberKind::Data => Member::data_voting(&self.id),
            MemberKind::Witness => Member::witness(&self.id),
        }
    }
}

/// Operating mode of a [`SupervisorNode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SupervisorMode {
    /// Classic single-writer Primary ↔ Replica HA topology where the elected
    /// supervisor leader promotes/demotes the local `RedDBRuntime` globally.
    #[default]
    PrimaryReplica,
    /// Multi-writer sharded cluster topology where every data member writes its
    /// own hash-slot ranges concurrently while the Supervisor leader coordinates
    /// the replicated `ShardOwnershipCatalog`, leases, and per-range failover.
    ShardedCluster,
}

/// Configuration for the live [`SupervisorNode`] and background [`SupervisorLoop`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupervisorConfig {
    /// Stable node identity in the cluster membership namespace.
    pub node_id: String,
    /// Reachable gRPC URL peers and replicas use to contact this node
    /// (e.g. `http://127.0.0.1:55055`).
    pub advertise_addr: String,
    /// All known voting peers (including or excluding self; self is
    /// deduplicated automatically).
    pub peers: Vec<SupervisorPeer>,
    /// Leader heartbeat cadence in milliseconds.
    pub heartbeat_interval_ms: u64,
    /// Base election timeout before a replica triggers a pre-vote/vote round.
    pub election_timeout_base_ms: u64,
    /// Upper bound of randomized jitter added to `election_timeout_base_ms`.
    pub election_timeout_jitter_ms: u64,
    /// Leader lease window advertised in heartbeats.
    pub lease_window_ms: u64,
    /// Safety margin after which a partitioned primary self-fences writes if
    /// majority heartbeat contact is lost.
    pub lease_safety_margin_ms: u64,
    /// When `true` (default), a primary with configured peers self-fences
    /// writes via `WriteGate` if majority contact is lost beyond
    /// `lease_safety_margin_ms`.
    pub self_fence_on_quorum_loss: bool,
    /// Optional shared bearer token required on inbound/outbound supervisor
    /// RPCs. When `None`, runs without bearer enforcement (dev / `--no-auth`).
    pub shared_secret: Option<String>,
    /// Operating mode (`PrimaryReplica` vs `ShardedCluster`).
    pub mode: SupervisorMode,
    /// Optional cluster identifier persisted into durable witness identity records.
    pub cluster_id: Option<String>,
    /// Optional failure-domain labels persisted into durable witness identity records.
    pub failure_domains: BTreeMap<String, String>,
}

impl SupervisorConfig {
    /// Build a supervisor configuration deriving timing defaults from a
    /// validated [`FailoverProfile`].
    pub fn from_failover_profile(
        node_id: impl Into<String>,
        advertise_addr: impl Into<String>,
        peers: Vec<SupervisorPeer>,
        profile: FailoverProfile,
    ) -> Self {
        let lease_window_ms = profile.lease_window_ms;
        let lease_safety_margin_ms = profile.lease_safety_margin_ms();
        let election_timeout_base_ms = profile.promotion_grace_ms.max(250);
        let heartbeat_interval_ms = (lease_safety_margin_ms / 6).clamp(50, 1_000);
        let election_timeout_jitter_ms = (election_timeout_base_ms / 4).clamp(100, 1_000);
        Self {
            node_id: node_id.into(),
            advertise_addr: normalize_endpoint_addr(&advertise_addr.into()),
            peers,
            heartbeat_interval_ms,
            election_timeout_base_ms,
            election_timeout_jitter_ms,
            lease_window_ms,
            lease_safety_margin_ms,
            self_fence_on_quorum_loss: true,
            shared_secret: None,
            mode: SupervisorMode::PrimaryReplica,
            cluster_id: None,
            failure_domains: BTreeMap::new(),
        }
    }

    /// Resolve a live [`SupervisorConfig`] from environment variables when
    /// `REDDB_SUPERVISOR_PEERS` is configured (or always for Witness nodes).
    pub fn from_env(
        default_node_id: &str,
        default_advertise_addr: &str,
        profile: FailoverProfile,
        require_for_witness: bool,
    ) -> Result<Option<Self>, String> {
        let peers_raw = std::env::var("REDDB_SUPERVISOR_PEERS")
            .ok()
            .filter(|v| !v.trim().is_empty());
        let peers = match peers_raw {
            Some(raw) => parse_supervisor_peers(&raw)?,
            None if require_for_witness => Vec::new(),
            None => return Ok(None),
        };
        let node_id = std::env::var("REDDB_NODE_ID")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| default_node_id.to_string());
        let advertise_addr = std::env::var("REDDB_GRPC_ADVERTISE_ADDR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| default_advertise_addr.to_string());

        let mut cfg = Self::from_failover_profile(node_id, advertise_addr, peers, profile);
        if let Some(v) = parse_env_u64("REDDB_SUPERVISOR_HEARTBEAT_MS")? {
            cfg.heartbeat_interval_ms = v.max(20);
        }
        if let Some(v) = parse_env_u64("REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS")? {
            cfg.election_timeout_base_ms = v.max(60);
        }
        if let Some(v) = parse_env_u64("REDDB_SUPERVISOR_ELECTION_JITTER_MS")? {
            cfg.election_timeout_jitter_ms = v;
        }
        if let Some(v) = parse_env_u64("REDDB_SUPERVISOR_LEASE_WINDOW_MS")? {
            cfg.lease_window_ms = v.max(100);
        }
        if let Some(v) = parse_env_u64("REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS")? {
            cfg.lease_safety_margin_ms = v.max(80);
        }
        if let Ok(secret) = std::env::var("REDDB_SUPERVISOR_SHARED_SECRET") {
            let trimmed = secret.trim();
            if !trimmed.is_empty() {
                cfg.shared_secret = Some(trimmed.to_string());
            }
        }
        if let Ok(cluster_id) = std::env::var("REDDB_CLUSTER_ID") {
            let trimmed = cluster_id.trim();
            if !trimmed.is_empty() {
                cfg.cluster_id = Some(trimmed.to_string());
            }
        }
        Ok(Some(cfg))
    }

    pub fn with_shared_secret(mut self, secret: impl Into<String>) -> Self {
        self.shared_secret = Some(secret.into());
        self
    }

    pub fn with_cluster_id(mut self, cluster_id: impl Into<String>) -> Self {
        self.cluster_id = Some(cluster_id.into());
        self
    }

    pub fn with_mode(mut self, mode: SupervisorMode) -> Self {
        self.mode = mode;
        self
    }

    pub fn with_timings(
        mut self,
        heartbeat_interval_ms: u64,
        election_timeout_base_ms: u64,
        election_timeout_jitter_ms: u64,
        lease_window_ms: u64,
        lease_safety_margin_ms: u64,
    ) -> Self {
        self.heartbeat_interval_ms = heartbeat_interval_ms.max(10);
        self.election_timeout_base_ms = election_timeout_base_ms.max(40);
        self.election_timeout_jitter_ms = election_timeout_jitter_ms;
        self.lease_window_ms = lease_window_ms.max(80);
        self.lease_safety_margin_ms = lease_safety_margin_ms.max(40);
        self
    }

    /// Return remote peers (excluding self by `node_id`).
    pub fn remote_peers(&self) -> Vec<SupervisorPeer> {
        self.peers
            .iter()
            .filter(|peer| peer.id != self.node_id)
            .cloned()
            .collect()
    }
}

/// Parse a comma-separated peer specification string:
/// `node-1=http://127.0.0.1:5001,node-2=http://127.0.0.1:5002,witness-1=http://127.0.0.1:5003|witness`
/// (also supports `witness:witness-1=http://127.0.0.1:5003`).
pub fn parse_supervisor_peers(raw: &str) -> Result<Vec<SupervisorPeer>, String> {
    let mut peers = Vec::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let (kind_prefix, rest) = if let Some(stripped) = entry.strip_prefix("witness:") {
            (Some(MemberKind::Witness), stripped)
        } else if let Some(stripped) = entry.strip_prefix("data:") {
            (Some(MemberKind::Data), stripped)
        } else {
            (None, entry)
        };
        let (id_raw, addr_and_kind) = rest.split_once('=').ok_or_else(|| {
            format!("invalid supervisor peer `{entry}` (expected `id=http://host:port[|witness]`)")
        })?;
        let id = id_raw.trim();
        if id.is_empty() {
            return Err(format!("supervisor peer `{entry}` has an empty node id"));
        }
        let (addr_raw, kind_suffix) = match addr_and_kind.rsplit_once('|') {
            Some((addr_part, kind_part)) => match kind_part.trim().to_ascii_lowercase().as_str() {
                "witness" => (addr_part, Some(MemberKind::Witness)),
                "data" => (addr_part, Some(MemberKind::Data)),
                other => {
                    return Err(format!(
                        "invalid supervisor peer kind `{other}` in `{entry}` (expected `data` or `witness`)"
                    ));
                }
            },
            None => (addr_and_kind, None),
        };
        if addr_raw.trim().is_empty() {
            return Err(format!("supervisor peer `{entry}` has an empty address"));
        }
        // The peer stays a member, so that the number of votes doesn't change.
        let addr = reddb_wire::grpc_endpoint(addr_raw).unwrap_or_else(|message| {
            tracing::error!("supervisor peer `{id}`: {message}; nothing connects to it");
            String::new()
        });
        let kind = kind_suffix.or(kind_prefix).unwrap_or(MemberKind::Data);
        if !peers
            .iter()
            .any(|existing: &SupervisorPeer| existing.id == id)
        {
            peers.push(SupervisorPeer {
                id: id.to_string(),
                addr,
                kind,
            });
        }
    }
    Ok(peers)
}

/// Empty for an address that can't be used, so that nothing connects to it.
fn normalize_endpoint_addr(raw: &str) -> String {
    reddb_wire::grpc_endpoint(raw).unwrap_or_default()
}

fn parse_env_u64(name: &str) -> Result<Option<u64>, String> {
    let Some(raw) = std::env::var(name).ok().filter(|v| !v.trim().is_empty()) else {
        return Ok(None);
    };
    raw.trim()
        .parse::<u64>()
        .map(Some)
        .map_err(|_| format!("{name} must be an unsigned integer, got `{raw}`"))
}

enum SupervisorProfileInner {
    Data {
        runtime: RedDBRuntime,
        standalone_heartbeat_lsn: Option<u64>,
        voter: Voter<FileLastVoteStore>,
        last_vote_store: FileLastVoteStore,
        watermark_store: FileWatermarkStore,
        control_log: FileControlPlaneLog,
    },
    Witness {
        witness: WitnessSupervisor<FileLastVoteStore>,
        term_store: FileTermStore,
        watermark_store: FileWatermarkStore,
        control_log: FileControlPlaneLog,
    },
}

/// A clock that only this process reads. It begins at the time of day, so that
/// an answer from before a restart never looks like a new one.
static LEASE_CLOCK: LazyLock<(Instant, u64)> = LazyLock::new(|| {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    (
        Instant::now(),
        now.map_or(0, |time| time.as_millis() as u64),
    )
});

fn lease_clock_ms() -> u64 {
    let (start, start_ms) = *LEASE_CLOCK;
    start_ms + start.elapsed().as_millis() as u64
}

/// When this node sent the answer with `clock_ms`. `None` if it sent none.
fn lease_clock_instant(clock_ms: u64) -> Option<Instant> {
    let (start, start_ms) = *LEASE_CLOCK;
    if clock_ms > lease_clock_ms() {
        return None;
    }
    Some(start + Duration::from_millis(clock_ms.checked_sub(start_ms)?))
}

struct SupervisorTracker {
    leader_id: Option<String>,
    leader_addr: Option<String>,
    is_control_leader: bool,
    last_leader_contact: Instant,
    lease_deadline: Option<Instant>,
    cluster_lease_deadline: Option<Instant>,
    peers_reachable: u32,
    peer_last_seen: HashMap<String, Instant>,
    /// The newest `lease_clock_ms` in a peer's answers.
    peer_lease_clock: HashMap<String, u64>,
    heartbeat_seq: u64,
    peer_heartbeat_seq: HashMap<String, u64>,
    peer_range_watermarks: HashMap<(String, String, u64), (u64, u64, u64, bool)>,
    peer_watermark_requested_at: HashMap<String, Instant>,
    /// Monotonic dispatch timestamp of the newest heartbeat outcome applied
    /// for each peer so late timeouts from pre-restart heartbeats cannot wipe
    /// fresher `peer_control_match_index` state.
    peer_control_outcome_requested_at: HashMap<String, Instant>,
    /// Per-peer acknowledged control-plane log progress on the leader:
    /// `peer_id -> (term, matched_last_index)`. Cleared on term/leadership
    /// transitions so every term begins with a full-prefix sync before
    /// switching to O(1) delta/empty heartbeats.
    peer_control_match_index: HashMap<String, (u64, u64)>,
    /// Tracks consecutive same-term rejections of delta/empty heartbeats from
    /// an already-synced peer (`peer_id -> (term, reject_count)`) so we
    /// distinguish a one-time peer restart from an older managed follower.
    peer_delta_rejects: HashMap<String, (u64, u8)>,
    /// Peers pinned to full-log heartbeats for `term` for wire compatibility
    /// with older managed followers that reject delta/empty heartbeats.
    peer_requires_full_control_log: HashMap<String, u64>,
    /// Follower-side record of `(leader_id, term)` whose full control-plane
    /// prefix has already been validated and accepted during this process
    /// lifetime.
    synced_control_leader: Option<(String, u64)>,
    election_round: u64,
    commit_watermark_cache: u64,
    ownership_epoch: u64,
    received_signals: VecDeque<ReceivedSignal>,
}

struct PeerHeartbeatPlan {
    request: SupervisorHeartbeatRequest,
    sent_is_delta: bool,
    sent_matched_base: u64,
    sent_last_index: u64,
}

impl SupervisorTracker {
    fn clear_leader_control_sync(&mut self) {
        self.peer_control_match_index.clear();
        self.peer_control_outcome_requested_at.clear();
        self.peer_delta_rejects.clear();
        self.peer_requires_full_control_log.clear();
    }

    fn reset_control_sync_for_term(&mut self, new_term: u64) {
        self.clear_leader_control_sync();
        if self
            .synced_control_leader
            .as_ref()
            .is_some_and(|(_, t)| *t < new_term)
        {
            self.synced_control_leader = None;
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record_peer_control_outcome_at(
        &mut self,
        peer_id: &str,
        requested_at: Instant,
        term: u64,
        sent_is_delta: bool,
        sent_matched_base: u64,
        sent_last_index: u64,
        reply: Option<&SupervisorHeartbeatReply>,
        enforce_peer_id: bool,
    ) {
        if self
            .peer_control_outcome_requested_at
            .get(peer_id)
            .is_some_and(|t| *t > requested_at)
        {
            return;
        }
        self.peer_control_outcome_requested_at
            .insert(peer_id.to_owned(), requested_at);
        self.record_peer_control_outcome(
            peer_id,
            term,
            sent_is_delta,
            sent_matched_base,
            sent_last_index,
            reply,
            enforce_peer_id,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn record_peer_control_outcome(
        &mut self,
        peer_id: &str,
        term: u64,
        sent_is_delta: bool,
        sent_matched_base: u64,
        sent_last_index: u64,
        reply: Option<&SupervisorHeartbeatReply>,
        enforce_peer_id: bool,
    ) {
        let Some(reply) = reply else {
            // Transport failure / timeout: force a full-prefix resync when the
            // peer reconnects so a restarted/wiped node converges in 1 RTT.
            self.peer_control_match_index.remove(peer_id);
            return;
        };
        if enforce_peer_id && reply.peer_id != peer_id {
            return;
        }
        if reply.peer_term != term {
            self.peer_control_match_index.remove(peer_id);
            return;
        }
        if reply.accepted {
            if reply.peer_control_plane_last_index >= sent_last_index {
                if sent_is_delta {
                    self.peer_delta_rejects.remove(peer_id);
                }
                let should_advance = match self.peer_control_match_index.get(peer_id).copied() {
                    Some((t, prev)) if t == term => sent_last_index > prev,
                    _ => true,
                };
                if should_advance {
                    self.peer_control_match_index
                        .insert(peer_id.to_owned(), (term, sent_last_index));
                }
            } else {
                // Peer accepted liveness but did not persist up to
                // `sent_last_index` (e.g. disk error or gap): force full resync.
                self.peer_control_match_index.remove(peer_id);
            }
        } else {
            self.peer_control_match_index.remove(peer_id);
            if sent_is_delta
                && sent_matched_base > 0
                && reply.peer_control_plane_last_index >= sent_matched_base
            {
                let next_count = match self.peer_delta_rejects.get(peer_id).copied() {
                    Some((t, c)) if t == term => c.saturating_add(1),
                    _ => 1,
                };
                self.peer_delta_rejects
                    .insert(peer_id.to_owned(), (term, next_count));
                if next_count >= 2 {
                    self.peer_requires_full_control_log
                        .insert(peer_id.to_owned(), term);
                }
            }
        }
    }

    fn record_peer_watermarks(
        &mut self,
        peer: &str,
        requested_at: Instant,
        term: u64,
        reply: &SupervisorHeartbeatReply,
    ) {
        // Heartbeats can finish out of order. A late pre-reset reply must not
        // restore promotion evidence withdrawn by a newer heartbeat.
        if self
            .peer_watermark_requested_at
            .get(peer)
            .is_some_and(|t| *t > requested_at)
        {
            return;
        }
        self.peer_watermark_requested_at
            .insert(peer.to_owned(), requested_at);
        self.peer_range_watermarks
            .retain(|(id, _, _), _| id != peer);
        if reply.accepted && reply.peer_id == peer && reply.peer_term == term {
            for wm in &reply.peer_range_watermarks {
                self.peer_range_watermarks.insert(
                    (peer.to_owned(), wm.collection.clone(), wm.range_id),
                    (
                        wm.applied_term,
                        wm.applied_lsn,
                        wm.applied_epoch,
                        wm.pending_write,
                    ),
                );
            }
        }
    }
}

/// Thread-safe live supervisor backing both the `RedDbSupervisor` gRPC server
/// and the background election/heartbeat/lease loop.
pub struct SupervisorNode {
    config: SupervisorConfig,
    // Managed clusters use only the fixed bootstrap set for elections and
    // quorum. Additional data peers still receive the complete control log.
    inventory_id: Option<String>,
    // Serialize managed self-votes and remote ballots. A freshly granted
    // vote needs time to produce its first heartbeat, even at bootstrap.
    managed_ballot: Mutex<Option<(u64, Instant)>>,
    profile: SupervisorProfileInner,
    tracker: Mutex<SupervisorTracker>,
    /// Optional weak reference to the attached live sharded cluster coordinator
    /// (weak to prevent a reference cycle since `LiveClusterCoordinator` owns
    /// `Arc<SupervisorNode>`).
    cluster_coordinator: Mutex<Option<Weak<crate::cluster::LiveClusterCoordinator>>>,
    /// Persistent multiplexed HTTP/2 client channels per peer address so
    /// heartbeats and votes avoid per-RPC TCP/HTTP2 handshake overhead.
    peer_channels: Mutex<HashMap<String, tonic::transport::Channel>>,
    /// Dynamically joined peers added online via cluster membership events
    /// (`JoinMember`) without restarting existing nodes.
    dynamic_peers: Mutex<Vec<SupervisorPeer>>,
    /// Peers removed online via `RemoveMember` / `ForceRemoveMember` so static
    /// bootstrap config entries no longer vote or receive heartbeats.
    removed_peers: Mutex<HashSet<String>>,
    /// In-memory mirror of `control_log.commit_index` so hot-path cluster
    /// queries skip disk I/O (`FileControlPlaneLog::load_state`) whenever no
    /// new control-plane entry has been committed.
    cached_cp_commit_index: AtomicU64,
    /// Active Raft §6 control-plane voter reconfiguration state machine
    /// hydrated from `DurableControlPlaneKind::MembershipChange` log entries.
    voter_machine: Mutex<Option<VoterReconfigMachine>>,
    /// Last committed [`VoterConfig`] used to authorize final commit heartbeats
    /// from a leader stepping down out of `C_new` (Raft §6).
    voter_last_committed: Mutex<Option<VoterConfig>>,
    /// Active [`VoterReconfigPolicy`] mirrored alongside `voter_machine`.
    voter_policy: Mutex<VoterReconfigPolicy>,
    /// Reachable gRPC addresses for voters tracked in `voter_machine`.
    voter_peer_addrs: Mutex<BTreeMap<String, String>>,
    /// Term of the most recent `MembershipChange` log entry.
    voter_entry_term: AtomicU64,
    /// Set on leader election or cold boot recovery when `JointCommitted`
    /// requires automatic `C_old,new -> C_new` finalization.
    auto_finalize_joint_pending: AtomicBool,
    /// Serializes concurrent control-plane voter reconfigurations on leader.
    voter_reconfig_lock: tokio::sync::Mutex<()>,
    /// Captured runtime handle from `start_background_loop` so a non-voting
    /// data node promoted to voter online dynamically starts its loop.
    runtime_handle: OnceLock<tokio::runtime::Handle>,
    /// Weak self-handle enabling `&self` log-sync paths to spawn the background
    /// supervisor loop on dynamic promotion.
    self_weak: OnceLock<Weak<Self>>,
    outbound_auth: ReplicaRequestAuth,
    shutdown: Arc<AtomicBool>,
    wake: Arc<Notify>,
    loop_handle: Mutex<Option<JoinHandle<()>>>,
}

// Connect also covers cached channels that failed before emitting a request frame.
pub(crate) enum ForwardQueryError {
    Connect(String),
    Dispatched(String),
    /// The request or its answer is larger than one message may be. The peer is
    /// healthy and would say the same again. `sent` is false if it never got the
    /// request.
    TooLarge {
        message: String,
        sent: bool,
    },
}

/// Every client for calls between servers. Tonic alone refuses an answer above
/// 4 MiB, while the listeners send up to `grpc_max_message_bytes`.
#[allow(clippy::disallowed_methods)]
pub(crate) fn supervisor_client<T>(channel: T) -> RedDbSupervisorClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body>,
    T::Error: Into<tonic::codegen::StdError>,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    let max_message = crate::transport::grpc_max_message_bytes();
    RedDbSupervisorClient::new(channel)
        .max_decoding_message_size(max_message)
        .max_encoding_message_size(max_message)
}

/// Both sides report a message above their limit with this code and text.
pub(crate) fn is_message_too_large(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::OutOfRange
        && status.message().contains("message length too large")
}

pub(crate) fn answer_too_large(status: &tonic::Status) -> String {
    format!(
        "the answer of another server is too large for one message ({}); ask for fewer rows or \
         columns, or raise REDDB_GRPC_MAX_MESSAGE_BYTES on every server of the cluster",
        status.message().trim_start_matches("Error, ")
    )
}

impl SupervisorNode {
    /// Construct a supervisor attached to a live data-bearing [`RedDBRuntime`].
    ///
    /// Persists durable last-vote, commit-watermark, and control-plane log
    /// artifacts under `reddb_file`'s canonical `primary_replica_root` beside
    /// the runtime's data path (surviving snapshot/rebootstrap swaps).
    pub fn new_data(runtime: RedDBRuntime, config: SupervisorConfig) -> Arc<Self> {
        Self::new_data_with_inventory(runtime, config, None)
    }

    pub(crate) fn new_data_with_inventory(
        runtime: RedDBRuntime,
        config: SupervisorConfig,
        inventory_id: Option<String>,
    ) -> Arc<Self> {
        let data_path = runtime.db().options().data_path.clone().unwrap_or_else(|| {
            reddb_file::host::temp_dir().join(format!(
                "reddb-supervisor-{}-{}.rdb",
                std::process::id(),
                config.node_id
            ))
        });
        let last_vote_path = reddb_file::election_last_vote_path(&data_path);
        let watermark_path = reddb_file::witness_watermark_path(&last_vote_path);
        let cp_log_path = reddb_file::control_plane_log_path(&data_path);

        let last_vote_store = FileLastVoteStore::new(&last_vote_path);
        let voter = Voter::new(
            config.node_id.clone(),
            FileLastVoteStore::new(&last_vote_path),
        );
        let watermark_store = FileWatermarkStore::new(&watermark_path);
        let control_log = FileControlPlaneLog::new(&cp_log_path);

        // Reconcile durable term between FileLastVoteStore and runtime's SharedTermStore
        // so a restart after casting a vote never forgets the higher term.
        if let Ok(vote) = last_vote_store.load() {
            if vote.term > runtime.current_replication_term() {
                let _ = runtime.adopt_replication_term(vote.term);
            }
        }
        let persisted_wm = watermark_store.load_file().unwrap_or(0);
        // Standalone has no replica loop advancing the global cursor. Preserve
        // any inherited value once; sharded writes advance per-range watermarks.
        let standalone_heartbeat_lsn = (config.mode == SupervisorMode::ShardedCluster
            && matches!(runtime.replication_role(), ReplicationRole::Standalone))
        .then(|| runtime.current_durable_logical_lsn());
        let initial_cp_commit_index = control_log.commit_index().unwrap_or(0);
        let (initial_leader_id, initial_leader_addr, is_control_leader) =
            if config.mode == SupervisorMode::ShardedCluster && inventory_id.is_none() {
                // Deterministic initial Supervisor leader at bootstrap: lowest
                // lexicographic data `node_id`. Higher-term heartbeats or Raft
                // elections immediately supersede this if a cluster is already live.
                let mut data_ids: Vec<&str> = config
                    .peers
                    .iter()
                    .filter(|p| matches!(p.kind, MemberKind::Data))
                    .map(|p| p.id.as_str())
                    .collect();
                data_ids.push(config.node_id.as_str());
                data_ids.sort_unstable();
                data_ids.dedup();
                let lowest = data_ids.first().copied().unwrap_or(config.node_id.as_str());
                if lowest == config.node_id.as_str() {
                    (
                        Some(config.node_id.clone()),
                        Some(config.advertise_addr.clone()),
                        true,
                    )
                } else {
                    let seed_addr = config
                        .peers
                        .iter()
                        .find(|p| p.id == lowest)
                        .map(|p| p.addr.clone());
                    (Some(lowest.to_string()), seed_addr, false)
                }
            } else {
                match runtime.replication_role() {
                    ReplicationRole::Primary => (
                        Some(config.node_id.clone()),
                        Some(config.advertise_addr.clone()),
                        true,
                    ),
                    ReplicationRole::Replica { primary_addr } => (None, Some(primary_addr), false),
                    ReplicationRole::Standalone => (None, None, false),
                }
            };
        let now = Instant::now();
        let initial_cluster_lease =
            if config.mode == SupervisorMode::ShardedCluster && inventory_id.is_none() {
                Some(
                    now + Duration::from_millis(
                        config.lease_window_ms.max(config.lease_safety_margin_ms),
                    ),
                )
            } else {
                None
            };
        let mut initial_peer_seen = HashMap::new();
        for peer in &config.peers {
            if peer.id != config.node_id {
                initial_peer_seen.insert(peer.id.clone(), now);
            }
        }
        let outbound_auth = ReplicaRequestAuth::from_env().unwrap_or_default();

        let node = Arc::new(Self {
            config,
            inventory_id,
            managed_ballot: Mutex::new(None),
            profile: SupervisorProfileInner::Data {
                runtime,
                standalone_heartbeat_lsn,
                voter,
                last_vote_store,
                watermark_store,
                control_log,
            },
            tracker: Mutex::new(SupervisorTracker {
                leader_id: initial_leader_id,
                leader_addr: initial_leader_addr,
                is_control_leader,
                last_leader_contact: now,
                lease_deadline: None,
                cluster_lease_deadline: initial_cluster_lease,
                peers_reachable: 0,
                peer_last_seen: initial_peer_seen,
                peer_lease_clock: HashMap::new(),
                heartbeat_seq: 0,
                peer_heartbeat_seq: HashMap::new(),
                peer_range_watermarks: HashMap::new(),
                peer_watermark_requested_at: HashMap::new(),
                peer_control_outcome_requested_at: HashMap::new(),
                peer_control_match_index: HashMap::new(),
                peer_delta_rejects: HashMap::new(),
                peer_requires_full_control_log: HashMap::new(),
                synced_control_leader: None,
                election_round: 0,
                commit_watermark_cache: persisted_wm,
                ownership_epoch: 1,
                received_signals: VecDeque::with_capacity(64),
            }),
            cluster_coordinator: Mutex::new(None),
            peer_channels: Mutex::new(HashMap::new()),
            dynamic_peers: Mutex::new(Vec::new()),
            removed_peers: Mutex::new(HashSet::new()),
            cached_cp_commit_index: AtomicU64::new(initial_cp_commit_index),
            voter_machine: Mutex::new(None),
            voter_last_committed: Mutex::new(None),
            voter_policy: Mutex::new(VoterReconfigPolicy::default()),
            voter_peer_addrs: Mutex::new(BTreeMap::new()),
            voter_entry_term: AtomicU64::new(0),
            auto_finalize_joint_pending: AtomicBool::new(false),
            voter_reconfig_lock: tokio::sync::Mutex::new(()),
            runtime_handle: OnceLock::new(),
            self_weak: OnceLock::new(),
            outbound_auth,
            shutdown: Arc::new(AtomicBool::new(false)),
            wake: Arc::new(Notify::new()),
            loop_handle: Mutex::new(None),
        });
        let _ = node.self_weak.set(Arc::downgrade(&node));
        node.sync_voter_config_from_boot();
        node
    }

    /// Construct a vote-only Witness supervisor (`RuntimeProfile::Witness`)
    /// storing durable last-vote, term, watermark, and control-plane log under
    /// `state_dir`. Structurally NEVER opens a [`RedDBRuntime`] or `.rdb` file.
    pub fn new_witness(state_dir: &Path, config: SupervisorConfig) -> Result<Arc<Self>, String> {
        std::fs::create_dir_all(state_dir)
            .map_err(|err| format!("create witness state dir {}: {err}", state_dir.display()))?;
        let subject = if config.node_id.contains('=') {
            config.node_id.clone()
        } else {
            format!("CN={}", config.node_id)
        };
        let identity = NodeIdentity::from_certificate_subject(&subject)
            .map_err(|err| format!("invalid witness identity `{subject}`: {err}"))?;

        if let Ok(entries) = std::fs::read_dir(state_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|ext| ext.to_str()) == Some("rdb") {
                    return Err(format!(
                        "refusing to boot witness on data directory {}: found data file {}",
                        state_dir.display(),
                        path.display()
                    ));
                }
            }
        }
        let cluster_id = config
            .cluster_id
            .as_deref()
            .map(str::trim)
            .filter(|val| !val.is_empty())
            .unwrap_or("reddb-cluster");
        let digest = blake3::hash(config.node_id.as_bytes());
        let raw_tag = u16::from_be_bytes([digest.as_bytes()[0], digest.as_bytes()[1]]);
        let witness_tag = if raw_tag == 0 { 1 } else { raw_tag };
        let witness_record = reddb_file::ClusterNodeIdentityRecord::new(
            cluster_id,
            &config.node_id,
            witness_tag,
            reddb_file::ClusterMemberKind::Witness,
            config.failure_domains.clone(),
        );
        reddb_file::bind_or_verify_cluster_identity(state_dir, &witness_record).map_err(|err| {
            format!(
                "witness cluster identity binding failed at {}: {err}",
                state_dir.display()
            )
        })?;

        let last_vote_path = reddb_file::witness_last_vote_path(state_dir);
        let term_path = reddb_file::witness_term_path(state_dir);
        let watermark_path = reddb_file::witness_watermark_path(&last_vote_path);
        let cp_log_path = reddb_file::witness_control_plane_log_path(&last_vote_path);

        let witness = WitnessSupervisor::with_durable_store(identity, &last_vote_path);
        let term_store = FileTermStore::new(&term_path);
        let watermark_store = FileWatermarkStore::new(&watermark_path);
        let control_log = FileControlPlaneLog::new(&cp_log_path);

        let vote_term = witness.current_term().unwrap_or(0);
        let stored_term = term_store.load_file().unwrap_or(1);
        if vote_term > stored_term {
            let _ = term_store.persist_file(vote_term);
        }
        let persisted_wm = watermark_store.load_file().unwrap_or(0);
        let initial_cp_commit_index = control_log.commit_index().unwrap_or(0);
        let outbound_auth = ReplicaRequestAuth::from_env().unwrap_or_default();

        let node = Arc::new(Self {
            config,
            inventory_id: None,
            managed_ballot: Mutex::new(None),
            profile: SupervisorProfileInner::Witness {
                witness,
                term_store,
                watermark_store,
                control_log,
            },
            tracker: Mutex::new(SupervisorTracker {
                leader_id: None,
                leader_addr: None,
                is_control_leader: false,
                last_leader_contact: Instant::now(),
                lease_deadline: None,
                cluster_lease_deadline: None,
                peers_reachable: 0,
                peer_last_seen: HashMap::new(),
                peer_lease_clock: HashMap::new(),
                heartbeat_seq: 0,
                peer_heartbeat_seq: HashMap::new(),
                peer_range_watermarks: HashMap::new(),
                peer_watermark_requested_at: HashMap::new(),
                peer_control_outcome_requested_at: HashMap::new(),
                peer_control_match_index: HashMap::new(),
                peer_delta_rejects: HashMap::new(),
                peer_requires_full_control_log: HashMap::new(),
                synced_control_leader: None,
                election_round: 0,
                commit_watermark_cache: persisted_wm,
                ownership_epoch: 0,
                received_signals: VecDeque::with_capacity(64),
            }),
            cluster_coordinator: Mutex::new(None),
            peer_channels: Mutex::new(HashMap::new()),
            dynamic_peers: Mutex::new(Vec::new()),
            removed_peers: Mutex::new(HashSet::new()),
            cached_cp_commit_index: AtomicU64::new(initial_cp_commit_index),
            voter_machine: Mutex::new(None),
            voter_last_committed: Mutex::new(None),
            voter_policy: Mutex::new(VoterReconfigPolicy::default()),
            voter_peer_addrs: Mutex::new(BTreeMap::new()),
            voter_entry_term: AtomicU64::new(0),
            auto_finalize_joint_pending: AtomicBool::new(false),
            voter_reconfig_lock: tokio::sync::Mutex::new(()),
            runtime_handle: OnceLock::new(),
            self_weak: OnceLock::new(),
            outbound_auth,
            shutdown: Arc::new(AtomicBool::new(false)),
            wake: Arc::new(Notify::new()),
            loop_handle: Mutex::new(None),
        });
        let _ = node.self_weak.set(Arc::downgrade(&node));
        node.sync_voter_config_from_boot();
        Ok(node)
    }

    pub fn config(&self) -> &SupervisorConfig {
        &self.config
    }

    pub(crate) fn inventory_id(&self) -> Option<&str> {
        self.inventory_id.as_deref()
    }

    pub fn is_voter(&self, id: &str) -> bool {
        if self.inventory_id.is_some() {
            return self.config.peers.iter().any(|p| p.id == id);
        }
        if let Some(machine) = self.voter_machine.lock().as_ref() {
            return machine.active_config().active_voter_ids().contains(id);
        }
        !self.removed_peers.lock().contains(id)
    }

    pub fn is_electable_voter(&self, id: &str) -> bool {
        if self.inventory_id.is_some() {
            return self
                .config
                .peers
                .iter()
                .any(|p| p.id == id && matches!(p.kind, MemberKind::Data));
        }
        if let Some(machine) = self.voter_machine.lock().as_ref() {
            return machine.active_config().is_electable_leader(id);
        }
        if id == self.config.node_id {
            return self.boots_data_plane() && !self.removed_peers.lock().contains(id);
        }
        if self.removed_peers.lock().contains(id) {
            return false;
        }
        !self
            .remote_peers()
            .iter()
            .any(|p| p.id == id && matches!(p.kind, MemberKind::Witness))
    }

    pub fn has_voter_quorum(&self, acked_ids: &BTreeSet<String>) -> bool {
        if self.inventory_id.is_some() {
            let voters: BTreeSet<&str> = self.config.peers.iter().map(|p| p.id.as_str()).collect();
            let valid_acks = acked_ids
                .iter()
                .filter(|id| voters.contains(id.as_str()))
                .count();
            return valid_acks >= quorum_threshold(&self.voting_members());
        }
        if let Some(machine) = self.voter_machine.lock().as_ref() {
            return machine.active_config().has_voting_quorum(acked_ids);
        }
        let voting = self.voting_members();
        let voter_ids: BTreeSet<&str> = voting
            .iter()
            .filter(|m| m.is_voter())
            .map(|m| m.id.as_str())
            .collect();
        let valid_acks = acked_ids
            .iter()
            .filter(|id| voter_ids.contains(id.as_str()))
            .count();
        valid_acks >= quorum_threshold(&voting)
    }

    /// Snapshot the current dynamic voter reconfiguration machine, if initialized.
    pub fn voter_reconfig_snapshot(&self) -> Option<VoterReconfigSnapshot> {
        let machine = self.voter_machine.lock();
        let m = machine.as_ref()?;
        let policy = *self.voter_policy.lock();
        let peer_addrs = self.voter_peer_addrs.lock().clone();
        Some(VoterReconfigSnapshot {
            active_config: m.active_config().clone(),
            phase: m.phase(),
            config_index: m.config_index(),
            committed_index: m.committed_index(),
            policy,
            pending_learners: m.pending_learners().clone(),
            peer_addrs,
        })
    }

    /// Initialize the supervisor's [`VoterReconfigMachine`] from bootstrap
    /// membership if no durable `MembershipChange` entry has already hydrated it.
    pub fn ensure_voter_machine_initialized(
        &self,
        initial_voters: BTreeMap<String, VoterMember>,
        policy: VoterReconfigPolicy,
        peer_addrs: BTreeMap<String, String>,
    ) -> Result<VoterReconfigSnapshot, VoterReconfigError> {
        self.sync_voter_config_from_log();
        let mut machine_guard = self.voter_machine.lock();
        if machine_guard.is_none() {
            let machine = VoterReconfigMachine::new(initial_voters, 0, policy)?;
            *self.voter_last_committed.lock() = Some(machine.active_config().clone());
            *self.voter_policy.lock() = policy;
            *self.voter_peer_addrs.lock() = peer_addrs;
            *machine_guard = Some(machine);
        } else {
            let mut addrs = self.voter_peer_addrs.lock();
            for (id, addr) in peer_addrs {
                if !addr.is_empty() {
                    addrs.entry(id).or_insert(addr);
                }
            }
        }
        let m = machine_guard
            .as_ref()
            .expect("invariant: voter_machine initialized above");
        let snap = VoterReconfigSnapshot {
            active_config: m.active_config().clone(),
            phase: m.phase(),
            config_index: m.config_index(),
            committed_index: m.committed_index(),
            policy: *self.voter_policy.lock(),
            pending_learners: m.pending_learners().clone(),
            peer_addrs: self.voter_peer_addrs.lock().clone(),
        };
        drop(machine_guard);
        self.sync_dynamic_peers_from_voter_addrs(&snap.active_config, &snap.peer_addrs);
        Ok(snap)
    }

    /// Return the highest control-plane log index durably acknowledged by
    /// `node_id` in the current term, or `None` if not yet synced on this leader.
    pub fn peer_control_match_index(&self, node_id: &str) -> Option<u64> {
        if node_id == self.config.node_id {
            return Some(self.control_plane_commit_index());
        }
        let term = self.current_term();
        let tracker = self.tracker.lock();
        match tracker.peer_control_match_index.get(node_id).copied() {
            Some((matched_term, matched_idx)) if matched_term == term => Some(matched_idx),
            _ => None,
        }
    }

    /// Rehydrate [`VoterReconfigMachine`] and dynamic voter peer addresses from
    /// [`FileControlPlaneLog`] `MembershipChange` entries (Raft §6 log-driven
    /// activation and automatic rollback on uncommitted tail truncation).
    pub fn sync_voter_config_from_log(&self) {
        if self.inventory_id.is_some() {
            return;
        }
        let Ok(state) = self.control_log().load_state() else {
            return;
        };
        self.sync_voter_config_from_state(&state, false);
    }

    fn sync_voter_config_from_boot(&self) {
        if self.inventory_id.is_some() {
            return;
        }
        let Ok(state) = self.control_log().load_state() else {
            return;
        };
        self.sync_voter_config_from_state(&state, true);
    }

    fn sync_voter_config_from_state(&self, state: &DurableControlPlaneLogState, from_boot: bool) {
        if self.inventory_id.is_some() {
            return;
        }
        let mut last_committed: Option<(u64, u64, VoterReconfigLogEntry)> = None;
        let mut last_uncommitted: Option<(u64, u64, VoterReconfigLogEntry)> = None;
        for entry in &state.entries {
            if entry.kind != DurableControlPlaneKind::MembershipChange {
                continue;
            }
            let Ok(decoded) = serde_json::from_slice::<VoterReconfigLogEntry>(&entry.payload)
            else {
                continue;
            };
            if entry.index <= state.commit_index {
                last_committed = Some((entry.index, entry.term, decoded));
            } else {
                last_uncommitted = Some((entry.index, entry.term, decoded));
            }
        }

        if last_committed.is_none() && last_uncommitted.is_none() {
            let mut guard = self.voter_machine.lock();
            if let Some(machine) = guard.as_mut() {
                if machine.committed_index() < machine.config_index() {
                    let _ = machine.rollback_uncommitted();
                    *self.voter_last_committed.lock() = Some(machine.active_config().clone());
                }
            }
            return;
        }

        let (committed_cfg, committed_idx, uncommitted_pair, policy, entry_term, mut peer_addrs) =
            match (last_committed, last_uncommitted) {
                (Some((c_idx, _c_term, c_entry)), Some((u_idx, u_term, u_entry))) => {
                    let mut addrs = c_entry.peer_addrs;
                    for (k, v) in u_entry.peer_addrs {
                        if !v.is_empty() {
                            addrs.insert(k, v);
                        }
                    }
                    (
                        c_entry.config,
                        c_idx,
                        Some((u_idx, u_entry.config)),
                        u_entry.policy,
                        u_term,
                        addrs,
                    )
                }
                (Some((c_idx, c_term, c_entry)), None) => (
                    c_entry.config,
                    c_idx,
                    None,
                    c_entry.policy,
                    c_term,
                    c_entry.peer_addrs,
                ),
                (None, Some((u_idx, u_term, u_entry))) => {
                    let baseline = match &u_entry.config {
                        VoterConfig::Joint { old_voters, .. } => {
                            VoterConfig::Single(old_voters.clone())
                        }
                        VoterConfig::Single(_) => self
                            .voter_last_committed
                            .lock()
                            .clone()
                            .or_else(|| self.bootstrap_voter_config(&u_entry).ok())
                            .unwrap_or_else(|| u_entry.config.clone()),
                    };
                    (
                        baseline,
                        0,
                        Some((u_idx, u_entry.config)),
                        u_entry.policy,
                        u_term,
                        u_entry.peer_addrs,
                    )
                }
                (None, None) => unreachable!("handled above"),
            };

        let Ok(mut recovered) = VoterReconfigMachine::recover_from_durable_state(
            committed_cfg.clone(),
            committed_idx,
            uncommitted_pair,
            policy,
        ) else {
            return;
        };

        let active_cfg = recovered.active_config().clone();
        let active_phase = recovered.phase();
        {
            let mut guard = self.voter_machine.lock();
            if let Some(existing) = guard.as_ref() {
                // Preserve registered learners not yet active in the recovered config.
                let active_ids = active_cfg.active_voter_ids();
                for (id, learner) in existing.pending_learners() {
                    if !active_ids.contains(id) {
                        let _ = recovered.register_learner(learner.clone());
                        if !learner.catching_up {
                            let _ = recovered.mark_learner_caught_up(id);
                        }
                    }
                }
            }
            *guard = Some(recovered);
        }
        *self.voter_last_committed.lock() = Some(committed_cfg);
        *self.voter_policy.lock() = policy;
        {
            let mut stored_addrs = self.voter_peer_addrs.lock();
            for (k, v) in stored_addrs.iter() {
                if !v.is_empty() {
                    peer_addrs.entry(k.clone()).or_insert_with(|| v.clone());
                }
            }
            *stored_addrs = peer_addrs.clone();
        }
        self.voter_entry_term.store(entry_term, Ordering::Release);
        if from_boot && active_phase == VoterReconfigPhase::JointCommitted {
            self.auto_finalize_joint_pending
                .store(true, Ordering::Release);
        } else if active_phase == VoterReconfigPhase::Stable {
            self.auto_finalize_joint_pending
                .store(false, Ordering::Release);
        }

        self.sync_dynamic_peers_from_voter_addrs(&active_cfg, &peer_addrs);

        // If this node is excluded from electable voters on boot/sync, never
        // retain stale bootstrap leadership.
        if !self.is_electable_voter(self.node_id()) {
            let mut tracker = self.tracker.lock();
            if tracker.is_control_leader {
                tracker.is_control_leader = false;
                tracker.clear_leader_control_sync();
            }
            if tracker.leader_id.as_deref() == Some(self.config.node_id.as_str()) {
                tracker.leader_id = None;
                tracker.leader_addr = None;
            }
        }

        // If this data node was initially non-voting and has now been promoted
        // online into an electable voter, start its background loop using the
        // runtime handle captured when `start_background_loop` was invoked.
        if self.boots_data_plane()
            && !self.is_stopped()
            && self.is_electable_voter(self.node_id())
            && !self.remote_peers().is_empty()
            && self.loop_handle.lock().is_none()
        {
            if let (Some(handle), Some(arc)) = (
                self.runtime_handle.get(),
                self.self_weak.get().and_then(Weak::upgrade),
            ) {
                arc.start_background_loop(handle);
            }
        }
    }

    fn sync_dynamic_peers_from_voter_addrs(
        &self,
        config: &VoterConfig,
        peer_addrs: &BTreeMap<String, String>,
    ) {
        if self.inventory_id.is_some() {
            return;
        }
        let active_ids = config.active_voter_ids();
        let existing_remotes = self.remote_peers();
        for id in &active_ids {
            if id == &self.config.node_id {
                continue;
            }
            self.removed_peers.lock().remove(id);
            let Some(addr) = peer_addrs.get(id).filter(|a| !a.is_empty()) else {
                continue;
            };
            let normalized = normalize_endpoint_addr(addr);
            if normalized.is_empty() {
                continue;
            }
            let kind = if config.is_witness(id) {
                MemberKind::Witness
            } else {
                MemberKind::Data
            };
            let already_synced = existing_remotes
                .iter()
                .any(|p| p.id == *id && p.addr == normalized && p.kind == kind);
            if !already_synced {
                self.add_dynamic_peer(SupervisorPeer {
                    id: id.clone(),
                    addr: normalized,
                    kind,
                });
            }
        }
    }

    fn bootstrap_voter_config(
        &self,
        hint: &VoterReconfigLogEntry,
    ) -> Result<VoterConfig, VoterReconfigError> {
        let removed = self.removed_peers.lock().clone();
        let mut voters = BTreeMap::new();
        let default_region = self
            .config
            .failure_domains
            .get("region")
            .cloned()
            .filter(|r| !r.trim().is_empty())
            .unwrap_or_else(|| "default".to_owned());

        let lookup_hint_member = |id: &str| -> Option<VoterMember> {
            match &hint.config {
                VoterConfig::Single(map) => map.get(id).cloned(),
                VoterConfig::Joint {
                    old_voters,
                    new_voters,
                } => old_voters.get(id).or_else(|| new_voters.get(id)).cloned(),
            }
        };

        for peer in &self.config.peers {
            if removed.contains(&peer.id) {
                continue;
            }
            let member = lookup_hint_member(&peer.id).unwrap_or_else(|| {
                if matches!(peer.kind, MemberKind::Witness) {
                    VoterMember::witness_voter(peer.id.as_str(), default_region.as_str())
                } else {
                    VoterMember::data_voter(peer.id.as_str(), default_region.as_str())
                }
            });
            voters.insert(peer.id.clone(), member);
        }
        if !removed.contains(&self.config.node_id) {
            voters
                .entry(self.config.node_id.clone())
                .or_insert_with(|| {
                    lookup_hint_member(&self.config.node_id).unwrap_or_else(|| {
                        if self.boots_data_plane() {
                            VoterMember::data_voter(
                                self.config.node_id.as_str(),
                                default_region.as_str(),
                            )
                        } else {
                            VoterMember::witness_voter(
                                self.config.node_id.as_str(),
                                default_region.as_str(),
                            )
                        }
                    })
                });
        }
        VoterConfig::single_from_members(voters.into_values())
    }

    fn is_authorized_heartbeat_leader(&self, leader_id: &str) -> bool {
        if self.inventory_id.is_some() {
            return self.is_voter(leader_id);
        }
        if self.is_voter(leader_id) {
            return true;
        }
        // Raft §6: a leader removing itself remains authorized to replicate and
        // commit that membership transition while it still belongs to the last
        // committed voter configuration.
        self.voter_last_committed
            .lock()
            .as_ref()
            .is_some_and(|cfg| cfg.is_electable_leader(leader_id))
    }

    /// Return all remote peers (static startup config + dynamically joined
    /// members), deduplicated by `node_id` and excluding `self` and removed
    /// members.
    pub fn remote_peers(&self) -> Vec<SupervisorPeer> {
        let removed = self.removed_peers.lock();
        let mut out: Vec<SupervisorPeer> = self
            .config
            .remote_peers()
            .into_iter()
            .filter(|p| !removed.contains(&p.id))
            .collect();
        let dyn_peers = self.dynamic_peers.lock();
        for peer in dyn_peers.iter() {
            if peer.id == self.config.node_id || removed.contains(&peer.id) {
                continue;
            }
            if let Some(existing) = out.iter_mut().find(|p| p.id == peer.id) {
                existing.addr = peer.addr.clone();
                existing.kind = peer.kind;
            } else {
                out.push(peer.clone());
            }
        }
        out
    }

    /// Register or update a peer dynamically added online (e.g., scale-out
    /// `POST /cluster/join`) and immediately wake the supervisor heartbeat loop.
    pub fn add_dynamic_peer(&self, peer: SupervisorPeer) {
        if peer.id == self.config.node_id {
            return;
        }
        self.removed_peers.lock().remove(&peer.id);
        {
            let mut dyn_peers = self.dynamic_peers.lock();
            if let Some(existing) = dyn_peers.iter_mut().find(|p| p.id == peer.id) {
                existing.addr = peer.addr.clone();
                existing.kind = peer.kind;
            } else {
                dyn_peers.push(peer.clone());
            }
        }
        if self.inventory_id.is_none() {
            let mut tracker = self.tracker.lock();
            tracker.peer_last_seen.insert(peer.id, Instant::now());
        }
        self.wake.notify_waiters();
    }

    /// Remove a cluster member from dynamic/remote peer tracking, evict any
    /// cached HTTP/2 channel, and purge its liveness, watermark, and
    /// control-plane match-index state.
    pub fn remove_dynamic_peer(&self, node_id: &str) {
        if node_id.is_empty() || node_id == self.config.node_id {
            return;
        }
        let mut addrs_to_evict = Vec::new();
        for peer in &self.config.peers {
            if peer.id == node_id {
                addrs_to_evict.push(peer.addr.clone());
            }
        }
        {
            let mut dyn_peers = self.dynamic_peers.lock();
            for peer in dyn_peers.iter() {
                if peer.id == node_id {
                    addrs_to_evict.push(peer.addr.clone());
                }
            }
            dyn_peers.retain(|p| p.id != node_id);
        }
        if self.inventory_id.is_none() {
            self.removed_peers.lock().insert(node_id.to_owned());
        }
        for addr in addrs_to_evict {
            self.evict_peer_channel(&addr);
        }
        {
            let mut tracker = self.tracker.lock();
            tracker.peer_last_seen.remove(node_id);
            tracker.peer_lease_clock.remove(node_id);
            tracker.peer_heartbeat_seq.remove(node_id);
            tracker.peer_watermark_requested_at.remove(node_id);
            tracker.peer_control_outcome_requested_at.remove(node_id);
            tracker.peer_control_match_index.remove(node_id);
            tracker.peer_delta_rejects.remove(node_id);
            tracker.peer_requires_full_control_log.remove(node_id);
            tracker
                .peer_range_watermarks
                .retain(|(peer, _, _), _| peer != node_id);
        }
        self.wake.notify_waiters();
    }

    pub fn node_id(&self) -> &str {
        &self.config.node_id
    }

    pub fn profile(&self) -> RuntimeProfile {
        match &self.profile {
            SupervisorProfileInner::Data { .. } => RuntimeProfile::Data,
            SupervisorProfileInner::Witness { .. } => RuntimeProfile::Witness,
        }
    }

    pub fn boots_data_plane(&self) -> bool {
        self.profile().boots_data_plane()
    }

    pub fn attach_cluster_coordinator(
        &self,
        coordinator: &Arc<crate::cluster::LiveClusterCoordinator>,
    ) {
        *self.cluster_coordinator.lock() = Some(Arc::downgrade(coordinator));
    }

    pub fn cluster_coordinator(&self) -> Option<Arc<crate::cluster::LiveClusterCoordinator>> {
        self.cluster_coordinator
            .lock()
            .as_ref()
            .and_then(Weak::upgrade)
    }

    pub fn is_control_leader(&self) -> bool {
        match &self.profile {
            SupervisorProfileInner::Data { runtime, .. } => {
                if self.config.mode == SupervisorMode::ShardedCluster {
                    self.tracker.lock().is_control_leader
                } else {
                    matches!(runtime.replication_role(), ReplicationRole::Primary)
                }
            }
            SupervisorProfileInner::Witness { .. } => false,
        }
    }

    pub fn leader_id(&self) -> Option<String> {
        self.tracker.lock().leader_id.clone()
    }

    pub fn leader_addr(&self) -> Option<String> {
        self.tracker.lock().leader_addr.clone()
    }

    pub fn has_valid_cluster_lease(&self) -> bool {
        if self.config.peers.is_empty() || !self.config.self_fence_on_quorum_loss {
            return true;
        }
        self.tracker
            .lock()
            .cluster_lease_deadline
            .is_some_and(|deadline| Instant::now() < deadline)
    }

    pub fn peer_range_watermarks(&self) -> HashMap<(String, String, u64), (u64, u64)> {
        self.tracker
            .lock()
            .peer_range_watermarks
            .iter()
            .map(|(key, &(term, lsn, ..))| (key.clone(), (term, lsn)))
            .collect()
    }

    // A blocked batch can span an ownership change. This hint only orders
    // already eligible repairs and is replaced on every accepted heartbeat.
    pub(crate) fn peer_pending_write(
        &self,
        peer: &str,
        collection: &str,
        range_id: u64,
        max_age: Duration,
    ) -> bool {
        let tracker = self.tracker.lock();
        tracker
            .peer_watermark_requested_at
            .get(peer)
            .is_some_and(|t| t.elapsed() <= max_age)
            && tracker
                .peer_range_watermarks
                .get(&(peer.to_owned(), collection.to_owned(), range_id))
                .is_some_and(|&(_, _, _, pending)| pending)
    }

    pub(crate) fn peer_promotion_watermark(
        &self,
        peer: &str,
        collection: &str,
        range_id: u64,
        epoch: u64,
        max_age: Duration,
    ) -> Option<(u64, u64)> {
        let tracker = self.tracker.lock();
        if tracker.peer_watermark_requested_at.get(peer)?.elapsed() > max_age {
            return None;
        }
        let &(term, lsn, applied_epoch, _) = tracker.peer_range_watermarks.get(&(
            peer.to_owned(),
            collection.to_owned(),
            range_id,
        ))?;
        (applied_epoch == epoch).then_some((term.max(1), lsn))
    }

    pub fn recently_seen_peers(&self, max_age: Duration) -> HashSet<String> {
        let now = Instant::now();
        self.tracker
            .lock()
            .peer_last_seen
            .iter()
            .filter(|(_, seen)| now.saturating_duration_since(**seen) <= max_age)
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Lock-free cached `FileControlPlaneLog` commit index for hot-path
    /// freshness checks (zero disk I/O when no new entry has committed).
    pub fn cached_control_plane_commit_index(&self) -> u64 {
        self.cached_cp_commit_index.load(Ordering::Acquire)
    }

    pub fn control_log_entries(&self) -> Result<(u64, Vec<DurableControlPlaneEntry>), String> {
        let state = self
            .control_log()
            .load_state()
            .map_err(|err| err.to_string())?;
        self.cached_cp_commit_index
            .fetch_max(state.commit_index, Ordering::AcqRel);
        Ok((state.commit_index, state.entries))
    }

    /// Propose a control-plane entry to the current Supervisor leader (handling
    /// locally if this node IS the leader, or forwarding to `leader_addr` over
    /// the pooled HTTP/2 channel otherwise).
    pub async fn propose_to_leader(
        self: &Arc<Self>,
        kind: DurableControlPlaneKind,
        payload: Vec<u8>,
    ) -> Result<SupervisorControlPlaneReply, String> {
        let proposal = SupervisorControlPlaneProposal {
            kind: u32::from(kind.as_u8()),
            payload,
        };
        let timeout = Duration::from_millis(3_000);
        let mut last_reply: Option<SupervisorControlPlaneReply> = None;
        let mut last_err: Option<String> = None;
        let mut hint_addr = String::new();

        for attempt in 0..5usize {
            if self.is_control_leader() {
                let reply = self
                    .handle_propose_control_plane_entry(proposal.clone())
                    .await;
                if reply.committed {
                    return Ok(reply);
                }
                let is_not_leader = reply.error.contains("not leader");
                if !reply.leader_addr.is_empty() && reply.leader_addr != self.config.advertise_addr
                {
                    hint_addr = reply.leader_addr.clone();
                }
                last_reply = Some(reply);
                if !is_not_leader {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(80)).await;
                continue;
            }

            let mut target_addr = if !hint_addr.is_empty() {
                std::mem::take(&mut hint_addr)
            } else {
                self.leader_addr().unwrap_or_default()
            };
            if target_addr.is_empty() || target_addr == self.config.advertise_addr {
                let data_peers: Vec<String> = self
                    .remote_peers()
                    .into_iter()
                    .filter(|p| matches!(p.kind, MemberKind::Data))
                    .map(|p| p.addr)
                    .collect();
                if !data_peers.is_empty() {
                    target_addr = data_peers[attempt % data_peers.len()].clone();
                }
            }
            if target_addr.is_empty() {
                last_err = Some("no supervisor leader reachable".into());
                tokio::time::sleep(Duration::from_millis(80)).await;
                continue;
            }

            match self
                .send_propose_control_plane_rpc(&target_addr, proposal.clone(), timeout)
                .await
            {
                Ok(reply) => {
                    if reply.committed {
                        return Ok(reply);
                    }
                    let is_not_leader = reply.error.contains("not leader");
                    if !reply.leader_addr.is_empty() && reply.leader_addr != target_addr {
                        hint_addr = reply.leader_addr.clone();
                    }
                    last_reply = Some(reply);
                    if !is_not_leader && hint_addr.is_empty() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                Err(err) => {
                    last_err = Some(err);
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
            }
        }

        if let Some(reply) = last_reply {
            Ok(reply)
        } else {
            Err(last_err.unwrap_or_else(|| "no supervisor leader reachable".into()))
        }
    }

    pub fn current_term(&self) -> u64 {
        match &self.profile {
            SupervisorProfileInner::Data {
                runtime,
                last_vote_store,
                ..
            } => {
                let rt_term = runtime.current_replication_term();
                let vote_term = last_vote_store.load().map(|v| v.term).unwrap_or(0);
                rt_term.max(vote_term)
            }
            SupervisorProfileInner::Witness {
                witness,
                term_store,
                ..
            } => {
                let stored = term_store.load_file().unwrap_or(1);
                let voted = witness.current_term().unwrap_or(0);
                stored.max(voted)
            }
        }
    }

    fn adopt_term(&self, new_term: u64) -> Result<u64, String> {
        let adopted = match &self.profile {
            SupervisorProfileInner::Data { runtime, .. } => {
                let rt_term = runtime.current_replication_term();
                if new_term > rt_term {
                    let res = runtime
                        .adopt_replication_term(new_term)
                        .map_err(|err| err.to_string())?;
                    Some(res)
                } else {
                    return Ok(rt_term);
                }
            }
            SupervisorProfileInner::Witness { term_store, .. } => {
                let stored = term_store.load_file().unwrap_or(1);
                if new_term > stored {
                    term_store
                        .persist_file(new_term)
                        .map_err(|err| err.to_string())?;
                    Some(new_term)
                } else {
                    return Ok(stored);
                }
            }
        };
        if let Some(term) = adopted {
            self.tracker.lock().reset_control_sync_for_term(term);
            Ok(term)
        } else {
            Ok(new_term)
        }
    }

    fn competing_ballot(&self, previous: Option<(u64, Instant)>, term: u64) -> bool {
        self.has_valid_cluster_lease()
            || previous.is_some_and(|(last, when)| {
                term > last
                    && when.elapsed() < Duration::from_millis(self.config.election_timeout_base_ms)
            })
    }

    /// Atomically persist BOTH `FileTermStore(new_term)` AND
    /// `FileLastVoteStore(LastVote { term: new_term, voted_for: Some(self_id) })`
    /// BEFORE any real `RequestVote` RPC leaves the candidate.
    ///
    /// This prevents a crashed-and-restarted candidate from forgetting its
    /// own self-vote and double-voting in `new_term`.
    pub fn persist_self_vote_and_term(&self, new_term: u64) -> Result<(), String> {
        let ballot = self
            .inventory_id
            .as_ref()
            .map(|_| self.managed_ballot.lock());
        if ballot
            .as_ref()
            .is_some_and(|last| self.competing_ballot(**last, new_term))
        {
            return Err("leadership or a newer vote superseded the pre-vote".into());
        }
        match &self.profile {
            SupervisorProfileInner::Data {
                runtime,
                last_vote_store,
                ..
            } => {
                let existing = last_vote_store.load().map_err(|err| err.to_string())?;
                let current = existing.term.max(runtime.current_replication_term());
                if current > new_term {
                    return Err(format!(
                        "cannot self-vote for stale term {new_term} (persisted term {current})"
                    ));
                }
                if existing.term == new_term
                    && existing
                        .voted_for
                        .as_deref()
                        .is_some_and(|other| other != self.config.node_id)
                {
                    return Err(format!(
                        "already voted for {:?} in term {new_term}",
                        existing.voted_for
                    ));
                }
                last_vote_store
                    .persist(&LastVote {
                        term: new_term,
                        voted_for: Some(self.config.node_id.clone()),
                    })
                    .map_err(|err| err.to_string())?;
                let _ = runtime
                    .adopt_replication_term(new_term)
                    .map_err(|err| err.to_string())?;
                if let Some(mut last) = ballot {
                    *last = Some((new_term, Instant::now()));
                }
                {
                    let mut tracker = self.tracker.lock();
                    tracker.last_leader_contact = Instant::now();
                    tracker.reset_control_sync_for_term(new_term);
                }
                Ok(())
            }
            SupervisorProfileInner::Witness { .. } => {
                Err("witness nodes never self-vote as candidates".into())
            }
        }
    }

    pub fn current_watermark(&self) -> u64 {
        let cached = self.tracker.lock().commit_watermark_cache;
        match &self.profile {
            SupervisorProfileInner::Data { runtime, .. } => {
                cached.max(runtime.current_commit_watermark())
            }
            SupervisorProfileInner::Witness {
                watermark_store, ..
            } => cached.max(watermark_store.load_file().unwrap_or(0)),
        }
    }

    fn advance_watermark(&self, watermark: u64) -> u64 {
        let cached = self.tracker.lock().commit_watermark_cache;
        if watermark <= cached {
            return cached;
        }
        let store = match &self.profile {
            SupervisorProfileInner::Data {
                watermark_store, ..
            }
            | SupervisorProfileInner::Witness {
                watermark_store, ..
            } => watermark_store,
        };
        let persisted = store.persist_monotonic(watermark).unwrap_or(watermark);
        let mut tracker = self.tracker.lock();
        if persisted > tracker.commit_watermark_cache {
            tracker.commit_watermark_cache = persisted;
        }
        tracker.commit_watermark_cache
    }

    fn control_log(&self) -> &FileControlPlaneLog {
        match &self.profile {
            SupervisorProfileInner::Data { control_log, .. }
            | SupervisorProfileInner::Witness { control_log, .. } => control_log,
        }
    }

    pub fn control_plane_commit_index(&self) -> u64 {
        self.control_log().commit_index().unwrap_or(0)
    }

    pub fn drain_received_signals(&self) -> Vec<ReceivedSignal> {
        let mut tracker = self.tracker.lock();
        tracker.received_signals.drain(..).collect()
    }

    /// Build a live ADR 0058 ownership proof for the reserved global system
    /// range (`system.global/0`) if this data node is currently the active
    /// leased Primary.
    pub fn system_range_owner_proof(&self) -> Option<SystemRangeOwnerProof> {
        let SupervisorProfileInner::Data { runtime, .. } = &self.profile else {
            return None;
        };
        if !matches!(runtime.replication_role(), ReplicationRole::Primary) {
            return None;
        }
        let lease_valid = if self.config.peers.is_empty() || !self.config.self_fence_on_quorum_loss
        {
            !runtime.write_gate().is_read_only()
        } else {
            runtime.supervisor_lease_remaining_ms() > 0 && !runtime.write_gate().is_read_only()
        };
        let subject = if self.config.node_id.contains('=') {
            self.config.node_id.clone()
        } else {
            format!("CN={}", self.config.node_id)
        };
        let owner_id = ClusterVoterIdentity::from_certificate_subject(&subject).ok()?;
        let ownership_epoch = self.tracker.lock().ownership_epoch.max(1);
        Some(SystemRangeOwnerProof {
            owner_id,
            term: self.current_term(),
            ownership_epoch,
            lease_valid,
        })
    }

    /// Authorize an inbound supervisor RPC against `shared_secret` when configured.
    pub fn verify_inbound_auth(
        &self,
        metadata: &tonic::metadata::MetadataMap,
    ) -> Result<(), String> {
        let inventory = metadata.get("x-reddb-inventory").map(|v| v.as_bytes());
        if inventory != self.inventory_id().map(str::as_bytes) {
            return Err("cluster inventory mismatch".into());
        }
        let Some(expected) = &self.config.shared_secret else {
            return Ok(());
        };
        let Some(header) = metadata.get("authorization").and_then(|v| v.to_str().ok()) else {
            return Err("missing supervisor authorization header".into());
        };
        let token = header
            .strip_prefix("Bearer ")
            .or_else(|| header.strip_prefix("bearer "))
            .unwrap_or("");
        if token != expected {
            return Err("invalid supervisor bearer token".into());
        }
        Ok(())
    }

    fn decorate_outbound<T>(&self, message: T) -> Request<T> {
        let mut req = self.outbound_auth.request(message);
        if let Some(id) = self.inventory_id() {
            req.metadata_mut()
                .insert("x-reddb-inventory", id.parse().expect("hex digest"));
        }
        if let Some(secret) = &self.config.shared_secret {
            if let Ok(mut value) =
                tonic::metadata::MetadataValue::try_from(format!("Bearer {secret}"))
            {
                value.set_sensitive(true);
                req.metadata_mut().insert("authorization", value);
            }
        }
        if let Ok(node_val) = tonic::metadata::MetadataValue::try_from(self.config.node_id.as_str())
        {
            req.metadata_mut().insert("x-reddb-node-id", node_val);
        }
        req
    }

    /// Handle inbound `RedDbSupervisor::RequestVote` (supports both `dry_run`
    /// pre-vote and real durable vote).
    pub fn handle_request_vote(&self, req: SupervisorVoteRequest) -> SupervisorVoteReply {
        self.handle_vote_rpc(Request::new(req))
    }

    pub(crate) fn handle_vote_rpc(
        &self,
        request: Request<SupervisorVoteRequest>,
    ) -> SupervisorVoteReply {
        let (metadata, _, req) = request.into_parts();
        if !self.is_voter(self.node_id()) || !self.is_electable_voter(&req.candidate_id) {
            return SupervisorVoteReply {
                voter_id: self.config.node_id.clone(),
                voter_term: self.current_term(),
                refusal_reason: "not_voter".into(),
                ..Default::default()
            };
        }
        let ballot = self
            .inventory_id
            .as_ref()
            .map(|_| self.managed_ballot.lock());
        if ballot
            .as_ref()
            .is_some_and(|last| self.competing_ballot(**last, req.term))
        {
            return SupervisorVoteReply {
                voter_id: self.config.node_id.clone(),
                voter_term: self.current_term(),
                refusal_reason: "leader_alive".into(),
                ..Default::default()
            };
        }
        // A heartbeat can advance the durable term without changing our last vote.
        let voter_term = self.current_term();
        if req.term < voter_term {
            return SupervisorVoteReply {
                voter_id: self.config.node_id.clone(),
                voter_term,
                refusal_reason: "stale_term".into(),
                ..Default::default()
            };
        }
        // A data LSN does not cover committed ownership changes. Compare the
        // durable log tips during both rounds, including the uncommitted tail
        // that another voter may already have acknowledged to the old leader.
        if ballot.is_some() && self.config.mode == SupervisorMode::ShardedCluster {
            let tip = metadata.get("x-reddb-control-tip").and_then(|v| {
                let (term, index) = v.to_str().ok()?.split_once('/')?;
                Some((term.parse::<u64>().ok()?, index.parse::<u64>().ok()?))
            });
            let covered =
                self.control_log()
                    .summary()
                    .is_ok_and(|(commit_index, last_index, last_term)| {
                        tip.map_or(last_index == 0, |(term, index)| {
                            index >= commit_index && (term, index) >= (last_term, last_index)
                        })
                    });
            if !covered {
                return SupervisorVoteReply {
                    voter_id: self.config.node_id.clone(),
                    voter_term,
                    refusal_reason: "control_log_behind".into(),
                    ..Default::default()
                };
            }
        }
        let watermark = self.current_watermark();
        // Raft §5.4.1 log up-to-date check: a data voter never grants its vote
        // to a candidate whose log is behind its own applied/committed frontier.
        let required_lsn = watermark.max(self.local_applied_lsn());

        // Active writer-lease protection (Raft §6 / lease-protected leader):
        // an actively serving Primary holding an unexpired quorum lease MUST
        // refuse competing votes (both dry-run pre-votes and real votes) so a
        // simultaneous election cannot depose a live leased Primary or open a
        // dual-Primary window. Planned `CoordinatedSwitchover` fences the lease
        // and demotes the Primary first; a partitioned Primary self-fences once
        // its lease expires and immediately resumes normal voting.
        if let SupervisorProfileInner::Data { runtime, .. } = &self.profile {
            if self.config.mode != SupervisorMode::ShardedCluster
                && matches!(runtime.replication_role(), ReplicationRole::Primary)
                && !runtime.write_gate().is_read_only()
                && !self.config.peers.is_empty()
                && self.config.self_fence_on_quorum_loss
                && runtime.supervisor_lease_remaining_ms() > 0
            {
                return SupervisorVoteReply {
                    granted: false,
                    refusal_reason: "leader_alive".to_string(),
                    voter_term: self.current_term(),
                    voter_watermark: required_lsn,
                    voted_for: String::new(),
                    voter_id: self.config.node_id.clone(),
                };
            }
        }

        // Raft §9.6 pre-vote leader-liveness guard: a healthy primary (holding
        // a valid lease), a follower, OR a witness that recently heard from a
        // live leader refuses dry-run pre-votes so jittery or newly-booted
        // peers can never disrupt an actively-heartbeating primary.
        if req.dry_run {
            let leader_alive = match &self.profile {
                SupervisorProfileInner::Data { runtime, .. } => {
                    if self.config.mode == SupervisorMode::ShardedCluster {
                        let tracker = self.tracker.lock();
                        if tracker.is_control_leader {
                            self.config.peers.is_empty()
                                || !self.config.self_fence_on_quorum_loss
                                || tracker
                                    .cluster_lease_deadline
                                    .is_some_and(|d| Instant::now() < d)
                        } else {
                            tracker.leader_id.is_some()
                                && tracker.last_leader_contact.elapsed()
                                    < Duration::from_millis(self.config.election_timeout_base_ms)
                        }
                    } else {
                        match runtime.replication_role() {
                            ReplicationRole::Primary => {
                                !runtime.write_gate().is_read_only()
                                    && (self.config.peers.is_empty()
                                        || !self.config.self_fence_on_quorum_loss
                                        || runtime.supervisor_lease_remaining_ms() > 0)
                            }
                            ReplicationRole::Replica { .. } => {
                                let tracker = self.tracker.lock();
                                tracker.leader_id.is_some()
                                    && tracker.last_leader_contact.elapsed()
                                        < Duration::from_millis(
                                            self.config.election_timeout_base_ms,
                                        )
                            }
                            ReplicationRole::Standalone => false,
                        }
                    }
                }
                SupervisorProfileInner::Witness { .. } => {
                    let tracker = self.tracker.lock();
                    tracker.leader_id.is_some()
                        && tracker.last_leader_contact.elapsed()
                            < Duration::from_millis(self.config.election_timeout_base_ms)
                }
            };
            if leader_alive {
                return SupervisorVoteReply {
                    granted: false,
                    refusal_reason: "leader_alive".to_string(),
                    voter_term: self.current_term(),
                    voter_watermark: required_lsn,
                    voted_for: String::new(),
                    voter_id: self.config.node_id.clone(),
                };
            }
        }

        let vote_req = if req.dry_run {
            VoteRequest::probe(req.candidate_id.clone(), req.term, req.last_log_lsn)
        } else {
            VoteRequest::real(req.candidate_id.clone(), req.term, req.last_log_lsn)
        };

        let decision = match &self.profile {
            SupervisorProfileInner::Data { voter, .. } => voter.consider(&vote_req, required_lsn),
            SupervisorProfileInner::Witness { witness, .. } => {
                witness.consider_vote(&vote_req, required_lsn)
            }
        };

        match decision {
            Ok(VoteDecision::Granted) => {
                if !req.dry_run {
                    let _ = self.adopt_term(req.term);
                    // Granting a real vote resets our own election timer so we
                    // don't immediately disrupt the candidate we just backed.
                    let mut tracker = self.tracker.lock();
                    tracker.last_leader_contact = Instant::now();
                    if let Some(mut last) = ballot {
                        *last = Some((req.term, tracker.last_leader_contact));
                        tracker.is_control_leader = false;
                        tracker.clear_leader_control_sync();
                    }
                }
                SupervisorVoteReply {
                    granted: true,
                    refusal_reason: String::new(),
                    voter_term: self.current_term(),
                    voter_watermark: watermark,
                    voted_for: if req.dry_run {
                        String::new()
                    } else {
                        req.candidate_id
                    },
                    voter_id: self.config.node_id.clone(),
                }
            }
            Ok(VoteDecision::Refused(reason)) => {
                let (reason_str, voted_for) = match reason {
                    RefusalReason::WatermarkNotCovered { .. } => {
                        ("watermark_not_covered".to_string(), String::new())
                    }
                    RefusalReason::AlreadyVoted { voted_for, .. } => {
                        ("already_voted".to_string(), voted_for)
                    }
                    RefusalReason::StaleTerm { .. } => ("stale_term".to_string(), String::new()),
                };
                SupervisorVoteReply {
                    granted: false,
                    refusal_reason: reason_str,
                    voter_term: self.current_term(),
                    voter_watermark: watermark,
                    voted_for,
                    voter_id: self.config.node_id.clone(),
                }
            }
            Err(err) => {
                tracing::error!(
                    target: "reddb::replication::supervisor",
                    error = %err,
                    "durable last-vote persistence failed; failing closed"
                );
                SupervisorVoteReply {
                    granted: false,
                    refusal_reason: format!("store_error: {err}"),
                    voter_term: self.current_term(),
                    voter_watermark: watermark,
                    voted_for: String::new(),
                    voter_id: self.config.node_id.clone(),
                }
            }
        }
    }

    /// Handle inbound `RedDbSupervisor::Heartbeat` from a leader.
    pub fn handle_heartbeat(&self, req: SupervisorHeartbeatRequest) -> SupervisorHeartbeatReply {
        // A late heartbeat cannot replace the log between the voter's
        // freshness check and the durable term change.
        let managed =
            self.inventory_id.is_some() && self.config.mode == SupervisorMode::ShardedCluster;
        let ballot = managed.then(|| self.managed_ballot.lock());
        let local_term = self.current_term();
        let local_applied = self.heartbeat_applied_lsn();

        let (local_commit_index, local_last_index, _) =
            self.control_log().summary().unwrap_or((0, 0, 0));
        let entries = &req.control_plane_entries;
        let req_entries_empty = entries.is_empty();
        let is_full_prefix = entries.first().is_some_and(|e| e.index == 1);
        let malformed_entries = entries.first().is_some_and(|first| {
            first.index == 0
                || entries.iter().enumerate().any(|(i, e)| {
                    e.index != first.index.saturating_add(i as u64)
                        || u8::try_from(e.kind)
                            .ok()
                            .and_then(|kind| DurableControlPlaneKind::from_u8(kind).ok())
                            .is_none()
                })
        });
        let has_gap = entries
            .first()
            .is_some_and(|first| first.index > local_last_index.saturating_add(1));
        let synced_with_leader = {
            let tracker = self.tracker.lock();
            tracker
                .synced_control_leader
                .as_ref()
                .is_some_and(|(id, t)| id == &req.leader_id && *t == req.term)
        };
        let committed_floor = self
            .cached_control_plane_commit_index()
            .max(local_commit_index);
        let behind = if malformed_entries || has_gap {
            true
        } else if managed {
            if is_full_prefix {
                (entries.len() as u64) < committed_floor
            } else if req_entries_empty {
                // Empty delta heartbeat is safe in managed mode only when the
                // log is empty OR this leader has already proven its full
                // control-plane prefix in this exact term.
                committed_floor > 0 && !synced_with_leader
            } else {
                // Delta suffix (first.index > 1): requires prior full-prefix
                // sync with this leader in this term AND coverage of committed_floor.
                !synced_with_leader
                    || entries.last().map(|e| e.index).unwrap_or(0) < committed_floor
            }
        } else {
            false
        };
        if req.term < local_term || !self.is_authorized_heartbeat_leader(&req.leader_id) || behind {
            let (known_leader_id, known_leader_addr) = {
                let tracker = self.tracker.lock();
                (
                    tracker.leader_id.clone().unwrap_or_default(),
                    tracker.leader_addr.clone().unwrap_or_default(),
                )
            };
            return SupervisorHeartbeatReply {
                accepted: false,
                peer_term: local_term,
                peer_applied_lsn: local_applied,
                peer_watermark: self.heartbeat_watermark(),
                peer_control_plane_last_index: local_last_index,
                peer_id: self.config.node_id.clone(),
                known_leader_id,
                known_leader_addr,
                ..Default::default()
            };
        }

        // Adopt newer term durably before updating leader tracking or applying entries.
        let _ = self.adopt_term(req.term);
        let new_watermark = self.advance_watermark(req.commit_watermark);

        // Replicate control-plane log entries durably (idempotent).
        // Steady-state empty heartbeats with no commit advance perform ZERO disk I/O.
        let (cp_last_index, cp_ok) = if req.control_plane_entries.is_empty()
            && req.control_plane_commit_index <= local_commit_index
        {
            self.cached_cp_commit_index
                .fetch_max(local_commit_index, Ordering::AcqRel);
            (local_last_index, true)
        } else if req.control_plane_entries.is_empty() {
            match self
                .control_log()
                .advance_commit_index(req.control_plane_commit_index)
            {
                Ok(new_commit) => {
                    self.cached_cp_commit_index
                        .fetch_max(new_commit, Ordering::AcqRel);
                    self.sync_voter_config_from_log();
                    (
                        self.control_log().last_index().unwrap_or(local_last_index),
                        true,
                    )
                }
                Err(err) if ballot.is_some() => {
                    tracing::warn!(target: "reddb::replication::supervisor", %err,
                        "declined heartbeat with incompatible control log");
                    return SupervisorHeartbeatReply {
                        peer_term: self.current_term(),
                        peer_id: self.config.node_id.clone(),
                        ..Default::default()
                    };
                }
                Err(_) => (0, false),
            }
        } else {
            let mut cp_entries = Vec::with_capacity(req.control_plane_entries.len());
            for raw in req.control_plane_entries {
                if let Ok(kind_u8) = u8::try_from(raw.kind) {
                    if let Ok(kind) = DurableControlPlaneKind::from_u8(kind_u8) {
                        cp_entries.push(DurableControlPlaneEntry {
                            index: raw.index,
                            term: raw.term,
                            kind,
                            payload: raw.payload,
                        });
                    }
                }
            }
            match self
                .control_log()
                .replicate_entries(&cp_entries, req.control_plane_commit_index)
            {
                Ok(state) => {
                    self.cached_cp_commit_index
                        .fetch_max(state.commit_index, Ordering::AcqRel);
                    self.sync_voter_config_from_state(&state, false);
                    (state.last_index(), true)
                }
                Err(err) if ballot.is_some() => {
                    tracing::warn!(target: "reddb::replication::supervisor", %err,
                        "declined heartbeat with incompatible control log");
                    return SupervisorHeartbeatReply {
                        peer_term: self.current_term(),
                        peer_id: self.config.node_id.clone(),
                        ..Default::default()
                    };
                }
                Err(_) => (0, false),
            }
        };
        drop(ballot);

        // Materialize newly committed cluster catalog updates immediately.
        let peer_range_watermarks = if let Some(coord) = self.cluster_coordinator() {
            // Replication just refreshed the cached commit index. No second
            // disk read or JSON decode when the catalog is already current.
            coord.sync_from_supervisor_log();
            coord.local_range_watermarks_proto()
        } else {
            Vec::new()
        };

        // Catalog publication may outlive this term. Never restore the old
        // leader's lease after a concurrent vote.
        let _ballot = managed.then(|| self.managed_ballot.lock());
        if managed && self.current_term() != req.term {
            return SupervisorHeartbeatReply {
                peer_term: self.current_term(),
                peer_id: self.config.node_id.clone(),
                ..Default::default()
            };
        }
        // Update leader contact & lease tracking.
        // If this commit heartbeat just finalized removal of `req.leader_id`
        // from the committed voter config (Raft §6 step-down), clear leader
        // tracking so the new voter set elects a replacement promptly without
        // blocking pre-votes behind `leader_alive`.
        let leader_excluded_committed = !req.leader_id.is_empty()
            && self.voter_machine.lock().is_some()
            && !self.is_voter(&req.leader_id)
            && !self
                .voter_last_committed
                .lock()
                .as_ref()
                .is_some_and(|cfg| cfg.is_electable_leader(&req.leader_id));
        let now = Instant::now();
        {
            let mut tracker = self.tracker.lock();
            if leader_excluded_committed {
                if tracker.leader_id.as_deref() == Some(req.leader_id.as_str()) {
                    tracker.leader_id = None;
                    tracker.leader_addr = None;
                }
                tracker.synced_control_leader = None;
            } else {
                tracker.last_leader_contact = now;
                if !req.leader_id.is_empty() {
                    if req.leader_id != self.config.node_id {
                        tracker.is_control_leader = false;
                        tracker.clear_leader_control_sync();
                    }
                    tracker.leader_id = Some(req.leader_id.clone());
                    if cp_ok
                        && (is_full_prefix
                            || (req_entries_empty && local_last_index == 0)
                            || synced_with_leader)
                    {
                        tracker.synced_control_leader = Some((req.leader_id.clone(), req.term));
                    }
                }
                if !req.leader_addr.is_empty() {
                    tracker.leader_addr = Some(req.leader_addr.clone());
                }
            }
            if req.lease_duration_ms > 0 {
                let deadline = now + Duration::from_millis(req.lease_duration_ms);
                tracker.lease_deadline = Some(deadline);
                if self.config.mode == SupervisorMode::ShardedCluster {
                    // The leader counts this node's silence from the last answer
                    // that it got, so the right to write starts when this node
                    // sent that answer. The leader returns the answer's number,
                    // and only this node's clock gives it a time. An age from
                    // the leader would be too young in a heartbeat that the
                    // network held back until another node owned the ranges.
                    let from = match req.lease_clock_ms {
                        Some(clock_ms) => lease_clock_instant(clock_ms),
                        None => Some(now),
                    };
                    let deadline = from.map(|t| t + Duration::from_millis(req.lease_duration_ms));
                    tracker.cluster_lease_deadline = tracker.cluster_lease_deadline.max(deadline);
                }
            }
        }

        // On PrimaryReplica data nodes: auto-demote a stale primary OR
        // auto-repoint a surviving replica without restart. ShardedCluster
        // members remain active multi-writers for their owned ranges.
        if self.config.mode == SupervisorMode::PrimaryReplica {
            if let SupervisorProfileInner::Data { runtime, .. } = &self.profile {
                if !req.leader_addr.is_empty() && req.leader_id != self.config.node_id {
                    match runtime.replication_role() {
                        ReplicationRole::Primary => {
                            if req.term > local_term {
                                tracing::warn!(
                                    target: "reddb::replication::supervisor",
                                    old_term = local_term,
                                    new_term = req.term,
                                    new_leader = %req.leader_id,
                                    new_leader_addr = %req.leader_addr,
                                    "heartbeat from higher-term leader received on primary; auto-demoting in-process"
                                );
                                let _ = runtime.demote_to_replica_in_process(
                                    req.leader_addr.clone(),
                                    req.term,
                                );
                            }
                        }
                        ReplicationRole::Replica { primary_addr } => {
                            if primary_addr != req.leader_addr {
                                let _ = runtime.repoint_replica_primary(req.leader_addr.clone());
                            }
                        }
                        ReplicationRole::Standalone => {}
                    }
                }
            }
        }

        SupervisorHeartbeatReply {
            accepted: true,
            peer_term: self.current_term(),
            peer_applied_lsn: self.heartbeat_applied_lsn(),
            peer_watermark: new_watermark,
            peer_control_plane_last_index: cp_last_index,
            peer_id: self.config.node_id.clone(),
            known_leader_id: req.leader_id,
            known_leader_addr: req.leader_addr,
            peer_range_watermarks,
            lease_clock_ms: lease_clock_ms(),
        }
    }

    /// Handle inbound `RedDbSupervisor::ExchangeSignals` (ADR 0073 closed signal vocabulary).
    pub fn handle_exchange_signals(&self, frame: SupervisorSignalFrame) -> SupervisorSignalReply {
        let mut decoded = Vec::with_capacity(frame.messages.len());
        for msg in &frame.messages {
            let Some(parsed) = decode_signal_message(msg) else {
                return SupervisorSignalReply {
                    accepted: false,
                    received_count: 0,
                    reject_reason: format!("unsupported signal message kind {}", msg.kind),
                };
            };
            decoded.push(ReceivedSignal {
                from: frame.from_member.clone(),
                to: if frame.to_member.is_empty() {
                    self.config.node_id.clone()
                } else {
                    frame.to_member.clone()
                },
                message: parsed,
            });
        }
        let count = decoded.len() as u64;
        let mut tracker = self.tracker.lock();
        for signal in decoded {
            if tracker.received_signals.len() >= MAX_RECEIVED_SIGNALS {
                tracker.received_signals.pop_front();
            }
            tracker.received_signals.push_back(signal);
        }
        SupervisorSignalReply {
            accepted: true,
            received_count: count,
            reject_reason: String::new(),
        }
    }

    /// Leader-only control-plane log proposal with quorum replication (ADR 0052).
    pub async fn handle_propose_control_plane_entry(
        self: &Arc<Self>,
        req: SupervisorControlPlaneProposal,
    ) -> SupervisorControlPlaneReply {
        let SupervisorProfileInner::Data { .. } = &self.profile else {
            let tracker = self.tracker.lock();
            return SupervisorControlPlaneReply {
                committed: false,
                index: 0,
                term: self.current_term(),
                error: "witness nodes cannot lead control-plane proposals".into(),
                leader_id: tracker.leader_id.clone().unwrap_or_default(),
                leader_addr: tracker.leader_addr.clone().unwrap_or_default(),
            };
        };

        if !self.is_control_leader() {
            let tracker = self.tracker.lock();
            return SupervisorControlPlaneReply {
                committed: false,
                index: 0,
                term: self.current_term(),
                error: "not leader".into(),
                leader_id: tracker.leader_id.clone().unwrap_or_default(),
                leader_addr: tracker.leader_addr.clone().unwrap_or_default(),
            };
        }

        let kind = match u8::try_from(req.kind)
            .ok()
            .and_then(|v| DurableControlPlaneKind::from_u8(v).ok())
        {
            Some(k) => k,
            None => {
                return SupervisorControlPlaneReply {
                    committed: false,
                    index: 0,
                    term: self.current_term(),
                    error: format!("invalid control-plane entry kind {}", req.kind),
                    leader_id: self.config.node_id.clone(),
                    leader_addr: self.config.advertise_addr.clone(),
                };
            }
        };

        if kind == DurableControlPlaneKind::MembershipChange {
            return self.handle_propose_membership_change(req.payload).await;
        }

        let coordinator = self.cluster_coordinator();
        let started = Instant::now();
        let placement = match (kind, coordinator.as_ref()) {
            (DurableControlPlaneKind::OwnershipTransition, Some(coord)) => {
                match coord.guard_placement_proposal(&req.payload).await {
                    Ok(guard) if guard.is_none() || self.is_control_leader() => guard,
                    outcome => {
                        return SupervisorControlPlaneReply {
                            term: self.current_term(),
                            error: outcome.err().unwrap_or_else(|| "not leader".into()),
                            leader_id: self.leader_id().unwrap_or_default(),
                            leader_addr: self.leader_addr().unwrap_or_default(),
                            ..Default::default()
                        };
                    }
                }
            }
            _ => None,
        };
        let term = self.current_term();
        let entry = match self.control_log().append(term, kind, req.payload) {
            Ok(e) => e,
            Err(err) => {
                return SupervisorControlPlaneReply {
                    committed: false,
                    index: 0,
                    term,
                    error: format!("persist control-plane entry: {err}"),
                    leader_id: self.config.node_id.clone(),
                    leader_addr: self.config.advertise_addr.clone(),
                };
            }
        };

        // Replicate immediately via heartbeat round(s) and verify quorum.
        // Retry up to 3 rounds to absorb transient peer disk-fsync spikes without
        // failing DDL/membership proposals unnecessarily.
        let mut acked_ids = BTreeSet::new();
        for attempt in 0..3 {
            acked_ids = self.broadcast_heartbeat(Some(&entry), false).await;
            if self.has_voter_quorum(&acked_ids) {
                break;
            }
            if attempt < 2 {
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        }
        if self.has_voter_quorum(&acked_ids)
            && self.current_term() == term
            && self.is_control_leader()
        {
            let state = match self.control_log().commit_entry(&entry) {
                Ok(state) => state,
                Err(err) => {
                    return SupervisorControlPlaneReply {
                        index: entry.index,
                        term,
                        error: format!("persist control-plane commit: {err}"),
                        ..Default::default()
                    };
                }
            };
            self.cached_cp_commit_index
                .fetch_max(state.commit_index, Ordering::AcqRel);
            if let Some(coord) = self.cluster_coordinator() {
                coord.apply_committed_entries(state.commit_index, &state.entries);
            }
            // Backfills can now reserve unrelated ranges against the committed
            // catalog while the new index is being announced to followers.
            drop(placement);
            let committed = started.elapsed();
            // Send one follow-up heartbeat so followers observe the committed index promptly.
            let _ = self.broadcast_heartbeat_once().await;
            tracing::debug!(
                target: "reddb::replication::supervisor",
                index = entry.index,
                commit_ms = committed.as_millis() as u64,
                notify_ms = started.elapsed().saturating_sub(committed).as_millis() as u64,
                "control plane publication finished"
            );
            SupervisorControlPlaneReply {
                committed: true,
                index: entry.index,
                term,
                error: String::new(),
                leader_id: self.config.node_id.clone(),
                leader_addr: self.config.advertise_addr.clone(),
            }
        } else {
            let needed = quorum_threshold(&self.voting_members());
            SupervisorControlPlaneReply {
                committed: false,
                index: entry.index,
                term,
                error: if !self.has_voter_quorum(&acked_ids) {
                    format!(
                        "quorum unavailable (acks={} needed={needed})",
                        acked_ids.len()
                    )
                } else {
                    "leadership changed during control-plane proposal".into()
                },
                leader_id: self.config.node_id.clone(),
                leader_addr: self.config.advertise_addr.clone(),
            }
        }
    }

    async fn handle_propose_membership_change(
        self: &Arc<Self>,
        payload: Vec<u8>,
    ) -> SupervisorControlPlaneReply {
        let make_err = |index: u64, term: u64, error: String| SupervisorControlPlaneReply {
            committed: false,
            index,
            term,
            error,
            leader_id: self
                .leader_id()
                .unwrap_or_else(|| self.config.node_id.clone()),
            leader_addr: self
                .leader_addr()
                .unwrap_or_else(|| self.config.advertise_addr.clone()),
        };

        if self.inventory_id.is_some() {
            return make_err(
                0,
                self.current_term(),
                "managed inventory clusters do not support dynamic voter reconfiguration".into(),
            );
        }

        let Ok(_reconfig_guard) = self.voter_reconfig_lock.try_lock() else {
            let (config_index, committed_index, phase) = self
                .voter_machine
                .lock()
                .as_ref()
                .map(|m| (m.config_index(), m.committed_index(), m.phase()))
                .unwrap_or((0, 0, VoterReconfigPhase::JointPendingCommit));
            let err = VoterReconfigError::ConcurrentReconfigInFlight {
                config_index,
                committed_index,
                phase,
            };
            return make_err(0, self.current_term(), format_voter_reconfig_error(&err));
        };

        if !self.is_control_leader() {
            return make_err(0, self.current_term(), "not leader".into());
        }

        let log_entry: VoterReconfigLogEntry = match serde_json::from_slice(&payload) {
            Ok(entry) => entry,
            Err(err) => {
                return make_err(
                    0,
                    self.current_term(),
                    format!("invalid MembershipChange payload: {err}"),
                );
            }
        };

        if let Err(err) = log_entry.config.verify_quorum_intersection() {
            return make_err(0, self.current_term(), format_voter_reconfig_error(&err));
        }

        // Snapshot committed baseline and verify single-in-flight + learner catch-up
        // BEFORE appending to the durable control-plane log.
        let (prev_committed_cfg, prev_committed_idx, prev_policy, prev_peer_addrs) = {
            let machine_guard = self.voter_machine.lock();
            if let Some(m) = machine_guard.as_ref() {
                if m.committed_index() < m.config_index() {
                    let err = VoterReconfigError::ConcurrentReconfigInFlight {
                        config_index: m.config_index(),
                        committed_index: m.committed_index(),
                        phase: m.phase(),
                    };
                    return make_err(0, self.current_term(), format_voter_reconfig_error(&err));
                }
                (
                    m.active_config().clone(),
                    m.committed_index(),
                    *self.voter_policy.lock(),
                    self.voter_peer_addrs.lock().clone(),
                )
            } else {
                let baseline = match &log_entry.config {
                    VoterConfig::Joint { old_voters, .. } => {
                        VoterConfig::Single(old_voters.clone())
                    }
                    VoterConfig::Single(_) => match self.bootstrap_voter_config(&log_entry) {
                        Ok(cfg) => cfg,
                        Err(err) => {
                            return make_err(
                                0,
                                self.current_term(),
                                format_voter_reconfig_error(&err),
                            );
                        }
                    },
                };
                (baseline, 0, log_entry.policy, BTreeMap::new())
            }
        };

        // Defense-in-depth learner catch-up gate on the leader for any newly
        // promoted voter IDs.
        let prev_active_ids = prev_committed_cfg.active_voter_ids();
        let next_active_ids = log_entry.config.active_voter_ids();
        let commit_idx = self.control_plane_commit_index();
        for promoted_id in next_active_ids.difference(&prev_active_ids) {
            if promoted_id == &self.config.node_id {
                continue;
            }
            if !self
                .peer_control_match_index(promoted_id)
                .is_some_and(|matched| matched >= commit_idx)
            {
                let err = VoterReconfigError::LearnerNotCaughtUp {
                    node_id: promoted_id.clone(),
                };
                return make_err(0, self.current_term(), format_voter_reconfig_error(&err));
            }
        }

        // Dry-run transition validation before touching the durable log.
        if let Err(err) = stage_voter_transition(
            self.node_id(),
            &prev_committed_cfg,
            prev_committed_idx,
            &log_entry,
        ) {
            return make_err(0, self.current_term(), format_voter_reconfig_error(&err));
        }

        let term = self.current_term();
        let entry = match self.control_log().append(
            term,
            DurableControlPlaneKind::MembershipChange,
            payload,
        ) {
            Ok(e) => e,
            Err(err) => {
                return make_err(0, term, format!("persist control-plane entry: {err}"));
            }
        };

        // Raft §6: activate uncommitted config immediately using `entry.index - 1`
        // as base so `staged.config_index() == entry.index` and `current_leader`
        // is preserved for `leader_step_down` detection on commit.
        let base_idx = entry.index.saturating_sub(1);
        let staged =
            match stage_voter_transition(self.node_id(), &prev_committed_cfg, base_idx, &log_entry)
            {
                Ok(m) => m,
                Err(err) => {
                    return make_err(entry.index, term, format_voter_reconfig_error(&err));
                }
            };
        assert_eq!(
            staged.config_index(),
            entry.index,
            "invariant: staged voter config_index must match appended log index"
        );

        let mut merged_peer_addrs = prev_peer_addrs.clone();
        for (id, addr) in &log_entry.peer_addrs {
            if !addr.is_empty() {
                merged_peer_addrs.insert(id.clone(), addr.clone());
            }
        }
        {
            *self.voter_machine.lock() = Some(staged);
            *self.voter_last_committed.lock() = Some(prev_committed_cfg.clone());
            *self.voter_peer_addrs.lock() = merged_peer_addrs.clone();
        }
        self.sync_dynamic_peers_from_voter_addrs(&log_entry.config, &merged_peer_addrs);

        // Replicate until quorum of the newly active configuration (including
        // BOTH C_old and C_new majorities during Joint Consensus).
        let mut acked_ids = BTreeSet::new();
        for attempt in 0..5 {
            acked_ids = self.broadcast_heartbeat(Some(&entry), false).await;
            if self.has_voter_quorum(&acked_ids)
                || self.current_term() != term
                || !self.is_control_leader()
            {
                break;
            }
            if attempt < 4 {
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        }

        if self.has_voter_quorum(&acked_ids)
            && self.current_term() == term
            && self.is_control_leader()
        {
            let state = match self.control_log().commit_entry(&entry) {
                Ok(state) => state,
                Err(err) => {
                    self.rollback_failed_membership_change(
                        &prev_committed_cfg,
                        prev_committed_idx,
                        prev_policy,
                        prev_peer_addrs,
                    );
                    return make_err(
                        entry.index,
                        term,
                        format!("persist control-plane commit: {err}"),
                    );
                }
            };
            self.cached_cp_commit_index
                .fetch_max(state.commit_index, Ordering::AcqRel);

            let (commit_phase, should_step_down) = {
                let mut guard = self.voter_machine.lock();
                let Some(machine) = guard.as_mut() else {
                    return make_err(
                        entry.index,
                        term,
                        "voter state machine unexpectedly absent at commit".into(),
                    );
                };
                match machine.commit_config(entry.index, &acked_ids) {
                    Ok(outcome) => {
                        *self.voter_last_committed.lock() = Some(machine.active_config().clone());
                        *self.voter_policy.lock() = log_entry.policy;
                        self.voter_entry_term.store(term, Ordering::Release);
                        (outcome.phase, outcome.leader_step_down.is_some())
                    }
                    Err(err) => {
                        let _ = machine.rollback_uncommitted();
                        drop(guard);
                        self.rollback_failed_membership_change(
                            &prev_committed_cfg,
                            prev_committed_idx,
                            prev_policy,
                            prev_peer_addrs,
                        );
                        return make_err(entry.index, term, format_voter_reconfig_error(&err));
                    }
                }
            };

            if commit_phase == VoterReconfigPhase::Stable {
                self.auto_finalize_joint_pending
                    .store(false, Ordering::Release);
            }
            if let Some(coord) = self.cluster_coordinator() {
                coord.apply_committed_entries(state.commit_index, &state.entries);
            }

            // Broadcast commit heartbeat once so followers advance commit_index
            // (and if stepping down, C_new learns commit_index before we demote).
            let _ = self.broadcast_heartbeat_once().await;

            if should_step_down {
                tracing::info!(
                    target: "reddb::replication::supervisor",
                    node_id = %self.config.node_id,
                    commit_index = entry.index,
                    term,
                    "control leader excluded from committed voter config; stepping down cleanly"
                );
                let mut tracker = self.tracker.lock();
                tracker.is_control_leader = false;
                tracker.leader_id = None;
                tracker.leader_addr = None;
                tracker.clear_leader_control_sync();
            }

            SupervisorControlPlaneReply {
                committed: true,
                index: entry.index,
                term,
                error: String::new(),
                leader_id: self.config.node_id.clone(),
                leader_addr: self.config.advertise_addr.clone(),
            }
        } else {
            self.rollback_failed_membership_change(
                &prev_committed_cfg,
                prev_committed_idx,
                prev_policy,
                prev_peer_addrs,
            );
            let error = if !self.has_voter_quorum(&acked_ids) {
                format!(
                    "quorum unavailable for voter reconfiguration (acks={})",
                    acked_ids.len()
                )
            } else {
                "leadership changed during voter reconfiguration".into()
            };
            make_err(entry.index, term, error)
        }
    }

    fn rollback_failed_membership_change(
        &self,
        prev_committed_cfg: &VoterConfig,
        prev_committed_idx: u64,
        prev_policy: VoterReconfigPolicy,
        prev_peer_addrs: BTreeMap<String, String>,
    ) {
        let mut guard = self.voter_machine.lock();
        if let Some(machine) = guard.as_mut() {
            if machine.committed_index() < machine.config_index() {
                let _ = machine.rollback_uncommitted();
            }
            if let Ok(restored) = VoterReconfigMachine::recover_from_durable_state(
                prev_committed_cfg.clone(),
                prev_committed_idx,
                None,
                prev_policy,
            ) {
                *machine = restored;
            }
        }
        *self.voter_last_committed.lock() = Some(prev_committed_cfg.clone());
        *self.voter_policy.lock() = prev_policy;
        *self.voter_peer_addrs.lock() = prev_peer_addrs;
    }

    fn has_uncommitted_voter_config(&self) -> bool {
        if self.inventory_id.is_some() {
            return false;
        }
        self.voter_machine
            .lock()
            .as_ref()
            .is_some_and(|m| m.committed_index() < m.config_index())
    }

    async fn try_commit_pending_voter_config(self: &Arc<Self>, round_term: u64) {
        let Ok(state) = self.control_log().load_state() else {
            return;
        };
        let Some(last_entry) = state.entries.last().cloned() else {
            return;
        };
        if last_entry.index <= state.commit_index || last_entry.term != round_term {
            return;
        }
        let acked_ids = self.broadcast_heartbeat(Some(&last_entry), false).await;
        if self.has_voter_quorum(&acked_ids)
            && self.current_term() == round_term
            && self.is_control_leader()
        {
            if let Ok(committed) = self.control_log().commit_entry(&last_entry) {
                self.cached_cp_commit_index
                    .fetch_max(committed.commit_index, Ordering::AcqRel);
                self.sync_voter_config_from_state(&committed, false);
                if let Some(coord) = self.cluster_coordinator() {
                    coord.apply_committed_entries(committed.commit_index, &committed.entries);
                }
                let _ = self.broadcast_heartbeat_once().await;
            }
        }
    }

    fn should_auto_finalize_joint(&self) -> bool {
        if self.inventory_id.is_some() || !self.is_control_leader() {
            return false;
        }
        let guard = self.voter_machine.lock();
        let Some(machine) = guard.as_ref() else {
            return false;
        };
        if machine.phase() != VoterReconfigPhase::JointCommitted {
            return false;
        }
        let entry_term = self.voter_entry_term.load(Ordering::Acquire);
        self.auto_finalize_joint_pending.load(Ordering::Acquire)
            || (entry_term > 0 && self.current_term() > entry_term)
    }

    async fn auto_finalize_joint_config(self: &Arc<Self>) {
        let finalize_entry = {
            let guard = self.voter_machine.lock();
            let Some(machine) = guard.as_ref() else {
                return;
            };
            if machine.phase() != VoterReconfigPhase::JointCommitted {
                self.auto_finalize_joint_pending
                    .store(false, Ordering::Release);
                return;
            }
            let mut staged = machine.clone();
            let Ok(outcome) = staged.finalize_joint_to_new() else {
                return;
            };
            let peer_addrs = self.voter_peer_addrs.lock().clone();
            let policy = *self.voter_policy.lock();
            VoterReconfigLogEntry {
                config: outcome.active_config,
                phase: outcome.phase,
                policy,
                peer_addrs,
            }
        };
        let Ok(payload) = serde_json::to_vec(&finalize_entry) else {
            return;
        };
        let reply = self
            .handle_propose_control_plane_entry(SupervisorControlPlaneProposal {
                kind: u32::from(DurableControlPlaneKind::MembershipChange.as_u8()),
                payload,
            })
            .await;
        if reply.committed {
            self.auto_finalize_joint_pending
                .store(false, Ordering::Release);
            tracing::info!(
                target: "reddb::replication::supervisor",
                node_id = %self.config.node_id,
                index = reply.index,
                term = reply.term,
                "auto-finalized committed joint voter configuration to C_new"
            );
        } else {
            tracing::warn!(
                target: "reddb::replication::supervisor",
                node_id = %self.config.node_id,
                error = %reply.error,
                "auto-finalization of joint voter configuration deferred for retry"
            );
        }
    }

    /// Planned zero-downtime leadership handover (`CoordinatedSwitchover`).
    ///
    /// * Called on the **Primary**: waits up to `timeout_ms` for `target_node_id`
    ///   to catch up to `primary.current_logical_lsn()`, demotes self in-process
    ///   to Replica pointing at `target_addr`, and invokes `CoordinatedSwitchover`
    ///   on the target so it promotes immediately at `term + 1`.
    /// * Called on the **Target Replica** (when `target_node_id == self.node_id`):
    ///   runs an immediate election round at `term + 1` and promotes in-process!
    pub async fn handle_coordinated_switchover(
        self: &Arc<Self>,
        req: SupervisorSwitchoverRequest,
    ) -> SupervisorSwitchoverReply {
        let SupervisorProfileInner::Data { runtime, .. } = &self.profile else {
            return SupervisorSwitchoverReply {
                ok: false,
                new_term: self.current_term(),
                new_leader_id: String::new(),
                new_leader_addr: String::new(),
                error: "witness nodes cannot participate as switchover primary/target".into(),
            };
        };

        let timeout = Duration::from_millis(req.timeout_ms.clamp(200, 30_000));
        let target_addr = if !req.target_addr.is_empty() {
            normalize_endpoint_addr(&req.target_addr)
        } else {
            self.config
                .peers
                .iter()
                .find(|p| p.id == req.target_node_id)
                .map(|p| p.addr.clone())
                .unwrap_or_default()
        };

        // Case A: this node IS the target replica asked to take over immediately.
        if req.target_node_id == self.config.node_id
            && matches!(runtime.replication_role(), ReplicationRole::Replica { .. })
        {
            match self.run_election_round().await {
                ElectionOutcome::Elected { term, .. } => {
                    let _ = self.broadcast_heartbeat_once().await;
                    return SupervisorSwitchoverReply {
                        ok: true,
                        new_term: term,
                        new_leader_id: self.config.node_id.clone(),
                        new_leader_addr: self.config.advertise_addr.clone(),
                        error: String::new(),
                    };
                }
                other => {
                    return SupervisorSwitchoverReply {
                        ok: false,
                        new_term: self.current_term(),
                        new_leader_id: String::new(),
                        new_leader_addr: String::new(),
                        error: format!("switchover target election failed: {other:?}"),
                    };
                }
            }
        }

        // Case B: this node is the current Primary handing off to `target_node_id`.
        if !matches!(runtime.replication_role(), ReplicationRole::Primary) {
            return SupervisorSwitchoverReply {
                ok: false,
                new_term: self.current_term(),
                new_leader_id: String::new(),
                new_leader_addr: String::new(),
                error: "coordinated switchover must target either the current primary or the target replica".into(),
            };
        }
        if target_addr.is_empty() {
            return SupervisorSwitchoverReply {
                ok: false,
                new_term: self.current_term(),
                new_leader_id: String::new(),
                new_leader_addr: String::new(),
                error: format!("unknown switchover target `{}`", req.target_node_id),
            };
        }

        // 1. Freeze new public writes on the current primary before draining
        //    the final LSN to the target replica so zero writes slip through.
        runtime.fence_supervisor_lease_loss();
        let target_lsn = runtime
            .primary_replication()
            .map(|p| p.current_logical_lsn())
            .unwrap_or(0);
        let deadline = Instant::now() + timeout;
        if target_lsn > 0 {
            if let Some(primary) = runtime.primary_replication() {
                while Instant::now() < deadline {
                    let caught_up = primary
                        .replica_snapshots()
                        .iter()
                        .any(|s| s.last_durable_lsn.max(s.last_acked_lsn) >= target_lsn);
                    if caught_up {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            }
        }

        // 2. Demote self cleanly in-process BEFORE asking target to promote,
        //    and clear local leader tracking so we immediately back the target
        //    replica's Pre-Vote / Vote during the planned handover.
        let current_term = self.current_term();
        if let Err(err) = runtime.demote_to_replica_in_process(target_addr.clone(), current_term) {
            return SupervisorSwitchoverReply {
                ok: false,
                new_term: current_term,
                new_leader_id: String::new(),
                new_leader_addr: String::new(),
                error: format!("primary demotion failed during switchover: {err}"),
            };
        }
        {
            let mut tracker = self.tracker.lock();
            tracker.leader_id = None;
            tracker.lease_deadline = None;
        }

        // 3. Instruct target replica to run election and take over immediately.
        let rpc_res = self
            .send_switchover_rpc(
                &target_addr,
                SupervisorSwitchoverRequest {
                    target_node_id: req.target_node_id.clone(),
                    target_addr: target_addr.clone(),
                    timeout_ms: timeout.as_millis() as u64,
                },
                timeout,
            )
            .await;

        match rpc_res {
            Ok(reply) => reply,
            Err(err) => SupervisorSwitchoverReply {
                ok: false,
                new_term: self.current_term(),
                new_leader_id: String::new(),
                new_leader_addr: String::new(),
                error: format!("target switchover RPC failed: {err}"),
            },
        }
    }

    pub fn handle_status(&self) -> SupervisorStatusReply {
        let (leader_id, leader_addr, peers_reachable) = {
            let tracker = self.tracker.lock();
            (
                tracker.leader_id.clone().unwrap_or_default(),
                tracker.leader_addr.clone().unwrap_or_default(),
                tracker.peers_reachable,
            )
        };
        let (profile_str, role_str, lease_remaining_ms, lease_valid) = match &self.profile {
            SupervisorProfileInner::Data { runtime, .. } => {
                let role = match runtime.replication_role() {
                    ReplicationRole::Primary => "primary",
                    ReplicationRole::Replica { .. } => "replica",
                    ReplicationRole::Standalone => "standalone",
                };
                let rem = runtime.supervisor_lease_remaining_ms();
                let valid = if role == "primary" {
                    if self.config.peers.is_empty() || !self.config.self_fence_on_quorum_loss {
                        !runtime.write_gate().is_read_only()
                    } else {
                        rem > 0 && !runtime.write_gate().is_read_only()
                    }
                } else {
                    false
                };
                ("data", role, rem, valid)
            }
            SupervisorProfileInner::Witness { .. } => ("witness", "witness", 0, false),
        };
        SupervisorStatusReply {
            node_id: self.config.node_id.clone(),
            profile: profile_str.to_string(),
            role: role_str.to_string(),
            term: self.current_term(),
            leader_id,
            leader_addr,
            commit_watermark: self.current_watermark(),
            last_applied_lsn: self.local_applied_lsn(),
            lease_remaining_ms,
            control_plane_commit_index: self.control_plane_commit_index(),
            peers_reachable,
            lease_valid,
            ..Default::default()
        }
    }

    fn local_applied_lsn(&self) -> u64 {
        match &self.profile {
            SupervisorProfileInner::Data { runtime, .. } => runtime.current_durable_logical_lsn(),
            SupervisorProfileInner::Witness { .. } => 0,
        }
    }

    // Reading replication.last_applied_lsn takes the data publication lock.
    // Keep that read off sharded heartbeats, including the commit watermark
    // that falls back to the same cursor. Votes and status still read live state.
    fn standalone_heartbeat_lsn(&self) -> Option<u64> {
        match &self.profile {
            SupervisorProfileInner::Data {
                runtime,
                standalone_heartbeat_lsn: Some(lsn),
                ..
            } if matches!(runtime.replication_role(), ReplicationRole::Standalone) => Some(*lsn),
            _ => None,
        }
    }

    fn heartbeat_applied_lsn(&self) -> u64 {
        self.standalone_heartbeat_lsn()
            .unwrap_or_else(|| self.local_applied_lsn())
    }

    fn heartbeat_watermark(&self) -> u64 {
        match self.standalone_heartbeat_lsn() {
            Some(lsn) => self.tracker.lock().commit_watermark_cache.max(lsn),
            None => self.current_watermark(),
        }
    }

    fn voting_members(&self) -> Vec<Member> {
        if self.inventory_id.is_some() {
            return self
                .config
                .peers
                .iter()
                .map(SupervisorPeer::to_member)
                .collect();
        }
        if let Some(machine) = self.voter_machine.lock().as_ref() {
            let mut by_id: BTreeMap<String, VoterMember> = BTreeMap::new();
            match machine.active_config() {
                VoterConfig::Single(voters) => {
                    for (id, member) in voters {
                        if member.is_active_voter() {
                            by_id.insert(id.clone(), member.clone());
                        }
                    }
                }
                VoterConfig::Joint {
                    old_voters,
                    new_voters,
                } => {
                    for (id, member) in old_voters.iter().chain(new_voters.iter()) {
                        if member.is_active_voter() {
                            by_id.insert(id.clone(), member.clone());
                        }
                    }
                }
            }
            return by_id
                .values()
                .map(VoterMember::to_election_member)
                .collect();
        }
        let remotes = self.remote_peers();
        let mut members = Vec::with_capacity(remotes.len() + 1);
        let self_member = match self.profile() {
            RuntimeProfile::Data => Member::data_voting(&self.config.node_id),
            RuntimeProfile::Witness => Member::witness(&self.config.node_id),
        };
        members.push(self_member);
        for peer in remotes {
            members.push(peer.to_member());
        }
        members
    }

    /// Spawn the background supervisor loop on a tokio runtime (Data nodes only;
    /// Witness nodes are purely reactive voters and need no background loop).
    pub fn start_background_loop(self: &Arc<Self>, handle: &tokio::runtime::Handle) {
        let _ = self.runtime_handle.set(handle.clone());
        if !self.boots_data_plane()
            || !self.is_electable_voter(self.node_id())
            || self.remote_peers().is_empty()
        {
            return;
        }
        let mut slot = self.loop_handle.lock();
        if slot.is_some() {
            return;
        }
        // Grant initial lease window on primary boot so the primary stays
        // writable during the first heartbeat window before peers respond.
        if let SupervisorProfileInner::Data { runtime, .. } = &self.profile {
            if matches!(runtime.replication_role(), ReplicationRole::Primary)
                && self.config.self_fence_on_quorum_loss
            {
                let initial_deadline =
                    Instant::now() + Duration::from_millis(self.config.lease_safety_margin_ms);
                runtime.renew_supervisor_lease(initial_deadline);
                self.tracker.lock().lease_deadline = Some(initial_deadline);
            }
        }
        let node = Arc::clone(self);
        let join = handle.spawn(async move {
            node.run_supervisor_loop().await;
        });
        *slot = Some(join);
    }

    /// Stop the background supervisor loop cleanly.
    pub fn stop(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.wake.notify_waiters();
        if let Some(handle) = self.loop_handle.lock().take() {
            handle.abort();
        }
        if let Some(coord) = self.cluster_coordinator() {
            coord.clear_mirror_shippers();
            coord.wake_waits_of_stopped_node();
        }
        if let SupervisorProfileInner::Data { runtime, .. } = &self.profile {
            runtime.detach_cluster_coordinator();
        }
    }

    pub fn is_stopped(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    async fn run_supervisor_loop(self: Arc<Self>) {
        let interval = Duration::from_millis(self.config.heartbeat_interval_ms.max(10));
        let mut last_seen_applied_lsn = self.heartbeat_applied_lsn();
        let mut current_election_timeout = self.next_election_timeout();
        let mut retry_after = Instant::now();
        let mut predecessor: Option<(String, Instant, u64)> = None;
        let mut prepared_contact = None;
        let mut preparation: Option<tokio::task::JoinHandle<()>> = None;

        while !self.shutdown.load(Ordering::Acquire) {
            let started = Instant::now();
            let mut tick = interval;
            let SupervisorProfileInner::Data { runtime, .. } = &self.profile else {
                break;
            };
            if self.config.mode == SupervisorMode::ShardedCluster {
                if self.is_control_leader() {
                    let round_term = self.current_term();
                    let acked_ids = self.broadcast_heartbeat(None, false).await;
                    let now = Instant::now();
                    if self.has_voter_quorum(&acked_ids) {
                        if let Some((ref id, contact, baseline_seq)) = predecessor {
                            if self.retain_leader_contact(id, contact, baseline_seq) {
                                predecessor = None;
                            }
                        }
                        let deadline =
                            now + Duration::from_millis(self.config.lease_safety_margin_ms);
                        {
                            let _ballot = self
                                .inventory_id
                                .as_ref()
                                .map(|_| self.managed_ballot.lock());
                            if self.current_term() != round_term || !self.is_control_leader() {
                                continue;
                            }
                            let mut tracker = self.tracker.lock();
                            tracker.lease_deadline = Some(deadline);
                            tracker.cluster_lease_deadline = Some(deadline);
                            tracker.leader_id = Some(self.config.node_id.clone());
                            tracker.leader_addr = Some(self.config.advertise_addr.clone());
                        }
                        // Commit any uncommitted voter config inherited from a
                        // crashed leader and auto-finalize `JointCommitted` ->
                        // `C_new` so a leader crash between Phase 1 and Phase 2
                        // never stalls the cluster in Joint Consensus.
                        if self.has_uncommitted_voter_config() {
                            self.try_commit_pending_voter_config(round_term).await;
                        }
                        if self.should_auto_finalize_joint() {
                            self.auto_finalize_joint_config().await;
                            if !self.is_control_leader() {
                                continue;
                            }
                        }
                        // Check for unreachable data members and trigger automatic
                        // per-range hot-mirror failover.
                        if let Some(coord) = self.cluster_coordinator() {
                            let threshold =
                                Duration::from_millis(coord.config().failover_unreachable_ms);
                            let dead_peers: Vec<String> = {
                                let tracker = self.tracker.lock();
                                self.remote_peers()
                                    .into_iter()
                                    .filter(|p| matches!(p.kind, MemberKind::Data))
                                    .filter(|p| {
                                        tracker
                                            .peer_last_seen
                                            .get(&p.id)
                                            .map(|seen| {
                                                now.saturating_duration_since(*seen) >= threshold
                                            })
                                            .unwrap_or(true)
                                    })
                                    .map(|p| p.id)
                                    .collect()
                            };
                            for dead_id in dead_peers {
                                let _ = coord.failover_unreachable_member(&dead_id).await;
                            }
                            let coord_heal = Arc::clone(&coord);
                            tokio::spawn(async move {
                                coord_heal.reconcile_cluster_health().await;
                            });
                        }
                    }
                } else if self.is_electable_voter(self.node_id()) {
                    predecessor = None;
                    let (election, prepare) = {
                        let tracker = self.tracker.lock();
                        let contact = tracker.last_leader_contact;
                        let remaining = current_election_timeout
                            .saturating_sub(started.saturating_duration_since(contact))
                            .max(retry_after.saturating_duration_since(started));
                        if !remaining.is_zero() {
                            // Polling only on heartbeat ticks collapses nearby campaign slots.
                            tick = tick.min(remaining);
                        }
                        let prepare = !remaining.is_zero()
                            && tracker.leader_id.is_some()
                            && started.saturating_duration_since(contact) >= interval * 2
                            && prepared_contact != Some(contact);
                        (
                            remaining
                                .is_zero()
                                .then(|| (tracker.leader_id.clone(), contact)),
                            prepare.then_some(contact),
                        )
                    };
                    if let Some(contact) = prepare {
                        if self.inventory_id().is_some()
                            && preparation.as_ref().is_none_or(|job| job.is_finished())
                        {
                            prepared_contact = Some(contact);
                            if let Some(coord) = self.cluster_coordinator() {
                                let term = self.current_term();
                                preparation = Some(tokio::task::spawn_blocking(move || {
                                    coord.prepare_election_ranges(term);
                                }));
                            }
                        }
                    }
                    if let Some((previous, contact)) = election {
                        let campaign = Instant::now();
                        let outcome = self.run_election_round().await;
                        tracing::info!(
                            target: "reddb::replication::supervisor",
                            node_id = %self.config.node_id,
                            previous_leader = ?previous,
                            silence_ms = campaign.saturating_duration_since(contact).as_millis() as u64,
                            timeout_ms = current_election_timeout.as_millis() as u64,
                            round_ms = campaign.elapsed().as_millis() as u64,
                            ?outcome,
                            "cluster election round finished"
                        );
                        match outcome {
                            ElectionOutcome::Elected { term, .. } => {
                                tracing::info!(
                                    target: "reddb::replication::supervisor",
                                    node_id = %self.config.node_id,
                                    term,
                                    "cluster supervisor leader elected"
                                );
                                let baseline_seq = self.tracker.lock().heartbeat_seq;
                                predecessor = previous.map(|id| (id, contact, baseline_seq));
                                // Process the first quorum and peer reports in the leader path.
                                continue;
                            }
                            _ => {
                                current_election_timeout = self.next_election_timeout();
                                // A failed pre-vote is not evidence that the old leader
                                // is alive. Back off only our own next campaign so we do
                                // not falsify `last_leader_contact` for peer pre-votes.
                                retry_after = Instant::now() + current_election_timeout;
                            }
                        }
                    }
                } else {
                    predecessor = None;
                }
            } else {
                match runtime.replication_role() {
                    ReplicationRole::Primary => {
                        let acked_ids = self.broadcast_heartbeat(None, false).await;
                        let now = Instant::now();
                        if self.has_voter_quorum(&acked_ids) {
                            let deadline =
                                now + Duration::from_millis(self.config.lease_safety_margin_ms);
                            if self.config.self_fence_on_quorum_loss {
                                runtime.renew_supervisor_lease(deadline);
                            }
                            let mut tracker = self.tracker.lock();
                            tracker.lease_deadline = Some(deadline);
                            tracker.leader_id = Some(self.config.node_id.clone());
                            tracker.leader_addr = Some(self.config.advertise_addr.clone());
                        } else if self.config.self_fence_on_quorum_loss {
                            let expired = self
                                .tracker
                                .lock()
                                .lease_deadline
                                .map(|d| now >= d)
                                .unwrap_or(true);
                            if expired {
                                let needed = quorum_threshold(&self.voting_members());
                                tracing::warn!(
                                    target: "reddb::replication::supervisor",
                                    acks = acked_ids.len(),
                                    needed,
                                    "primary lost quorum beyond lease safety margin; self-fencing writes"
                                );
                                runtime.fence_supervisor_lease_loss();
                            }
                        }
                    }
                    ReplicationRole::Replica { .. } => {
                        let applied = self.local_applied_lsn();
                        if applied > last_seen_applied_lsn {
                            last_seen_applied_lsn = applied;
                            self.tracker.lock().last_leader_contact = Instant::now();
                        }
                        let elapsed = self.tracker.lock().last_leader_contact.elapsed();
                        if elapsed >= current_election_timeout {
                            let outcome = self.run_election_round().await;
                            match outcome {
                                ElectionOutcome::Elected {
                                    term,
                                    votes,
                                    needed,
                                } => {
                                    tracing::info!(
                                        target: "reddb::replication::supervisor",
                                        node_id = %self.config.node_id,
                                        term,
                                        votes,
                                        needed,
                                        "automatic failover election won; promoted to primary in-process"
                                    );
                                    // Broadcast immediately so surviving replicas re-point right away.
                                    let _ = self.broadcast_heartbeat_once().await;
                                }
                                other => {
                                    tracing::debug!(
                                        target: "reddb::replication::supervisor",
                                        node_id = %self.config.node_id,
                                        outcome = ?other,
                                        "election round did not elect leader; backing off with fresh jitter"
                                    );
                                    self.tracker.lock().last_leader_contact = Instant::now();
                                    current_election_timeout = self.next_election_timeout();
                                }
                            }
                        }
                    }
                    ReplicationRole::Standalone => {}
                }
            }

            // Charge work to the heartbeat period. Do not replay missed ticks.
            let delay = supervisor_loop_sleep_delay(
                self.inventory_id.is_some(),
                self.config.mode,
                tick,
                interval,
                started.elapsed(),
            );
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = self.wake.notified() => {}
            }
        }
    }

    // Only the previous leader was directly observable while following.
    // Count its silence during the election only after every other member
    // has reported fresh watermarks. Otherwise keep the full grace period.
    // Return false while a slow peer's report is still outstanding.
    fn retain_leader_contact(&self, previous: &str, contact: Instant, baseline_seq: u64) -> bool {
        let peers = self.remote_peers();
        let mut tracker = self.tracker.lock();
        if !tracker.is_control_leader
            || !tracker.peer_last_seen.contains_key(previous)
            || tracker
                .peer_heartbeat_seq
                .get(previous)
                .is_some_and(|&seq| seq > baseline_seq)
        {
            return true;
        }
        if peers.iter().any(|p| {
            p.id != previous
                && tracker
                    .peer_heartbeat_seq
                    .get(&p.id)
                    .is_none_or(|&seq| seq <= baseline_seq)
        }) {
            return false;
        }
        tracker.peer_last_seen.insert(previous.to_owned(), contact);
        true
    }

    fn next_election_timeout(&self) -> Duration {
        let round = {
            let mut tracker = self.tracker.lock();
            tracker.election_round = tracker.election_round.wrapping_add(1);
            tracker.election_round
        };
        let mut seed: u64 = 0xcbf29ce484222325;
        for byte in self.config.node_id.as_bytes() {
            seed ^= u64::from(*byte);
            seed = seed.wrapping_mul(0x100000001b3);
        }
        seed ^= round.wrapping_mul(0x9e3779b97f4a7c15);
        if self.inventory_id.is_some() && self.is_voter(self.node_id()) {
            // All managed voters share the same set, but not necessarily its order.
            // Leave most of each slot clear for the preceding pre-vote and vote.
            let voters = &self.config.peers;
            let slot = self.config.election_timeout_jitter_ms / voters.len() as u64;
            if slot > 0 {
                let rank = voters
                    .iter()
                    .filter(|p| p.id.as_str() < self.node_id())
                    .count() as u64;
                let spread = (slot / 4).max(1);
                // Start near the front of each slot when the configured base
                // already covers the lease. Keep the same minimum separation.
                let start = if self.config.mode == SupervisorMode::ShardedCluster
                    && self.config.election_timeout_base_ms >= self.config.lease_window_ms
                    && self.config.election_timeout_base_ms >= self.config.lease_safety_margin_ms
                {
                    rank * slot
                } else {
                    (rank + 1) * slot - spread
                };
                let offset = start + seed % spread;
                return Duration::from_millis(self.config.election_timeout_base_ms)
                    + Duration::from_millis(offset);
            }
        }
        if let Some(machine) = self.voter_machine.lock().as_ref() {
            let active_ids = machine.active_config().active_voter_ids();
            let voter_count = u64::try_from(active_ids.len()).unwrap_or(0);
            if voter_count > 0 && active_ids.contains(self.node_id()) {
                let slot = self.config.election_timeout_jitter_ms / voter_count;
                if slot > 0 {
                    let rank = u64::try_from(
                        active_ids
                            .iter()
                            .filter(|id| id.as_str() < self.node_id())
                            .count(),
                    )
                    .unwrap_or(0);
                    let spread = (slot / 4).max(1);
                    let offset = rank.saturating_mul(slot).saturating_add(seed % spread);
                    return Duration::from_millis(self.config.election_timeout_base_ms)
                        + Duration::from_millis(offset);
                }
            }
        }
        randomized_election_timeout(
            Duration::from_millis(self.config.election_timeout_base_ms),
            Duration::from_millis(self.config.election_timeout_jitter_ms),
            seed,
        )
    }

    async fn confirm_control_leadership(
        self: &Arc<Self>,
        marker: &DurableControlPlaneEntry,
    ) -> bool {
        let acked_ids = self.broadcast_heartbeat(Some(marker), true).await;
        if !self.has_voter_quorum(&acked_ids) {
            return false;
        }
        let state = {
            let _ballot = self.managed_ballot.lock();
            if self.current_term() != marker.term || self.is_stopped() {
                return false;
            }
            let Ok(state) = self.control_log().commit_entry(marker) else {
                return false;
            };
            self.cached_cp_commit_index
                .fetch_max(state.commit_index, Ordering::AcqRel);
            state
        };
        self.sync_voter_config_from_state(&state, false);
        if let Some(coord) = self.cluster_coordinator() {
            coord.apply_committed_entries(state.commit_index, &state.entries);
        }
        true
    }

    /// Broadcast a `Heartbeat` RPC concurrently to all remote peers and return
    /// total acknowledgments including self (`1 + accepted_peers`).
    pub async fn broadcast_heartbeat_once(self: &Arc<Self>) -> usize {
        self.broadcast_heartbeat(None, false).await.len()
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_peer_heartbeat(
        &self,
        peer_id: &str,
        term: u64,
        watermark: u64,
        head_lsn: u64,
        lease_duration_ms: u64,
        cp_commit_index: u64,
        cp_last_index: u64,
        full_entries_cache: &mut Option<(u64, Vec<SupervisorControlPlaneEntry>)>,
    ) -> PeerHeartbeatPlan {
        let since_index: Option<u64> = if cp_last_index == 0 {
            Some(0)
        } else {
            let tracker = self.tracker.lock();
            if tracker.peer_requires_full_control_log.get(peer_id) == Some(&term) {
                None
            } else {
                match tracker.peer_control_match_index.get(peer_id).copied() {
                    Some((matched_term, matched_idx))
                        if matched_term == term && matched_idx <= cp_last_index =>
                    {
                        Some(matched_idx)
                    }
                    _ => None,
                }
            }
        };

        let (effective_commit, cp_entries, sent_is_delta, sent_matched_base, sent_last_index) =
            match since_index {
                Some(matched) if matched >= cp_last_index => (
                    cp_commit_index,
                    Vec::new(),
                    cp_last_index > 0,
                    matched,
                    matched,
                ),
                Some(matched) if matched > 0 => {
                    let (delta_commit, _delta_last, delta) = self
                        .control_log()
                        .entries_after(matched)
                        .unwrap_or((cp_commit_index, cp_last_index, Vec::new()));
                    let last = delta.last().map(|e| e.index).unwrap_or(matched);
                    let proto_entries = delta
                        .into_iter()
                        .map(|e| SupervisorControlPlaneEntry {
                            index: e.index,
                            term: e.term,
                            kind: e.kind.as_u8() as u32,
                            payload: e.payload,
                        })
                        .collect();
                    (
                        delta_commit.max(cp_commit_index),
                        proto_entries,
                        true,
                        matched,
                        last,
                    )
                }
                _ => {
                    let (full_commit, full_entries) = full_entries_cache.get_or_insert_with(|| {
                        let (commit, _last, entries) = self
                            .control_log()
                            .entries_after(0)
                            .unwrap_or((cp_commit_index, cp_last_index, Vec::new()));
                        let proto = entries
                            .into_iter()
                            .map(|e| SupervisorControlPlaneEntry {
                                index: e.index,
                                term: e.term,
                                kind: e.kind.as_u8() as u32,
                                payload: e.payload,
                            })
                            .collect();
                        (commit.max(cp_commit_index), proto)
                    });
                    let last = full_entries.last().map(|e| e.index).unwrap_or(0);
                    (*full_commit, full_entries.clone(), false, 0, last)
                }
            };

        let lease_clock_ms = self.tracker.lock().peer_lease_clock.get(peer_id).copied();
        PeerHeartbeatPlan {
            request: SupervisorHeartbeatRequest {
                leader_id: self.config.node_id.clone(),
                leader_addr: self.config.advertise_addr.clone(),
                term,
                commit_watermark: watermark,
                lease_duration_ms,
                control_plane_commit_index: effective_commit,
                control_plane_entries: cp_entries,
                leader_head_lsn: head_lsn,
                lease_clock_ms: Some(lease_clock_ms.unwrap_or(0)),
            },
            sent_is_delta,
            sent_matched_base,
            sent_last_index,
        }
    }

    async fn broadcast_heartbeat(
        self: &Arc<Self>,
        proposal: Option<&DurableControlPlaneEntry>,
        activating: bool,
    ) -> BTreeSet<String> {
        let term = self.current_term();
        let watermark = self.advance_watermark(self.heartbeat_watermark());
        let head_lsn = self.heartbeat_applied_lsn();
        let (cp_commit_index, cp_last_index, _) = match self.control_log().summary() {
            Ok(summary) => summary,
            Err(_) if self.inventory_id.is_some() => return BTreeSet::new(),
            Err(_) => (0, 0, 0),
        };
        if proposal.is_some_and(|entry| {
            entry.term != term
                || (!activating && !self.is_control_leader())
                || !self.control_log().contains_entry(entry).unwrap_or(false)
        }) {
            return BTreeSet::new();
        }
        // A leader without a majority gives nobody the right to write: the other
        // members may have a new leader, which can't reach these owners.
        let in_cluster = self.config.mode == SupervisorMode::ShardedCluster;
        let lease_duration_ms = if activating || (in_cluster && !self.has_valid_cluster_lease()) {
            0
        } else {
            self.config.lease_window_ms
        };

        let peers = self.remote_peers();
        // Raft §5.6: a single dead or slow peer must never stall leader lease
        // renewal past `quorum_grace`, YET a restarting or cross-AZ peer doing
        // a cold TCP+HTTP/2 handshake + control-log fsync must be allowed up to
        // `peer_rpc_timeout` to complete in the background instead of being
        // aborted at 40ms forever!
        let peer_rpc_timeout =
            Duration::from_millis((self.config.election_timeout_base_ms * 2).clamp(300, 1500));
        let quorum_grace = Duration::from_millis(self.config.heartbeat_interval_ms.clamp(25, 100));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let spawned = peers.len();
        let requested_at = Instant::now();
        let mut full_entries_cache: Option<(u64, Vec<SupervisorControlPlaneEntry>)> = None;
        for peer in peers {
            let node = Arc::clone(self);
            let plan = self.prepare_peer_heartbeat(
                &peer.id,
                term,
                watermark,
                head_lsn,
                lease_duration_ms,
                cp_commit_index,
                cp_last_index,
                &mut full_entries_cache,
            );
            let tx_peer = tx.clone();
            tokio::spawn(async move {
                let PeerHeartbeatPlan {
                    request,
                    sent_is_delta,
                    sent_matched_base,
                    sent_last_index,
                } = plan;
                let res = node
                    .send_heartbeat_rpc(&peer.addr, request, peer_rpc_timeout)
                    .await;
                {
                    let mut tracker = node.tracker.lock();
                    tracker.record_peer_control_outcome_at(
                        &peer.id,
                        requested_at,
                        term,
                        sent_is_delta,
                        sent_matched_base,
                        sent_last_index,
                        res.as_ref().ok(),
                        node.inventory_id.is_some(),
                    );
                    if let Ok(ref reply) = res {
                        // Always record liveness and range watermarks even if
                        // `broadcast_heartbeat_once` already returned after quorum_grace!
                        if node.config.mode == SupervisorMode::ShardedCluster {
                            tracker.record_peer_watermarks(&peer.id, requested_at, term, reply);
                        }
                        if node.inventory_id.is_some()
                            && (!reply.accepted || reply.peer_id != peer.id)
                        {
                            drop(tracker);
                            let _ = tx_peer.send((peer, res));
                            return;
                        }
                        let responder_id = if reply.peer_id.is_empty() {
                            peer.id.clone()
                        } else {
                            reply.peer_id.clone()
                        };
                        let clock = tracker
                            .peer_lease_clock
                            .entry(responder_id.clone())
                            .or_default();
                        *clock = reply.lease_clock_ms.max(*clock);
                        tracker.heartbeat_seq = tracker.heartbeat_seq.wrapping_add(1);
                        let seq = tracker.heartbeat_seq;
                        tracker.peer_heartbeat_seq.insert(responder_id.clone(), seq);
                        tracker
                            .peer_last_seen
                            .insert(responder_id.clone(), Instant::now());
                    }
                }
                let _ = tx_peer.send((peer, res));
            });
        }
        drop(tx);

        let mut acked_ids = BTreeSet::new();
        if self.is_voter(self.node_id()) {
            acked_ids.insert(self.config.node_id.clone());
        }
        let mut reachable = 0u32;
        let mut higher_term: Option<(u64, String)> = None;
        let mut lease_renewed_early = false;
        let mut post_quorum_deadline: Option<Instant> = None;
        let mut completed = 0usize;
        let round_deadline = Instant::now() + peer_rpc_timeout;

        while completed < spawned {
            let wait_until = match post_quorum_deadline {
                Some(d) => d.min(round_deadline),
                None => round_deadline,
            };
            let rem = wait_until.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                // Leave slower/restarting peer tasks running detached so they
                // finish their TCP+HTTP/2 handshake & update `peer_last_seen`.
                break;
            }
            let received = match tokio::time::timeout(rem, rx.recv()).await {
                Ok(Some(item)) => item,
                Ok(None) | Err(_) => break,
            };
            completed += 1;
            if let (peer, Ok(reply)) = received {
                if self.inventory_id.is_some() && reply.peer_id != peer.id {
                    continue;
                }
                reachable += 1;
                if self.is_voter(&peer.id)
                    && (self.inventory_id.is_none() || reply.peer_term == term)
                    && acknowledges(&reply, proposal)
                {
                    acked_ids.insert(peer.id.clone());
                    // Renew the primary/cluster lease the instant majority acks
                    // arrive — never wait for a dead peer's TCP connect timeout
                    // to finish before extending the lease.
                    if !lease_renewed_early && self.has_voter_quorum(&acked_ids) {
                        lease_renewed_early = true;
                        post_quorum_deadline = Some(Instant::now() + quorum_grace);
                        if activating {
                            continue;
                        }
                        let deadline = Instant::now()
                            + Duration::from_millis(self.config.lease_safety_margin_ms);
                        if self.config.mode == SupervisorMode::ShardedCluster {
                            let _ballot = self
                                .inventory_id
                                .as_ref()
                                .map(|_| self.managed_ballot.lock());
                            if self.inventory_id.is_some()
                                && (self.current_term() != term || !self.is_control_leader())
                            {
                                return BTreeSet::new();
                            }
                            let mut tracker = self.tracker.lock();
                            tracker.lease_deadline = Some(deadline);
                            tracker.cluster_lease_deadline = Some(deadline);
                        } else if let SupervisorProfileInner::Data { runtime, .. } = &self.profile {
                            if matches!(runtime.replication_role(), ReplicationRole::Primary)
                                && self.config.self_fence_on_quorum_loss
                            {
                                runtime.renew_supervisor_lease(deadline);
                                self.tracker.lock().lease_deadline = Some(deadline);
                            }
                        }
                    }
                } else if reply.peer_term > term {
                    match &higher_term {
                        Some((best, _)) if *best >= reply.peer_term => {}
                        _ => higher_term = Some((reply.peer_term, reply.known_leader_addr)),
                    }
                }
            }
        }

        self.tracker.lock().peers_reachable = reachable;

        if let Some((new_term, new_leader_addr)) = higher_term {
            let _ = self.adopt_term(new_term);
            if self.config.mode == SupervisorMode::ShardedCluster {
                let mut tracker = self.tracker.lock();
                tracker.is_control_leader = false;
                tracker.clear_leader_control_sync();
                if !new_leader_addr.is_empty() {
                    tracker.leader_addr = Some(new_leader_addr);
                }
            } else if let SupervisorProfileInner::Data { runtime, .. } = &self.profile {
                if matches!(runtime.replication_role(), ReplicationRole::Primary) {
                    if !new_leader_addr.is_empty() {
                        let _ = runtime.demote_to_replica_in_process(new_leader_addr, new_term);
                    } else {
                        runtime.fence_supervisor_lease_loss();
                    }
                }
            }
            return BTreeSet::new();
        }
        acked_ids
    }

    /// Execute one full Pre-Vote -> Durable Self-Vote -> Vote -> Hot-Promote
    /// election round driven by [`ElectionCoordinator::run`] (or joint-aware
    /// voter quorum when dynamic voter reconfiguration is active).
    pub async fn run_election_round(self: &Arc<Self>) -> ElectionOutcome {
        if !self.is_electable_voter(self.node_id()) {
            return ElectionOutcome::NotElectable;
        }
        let SupervisorProfileInner::Data { runtime, .. } = &self.profile else {
            return ElectionOutcome::NotElectable;
        };
        let preparing = Instant::now();
        let req = ElectionRequest {
            candidate: Member::data_voting(&self.config.node_id),
            current_term: self.current_term(),
            last_log_lsn: runtime.current_durable_logical_lsn(),
            commit_watermark: self.current_watermark(),
        };
        let timeout = Duration::from_millis(
            self.config
                .election_timeout_base_ms
                .clamp(500, DEFAULT_RPC_TIMEOUT_MS * 2),
        );
        let handle = tokio::runtime::Handle::current();
        let node = Arc::clone(self);
        let queued = Instant::now();
        tokio::task::spawn_blocking(move || {
            tracing::debug!(
                target: "reddb::replication::supervisor",
                node_id = %node.config.node_id,
                term = req.new_term(),
                prepare_us = queued.duration_since(preparing).as_micros() as u64,
                queue_us = queued.elapsed().as_micros() as u64,
                "election candidate ready"
            );
            let use_voter_machine = node.voter_machine.lock().is_some();
            let mut tx = GrpcElectionTransport::new(node, handle, timeout);
            let result = if use_voter_machine {
                tx.run_voter_config_election(&req, timeout)
            } else {
                ElectionCoordinator::run(&req, &mut tx, timeout)
            };
            if result.is_elected() && tx.node.inventory_id.is_some() && !tx.node.is_control_leader()
            {
                return ElectionOutcome::NotElectable;
            }
            result
        })
        .await
        .unwrap_or(ElectionOutcome::NotElectable)
    }

    // A dead owner's TCP handshake must not occupy every forwarding worker
    // past a range promotion. This bound also applies to tonic reconnects.
    // Keep the caller's full reply deadline once a request may have run.
    fn peer_connect_timeout(&self, requested: Duration) -> Duration {
        if self.inventory_id.is_none() {
            return requested;
        }
        let heartbeat = Duration::from_millis(self.config.heartbeat_interval_ms);
        requested.min(heartbeat * 2)
    }

    async fn peer_channel(
        &self,
        addr: &str,
        connect_timeout: Duration,
    ) -> Result<tonic::transport::Channel, String> {
        let normalized = normalize_endpoint_addr(addr);
        if let Some(existing) = self.peer_channels.lock().get(&normalized).cloned() {
            return Ok(existing);
        }
        let connect_timeout = self.peer_connect_timeout(connect_timeout);
        #[cfg(test)]
        let connect_timeout = tests::probe_timeout(connect_timeout);
        let endpoint = Endpoint::from_shared(normalized.clone())
            .map_err(|err| err.to_string())?
            .connect_timeout(connect_timeout)
            .initial_connection_window_size(Some(16 * 1024 * 1024))
            .initial_stream_window_size(Some(4 * 1024 * 1024))
            .tcp_nodelay(true);
        let channel = tokio::time::timeout(connect_timeout, endpoint.connect())
            .await
            .map_err(|_| "connect timeout".to_string())?
            .map_err(|err| err.to_string())?;
        self.peer_channels
            .lock()
            .insert(normalized, channel.clone());
        Ok(channel)
    }

    pub(crate) fn evict_peer_channel(&self, addr: &str) {
        let normalized = normalize_endpoint_addr(addr);
        self.peer_channels.lock().remove(&normalized);
    }

    async fn send_heartbeat_rpc(
        &self,
        addr: &str,
        req: SupervisorHeartbeatRequest,
        timeout: Duration,
    ) -> Result<SupervisorHeartbeatReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(timeout, client.heartbeat(self.decorate_outbound(req))).await {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("heartbeat timeout".to_string())
            }
        }
    }

    fn vote_request(
        &self,
        req: SupervisorVoteRequest,
    ) -> Result<Request<SupervisorVoteRequest>, String> {
        let mut request = self.decorate_outbound(req);
        if self.inventory_id.is_some() && self.config.mode == SupervisorMode::ShardedCluster {
            let (_, last_index, last_term) = self
                .control_log()
                .summary()
                .map_err(|err| err.to_string())?;
            let tip = format!("{last_term}/{last_index}");
            request.metadata_mut().insert(
                "x-reddb-control-tip",
                tip.parse().map_err(|_| "invalid control log tip")?,
            );
        }
        Ok(request)
    }

    async fn send_request_vote_rpc(
        &self,
        addr: &str,
        req: SupervisorVoteRequest,
        timeout: Duration,
    ) -> Result<SupervisorVoteReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(timeout, client.request_vote(self.vote_request(req)?)).await {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("request_vote timeout".to_string())
            }
        }
    }

    async fn send_switchover_rpc(
        &self,
        addr: &str,
        req: SupervisorSwitchoverRequest,
        timeout: Duration,
    ) -> Result<SupervisorSwitchoverReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(
            timeout,
            client.coordinated_switchover(self.decorate_outbound(req)),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("switchover timeout".to_string())
            }
        }
    }

    async fn send_propose_control_plane_rpc(
        &self,
        addr: &str,
        req: SupervisorControlPlaneProposal,
        timeout: Duration,
    ) -> Result<SupervisorControlPlaneReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(
            timeout,
            client.propose_control_plane_entry(self.decorate_outbound(req)),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("propose_control_plane timeout".to_string())
            }
        }
    }

    pub async fn send_forward_query_rpc(
        &self,
        addr: &str,
        req: ClusterForwardRequest,
        timeout: Duration,
    ) -> Result<ClusterForwardReply, String> {
        self.forward_query_with_stage(addr, req, timeout)
            .await
            .map_err(|err| match err {
                ForwardQueryError::Connect(msg)
                | ForwardQueryError::Dispatched(msg)
                | ForwardQueryError::TooLarge { message: msg, .. } => msg,
            })
    }

    pub(crate) async fn forward_query_with_stage(
        &self,
        addr: &str,
        req: ClusterForwardRequest,
        timeout: Duration,
    ) -> Result<ClusterForwardReply, ForwardQueryError> {
        self.forward_query_with_budget(addr, req, timeout, || Some(timeout))
            .await
    }

    pub(crate) async fn forward_query_with_budget(
        &self,
        addr: &str,
        req: ClusterForwardRequest,
        connect_timeout: Duration,
        reply_budget: impl FnOnce() -> Option<Duration>,
    ) -> Result<ClusterForwardReply, ForwardQueryError> {
        use http_body_util::BodyExt;
        use prost::Message;
        use tonic::{body::Body, codegen::http};
        use tower::ServiceExt;

        let size = req.encoded_len();
        let limit = crate::transport::grpc_max_message_bytes();
        if size > limit {
            return Err(ForwardQueryError::TooLarge {
                message: format!(
                    "the statement is too large for one message to another server \
                     ({size} bytes, the limit is {limit} bytes)"
                ),
                sent: false,
            });
        }
        let channel = self
            .peer_channel(addr, connect_timeout)
            .await
            .map_err(ForwardQueryError::Connect)?;
        let timeout = reply_budget().ok_or_else(|| {
            ForwardQueryError::Connect("forward admission expired before dispatch".into())
        })?;
        // A cached channel can reconnect inside forward_query. A unary request
        // cannot run without its body. Keep the marker alive as long as the
        // transport could still pull a frame, even after returning an error.
        let emitted = Arc::new(AtomicBool::new(false));
        let channel = channel.map_request(|request: http::Request<Body>| {
            let emitted = Arc::clone(&emitted);
            request.map(|body| {
                Body::new(body.map_frame(move |frame| {
                    emitted.store(true, Ordering::Relaxed);
                    frame
                }))
            })
        });
        let mut client = supervisor_client(channel);
        let reply =
            tokio::time::timeout(timeout, client.forward_query(self.decorate_outbound(req))).await;
        match reply {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) if is_message_too_large(&err) => Err(ForwardQueryError::TooLarge {
                message: answer_too_large(&err),
                sent: true,
            }),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                if Arc::try_unwrap(emitted).is_ok_and(|flag| !flag.into_inner()) {
                    return Err(ForwardQueryError::Connect(err.to_string()));
                }
                Err(ForwardQueryError::Dispatched(err.to_string()))
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err(ForwardQueryError::Dispatched(
                    "forward_query timeout".into(),
                ))
            }
        }
    }

    pub async fn send_forward_bulk_insert_rpc(
        &self,
        addr: &str,
        req: ClusterBulkForwardRequest,
        timeout: Duration,
    ) -> Result<ClusterBulkForwardReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(
            timeout,
            client.forward_bulk_insert(self.decorate_outbound(req)),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("forward_bulk_insert timeout".to_string())
            }
        }
    }

    pub async fn send_replicate_range_batch_rpc(
        &self,
        addr: &str,
        req: ClusterRangeBatchRequest,
        timeout: Duration,
    ) -> Result<ClusterRangeBatchReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(
            timeout,
            client.replicate_range_batch(self.decorate_outbound(req)),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("replicate_range_batch timeout".to_string())
            }
        }
    }

    pub async fn open_replicate_range_stream(
        &self,
        addr: &str,
        outbound: tokio_stream::wrappers::ReceiverStream<
            reddb_grpc_proto::supervisor::ClusterRangeStreamFrame,
        >,
        timeout: Duration,
    ) -> Result<tonic::Streaming<reddb_grpc_proto::supervisor::ClusterRangeStreamAck>, tonic::Status>
    {
        let channel = self
            .peer_channel(addr, timeout)
            .await
            .map_err(tonic::Status::unavailable)?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(
            timeout,
            client.replicate_range_stream(self.decorate_outbound(outbound)),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(status)) => {
                if status.code() != tonic::Code::Unimplemented {
                    self.evict_peer_channel(addr);
                }
                Err(status)
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err(tonic::Status::deadline_exceeded(
                    "replicate_range_stream open timeout",
                ))
            }
        }
    }

    pub(crate) async fn send_recover_range_wal_rpc(
        &self,
        addr: &str,
        req: ClusterRangeWalRequest,
        timeout: Duration,
    ) -> Result<ClusterRangeWalReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(
            timeout,
            client.recover_range_wal(self.decorate_outbound(req)),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                // Older peers still serve replication on the same channel.
                if err.code() != tonic::Code::Unimplemented {
                    self.evict_peer_channel(addr);
                }
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("recover_range_wal timeout".to_string())
            }
        }
    }

    pub async fn send_replicate_range_ddl_rpc(
        &self,
        addr: &str,
        req: ClusterDdlSyncRequest,
        timeout: Duration,
    ) -> Result<ClusterDdlSyncReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(
            timeout,
            client.replicate_range_ddl(self.decorate_outbound(req)),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("replicate_range_ddl timeout".to_string())
            }
        }
    }

    pub(crate) async fn send_transfer_range_rpc(
        &self,
        addr: &str,
        req: ClusterBackfillRangeRequest,
        timeout: Duration,
    ) -> Result<(), String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        let response =
            tokio::time::timeout(timeout, client.transfer_range(self.decorate_outbound(req)))
                .await
                .map_err(|_| "owner transfer timed out".to_string())?
                .map_err(|err| err.to_string())?
                .into_inner();
        if !response.ok {
            return Err(response.error);
        }
        Ok(())
    }

    pub async fn send_backfill_range_rpc(
        &self,
        addr: &str,
        req: ClusterBackfillRangeRequest,
        timeout: Duration,
    ) -> Result<ClusterBackfillRangeReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(timeout, client.backfill_range(self.decorate_outbound(req)))
            .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("backfill_range timeout".to_string())
            }
        }
    }

    pub async fn send_store_archive_shard_rpc(
        &self,
        addr: &str,
        req: ClusterArchiveShardStoreRequest,
        timeout: Duration,
    ) -> Result<ClusterArchiveShardStoreReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(
            timeout,
            client.store_archive_shard(self.decorate_outbound(req)),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("store_archive_shard timeout".to_string())
            }
        }
    }

    pub async fn send_fetch_archive_shard_rpc(
        &self,
        addr: &str,
        req: ClusterArchiveShardFetchRequest,
        timeout: Duration,
    ) -> Result<ClusterArchiveShardFetchReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(
            timeout,
            client.fetch_archive_shard(self.decorate_outbound(req)),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("fetch_archive_shard timeout".to_string())
            }
        }
    }

    pub async fn send_delete_archive_shard_rpc(
        &self,
        addr: &str,
        req: ClusterArchiveShardDeleteRequest,
        timeout: Duration,
    ) -> Result<ClusterArchiveShardDeleteReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(
            timeout,
            client.delete_archive_shard(self.decorate_outbound(req)),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("delete_archive_shard timeout".to_string())
            }
        }
    }

    pub async fn send_export_range_archive_rpc(
        &self,
        addr: &str,
        req: ClusterExportRangeArchiveRequest,
        timeout: Duration,
    ) -> Result<ClusterExportRangeArchiveReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(
            timeout,
            client.export_range_archive(self.decorate_outbound(req)),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("export_range_archive timeout".to_string())
            }
        }
    }

    /// Probe only preconfigured endpoints. A legacy peer (no inventory echo)
    /// or a different process behind a recycled DNS address cannot be admitted.
    pub(crate) async fn matches_inventory(&self, peer: &SupervisorPeer) -> bool {
        let matched = self.inventory_status(peer, false).await.is_some();
        if !matched {
            self.evict_peer_channel(&peer.addr);
        }
        matched
    }

    pub(crate) async fn inventory_status(
        &self,
        peer: &SupervisorPeer,
        observe: bool,
    ) -> Option<SupervisorStatusReply> {
        let expected = self.inventory_id()?;
        let timeout = Duration::from_millis(750);
        #[cfg(test)]
        let timeout = tests::probe_timeout(timeout);
        let status = async {
            let channel = self.peer_channel(&peer.addr, timeout).await.ok()?;
            let mut client = supervisor_client(channel);
            let mut request = self.decorate_outbound(Default::default());
            let header = if observe {
                "x-reddb-observe"
            } else {
                "x-reddb-inventory-only"
            };
            request.metadata_mut().insert(header, "1".parse().ok()?);
            let reply = client.supervisor_status(request).await.ok()?;
            let digest = reply.metadata().get("x-reddb-inventory")?;
            let status = reply.get_ref();
            (digest.as_bytes() == expected.as_bytes()
                && status.node_id == peer.id
                && status.profile == "data")
                .then(|| reply.into_inner())
        };
        tokio::time::timeout(timeout, status).await.ok().flatten()
    }

    pub async fn send_get_cluster_topology_rpc(
        &self,
        addr: &str,
        req: ClusterTopologyRequest,
        timeout: Duration,
    ) -> Result<ClusterTopologyReply, String> {
        let channel = self.peer_channel(addr, timeout).await?;
        let mut client = supervisor_client(channel);
        match tokio::time::timeout(
            timeout,
            client.get_cluster_topology(self.decorate_outbound(req)),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                self.evict_peer_channel(addr);
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err("get_cluster_topology timeout".to_string())
            }
        }
    }
}

impl Drop for SupervisorNode {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Live gRPC [`ElectionTransport`] with parallel peer vote fan-out and atomic
/// self-vote + term persistence in `bump_term`.
struct GrpcElectionTransport {
    node: Arc<SupervisorNode>,
    handle: tokio::runtime::Handle,
    started_at: Instant,
    rpc_timeout: Duration,
    /// Cache of concurrent fan-out results keyed by `(term, dry_run)` so a dead
    /// primary peer never blocks asking live replicas or the witness.
    prefetched: HashMap<(u64, bool), HashMap<String, VoteDecision>>,
    /// Granted voter IDs (including self) collected during `prefetch_round` for
    /// joint-consensus quorum evaluation (`VoterConfig::Joint`).
    prefetched_granted: HashMap<(u64, bool), BTreeSet<String>>,
    bump_failed: bool,
}

impl GrpcElectionTransport {
    fn new(node: Arc<SupervisorNode>, handle: tokio::runtime::Handle, timeout: Duration) -> Self {
        Self {
            node,
            handle,
            started_at: Instant::now(),
            rpc_timeout: timeout.min(Duration::from_millis(DEFAULT_RPC_TIMEOUT_MS)),
            prefetched: HashMap::new(),
            prefetched_granted: HashMap::new(),
            bump_failed: false,
        }
    }

    fn prefetch_round(&mut self, req: &VoteRequest) {
        let key = (req.term, req.dry_run);
        if self.prefetched.contains_key(&key) {
            return;
        }
        let mut peers = self.node.remote_peers();
        peers.retain(|peer| self.node.is_voter(&peer.id));
        let node = Arc::clone(&self.node);
        let rpc_timeout = self.rpc_timeout;
        let req_term = req.term;
        let req_lsn = req.last_log_lsn;
        let proto_req = SupervisorVoteRequest {
            candidate_id: req.candidate_id.clone(),
            term: req_term,
            last_log_lsn: req_lsn,
            dry_run: req.dry_run,
            candidate_addr: node.config.advertise_addr.clone(),
        };
        let (results, granted_ids) = self.handle.block_on(async move {
            let mut set = JoinSet::new();
            for peer in peers {
                let n = Arc::clone(&node);
                let r = proto_req.clone();
                set.spawn(async move {
                    let dry_run = r.dry_run;
                    let sent = Instant::now();
                    let response = n.send_request_vote_rpc(&peer.addr, r, rpc_timeout).await;
                    let reason = match &response {
                        Err(_) => "transport",
                        Ok(reply) if reply.voter_term > req_term => "newer_term",
                        Ok(reply) if n.inventory_id.is_some() && reply.voter_id != peer.id => {
                            "voter_mismatch"
                        }
                        Ok(reply) if reply.granted => "granted",
                        Ok(reply) => match reply.refusal_reason.as_str() {
                            r @ ("leader_alive"
                            | "already_voted"
                            | "watermark_not_covered"
                            | "stale_term"
                            | "not_voter") => r,
                            _ => "other_refusal",
                        },
                    };
                    tracing::debug!(
                        target: "reddb::replication::supervisor",
                        node_id = %n.config.node_id,
                        peer = %peer.id,
                        term = req_term,
                        dry_run,
                        reason,
                        elapsed_us = sent.elapsed().as_micros() as u64,
                        "election vote response"
                    );
                    let decision = match response {
                        Ok(reply)
                            if reply.granted
                                && reply.voter_term <= req_term
                                && (n.inventory_id.is_none() || reply.voter_id == peer.id) =>
                        {
                            VoteDecision::Granted
                        }
                        Ok(reply) => {
                            if reply.voter_term > req_term {
                                let _ = n.adopt_term(reply.voter_term);
                            }
                            if reply.voter_watermark > 0 {
                                let _ = n.advance_watermark(reply.voter_watermark);
                            }
                            VoteDecision::Refused(match reply.refusal_reason.as_str() {
                                "watermark_not_covered" => RefusalReason::WatermarkNotCovered {
                                    candidate_lsn: req_lsn,
                                    watermark: reply.voter_watermark,
                                },
                                "already_voted" => RefusalReason::AlreadyVoted {
                                    term: reply.voter_term,
                                    voted_for: reply.voted_for,
                                },
                                _ => RefusalReason::StaleTerm {
                                    candidate_term: req_term,
                                    voter_term: reply.voter_term.max(req_term),
                                },
                            })
                        }
                        Err(_) => VoteDecision::Refused(RefusalReason::StaleTerm {
                            candidate_term: req_term,
                            voter_term: req_term,
                        }),
                    };
                    (peer.id, decision)
                });
            }
            let mut map = HashMap::new();
            let mut granted_ids = BTreeSet::new();
            if node.is_voter(node.node_id()) {
                granted_ids.insert(node.config.node_id.clone());
            }
            if !node.has_voter_quorum(&granted_ids) {
                while let Some(joined) = set.join_next().await {
                    if let Ok((peer_id, decision)) = joined {
                        if decision.is_granted() {
                            granted_ids.insert(peer_id.clone());
                        }
                        map.insert(peer_id, decision);
                        // Early-quorum short-circuit: the instant active voter
                        // quorum (including both C_old and C_new during Joint)
                        // is reached, abort remaining slow/dead peer tasks.
                        if node.has_voter_quorum(&granted_ids) {
                            set.abort_all();
                            break;
                        }
                    }
                }
            } else {
                set.abort_all();
            }
            (map, granted_ids)
        });
        self.prefetched.insert(key, results);
        self.prefetched_granted.insert(key, granted_ids);
    }

    fn run_voter_config_election(
        &mut self,
        req: &ElectionRequest,
        timeout: Duration,
    ) -> ElectionOutcome {
        if !self.node.is_electable_voter(&req.candidate.id)
            || req.last_log_lsn < req.commit_watermark
        {
            return ElectionOutcome::NotElectable;
        }
        let needed = quorum_threshold(&self.members());
        let new_term = req.new_term();

        let probe = VoteRequest::probe(req.candidate.id.as_str(), new_term, req.last_log_lsn);
        self.prefetch_round(&probe);
        let probe_granted = self
            .prefetched_granted
            .get(&(probe.term, probe.dry_run))
            .cloned()
            .unwrap_or_default();
        if !self.node.has_voter_quorum(&probe_granted) {
            return if self.elapsed() >= timeout {
                ElectionOutcome::TimedOut {
                    votes: probe_granted.len(),
                    needed,
                }
            } else {
                ElectionOutcome::ProbeFailed {
                    votes: probe_granted.len(),
                    needed,
                }
            };
        }

        self.bump_term(new_term);
        if self.bump_failed {
            return ElectionOutcome::Lost {
                term: new_term,
                votes: 0,
                needed,
            };
        }
        let ballot = VoteRequest::real(req.candidate.id.as_str(), new_term, req.last_log_lsn);
        self.prefetch_round(&ballot);
        let ballot_granted = self
            .prefetched_granted
            .get(&(ballot.term, ballot.dry_run))
            .cloned()
            .unwrap_or_default();
        if self.node.has_voter_quorum(&ballot_granted) {
            self.promote(new_term);
            ElectionOutcome::Elected {
                term: new_term,
                votes: ballot_granted.len(),
                needed,
            }
        } else if self.elapsed() >= timeout {
            ElectionOutcome::TimedOut {
                votes: ballot_granted.len(),
                needed,
            }
        } else {
            ElectionOutcome::Lost {
                term: new_term,
                votes: ballot_granted.len(),
                needed,
            }
        }
    }
}

impl ElectionTransport for GrpcElectionTransport {
    fn members(&self) -> Vec<Member> {
        self.node.voting_members()
    }

    fn request_vote(&mut self, peer_id: &str, req: &VoteRequest) -> VoteDecision {
        if !req.dry_run && self.bump_failed {
            return VoteDecision::Refused(RefusalReason::StaleTerm {
                candidate_term: req.term,
                voter_term: self.node.current_term(),
            });
        }
        self.prefetch_round(req);
        self.prefetched
            .get(&(req.term, req.dry_run))
            .and_then(|map| map.get(peer_id))
            .cloned()
            .unwrap_or(VoteDecision::Refused(RefusalReason::StaleTerm {
                candidate_term: req.term,
                voter_term: req.term,
            }))
    }

    fn elapsed(&self) -> Duration {
        self.started_at.elapsed()
    }

    fn bump_term(&mut self, new_term: u64) {
        if let Err(err) = self.node.persist_self_vote_and_term(new_term) {
            tracing::error!(
                target: "reddb::replication::supervisor",
                term = new_term,
                error = %err,
                "failed to durably persist self-vote and term; aborting real vote"
            );
            self.bump_failed = true;
        }
    }

    fn promote(&mut self, new_term: u64) {
        let SupervisorProfileInner::Data {
            runtime,
            control_log,
            ..
        } = &self.node.profile
        else {
            return;
        };
        // Grant the initial supervisor writer lease BEFORE flipping
        // `WriteGate::role` to `Primary` inside `promote_to_primary_in_process`,
        // so the very instant callers observe `ReplicationRole::Primary`, the
        // write gate already holds an active lease (zero post-election race).
        let deadline =
            Instant::now() + Duration::from_millis(self.node.config.lease_safety_margin_ms);
        if self.node.config.mode == SupervisorMode::ShardedCluster {
            if self.node.adopt_term(new_term).ok() != Some(new_term) {
                return;
            }
            let payload = format!(
                "term={};leader={};addr={}",
                new_term, self.node.config.node_id, self.node.config.advertise_addr
            )
            .into_bytes();
            let Ok(marker) = control_log.append(
                new_term,
                DurableControlPlaneKind::LeaderConfiguration,
                payload,
            ) else {
                return;
            };
            // A winning voter can have the entire log but have missed the last
            // commit notification. Commit this term's marker before granting
            // a lease so that the inherited catalog is materialized first.
            if self.node.inventory_id.is_some()
                && !self
                    .handle
                    .block_on(self.node.confirm_control_leadership(&marker))
            {
                return;
            }
            let _ballot = self
                .node
                .inventory_id
                .as_ref()
                .map(|_| self.node.managed_ballot.lock());
            if self.node.current_term() != new_term || self.node.is_stopped() {
                return;
            }
            let now = Instant::now();
            let mut tracker = self.node.tracker.lock();
            tracker.is_control_leader = true;
            tracker.reset_control_sync_for_term(new_term);
            tracker.leader_id = Some(self.node.config.node_id.clone());
            tracker.leader_addr = Some(self.node.config.advertise_addr.clone());
            tracker.lease_deadline = Some(deadline);
            tracker.cluster_lease_deadline = Some(deadline);
            tracker.ownership_epoch = tracker.ownership_epoch.saturating_add(1);
            // Only the leader polls all peers. Time spent as a follower must
            // not count towards the new leader's unreachable-peer deadline.
            tracker.peer_range_watermarks.clear();
            for peer in self.node.remote_peers() {
                tracker
                    .peer_watermark_requested_at
                    .insert(peer.id.clone(), now);
                tracker.peer_last_seen.insert(peer.id, now);
            }
            drop(tracker);
            if self
                .node
                .voter_machine
                .lock()
                .as_ref()
                .is_some_and(VoterReconfigMachine::has_in_flight_reconfig)
            {
                self.node
                    .auto_finalize_joint_pending
                    .store(true, Ordering::Release);
            }
            return;
        }
        if self.node.config.self_fence_on_quorum_loss {
            runtime.renew_supervisor_lease(deadline);
        }
        let applied_lsn = runtime.current_durable_logical_lsn();
        match runtime.promote_to_primary_in_process(
            &self.node.config.node_id,
            new_term,
            applied_lsn,
        ) {
            Ok(outcome) => {
                let payload = format!(
                    "term={};leader={};addr={}",
                    outcome.term, self.node.config.node_id, self.node.config.advertise_addr
                )
                .into_bytes();
                let _ = control_log.append(
                    outcome.term,
                    DurableControlPlaneKind::LeaderConfiguration,
                    payload,
                );
                let mut tracker = self.node.tracker.lock();
                tracker.reset_control_sync_for_term(outcome.term);
                tracker.leader_id = Some(self.node.config.node_id.clone());
                tracker.leader_addr = Some(self.node.config.advertise_addr.clone());
                tracker.lease_deadline = Some(deadline);
                tracker.ownership_epoch = tracker.ownership_epoch.saturating_add(1);
            }
            Err(err) => {
                if self.node.config.self_fence_on_quorum_loss {
                    runtime.fence_supervisor_lease_loss();
                }
                tracing::error!(
                    target: "reddb::replication::supervisor",
                    term = new_term,
                    error = %err,
                    "in-process hot promotion failed after winning election"
                );
            }
        }
    }
}

/// Encode a closed-vocabulary [`SignalPlaneMessage`] into its protobuf wire shape.
pub fn encode_signal_message(msg: &SignalPlaneMessage) -> SupervisorSignalMessage {
    match msg {
        SignalPlaneMessage::LivenessObservation(v) => SupervisorSignalMessage {
            kind: 1,
            subject_member: v.observed.clone(),
            observer_member: v.observer.clone(),
            u64_a: v.incarnation,
            u32_a: match v.status {
                LivenessStatus::Alive => 1,
                LivenessStatus::Suspect => 2,
                LivenessStatus::Unreachable => 3,
            },
            ..Default::default()
        },
        SignalPlaneMessage::MemberHealthInput(v) => SupervisorSignalMessage {
            kind: 2,
            subject_member: v.member.clone(),
            u32_a: v.error_count,
            u64_a: v.replication_lag_records,
            flag_a: v.read_only,
            flag_b: v.self_fenced,
            ..Default::default()
        },
        SignalPlaneMessage::LoadMetricSample(v) => SupervisorSignalMessage {
            kind: 3,
            subject_member: v.member.clone(),
            u32_a: (encode_load_bucket(v.disk_pressure) << 16)
                | (encode_load_bucket(v.cpu_pressure) << 8)
                | encode_load_bucket(v.range_hotness),
            u32_b: ((v.write_throughput_bucket as u32) << 16) | (v.read_throughput_bucket as u32),
            ..Default::default()
        },
        SignalPlaneMessage::CatalogVersionHint(v) => SupervisorSignalMessage {
            kind: 4,
            subject_member: v.member.clone(),
            u64_a: v.ownership_catalog_version,
            u64_b: v.topology_generation,
            u64_c: v.placement_generation,
            ..Default::default()
        },
        SignalPlaneMessage::TopologyHint(v) => SupervisorSignalMessage {
            kind: 5,
            subject_member: v.member.clone(),
            str_a: v.endpoint.clone(),
            str_b: v.region.clone(),
            str_c: v.failure_domain.clone(),
            ..Default::default()
        },
    }
}

fn encode_load_bucket(bucket: LoadBucket) -> u32 {
    match bucket {
        LoadBucket::Low => 0,
        LoadBucket::Medium => 1,
        LoadBucket::High => 2,
        LoadBucket::Saturated => 3,
    }
}

fn decode_load_bucket(raw: u32) -> Option<LoadBucket> {
    match raw {
        0 => Some(LoadBucket::Low),
        1 => Some(LoadBucket::Medium),
        2 => Some(LoadBucket::High),
        3 => Some(LoadBucket::Saturated),
        _ => None,
    }
}

/// Decode a protobuf [`SupervisorSignalMessage`] back into the closed ADR 0073
/// [`SignalPlaneMessage`] vocabulary. Unknown kinds are rejected cleanly.
pub fn decode_signal_message(msg: &SupervisorSignalMessage) -> Option<SignalPlaneMessage> {
    match msg.kind {
        1 => {
            let status = match msg.u32_a {
                1 => LivenessStatus::Alive,
                2 => LivenessStatus::Suspect,
                3 => LivenessStatus::Unreachable,
                _ => return None,
            };
            Some(SignalPlaneMessage::LivenessObservation(
                LivenessObservation {
                    observer: msg.observer_member.clone(),
                    observed: msg.subject_member.clone(),
                    incarnation: msg.u64_a,
                    status,
                },
            ))
        }
        2 => Some(SignalPlaneMessage::MemberHealthInput(MemberHealthInput {
            member: msg.subject_member.clone(),
            error_count: msg.u32_a,
            replication_lag_records: msg.u64_a,
            read_only: msg.flag_a,
            self_fenced: msg.flag_b,
        })),
        3 => Some(SignalPlaneMessage::LoadMetricSample(LoadMetricSample {
            member: msg.subject_member.clone(),
            disk_pressure: decode_load_bucket((msg.u32_a >> 16) & 0xff)?,
            cpu_pressure: decode_load_bucket((msg.u32_a >> 8) & 0xff)?,
            range_hotness: decode_load_bucket(msg.u32_a & 0xff)?,
            write_throughput_bucket: ((msg.u32_b >> 16) & 0xffff) as u16,
            read_throughput_bucket: (msg.u32_b & 0xffff) as u16,
        })),
        4 => Some(SignalPlaneMessage::CatalogVersionHint(CatalogVersionHint {
            member: msg.subject_member.clone(),
            ownership_catalog_version: msg.u64_a,
            topology_generation: msg.u64_b,
            placement_generation: msg.u64_c,
        })),
        5 => Some(SignalPlaneMessage::TopologyHint(TopologyHint {
            member: msg.subject_member.clone(),
            endpoint: msg.str_a.clone(),
            region: msg.str_b.clone(),
            failure_domain: msg.str_c.clone(),
        })),
        _ => None,
    }
}

fn stage_voter_transition(
    leader_id: &str,
    prev_committed: &VoterConfig,
    base_index: u64,
    entry: &VoterReconfigLogEntry,
) -> Result<VoterReconfigMachine, VoterReconfigError> {
    let mut staged = VoterReconfigMachine::recover_from_durable_state(
        prev_committed.clone(),
        base_index,
        None,
        entry.policy,
    )?;
    let prev_active_ids = prev_committed.active_voter_ids();
    staged.elect_leader(leader_id, &prev_active_ids)?;

    match (prev_committed, &entry.config, entry.phase) {
        (
            VoterConfig::Single(old_voters),
            VoterConfig::Single(new_voters),
            VoterReconfigPhase::Stable,
        ) => {
            let added: Vec<(&String, &VoterMember)> = new_voters
                .iter()
                .filter(|(id, _)| !old_voters.contains_key(*id))
                .collect();
            let removed: Vec<&String> = old_voters
                .keys()
                .filter(|id| !new_voters.contains_key(*id))
                .collect();
            if added.len() == 1 && removed.is_empty() {
                let (add_id, add_member) = added[0];
                if add_member.catching_up {
                    return Err(VoterReconfigError::LearnerNotCaughtUp {
                        node_id: add_id.clone(),
                    });
                }
                staged.register_learner(VoterMember::learner(
                    add_id.as_str(),
                    add_member.region.as_str(),
                    add_member.is_witness,
                ))?;
                staged.mark_learner_caught_up(add_id)?;
                staged.propose_as_leader(
                    leader_id,
                    VoterReconfigTransition::AddSingleVoter {
                        node_id: add_id.clone(),
                    },
                )?;
                Ok(staged)
            } else if removed.len() == 1 && added.is_empty() {
                let rem_id = removed[0];
                staged.propose_as_leader(
                    leader_id,
                    VoterReconfigTransition::RemoveSingleVoter {
                        node_id: rem_id.clone(),
                    },
                )?;
                Ok(staged)
            } else {
                Err(VoterReconfigError::InvalidTransition {
                    reason: "single-step voter change must add or remove exactly one voter; \
                             use Joint Consensus for replacements"
                        .to_owned(),
                })
            }
        }
        (
            VoterConfig::Single(old_voters),
            VoterConfig::Joint {
                old_voters: req_old,
                new_voters,
            },
            VoterReconfigPhase::JointPendingCommit,
        ) => {
            if req_old != old_voters {
                return Err(VoterReconfigError::InvalidTransition {
                    reason: "joint old_voters does not match active voter configuration".to_owned(),
                });
            }
            for (id, member) in new_voters {
                if !old_voters.get(id).is_some_and(VoterMember::is_active_voter) {
                    if member.catching_up {
                        return Err(VoterReconfigError::LearnerNotCaughtUp {
                            node_id: id.clone(),
                        });
                    }
                    staged.register_learner(VoterMember::learner(
                        id.as_str(),
                        member.region.as_str(),
                        member.is_witness,
                    ))?;
                    staged.mark_learner_caught_up(id)?;
                }
            }
            staged.propose_as_leader(
                leader_id,
                VoterReconfigTransition::ReplaceJoint {
                    new_voters: new_voters.clone(),
                },
            )?;
            Ok(staged)
        }
        (
            VoterConfig::Joint { new_voters, .. },
            VoterConfig::Single(target_voters),
            VoterReconfigPhase::Stable,
        ) => {
            if target_voters != new_voters {
                return Err(VoterReconfigError::InvalidTransition {
                    reason: "joint finalization target does not match committed new_voters"
                        .to_owned(),
                });
            }
            staged.finalize_joint_to_new()?;
            Ok(staged)
        }
        (VoterConfig::Joint { .. }, _, _) => Err(VoterReconfigError::ConcurrentReconfigInFlight {
            config_index: base_index,
            committed_index: base_index,
            phase: VoterReconfigPhase::JointCommitted,
        }),
        _ => Err(VoterReconfigError::InvalidTransition {
            reason: format!(
                "unsupported voter reconfiguration transition to phase {:?}",
                entry.phase
            ),
        }),
    }
}

// A heartbeat can establish liveness even when the peer could not persist
// the catalog. Only credit a proposal covered by its durable log in this term.
fn acknowledges(
    reply: &SupervisorHeartbeatReply,
    proposal: Option<&DurableControlPlaneEntry>,
) -> bool {
    reply.accepted
        && proposal.is_none_or(|entry| {
            reply.peer_term == entry.term && reply.peer_control_plane_last_index >= entry.index
        })
}

#[inline]
fn supervisor_loop_sleep_delay(
    inventory_managed: bool,
    mode: SupervisorMode,
    tick: Duration,
    interval: Duration,
    elapsed: Duration,
) -> Duration {
    if inventory_managed || mode == SupervisorMode::ShardedCluster {
        tick.saturating_sub(elapsed)
    } else {
        interval
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::replication::ReplicationConfig;

    #[test]
    fn parse_supervisor_peers_supports_data_and_witness_specs() {
        let peers = parse_supervisor_peers(
            "node-1=http://127.0.0.1:5001, node-2=127.0.0.1:5002|data, witness-1=http://127.0.0.1:5003|witness, witness:w2=127.0.0.1:5004",
        )
        .expect("parse peers");
        assert_eq!(peers.len(), 4);
        assert_eq!(
            peers[0],
            SupervisorPeer::data("node-1", "http://127.0.0.1:5001")
        );
        assert_eq!(
            peers[1],
            SupervisorPeer::data("node-2", "http://127.0.0.1:5002")
        );
        assert_eq!(
            peers[2],
            SupervisorPeer::witness("witness-1", "http://127.0.0.1:5003")
        );
        assert_eq!(
            peers[3],
            SupervisorPeer::witness("w2", "http://127.0.0.1:5004")
        );
    }

    #[test]
    fn a_supervisor_peer_with_another_scheme_stays_a_member_without_an_address() {
        let peers = parse_supervisor_peers("a=http://a:5001,b=red://b:5050,c=c:5001").unwrap();
        let addresses: Vec<_> = peers.iter().map(|peer| peer.addr.as_str()).collect();
        assert_eq!(addresses, ["http://a:5001", "", "http://c:5001"]);
        assert!(parse_supervisor_peers("a=http://a:5001,b=").is_err());
    }

    #[tokio::test]
    async fn sharded_heartbeats_do_not_wait_on_standalone_publication() {
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("node.rdb")))
                .unwrap();
        let store = runtime.db().store();
        // A former replica can retain its last global cursor after redeployment.
        store
            .try_set_config_tree("replication", &crate::json!({"last_applied_lsn": 7}))
            .unwrap();
        let cfg = SupervisorConfig::from_failover_profile(
            "a",
            "http://a:5001",
            vec![],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let node = SupervisorNode::new_data(runtime, cfg);
        assert_eq!(node.advance_watermark(42), 42);
        let handle = tokio::runtime::Handle::current();
        let (tx, rx) = std::sync::mpsc::channel();
        let publication = store.vault_publication_lock.lock();
        let worker = std::thread::spawn(move || {
            let heartbeat = |term| SupervisorHeartbeatRequest {
                leader_id: "b".into(),
                term,
                commit_watermark: 20,
                ..Default::default()
            };
            let term = node.current_term();
            let accepted = node.handle_heartbeat(heartbeat(term));
            let stale = node.handle_heartbeat(heartbeat(term - 1));
            let acks = handle.block_on(node.broadcast_heartbeat_once());
            tx.send((accepted, stale, acks)).unwrap();
        });
        let result = rx.recv_timeout(Duration::from_secs(3));
        drop(publication);
        worker.join().unwrap();
        let (accepted, stale, acks) = result.expect("heartbeat blocked by data publication");
        assert!(accepted.accepted);
        assert!(!stale.accepted);
        for reply in [accepted, stale] {
            assert_eq!(reply.peer_applied_lsn, 7);
            assert_eq!(reply.peer_watermark, 42);
        }
        assert_eq!(acks, 1);
    }

    #[tokio::test]
    async fn committed_placement_unlocks_before_followers_finish_notification() {
        use crate::cluster::live_coordinator::{
            ClusterCatalogEvent, ClusterConfig, LiveClusterCoordinator,
        };

        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let node = |id: &str, peers| {
            let rt =
                RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join(id))).unwrap();
            let cfg = SupervisorConfig::from_failover_profile(
                id,
                addr.clone(),
                peers,
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            SupervisorNode::new_data(rt, cfg)
        };
        let leader = node("a", vec![SupervisorPeer::data("b", addr.clone())]);
        let follower = node("b", vec![SupervisorPeer::data("a", "http://127.0.0.1:1")]);
        let coord = LiveClusterCoordinator::new(
            ClusterConfig::new("test", "a", "127.0.0.1:1", "", "", vec![]),
            Arc::clone(&leader),
        );
        let service = crate::grpc::GrpcSupervisorService::new(follower);
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
        });
        let payload =
            serde_json::to_vec(&ClusterCatalogEvent::FailoverRanges { ranges: vec![] }).unwrap();
        let proposal = leader.handle_propose_control_plane_entry(SupervisorControlPlaneProposal {
            kind: DurableControlPlaneKind::OwnershipTransition.as_u8().into(),
            payload: payload.clone(),
        });
        tokio::pin!(proposal);
        // Pause polling the proposal as soon as its post-commit RPC yields.
        while leader.control_plane_commit_index() == 0 {
            tokio::select! {
                biased;
                reply = &mut proposal => panic!("expected notification in flight: {reply:?}"),
                _ = tokio::task::yield_now() => {}
            }
        }
        tokio::select! {
            biased;
            guard = coord.guard_placement_proposal(&payload) => assert!(guard.unwrap().is_some()),
            _ = std::future::ready(()) => panic!("placement still blocked after commit"),
        }
        assert!(proposal.await.committed);
        server.abort();
    }

    /// Two of five members still reach each other. The other three can elect a
    /// leader and replace an owner that this leader keeps alive.
    #[tokio::test]
    async fn a_leader_without_a_majority_gives_no_right_to_write() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let nobody = "http://127.0.0.1:1";
        let node = |id: &str| {
            let others = ["a", "b", "c", "d", "e"].into_iter().filter(|o| *o != id);
            let peer = |other: &str| {
                let addr = if other == "b" { &addr } else { nobody };
                SupervisorPeer::data(other, addr)
            };
            let cfg = SupervisorConfig::from_failover_profile(
                id,
                nobody,
                others.map(peer).collect(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            SupervisorNode::new_data(RedDBRuntime::in_memory().unwrap(), cfg)
        };
        let (leader, owner) = (node("a"), node("b"));
        let service = crate::grpc::GrpcSupervisorService::new(Arc::clone(&owner));
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
        });
        // Not the leases of the start.
        owner.tracker.lock().cluster_lease_deadline = None;
        {
            let mut tracker = leader.tracker.lock();
            tracker.is_control_leader = true;
            tracker.cluster_lease_deadline = None;
        }

        // The first heartbeat brings the answer that a lease starts from.
        for _ in 0..3 {
            assert_eq!(leader.broadcast_heartbeat_once().await, 2);
            assert!(!owner.has_valid_cluster_lease());
        }

        // While its own lease lasts, the leader had a majority just now.
        let lease = Instant::now() + Duration::from_secs(60);
        leader.tracker.lock().cluster_lease_deadline = Some(lease);
        assert_eq!(leader.broadcast_heartbeat_once().await, 2);
        assert!(owner.has_valid_cluster_lease());
        server.abort();
    }

    tokio::task_local! {
        static PROBE_WATCHDOG: Duration;
    }

    pub(super) fn probe_timeout(normal: Duration) -> Duration {
        PROBE_WATCHDOG.try_with(|time| *time).unwrap_or(normal)
    }

    #[tokio::test]
    async fn managed_inventory_probe_does_not_wait_for_wal_publication() {
        if std::env::var_os("REDDB_TEST_WALL_BUDGETS").is_some() {
            check_inventory_during_publication().await;
        } else {
            // The writer cannot release the lock until the RPC finishes. Keep
            // a deadlock watchdog for this task, independent of host latency.
            PROBE_WATCHDOG
                .scope(
                    Duration::from_secs(60),
                    check_inventory_during_publication(),
                )
                .await;
        }
    }

    async fn check_inventory_during_publication() {
        let dir = tempfile::tempdir().expect("test directory");
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("probe.rdb")))
                .expect("open test database");
        let store = runtime.db().store();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind probe");
        let addr = format!("http://{}", listener.local_addr().expect("probe address"));
        let peer = SupervisorPeer::data("a", addr.clone());
        let cfg = SupervisorConfig::from_failover_profile(
            "a",
            addr.clone(),
            vec![peer.clone()],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let node = SupervisorNode::new_data_with_inventory(runtime, cfg, Some("abc".into()));
        let service = crate::grpc::GrpcSupervisorService::new(Arc::clone(&node));
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
        });
        let observed = node
            .inventory_status(&peer, true)
            .await
            .expect("full status");
        assert_eq!(observed.role, "standalone");

        let (locked, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        let writer = tokio::task::spawn_blocking(move || {
            let _publication = store.vault_publication_lock.lock();
            locked.send(()).expect("signal publication");
            let _ = wait.blocking_recv();
        });
        ready.await.expect("publication lock held");
        let matched = node.matches_inventory(&peer).await;
        drop(release);
        writer.await.expect("release publication");
        assert!(matched, "inventory probe stalled behind WAL replay");
        assert!(
            !node
                .matches_inventory(&SupervisorPeer::data("b", addr))
                .await
        );
        server.abort();
    }

    #[tokio::test]
    async fn cached_forward_only_retries_if_the_request_body_never_left() {
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("a.rdb"))).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let cfg = SupervisorConfig::from_failover_profile(
            "a",
            addr.clone(),
            vec![SupervisorPeer::data("a", addr.clone())],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let node = SupervisorNode::new_data_with_inventory(runtime, cfg, Some("abc".into()));
        let timeout = Duration::from_secs(3);

        // A cached channel can fail its next handshake before sending a unary request.
        let channel = Endpoint::from_shared(addr.clone()).unwrap().connect_lazy();
        node.peer_channels.lock().insert(addr.clone(), channel);
        let reset = async {
            drop(
                tokio::time::timeout(timeout, listener.accept())
                    .await
                    .unwrap()
                    .unwrap(),
            )
        };
        let forward = node.forward_query_with_stage(&addr, Default::default(), timeout);
        let ((), result) = tokio::join!(reset, forward);
        assert!(matches!(result, Err(ForwardQueryError::Connect(_))));
        assert!(!node.peer_channels.lock().contains_key(&addr));

        // This peer decodes the request before returning a gRPC error (no coordinator).
        let service = crate::grpc::GrpcSupervisorService::new(Arc::clone(&node));
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
        });
        let result = node
            .forward_query_with_stage(&addr, Default::default(), timeout)
            .await;
        server.abort();
        assert!(matches!(result, Err(ForwardQueryError::Dispatched(_))));
    }

    #[tokio::test]
    async fn managed_members_start_fenced_and_workers_never_vote() {
        let dir = tempfile::tempdir().unwrap();
        for id in ["a", "worker"] {
            let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(
                dir.path().join(format!("{id}.rdb")),
            ))
            .unwrap();
            let config = SupervisorConfig::from_failover_profile(
                id,
                format!("http://{id}:5001"),
                ["a", "b", "c"]
                    .map(|v| SupervisorPeer::data(v, format!("http://{v}:5001")))
                    .into(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            let node = SupervisorNode::new_data_with_inventory(runtime, config, Some("abc".into()));
            assert_eq!(
                node.peer_connect_timeout(Duration::from_secs(5)),
                Duration::from_millis(2 * node.config.heartbeat_interval_ms)
            );
            let shorter = Duration::from_millis(10);
            assert_eq!(node.peer_connect_timeout(shorter), shorter);
            let failure = node
                .forward_query_with_stage("http://[", Default::default(), shorter)
                .await;
            assert!(matches!(failure, Err(ForwardQueryError::Connect(_))));
            assert!(!node.has_valid_cluster_lease());
            assert!(!node.is_control_leader());
            assert!(node.verify_inbound_auth(&Default::default()).is_err());
            assert!(node
                .verify_inbound_auth(node.decorate_outbound(()).metadata())
                .is_ok());
            node.add_dynamic_peer(SupervisorPeer::data("worker", "http://worker:5001"));
            assert_eq!(node.voting_members().len(), 3);
            assert!(!node.is_voter("worker"));
            if id == "worker" {
                node.start_background_loop(&tokio::runtime::Handle::current());
                assert!(node.loop_handle.lock().is_none());
            }
            let vote = node.handle_request_vote(SupervisorVoteRequest {
                candidate_id: if id == "a" { "worker" } else { "a" }.into(),
                ..Default::default()
            });
            assert!(!vote.granted);
            assert_eq!(vote.refusal_reason, "not_voter");
        }
    }

    #[test]
    fn managed_voters_stagger_campaigns_within_the_configured_jitter() {
        let dir = tempfile::tempdir().unwrap();
        let voters = ["node-1", "node-2", "node-3"];
        let nodes = voters.map(|id| {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(
                dir.path().join(format!("{id}.rdb")),
            ))
            .unwrap();
            let mut peers = voters.map(|v| SupervisorPeer::data(v, format!("http://{v}:5001")));
            peers.rotate_left(voters.iter().position(|v| *v == id).unwrap());
            let cfg = SupervisorConfig::from_failover_profile(
                id,
                format!("http://{id}:5001"),
                peers.into(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster)
            .with_timings(80, 1150, 125, 1100, 800);
            SupervisorNode::new_data_with_inventory(rt, cfg, Some("abc".into()))
        });
        for _ in 0..16 {
            let mut timers = nodes
                .each_ref()
                .map(|node| node.next_election_timeout().as_millis());
            timers.sort();
            assert!((1150..1160).contains(&timers[0]), "{timers:?}");
            assert!(timers[2] < 1275);
            assert!(timers.windows(2).all(|w| w[1] - w[0] >= 30), "{timers:?}");
        }
    }

    #[test]
    fn managed_vote_survives_a_delayed_competing_election_until_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("vote.rdb")))
                .unwrap();
        let cfg = SupervisorConfig::from_failover_profile(
            "a",
            "http://a:5001",
            ["a", "b", "c"]
                .map(|id| SupervisorPeer::data(id, format!("http://{id}:5001")))
                .into(),
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster)
        .with_timings(120, 1600, 300, 1100, 800);
        let node = SupervisorNode::new_data_with_inventory(runtime, cfg, Some("abc".into()));
        let vote = |id: &str, term, dry_run| {
            node.handle_request_vote(SupervisorVoteRequest {
                candidate_id: id.into(),
                term,
                dry_run,
                ..Default::default()
            })
        };
        assert!(vote("b", 2, false).granted);
        assert!(!vote("c", 3, true).granted);
        assert!(!vote("c", 3, false).granted);
        assert!(node.persist_self_vote_and_term(3).is_err());
        assert!(!node.has_valid_cluster_lease());
        assert_eq!(node.current_term(), 2);
        *node.managed_ballot.lock() = Some((2, Instant::now() - Duration::from_secs(2)));
        node.tracker.lock().cluster_lease_deadline = Some(Instant::now() + Duration::from_secs(1));
        assert!(!vote("c", 3, false).granted);
        node.tracker.lock().cluster_lease_deadline = None;
        assert!(vote("c", 3, false).granted);
    }

    #[tokio::test]
    async fn managed_promotion_commits_inherited_catalog_before_a_lease() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let node = |id: &str| {
            let rt =
                RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join(id))).unwrap();
            let peers = vec![
                SupervisorPeer::data("a", "http://127.0.0.1:1"),
                SupervisorPeer::data("b", addr.clone()),
            ];
            let cfg = SupervisorConfig::from_failover_profile(
                id,
                addr.clone(),
                peers,
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            SupervisorNode::new_data_with_inventory(rt, cfg, Some("abc".into()))
        };
        let a = node("a");
        let b = node("b");
        let entry = a
            .control_log()
            .append(1, DurableControlPlaneKind::OwnershipTransition, vec![1])
            .unwrap();
        b.control_log().replicate_entries(&[entry], 1).unwrap();
        a.persist_self_vote_and_term(2).unwrap();
        let marker = a
            .control_log()
            .append(2, DurableControlPlaneKind::LeaderConfiguration, vec![2])
            .unwrap();
        let service = crate::grpc::GrpcSupervisorService::new(Arc::clone(&b));
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
        });
        assert_eq!(a.cached_control_plane_commit_index(), 0);
        assert!(a.confirm_control_leadership(&marker).await);
        assert!(!a.has_valid_cluster_lease());
        assert!(!b.has_valid_cluster_lease());
        assert_eq!(a.cached_control_plane_commit_index(), marker.index);
        assert_eq!(a.control_plane_commit_index(), marker.index);
        let log = b.control_log().load_state().unwrap();
        assert_eq!(log.entries.last(), Some(&marker));
        a.adopt_term(3).unwrap();
        assert!(!a.confirm_control_leadership(&marker).await);
        server.abort();
    }

    #[test]
    fn managed_vote_requires_control_history_even_with_current_data_lsn() {
        let dir = tempfile::tempdir().unwrap();
        let open = |id: &str| {
            let path = dir.path().join(format!("{id}.rdb"));
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path)).unwrap();
            let cfg = SupervisorConfig::from_failover_profile(
                id,
                format!("http://{id}:5001"),
                ["a", "b", "c"]
                    .map(|name| SupervisorPeer::data(name, format!("http://{name}:5001")))
                    .into(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            SupervisorNode::new_data_with_inventory(rt, cfg, Some("abc".into()))
        };
        let voter = open("a");
        let candidate = open("b");
        let kind = DurableControlPlaneKind::OwnershipTransition;
        let first = voter.control_log().append(1, kind, vec![1]).unwrap();
        voter.control_log().commit_entry(&first).unwrap();
        candidate
            .control_log()
            .replicate_entries(&[first], 1)
            .unwrap();
        let next = voter.control_log().append(2, kind, vec![2]).unwrap();
        voter.control_log().commit_entry(&next).unwrap();
        drop(voter);
        let voter = open("a");
        let vote = |dry_run| SupervisorVoteRequest {
            candidate_id: "b".into(),
            term: 3,
            last_log_lsn: 42,
            dry_run,
            ..Default::default()
        };
        for dry_run in [true, false] {
            let req = candidate.vote_request(vote(dry_run)).unwrap();
            let reply = voter.handle_vote_rpc(req);
            assert!(!reply.granted);
            assert_eq!(reply.refusal_reason, "control_log_behind");
        }
        assert!(!voter.handle_request_vote(vote(false)).granted);
        let mut heartbeat = SupervisorHeartbeatRequest {
            leader_id: "b".into(),
            term: 2,
            lease_duration_ms: 5000,
            ..Default::default()
        };
        assert!(!voter.handle_heartbeat(heartbeat.clone()).accepted);
        let mut gap = heartbeat.clone();
        gap.control_plane_entries.push(SupervisorControlPlaneEntry {
            index: 2,
            term: 2,
            kind: u32::MAX,
            payload: vec![2],
        });
        assert!(!voter.handle_heartbeat(gap).accepted);
        heartbeat
            .control_plane_entries
            .push(SupervisorControlPlaneEntry {
                index: 1,
                term: 1,
                kind: kind.as_u8().into(),
                payload: vec![1],
            });
        heartbeat
            .control_plane_entries
            .push(SupervisorControlPlaneEntry {
                index: next.index,
                term: next.term,
                kind: kind.as_u8().into(),
                payload: vec![9],
            });
        assert!(!voter.handle_heartbeat(heartbeat).accepted);
        assert!(!voter.has_valid_cluster_lease());
        let saved = voter.control_log().load_state().unwrap();
        assert_eq!(saved.entries.last(), Some(&next));
        candidate
            .control_log()
            .replicate_entries(&saved.entries, 1)
            .unwrap();
        // The candidate has the durable entry. Its commit notification was lost.
        let eligible = candidate.vote_request(vote(false)).unwrap();
        assert!(voter.handle_vote_rpc(eligible).granted);
    }

    #[test]
    fn managed_voter_rejects_terms_behind_heartbeat_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            let runtime =
                RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("vote.rdb")))
                    .unwrap();
            let cfg = SupervisorConfig::from_failover_profile(
                "a",
                "http://a:5001",
                ["a", "b", "c"]
                    .map(|id| SupervisorPeer::data(id, format!("http://{id}:5001")))
                    .into(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            SupervisorNode::new_data_with_inventory(runtime, cfg, Some("abc".into()))
        };
        let vote = |term, dry_run| SupervisorVoteRequest {
            candidate_id: "b".into(),
            term,
            dry_run,
            ..Default::default()
        };
        let node = open();
        assert!(node.handle_request_vote(vote(2, false)).granted);
        let heartbeat = node.handle_heartbeat(SupervisorHeartbeatRequest {
            leader_id: "c".into(),
            term: 7,
            ..Default::default()
        });
        assert!(heartbeat.accepted);
        drop(node);

        let node = open();
        assert_eq!(node.current_term(), 7);
        for dry_run in [true, false] {
            let reply = node.handle_request_vote(vote(6, dry_run));
            assert!(!reply.granted, "dry_run={dry_run}");
            assert_eq!(reply.refusal_reason, "stale_term");
            assert_eq!(reply.voter_term, 7);
        }
        assert!(node.persist_self_vote_and_term(6).is_err());
        let SupervisorProfileInner::Data {
            last_vote_store, ..
        } = &node.profile
        else {
            unreachable!()
        };
        let last = last_vote_store.load().unwrap();
        assert_eq!(last.term, 2);
        assert_eq!(last.voted_for.as_deref(), Some("b"));
        assert!(node.handle_request_vote(vote(8, true)).granted);
    }

    #[tokio::test]
    async fn leader_failover_credits_only_observed_silence_after_fresh_peer_reports() {
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("leader.rdb")))
                .unwrap();
        let cfg = SupervisorConfig::from_failover_profile(
            "a",
            "http://a:5001",
            ["a", "b", "c"]
                .map(|id| SupervisorPeer::data(id, format!("http://{id}:5001")))
                .into(),
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let node = SupervisorNode::new_data_with_inventory(runtime, cfg, Some("abc".into()));
        let poll = Instant::now();
        let grace = poll - Duration::from_millis(1);
        let contact = poll - Duration::from_secs(2);
        let baseline_seq = 5;
        {
            let mut tracker = node.tracker.lock();
            tracker.is_control_leader = true;
            tracker.heartbeat_seq = baseline_seq;
            tracker.peer_last_seen.insert("b".into(), grace);
            tracker.peer_last_seen.insert("c".into(), grace);
            tracker.peer_heartbeat_seq.insert("b".into(), baseline_seq);
            tracker.peer_heartbeat_seq.insert("c".into(), baseline_seq);
        }
        assert!(!node.retain_leader_contact("b", contact, baseline_seq));
        assert_eq!(node.tracker.lock().peer_last_seen["b"], grace);
        {
            let mut tracker = node.tracker.lock();
            tracker.peer_last_seen.insert("c".into(), poll);
            tracker
                .peer_heartbeat_seq
                .insert("c".into(), baseline_seq + 1);
        }
        assert!(node.retain_leader_contact("b", contact, baseline_seq));
        assert_eq!(node.tracker.lock().peer_last_seen["b"], contact);
        {
            let mut tracker = node.tracker.lock();
            tracker.peer_last_seen.insert("b".into(), poll);
            tracker
                .peer_heartbeat_seq
                .insert("b".into(), baseline_seq + 2);
        }
        assert!(node.retain_leader_contact("b", contact, baseline_seq));
        assert_eq!(node.tracker.lock().peer_last_seen["b"], poll);
    }

    #[tokio::test]
    async fn dynamic_cluster_leader_failover_credits_predecessor_silence_without_clock_skew() {
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("dyn-leader.rdb")))
                .unwrap();
        let cfg = SupervisorConfig::from_failover_profile(
            "node-1",
            "http://node-1:5001",
            ["node-1", "node-2", "node-3"]
                .map(|id| SupervisorPeer::data(id, format!("http://{id}:5001")))
                .into(),
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let node = SupervisorNode::new_data(runtime, cfg);
        assert!(node.inventory_id().is_none());
        let same_tick = Instant::now();
        let contact = same_tick - Duration::from_secs(12);
        let baseline_seq = 0;
        {
            let mut tracker = node.tracker.lock();
            tracker.is_control_leader = true;
            tracker.peer_last_seen.insert("node-2".into(), same_tick);
            tracker.peer_last_seen.insert("node-3".into(), same_tick);
        }
        // Surviving peer has not reported yet: keep full grace window.
        assert!(!node.retain_leader_contact("node-3", contact, baseline_seq));
        assert_eq!(node.tracker.lock().peer_last_seen["node-3"], same_tick);
        // Surviving peer reports even on the same Instant tick: credit predecessor silence.
        {
            let mut tracker = node.tracker.lock();
            tracker.heartbeat_seq = 1;
            tracker.peer_heartbeat_seq.insert("node-2".into(), 1);
            tracker.peer_last_seen.insert("node-2".into(), same_tick);
        }
        assert!(node.retain_leader_contact("node-3", contact, baseline_seq));
        assert_eq!(node.tracker.lock().peer_last_seen["node-3"], contact);
    }

    /// The leader counts a node's silence from the last answer that it got.
    #[test]
    fn a_heartbeat_that_arrives_late_gives_no_right_to_write() {
        let cfg = SupervisorConfig::from_failover_profile(
            "a",
            "http://a:5001",
            vec![SupervisorPeer::data("b", "http://b:5001")],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let node = SupervisorNode::new_data(RedDBRuntime::in_memory().unwrap(), cfg);
        // Not the lease of the start.
        node.tracker.lock().cluster_lease_deadline = None;
        let may_write_after = |lease_clock_ms| {
            let answer = node.handle_heartbeat(SupervisorHeartbeatRequest {
                leader_id: "b".into(),
                term: 1,
                lease_duration_ms: 2_000,
                lease_clock_ms,
                ..Default::default()
            });
            assert!(answer.accepted);
            (node.has_valid_cluster_lease(), answer.lease_clock_ms)
        };

        let (first, answered) = may_write_after(Some(0));
        assert!(!first, "the leader has no answer yet");
        assert!(may_write_after(Some(answered)).0);
        std::thread::sleep(Duration::from_millis(2_100));
        let (late, answered) = may_write_after(Some(answered));
        assert!(!late, "sent before the leader stopped waiting");
        assert!(!may_write_after(Some(answered + 60_000)).0);
        assert!(!may_write_after(Some(1)).0, "from before a restart");
        assert!(may_write_after(Some(answered)).0);

        // A leader that doesn't know the clock yet.
        node.tracker.lock().cluster_lease_deadline = None;
        assert!(may_write_after(None).0);
    }

    #[test]
    fn withdrawn_promotion_evidence_survives_late_heartbeat_replies() {
        let cfg = SupervisorConfig::from_failover_profile(
            "a",
            "http://a:5001",
            vec![],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data(RedDBRuntime::in_memory().unwrap(), cfg);
        let mut reply = SupervisorHeartbeatReply {
            accepted: true,
            peer_id: "b".into(),
            peer_term: 7,
            peer_range_watermarks: vec![reddb_grpc_proto::supervisor::RangeWatermark {
                collection: "kv".into(),
                range_id: 3,
                applied_epoch: 2,
                applied_term: 7,
                applied_lsn: 20,
                pending_write: true,
            }],
            ..Default::default()
        };
        let observe = |when, reply: &SupervisorHeartbeatReply| {
            sup.tracker
                .lock()
                .record_peer_watermarks("b", when, 7, reply);
        };
        let proof =
            |epoch| sup.peer_promotion_watermark("b", "kv", 3, epoch, Duration::from_secs(10));
        let pending = || sup.peer_pending_write("b", "kv", 3, Duration::from_secs(10));
        let now = Instant::now();
        observe(now - Duration::from_secs(11), &reply);
        assert_eq!(proof(2), None);
        assert!(!pending());
        observe(now - Duration::from_secs(1), &reply);
        assert!(pending());
        assert_eq!(proof(2), Some((7, 20)));
        assert_eq!(proof(3), None);
        let old = reply.clone();
        reply.peer_range_watermarks.clear();
        observe(now, &reply);
        observe(now - Duration::from_millis(1), &old);
        assert_eq!(proof(2), None);
        assert!(!pending());
        assert!(sup.peer_range_watermarks().is_empty());
    }

    #[tokio::test]
    async fn new_cluster_leader_starts_a_fresh_peer_observation_window() {
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("candidate.rdb")))
                .unwrap();
        let mut cfg = SupervisorConfig::from_failover_profile(
            "node-2",
            "http://127.0.0.1:5002",
            vec![SupervisorPeer::data("node-1", "http://127.0.0.1:5001")],
            FailoverProfile::AGGRESSIVE,
        );
        cfg.mode = SupervisorMode::ShardedCluster;
        let sup = SupervisorNode::new_data(runtime, cfg);
        let window = Duration::from_secs(10);
        assert_eq!(sup.peer_connect_timeout(window), window);
        sup.tracker
            .lock()
            .peer_last_seen
            .insert("node-1".into(), Instant::now() - window * 2);
        assert!(!sup.recently_seen_peers(window).contains("node-1"));
        let mut election =
            GrpcElectionTransport::new(Arc::clone(&sup), tokio::runtime::Handle::current(), window);
        election.promote(sup.current_term() + 1);
        assert!(sup.is_control_leader());
        assert!(sup.recently_seen_peers(window).contains("node-1"));
    }

    #[test]
    fn persist_self_vote_and_term_survives_reopen_and_blocks_double_vote() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_path = dir.path().join("node.rdb");
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&data_path)
                .with_replica_loop_enabled(false)
                .with_replication(ReplicationConfig::replica("http://127.0.0.1:5000")),
        )
        .expect("replica runtime");
        let cfg = SupervisorConfig::from_failover_profile(
            "replica-a",
            "http://127.0.0.1:5001",
            vec![],
            FailoverProfile::AGGRESSIVE,
        );
        let sup = SupervisorNode::new_data(runtime, cfg);
        sup.persist_self_vote_and_term(4)
            .expect("self-vote in term 4 persists");
        assert_eq!(sup.current_term(), 4);

        // A competing candidate asking for a vote in term 4 MUST be refused
        // with `already_voted` because our durable self-vote is already on disk.
        let reply = sup.handle_request_vote(SupervisorVoteRequest {
            candidate_id: "replica-b".into(),
            term: 4,
            last_log_lsn: 100,
            dry_run: false,
            candidate_addr: "http://127.0.0.1:5002".into(),
        });
        assert!(!reply.granted);
        assert_eq!(reply.refusal_reason, "already_voted");
        assert_eq!(reply.voted_for, "replica-a");
    }

    #[test]
    fn leased_primary_refuses_competing_real_vote_until_lease_expires() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_path = dir.path().join("primary.rdb");
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&data_path)
                .with_replica_loop_enabled(false)
                .with_replication(ReplicationConfig::primary()),
        )
        .expect("primary runtime");
        let cfg = SupervisorConfig::from_failover_profile(
            "primary-a",
            "http://127.0.0.1:5001",
            vec![SupervisorPeer::data("replica-b", "http://127.0.0.1:5002")],
            FailoverProfile::AGGRESSIVE,
        );
        let sup = SupervisorNode::new_data(runtime.clone(), cfg);

        // With an active unexpired quorum lease, a competing real RequestVote
        // MUST be refused so a simultaneous election cannot create dual-Primary.
        runtime.renew_supervisor_lease(Instant::now() + Duration::from_secs(5));
        let refused = sup.handle_request_vote(SupervisorVoteRequest {
            candidate_id: "replica-b".into(),
            term: 2,
            last_log_lsn: 100,
            dry_run: false,
            candidate_addr: "http://127.0.0.1:5002".into(),
        });
        assert!(!refused.granted);
        assert_eq!(refused.refusal_reason, "leader_alive");

        // Once the lease expires / self-fences (e.g., partition or switchover),
        // the node resumes normal voting cleanly.
        runtime.fence_supervisor_lease_loss();
        let granted = sup.handle_request_vote(SupervisorVoteRequest {
            candidate_id: "replica-b".into(),
            term: 2,
            last_log_lsn: 100,
            dry_run: false,
            candidate_addr: "http://127.0.0.1:5002".into(),
        });
        assert!(granted.granted);
        assert_eq!(granted.voted_for, "replica-b");
    }

    #[test]
    fn heartbeat_without_persisted_proposal_cannot_supply_catalog_quorum() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = SupervisorConfig::from_failover_profile(
            "witness-1",
            "http://127.0.0.1:5003",
            vec![],
            FailoverProfile::AGGRESSIVE,
        );
        let witness = SupervisorNode::new_witness(dir.path(), cfg).unwrap();
        let entry = DurableControlPlaneEntry {
            term: 1,
            index: 1,
            kind: DurableControlPlaneKind::OwnershipTransition,
            payload: vec![42],
        };
        let req = SupervisorHeartbeatRequest {
            leader_id: "primary-1".into(),
            term: entry.term,
            control_plane_entries: vec![SupervisorControlPlaneEntry {
                term: entry.term,
                index: entry.index,
                kind: entry.kind.as_u8().into(),
                payload: entry.payload.clone(),
            }],
            ..Default::default()
        };
        let path = witness.control_log().path();
        std::fs::create_dir(path).unwrap();
        let failed = witness.handle_heartbeat(req.clone());
        assert!(acknowledges(&failed, None));
        assert!(!acknowledges(&failed, Some(&entry)));
        std::fs::remove_dir(path).unwrap();
        let mut reply = witness.handle_heartbeat(req);
        assert!(acknowledges(&reply, Some(&entry)));
        reply.peer_term += 1;
        assert!(!acknowledges(&reply, Some(&entry)));
    }

    #[test]
    fn witness_supervisor_persists_monotonic_watermark_and_refuses_lagging_candidate() {
        let dir = tempfile::tempdir().expect("witness dir");
        let cfg = SupervisorConfig::from_failover_profile(
            "witness-1",
            "http://127.0.0.1:5003",
            vec![],
            FailoverProfile::AGGRESSIVE,
        );
        let witness = SupervisorNode::new_witness(dir.path(), cfg.clone()).expect("witness");
        assert!(!witness.boots_data_plane());
        assert_eq!(witness.profile(), RuntimeProfile::Witness);

        // Primary heartbeat advances witness commit watermark to 42.
        let hb = witness.handle_heartbeat(SupervisorHeartbeatRequest {
            leader_id: "primary-1".into(),
            leader_addr: "http://127.0.0.1:5001".into(),
            term: 1,
            commit_watermark: 42,
            lease_duration_ms: 5_000,
            control_plane_commit_index: 0,
            control_plane_entries: vec![],
            leader_head_lsn: 42,
            lease_clock_ms: None,
        });
        assert!(hb.accepted);
        assert_eq!(hb.peer_watermark, 42);

        // Reopen witness from disk — watermark must survive restart and never regress!
        drop(witness);
        let reopened = SupervisorNode::new_witness(dir.path(), cfg).expect("reopen witness");
        assert_eq!(reopened.current_watermark(), 42);

        // Lagging candidate (LSN 41 < 42) must be refused!
        let refused = reopened.handle_request_vote(SupervisorVoteRequest {
            candidate_id: "replica-lagging".into(),
            term: 2,
            last_log_lsn: 41,
            dry_run: false,
            candidate_addr: "http://127.0.0.1:5002".into(),
        });
        assert!(!refused.granted);
        assert_eq!(refused.refusal_reason, "watermark_not_covered");
        assert_eq!(refused.voter_watermark, 42);

        // Up-to-date candidate (LSN 42 >= 42) wins the vote!
        let granted = reopened.handle_request_vote(SupervisorVoteRequest {
            candidate_id: "replica-caught-up".into(),
            term: 2,
            last_log_lsn: 42,
            dry_run: false,
            candidate_addr: "http://127.0.0.1:5002".into(),
        });
        assert!(granted.granted);
        assert_eq!(granted.voter_term, 2);

        // Ensure ZERO `.rdb` file was ever created in the witness state directory.
        let has_rdb = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .any(|entry| entry.path().extension().and_then(|e| e.to_str()) == Some("rdb"));
        assert!(!has_rdb, "witness must never create a .rdb data file");
    }

    #[test]
    fn signal_plane_protobuf_round_trips_all_five_closed_variants() {
        let samples = vec![
            SignalPlaneMessage::LivenessObservation(LivenessObservation {
                observer: "n1".into(),
                observed: "n2".into(),
                incarnation: 7,
                status: LivenessStatus::Suspect,
            }),
            SignalPlaneMessage::MemberHealthInput(MemberHealthInput {
                member: "n2".into(),
                error_count: 3,
                replication_lag_records: 19,
                read_only: true,
                self_fenced: false,
            }),
            SignalPlaneMessage::LoadMetricSample(LoadMetricSample {
                member: "n1".into(),
                disk_pressure: LoadBucket::Medium,
                cpu_pressure: LoadBucket::High,
                range_hotness: LoadBucket::Saturated,
                write_throughput_bucket: 450,
                read_throughput_bucket: 900,
            }),
            SignalPlaneMessage::CatalogVersionHint(CatalogVersionHint {
                member: "n1".into(),
                ownership_catalog_version: 11,
                topology_generation: 22,
                placement_generation: 33,
            }),
            SignalPlaneMessage::TopologyHint(TopologyHint {
                member: "n1".into(),
                endpoint: "http://127.0.0.1:5001".into(),
                region: "us-east-1".into(),
                failure_domain: "az-a".into(),
            }),
        ];
        for msg in samples {
            let encoded = encode_signal_message(&msg);
            let decoded = decode_signal_message(&encoded).expect("decode signal");
            assert_eq!(decoded, msg);
        }
        assert!(decode_signal_message(&SupervisorSignalMessage {
            kind: 99,
            ..Default::default()
        })
        .is_none());
    }

    #[test]
    fn adopt_term_advances_runtime_term_even_after_last_vote_store_persisted_term() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_path = dir.path().join("node.rdb");
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&data_path)
                .with_replica_loop_enabled(false)
                .with_replication(ReplicationConfig::replica("http://127.0.0.1:5000")),
        )
        .expect("replica runtime");
        let cfg = SupervisorConfig::from_failover_profile(
            "replica-a",
            "http://127.0.0.1:5001",
            vec![],
            FailoverProfile::AGGRESSIVE,
        );
        let sup = SupervisorNode::new_data(runtime.clone(), cfg);
        assert_eq!(runtime.current_replication_term(), 1);

        // Granting a real vote in term 2 persists `last_vote_store.term = 2` AND
        // must also advance `runtime.current_replication_term()` to 2 (regression
        // for `adopt_term` comparing against `max(rt_term, vote_term)`).
        let reply = sup.handle_request_vote(SupervisorVoteRequest {
            candidate_id: "replica-b".into(),
            term: 2,
            last_log_lsn: 10,
            dry_run: false,
            candidate_addr: "http://127.0.0.1:5002".into(),
        });
        assert!(reply.granted);
        assert_eq!(runtime.current_replication_term(), 2);
    }

    #[test]
    fn pre_vote_refuses_while_healthy_leader_alive_and_data_voter_checks_applied_lsn() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_path = dir.path().join("primary.rdb");
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
        )
        .expect("primary runtime");
        runtime
            .execute_query("CREATE TABLE pv_guard (id INT)")
            .expect("ddl");
        for i in 1..=5 {
            runtime
                .execute_query(&format!("INSERT INTO pv_guard (id) VALUES ({i})"))
                .expect("insert");
        }
        let head_lsn = runtime.current_durable_logical_lsn();
        assert!(head_lsn >= 5);

        let cfg = SupervisorConfig::from_failover_profile(
            "primary-1",
            "http://127.0.0.1:5001",
            vec![],
            FailoverProfile::AGGRESSIVE,
        );
        let sup = SupervisorNode::new_data(runtime, cfg);

        // Raft §9.6: healthy primary refuses dry-run Pre-Vote even with high LSN.
        let pre_vote = sup.handle_request_vote(SupervisorVoteRequest {
            candidate_id: "replica-jittery".into(),
            term: 2,
            last_log_lsn: head_lsn + 10,
            dry_run: true,
            candidate_addr: "http://127.0.0.1:5002".into(),
        });
        assert!(!pre_vote.granted);
        assert_eq!(pre_vote.refusal_reason, "leader_alive");

        // Raft §5.4.1: real vote from lagging candidate (`last_log_lsn < head_lsn`)
        // MUST be refused so uncommitted/applied writes are not overwritten.
        let lagging_real_vote = sup.handle_request_vote(SupervisorVoteRequest {
            candidate_id: "replica-lagging".into(),
            term: 2,
            last_log_lsn: head_lsn - 1,
            dry_run: false,
            candidate_addr: "http://127.0.0.1:5002".into(),
        });
        assert!(!lagging_real_vote.granted);
        assert_eq!(lagging_real_vote.refusal_reason, "watermark_not_covered");
    }

    #[test]
    fn delta_heartbeats_send_zero_entries_in_steady_state_and_only_missing_suffix_on_lag() {
        let dir = tempfile::tempdir().expect("tempdir");
        let open = |id: &str| {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(
                dir.path().join(format!("{id}.rdb")),
            ))
            .expect("runtime");
            let cfg = SupervisorConfig::from_failover_profile(
                id,
                format!("http://{id}:5001"),
                vec![
                    SupervisorPeer::data("leader", "http://leader:5001"),
                    SupervisorPeer::data("follower", "http://follower:5001"),
                ],
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            SupervisorNode::new_data_with_inventory(rt, cfg, Some("inv-delta".into()))
        };

        let leader = open("leader");
        let follower = open("follower");
        let term = leader.current_term();
        let kind = DurableControlPlaneKind::OwnershipTransition;

        // Seed 3 committed entries on leader.
        for i in 1..=3u8 {
            let entry = leader.control_log().append(term, kind, vec![i]).unwrap();
            leader.control_log().commit_entry(&entry).unwrap();
        }
        let leader_reads_after_seed = leader.control_log().disk_read_count();
        let follower_reads_before = follower.control_log().disk_read_count();

        // First heartbeat in `term` sends the full prefix [1, 2, 3].
        let mut full_cache = None;
        let (commit_idx, last_idx, _) = leader.control_log().summary().unwrap();
        let plan1 = leader.prepare_peer_heartbeat(
            "follower",
            term,
            0,
            0,
            5_000,
            commit_idx,
            last_idx,
            &mut full_cache,
        );
        assert!(!plan1.sent_is_delta);
        assert_eq!(
            plan1
                .request
                .control_plane_entries
                .iter()
                .map(|e| e.index)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        let reply1 = follower.handle_heartbeat(plan1.request);
        assert!(reply1.accepted);
        assert_eq!(reply1.peer_control_plane_last_index, 3);
        leader.tracker.lock().record_peer_control_outcome(
            "follower",
            term,
            plan1.sent_is_delta,
            plan1.sent_matched_base,
            plan1.sent_last_index,
            Some(&reply1),
            true,
        );

        let follower_writes_after_sync = follower.control_log().disk_write_count();
        assert_eq!(follower_writes_after_sync, 1);

        // Steady-state heartbeat sends 0 entries and performs 0 disk reads/writes on both nodes!
        for _ in 0..5 {
            let mut cache = None;
            let (commit_idx, last_idx, _) = leader.control_log().summary().unwrap();
            let steady = leader.prepare_peer_heartbeat(
                "follower", term, 0, 0, 5_000, commit_idx, last_idx, &mut cache,
            );
            assert!(steady.sent_is_delta);
            assert!(
                steady.request.control_plane_entries.is_empty(),
                "steady-state heartbeat must send 0 control-plane entries"
            );
            let reply = follower.handle_heartbeat(steady.request);
            assert!(reply.accepted);
            assert_eq!(reply.peer_control_plane_last_index, 3);
            leader.tracker.lock().record_peer_control_outcome(
                "follower",
                term,
                steady.sent_is_delta,
                steady.sent_matched_base,
                steady.sent_last_index,
                Some(&reply),
                true,
            );
        }
        assert_eq!(
            leader.control_log().disk_read_count(),
            leader_reads_after_seed
        );
        assert_eq!(
            follower.control_log().disk_read_count(),
            follower_reads_before
        );
        assert_eq!(
            follower.control_log().disk_write_count(),
            follower_writes_after_sync,
            "steady-state heartbeats must perform 0 disk rewrites"
        );

        // Append 2 new entries on leader; lagging follower must receive ONLY [4, 5].
        let e4 = leader.control_log().append(term, kind, vec![4]).unwrap();
        let e5 = leader.control_log().append(term, kind, vec![5]).unwrap();
        let mut cache = None;
        let (commit_idx, last_idx, _) = leader.control_log().summary().unwrap();
        let delta_plan = leader.prepare_peer_heartbeat(
            "follower", term, 0, 0, 5_000, commit_idx, last_idx, &mut cache,
        );
        assert!(delta_plan.sent_is_delta);
        assert_eq!(
            delta_plan
                .request
                .control_plane_entries
                .iter()
                .map(|e| e.index)
                .collect::<Vec<_>>(),
            vec![4, 5],
            "lagging follower must receive ONLY the missing delta suffix"
        );
        let delta_reply = follower.handle_heartbeat(delta_plan.request);
        assert!(delta_reply.accepted);
        assert_eq!(delta_reply.peer_control_plane_last_index, 5);
        leader.tracker.lock().record_peer_control_outcome(
            "follower",
            term,
            delta_plan.sent_is_delta,
            delta_plan.sent_matched_base,
            delta_plan.sent_last_index,
            Some(&delta_reply),
            true,
        );
        assert_eq!(
            follower.control_log().entries().unwrap(),
            leader.control_log().entries().unwrap()
        );
        assert_eq!(follower.control_log().commit_index().unwrap(), 3);

        // Leader commits up to 5 and sends commit-only 0-entry heartbeat.
        leader.control_log().commit_entry(&e4).unwrap();
        leader.control_log().commit_entry(&e5).unwrap();
        let mut cache = None;
        let (commit_idx, last_idx, _) = leader.control_log().summary().unwrap();
        let commit_hb = leader.prepare_peer_heartbeat(
            "follower", term, 0, 0, 5_000, commit_idx, last_idx, &mut cache,
        );
        assert!(commit_hb.request.control_plane_entries.is_empty());
        assert_eq!(commit_hb.request.control_plane_commit_index, 5);
        let commit_reply = follower.handle_heartbeat(commit_hb.request);
        assert!(commit_reply.accepted);
        assert_eq!(follower.control_log().commit_index().unwrap(), 5);
        assert_eq!(follower.cached_control_plane_commit_index(), 5);
    }

    #[test]
    fn delta_heartbeats_resync_conflicting_or_gapped_followers_and_support_legacy_full_only_peers()
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let open = |id: &str| {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(
                dir.path().join(format!("{id}.rdb")),
            ))
            .expect("runtime");
            let cfg = SupervisorConfig::from_failover_profile(
                id,
                format!("http://{id}:5001"),
                vec![
                    SupervisorPeer::data("leader", "http://leader:5001"),
                    SupervisorPeer::data("follower", "http://follower:5001"),
                    SupervisorPeer::data("legacy", "http://legacy:5001"),
                ],
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            SupervisorNode::new_data_with_inventory(rt, cfg, Some("inv-resync".into()))
        };

        let leader = open("leader");
        let follower = open("follower");
        let kind = DurableControlPlaneKind::OwnershipTransition;

        // Shared committed entry 1 in term 1; follower also has conflicting uncommitted [2(t1), 3(t1)].
        let e1 = leader.control_log().append(1, kind, vec![1]).unwrap();
        leader.control_log().commit_entry(&e1).unwrap();
        follower
            .control_log()
            .replicate_entries(
                &[
                    e1.clone(),
                    DurableControlPlaneEntry {
                        index: 2,
                        term: 1,
                        kind,
                        payload: b"stale-2".to_vec(),
                    },
                    DurableControlPlaneEntry {
                        index: 3,
                        term: 1,
                        kind,
                        payload: b"stale-3".to_vec(),
                    },
                ],
                1,
            )
            .unwrap();

        // Leader advances to term 2 (clearing peer_control_match_index) and appends 2(t2).
        leader.adopt_term(2).unwrap();
        let e2 = leader
            .control_log()
            .append(2, kind, b"new-2".to_vec())
            .unwrap();
        leader.control_log().commit_entry(&e2).unwrap();

        let mut cache = None;
        let (commit_idx, last_idx, _) = leader.control_log().summary().unwrap();
        let resync = leader
            .prepare_peer_heartbeat("follower", 2, 0, 0, 5_000, commit_idx, last_idx, &mut cache);
        assert!(!resync.sent_is_delta);
        assert_eq!(resync.request.control_plane_entries.len(), 2);
        let reply = follower.handle_heartbeat(resync.request);
        assert!(reply.accepted);
        assert_eq!(reply.peer_control_plane_last_index, 2);
        assert_eq!(
            follower.control_log().load_state().unwrap(),
            leader.control_log().load_state().unwrap()
        );
        leader.tracker.lock().record_peer_control_outcome(
            "follower",
            2,
            resync.sent_is_delta,
            resync.sent_matched_base,
            resync.sent_last_index,
            Some(&reply),
            true,
        );

        // Simulate a gap: leader thinks follower is at 4 while follower is still at 2.
        let e3 = leader
            .control_log()
            .append(2, kind, b"new-3".to_vec())
            .unwrap();
        let e4 = leader
            .control_log()
            .append(2, kind, b"new-4".to_vec())
            .unwrap();
        let e5 = leader
            .control_log()
            .append(2, kind, b"new-5".to_vec())
            .unwrap();
        leader.control_log().commit_entry(&e3).unwrap();
        leader.control_log().commit_entry(&e4).unwrap();
        leader.control_log().commit_entry(&e5).unwrap();
        leader
            .tracker
            .lock()
            .peer_control_match_index
            .insert("follower".into(), (2, 4));

        let mut cache = None;
        let (commit_idx, last_idx, _) = leader.control_log().summary().unwrap();
        let gap_plan = leader
            .prepare_peer_heartbeat("follower", 2, 0, 0, 5_000, commit_idx, last_idx, &mut cache);
        assert_eq!(
            gap_plan
                .request
                .control_plane_entries
                .iter()
                .map(|e| e.index)
                .collect::<Vec<_>>(),
            vec![5]
        );
        let gap_reply = follower.handle_heartbeat(gap_plan.request);
        assert!(
            !gap_reply.accepted,
            "follower must reject delta heartbeat with a missing index gap"
        );
        assert_eq!(gap_reply.peer_control_plane_last_index, 2);
        leader.tracker.lock().record_peer_control_outcome(
            "follower",
            2,
            gap_plan.sent_is_delta,
            gap_plan.sent_matched_base,
            gap_plan.sent_last_index,
            Some(&gap_reply),
            true,
        );

        // Next heartbeat automatically falls back to full resync and converges cleanly.
        let mut cache = None;
        let (commit_idx, last_idx, _) = leader.control_log().summary().unwrap();
        let catchup = leader
            .prepare_peer_heartbeat("follower", 2, 0, 0, 5_000, commit_idx, last_idx, &mut cache);
        assert!(!catchup.sent_is_delta);
        assert_eq!(catchup.request.control_plane_entries.len(), 5);
        let catchup_reply = follower.handle_heartbeat(catchup.request);
        assert!(catchup_reply.accepted);
        assert_eq!(catchup_reply.peer_control_plane_last_index, 5);
        assert_eq!(
            follower.control_log().load_state().unwrap(),
            leader.control_log().load_state().unwrap()
        );

        // Simulate a legacy managed follower that rejects delta/empty heartbeats
        // even when caught up: after 2 rejections in the same term, leader pins
        // that peer to full-log compatibility mode without ping-ponging.
        let legacy_reply = |accepted: bool| SupervisorHeartbeatReply {
            accepted,
            peer_term: 2,
            peer_control_plane_last_index: 5,
            peer_id: "legacy".into(),
            ..Default::default()
        };
        for _ in 0..2 {
            let mut cache = None;
            let full = leader.prepare_peer_heartbeat("legacy", 2, 0, 0, 5_000, 5, 5, &mut cache);
            assert!(!full.sent_is_delta);
            assert_eq!(full.request.control_plane_entries.len(), 5);
            leader.tracker.lock().record_peer_control_outcome(
                "legacy",
                2,
                full.sent_is_delta,
                full.sent_matched_base,
                full.sent_last_index,
                Some(&legacy_reply(true)),
                true,
            );

            let mut cache = None;
            let delta = leader.prepare_peer_heartbeat("legacy", 2, 0, 0, 5_000, 5, 5, &mut cache);
            assert!(delta.sent_is_delta);
            assert!(delta.request.control_plane_entries.is_empty());
            leader.tracker.lock().record_peer_control_outcome(
                "legacy",
                2,
                delta.sent_is_delta,
                delta.sent_matched_base,
                delta.sent_last_index,
                Some(&legacy_reply(false)),
                true,
            );
        }
        // Now pinned to full-log mode for term 2 even after accepting a full heartbeat.
        let mut cache = None;
        let pinned1 = leader.prepare_peer_heartbeat("legacy", 2, 0, 0, 5_000, 5, 5, &mut cache);
        assert!(!pinned1.sent_is_delta);
        assert_eq!(pinned1.request.control_plane_entries.len(), 5);
        leader.tracker.lock().record_peer_control_outcome(
            "legacy",
            2,
            pinned1.sent_is_delta,
            pinned1.sent_matched_base,
            pinned1.sent_last_index,
            Some(&legacy_reply(true)),
            true,
        );
        let mut cache = None;
        let pinned2 = leader.prepare_peer_heartbeat("legacy", 2, 0, 0, 5_000, 5, 5, &mut cache);
        assert!(!pinned2.sent_is_delta);
        assert_eq!(pinned2.request.control_plane_entries.len(), 5);
    }

    #[test]
    fn supervisor_loop_sleep_delay_charges_sharded_cluster_ticks() {
        let interval = Duration::from_millis(200);
        // Non-inventory ShardedCluster leader spent 100ms in quorum_grace: sleep only 100ms.
        assert_eq!(
            supervisor_loop_sleep_delay(
                false,
                SupervisorMode::ShardedCluster,
                interval,
                interval,
                Duration::from_millis(100),
            ),
            Duration::from_millis(100)
        );
        // Follower with 15ms left before election timeout sleeps only 15ms (not 200ms).
        assert_eq!(
            supervisor_loop_sleep_delay(
                false,
                SupervisorMode::ShardedCluster,
                Duration::from_millis(15),
                interval,
                Duration::ZERO,
            ),
            Duration::from_millis(15)
        );
        // PrimaryReplica non-inventory preserves legacy interval spacing.
        assert_eq!(
            supervisor_loop_sleep_delay(
                false,
                SupervisorMode::PrimaryReplica,
                interval,
                interval,
                Duration::from_millis(80),
            ),
            interval
        );
    }

    #[tokio::test]
    async fn remove_dynamic_peer_clears_peer_channel_and_tracker_state() {
        let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
        let cfg = SupervisorConfig::from_failover_profile(
            "node-1",
            "http://127.0.0.1:56101",
            vec![SupervisorPeer::data("node-2", "http://127.0.0.1:56102")],
            FailoverProfile::AGGRESSIVE,
        );
        let sup = SupervisorNode::new_data(rt, cfg);
        let dyn_addr = "http://127.0.0.1:56103".to_string();
        sup.add_dynamic_peer(SupervisorPeer::data("node-3", &dyn_addr));
        let channel = Endpoint::from_shared(dyn_addr.clone())
            .expect("valid endpoint")
            .connect_lazy();
        sup.peer_channels.lock().insert(dyn_addr.clone(), channel);
        {
            let mut tracker = sup.tracker.lock();
            tracker
                .peer_last_seen
                .insert("node-3".into(), Instant::now());
            tracker
                .peer_range_watermarks
                .insert(("node-3".into(), "orders".into(), 1), (1, 42, 1, false));
            tracker
                .peer_control_match_index
                .insert("node-3".into(), (1, 7));
        }

        assert!(sup.remote_peers().iter().any(|p| p.id == "node-3"));
        sup.remove_dynamic_peer("node-3");

        assert!(!sup.remote_peers().iter().any(|p| p.id == "node-3"));
        assert!(!sup.is_voter("node-3"));
        assert!(!sup.peer_channels.lock().contains_key(&dyn_addr));
        let tracker = sup.tracker.lock();
        assert!(!tracker.peer_last_seen.contains_key("node-3"));
        assert!(!tracker
            .peer_range_watermarks
            .keys()
            .any(|(peer, _, _)| peer == "node-3"));
        assert!(!tracker.peer_control_match_index.contains_key("node-3"));
        drop(tracker);

        // Removing a static bootstrap peer also excludes it from remote_peers and voting.
        sup.remove_dynamic_peer("node-2");
        assert!(!sup.remote_peers().iter().any(|p| p.id == "node-2"));
        assert!(!sup.is_voter("node-2"));
    }

    #[test]
    fn voter_reconfig_log_hydration_enforces_joint_quorum_and_rolls_back_on_truncation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("n2.rdb")))
            .expect("runtime");
        let cfg = SupervisorConfig::from_failover_profile(
            "n2",
            "http://127.0.0.1:56202",
            vec![
                SupervisorPeer::data("n1", "http://127.0.0.1:56201"),
                SupervisorPeer::data("n2", "http://127.0.0.1:56202"),
                SupervisorPeer::data("n3", "http://127.0.0.1:56203"),
            ],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data(rt, cfg);

        let old_voters: BTreeMap<String, VoterMember> = [
            ("n1", VoterMember::data_voter("n1", "r1")),
            ("n2", VoterMember::data_voter("n2", "r2")),
            ("n3", VoterMember::data_voter("n3", "r3")),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        let new_voters: BTreeMap<String, VoterMember> = [
            ("n1", VoterMember::data_voter("n1", "r1")),
            ("n2", VoterMember::data_voter("n2", "r2")),
            ("n4", VoterMember::data_voter("n4", "r3")),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        let peer_addrs: BTreeMap<String, String> = [
            ("n1", "http://127.0.0.1:56201"),
            ("n2", "http://127.0.0.1:56202"),
            ("n3", "http://127.0.0.1:56203"),
            ("n4", "http://127.0.0.1:56204"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();

        sup.ensure_voter_machine_initialized(
            old_voters.clone(),
            VoterReconfigPolicy::default(),
            peer_addrs.clone(),
        )
        .expect("init baseline");

        // Replicate uncommitted Joint config (index 1, commit_index 0).
        let joint_entry = VoterReconfigLogEntry {
            config: VoterConfig::Joint {
                old_voters: old_voters.clone(),
                new_voters,
            },
            phase: VoterReconfigPhase::JointPendingCommit,
            policy: VoterReconfigPolicy::default(),
            peer_addrs: peer_addrs.clone(),
        };
        let payload = serde_json::to_vec(&joint_entry).expect("serialize joint");
        let reply = sup.handle_heartbeat(SupervisorHeartbeatRequest {
            leader_id: "n1".into(),
            leader_addr: "http://127.0.0.1:56201".into(),
            term: 1,
            control_plane_commit_index: 0,
            control_plane_entries: vec![SupervisorControlPlaneEntry {
                index: 1,
                term: 1,
                kind: u32::from(DurableControlPlaneKind::MembershipChange.as_u8()),
                payload,
            }],
            ..Default::default()
        });
        assert!(reply.accepted);
        let snap = sup.voter_reconfig_snapshot().expect("snapshot");
        assert_eq!(snap.phase, VoterReconfigPhase::JointPendingCommit);
        assert!(sup.is_voter("n4"));
        assert!(sup.remote_peers().iter().any(|p| p.id == "n4"));

        // Joint quorum requires BOTH C_old majority AND C_new majority.
        let id_set =
            |ids: &[&str]| -> BTreeSet<String> { ids.iter().map(|s| (*s).to_owned()).collect() };
        assert!(!sup.has_voter_quorum(&id_set(&["n1", "n3"])));
        assert!(!sup.has_voter_quorum(&id_set(&["n2", "n4"])));
        assert!(sup.has_voter_quorum(&id_set(&["n1", "n2"])));
        assert!(sup.has_voter_quorum(&id_set(&["n2", "n3", "n4"])));

        // New term leader overwrites uncommitted index 1 -> automatic rollback to C_old!
        let truncate_reply = sup.handle_heartbeat(SupervisorHeartbeatRequest {
            leader_id: "n1".into(),
            leader_addr: "http://127.0.0.1:56201".into(),
            term: 2,
            control_plane_commit_index: 1,
            control_plane_entries: vec![SupervisorControlPlaneEntry {
                index: 1,
                term: 2,
                kind: u32::from(DurableControlPlaneKind::LeaderConfiguration.as_u8()),
                payload: b"term=2;leader=n1".to_vec(),
            }],
            ..Default::default()
        });
        assert!(truncate_reply.accepted);
        let rolled = sup.voter_reconfig_snapshot().expect("rolled back");
        assert_eq!(rolled.phase, VoterReconfigPhase::Stable);
        assert_eq!(rolled.active_config, VoterConfig::Single(old_voters));
        assert!(!sup.is_voter("n4"));
    }

    #[test]
    fn witness_voter_counts_in_quorum_but_is_refused_as_election_candidate() {
        let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
        let cfg = SupervisorConfig::from_failover_profile(
            "n1",
            "http://127.0.0.1:56301",
            vec![
                SupervisorPeer::data("n2", "http://127.0.0.1:56302"),
                SupervisorPeer::witness("w1", "http://127.0.0.1:56303"),
            ],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data(rt, cfg);
        let voters: BTreeMap<String, VoterMember> = [
            ("n1", VoterMember::data_voter("n1", "r1")),
            ("n2", VoterMember::data_voter("n2", "r2")),
            ("w1", VoterMember::witness_voter("w1", "r3")),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        sup.ensure_voter_machine_initialized(
            voters,
            VoterReconfigPolicy::default(),
            BTreeMap::new(),
        )
        .expect("init witness config");

        assert!(sup.is_voter("w1"));
        assert!(!sup.is_electable_voter("w1"));
        assert!(sup.is_electable_voter("n2"));
        let quorum: BTreeSet<String> = ["n1", "w1"].into_iter().map(str::to_owned).collect();
        assert!(sup.has_voter_quorum(&quorum));

        let refused = sup.handle_request_vote(SupervisorVoteRequest {
            candidate_id: "w1".into(),
            term: 2,
            last_log_lsn: 100,
            dry_run: false,
            candidate_addr: "http://127.0.0.1:56303".into(),
        });
        assert!(!refused.granted);
        assert_eq!(refused.refusal_reason, "not_voter");
    }
}
