use crate::cluster::LiveClusterCoordinator;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use reddb_file::{
    DurableControlPlaneEntry, DurableControlPlaneKind, FileControlPlaneLog, FileTermStore,
    FileWatermarkStore,
};
use reddb_grpc_proto::supervisor::red_db_supervisor_client::RedDbSupervisorClient;
use reddb_grpc_proto::supervisor::{
    self as sp, SupervisorControlPlaneEntry, SupervisorControlPlaneProposal,
    SupervisorControlPlaneReply, SupervisorHeartbeatReply, SupervisorHeartbeatRequest,
    SupervisorSignalFrame, SupervisorSignalMessage, SupervisorSignalReply, SupervisorStatusReply,
    SupervisorSwitchoverReply, SupervisorSwitchoverRequest, SupervisorVoteReply,
    SupervisorVoteRequest,
};
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};
use tonic::transport::Endpoint;
use tonic::Request;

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

macro_rules! sup_log {
    ($lvl:ident, $($t:tt)*) => {
        tracing::$lvl!(target: "reddb::replication::supervisor", $($t)*)
    };
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupervisorPeer {
    pub id: String,
    pub addr: String,
    pub kind: MemberKind,
}

impl SupervisorPeer {
    fn new(id: impl Into<String>, addr: impl Into<String>, kind: MemberKind) -> Self {
        Self {
            id: id.into(),
            addr: normalize_endpoint_addr(&addr.into()),
            kind,
        }
    }

    pub fn data(id: impl Into<String>, addr: impl Into<String>) -> Self {
        Self::new(id, addr, MemberKind::Data)
    }

    pub fn witness(id: impl Into<String>, addr: impl Into<String>) -> Self {
        Self::new(id, addr, MemberKind::Witness)
    }

    pub fn to_member(&self) -> Member {
        match self.kind {
            MemberKind::Data => Member::data_voting(&self.id),
            MemberKind::Witness => Member::witness(&self.id),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SupervisorMode {
    #[default]
    PrimaryReplica,
    ShardedCluster,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupervisorConfig {
    pub node_id: String,
    pub advertise_addr: String,
    pub peers: Vec<SupervisorPeer>,
    pub heartbeat_interval_ms: u64,
    pub election_timeout_base_ms: u64,
    pub election_timeout_jitter_ms: u64,
    pub lease_window_ms: u64,
    pub lease_safety_margin_ms: u64,
    pub self_fence_on_quorum_loss: bool,
    pub shared_secret: Option<String>,
    pub mode: SupervisorMode,
    pub cluster_id: Option<String>,
    pub failure_domains: BTreeMap<String, String>,
}

impl SupervisorConfig {
    pub fn from_failover_profile(
        node_id: impl Into<String>,
        advertise_addr: impl Into<String>,
        peers: Vec<SupervisorPeer>,
        profile: FailoverProfile,
    ) -> Self {
        let lm = profile.lease_safety_margin_ms();
        let eb = profile.promotion_grace_ms.max(250);
        Self {
            node_id: node_id.into(),
            advertise_addr: normalize_endpoint_addr(&advertise_addr.into()),
            peers,
            heartbeat_interval_ms: (lm / 6).clamp(50, 1_000),
            election_timeout_base_ms: eb,
            election_timeout_jitter_ms: (eb / 4).clamp(100, 1_000),
            lease_window_ms: profile.lease_window_ms,
            lease_safety_margin_ms: lm,
            self_fence_on_quorum_loss: true,
            shared_secret: None,
            mode: SupervisorMode::PrimaryReplica,
            cluster_id: None,
            failure_domains: BTreeMap::new(),
        }
    }

    pub fn from_env(
        default_node_id: &str,
        default_advertise_addr: &str,
        profile: FailoverProfile,
        require_for_witness: bool,
    ) -> Result<Option<Self>, String> {
        let peers = match env_non_empty("REDDB_SUPERVISOR_PEERS") {
            Some(raw) => parse_supervisor_peers(&raw)?,
            None if require_for_witness => Vec::new(),
            None => return Ok(None),
        };
        let node_id = env_non_empty("REDDB_NODE_ID").unwrap_or_else(|| default_node_id.to_string());
        let advertise_addr = env_non_empty("REDDB_GRPC_ADVERTISE_ADDR")
            .unwrap_or_else(|| default_advertise_addr.to_string());

        let mut cfg = Self::from_failover_profile(node_id, advertise_addr, peers, profile);
        let c = &mut cfg;
        let opt = |sfx, min: u64, slot: &mut u64| -> Result<(), String> {
            if let Some(v) = parse_env_u64(&format!("REDDB_SUPERVISOR_{sfx}"))? {
                *slot = v.max(min);
            }
            Ok(())
        };
        opt("HEARTBEAT_MS", 20, &mut c.heartbeat_interval_ms)?;
        opt("ELECTION_TIMEOUT_MS", 60, &mut c.election_timeout_base_ms)?;
        opt("ELECTION_JITTER_MS", 0, &mut c.election_timeout_jitter_ms)?;
        opt("LEASE_WINDOW_MS", 100, &mut c.lease_window_ms)?;
        opt("LEASE_SAFETY_MARGIN_MS", 80, &mut c.lease_safety_margin_ms)?;
        c.shared_secret = env_trimmed("REDDB_SUPERVISOR_SHARED_SECRET");
        c.cluster_id = env_trimmed("REDDB_CLUSTER_ID");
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

    pub fn remote_peers(&self) -> Vec<SupervisorPeer> {
        self.peers
            .iter()
            .filter(|peer| peer.id != self.node_id)
            .cloned()
            .collect()
    }
}

pub fn parse_supervisor_peers(raw: &str) -> Result<Vec<SupervisorPeer>, String> {
    let mut peers: Vec<SupervisorPeer> = Vec::new();
    for entry in raw.split(',').map(str::trim).filter(|e| !e.is_empty()) {
        let (kp, rest) = if let Some(r) = entry.strip_prefix("witness:") {
            (Some(MemberKind::Witness), r)
        } else if let Some(r) = entry.strip_prefix("data:") {
            (Some(MemberKind::Data), r)
        } else {
            (None, entry)
        };
        let (id_raw, addr_kind) = rest.split_once('=').ok_or_else(|| {
            format!("invalid supervisor peer `{entry}` (expected `id=http://host:port[|witness]`)")
        })?;
        let id = id_raw.trim();
        if id.is_empty() {
            return Err(format!("supervisor peer `{entry}` has an empty node id"));
        }
        let (addr_raw, ks) = match addr_kind.rsplit_once('|') {
            Some((a, k)) => match k.trim().to_ascii_lowercase().as_str() {
                "witness" => (a, Some(MemberKind::Witness)),
                "data" => (a, Some(MemberKind::Data)),
                other => {
                    return Err(format!(
                        "invalid supervisor peer kind `{other}` in `{entry}` (expected `data` or `witness`)"
                    ));
                }
            },
            None => (addr_kind, None),
        };
        if addr_raw.trim().is_empty() {
            return Err(format!("supervisor peer `{entry}` has an empty address"));
        }
        let addr = reddb_wire::grpc_endpoint(addr_raw).unwrap_or_else(|m| {
            tracing::error!("supervisor peer `{id}`: {m}; nothing connects to it");
            String::new()
        });
        let kind = ks.or(kp).unwrap_or(MemberKind::Data);
        if !peers.iter().any(|p| p.id == id) {
            peers.push(SupervisorPeer {
                id: id.into(),
                addr,
                kind,
            });
        }
    }
    Ok(peers)
}

fn normalize_endpoint_addr(raw: &str) -> String {
    reddb_wire::grpc_endpoint(raw).unwrap_or_default()
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn env_trimmed(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn cert_subject(node_id: &str) -> String {
    if node_id.contains('=') {
        node_id.to_string()
    } else {
        format!("CN={node_id}")
    }
}

fn parse_cp_kind(kind: u32) -> Option<DurableControlPlaneKind> {
    u8::try_from(kind)
        .ok()
        .and_then(|v| DurableControlPlaneKind::from_u8(v).ok())
}

fn proto_cp_entries(entries: Vec<DurableControlPlaneEntry>) -> Vec<SupervisorControlPlaneEntry> {
    entries
        .into_iter()
        .map(|e| SupervisorControlPlaneEntry {
            index: e.index,
            term: e.term,
            kind: e.kind.as_u8() as u32,
            payload: e.payload,
        })
        .collect()
}

fn parse_env_u64(name: &str) -> Result<Option<u64>, String> {
    let Some(raw) = env_non_empty(name) else {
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

static LEASE_CLOCK: LazyLock<(Instant, u64)> = LazyLock::new(|| {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    (
        Instant::now(),
        now.map_or(0, |time| time.as_millis() as u64),
    )
});

fn ms(v: u64) -> Duration {
    Duration::from_millis(v)
}

fn lease_clock_ms() -> u64 {
    let (start, start_ms) = *LEASE_CLOCK;
    start_ms + start.elapsed().as_millis() as u64
}

fn lease_clock_instant(clock_ms: u64) -> Option<Instant> {
    let (start, start_ms) = *LEASE_CLOCK;
    (clock_ms <= lease_clock_ms())
        .then_some(clock_ms)?
        .checked_sub(start_ms)
        .map(|d| start + ms(d))
}

#[derive(Clone, Copy)]
struct Now(Instant);

impl Default for Now {
    fn default() -> Self {
        Self(Instant::now())
    }
}

impl std::ops::Deref for Now {
    type Target = Instant;
    fn deref(&self) -> &Instant {
        &self.0
    }
}

#[derive(Default)]
struct SupervisorTracker {
    leader_id: Option<String>,
    leader_addr: Option<String>,
    is_control_leader: bool,
    last_leader_contact: Now,
    lease_deadline: Option<Instant>,
    cluster_lease_deadline: Option<Instant>,
    peers_reachable: u32,
    peer_last_seen: HashMap<String, Instant>,
    peer_lease_clock: HashMap<String, u64>,
    heartbeat_seq: u64,
    peer_heartbeat_seq: HashMap<String, u64>,
    peer_range_watermarks: HashMap<(String, String, u64), (u64, u64, u64, bool)>,
    peer_watermark_requested_at: HashMap<String, Instant>,
    peer_control_match_index: HashMap<String, (u64, u64)>,
    peer_delta_rejects: HashMap<String, (u64, u8)>,
    peer_requires_full_control_log: HashMap<String, u64>,
    synced_control_leader: Option<(String, u64)>,
    election_round: u64,
    commit_watermark_cache: u64,
    ownership_epoch: u64,
    received_signals: VecDeque<ReceivedSignal>,
}

#[derive(Clone, Copy)]
struct HbCtx {
    term: u64,
    wm: u64,
    head: u64,
    lease_ms: u64,
    cp_commit: u64,
    cp_last: u64,
}

struct PeerHeartbeatPlan {
    request: SupervisorHeartbeatRequest,
    sent: (bool, u64, u64),
}

impl SupervisorTracker {
    fn new(now: Instant, commit_watermark_cache: u64, ownership_epoch: u64) -> Self {
        Self {
            last_leader_contact: Now(now),
            commit_watermark_cache,
            ownership_epoch,
            received_signals: VecDeque::with_capacity(64),
            ..Default::default()
        }
    }

    fn renew_leader(&mut self, deadline: Instant, node_id: &str, addr: &str, sharded: bool) {
        self.lease_deadline = Some(deadline);
        if sharded {
            self.cluster_lease_deadline = Some(deadline);
        }
        self.leader_id = Some(node_id.to_string());
        self.leader_addr = Some(addr.to_string());
    }

    fn mark_promoted(
        &mut self,
        term: u64,
        node_id: &str,
        addr: &str,
        deadline: Instant,
        sharded: bool,
    ) {
        if sharded {
            self.is_control_leader = true;
            self.peer_range_watermarks.clear();
        }
        self.reset_control_sync_for_term(term);
        self.renew_leader(deadline, node_id, addr, sharded);
        self.ownership_epoch = self.ownership_epoch.saturating_add(1);
    }

    fn step_down(&mut self) {
        self.is_control_leader = false;
        self.clear_leader_control_sync();
    }

    fn has_fresh_leader(&self, timeout_ms: u64) -> bool {
        self.leader_id.is_some() && self.last_leader_contact.elapsed() < ms(timeout_ms)
    }

    fn clear_leader_control_sync(&mut self) {
        self.peer_control_match_index.clear();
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

    fn record_peer_heartbeat_reply(
        &mut self,
        peer: &str,
        term: u64,
        sent: (bool, u64, u64),
        at: Instant,
        reply: Option<&SupervisorHeartbeatReply>,
        (managed, sharded): (bool, bool),
    ) {
        self.record_peer_control_outcome(peer, term, sent, reply, managed);
        let Some(reply) = reply else {
            return;
        };
        if sharded {
            self.record_peer_watermarks(peer, at, term, reply);
        }
        if !managed || (reply.accepted && reply.peer_id == peer) {
            let id = if reply.peer_id.is_empty() {
                peer.to_owned()
            } else {
                reply.peer_id.clone()
            };
            let clock = self.peer_lease_clock.entry(id.clone()).or_default();
            *clock = reply.lease_clock_ms.max(*clock);
            self.heartbeat_seq = self.heartbeat_seq.wrapping_add(1);
            self.peer_heartbeat_seq
                .insert(id.clone(), self.heartbeat_seq);
            self.peer_last_seen.insert(id, Instant::now());
        }
    }

    fn record_peer_control_outcome(
        &mut self,
        peer: &str,
        term: u64,
        (delta, base, last): (bool, u64, u64),
        reply: Option<&SupervisorHeartbeatReply>,
        enforce_id: bool,
    ) {
        let Some(r) = reply else {
            self.peer_control_match_index.remove(peer);
            return;
        };
        if enforce_id && r.peer_id != peer {
            return;
        }
        let r_last = r.peer_control_plane_last_index;
        if r.peer_term != term || !r.accepted || r_last < last {
            self.peer_control_match_index.remove(peer);
            if r.peer_term == term && !r.accepted && delta && base > 0 && r_last >= base {
                let next = match self.peer_delta_rejects.get(peer) {
                    Some(&(t, c)) if t == term => c.saturating_add(1),
                    _ => 1,
                };
                self.peer_delta_rejects.insert(peer.into(), (term, next));
                if next >= 2 {
                    self.peer_requires_full_control_log
                        .insert(peer.into(), term);
                }
            }
            return;
        }
        if delta {
            self.peer_delta_rejects.remove(peer);
        }
        let m = &mut self.peer_control_match_index;
        if !matches!(m.get(peer), Some(&(t, prev)) if t == term && last <= prev) {
            m.insert(peer.into(), (term, last));
        }
    }

    fn record_peer_watermarks(
        &mut self,
        peer: &str,
        at: Instant,
        term: u64,
        r: &SupervisorHeartbeatReply,
    ) {
        let reqs = &mut self.peer_watermark_requested_at;
        if reqs.get(peer).is_some_and(|t| *t > at) {
            return;
        }
        reqs.insert(peer.into(), at);
        let wm = &mut self.peer_range_watermarks;
        wm.retain(|(id, _, _), _| id != peer);
        if r.accepted && r.peer_id == peer && r.peer_term == term {
            for w in &r.peer_range_watermarks {
                let k = (peer.into(), w.collection.clone(), w.range_id);
                let v = (
                    w.applied_term,
                    w.applied_lsn,
                    w.applied_epoch,
                    w.pending_write,
                );
                wm.insert(k, v);
            }
        }
    }

    fn remove_peer(&mut self, id: &str) {
        self.peer_last_seen.remove(id);
        self.peer_lease_clock.remove(id);
        self.peer_heartbeat_seq.remove(id);
        self.peer_watermark_requested_at.remove(id);
        self.peer_control_match_index.remove(id);
        self.peer_delta_rejects.remove(id);
        self.peer_requires_full_control_log.remove(id);
        self.peer_range_watermarks.retain(|(p, _, _), _| p != id);
    }
}

pub struct SupervisorNode {
    config: SupervisorConfig,
    inventory_id: Option<String>,
    managed_ballot: Mutex<Option<(u64, Instant)>>,
    profile: SupervisorProfileInner,
    tracker: Mutex<SupervisorTracker>,
    cluster_coordinator: Mutex<Option<Weak<LiveClusterCoordinator>>>,
    peer_channels: Mutex<HashMap<String, tonic::transport::Channel>>,
    dynamic_peers: Mutex<Vec<SupervisorPeer>>,
    removed_peers: Mutex<HashSet<String>>,
    cached_cp_commit_index: AtomicU64,
    outbound_auth: ReplicaRequestAuth,
    shutdown: Arc<AtomicBool>,
    wake: Arc<Notify>,
    loop_handle: Mutex<Option<JoinHandle<()>>>,
}

pub(crate) enum ForwardQueryError {
    Connect(String),
    Dispatched(String),
    TooLarge { message: String, sent: bool },
}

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

macro_rules! define_peer_rpcs {
    ($($vis:vis $fn_name:ident => $method:ident ($req:ty) -> $resp:ty, $label:literal, $evict:expr;)*) => {
        $(
            $vis async fn $fn_name(
                &self,
                addr: &str,
                req: $req,
                timeout: Duration,
            ) -> Result<$resp, String> {
                let mut client = supervisor_client(self.peer_channel(addr, timeout).await?);
                let req = self.decorate_outbound(req);
                self.finish_peer_rpc(addr, timeout, $label, $evict, client.$method(req))
                    .await
            }
        )*
    };
}

impl SupervisorNode {
    fn build(
        config: SupervisorConfig,
        inventory_id: Option<String>,
        profile: SupervisorProfileInner,
        tracker: SupervisorTracker,
        initial_cp_commit_index: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            inventory_id,
            managed_ballot: Mutex::new(None),
            profile,
            tracker: Mutex::new(tracker),
            cluster_coordinator: Mutex::new(None),
            peer_channels: Mutex::new(HashMap::new()),
            dynamic_peers: Mutex::new(Vec::new()),
            removed_peers: Mutex::new(HashSet::new()),
            cached_cp_commit_index: AtomicU64::new(initial_cp_commit_index),
            outbound_auth: ReplicaRequestAuth::from_env().unwrap_or_default(),
            shutdown: Arc::new(AtomicBool::new(false)),
            wake: Arc::new(Notify::new()),
            loop_handle: Mutex::new(None),
        })
    }

    pub fn new_data(runtime: RedDBRuntime, config: SupervisorConfig) -> Arc<Self> {
        Self::new_data_with_inventory(runtime, config, None)
    }

    pub(crate) fn new_data_with_inventory(
        runtime: RedDBRuntime,
        config: SupervisorConfig,
        inventory_id: Option<String>,
    ) -> Arc<Self> {
        let c = &config;
        let path = runtime.db().options().data_path.clone().unwrap_or_else(|| {
            let name = format!("reddb-supervisor-{}-{}.rdb", std::process::id(), c.node_id);
            reddb_file::host::temp_dir().join(name)
        });
        let lv_path = reddb_file::election_last_vote_path(&path);
        let lvs = FileLastVoteStore::new(&lv_path);
        let voter = Voter::new(c.node_id.clone(), FileLastVoteStore::new(&lv_path));
        let wm = FileWatermarkStore::new(&reddb_file::witness_watermark_path(&lv_path));
        let cl = FileControlPlaneLog::new(&reddb_file::control_plane_log_path(&path));
        if let Ok(v) = lvs.load() {
            if v.term > runtime.current_replication_term() {
                let _ = runtime.adopt_replication_term(v.term);
            }
        }
        let sharded = c.mode == SupervisorMode::ShardedCluster;
        let role = runtime.replication_role();
        let standalone_lsn = (sharded && matches!(role, ReplicationRole::Standalone))
            .then(|| runtime.current_durable_logical_lsn());
        let (init_cp, now) = (cl.commit_index().unwrap_or(0), Instant::now());
        let mut tr = SupervisorTracker::new(now, wm.load_file().unwrap_or(0), 1);
        let unmanaged = sharded && inventory_id.is_none();
        let me = || {
            (
                Some(c.node_id.clone()),
                Some(c.advertise_addr.clone()),
                true,
            )
        };
        (tr.leader_id, tr.leader_addr, tr.is_control_leader) = if unmanaged {
            let low = c
                .peers
                .iter()
                .filter(|p| matches!(p.kind, MemberKind::Data))
                .map(|p| p.id.as_str())
                .chain([c.node_id.as_str()])
                .min()
                .unwrap_or(&c.node_id);
            if low == c.node_id {
                me()
            } else {
                let a = c.peers.iter().find(|p| p.id == low).map(|p| p.addr.clone());
                (Some(low.into()), a, false)
            }
        } else {
            match role {
                ReplicationRole::Primary => me(),
                ReplicationRole::Replica { primary_addr } => (None, Some(primary_addr), false),
                ReplicationRole::Standalone => (None, None, false),
            }
        };
        if unmanaged {
            let win = c.lease_window_ms.max(c.lease_safety_margin_ms);
            tr.cluster_lease_deadline = Some(now + ms(win));
        }
        for p in c.peers.iter().filter(|p| p.id != c.node_id) {
            tr.peer_last_seen.insert(p.id.clone(), now);
        }
        let prof = SupervisorProfileInner::Data {
            runtime,
            standalone_heartbeat_lsn: standalone_lsn,
            voter,
            last_vote_store: lvs,
            watermark_store: wm,
            control_log: cl,
        };
        Self::build(config, inventory_id, prof, tr, init_cp)
    }

    pub fn new_witness(state_dir: &Path, config: SupervisorConfig) -> Result<Arc<Self>, String> {
        let dir = state_dir.display();
        std::fs::create_dir_all(state_dir)
            .map_err(|e| format!("create witness state dir {dir}: {e}"))?;
        let subject = cert_subject(&config.node_id);
        let id = NodeIdentity::from_certificate_subject(&subject)
            .map_err(|e| format!("invalid witness identity `{subject}`: {e}"))?;
        if let Some(p) = std::fs::read_dir(state_dir)
            .ok()
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .find(|p| p.extension().and_then(|e| e.to_str()) == Some("rdb"))
        {
            return Err(format!(
                "refusing to boot witness on data directory {dir}: found data file {}",
                p.display()
            ));
        }
        let cid = config
            .cluster_id
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or("reddb-cluster");
        let dig = blake3::hash(config.node_id.as_bytes());
        let tag = u16::from_be_bytes([dig.as_bytes()[0], dig.as_bytes()[1]]).max(1);
        let rec = reddb_file::ClusterNodeIdentityRecord::new(
            cid,
            &config.node_id,
            tag,
            reddb_file::ClusterMemberKind::Witness,
            config.failure_domains.clone(),
        );
        reddb_file::bind_or_verify_cluster_identity(state_dir, &rec)
            .map_err(|e| format!("witness cluster identity binding failed at {dir}: {e}"))?;

        let lv = reddb_file::witness_last_vote_path(state_dir);
        let witness = WitnessSupervisor::with_durable_store(id, &lv);
        let ts = FileTermStore::new(&reddb_file::witness_term_path(state_dir));
        let wm = FileWatermarkStore::new(&reddb_file::witness_watermark_path(&lv));
        let cl = FileControlPlaneLog::new(&reddb_file::witness_control_plane_log_path(&lv));
        let vt = witness.current_term().unwrap_or(0);
        if vt > ts.load_file().unwrap_or(1) {
            let _ = ts.persist_file(vt);
        }
        let (init_cp, tr) = (
            cl.commit_index().unwrap_or(0),
            SupervisorTracker::new(Instant::now(), wm.load_file().unwrap_or(0), 0),
        );
        let prof = SupervisorProfileInner::Witness {
            witness,
            term_store: ts,
            watermark_store: wm,
            control_log: cl,
        };
        Ok(Self::build(config, None, prof, tr, init_cp))
    }

    pub fn config(&self) -> &SupervisorConfig {
        &self.config
    }

    pub(crate) fn inventory_id(&self) -> Option<&str> {
        self.inventory_id.as_deref()
    }

    fn is_sharded(&self) -> bool {
        self.config.mode == SupervisorMode::ShardedCluster
    }

    fn is_managed(&self) -> bool {
        self.inventory_id.is_some()
    }

    fn ballot_lock(&self) -> Option<parking_lot::MutexGuard<'_, Option<(u64, Instant)>>> {
        self.inventory_id
            .as_ref()
            .map(|_| self.managed_ballot.lock())
    }

    pub(crate) fn is_voter(&self, id: &str) -> bool {
        if self.is_managed() {
            return self.config.peers.iter().any(|p| p.id == id);
        }
        !self.removed_peers.lock().contains(id)
    }

    pub fn remote_peers(&self) -> Vec<SupervisorPeer> {
        let rm = self.removed_peers.lock();
        let mut out: Vec<_> = self
            .config
            .remote_peers()
            .into_iter()
            .filter(|p| !rm.contains(&p.id))
            .collect();
        for p in self.dynamic_peers.lock().iter() {
            if p.id != self.config.node_id && !rm.contains(&p.id) {
                upsert_peer(&mut out, p.clone());
            }
        }
        out
    }

    pub fn add_dynamic_peer(&self, peer: SupervisorPeer) {
        if peer.id == self.config.node_id {
            return;
        }
        let id = peer.id.clone();
        self.removed_peers.lock().remove(&id);
        upsert_peer(&mut self.dynamic_peers.lock(), peer);
        if !self.is_managed() {
            self.tracker
                .lock()
                .peer_last_seen
                .insert(id, Instant::now());
        }
        self.wake.notify_waiters();
    }

    pub fn remove_dynamic_peer(&self, node_id: &str) {
        if node_id.is_empty() || node_id == self.config.node_id {
            return;
        }
        let addrs: Vec<_> = {
            let mut dyn_p = self.dynamic_peers.lock();
            let a = self
                .config
                .peers
                .iter()
                .chain(dyn_p.iter())
                .filter(|p| p.id == node_id)
                .map(|p| p.addr.clone())
                .collect();
            dyn_p.retain(|p| p.id != node_id);
            a
        };
        if !self.is_managed() {
            self.removed_peers.lock().insert(node_id.into());
        }
        for addr in addrs {
            self.evict_peer_channel(&addr);
        }
        self.tracker.lock().remove_peer(node_id);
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

    pub fn attach_cluster_coordinator(&self, coordinator: &Arc<LiveClusterCoordinator>) {
        *self.cluster_coordinator.lock() = Some(Arc::downgrade(coordinator));
    }

    pub fn cluster_coordinator(&self) -> Option<Arc<LiveClusterCoordinator>> {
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

    fn fresh_peer_watermark(
        &self,
        peer: &str,
        collection: &str,
        range_id: u64,
        max_age: Duration,
    ) -> Option<(u64, u64, u64, bool)> {
        let tracker = self.tracker.lock();
        if tracker.peer_watermark_requested_at.get(peer)?.elapsed() > max_age {
            return None;
        }
        tracker
            .peer_range_watermarks
            .get(&(peer.to_owned(), collection.to_owned(), range_id))
            .copied()
    }

    pub(crate) fn peer_pending_write(
        &self,
        peer: &str,
        collection: &str,
        range_id: u64,
        max_age: Duration,
    ) -> bool {
        self.fresh_peer_watermark(peer, collection, range_id, max_age)
            .is_some_and(|w| w.3)
    }

    pub(crate) fn peer_promotion_watermark(
        &self,
        peer: &str,
        collection: &str,
        range_id: u64,
        epoch: u64,
        max_age: Duration,
    ) -> Option<(u64, u64)> {
        let (term, lsn, applied_epoch, _) =
            self.fresh_peer_watermark(peer, collection, range_id, max_age)?;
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

    pub async fn propose_to_leader(
        self: &Arc<Self>,
        kind: DurableControlPlaneKind,
        payload: Vec<u8>,
    ) -> Result<SupervisorControlPlaneReply, String> {
        let prop = SupervisorControlPlaneProposal {
            kind: kind.as_u8().into(),
            payload,
        };
        let (mut last_reply, mut last_err, mut hint) = (None, None, String::new());
        for attempt in 0..5usize {
            let (res, remote) = if self.is_control_leader() {
                (
                    Ok(self.handle_propose_control_plane_entry(prop.clone()).await),
                    None,
                )
            } else {
                let mut target = if hint.is_empty() {
                    self.leader_addr().unwrap_or_default()
                } else {
                    std::mem::take(&mut hint)
                };
                if target.is_empty() || target == self.config.advertise_addr {
                    let peers: Vec<_> = self
                        .remote_peers()
                        .into_iter()
                        .filter(|p| matches!(p.kind, MemberKind::Data))
                        .map(|p| p.addr)
                        .collect();
                    if !peers.is_empty() {
                        target = peers[attempt % peers.len()].clone();
                    }
                }
                if target.is_empty() {
                    last_err = Some("no supervisor leader reachable".into());
                    tokio::time::sleep(ms(80)).await;
                    continue;
                }
                let r = self
                    .send_propose_control_plane_rpc(&target, prop.clone(), ms(3_000))
                    .await;
                (r, Some(target))
            };
            match res {
                Ok(r) if r.committed => return Ok(r),
                Ok(r) => {
                    let ex = remote.as_deref().unwrap_or(&self.config.advertise_addr);
                    if !r.leader_addr.is_empty() && r.leader_addr != ex {
                        hint = r.leader_addr.clone();
                    }
                    let retry =
                        r.error.contains("not leader") || (remote.is_some() && !hint.is_empty());
                    last_reply = Some(r);
                    if !retry {
                        break;
                    }
                }
                Err(e) => last_err = Some(e),
            }
            tokio::time::sleep(ms(80)).await;
        }
        last_reply.map_or_else(
            || Err(last_err.unwrap_or_else(|| "no supervisor leader reachable".into())),
            Ok,
        )
    }

    pub fn current_term(&self) -> u64 {
        match &self.profile {
            SupervisorProfileInner::Data {
                runtime,
                last_vote_store,
                ..
            } => {
                let vt = last_vote_store.load().map(|v| v.term).unwrap_or(0);
                runtime.current_replication_term().max(vt)
            }
            SupervisorProfileInner::Witness {
                witness,
                term_store,
                ..
            } => {
                let st = term_store.load_file().unwrap_or(1);
                st.max(witness.current_term().unwrap_or(0))
            }
        }
    }

    fn adopt_term(&self, new_term: u64) -> Result<u64, String> {
        let adopted = match &self.profile {
            SupervisorProfileInner::Data { runtime, .. } => {
                let cur = runtime.current_replication_term();
                if new_term <= cur {
                    return Ok(cur);
                }
                runtime
                    .adopt_replication_term(new_term)
                    .map_err(|e| e.to_string())?
            }
            SupervisorProfileInner::Witness { term_store, .. } => {
                let cur = term_store.load_file().unwrap_or(1);
                if new_term <= cur {
                    return Ok(cur);
                }
                term_store
                    .persist_file(new_term)
                    .map_err(|e| e.to_string())?;
                new_term
            }
        };
        self.tracker.lock().reset_control_sync_for_term(adopted);
        Ok(adopted)
    }

    fn competing_ballot(&self, previous: Option<(u64, Instant)>, term: u64) -> bool {
        self.has_valid_cluster_lease()
            || previous.is_some_and(|(last, when)| {
                term > last && when.elapsed() < ms(self.config.election_timeout_base_ms)
            })
    }

    pub fn persist_self_vote_and_term(&self, new_term: u64) -> Result<(), String> {
        let ballot = self.ballot_lock();
        if ballot
            .as_ref()
            .is_some_and(|l| self.competing_ballot(**l, new_term))
        {
            return Err("leadership or a newer vote superseded the pre-vote".into());
        }
        let SupervisorProfileInner::Data {
            runtime,
            last_vote_store,
            ..
        } = &self.profile
        else {
            return Err("witness nodes never self-vote as candidates".into());
        };
        let ex = last_vote_store.load().map_err(|e| e.to_string())?;
        let cur = ex.term.max(runtime.current_replication_term());
        if cur > new_term {
            return Err(format!(
                "cannot self-vote for stale term {new_term} (persisted term {cur})"
            ));
        }
        let id = &self.config.node_id;
        if ex.term == new_term && ex.voted_for.as_deref().is_some_and(|o| o != id) {
            return Err(format!(
                "already voted for {:?} in term {new_term}",
                ex.voted_for
            ));
        }
        let vote = LastVote {
            term: new_term,
            voted_for: Some(id.clone()),
        };
        last_vote_store.persist(&vote).map_err(|e| e.to_string())?;
        let _ = runtime
            .adopt_replication_term(new_term)
            .map_err(|e| e.to_string())?;
        let now = Instant::now();
        if let Some(mut last) = ballot {
            *last = Some((new_term, now));
        }
        let mut tr = self.tracker.lock();
        tr.last_leader_contact = Now(now);
        tr.reset_control_sync_for_term(new_term);
        Ok(())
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

    fn known_leader_pair(&self) -> (String, String) {
        let tracker = self.tracker.lock();
        (
            tracker.leader_id.clone().unwrap_or_default(),
            tracker.leader_addr.clone().unwrap_or_default(),
        )
    }

    fn primary_lease_valid(&self, runtime: &RedDBRuntime) -> bool {
        !runtime.write_gate().is_read_only()
            && (self.config.peers.is_empty()
                || !self.config.self_fence_on_quorum_loss
                || runtime.supervisor_lease_remaining_ms() > 0)
    }

    fn refuse_vote(
        &self,
        reason: impl Into<String>,
        term: u64,
        watermark: u64,
    ) -> SupervisorVoteReply {
        self.vote_refusal(reason, term, watermark, String::new())
    }

    fn vote_refusal(
        &self,
        reason: impl Into<String>,
        voter_term: u64,
        voter_watermark: u64,
        voted_for: String,
    ) -> SupervisorVoteReply {
        SupervisorVoteReply {
            granted: false,
            refusal_reason: reason.into(),
            voter_term,
            voter_watermark,
            voted_for,
            voter_id: self.config.node_id.clone(),
        }
    }

    fn cp_reply(
        &self,
        committed: bool,
        index: u64,
        term: u64,
        error: impl Into<String>,
        leader: Option<(String, String)>,
    ) -> SupervisorControlPlaneReply {
        let (leader_id, leader_addr) = leader.unwrap_or_else(|| {
            (
                self.config.node_id.clone(),
                self.config.advertise_addr.clone(),
            )
        });
        SupervisorControlPlaneReply {
            committed,
            index,
            term,
            error: error.into(),
            leader_id,
            leader_addr,
        }
    }

    pub fn system_range_owner_proof(&self) -> Option<SystemRangeOwnerProof> {
        let SupervisorProfileInner::Data { runtime, .. } = &self.profile else {
            return None;
        };
        if !matches!(runtime.replication_role(), ReplicationRole::Primary) {
            return None;
        }
        let subject = cert_subject(&self.config.node_id);
        let owner_id = ClusterVoterIdentity::from_certificate_subject(&subject).ok()?;
        let ownership_epoch = self.tracker.lock().ownership_epoch.max(1);
        Some(SystemRangeOwnerProof {
            owner_id,
            term: self.current_term(),
            ownership_epoch,
            lease_valid: self.primary_lease_valid(runtime),
        })
    }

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

    pub fn handle_request_vote(&self, req: SupervisorVoteRequest) -> SupervisorVoteReply {
        self.handle_vote_rpc(Request::new(req))
    }

    fn cluster_lease_valid(&self, tr: &SupervisorTracker) -> bool {
        self.config.peers.is_empty()
            || !self.config.self_fence_on_quorum_loss
            || tr
                .cluster_lease_deadline
                .is_some_and(|d| Instant::now() < d)
    }

    pub(crate) fn handle_vote_rpc(
        &self,
        request: Request<SupervisorVoteRequest>,
    ) -> SupervisorVoteReply {
        let (meta, _, req) = request.into_parts();
        if !self.is_voter(self.node_id()) || !self.is_voter(&req.candidate_id) {
            return self.refuse_vote("not_voter", self.current_term(), 0);
        }
        let ballot = self.ballot_lock();
        if ballot
            .as_ref()
            .is_some_and(|l| self.competing_ballot(**l, req.term))
        {
            return self.refuse_vote("leader_alive", self.current_term(), 0);
        }
        let voter_term = self.current_term();
        if req.term < voter_term {
            return self.refuse_vote("stale_term", voter_term, 0);
        }
        if ballot.is_some() && self.is_sharded() {
            let tip = meta.get("x-reddb-control-tip").and_then(|v| {
                let (t, i) = v.to_str().ok()?.split_once('/')?;
                Some((t.parse::<u64>().ok()?, i.parse::<u64>().ok()?))
            });
            let ok = self.control_log().summary().is_ok_and(|(c, li, lt)| {
                tip.map_or(li == 0, |(t, i)| i >= c && (t, i) >= (lt, li))
            });
            if !ok {
                return self.refuse_vote("control_log_behind", voter_term, 0);
            }
        }
        let wm = self.current_watermark();
        let req_lsn = wm.max(self.local_applied_lsn());
        let c = &self.config;
        if let SupervisorProfileInner::Data { runtime: rt, .. } = &self.profile {
            if !self.is_sharded()
                && matches!(rt.replication_role(), ReplicationRole::Primary)
                && !c.peers.is_empty()
                && c.self_fence_on_quorum_loss
                && self.primary_lease_valid(rt)
            {
                return self.refuse_vote("leader_alive", self.current_term(), req_lsn);
            }
        }
        if req.dry_run {
            let to = c.election_timeout_base_ms;
            let alive = match &self.profile {
                SupervisorProfileInner::Data { .. } if self.is_sharded() => {
                    let tr = self.tracker.lock();
                    if tr.is_control_leader {
                        self.cluster_lease_valid(&tr)
                    } else {
                        tr.has_fresh_leader(to)
                    }
                }
                SupervisorProfileInner::Data { runtime: rt, .. } => match rt.replication_role() {
                    ReplicationRole::Primary => self.primary_lease_valid(rt),
                    ReplicationRole::Replica { .. } => self.tracker.lock().has_fresh_leader(to),
                    ReplicationRole::Standalone => false,
                },
                SupervisorProfileInner::Witness { .. } => self.tracker.lock().has_fresh_leader(to),
            };
            if alive {
                return self.refuse_vote("leader_alive", self.current_term(), req_lsn);
            }
        }
        let vr = if req.dry_run {
            VoteRequest::probe(req.candidate_id.clone(), req.term, req.last_log_lsn)
        } else {
            VoteRequest::real(req.candidate_id.clone(), req.term, req.last_log_lsn)
        };
        let dec = match &self.profile {
            SupervisorProfileInner::Data { voter, .. } => voter.consider(&vr, req_lsn),
            SupervisorProfileInner::Witness { witness, .. } => witness.consider_vote(&vr, req_lsn),
        };
        match dec {
            Ok(VoteDecision::Granted) => {
                if !req.dry_run {
                    let _ = self.adopt_term(req.term);
                    let now = Instant::now();
                    let mut tr = self.tracker.lock();
                    tr.last_leader_contact = Now(now);
                    if let Some(mut last) = ballot {
                        *last = Some((req.term, now));
                        tr.step_down();
                    }
                }
                let vf = if req.dry_run {
                    String::new()
                } else {
                    req.candidate_id
                };
                SupervisorVoteReply {
                    granted: true,
                    voter_term: self.current_term(),
                    voter_watermark: wm,
                    voted_for: vf,
                    voter_id: c.node_id.clone(),
                    ..Default::default()
                }
            }
            Ok(VoteDecision::Refused(reason)) => {
                let (s, vf) = match reason {
                    RefusalReason::WatermarkNotCovered { .. } => {
                        ("watermark_not_covered", String::new())
                    }
                    RefusalReason::AlreadyVoted { voted_for, .. } => ("already_voted", voted_for),
                    RefusalReason::StaleTerm { .. } => ("stale_term", String::new()),
                };
                self.vote_refusal(s, self.current_term(), wm, vf)
            }
            Err(err) => {
                sup_log!(error, error = %err, "durable last-vote persistence failed; failing closed");
                self.refuse_vote(format!("store_error: {err}"), self.current_term(), wm)
            }
        }
    }

    pub fn handle_heartbeat(&self, req: SupervisorHeartbeatRequest) -> SupervisorHeartbeatReply {
        let managed = self.is_managed() && self.is_sharded();
        let ballot = managed.then(|| self.managed_ballot.lock());
        let (lt, la) = (self.current_term(), self.heartbeat_applied_lsn());
        let (lc, ll, _) = self.control_log().summary().unwrap_or((0, 0, 0));
        let es = &req.control_plane_entries;
        let (empty, full) = (es.is_empty(), es.first().is_some_and(|e| e.index == 1));
        let bad = es.first().is_some_and(|f| {
            f.index == 0
                || es.iter().enumerate().any(|(i, e)| {
                    e.index != f.index.saturating_add(i as u64) || parse_cp_kind(e.kind).is_none()
                })
        });
        let gap = es.first().is_some_and(|f| f.index > ll.saturating_add(1));
        let synced = self
            .tracker
            .lock()
            .synced_control_leader
            .as_ref()
            .is_some_and(|(id, t)| id == &req.leader_id && *t == req.term);
        let floor = self.cached_control_plane_commit_index().max(lc);
        let behind = bad
            || gap
            || (managed
                && if full {
                    (es.len() as u64) < floor
                } else if empty {
                    floor > 0 && !synced
                } else {
                    !synced || es.last().map_or(0, |e| e.index) < floor
                });
        if req.term < lt || !self.is_voter(&req.leader_id) || behind {
            let (known_leader_id, known_leader_addr) = self.known_leader_pair();
            return SupervisorHeartbeatReply {
                accepted: false,
                peer_term: lt,
                peer_applied_lsn: la,
                peer_watermark: self.heartbeat_watermark(),
                peer_control_plane_last_index: ll,
                peer_id: self.config.node_id.clone(),
                known_leader_id,
                known_leader_addr,
                ..Default::default()
            };
        }
        let _ = self.adopt_term(req.term);
        let new_wm = self.advance_watermark(req.commit_watermark);
        let decline = || SupervisorHeartbeatReply {
            peer_term: self.current_term(),
            peer_id: self.config.node_id.clone(),
            ..Default::default()
        };
        let cl = self.control_log();
        let cp_res = if req.control_plane_entries.is_empty() {
            if req.control_plane_commit_index <= lc {
                Ok((lc, ll))
            } else {
                cl.advance_commit_index(req.control_plane_commit_index)
                    .map(|c| (c, cl.last_index().unwrap_or(ll)))
            }
        } else {
            let cp: Vec<_> = req
                .control_plane_entries
                .into_iter()
                .filter_map(|e| {
                    parse_cp_kind(e.kind).map(|kind| DurableControlPlaneEntry {
                        index: e.index,
                        term: e.term,
                        kind,
                        payload: e.payload,
                    })
                })
                .collect();
            cl.replicate_entries(&cp, req.control_plane_commit_index)
                .map(|s| (s.commit_index, s.last_index()))
        };
        let (cp_last, cp_ok) = match cp_res {
            Ok((commit, last)) => {
                self.cached_cp_commit_index
                    .fetch_max(commit, Ordering::AcqRel);
                (last, true)
            }
            Err(err) if ballot.is_some() => {
                sup_log!(warn, %err, "declined heartbeat with incompatible control log");
                return decline();
            }
            Err(_) => (0, false),
        };
        drop(ballot);
        let wms = self.cluster_coordinator().map_or_else(Vec::new, |c| {
            c.sync_from_supervisor_log();
            c.local_range_watermarks_proto()
        });
        let _ballot = managed.then(|| self.managed_ballot.lock());
        if managed && self.current_term() != req.term {
            return decline();
        }
        let now = Instant::now();
        {
            let mut tr = self.tracker.lock();
            tr.last_leader_contact = Now(now);
            if !req.leader_id.is_empty() {
                if req.leader_id != self.config.node_id {
                    tr.step_down();
                }
                tr.leader_id = Some(req.leader_id.clone());
                if cp_ok && (full || (empty && ll == 0) || synced) {
                    tr.synced_control_leader = Some((req.leader_id.clone(), req.term));
                }
            }
            if !req.leader_addr.is_empty() {
                tr.leader_addr = Some(req.leader_addr.clone());
            }
            if req.lease_duration_ms > 0 {
                let dur = ms(req.lease_duration_ms);
                tr.lease_deadline = Some(now + dur);
                if self.is_sharded() {
                    let from = req.lease_clock_ms.map_or(Some(now), lease_clock_instant);
                    tr.cluster_lease_deadline =
                        tr.cluster_lease_deadline.max(from.map(|t| t + dur));
                }
            }
        }
        if !self.is_sharded() && !req.leader_addr.is_empty() && req.leader_id != self.config.node_id
        {
            if let SupervisorProfileInner::Data { runtime: rt, .. } = &self.profile {
                match rt.replication_role() {
                    ReplicationRole::Primary if req.term > lt => {
                        sup_log!(
                            warn,
                            old_term = lt,
                            new_term = req.term,
                            new_leader = %req.leader_id,
                            new_leader_addr = %req.leader_addr,
                            "heartbeat from higher-term leader received on primary; auto-demoting in-process"
                        );
                        let _ = rt.demote_to_replica_in_process(req.leader_addr.clone(), req.term);
                    }
                    ReplicationRole::Replica { primary_addr }
                        if primary_addr != req.leader_addr =>
                    {
                        let _ = rt.repoint_replica_primary(req.leader_addr.clone());
                    }
                    _ => {}
                }
            }
        }
        SupervisorHeartbeatReply {
            accepted: true,
            peer_term: self.current_term(),
            peer_applied_lsn: self.heartbeat_applied_lsn(),
            peer_watermark: new_wm,
            peer_control_plane_last_index: cp_last,
            peer_id: self.config.node_id.clone(),
            known_leader_id: req.leader_id,
            known_leader_addr: req.leader_addr,
            peer_range_watermarks: wms,
            lease_clock_ms: lease_clock_ms(),
        }
    }

    pub fn handle_exchange_signals(&self, frame: SupervisorSignalFrame) -> SupervisorSignalReply {
        let mut out = Vec::with_capacity(frame.messages.len());
        let to = if frame.to_member.is_empty() {
            &self.config.node_id
        } else {
            &frame.to_member
        };
        for msg in &frame.messages {
            let Some(message) = decode_signal_message(msg) else {
                return SupervisorSignalReply {
                    accepted: false,
                    received_count: 0,
                    reject_reason: format!("unsupported signal message kind {}", msg.kind),
                };
            };
            out.push(ReceivedSignal {
                from: frame.from_member.clone(),
                to: to.clone(),
                message,
            });
        }
        let received_count = out.len() as u64;
        let mut tr = self.tracker.lock();
        for sig in out {
            if tr.received_signals.len() >= MAX_RECEIVED_SIGNALS {
                tr.received_signals.pop_front();
            }
            tr.received_signals.push_back(sig);
        }
        SupervisorSignalReply {
            accepted: true,
            received_count,
            reject_reason: String::new(),
        }
    }

    pub async fn handle_propose_control_plane_entry(
        self: &Arc<Self>,
        req: SupervisorControlPlaneProposal,
    ) -> SupervisorControlPlaneReply {
        let fail_known = |m: String| {
            self.cp_reply(
                false,
                0,
                self.current_term(),
                m,
                Some(self.known_leader_pair()),
            )
        };
        let fail = |idx, term, m: String| self.cp_reply(false, idx, term, m, None);
        if !matches!(&self.profile, SupervisorProfileInner::Data { .. }) {
            return fail_known("witness nodes cannot lead control-plane proposals".into());
        }
        if !self.is_control_leader() {
            return fail_known("not leader".into());
        }
        let Some(kind) = parse_cp_kind(req.kind) else {
            return fail(
                0,
                self.current_term(),
                format!("invalid control-plane entry kind {}", req.kind),
            );
        };
        let (coord, started) = (self.cluster_coordinator(), Instant::now());
        let placement = match (kind, coord.as_ref()) {
            (DurableControlPlaneKind::OwnershipTransition, Some(c)) => {
                match c.guard_placement_proposal(&req.payload).await {
                    Ok(g) if g.is_none() || self.is_control_leader() => g,
                    out => return fail_known(out.err().unwrap_or_else(|| "not leader".into())),
                }
            }
            _ => None,
        };
        let (term, cl) = (self.current_term(), self.control_log());
        let entry = match cl.append(term, kind, req.payload) {
            Ok(e) => e,
            Err(err) => return fail(0, term, format!("persist control-plane entry: {err}")),
        };
        let (needed, mut acks) = (quorum_threshold(&self.voting_members()), 0usize);
        for attempt in 0..3 {
            acks = self.broadcast_heartbeat(Some(&entry), false).await;
            if acks >= needed {
                break;
            }
            if attempt < 2 {
                tokio::time::sleep(ms(30)).await;
            }
        }
        if acks >= needed && self.current_term() == term && self.is_control_leader() {
            let state = match cl.commit_entry(&entry) {
                Ok(s) => s,
                Err(err) => {
                    let msg = format!("persist control-plane commit: {err}");
                    return self.cp_reply(
                        false,
                        entry.index,
                        term,
                        msg,
                        Some((String::new(), String::new())),
                    );
                }
            };
            self.cached_cp_commit_index
                .fetch_max(state.commit_index, Ordering::AcqRel);
            if let Some(c) = self.cluster_coordinator() {
                c.apply_committed_entries(state.commit_index, &state.entries);
            }
            drop(placement);
            let committed = started.elapsed();
            let _ = self.broadcast_heartbeat_once().await;
            let notify_ms = started.elapsed().saturating_sub(committed).as_millis() as u64;
            sup_log!(
                debug,
                index = entry.index,
                commit_ms = committed.as_millis() as u64,
                notify_ms,
                "control plane publication finished"
            );
            self.cp_reply(true, entry.index, term, "", None)
        } else {
            let err = if acks < needed {
                format!("quorum unavailable (acks={acks} needed={needed})")
            } else {
                "leadership changed during control-plane proposal".into()
            };
            fail(entry.index, term, err)
        }
    }

    pub async fn handle_coordinated_switchover(
        self: &Arc<Self>,
        req: SupervisorSwitchoverRequest,
    ) -> SupervisorSwitchoverReply {
        let fail = |new_term, error: String| SupervisorSwitchoverReply {
            ok: false,
            new_term,
            error,
            ..Default::default()
        };
        let SupervisorProfileInner::Data { runtime: rt, .. } = &self.profile else {
            let msg = "witness nodes cannot participate as switchover primary/target".into();
            return fail(self.current_term(), msg);
        };
        let c = &self.config;
        let timeout = ms(req.timeout_ms.clamp(200, 30_000));
        let addr = if !req.target_addr.is_empty() {
            normalize_endpoint_addr(&req.target_addr)
        } else {
            c.peers
                .iter()
                .find(|p| p.id == req.target_node_id)
                .map(|p| p.addr.clone())
                .unwrap_or_default()
        };
        if req.target_node_id == c.node_id
            && matches!(rt.replication_role(), ReplicationRole::Replica { .. })
        {
            return match self.run_election_round().await {
                ElectionOutcome::Elected { term, .. } => {
                    let _ = self.broadcast_heartbeat_once().await;
                    SupervisorSwitchoverReply {
                        ok: true,
                        new_term: term,
                        new_leader_id: c.node_id.clone(),
                        new_leader_addr: c.advertise_addr.clone(),
                        error: String::new(),
                    }
                }
                other => fail(
                    self.current_term(),
                    format!("switchover target election failed: {other:?}"),
                ),
            };
        }
        if !matches!(rt.replication_role(), ReplicationRole::Primary) {
            let msg = "coordinated switchover must target either the current primary or the target replica".into();
            return fail(self.current_term(), msg);
        }
        if addr.is_empty() {
            return fail(
                self.current_term(),
                format!("unknown switchover target `{}`", req.target_node_id),
            );
        }
        rt.fence_supervisor_lease_loss();
        if let Some(p) = rt.primary_replication() {
            let (lsn, deadline) = (p.current_logical_lsn(), Instant::now() + timeout);
            while lsn > 0 && Instant::now() < deadline {
                if p.replica_snapshots()
                    .iter()
                    .any(|s| s.last_durable_lsn.max(s.last_acked_lsn) >= lsn)
                {
                    break;
                }
                tokio::time::sleep(ms(15)).await;
            }
        }
        let term = self.current_term();
        if let Err(err) = rt.demote_to_replica_in_process(addr.clone(), term) {
            return fail(
                term,
                format!("primary demotion failed during switchover: {err}"),
            );
        }
        {
            let mut t = self.tracker.lock();
            (t.leader_id, t.lease_deadline) = (None, None);
        }
        let rpc = SupervisorSwitchoverRequest {
            target_node_id: req.target_node_id,
            target_addr: addr.clone(),
            timeout_ms: timeout.as_millis() as u64,
        };
        self.send_switchover_rpc(&addr, rpc, timeout)
            .await
            .unwrap_or_else(|e| {
                fail(
                    self.current_term(),
                    format!("target switchover RPC failed: {e}"),
                )
            })
    }

    pub fn handle_status(&self) -> SupervisorStatusReply {
        let (leader_id, leader_addr, peers_reachable) = {
            let t = self.tracker.lock();
            (
                t.leader_id.clone().unwrap_or_default(),
                t.leader_addr.clone().unwrap_or_default(),
                t.peers_reachable,
            )
        };
        let (profile, role, lease_remaining_ms, lease_valid) = match &self.profile {
            SupervisorProfileInner::Data { runtime, .. } => {
                let role = match runtime.replication_role() {
                    ReplicationRole::Primary => "primary",
                    ReplicationRole::Replica { .. } => "replica",
                    ReplicationRole::Standalone => "standalone",
                };
                let rem = runtime.supervisor_lease_remaining_ms();
                let valid = role == "primary"
                    && !runtime.write_gate().is_read_only()
                    && (self.config.peers.is_empty()
                        || !self.config.self_fence_on_quorum_loss
                        || rem > 0);
                ("data", role, rem, valid)
            }
            SupervisorProfileInner::Witness { .. } => ("witness", "witness", 0, false),
        };
        SupervisorStatusReply {
            node_id: self.config.node_id.clone(),
            profile: profile.to_string(),
            role: role.to_string(),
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

    pub fn start_background_loop(self: &Arc<Self>, handle: &tokio::runtime::Handle) {
        if !self.boots_data_plane()
            || !self.is_voter(self.node_id())
            || self.config.remote_peers().is_empty()
        {
            return;
        }
        let mut slot = self.loop_handle.lock();
        if slot.is_some() {
            return;
        }
        if let SupervisorProfileInner::Data { runtime, .. } = &self.profile {
            if matches!(runtime.replication_role(), ReplicationRole::Primary)
                && self.config.self_fence_on_quorum_loss
            {
                let deadline = Instant::now() + ms(self.config.lease_safety_margin_ms);
                runtime.renew_supervisor_lease(deadline);
                self.tracker.lock().lease_deadline = Some(deadline);
            }
        }
        let node = Arc::clone(self);
        *slot = Some(handle.spawn(async move { node.run_supervisor_loop().await }));
    }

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

    async fn tick_sharded_leader(
        self: &Arc<Self>,
        predecessor: &mut Option<(String, Instant, u64)>,
    ) -> bool {
        let term = self.current_term();
        let acks = self.broadcast_heartbeat_once().await;
        let now = Instant::now();
        if acks < quorum_threshold(&self.voting_members()) {
            return false;
        }
        if let Some((ref id, contact, seq)) = *predecessor {
            if self.retain_leader_contact(id, contact, seq) {
                *predecessor = None;
            }
        }
        let c = &self.config;
        let deadline = now + ms(c.lease_safety_margin_ms);
        {
            let _ballot = self.ballot_lock();
            if self.current_term() != term || !self.is_control_leader() {
                return true;
            }
            self.tracker
                .lock()
                .renew_leader(deadline, &c.node_id, &c.advertise_addr, true);
        }
        if let Some(coord) = self.cluster_coordinator() {
            let thr = ms(coord.config().failover_unreachable_ms);
            let dead: Vec<_> = {
                let tr = self.tracker.lock();
                self.remote_peers()
                    .into_iter()
                    .filter(|p| {
                        matches!(p.kind, MemberKind::Data)
                            && tr
                                .peer_last_seen
                                .get(&p.id)
                                .is_none_or(|s| now.saturating_duration_since(*s) >= thr)
                    })
                    .map(|p| p.id)
                    .collect()
            };
            for id in dead {
                let _ = coord.failover_unreachable_member(&id).await;
            }
            tokio::spawn(async move { coord.reconcile_cluster_health().await });
        }
        false
    }

    async fn tick_sharded_follower(
        self: &Arc<Self>,
        started: Instant,
        interval: Duration,
        tick: &mut Duration,
        st: &mut ShardedFollowerState,
    ) -> bool {
        st.predecessor = None;
        let (election, prepare) = {
            let tr = self.tracker.lock();
            let contact = *tr.last_leader_contact;
            let since = started.saturating_duration_since(contact);
            let rem = st
                .timeout
                .saturating_sub(since)
                .max(st.retry_after.saturating_duration_since(started));
            if !rem.is_zero() {
                *tick = (*tick).min(rem);
            }
            let prep = !rem.is_zero()
                && tr.leader_id.is_some()
                && since >= interval * 2
                && st.prepared != Some(contact);
            (
                rem.is_zero().then(|| (tr.leader_id.clone(), contact)),
                prep.then_some(contact),
            )
        };
        if let Some(contact) = prepare {
            if self.is_managed() && st.prep_job.as_ref().is_none_or(|j| j.is_finished()) {
                st.prepared = Some(contact);
                if let Some(coord) = self.cluster_coordinator() {
                    let term = self.current_term();
                    st.prep_job = Some(tokio::task::spawn_blocking(move || {
                        coord.prepare_election_ranges(term)
                    }));
                }
            }
        }
        let Some((prev, contact)) = election else {
            return false;
        };
        let campaign = Instant::now();
        let outcome = self.run_election_round().await;
        let id = &self.config.node_id;
        sup_log!(
            info,
            node_id = %id,
            previous_leader = ?prev,
            silence_ms = campaign.saturating_duration_since(contact).as_millis() as u64,
            timeout_ms = st.timeout.as_millis() as u64,
            round_ms = campaign.elapsed().as_millis() as u64,
            ?outcome,
            "cluster election round finished"
        );
        if let ElectionOutcome::Elected { term, .. } = outcome {
            sup_log!(info, node_id = %id, term, "cluster supervisor leader elected");
            let seq = self.tracker.lock().heartbeat_seq;
            st.predecessor = prev.map(|p| (p, contact, seq));
            return true;
        }
        st.timeout = self.next_election_timeout();
        st.retry_after = Instant::now() + st.timeout;
        false
    }

    async fn tick_primary_replica(
        self: &Arc<Self>,
        rt: &RedDBRuntime,
        seen: &mut u64,
        timeout: &mut Duration,
    ) {
        let c = &self.config;
        match rt.replication_role() {
            ReplicationRole::Primary => {
                let (acks, needed, now) = (
                    self.broadcast_heartbeat_once().await,
                    quorum_threshold(&self.voting_members()),
                    Instant::now(),
                );
                if acks >= needed {
                    let deadline = now + ms(c.lease_safety_margin_ms);
                    if c.self_fence_on_quorum_loss {
                        rt.renew_supervisor_lease(deadline);
                    }
                    self.tracker.lock().renew_leader(
                        deadline,
                        &c.node_id,
                        &c.advertise_addr,
                        false,
                    );
                } else if c.self_fence_on_quorum_loss
                    && self.tracker.lock().lease_deadline.is_none_or(|d| now >= d)
                {
                    sup_log!(
                        warn,
                        acks,
                        needed,
                        "primary lost quorum beyond lease safety margin; self-fencing writes"
                    );
                    rt.fence_supervisor_lease_loss();
                }
            }
            ReplicationRole::Replica { .. } => {
                let applied = self.local_applied_lsn();
                if applied > *seen {
                    *seen = applied;
                    self.tracker.lock().last_leader_contact = Now(Instant::now());
                }
                if self.tracker.lock().last_leader_contact.elapsed() < *timeout {
                    return;
                }
                match self.run_election_round().await {
                    ElectionOutcome::Elected {
                        term,
                        votes,
                        needed,
                    } => {
                        sup_log!(
                            info,
                            node_id = %c.node_id,
                            term,
                            votes,
                            needed,
                            "automatic failover election won; promoted to primary in-process"
                        );
                        let _ = self.broadcast_heartbeat_once().await;
                    }
                    other => {
                        sup_log!(
                            debug,
                            node_id = %c.node_id,
                            outcome = ?other,
                            "election round did not elect leader; backing off with fresh jitter"
                        );
                        self.tracker.lock().last_leader_contact = Now(Instant::now());
                        *timeout = self.next_election_timeout();
                    }
                }
            }
            ReplicationRole::Standalone => {}
        }
    }

    async fn run_supervisor_loop(self: Arc<Self>) {
        let interval = ms(self.config.heartbeat_interval_ms.max(10));
        let mut seen = self.heartbeat_applied_lsn();
        let mut st = ShardedFollowerState {
            timeout: self.next_election_timeout(),
            retry_after: Instant::now(),
            predecessor: None,
            prepared: None,
            prep_job: None,
        };
        while !self.shutdown.load(Ordering::Acquire) {
            let started = Instant::now();
            let mut tick = interval;
            let SupervisorProfileInner::Data { runtime, .. } = &self.profile else {
                break;
            };
            if self.is_sharded() {
                let immediate = if self.is_control_leader() {
                    self.tick_sharded_leader(&mut st.predecessor).await
                } else {
                    self.tick_sharded_follower(started, interval, &mut tick, &mut st)
                        .await
                };
                if immediate {
                    continue;
                }
            } else {
                self.tick_primary_replica(runtime, &mut seen, &mut st.timeout)
                    .await;
            }
            let delay = supervisor_loop_sleep_delay(
                self.is_managed(),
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

    fn retain_leader_contact(&self, previous: &str, contact: Instant, baseline_seq: u64) -> bool {
        let peers = self.remote_peers();
        let mut tr = self.tracker.lock();
        let seq = |id: &str| tr.peer_heartbeat_seq.get(id).copied();
        if !tr.is_control_leader
            || !tr.peer_last_seen.contains_key(previous)
            || seq(previous).is_some_and(|s| s > baseline_seq)
        {
            return true;
        }
        if peers
            .iter()
            .any(|p| p.id != previous && seq(&p.id).is_none_or(|s| s <= baseline_seq))
        {
            return false;
        }
        tr.peer_last_seen.insert(previous.into(), contact);
        true
    }

    fn next_election_timeout(&self) -> Duration {
        let c = &self.config;
        let round = {
            let mut tr = self.tracker.lock();
            tr.election_round = tr.election_round.wrapping_add(1);
            tr.election_round
        };
        let mut seed: u64 = 0xcbf29ce484222325;
        for b in c.node_id.as_bytes() {
            seed = (seed ^ u64::from(*b)).wrapping_mul(0x100000001b3);
        }
        seed ^= round.wrapping_mul(0x9e3779b97f4a7c15);
        if self.is_managed() && self.is_voter(&c.node_id) {
            let slot = c.election_timeout_jitter_ms / c.peers.len() as u64;
            if slot > 0 {
                let rank = c.peers.iter().filter(|p| p.id < c.node_id).count() as u64;
                let spread = (slot / 4).max(1);
                let base = c.election_timeout_base_ms;
                let start = if self.is_sharded()
                    && base >= c.lease_window_ms
                    && base >= c.lease_safety_margin_ms
                {
                    rank * slot
                } else {
                    (rank + 1) * slot - spread
                };
                return ms(base + start + seed % spread);
            }
        }
        randomized_election_timeout(
            ms(c.election_timeout_base_ms),
            ms(c.election_timeout_jitter_ms),
            seed,
        )
    }

    async fn confirm_control_leadership(
        self: &Arc<Self>,
        marker: &DurableControlPlaneEntry,
    ) -> bool {
        if self.broadcast_heartbeat(Some(marker), true).await
            < quorum_threshold(&self.voting_members())
        {
            return false;
        }
        let state = {
            let _ballot = self.managed_ballot.lock();
            if self.current_term() != marker.term || self.is_stopped() {
                return false;
            }
            let Ok(s) = self.control_log().commit_entry(marker) else {
                return false;
            };
            self.cached_cp_commit_index
                .fetch_max(s.commit_index, Ordering::AcqRel);
            s
        };
        if let Some(c) = self.cluster_coordinator() {
            c.apply_committed_entries(state.commit_index, &state.entries);
        }
        true
    }

    pub async fn broadcast_heartbeat_once(self: &Arc<Self>) -> usize {
        self.broadcast_heartbeat(None, false).await
    }

    fn prepare_peer_heartbeat(
        &self,
        peer_id: &str,
        ctx: HbCtx,
        cache: &mut Option<(u64, Vec<SupervisorControlPlaneEntry>)>,
    ) -> PeerHeartbeatPlan {
        let since = if ctx.cp_last == 0 {
            Some(0)
        } else {
            let t = self.tracker.lock();
            (t.peer_requires_full_control_log.get(peer_id) != Some(&ctx.term))
                .then(|| {
                    t.peer_control_match_index
                        .get(peer_id)
                        .copied()
                        .filter(|&(mt, idx)| mt == ctx.term && idx <= ctx.cp_last)
                        .map(|(_, idx)| idx)
                })
                .flatten()
        };
        let after = |m| {
            let (c, _, e) = self.control_log().entries_after(m).unwrap_or((
                ctx.cp_commit,
                ctx.cp_last,
                Vec::new(),
            ));
            (c.max(ctx.cp_commit), proto_cp_entries(e))
        };
        let (eff_commit, entries, sent) = match since {
            Some(m) if m >= ctx.cp_last => (ctx.cp_commit, Vec::new(), (ctx.cp_last > 0, m, m)),
            Some(m) if m > 0 => {
                let (c, d) = after(m);
                let last = d.last().map_or(m, |e| e.index);
                (c, d, (true, m, last))
            }
            _ => {
                let (fc, fe) = cache.get_or_insert_with(|| after(0));
                let last = fe.last().map_or(0, |e| e.index);
                (*fc, fe.clone(), (false, 0, last))
            }
        };
        let clock = self.tracker.lock().peer_lease_clock.get(peer_id).copied();
        PeerHeartbeatPlan {
            request: SupervisorHeartbeatRequest {
                leader_id: self.config.node_id.clone(),
                leader_addr: self.config.advertise_addr.clone(),
                term: ctx.term,
                commit_watermark: ctx.wm,
                lease_duration_ms: ctx.lease_ms,
                control_plane_commit_index: eff_commit,
                control_plane_entries: entries,
                leader_head_lsn: ctx.head,
                lease_clock_ms: Some(clock.unwrap_or(0)),
            },
            sent,
        }
    }

    fn apply_quorum_lease(&self, term: u64) -> bool {
        let deadline = Instant::now() + ms(self.config.lease_safety_margin_ms);
        if self.is_sharded() {
            let _ballot = self.ballot_lock();
            if self.is_managed() && (self.current_term() != term || !self.is_control_leader()) {
                return false;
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
        true
    }

    async fn broadcast_heartbeat(
        self: &Arc<Self>,
        proposal: Option<&DurableControlPlaneEntry>,
        activating: bool,
    ) -> usize {
        let (managed, sharded) = (self.is_managed(), self.is_sharded());
        let term = self.current_term();
        let (wm, head) = (
            self.advance_watermark(self.heartbeat_watermark()),
            self.heartbeat_applied_lsn(),
        );
        let (cp_commit, cp_last, _) = match self.control_log().summary() {
            Ok(s) => s,
            Err(_) if managed => return 0,
            Err(_) => (0, 0, 0),
        };
        if proposal.is_some_and(|e| {
            e.term != term
                || (!activating && !self.is_control_leader())
                || !self.control_log().contains_entry(e).unwrap_or(false)
        }) {
            return 0;
        }
        let lease_ms = if activating || (sharded && !self.has_valid_cluster_lease()) {
            0
        } else {
            self.config.lease_window_ms
        };
        let ctx = HbCtx {
            term,
            wm,
            head,
            lease_ms,
            cp_commit,
            cp_last,
        };
        let peers = self.remote_peers();
        let rpc_to = ms((self.config.election_timeout_base_ms * 2).clamp(300, 1500));
        let grace = ms(self.config.heartbeat_interval_ms.clamp(25, 100));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (spawned, at, mut cache) = (peers.len(), Instant::now(), None);
        for peer in peers {
            let (node, tx_p) = (Arc::clone(self), tx.clone());
            let PeerHeartbeatPlan { request, sent } =
                self.prepare_peer_heartbeat(&peer.id, ctx, &mut cache);
            tokio::spawn(async move {
                let res = node.send_heartbeat_rpc(&peer.addr, request, rpc_to).await;
                let flags = (managed, sharded);
                node.tracker.lock().record_peer_heartbeat_reply(
                    &peer.id,
                    term,
                    sent,
                    at,
                    res.as_ref().ok(),
                    flags,
                );
                let _ = tx_p.send((peer, res));
            });
        }
        drop(tx);

        let needed = quorum_threshold(&self.voting_members());
        let mut acks = usize::from(self.is_voter(self.node_id()));
        let (mut reach, mut done, mut renewed) = (0u32, 0usize, false);
        let (mut higher, mut grace_until): (Option<(u64, String)>, Option<Instant>) = (None, None);
        let deadline = Instant::now() + rpc_to;
        while done < spawned {
            let rem = grace_until
                .map_or(deadline, |d| d.min(deadline))
                .saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break;
            }
            let Ok(Some(rec)) = tokio::time::timeout(rem, rx.recv()).await else {
                break;
            };
            done += 1;
            let (peer, Ok(r)) = rec else {
                continue;
            };
            if managed && r.peer_id != peer.id {
                continue;
            }
            reach += 1;
            if self.is_voter(&peer.id)
                && (!managed || r.peer_term == term)
                && acknowledges(&r, proposal)
            {
                acks += 1;
                if !renewed && acks >= needed {
                    renewed = true;
                    grace_until = Some(Instant::now() + grace);
                    if !activating && !self.apply_quorum_lease(term) {
                        return 0;
                    }
                }
            } else if r.peer_term > term && higher.as_ref().is_none_or(|(b, _)| r.peer_term > *b) {
                higher = Some((r.peer_term, r.known_leader_addr));
            }
        }
        self.tracker.lock().peers_reachable = reach;
        if let Some((nt, addr)) = higher {
            let _ = self.adopt_term(nt);
            if sharded {
                let mut tr = self.tracker.lock();
                tr.step_down();
                if !addr.is_empty() {
                    tr.leader_addr = Some(addr);
                }
            } else if let SupervisorProfileInner::Data { runtime: rt, .. } = &self.profile {
                if matches!(rt.replication_role(), ReplicationRole::Primary) {
                    if !addr.is_empty() {
                        let _ = rt.demote_to_replica_in_process(addr, nt);
                    } else {
                        rt.fence_supervisor_lease_loss();
                    }
                }
            }
            return 0;
        }
        acks
    }

    pub async fn run_election_round(self: &Arc<Self>) -> ElectionOutcome {
        let SupervisorProfileInner::Data { runtime, .. } = &self.profile else {
            return ElectionOutcome::NotElectable;
        };
        if !self.is_voter(self.node_id()) {
            return ElectionOutcome::NotElectable;
        }
        let prep = Instant::now();
        let req = ElectionRequest {
            candidate: Member::data_voting(&self.config.node_id),
            current_term: self.current_term(),
            last_log_lsn: runtime.current_durable_logical_lsn(),
            commit_watermark: self.current_watermark(),
        };
        let to = ms(self
            .config
            .election_timeout_base_ms
            .clamp(500, DEFAULT_RPC_TIMEOUT_MS * 2));
        let (h, n, q) = (
            tokio::runtime::Handle::current(),
            Arc::clone(self),
            Instant::now(),
        );
        tokio::task::spawn_blocking(move || {
            sup_log!(
                debug,
                node_id = %n.config.node_id,
                term = req.new_term(),
                prepare_us = q.duration_since(prep).as_micros() as u64,
                queue_us = q.elapsed().as_micros() as u64,
                "election candidate ready"
            );
            let mut tx = GrpcElectionTransport::new(n, h, to);
            let res = ElectionCoordinator::run(&req, &mut tx, to);
            if res.is_elected() && tx.node.is_managed() && !tx.node.is_control_leader() {
                return ElectionOutcome::NotElectable;
            }
            res
        })
        .await
        .unwrap_or(ElectionOutcome::NotElectable)
    }

    fn peer_connect_timeout(&self, requested: Duration) -> Duration {
        if self.is_managed() {
            requested.min(ms(self.config.heartbeat_interval_ms) * 2)
        } else {
            requested
        }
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

    async fn finish_peer_rpc<Resp>(
        &self,
        addr: &str,
        timeout: Duration,
        label: &str,
        evict_unimplemented: bool,
        fut: impl std::future::Future<Output = Result<tonic::Response<Resp>, tonic::Status>>,
    ) -> Result<Resp, String> {
        match tokio::time::timeout(timeout, fut).await {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(err)) => {
                if evict_unimplemented || err.code() != tonic::Code::Unimplemented {
                    self.evict_peer_channel(addr);
                }
                Err(err.to_string())
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err(format!("{label} timeout"))
            }
        }
    }

    define_peer_rpcs! {
        send_heartbeat_rpc => heartbeat (SupervisorHeartbeatRequest) -> SupervisorHeartbeatReply, "heartbeat", true;
        send_switchover_rpc => coordinated_switchover (SupervisorSwitchoverRequest) -> SupervisorSwitchoverReply, "switchover", true;
        send_propose_control_plane_rpc => propose_control_plane_entry (SupervisorControlPlaneProposal) -> SupervisorControlPlaneReply, "propose_control_plane", true;
        pub send_forward_bulk_insert_rpc => forward_bulk_insert (sp::ClusterBulkForwardRequest) -> sp::ClusterBulkForwardReply, "forward_bulk_insert", true;
        pub send_replicate_range_batch_rpc => replicate_range_batch (sp::ClusterRangeBatchRequest) -> sp::ClusterRangeBatchReply, "replicate_range_batch", true;
        pub(crate) send_recover_range_wal_rpc => recover_range_wal (sp::ClusterRangeWalRequest) -> sp::ClusterRangeWalReply, "recover_range_wal", false;
        pub send_replicate_range_ddl_rpc => replicate_range_ddl (sp::ClusterDdlSyncRequest) -> sp::ClusterDdlSyncReply, "replicate_range_ddl", true;
        pub send_backfill_range_rpc => backfill_range (sp::ClusterBackfillRangeRequest) -> sp::ClusterBackfillRangeReply, "backfill_range", true;
        pub send_store_archive_shard_rpc => store_archive_shard (sp::ClusterArchiveShardStoreRequest) -> sp::ClusterArchiveShardStoreReply, "store_archive_shard", true;
        pub send_fetch_archive_shard_rpc => fetch_archive_shard (sp::ClusterArchiveShardFetchRequest) -> sp::ClusterArchiveShardFetchReply, "fetch_archive_shard", true;
        pub send_delete_archive_shard_rpc => delete_archive_shard (sp::ClusterArchiveShardDeleteRequest) -> sp::ClusterArchiveShardDeleteReply, "delete_archive_shard", true;
        pub send_export_range_archive_rpc => export_range_archive (sp::ClusterExportRangeArchiveRequest) -> sp::ClusterExportRangeArchiveReply, "export_range_archive", true;
        pub send_get_cluster_topology_rpc => get_cluster_topology (sp::ClusterTopologyRequest) -> sp::ClusterTopologyReply, "get_cluster_topology", true;
    }

    fn vote_request(
        &self,
        req: SupervisorVoteRequest,
    ) -> Result<Request<SupervisorVoteRequest>, String> {
        let mut r = self.decorate_outbound(req);
        if self.is_managed() && self.is_sharded() {
            let (_, li, lt) = self.control_log().summary().map_err(|e| e.to_string())?;
            let tip = format!("{lt}/{li}")
                .parse()
                .map_err(|_| "invalid control log tip")?;
            r.metadata_mut().insert("x-reddb-control-tip", tip);
        }
        Ok(r)
    }

    async fn send_request_vote_rpc(
        &self,
        addr: &str,
        req: SupervisorVoteRequest,
        timeout: Duration,
    ) -> Result<SupervisorVoteReply, String> {
        let mut c = supervisor_client(self.peer_channel(addr, timeout).await?);
        let fut = c.request_vote(self.vote_request(req)?);
        self.finish_peer_rpc(addr, timeout, "request_vote", true, fut)
            .await
    }

    pub async fn send_forward_query_rpc(
        &self,
        addr: &str,
        req: sp::ClusterForwardRequest,
        timeout: Duration,
    ) -> Result<sp::ClusterForwardReply, String> {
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
        req: sp::ClusterForwardRequest,
        timeout: Duration,
    ) -> Result<sp::ClusterForwardReply, ForwardQueryError> {
        self.forward_query_with_budget(addr, req, timeout, || Some(timeout))
            .await
    }

    pub(crate) async fn forward_query_with_budget(
        &self,
        addr: &str,
        req: sp::ClusterForwardRequest,
        connect_timeout: Duration,
        reply_budget: impl FnOnce() -> Option<Duration>,
    ) -> Result<sp::ClusterForwardReply, ForwardQueryError> {
        use http_body_util::BodyExt;
        use prost::Message;
        use tonic::{body::Body, codegen::http};
        use tower::ServiceExt;
        use ForwardQueryError as E;

        let (size, limit) = (
            req.encoded_len(),
            crate::transport::grpc_max_message_bytes(),
        );
        if size > limit {
            return Err(E::TooLarge {
                message: format!(
                    "the statement is too large for one message to another server \
                     ({size} bytes, the limit is {limit} bytes)"
                ),
                sent: false,
            });
        }
        let ch = self
            .peer_channel(addr, connect_timeout)
            .await
            .map_err(E::Connect)?;
        let timeout = reply_budget()
            .ok_or_else(|| E::Connect("forward admission expired before dispatch".into()))?;
        let emitted = Arc::new(AtomicBool::new(false));
        let ch = ch.map_request(|request: http::Request<Body>| {
            let emitted = Arc::clone(&emitted);
            request.map(|body| {
                Body::new(body.map_frame(move |frame| {
                    emitted.store(true, Ordering::Relaxed);
                    frame
                }))
            })
        });
        let mut client = supervisor_client(ch);
        let fut = client.forward_query(self.decorate_outbound(req));
        match tokio::time::timeout(timeout, fut).await {
            Ok(Ok(r)) => Ok(r.into_inner()),
            Ok(Err(e)) if is_message_too_large(&e) => Err(E::TooLarge {
                message: answer_too_large(&e),
                sent: true,
            }),
            Ok(Err(e)) => {
                self.evict_peer_channel(addr);
                if Arc::try_unwrap(emitted).is_ok_and(|f| !f.into_inner()) {
                    return Err(E::Connect(e.to_string()));
                }
                Err(E::Dispatched(e.to_string()))
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err(E::Dispatched("forward_query timeout".into()))
            }
        }
    }

    pub async fn open_replicate_range_stream(
        &self,
        addr: &str,
        outbound: tokio_stream::wrappers::ReceiverStream<sp::ClusterRangeStreamFrame>,
        timeout: Duration,
    ) -> Result<tonic::Streaming<sp::ClusterRangeStreamAck>, tonic::Status> {
        let ch = self
            .peer_channel(addr, timeout)
            .await
            .map_err(tonic::Status::unavailable)?;
        let mut client = supervisor_client(ch);
        let fut = client.replicate_range_stream(self.decorate_outbound(outbound));
        match tokio::time::timeout(timeout, fut).await {
            Ok(Ok(r)) => Ok(r.into_inner()),
            Ok(Err(s)) => {
                if s.code() != tonic::Code::Unimplemented {
                    self.evict_peer_channel(addr);
                }
                Err(s)
            }
            Err(_) => {
                self.evict_peer_channel(addr);
                Err(tonic::Status::deadline_exceeded(
                    "replicate_range_stream open timeout",
                ))
            }
        }
    }

    pub(crate) async fn send_transfer_range_rpc(
        &self,
        addr: &str,
        req: sp::ClusterBackfillRangeRequest,
        timeout: Duration,
    ) -> Result<(), String> {
        let mut client = supervisor_client(self.peer_channel(addr, timeout).await?);
        let fut = client.transfer_range(self.decorate_outbound(req));
        let r = tokio::time::timeout(timeout, fut)
            .await
            .map_err(|_| "owner transfer timed out".to_string())?
            .map_err(|e| e.to_string())?
            .into_inner();
        if !r.ok {
            return Err(r.error);
        }
        Ok(())
    }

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
        let to = ms(750);
        #[cfg(test)]
        let to = tests::probe_timeout(to);
        let status = async {
            let mut c = supervisor_client(self.peer_channel(&peer.addr, to).await.ok()?);
            let mut req = self.decorate_outbound(Default::default());
            let hdr = if observe {
                "x-reddb-observe"
            } else {
                "x-reddb-inventory-only"
            };
            req.metadata_mut().insert(hdr, "1".parse().ok()?);
            let rep = c.supervisor_status(req).await.ok()?;
            let dig = rep.metadata().get("x-reddb-inventory")?;
            let st = rep.get_ref();
            (dig.as_bytes() == expected.as_bytes() && st.node_id == peer.id && st.profile == "data")
                .then(|| rep.into_inner())
        };
        tokio::time::timeout(to, status).await.ok().flatten()
    }
    async fn request_vote_from_peer(
        &self,
        peer: &SupervisorPeer,
        req: SupervisorVoteRequest,
        timeout: Duration,
    ) -> VoteDecision {
        let (term, lsn, dry_run, managed) =
            (req.term, req.last_log_lsn, req.dry_run, self.is_managed());
        let sent = Instant::now();
        let res = self.send_request_vote_rpc(&peer.addr, req, timeout).await;
        let reason = match &res {
            Err(_) => "transport",
            Ok(r) if r.voter_term > term => "newer_term",
            Ok(r) if managed && r.voter_id != peer.id => "voter_mismatch",
            Ok(r) if r.granted => "granted",
            Ok(r) => match r.refusal_reason.as_str() {
                s @ ("leader_alive"
                | "already_voted"
                | "watermark_not_covered"
                | "stale_term"
                | "not_voter") => s,
                _ => "other_refusal",
            },
        };
        sup_log!(
            debug,
            node_id = %self.config.node_id,
            peer = %peer.id,
            term,
            dry_run,
            reason,
            elapsed_us = sent.elapsed().as_micros() as u64,
            "election vote response"
        );
        let Ok(r) = res else {
            return stale_term_refusal(term, term);
        };
        if r.granted && r.voter_term <= term && (!managed || r.voter_id == peer.id) {
            return VoteDecision::Granted;
        }
        if r.voter_term > term {
            let _ = self.adopt_term(r.voter_term);
        }
        if r.voter_watermark > 0 {
            let _ = self.advance_watermark(r.voter_watermark);
        }
        match r.refusal_reason.as_str() {
            "watermark_not_covered" => VoteDecision::Refused(RefusalReason::WatermarkNotCovered {
                candidate_lsn: lsn,
                watermark: r.voter_watermark,
            }),
            "already_voted" => VoteDecision::Refused(RefusalReason::AlreadyVoted {
                term: r.voter_term,
                voted_for: r.voted_for,
            }),
            _ => stale_term_refusal(term, r.voter_term.max(term)),
        }
    }
}

fn upsert_peer(peers: &mut Vec<SupervisorPeer>, peer: SupervisorPeer) {
    if let Some(e) = peers.iter_mut().find(|p| p.id == peer.id) {
        *e = peer;
    } else {
        peers.push(peer);
    }
}

struct ShardedFollowerState {
    timeout: Duration,
    retry_after: Instant,
    predecessor: Option<(String, Instant, u64)>,
    prepared: Option<Instant>,
    prep_job: Option<JoinHandle<()>>,
}

fn stale_term_refusal(candidate_term: u64, voter_term: u64) -> VoteDecision {
    VoteDecision::Refused(RefusalReason::StaleTerm {
        candidate_term,
        voter_term,
    })
}

impl Drop for SupervisorNode {
    fn drop(&mut self) {
        self.stop();
    }
}

struct GrpcElectionTransport {
    node: Arc<SupervisorNode>,
    handle: tokio::runtime::Handle,
    started_at: Instant,
    rpc_timeout: Duration,
    prefetched: HashMap<(u64, bool), HashMap<String, VoteDecision>>,
    bump_failed: bool,
}

impl GrpcElectionTransport {
    fn new(node: Arc<SupervisorNode>, handle: tokio::runtime::Handle, timeout: Duration) -> Self {
        Self {
            node,
            handle,
            started_at: Instant::now(),
            rpc_timeout: timeout.min(ms(DEFAULT_RPC_TIMEOUT_MS)),
            prefetched: HashMap::new(),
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
        let needed = quorum_threshold(&self.node.voting_members());
        let (node, rpc_timeout) = (Arc::clone(&self.node), self.rpc_timeout);
        let proto_req = SupervisorVoteRequest {
            candidate_id: req.candidate_id.clone(),
            term: req.term,
            last_log_lsn: req.last_log_lsn,
            dry_run: req.dry_run,
            candidate_addr: node.config.advertise_addr.clone(),
        };
        let results = self.handle.block_on(async move {
            let mut set = JoinSet::new();
            for peer in peers {
                let (n, r) = (Arc::clone(&node), proto_req.clone());
                set.spawn(async move {
                    let decision = n.request_vote_from_peer(&peer, r, rpc_timeout).await;
                    (peer.id, decision)
                });
            }
            let (mut map, mut grants) = (HashMap::new(), 1usize);
            while let Some(Ok((peer_id, decision))) = set.join_next().await {
                grants += usize::from(decision.is_granted());
                map.insert(peer_id, decision);
                if grants >= needed {
                    set.abort_all();
                    break;
                }
            }
            map
        });
        self.prefetched.insert(key, results);
    }
}

impl ElectionTransport for GrpcElectionTransport {
    fn members(&self) -> Vec<Member> {
        self.node.voting_members()
    }

    fn request_vote(&mut self, peer_id: &str, req: &VoteRequest) -> VoteDecision {
        if !req.dry_run && self.bump_failed {
            return stale_term_refusal(req.term, self.node.current_term());
        }
        self.prefetch_round(req);
        self.prefetched
            .get(&(req.term, req.dry_run))
            .and_then(|map| map.get(peer_id))
            .cloned()
            .unwrap_or_else(|| stale_term_refusal(req.term, req.term))
    }

    fn elapsed(&self) -> Duration {
        self.started_at.elapsed()
    }

    fn bump_term(&mut self, new_term: u64) {
        if let Err(err) = self.node.persist_self_vote_and_term(new_term) {
            sup_log!(error, term = new_term, error = %err, "failed to durably persist self-vote and term; aborting real vote");
            self.bump_failed = true;
        }
    }

    fn promote(&mut self, new_term: u64) {
        let (n, c) = (&self.node, &self.node.config);
        let SupervisorProfileInner::Data {
            runtime: rt,
            control_log: cl,
            ..
        } = &n.profile
        else {
            return;
        };
        let deadline = Instant::now() + ms(c.lease_safety_margin_ms);
        let payload =
            |t| format!("term={t};leader={};addr={}", c.node_id, c.advertise_addr).into_bytes();
        let kind = DurableControlPlaneKind::LeaderConfiguration;
        if n.is_sharded() {
            if n.adopt_term(new_term).ok() != Some(new_term) {
                return;
            }
            let Ok(marker) = cl.append(new_term, kind, payload(new_term)) else {
                return;
            };
            if n.is_managed() && !self.handle.block_on(n.confirm_control_leadership(&marker)) {
                return;
            }
            let _ballot = n.ballot_lock();
            if n.current_term() != new_term || n.is_stopped() {
                return;
            }
            let now = Instant::now();
            let mut tr = n.tracker.lock();
            tr.mark_promoted(new_term, &c.node_id, &c.advertise_addr, deadline, true);
            for p in n.remote_peers() {
                tr.peer_watermark_requested_at.insert(p.id.clone(), now);
                tr.peer_last_seen.insert(p.id, now);
            }
            return;
        }
        if c.self_fence_on_quorum_loss {
            rt.renew_supervisor_lease(deadline);
        }
        let lsn = rt.current_durable_logical_lsn();
        match rt.promote_to_primary_in_process(&c.node_id, new_term, lsn) {
            Ok(out) => {
                let _ = cl.append(out.term, kind, payload(out.term));
                n.tracker.lock().mark_promoted(
                    out.term,
                    &c.node_id,
                    &c.advertise_addr,
                    deadline,
                    false,
                );
            }
            Err(err) => {
                if c.self_fence_on_quorum_loss {
                    rt.fence_supervisor_lease_loss();
                }
                sup_log!(error, term = new_term, error = %err, "in-process hot promotion failed after winning election");
            }
        }
    }
}

const LOAD_BUCKETS: [LoadBucket; 4] = [
    LoadBucket::Low,
    LoadBucket::Medium,
    LoadBucket::High,
    LoadBucket::Saturated,
];
const LIVENESS: [LivenessStatus; 3] = [
    LivenessStatus::Alive,
    LivenessStatus::Suspect,
    LivenessStatus::Unreachable,
];

pub fn encode_signal_message(msg: &SignalPlaneMessage) -> SupervisorSignalMessage {
    use SignalPlaneMessage as S;
    let b = |x| LOAD_BUCKETS.iter().position(|v| *v == x).unwrap_or(0) as u32;
    let d = SupervisorSignalMessage::default();
    match msg {
        S::LivenessObservation(v) => SupervisorSignalMessage {
            kind: 1,
            subject_member: v.observed.clone(),
            observer_member: v.observer.clone(),
            u64_a: v.incarnation,
            u32_a: LIVENESS.iter().position(|x| *x == v.status).unwrap_or(0) as u32 + 1,
            ..d
        },
        S::MemberHealthInput(v) => SupervisorSignalMessage {
            kind: 2,
            subject_member: v.member.clone(),
            u32_a: v.error_count,
            u64_a: v.replication_lag_records,
            flag_a: v.read_only,
            flag_b: v.self_fenced,
            ..d
        },
        S::LoadMetricSample(v) => SupervisorSignalMessage {
            kind: 3,
            subject_member: v.member.clone(),
            u32_a: (b(v.disk_pressure) << 16) | (b(v.cpu_pressure) << 8) | b(v.range_hotness),
            u32_b: ((v.write_throughput_bucket as u32) << 16) | (v.read_throughput_bucket as u32),
            ..d
        },
        S::CatalogVersionHint(v) => SupervisorSignalMessage {
            kind: 4,
            subject_member: v.member.clone(),
            u64_a: v.ownership_catalog_version,
            u64_b: v.topology_generation,
            u64_c: v.placement_generation,
            ..d
        },
        S::TopologyHint(v) => SupervisorSignalMessage {
            kind: 5,
            subject_member: v.member.clone(),
            str_a: v.endpoint.clone(),
            str_b: v.region.clone(),
            str_c: v.failure_domain.clone(),
            ..d
        },
    }
}

pub fn decode_signal_message(msg: &SupervisorSignalMessage) -> Option<SignalPlaneMessage> {
    use SignalPlaneMessage as S;
    let bucket = |raw: u32| LOAD_BUCKETS.get(raw as usize).copied();
    let member = msg.subject_member.clone();
    match msg.kind {
        1 => Some(S::LivenessObservation(LivenessObservation {
            observer: msg.observer_member.clone(),
            observed: member,
            incarnation: msg.u64_a,
            status: *LIVENESS.get(msg.u32_a.checked_sub(1)? as usize)?,
        })),
        2 => Some(S::MemberHealthInput(MemberHealthInput {
            member,
            error_count: msg.u32_a,
            replication_lag_records: msg.u64_a,
            read_only: msg.flag_a,
            self_fenced: msg.flag_b,
        })),
        3 => Some(S::LoadMetricSample(LoadMetricSample {
            member,
            disk_pressure: bucket((msg.u32_a >> 16) & 0xff)?,
            cpu_pressure: bucket((msg.u32_a >> 8) & 0xff)?,
            range_hotness: bucket(msg.u32_a & 0xff)?,
            write_throughput_bucket: ((msg.u32_b >> 16) & 0xffff) as u16,
            read_throughput_bucket: (msg.u32_b & 0xffff) as u16,
        })),
        4 => Some(S::CatalogVersionHint(CatalogVersionHint {
            member,
            ownership_catalog_version: msg.u64_a,
            topology_generation: msg.u64_b,
            placement_generation: msg.u64_c,
        })),
        5 => Some(S::TopologyHint(TopologyHint {
            member,
            endpoint: msg.str_a.clone(),
            region: msg.str_b.clone(),
            failure_domain: msg.str_c.clone(),
        })),
        _ => None,
    }
}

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
    use DurableControlPlaneKind as CpKind;
    use SupervisorHeartbeatRequest as HbReq;

    fn secs(v: u64) -> Duration {
        Duration::from_secs(v)
    }

    fn peer(id: &str, addr: &str) -> SupervisorPeer {
        SupervisorPeer::data(id, addr)
    }

    fn hb(id: &str, term: u64) -> HbReq {
        HbReq {
            leader_id: id.into(),
            term,
            ..Default::default()
        }
    }

    fn data_peers(ids: &[&str]) -> Vec<SupervisorPeer> {
        ids.iter()
            .map(|id| peer(id, &format!("http://{id}:5001")))
            .collect()
    }

    fn sharded_cfg(id: &str, addr: &str, peers: Vec<SupervisorPeer>) -> SupervisorConfig {
        SupervisorConfig::from_failover_profile(id, addr, peers, FailoverProfile::AGGRESSIVE)
            .with_mode(SupervisorMode::ShardedCluster)
    }

    fn persistent_rt(path: &Path) -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::persistent(path)).unwrap()
    }

    fn open_sharded(
        dir: &Path,
        id: &str,
        addr: &str,
        peers: Vec<SupervisorPeer>,
        inv: Option<&str>,
    ) -> Arc<SupervisorNode> {
        let rt = persistent_rt(&dir.join(format!("{id}.rdb")));
        let cfg = sharded_cfg(id, addr, peers);
        SupervisorNode::new_data_with_inventory(rt, cfg, inv.map(Into::into))
    }

    fn open_managed(dir: &Path, id: &str, peers: &[&str], inv: &str) -> Arc<SupervisorNode> {
        open_sharded(
            dir,
            id,
            &format!("http://{id}:5001"),
            data_peers(peers),
            Some(inv),
        )
    }

    fn open_role_node(
        dir: &Path,
        file: &str,
        id: &str,
        peers: Vec<SupervisorPeer>,
        repl: ReplicationConfig,
    ) -> (RedDBRuntime, Arc<SupervisorNode>) {
        let opts = RedDBOptions::persistent(dir.join(file))
            .with_replica_loop_enabled(false)
            .with_replication(repl);
        let rt = RedDBRuntime::with_options(opts).unwrap();
        let cfg = SupervisorConfig::from_failover_profile(
            id,
            "http://127.0.0.1:5001",
            peers,
            FailoverProfile::AGGRESSIVE,
        );
        (rt.clone(), SupervisorNode::new_data(rt, cfg))
    }

    fn open_replica(dir: &Path) -> (RedDBRuntime, Arc<SupervisorNode>) {
        let repl = ReplicationConfig::replica("http://127.0.0.1:5000");
        open_role_node(dir, "node.rdb", "replica-a", vec![], repl)
    }

    fn open_primary(
        dir: &Path,
        id: &str,
        peers: Vec<SupervisorPeer>,
    ) -> (RedDBRuntime, Arc<SupervisorNode>) {
        open_role_node(dir, "primary.rdb", id, peers, ReplicationConfig::primary())
    }

    fn open_witness(dir: &Path) -> (SupervisorConfig, Arc<SupervisorNode>) {
        let cfg = SupervisorConfig::from_failover_profile(
            "witness-1",
            "http://127.0.0.1:5003",
            vec![],
            FailoverProfile::AGGRESSIVE,
        );
        let node = SupervisorNode::new_witness(dir, cfg.clone()).unwrap();
        (cfg, node)
    }

    async fn bind_loopback() -> (tokio::net::TcpListener, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        (listener, addr)
    }

    fn spawn_supervisor_server(
        node: Arc<SupervisorNode>,
        listener: tokio::net::TcpListener,
    ) -> JoinHandle<Result<(), tonic::transport::Error>> {
        let svc = crate::grpc::GrpcSupervisorService::new(node);
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(svc.into_server())
                .serve_with_incoming(incoming)
                .await
        })
    }

    fn vote_req(id: &str, term: u64, last_log_lsn: u64, dry_run: bool) -> SupervisorVoteRequest {
        SupervisorVoteRequest {
            candidate_id: id.into(),
            term,
            last_log_lsn,
            dry_run,
            candidate_addr: "http://127.0.0.1:5002".into(),
        }
    }

    fn cp_proto(index: u64, term: u64, kind: u32, payload: &[u8]) -> SupervisorControlPlaneEntry {
        SupervisorControlPlaneEntry {
            index,
            term,
            kind,
            payload: payload.to_vec(),
        }
    }

    trait SupExt {
        fn vote(&self, id: &str, term: u64, lsn: u64, dry: bool) -> SupervisorVoteReply;
        fn append(&self, term: u64, kind: CpKind, p: &[u8]) -> DurableControlPlaneEntry;
        fn append_commit(&self, term: u64, p: &[u8]) -> DurableControlPlaneEntry;
        fn replicate(&self, entries: &[DurableControlPlaneEntry], commit: u64);
        fn set_peer(&self, peer: &str, seen: Instant, seq: u64);
    }

    impl SupExt for SupervisorNode {
        fn vote(&self, id: &str, term: u64, lsn: u64, dry: bool) -> SupervisorVoteReply {
            self.handle_request_vote(vote_req(id, term, lsn, dry))
        }

        fn append(&self, term: u64, kind: CpKind, p: &[u8]) -> DurableControlPlaneEntry {
            self.control_log().append(term, kind, p.to_vec()).unwrap()
        }

        fn append_commit(&self, term: u64, p: &[u8]) -> DurableControlPlaneEntry {
            let e = self.append(term, CpKind::OwnershipTransition, p);
            self.control_log().commit_entry(&e).unwrap();
            e
        }

        fn replicate(&self, entries: &[DurableControlPlaneEntry], commit: u64) {
            self.control_log()
                .replicate_entries(entries, commit)
                .unwrap();
        }

        fn set_peer(&self, peer: &str, seen: Instant, seq: u64) {
            let mut t = self.tracker.lock();
            t.peer_last_seen.insert(peer.into(), seen);
            t.peer_heartbeat_seq.insert(peer.into(), seq);
        }
    }

    fn assert_same_cp_state(a: &SupervisorNode, b: &SupervisorNode) {
        let (sa, sb) = (
            a.control_log().load_state().unwrap(),
            b.control_log().load_state().unwrap(),
        );
        assert_eq!(sa, sb);
    }

    fn prepare_hb(leader: &SupervisorNode, peer: &str, term: u64) -> PeerHeartbeatPlan {
        let mut cache = None;
        let (cp_commit, cp_last, _) = leader.control_log().summary().unwrap();
        let ctx = HbCtx {
            term,
            wm: 0,
            head: 0,
            lease_ms: 5_000,
            cp_commit,
            cp_last,
        };
        leader.prepare_peer_heartbeat(peer, ctx, &mut cache)
    }

    fn record_hb(
        leader: &SupervisorNode,
        peer: &str,
        term: u64,
        plan: &PeerHeartbeatPlan,
        r: &SupervisorHeartbeatReply,
    ) {
        leader
            .tracker
            .lock()
            .record_peer_control_outcome(peer, term, plan.sent, Some(r), true);
    }

    fn exchange_hb(
        leader: &SupervisorNode,
        follower: &SupervisorNode,
        peer: &str,
        term: u64,
    ) -> (bool, Vec<u64>, u64, bool, u64) {
        let plan = prepare_hb(leader, peer, term);
        let idx = plan
            .request
            .control_plane_entries
            .iter()
            .map(|e| e.index)
            .collect();
        let commit = plan.request.control_plane_commit_index;
        let r = follower.handle_heartbeat(plan.request.clone());
        record_hb(leader, peer, term, &plan, &r);
        (
            plan.sent.0,
            idx,
            commit,
            r.accepted,
            r.peer_control_plane_last_index,
        )
    }

    #[test]
    fn parse_supervisor_peers_supports_data_and_witness_specs() {
        let peers = parse_supervisor_peers(
            "node-1=http://127.0.0.1:5001, node-2=127.0.0.1:5002|data, witness-1=http://127.0.0.1:5003|witness, witness:w2=127.0.0.1:5004",
        )
        .unwrap();
        assert_eq!(
            peers,
            vec![
                SupervisorPeer::data("node-1", "http://127.0.0.1:5001"),
                SupervisorPeer::data("node-2", "http://127.0.0.1:5002"),
                SupervisorPeer::witness("witness-1", "http://127.0.0.1:5003"),
                SupervisorPeer::witness("w2", "http://127.0.0.1:5004"),
            ]
        );
    }

    #[test]
    fn a_supervisor_peer_with_another_scheme_stays_a_member_without_an_address() {
        let peers = parse_supervisor_peers("a=http://a:5001,b=red://b:5050,c=c:5001").unwrap();
        let addresses: Vec<_> = peers.iter().map(|p| p.addr.as_str()).collect();
        assert_eq!(addresses, ["http://a:5001", "", "http://c:5001"]);
        assert!(parse_supervisor_peers("a=http://a:5001,b=").is_err());
    }

    #[tokio::test]
    async fn sharded_heartbeats_do_not_wait_on_standalone_publication() {
        let dir = tempfile::tempdir().unwrap();
        let rt = persistent_rt(&dir.path().join("node.rdb"));
        let store = rt.db().store();
        store
            .try_set_config_tree("replication", &crate::json!({"last_applied_lsn": 7}))
            .unwrap();
        let n = SupervisorNode::new_data(rt, sharded_cfg("a", "http://a:5001", vec![]));
        assert_eq!(n.advance_watermark(42), 42);
        let h = tokio::runtime::Handle::current();
        let (tx, rx) = std::sync::mpsc::channel();
        let pub_lock = store.vault_publication_lock.lock();
        let worker = std::thread::spawn(move || {
            let req = |term| HbReq {
                commit_watermark: 20,
                ..hb("b", term)
            };
            let t = n.current_term();
            let res = (
                n.handle_heartbeat(req(t)),
                n.handle_heartbeat(req(t - 1)),
                h.block_on(n.broadcast_heartbeat_once()),
            );
            tx.send(res).unwrap();
        });
        let res = rx.recv_timeout(secs(3));
        drop(pub_lock);
        worker.join().unwrap();
        let (ok, stale, acks) = res.unwrap();
        assert!(ok.accepted && !stale.accepted && acks == 1);
        for r in [ok, stale] {
            assert_eq!((r.peer_applied_lsn, r.peer_watermark), (7, 42));
        }
    }

    #[tokio::test]
    async fn committed_placement_unlocks_before_followers_finish_notification() {
        use crate::cluster::live_coordinator::{
            ClusterCatalogEvent, ClusterConfig, LiveClusterCoordinator,
        };
        let dir = tempfile::tempdir().unwrap();
        let (listener, addr) = bind_loopback().await;
        let leader = open_sharded(dir.path(), "a", &addr, vec![peer("b", &addr)], None);
        let follower = open_sharded(
            dir.path(),
            "b",
            &addr,
            vec![peer("a", "http://127.0.0.1:1")],
            None,
        );
        let coord = LiveClusterCoordinator::new(
            ClusterConfig::new("test", "a", "127.0.0.1:1", "", "", vec![]),
            Arc::clone(&leader),
        );
        let srv = spawn_supervisor_server(follower, listener);
        let payload =
            serde_json::to_vec(&ClusterCatalogEvent::FailoverRanges { ranges: vec![] }).unwrap();
        let prop = SupervisorControlPlaneProposal {
            kind: CpKind::OwnershipTransition.as_u8().into(),
            payload: payload.clone(),
        };
        let fut = leader.handle_propose_control_plane_entry(prop);
        tokio::pin!(fut);
        while leader.control_plane_commit_index() == 0 {
            tokio::select! {
                biased;
                reply = &mut fut => panic!("{reply:?}"),
                _ = tokio::task::yield_now() => {}
            }
        }
        tokio::select! {
            biased;
            guard = coord.guard_placement_proposal(&payload) => assert!(guard.unwrap().is_some()),
            _ = std::future::ready(()) => panic!(),
        }
        assert!(fut.await.committed);
        srv.abort();
    }

    #[tokio::test]
    async fn a_leader_without_a_majority_gives_no_right_to_write() {
        let (listener, addr) = bind_loopback().await;
        let nobody = "http://127.0.0.1:1";
        let node = |id: &str| {
            let peers = ["a", "b", "c", "d", "e"]
                .into_iter()
                .filter(|o| *o != id)
                .map(|o| peer(o, if o == "b" { &addr } else { nobody }))
                .collect();
            SupervisorNode::new_data(RedDBRuntime::mem(), sharded_cfg(id, nobody, peers))
        };
        let (leader, owner) = (node("a"), node("b"));
        let srv = spawn_supervisor_server(Arc::clone(&owner), listener);
        owner.tracker.lock().cluster_lease_deadline = None;
        {
            let mut t = leader.tracker.lock();
            (t.is_control_leader, t.cluster_lease_deadline) = (true, None);
        }
        for _ in 0..3 {
            assert_eq!(leader.broadcast_heartbeat_once().await, 2);
            assert!(!owner.has_valid_cluster_lease());
        }
        leader.tracker.lock().cluster_lease_deadline = Some(Instant::now() + secs(60));
        assert_eq!(leader.broadcast_heartbeat_once().await, 2);
        assert!(owner.has_valid_cluster_lease());
        srv.abort();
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
            PROBE_WATCHDOG
                .scope(secs(60), check_inventory_during_publication())
                .await;
        }
    }

    async fn check_inventory_during_publication() {
        let dir = tempfile::tempdir().unwrap();
        let rt = persistent_rt(&dir.path().join("probe.rdb"));
        let store = rt.db().store();
        let (listener, addr) = bind_loopback().await;
        let p = peer("a", &addr);
        let cfg = sharded_cfg("a", &addr, vec![p.clone()]);
        let node = SupervisorNode::new_data_with_inventory(rt, cfg, Some("abc".into()));
        let srv = spawn_supervisor_server(Arc::clone(&node), listener);
        assert_eq!(
            node.inventory_status(&p, true).await.unwrap().role,
            "standalone"
        );

        let (locked, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        let writer = tokio::task::spawn_blocking(move || {
            let _pub = store.vault_publication_lock.lock();
            locked.send(()).unwrap();
            let _ = wait.blocking_recv();
        });
        ready.await.unwrap();
        let matched = node.matches_inventory(&p).await;
        drop(release);
        writer.await.unwrap();
        assert!(matched && !node.matches_inventory(&peer("b", &addr)).await);
        srv.abort();
    }

    #[tokio::test]
    async fn cached_forward_only_retries_if_the_request_body_never_left() {
        let dir = tempfile::tempdir().unwrap();
        let (listener, addr) = bind_loopback().await;
        let n = open_sharded(dir.path(), "a", &addr, vec![peer("a", &addr)], Some("abc"));
        let to = secs(3);
        let ch = Endpoint::from_shared(addr.clone()).unwrap().connect_lazy();
        n.peer_channels.lock().insert(addr.clone(), ch);
        let reset = async {
            drop(
                tokio::time::timeout(to, listener.accept())
                    .await
                    .unwrap()
                    .unwrap(),
            )
        };
        let ((), r) = tokio::join!(
            reset,
            n.forward_query_with_stage(&addr, Default::default(), to)
        );
        assert!(matches!(r, Err(ForwardQueryError::Connect(_))));
        assert!(!n.peer_channels.lock().contains_key(&addr));
        let srv = spawn_supervisor_server(Arc::clone(&n), listener);
        let r = n
            .forward_query_with_stage(&addr, Default::default(), to)
            .await;
        srv.abort();
        assert!(matches!(r, Err(ForwardQueryError::Dispatched(_))));
    }

    #[tokio::test]
    async fn managed_members_start_fenced_and_workers_never_vote() {
        let dir = tempfile::tempdir().unwrap();
        for id in ["a", "worker"] {
            let n = open_managed(dir.path(), id, &["a", "b", "c"], "abc");
            assert_eq!(
                n.peer_connect_timeout(secs(5)),
                ms(2 * n.config.heartbeat_interval_ms)
            );
            let s = ms(10);
            assert_eq!(n.peer_connect_timeout(s), s);
            let fail = n
                .forward_query_with_stage("http://[", Default::default(), s)
                .await;
            assert!(matches!(fail, Err(ForwardQueryError::Connect(_))));
            assert!(!n.has_valid_cluster_lease() && !n.is_control_leader());
            assert!(n.verify_inbound_auth(&Default::default()).is_err());
            let out = n.decorate_outbound(());
            assert!(n.verify_inbound_auth(out.metadata()).is_ok());
            n.add_dynamic_peer(SupervisorPeer::data("worker", "http://worker:5001"));
            assert_eq!(n.voting_members().len(), 3);
            assert!(!n.is_voter("worker"));
            if id == "worker" {
                n.start_background_loop(&tokio::runtime::Handle::current());
                assert!(n.loop_handle.lock().is_none());
            }
            let cid = if id == "a" { "worker" } else { "a" };
            let v = n.handle_request_vote(SupervisorVoteRequest {
                candidate_id: cid.into(),
                ..Default::default()
            });
            assert!(!v.granted && v.refusal_reason == "not_voter");
        }
    }

    #[test]
    fn managed_voters_stagger_campaigns_within_the_configured_jitter() {
        let dir = tempfile::tempdir().unwrap();
        let voters = ["node-1", "node-2", "node-3"];
        let nodes = voters.map(|id| {
            let mut peers = data_peers(&voters);
            peers.rotate_left(voters.iter().position(|v| *v == id).unwrap());
            let cfg = sharded_cfg(id, &format!("http://{id}:5001"), peers)
                .with_timings(80, 1150, 125, 1100, 800);
            let rt = persistent_rt(&dir.path().join(format!("{id}.rdb")));
            SupervisorNode::new_data_with_inventory(rt, cfg, Some("abc".into()))
        });
        for _ in 0..16 {
            let mut t = nodes
                .each_ref()
                .map(|n| n.next_election_timeout().as_millis());
            t.sort();
            assert!((1150..1160).contains(&t[0]) && t[2] < 1275);
            assert!(t.windows(2).all(|w| w[1] - w[0] >= 30));
        }
    }

    #[test]
    fn managed_vote_survives_a_delayed_competing_election_until_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = sharded_cfg("a", "http://a:5001", data_peers(&["a", "b", "c"]))
            .with_timings(120, 1600, 300, 1100, 800);
        let rt = persistent_rt(&dir.path().join("vote.rdb"));
        let n = SupervisorNode::new_data_with_inventory(rt, cfg, Some("abc".into()));
        assert!(n.vote("b", 2, 0, false).granted);
        assert!(!n.vote("c", 3, 0, true).granted && !n.vote("c", 3, 0, false).granted);
        assert!(n.persist_self_vote_and_term(3).is_err());
        assert!(!n.has_valid_cluster_lease() && n.current_term() == 2);
        *n.managed_ballot.lock() = Some((2, Instant::now() - secs(2)));
        n.tracker.lock().cluster_lease_deadline = Some(Instant::now() + secs(1));
        assert!(!n.vote("c", 3, 0, false).granted);
        n.tracker.lock().cluster_lease_deadline = None;
        assert!(n.vote("c", 3, 0, false).granted);
    }

    #[tokio::test]
    async fn managed_promotion_commits_inherited_catalog_before_a_lease() {
        let dir = tempfile::tempdir().unwrap();
        let (listener, addr) = bind_loopback().await;
        let peers = vec![peer("a", "http://127.0.0.1:1"), peer("b", &addr)];
        let a = open_sharded(dir.path(), "a", &addr, peers.clone(), Some("abc"));
        let b = open_sharded(dir.path(), "b", &addr, peers, Some("abc"));
        b.replicate(&[a.append(1, CpKind::OwnershipTransition, &[1])], 1);
        a.persist_self_vote_and_term(2).unwrap();
        let marker = a.append(2, CpKind::LeaderConfiguration, &[2]);
        let srv = spawn_supervisor_server(Arc::clone(&b), listener);
        assert_eq!(a.cached_control_plane_commit_index(), 0);
        assert!(a.confirm_control_leadership(&marker).await);
        assert!(!a.has_valid_cluster_lease() && !b.has_valid_cluster_lease());
        let got = (
            a.cached_control_plane_commit_index(),
            a.control_plane_commit_index(),
        );
        assert_eq!(got, (marker.index, marker.index));
        assert_eq!(
            b.control_log().load_state().unwrap().entries.last(),
            Some(&marker)
        );
        a.adopt_term(3).unwrap();
        assert!(!a.confirm_control_leadership(&marker).await);
        srv.abort();
    }

    #[test]
    fn managed_vote_requires_control_history_even_with_current_data_lsn() {
        let dir = tempfile::tempdir().unwrap();
        let open = |id: &str| open_managed(dir.path(), id, &["a", "b", "c"], "abc");
        let (voter, cand) = (open("a"), open("b"));
        let kind: u32 = CpKind::OwnershipTransition.as_u8().into();
        cand.replicate(&[voter.append_commit(1, &[1])], 1);
        let next = voter.append_commit(2, &[2]);
        drop(voter);
        let voter = open("a");
        let rpc_vote =
            |dry| voter.handle_vote_rpc(cand.vote_request(vote_req("b", 3, 42, dry)).unwrap());
        for dry in [true, false] {
            let r = rpc_vote(dry);
            assert!(!r.granted && r.refusal_reason == "control_log_behind");
        }
        assert!(!voter.vote("b", 3, 42, false).granted);
        let mut req = HbReq {
            lease_duration_ms: 5000,
            ..hb("b", 2)
        };
        assert!(!voter.handle_heartbeat(req.clone()).accepted);
        let mut gap = req.clone();
        gap.control_plane_entries
            .push(cp_proto(2, 2, u32::MAX, &[2]));
        assert!(!voter.handle_heartbeat(gap).accepted);
        req.control_plane_entries.extend([
            cp_proto(1, 1, kind, &[1]),
            cp_proto(next.index, next.term, kind, &[9]),
        ]);
        assert!(!voter.handle_heartbeat(req).accepted && !voter.has_valid_cluster_lease());
        let saved = voter.control_log().load_state().unwrap();
        assert_eq!(saved.entries.last(), Some(&next));
        cand.replicate(&saved.entries, 1);
        assert!(rpc_vote(false).granted);
    }

    #[test]
    fn managed_voter_rejects_terms_behind_heartbeat_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let open = || open_managed(dir.path(), "a", &["a", "b", "c"], "abc");
        let n = open();
        assert!(n.vote("b", 2, 0, false).granted);
        assert!(n.handle_heartbeat(hb("c", 7)).accepted);
        drop(n);

        let n = open();
        assert_eq!(n.current_term(), 7);
        for dry in [true, false] {
            let r = n.vote("b", 6, 0, dry);
            assert!(!r.granted && r.refusal_reason == "stale_term" && r.voter_term == 7);
        }
        assert!(n.persist_self_vote_and_term(6).is_err());
        let SupervisorProfileInner::Data {
            last_vote_store: lvs,
            ..
        } = &n.profile
        else {
            unreachable!()
        };
        let last = lvs.load().unwrap();
        assert_eq!((last.term, last.voted_for.as_deref()), (2, Some("b")));
        assert!(n.vote("b", 8, 0, true).granted);
    }

    #[tokio::test]
    async fn leader_failover_credits_only_observed_silence_after_fresh_peer_reports() {
        let dir = tempfile::tempdir().unwrap();
        let n = open_managed(dir.path(), "a", &["a", "b", "c"], "abc");
        let (poll, seq) = (Instant::now(), 5);
        let (grace, contact) = (poll - ms(1), poll - secs(2));
        {
            let mut t = n.tracker.lock();
            (t.is_control_leader, t.heartbeat_seq) = (true, seq);
        }
        for p in ["b", "c"] {
            n.set_peer(p, grace, seq);
        }
        assert!(!n.retain_leader_contact("b", contact, seq));
        assert_eq!(n.tracker.lock().peer_last_seen["b"], grace);
        n.set_peer("c", poll, seq + 1);
        assert!(n.retain_leader_contact("b", contact, seq));
        assert_eq!(n.tracker.lock().peer_last_seen["b"], contact);
        n.set_peer("b", poll, seq + 2);
        assert!(n.retain_leader_contact("b", contact, seq));
        assert_eq!(n.tracker.lock().peer_last_seen["b"], poll);
    }

    #[tokio::test]
    async fn dynamic_cluster_leader_failover_credits_predecessor_silence_without_clock_skew() {
        let dir = tempfile::tempdir().unwrap();
        let peers = data_peers(&["node-1", "node-2", "node-3"]);
        let n = open_sharded(dir.path(), "node-1", "http://node-1:5001", peers, None);
        assert!(n.inventory_id().is_none());
        let tick = Instant::now();
        let contact = tick - secs(12);
        {
            let mut t = n.tracker.lock();
            t.is_control_leader = true;
            for p in ["node-2", "node-3"] {
                t.peer_last_seen.insert(p.into(), tick);
            }
        }
        assert!(!n.retain_leader_contact("node-3", contact, 0));
        assert_eq!(n.tracker.lock().peer_last_seen["node-3"], tick);
        n.tracker.lock().heartbeat_seq = 1;
        n.set_peer("node-2", tick, 1);
        assert!(n.retain_leader_contact("node-3", contact, 0));
        assert_eq!(n.tracker.lock().peer_last_seen["node-3"], contact);
    }

    #[test]
    fn a_heartbeat_that_arrives_late_gives_no_right_to_write() {
        let cfg = sharded_cfg("a", "http://a:5001", data_peers(&["b"]));
        let n = SupervisorNode::new_data(RedDBRuntime::mem(), cfg);
        n.tracker.lock().cluster_lease_deadline = None;
        let step = |clock| {
            let r = n.handle_heartbeat(HbReq {
                lease_duration_ms: 2_000,
                lease_clock_ms: clock,
                ..hb("b", 1)
            });
            assert!(r.accepted);
            (n.has_valid_cluster_lease(), r.lease_clock_ms)
        };
        let (first, ans) = step(Some(0));
        assert!(!first && step(Some(ans)).0);
        std::thread::sleep(ms(2_100));
        let (late, ans) = step(Some(ans));
        assert!(!late && !step(Some(ans + 60_000)).0);
        assert!(!step(Some(1)).0 && step(Some(ans)).0);
        n.tracker.lock().cluster_lease_deadline = None;
        assert!(step(None).0);
    }

    #[test]
    fn withdrawn_promotion_evidence_survives_late_heartbeat_replies() {
        let cfg = sharded_cfg("a", "http://a:5001", vec![]);
        let sup = SupervisorNode::new_data(RedDBRuntime::mem(), cfg);
        let mut r = SupervisorHeartbeatReply {
            accepted: true,
            peer_id: "b".into(),
            peer_term: 7,
            peer_range_watermarks: vec![sp::RangeWatermark {
                collection: "kv".into(),
                range_id: 3,
                applied_epoch: 2,
                applied_term: 7,
                applied_lsn: 20,
                pending_write: true,
            }],
            ..Default::default()
        };
        let obs = |w, rep: &SupervisorHeartbeatReply| {
            sup.tracker.lock().record_peer_watermarks("b", w, 7, rep)
        };
        let proof = |ep| sup.peer_promotion_watermark("b", "kv", 3, ep, secs(10));
        let pend = || sup.peer_pending_write("b", "kv", 3, secs(10));
        let now = Instant::now();
        obs(now - secs(11), &r);
        assert!(proof(2).is_none() && !pend());
        obs(now - secs(1), &r);
        assert!(pend() && proof(2) == Some((7, 20)) && proof(3).is_none());
        let old = r.clone();
        r.peer_range_watermarks.clear();
        obs(now, &r);
        obs(now - ms(1), &old);
        assert!(proof(2).is_none() && !pend() && sup.peer_range_watermarks().is_empty());
    }

    #[tokio::test]
    async fn new_cluster_leader_starts_a_fresh_peer_observation_window() {
        let dir = tempfile::tempdir().unwrap();
        let peers = vec![peer("node-1", "http://127.0.0.1:5001")];
        let sup = open_sharded(dir.path(), "node-2", "http://127.0.0.1:5002", peers, None);
        let win = secs(10);
        assert_eq!(sup.peer_connect_timeout(win), win);
        sup.tracker
            .lock()
            .peer_last_seen
            .insert("node-1".into(), Instant::now() - win * 2);
        assert!(!sup.recently_seen_peers(win).contains("node-1"));
        let mut el =
            GrpcElectionTransport::new(Arc::clone(&sup), tokio::runtime::Handle::current(), win);
        el.promote(sup.current_term() + 1);
        assert!(sup.is_control_leader() && sup.recently_seen_peers(win).contains("node-1"));
    }

    #[test]
    fn persist_self_vote_and_term_survives_reopen_and_blocks_double_vote() {
        let dir = tempfile::tempdir().unwrap();
        let (_, sup) = open_replica(dir.path());
        sup.persist_self_vote_and_term(4).unwrap();
        assert_eq!(sup.current_term(), 4);
        let r = sup.vote("replica-b", 4, 100, false);
        assert!(!r.granted && r.refusal_reason == "already_voted" && r.voted_for == "replica-a");
    }

    #[test]
    fn leased_primary_refuses_competing_real_vote_until_lease_expires() {
        let dir = tempfile::tempdir().unwrap();
        let peers = vec![SupervisorPeer::data("replica-b", "http://127.0.0.1:5002")];
        let (rt, sup) = open_primary(dir.path(), "primary-a", peers);
        rt.renew_supervisor_lease(Instant::now() + secs(5));
        let r = sup.vote("replica-b", 2, 100, false);
        assert!(!r.granted && r.refusal_reason == "leader_alive");
        rt.fence_supervisor_lease_loss();
        let g = sup.vote("replica-b", 2, 100, false);
        assert!(g.granted && g.voted_for == "replica-b");
    }

    #[test]
    fn heartbeat_without_persisted_proposal_cannot_supply_catalog_quorum() {
        let dir = tempfile::tempdir().unwrap();
        let (_, witness) = open_witness(dir.path());
        let entry = DurableControlPlaneEntry {
            term: 1,
            index: 1,
            kind: CpKind::OwnershipTransition,
            payload: vec![42],
        };
        let req = HbReq {
            control_plane_entries: proto_cp_entries(vec![entry.clone()]),
            ..hb("primary-1", entry.term)
        };
        let path = witness.control_log().path();
        std::fs::create_dir(path).unwrap();
        let failed = witness.handle_heartbeat(req.clone());
        assert!(acknowledges(&failed, None) && !acknowledges(&failed, Some(&entry)));
        std::fs::remove_dir(path).unwrap();
        let mut reply = witness.handle_heartbeat(req);
        assert!(acknowledges(&reply, Some(&entry)));
        reply.peer_term += 1;
        assert!(!acknowledges(&reply, Some(&entry)));
    }

    #[test]
    fn witness_supervisor_persists_monotonic_watermark_and_refuses_lagging_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let (cfg, w) = open_witness(dir.path());
        assert!(!w.boots_data_plane() && w.profile() == RuntimeProfile::Witness);
        let req = HbReq {
            leader_addr: "http://127.0.0.1:5001".into(),
            commit_watermark: 42,
            lease_duration_ms: 5_000,
            leader_head_lsn: 42,
            ..hb("primary-1", 1)
        };
        let rep = w.handle_heartbeat(req);
        assert!(rep.accepted && rep.peer_watermark == 42);
        drop(w);
        let r = SupervisorNode::new_witness(dir.path(), cfg).unwrap();
        assert_eq!(r.current_watermark(), 42);
        let no = r.vote("replica-lagging", 2, 41, false);
        assert!(
            !no.granted && no.refusal_reason == "watermark_not_covered" && no.voter_watermark == 42
        );
        let ok = r.vote("replica-caught-up", 2, 42, false);
        assert!(ok.granted && ok.voter_term == 2);
        let has_rdb = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .any(|e| e.path().extension().and_then(|x| x.to_str()) == Some("rdb"));
        assert!(!has_rdb);
    }

    #[test]
    fn signal_plane_protobuf_round_trips_all_five_closed_variants() {
        use SignalPlaneMessage as S;
        let samples = [
            S::LivenessObservation(LivenessObservation {
                observer: "n1".into(),
                observed: "n2".into(),
                incarnation: 7,
                status: LivenessStatus::Suspect,
            }),
            S::MemberHealthInput(MemberHealthInput {
                member: "n2".into(),
                error_count: 3,
                replication_lag_records: 19,
                read_only: true,
                self_fenced: false,
            }),
            S::LoadMetricSample(LoadMetricSample {
                member: "n1".into(),
                disk_pressure: LoadBucket::Medium,
                cpu_pressure: LoadBucket::High,
                range_hotness: LoadBucket::Saturated,
                write_throughput_bucket: 450,
                read_throughput_bucket: 900,
            }),
            S::CatalogVersionHint(CatalogVersionHint {
                member: "n1".into(),
                ownership_catalog_version: 11,
                topology_generation: 22,
                placement_generation: 33,
            }),
            S::TopologyHint(TopologyHint {
                member: "n1".into(),
                endpoint: "http://127.0.0.1:5001".into(),
                region: "us-east-1".into(),
                failure_domain: "az-a".into(),
            }),
        ];
        for msg in samples {
            assert_eq!(
                decode_signal_message(&encode_signal_message(&msg)).unwrap(),
                msg
            );
        }
        assert!(decode_signal_message(&SupervisorSignalMessage {
            kind: 99,
            ..Default::default()
        })
        .is_none());
    }

    #[test]
    fn adopt_term_advances_runtime_term_even_after_last_vote_store_persisted_term() {
        let dir = tempfile::tempdir().unwrap();
        let (rt, sup) = open_replica(dir.path());
        assert_eq!(rt.current_replication_term(), 1);
        assert!(sup.vote("replica-b", 2, 10, false).granted);
        assert_eq!(rt.current_replication_term(), 2);
    }

    #[test]
    fn pre_vote_refuses_while_healthy_leader_alive_and_data_voter_checks_applied_lsn() {
        let dir = tempfile::tempdir().unwrap();
        let (rt, sup) = open_primary(dir.path(), "primary-1", vec![]);
        rt.exec("CREATE TABLE pv_guard (id INT)");
        for i in 1..=5 {
            rt.exec(&format!("INSERT INTO pv_guard (id) VALUES ({i})"));
        }
        let head = rt.current_durable_logical_lsn();
        assert!(head >= 5);
        let pre = sup.vote("replica-jittery", 2, head + 10, true);
        assert!(!pre.granted && pre.refusal_reason == "leader_alive");
        let lag = sup.vote("replica-lagging", 2, head - 1, false);
        assert!(!lag.granted && lag.refusal_reason == "watermark_not_covered");
    }

    #[test]
    fn delta_heartbeats_send_zero_entries_in_steady_state_and_only_missing_suffix_on_lag() {
        let dir = tempfile::tempdir().unwrap();
        let open = |id: &str| open_managed(dir.path(), id, &["leader", "follower"], "inv-delta");
        let (l, f) = (open("leader"), open("follower"));
        let term = l.current_term();
        for i in 1..=3u8 {
            l.append_commit(term, &[i]);
        }
        let (ll, fl) = (l.control_log(), f.control_log());
        let (lr, fr) = (ll.disk_read_count(), fl.disk_read_count());
        let r = exchange_hb(&l, &f, "follower", term);
        assert_eq!((r.0, r.1, r.3, r.4), (false, vec![1, 2, 3], true, 3));

        let fw = fl.disk_write_count();
        assert_eq!(fw, 1);
        for _ in 0..5 {
            let r = exchange_hb(&l, &f, "follower", term);
            assert_eq!((r.0, r.1.is_empty(), r.3, r.4), (true, true, true, 3));
        }
        assert_eq!(
            (
                ll.disk_read_count(),
                fl.disk_read_count(),
                fl.disk_write_count()
            ),
            (lr, fr, fw)
        );

        let e4 = l.append(term, CpKind::OwnershipTransition, &[4]);
        let e5 = l.append(term, CpKind::OwnershipTransition, &[5]);
        let r = exchange_hb(&l, &f, "follower", term);
        assert_eq!((r.0, r.1, r.3, r.4), (true, vec![4, 5], true, 5));
        assert_eq!(fl.entries().unwrap(), ll.entries().unwrap());
        assert_eq!(fl.commit_index().unwrap(), 3);

        ll.commit_entry(&e4).unwrap();
        ll.commit_entry(&e5).unwrap();
        let (_, idx, commit, ok, _) = exchange_hb(&l, &f, "follower", term);
        assert!(idx.is_empty() && commit == 5 && ok);
        assert_eq!(
            (
                fl.commit_index().unwrap(),
                f.cached_control_plane_commit_index()
            ),
            (5, 5)
        );
    }

    #[test]
    fn delta_heartbeats_resync_conflicting_or_gapped_followers_and_support_legacy_full_only_peers()
    {
        let dir = tempfile::tempdir().unwrap();
        let peers = ["leader", "follower", "legacy"];
        let (l, f) = (
            open_managed(dir.path(), "leader", &peers, "inv-resync"),
            open_managed(dir.path(), "follower", &peers, "inv-resync"),
        );
        let e1 = l.append_commit(1, &[1]);
        let stale = |index, p: &[u8]| DurableControlPlaneEntry {
            index,
            term: 1,
            kind: CpKind::OwnershipTransition,
            payload: p.to_vec(),
        };
        f.replicate(&[e1, stale(2, b"stale-2"), stale(3, b"stale-3")], 1);
        l.adopt_term(2).unwrap();
        l.append_commit(2, b"new-2");

        let r = exchange_hb(&l, &f, "follower", 2);
        assert_eq!((r.0, r.1.len(), r.3, r.4), (false, 2, true, 2));
        assert_same_cp_state(&f, &l);

        for p in [b"new-3", b"new-4", b"new-5"] {
            l.append_commit(2, p);
        }
        l.tracker
            .lock()
            .peer_control_match_index
            .insert("follower".into(), (2, 4));
        let r = exchange_hb(&l, &f, "follower", 2);
        assert_eq!((r.1, r.3, r.4), (vec![5], false, 2));

        let r = exchange_hb(&l, &f, "follower", 2);
        assert_eq!((r.0, r.1.len(), r.3, r.4), (false, 5, true, 5));
        assert_same_cp_state(&f, &l);

        let legacy = |accepted| SupervisorHeartbeatReply {
            accepted,
            peer_term: 2,
            peer_control_plane_last_index: 5,
            peer_id: "legacy".into(),
            ..Default::default()
        };
        for _ in 0..2 {
            let full = prepare_hb(&l, "legacy", 2);
            assert!(!full.sent.0 && full.request.control_plane_entries.len() == 5);
            record_hb(&l, "legacy", 2, &full, &legacy(true));
            let delta = prepare_hb(&l, "legacy", 2);
            assert!(delta.sent.0 && delta.request.control_plane_entries.is_empty());
            record_hb(&l, "legacy", 2, &delta, &legacy(false));
        }
        for rec in [true, false] {
            let pinned = prepare_hb(&l, "legacy", 2);
            assert!(!pinned.sent.0 && pinned.request.control_plane_entries.len() == 5);
            if rec {
                record_hb(&l, "legacy", 2, &pinned, &legacy(true));
            }
        }
    }

    #[test]
    fn supervisor_loop_sleep_delay_charges_sharded_cluster_ticks() {
        for (mode, tick, elapsed, want) in [
            (SupervisorMode::ShardedCluster, 200, 100, 100),
            (SupervisorMode::ShardedCluster, 15, 0, 15),
            (SupervisorMode::PrimaryReplica, 200, 80, 200),
        ] {
            assert_eq!(
                supervisor_loop_sleep_delay(false, mode, ms(tick), ms(200), ms(elapsed)),
                ms(want)
            );
        }
    }

    #[tokio::test]
    async fn remove_dynamic_peer_clears_peer_channel_and_tracker_state() {
        let cfg = SupervisorConfig::from_failover_profile(
            "node-1",
            "http://127.0.0.1:56101",
            vec![peer("node-2", "http://127.0.0.1:56102")],
            FailoverProfile::AGGRESSIVE,
        );
        let sup = SupervisorNode::new_data(RedDBRuntime::mem(), cfg);
        let addr = "http://127.0.0.1:56103".to_string();
        sup.add_dynamic_peer(peer("node-3", &addr));
        let ch = Endpoint::from_shared(addr.clone()).unwrap().connect_lazy();
        sup.peer_channels.lock().insert(addr.clone(), ch);
        {
            let mut t = sup.tracker.lock();
            t.peer_last_seen.insert("node-3".into(), Instant::now());
            t.peer_range_watermarks
                .insert(("node-3".into(), "orders".into(), 1), (1, 42, 1, false));
            t.peer_control_match_index.insert("node-3".into(), (1, 7));
        }
        let has = |id| sup.remote_peers().iter().any(|p| p.id == id);
        assert!(has("node-3"));
        sup.remove_dynamic_peer("node-3");
        assert!(
            !has("node-3")
                && !sup.is_voter("node-3")
                && !sup.peer_channels.lock().contains_key(&addr)
        );
        {
            let t = sup.tracker.lock();
            let has_wm = t
                .peer_range_watermarks
                .keys()
                .any(|(p, _, _)| p == "node-3");
            assert!(!t.peer_last_seen.contains_key("node-3") && !has_wm);
            assert!(!t.peer_control_match_index.contains_key("node-3"));
        }
        sup.remove_dynamic_peer("node-2");
        assert!(!has("node-2") && !sup.is_voter("node-2"));
    }
}
