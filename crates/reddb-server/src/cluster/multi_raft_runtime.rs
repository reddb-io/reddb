#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Per-range Multi-Raft runtime engine, durable state store, and coalesced peer transport.
//!
//! Bridges the pure, zero-IO consensus state machine in [`reddb_topology::multi_raft`] to:
//! - Durable atomic state persistence ([`RangeRaftStateStore`], [`FsRangeRaftStore`])
//! - Coalesced per-peer RPC batching ([`MultiRaftTransport`], [`GrpcMultiRaftTransport`])
//! - Deterministic multi-node test fabric with partition injection ([`InMemoryMultiRaftTransport`])
//! - Commit/split notification hooks ([`RangeRaftApplySink`]) and async proposal waiters

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use reddb_grpc_proto::multi_raft::red_db_multi_raft_client::RedDbMultiRaftClient;
use reddb_grpc_proto::multi_raft::{
    QueryRangeGroupStatusReply, QueryRangeGroupStatusRequest, RangeGroupStatusProto,
    RangeRaftBatchReply, RangeRaftBatchRequest, TransferRangeLeadershipReply,
    TransferRangeLeadershipRequest,
};
use reddb_topology::multi_raft::{
    MultiRaftError, MultiRaftRouter, RaftRole, RangeGroupId, RangeGroupSplitPlan, RangeLogEntry,
    RangeRaftMessage, RangeRaftOutbox, RangeRaftPersistentState, RangeRaftReplica,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{oneshot, Notify};
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::Request;

use crate::replication::request_auth::ReplicaRequestAuth;
use crate::replication::supervisor::SupervisorNode;
use crate::server::tls_reload::ReloadableGrpcClientTls;

pub const ENV_MULTI_RAFT_ENABLED: &str = "REDDB_CLUSTER_MULTI_RAFT";
pub const MAX_RAFT_BATCH_MESSAGES: usize = 256;
pub const DEFAULT_MULTI_RAFT_TICK_INTERVAL_MS: u64 = 50;
pub const DEFAULT_MULTI_RAFT_ELECTION_TIMEOUT_MS: u64 = 600;
pub const DEFAULT_MULTI_RAFT_HEARTBEAT_INTERVAL_MS: u64 = 150;
pub const DEFAULT_MULTI_RAFT_PROPOSAL_TIMEOUT_MS: u64 = 5_000;

const ENV_MULTI_RAFT_TICK_MS: &str = "REDDB_CLUSTER_MULTI_RAFT_TICK_MS";
const ENV_MULTI_RAFT_ELECTION_TIMEOUT_MS: &str = "REDDB_CLUSTER_MULTI_RAFT_ELECTION_TIMEOUT_MS";
const ENV_MULTI_RAFT_HEARTBEAT_MS: &str = "REDDB_CLUSTER_MULTI_RAFT_HEARTBEAT_MS";
const ENV_MULTI_RAFT_PROPOSAL_TIMEOUT_MS: &str = "REDDB_CLUSTER_MULTI_RAFT_PROPOSAL_TIMEOUT_MS";
const ENV_MULTI_RAFT_MAX_BATCH: &str = "REDDB_CLUSTER_MULTI_RAFT_MAX_BATCH";
const MAX_CACHED_MULTI_RAFT_CHANNELS: usize = 256;
const DEFAULT_MULTI_RAFT_RPC_TIMEOUT: Duration = Duration::from_secs(5);
const RAFT_STATE_FILE_SUFFIX: &str = ".raft.json";

const _: () = assert!(MAX_RAFT_BATCH_MESSAGES > 0);
const _: () = assert!(DEFAULT_MULTI_RAFT_HEARTBEAT_INTERVAL_MS > 0);
const _: () =
    assert!(DEFAULT_MULTI_RAFT_ELECTION_TIMEOUT_MS > DEFAULT_MULTI_RAFT_HEARTBEAT_INTERVAL_MS);

/// Runtime configuration for [`MultiRaftEngine`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiRaftRuntimeConfig {
    pub enabled: bool,
    pub tick_interval_ms: u64,
    pub election_timeout_ms: u64,
    pub heartbeat_interval_ms: u64,
    pub proposal_timeout_ms: u64,
    pub max_batch_messages: usize,
}

impl Default for MultiRaftRuntimeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            tick_interval_ms: DEFAULT_MULTI_RAFT_TICK_INTERVAL_MS,
            election_timeout_ms: DEFAULT_MULTI_RAFT_ELECTION_TIMEOUT_MS,
            heartbeat_interval_ms: DEFAULT_MULTI_RAFT_HEARTBEAT_INTERVAL_MS,
            proposal_timeout_ms: DEFAULT_MULTI_RAFT_PROPOSAL_TIMEOUT_MS,
            max_batch_messages: MAX_RAFT_BATCH_MESSAGES,
        }
    }
}

impl MultiRaftRuntimeConfig {
    pub fn from_env() -> Self {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    pub fn from_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let mut cfg = Self::default();
        if let Some(raw) = lookup(ENV_MULTI_RAFT_ENABLED) {
            cfg.enabled = parse_env_bool(&raw, cfg.enabled);
        }
        if let Some(val) = lookup(ENV_MULTI_RAFT_TICK_MS).and_then(|v| v.trim().parse().ok()) {
            cfg.tick_interval_ms = val;
        }
        if let Some(val) =
            lookup(ENV_MULTI_RAFT_ELECTION_TIMEOUT_MS).and_then(|v| v.trim().parse().ok())
        {
            cfg.election_timeout_ms = val;
        }
        if let Some(val) = lookup(ENV_MULTI_RAFT_HEARTBEAT_MS).and_then(|v| v.trim().parse().ok()) {
            cfg.heartbeat_interval_ms = val;
        }
        if let Some(val) =
            lookup(ENV_MULTI_RAFT_PROPOSAL_TIMEOUT_MS).and_then(|v| v.trim().parse().ok())
        {
            cfg.proposal_timeout_ms = val;
        }
        if let Some(val) = lookup(ENV_MULTI_RAFT_MAX_BATCH).and_then(|v| v.trim().parse().ok()) {
            cfg.max_batch_messages = val;
        }
        cfg.sanitized()
    }

    /// Clamps timing and batch fields so all [`MultiRaftRouter`] invariants always hold.
    pub fn sanitized(mut self) -> Self {
        if self.tick_interval_ms == 0 {
            self.tick_interval_ms = DEFAULT_MULTI_RAFT_TICK_INTERVAL_MS;
        }
        if self.heartbeat_interval_ms == 0 {
            self.heartbeat_interval_ms = DEFAULT_MULTI_RAFT_HEARTBEAT_INTERVAL_MS;
        }
        if self.election_timeout_ms <= self.heartbeat_interval_ms {
            self.election_timeout_ms = self
                .heartbeat_interval_ms
                .saturating_mul(4)
                .max(self.heartbeat_interval_ms.saturating_add(1));
        }
        if self.proposal_timeout_ms == 0 {
            self.proposal_timeout_ms = DEFAULT_MULTI_RAFT_PROPOSAL_TIMEOUT_MS;
        }
        self.max_batch_messages = self.max_batch_messages.clamp(1, MAX_RAFT_BATCH_MESSAGES);
        self
    }
}

fn parse_env_bool(raw: &str, default: bool) -> bool {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => true,
        "0" | "false" | "no" | "off" => false,
        _ => default,
    }
}

/// Durable persistence port for per-range Raft hard state (`term`, `voted_for`, `log`, `epoch`).
pub trait RangeRaftStateStore: Send + Sync {
    fn save_group(&self, state: &RangeRaftPersistentState) -> Result<(), String>;
    fn load_all_groups(&self) -> Result<Vec<RangeRaftPersistentState>, String>;
    fn delete_group(&self, group_id: &RangeGroupId) -> Result<(), String>;
}

/// Thread-safe in-memory [`RangeRaftStateStore`] for unit and simulation tests.
#[derive(Debug, Clone, Default)]
pub struct InMemoryRangeRaftStore {
    groups: Arc<Mutex<BTreeMap<RangeGroupId, RangeRaftPersistentState>>>,
}

impl InMemoryRangeRaftStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.groups.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.groups.lock().is_empty()
    }

    pub fn get(&self, group_id: &RangeGroupId) -> Option<RangeRaftPersistentState> {
        self.groups.lock().get(group_id).cloned()
    }
}

impl RangeRaftStateStore for InMemoryRangeRaftStore {
    fn save_group(&self, state: &RangeRaftPersistentState) -> Result<(), String> {
        self.groups
            .lock()
            .insert(state.group_id.clone(), state.clone());
        Ok(())
    }

    fn load_all_groups(&self) -> Result<Vec<RangeRaftPersistentState>, String> {
        Ok(self.groups.lock().values().cloned().collect())
    }

    fn delete_group(&self, group_id: &RangeGroupId) -> Result<(), String> {
        self.groups.lock().remove(group_id);
        Ok(())
    }
}

/// Crash-safe filesystem [`RangeRaftStateStore`] using atomic temp-file + `sync_all()` + rename.
///
/// Persists each range group under `root_dir/<sanitized_collection>__<range_id>.raft.json`.
#[derive(Debug)]
pub struct FsRangeRaftStore {
    root_dir: PathBuf,
    io_lock: Mutex<()>,
}

impl FsRangeRaftStore {
    pub fn new(root_dir: impl Into<PathBuf>) -> Self {
        Self {
            root_dir: root_dir.into(),
            io_lock: Mutex::new(()),
        }
    }

    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }

    pub fn file_path_for(&self, group_id: &RangeGroupId) -> PathBuf {
        let sanitized = sanitize_collection_name(&group_id.collection);
        self.root_dir.join(format!(
            "{sanitized}__{}{RAFT_STATE_FILE_SUFFIX}",
            group_id.range_id
        ))
    }
}

impl RangeRaftStateStore for FsRangeRaftStore {
    fn save_group(&self, state: &RangeRaftPersistentState) -> Result<(), String> {
        let encoded = serde_json::to_vec(state).map_err(|err| {
            format!(
                "failed to serialize multi-raft state for {}: {err}",
                state.group_id
            )
        })?;
        let final_path = self.file_path_for(&state.group_id);
        let tmp_name = format!(
            "{}.tmp",
            final_path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("group.raft.json")
        );
        let tmp_path = self.root_dir.join(tmp_name);

        let _guard = self.io_lock.lock();
        fs::create_dir_all(&self.root_dir).map_err(|err| {
            format!(
                "failed to create multi-raft state dir {}: {err}",
                self.root_dir.display()
            )
        })?;
        {
            let mut file = File::create(&tmp_path).map_err(|err| {
                format!(
                    "failed to create temp raft state file {}: {err}",
                    tmp_path.display()
                )
            })?;
            file.write_all(&encoded).map_err(|err| {
                format!(
                    "failed to write temp raft state file {}: {err}",
                    tmp_path.display()
                )
            })?;
            file.sync_all().map_err(|err| {
                format!(
                    "failed to fsync temp raft state file {}: {err}",
                    tmp_path.display()
                )
            })?;
        }
        fs::rename(&tmp_path, &final_path).map_err(|err| {
            format!(
                "failed to rename {} -> {}: {err}",
                tmp_path.display(),
                final_path.display()
            )
        })?;
        sync_directory_best_effort(&self.root_dir);
        Ok(())
    }

    fn load_all_groups(&self) -> Result<Vec<RangeRaftPersistentState>, String> {
        let _guard = self.io_lock.lock();
        if !self.root_dir.exists() {
            return Ok(Vec::new());
        }
        let entries = fs::read_dir(&self.root_dir).map_err(|err| {
            format!(
                "failed to read multi-raft state dir {}: {err}",
                self.root_dir.display()
            )
        })?;
        let mut groups = Vec::new();
        for entry_res in entries {
            let entry = entry_res.map_err(|err| {
                format!(
                    "failed to read entry in multi-raft dir {}: {err}",
                    self.root_dir.display()
                )
            })?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if file_name.ends_with(".tmp") || !file_name.ends_with(RAFT_STATE_FILE_SUFFIX) {
                continue;
            }
            let bytes = fs::read(&path).map_err(|err| {
                format!(
                    "failed to read multi-raft state file {}: {err}",
                    path.display()
                )
            })?;
            let state: RangeRaftPersistentState =
                serde_json::from_slice(&bytes).map_err(|err| {
                    format!(
                        "failed to decode multi-raft state file {}: {err}",
                        path.display()
                    )
                })?;
            groups.push(state);
        }
        groups.sort_by(|a, b| a.group_id.cmp(&b.group_id));
        Ok(groups)
    }

    fn delete_group(&self, group_id: &RangeGroupId) -> Result<(), String> {
        let path = self.file_path_for(group_id);
        let _guard = self.io_lock.lock();
        match fs::remove_file(&path) {
            Ok(()) => {
                sync_directory_best_effort(&self.root_dir);
                Ok(())
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(format!(
                "failed to delete multi-raft state file {}: {err}",
                path.display()
            )),
        }
    }
}

fn sanitize_collection_name(collection: &str) -> String {
    if collection.is_empty() {
        return "_empty".to_owned();
    }
    let is_clean = collection
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if is_clean {
        return collection.to_owned();
    }
    let sanitized: String = collection
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect();
    let hash = blake3::hash(collection.as_bytes()).to_hex();
    let suffix = &hash.as_str()[..8];
    format!("{sanitized}_{suffix}")
}

#[cfg(unix)]
fn sync_directory_best_effort(dir: &Path) {
    if let Ok(handle) = File::open(dir) {
        let _ = handle.sync_all();
    }
}

#[cfg(not(unix))]
fn sync_directory_best_effort(_dir: &Path) {}

/// Peer transport port delivering coalesced per-peer Raft message batches.
pub trait MultiRaftTransport: Send + Sync {
    fn send_batch(&self, peer_node_id: &str, messages: Vec<RangeRaftMessage>)
        -> Result<(), String>;
}

#[derive(Debug, Default)]
struct InMemoryTransportShared {
    queues: VecDeque<(String, String, Vec<RangeRaftMessage>)>,
    partitioned_nodes: BTreeSet<String>,
    partitioned_links: BTreeSet<(String, String)>,
    recorded_batches: Vec<(String, String, usize)>,
    dropped_batches: u64,
}

impl InMemoryTransportShared {
    fn is_blocked(&self, from: &str, to: &str) -> bool {
        self.partitioned_nodes.contains(from)
            || self.partitioned_nodes.contains(to)
            || self
                .partitioned_links
                .contains(&(from.to_owned(), to.to_owned()))
    }
}

/// Deterministic in-memory multi-node [`MultiRaftTransport`] with partition injection.
#[derive(Clone, Default)]
pub struct InMemoryMultiRaftTransport {
    local_node_id: String,
    shared: Arc<Mutex<InMemoryTransportShared>>,
    notify: Arc<Notify>,
}

impl fmt::Debug for InMemoryMultiRaftTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = self.shared.lock();
        f.debug_struct("InMemoryMultiRaftTransport")
            .field("local_node_id", &self.local_node_id)
            .field("pending_batches", &guard.queues.len())
            .field("partitioned_nodes", &guard.partitioned_nodes)
            .field("dropped_batches", &guard.dropped_batches)
            .finish()
    }
}

impl InMemoryMultiRaftTransport {
    pub fn new(local_node_id: impl Into<String>) -> Self {
        Self {
            local_node_id: local_node_id.into(),
            shared: Arc::new(Mutex::new(InMemoryTransportShared::default())),
            notify: Arc::new(Notify::new()),
        }
    }

    /// Creates a handle for `node_id` attached to the same shared in-memory network fabric.
    pub fn for_node(&self, node_id: impl Into<String>) -> Self {
        Self {
            local_node_id: node_id.into(),
            shared: Arc::clone(&self.shared),
            notify: Arc::clone(&self.notify),
        }
    }

    pub fn isolate_node(&self, node_id: &str) {
        self.shared
            .lock()
            .partitioned_nodes
            .insert(node_id.to_owned());
    }

    pub fn heal_node(&self, node_id: &str) {
        self.shared.lock().partitioned_nodes.remove(node_id);
    }

    pub fn partition_link(&self, from: &str, to: &str) {
        self.shared
            .lock()
            .partitioned_links
            .insert((from.to_owned(), to.to_owned()));
    }

    pub fn heal_link(&self, from: &str, to: &str) {
        self.shared
            .lock()
            .partitioned_links
            .remove(&(from.to_owned(), to.to_owned()));
    }

    pub fn heal_all(&self) {
        let mut guard = self.shared.lock();
        guard.partitioned_nodes.clear();
        guard.partitioned_links.clear();
    }

    pub fn pending_batches(&self) -> usize {
        self.shared.lock().queues.len()
    }

    pub fn recorded_batches(&self) -> Vec<(String, String, usize)> {
        self.shared.lock().recorded_batches.clone()
    }

    pub fn clear_recorded_batches(&self) {
        self.shared.lock().recorded_batches.clear();
    }

    pub fn dropped_batches(&self) -> u64 {
        self.shared.lock().dropped_batches
    }

    pub fn notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
    }

    /// Drains all pending batches across `engines` in bounded FIFO order.
    pub fn deliver_pending(&self, engines: &BTreeMap<String, Arc<MultiRaftEngine>>) -> usize {
        const MAX_DELIVERY_ROUNDS: usize = 10_000;
        let mut total_processed = 0usize;
        for _ in 0..MAX_DELIVERY_ROUNDS {
            let next = self.shared.lock().queues.pop_front();
            let Some((from, to, messages)) = next else {
                break;
            };
            let blocked = {
                let mut guard = self.shared.lock();
                if guard.is_blocked(&from, &to) {
                    guard.dropped_batches = guard.dropped_batches.saturating_add(1);
                    true
                } else {
                    false
                }
            };
            if blocked {
                continue;
            }
            if let Some(engine) = engines.get(&to) {
                total_processed =
                    total_processed.saturating_add(engine.handle_inbound_batch(messages));
            }
        }
        total_processed
    }
}

impl MultiRaftTransport for InMemoryMultiRaftTransport {
    fn send_batch(
        &self,
        peer_node_id: &str,
        messages: Vec<RangeRaftMessage>,
    ) -> Result<(), String> {
        if messages.is_empty() {
            return Ok(());
        }
        let mut guard = self.shared.lock();
        if guard.is_blocked(&self.local_node_id, peer_node_id) {
            guard.dropped_batches = guard.dropped_batches.saturating_add(1);
            return Err(format!(
                "network partition: link {} -> {} is blocked",
                self.local_node_id, peer_node_id
            ));
        }
        guard.recorded_batches.push((
            self.local_node_id.clone(),
            peer_node_id.to_owned(),
            messages.len(),
        ));
        guard.queues.push_back((
            self.local_node_id.clone(),
            peer_node_id.to_owned(),
            messages,
        ));
        drop(guard);
        self.notify.notify_waiters();
        Ok(())
    }
}

/// Callback resolving a cluster `node_id` to its peer gRPC endpoint address.
pub type PeerAddrResolver = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

type ChannelCacheKey = (String, u64);

/// Production gRPC [`MultiRaftTransport`] backed by cached Tonic channels, reloadable TLS,
/// and `ReplicaRequestAuth` / shared-secret metadata matching `DistTxnRpcClient`.
#[derive(Clone)]
pub struct GrpcMultiRaftTransport {
    node_id: String,
    shared_secret: Option<String>,
    inventory_id: Option<String>,
    fallback_auth: ReplicaRequestAuth,
    client_tls: Option<Arc<ReloadableGrpcClientTls>>,
    peer_addrs: Arc<RwLock<HashMap<String, String>>>,
    peer_resolver: Option<PeerAddrResolver>,
    rpc_timeout: Duration,
    runtime_handle: Option<tokio::runtime::Handle>,
    channels: Arc<Mutex<HashMap<ChannelCacheKey, Channel>>>,
    async_transport_errors: Arc<AtomicU64>,
}

impl fmt::Debug for GrpcMultiRaftTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpcMultiRaftTransport")
            .field("node_id", &self.node_id)
            .field("rpc_timeout", &self.rpc_timeout)
            .field("cached_channels", &self.cached_channel_count())
            .field("async_transport_errors", &self.async_transport_errors())
            .finish_non_exhaustive()
    }
}

impl GrpcMultiRaftTransport {
    pub fn from_supervisor(
        supervisor: &SupervisorNode,
        peer_resolver: Option<PeerAddrResolver>,
    ) -> Self {
        let mut transport = Self::new(
            supervisor.node_id().to_owned(),
            supervisor.config().shared_secret.clone(),
            supervisor.inventory_id().map(ToOwned::to_owned),
        );
        if let Some(resolver) = peer_resolver {
            transport = transport.with_peer_resolver(resolver);
        }
        transport
    }

    pub fn new(
        node_id: impl Into<String>,
        shared_secret: Option<String>,
        inventory_id: Option<String>,
    ) -> Self {
        let client_tls = match ReloadableGrpcClientTls::from_env() {
            Ok(tls) => tls.map(Arc::new),
            Err(err) => {
                tracing::warn!(
                    target: "reddb::cluster::multi_raft",
                    error = %err,
                    "failed to load outbound gRPC client TLS for multi-raft; continuing without custom TLS"
                );
                None
            }
        };
        Self {
            node_id: node_id.into(),
            shared_secret,
            inventory_id,
            fallback_auth: ReplicaRequestAuth::from_env().unwrap_or_default(),
            client_tls,
            peer_addrs: Arc::new(RwLock::new(HashMap::new())),
            peer_resolver: None,
            rpc_timeout: DEFAULT_MULTI_RAFT_RPC_TIMEOUT,
            runtime_handle: tokio::runtime::Handle::try_current().ok(),
            channels: Arc::new(Mutex::new(HashMap::new())),
            async_transport_errors: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn with_peer_addrs(self, peers: impl IntoIterator<Item = (String, String)>) -> Self {
        self.peer_addrs.write().extend(peers);
        self
    }

    pub fn with_peer_resolver(mut self, resolver: PeerAddrResolver) -> Self {
        self.peer_resolver = Some(resolver);
        self
    }

    pub fn with_client_tls(mut self, client_tls: Option<Arc<ReloadableGrpcClientTls>>) -> Self {
        self.client_tls = client_tls;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.rpc_timeout = timeout;
        self
    }

    pub fn with_runtime_handle(mut self, handle: tokio::runtime::Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    pub fn set_peer_addr(&self, peer_node_id: impl Into<String>, addr: impl Into<String>) {
        self.peer_addrs
            .write()
            .insert(peer_node_id.into(), addr.into());
    }

    pub fn remove_peer_addr(&self, peer_node_id: &str) {
        self.peer_addrs.write().remove(peer_node_id);
    }

    pub fn resolve_peer_addr(&self, peer_node_id: &str) -> Option<String> {
        if let Some(addr) = self.peer_addrs.read().get(peer_node_id) {
            return Some(addr.clone());
        }
        self.peer_resolver
            .as_ref()
            .and_then(|resolver| resolver(peer_node_id))
    }

    pub fn evict_peer_channel(&self, addr: &str) {
        if let Ok(normalized) = normalize_multi_raft_endpoint(addr) {
            self.channels
                .lock()
                .retain(|(cached_addr, _), _| cached_addr != &normalized);
        }
    }

    pub fn cached_channel_count(&self) -> usize {
        self.channels.lock().len()
    }

    pub fn async_transport_errors(&self) -> u64 {
        self.async_transport_errors.load(Ordering::Relaxed)
    }

    pub fn decorate_outbound<T>(&self, message: T) -> Request<T> {
        let mut req = self.fallback_auth.request(message);
        if let Some(val) = self
            .inventory_id
            .as_deref()
            .and_then(|id| MetadataValue::try_from(id).ok())
        {
            req.metadata_mut().insert("x-reddb-inventory", val);
        }
        if let Some(mut value) = self
            .shared_secret
            .as_deref()
            .and_then(|secret| MetadataValue::try_from(format!("Bearer {secret}")).ok())
        {
            value.set_sensitive(true);
            req.metadata_mut().insert("authorization", value);
        }
        if let Ok(node_val) = MetadataValue::try_from(self.node_id.as_str()) {
            req.metadata_mut().insert("x-reddb-node-id", node_val);
        }
        req
    }

    pub async fn send_batch_async(
        &self,
        peer_node_id: &str,
        messages: Vec<RangeRaftMessage>,
    ) -> Result<RangeRaftBatchReply, String> {
        let peer_addr = self
            .resolve_peer_addr(peer_node_id)
            .ok_or_else(|| format!("unknown multi-raft peer '{peer_node_id}'"))?;
        let encoded = encode_raft_messages(&messages)?;
        self.send_encoded_batch_to_addr(&peer_addr, encoded).await
    }

    pub async fn transfer_leadership_async(
        &self,
        peer_node_id: &str,
        collection: &str,
        range_id: u64,
        target_node_id: &str,
    ) -> Result<TransferRangeLeadershipReply, String> {
        let peer_addr = self
            .resolve_peer_addr(peer_node_id)
            .ok_or_else(|| format!("unknown multi-raft peer '{peer_node_id}'"))?;
        let channel = self.peer_channel(&peer_addr, self.rpc_timeout).await?;
        let mut client = Self::build_client(channel);
        let req = self.decorate_outbound(TransferRangeLeadershipRequest {
            collection: collection.to_owned(),
            range_id,
            target_node_id: target_node_id.to_owned(),
        });
        match tokio::time::timeout(self.rpc_timeout, client.transfer_range_leadership(req)).await {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(status)) => {
                self.evict_peer_channel(&peer_addr);
                Err(format!("transfer_range_leadership RPC error: {status}"))
            }
            Err(_) => {
                self.evict_peer_channel(&peer_addr);
                Err(format!("transfer_range_leadership timeout to {peer_addr}"))
            }
        }
    }

    pub async fn query_group_status_async(
        &self,
        peer_node_id: &str,
        collection: Option<&str>,
        range_id: u64,
    ) -> Result<QueryRangeGroupStatusReply, String> {
        let peer_addr = self
            .resolve_peer_addr(peer_node_id)
            .ok_or_else(|| format!("unknown multi-raft peer '{peer_node_id}'"))?;
        let channel = self.peer_channel(&peer_addr, self.rpc_timeout).await?;
        let mut client = Self::build_client(channel);
        let req = self.decorate_outbound(QueryRangeGroupStatusRequest {
            collection: collection.unwrap_or_default().to_owned(),
            range_id,
        });
        match tokio::time::timeout(self.rpc_timeout, client.query_range_group_status(req)).await {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(status)) => {
                self.evict_peer_channel(&peer_addr);
                Err(format!("query_range_group_status RPC error: {status}"))
            }
            Err(_) => {
                self.evict_peer_channel(&peer_addr);
                Err(format!("query_range_group_status timeout to {peer_addr}"))
            }
        }
    }

    async fn send_encoded_batch_to_addr(
        &self,
        peer_addr: &str,
        encoded_messages: Vec<Vec<u8>>,
    ) -> Result<RangeRaftBatchReply, String> {
        if encoded_messages.is_empty() {
            return Ok(RangeRaftBatchReply {
                ok: true,
                error: String::new(),
                processed: 0,
            });
        }
        let channel = self.peer_channel(peer_addr, self.rpc_timeout).await?;
        let mut total_processed = 0u64;
        for chunk in encoded_messages.chunks(MAX_RAFT_BATCH_MESSAGES) {
            let mut client = Self::build_client(channel.clone());
            let req = self.decorate_outbound(RangeRaftBatchRequest {
                from_node_id: self.node_id.clone(),
                messages_json: chunk.to_vec(),
            });
            match tokio::time::timeout(self.rpc_timeout, client.send_range_raft_batch(req)).await {
                Ok(Ok(response)) => {
                    let reply = response.into_inner();
                    if !reply.ok {
                        return Err(format!("peer rejected multi-raft batch: {}", reply.error));
                    }
                    total_processed = total_processed.saturating_add(reply.processed);
                }
                Ok(Err(status)) => {
                    self.evict_peer_channel(peer_addr);
                    return Err(format!("send_range_raft_batch RPC error: {status}"));
                }
                Err(_) => {
                    self.evict_peer_channel(peer_addr);
                    return Err(format!("send_range_raft_batch timeout to {peer_addr}"));
                }
            }
        }
        Ok(RangeRaftBatchReply {
            ok: true,
            error: String::new(),
            processed: total_processed,
        })
    }

    async fn peer_channel(&self, addr: &str, timeout: Duration) -> Result<Channel, String> {
        let normalized = normalize_multi_raft_endpoint(addr)?;
        let tls_gen = self
            .client_tls
            .as_deref()
            .map_or(0, ReloadableGrpcClientTls::generation);
        if let Some(existing) = self
            .channels
            .lock()
            .get(&(normalized.clone(), tls_gen))
            .cloned()
        {
            return Ok(existing);
        }
        let mut endpoint = Endpoint::from_shared(normalized.clone())
            .map_err(|err| format!("invalid multi-raft peer endpoint '{normalized}': {err}"))?
            .connect_timeout(timeout)
            .timeout(timeout)
            .initial_connection_window_size(Some(16 * 1024 * 1024))
            .initial_stream_window_size(Some(4 * 1024 * 1024))
            .tcp_nodelay(true);
        if let Some(tls) = self
            .client_tls
            .as_ref()
            .filter(|_| normalized.starts_with("https://"))
        {
            endpoint = endpoint
                .tls_config(tls.current_config())
                .map_err(|err| format!("multi-raft client TLS config error: {err}"))?;
        }
        let channel = tokio::time::timeout(timeout, endpoint.connect())
            .await
            .map_err(|_| format!("multi-raft connect timeout to {normalized}"))?
            .map_err(|err| format!("multi-raft connect failed to {normalized}: {err}"))?;
        let current_tls_gen = self
            .client_tls
            .as_deref()
            .map_or(0, ReloadableGrpcClientTls::generation);
        if current_tls_gen == tls_gen {
            let mut cache = self.channels.lock();
            cache.retain(|(cached_addr, cached_gen), _| {
                cached_addr != &normalized || *cached_gen == tls_gen
            });
            if cache.len() >= MAX_CACHED_MULTI_RAFT_CHANNELS {
                cache.clear();
            }
            cache.insert((normalized, tls_gen), channel.clone());
        }
        Ok(channel)
    }

    fn build_client(channel: Channel) -> RedDbMultiRaftClient<Channel> {
        let max_message = crate::transport::grpc_max_message_bytes();
        RedDbMultiRaftClient::new(channel)
            .max_decoding_message_size(max_message)
            .max_encoding_message_size(max_message)
    }
}

impl MultiRaftTransport for GrpcMultiRaftTransport {
    fn send_batch(
        &self,
        peer_node_id: &str,
        messages: Vec<RangeRaftMessage>,
    ) -> Result<(), String> {
        if messages.is_empty() {
            return Ok(());
        }
        let peer_addr = self
            .resolve_peer_addr(peer_node_id)
            .ok_or_else(|| format!("unknown multi-raft peer '{peer_node_id}'"))?;
        let encoded = encode_raft_messages(&messages)?;
        let handle = self
            .runtime_handle
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
            .ok_or_else(|| {
                "no active tokio runtime handle available for GrpcMultiRaftTransport".to_owned()
            })?;
        let transport = self.clone();
        let peer_id = peer_node_id.to_owned();
        handle.spawn(async move {
            if let Err(err) = transport
                .send_encoded_batch_to_addr(&peer_addr, encoded)
                .await
            {
                transport
                    .async_transport_errors
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    target: "reddb::cluster::multi_raft",
                    from_node_id = %transport.node_id,
                    peer_node_id = %peer_id,
                    error = %err,
                    "multi-raft async SendRangeRaftBatch failed"
                );
            }
        });
        Ok(())
    }
}

fn encode_raft_messages(messages: &[RangeRaftMessage]) -> Result<Vec<Vec<u8>>, String> {
    let mut encoded = Vec::with_capacity(messages.len());
    for msg in messages {
        let bytes = serde_json::to_vec(msg)
            .map_err(|err| format!("failed to serialize RangeRaftMessage: {err}"))?;
        encoded.push(bytes);
    }
    Ok(encoded)
}

pub fn normalize_multi_raft_endpoint(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("multi-raft peer gRPC endpoint must not be empty".to_owned());
    }
    if trimmed
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(format!(
            "multi-raft peer gRPC endpoint '{trimmed}' contains invalid characters"
        ));
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        Ok(trimmed.to_owned())
    } else {
        Ok(format!("http://{trimmed}"))
    }
}

/// Callback port notified whenever a range Raft group commits log entries or spawns a split child.
pub trait RangeRaftApplySink: Send + Sync {
    fn on_committed(&self, group: &RangeGroupId, entries: &[RangeLogEntry]);
    fn on_split_spawned(&self, plan: &RangeGroupSplitPlan);
}

/// Default no-op [`RangeRaftApplySink`].
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopRangeRaftApplySink;

impl RangeRaftApplySink for NoopRangeRaftApplySink {
    fn on_committed(&self, _group: &RangeGroupId, _entries: &[RangeLogEntry]) {}

    fn on_split_spawned(&self, _plan: &RangeGroupSplitPlan) {}
}

/// Atomic metrics counters and gauges for [`MultiRaftEngine`].
#[derive(Debug, Default)]
pub struct MultiRaftMetrics {
    pub groups_total: AtomicU64,
    pub leaders_total: AtomicU64,
    pub proposals_total: AtomicU64,
    pub commits_total: AtomicU64,
    pub elections_total: AtomicU64,
    pub batches_sent_total: AtomicU64,
    pub messages_sent_total: AtomicU64,
    pub messages_received_total: AtomicU64,
    pub leader_transfers_total: AtomicU64,
    pub splits_committed_total: AtomicU64,
    pub transport_errors_total: AtomicU64,
}

impl MultiRaftMetrics {
    pub fn snapshot(&self) -> MultiRaftMetricsSnapshot {
        MultiRaftMetricsSnapshot {
            groups_total: self.groups_total.load(Ordering::Relaxed),
            leaders_total: self.leaders_total.load(Ordering::Relaxed),
            proposals_total: self.proposals_total.load(Ordering::Relaxed),
            commits_total: self.commits_total.load(Ordering::Relaxed),
            elections_total: self.elections_total.load(Ordering::Relaxed),
            batches_sent_total: self.batches_sent_total.load(Ordering::Relaxed),
            messages_sent_total: self.messages_sent_total.load(Ordering::Relaxed),
            messages_received_total: self.messages_received_total.load(Ordering::Relaxed),
            leader_transfers_total: self.leader_transfers_total.load(Ordering::Relaxed),
            splits_committed_total: self.splits_committed_total.load(Ordering::Relaxed),
            transport_errors_total: self.transport_errors_total.load(Ordering::Relaxed),
        }
    }
}

/// Serializable point-in-time snapshot of [`MultiRaftMetrics`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiRaftMetricsSnapshot {
    pub groups_total: u64,
    pub leaders_total: u64,
    pub proposals_total: u64,
    pub commits_total: u64,
    pub elections_total: u64,
    pub batches_sent_total: u64,
    pub messages_sent_total: u64,
    pub messages_received_total: u64,
    pub leader_transfers_total: u64,
    pub splits_committed_total: u64,
    pub transport_errors_total: u64,
}

/// Read-only status summary of a single hosted per-range Raft group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeGroupStatusSnapshot {
    pub collection: String,
    pub range_id: u64,
    pub role: RaftRole,
    pub term: u64,
    pub commit_index: u64,
    pub last_applied: u64,
    pub last_log_index: u64,
    pub leader_id: Option<String>,
    pub epoch: u64,
    pub voters: Vec<String>,
    pub is_joint: bool,
}

impl RangeGroupStatusSnapshot {
    pub fn from_replica(replica: &RangeRaftReplica) -> Self {
        Self {
            collection: replica.group_id.collection.clone(),
            range_id: replica.group_id.range_id,
            role: replica.role,
            term: replica.current_term,
            commit_index: replica.commit_index,
            last_applied: replica.last_applied,
            last_log_index: replica.last_log_index(),
            leader_id: replica.leader_id().map(ToOwned::to_owned),
            epoch: replica.epoch,
            voters: replica.voters.all_voters().into_iter().collect(),
            is_joint: replica.voters.is_joint(),
        }
    }

    pub fn role_str(&self) -> &'static str {
        raft_role_as_str(self.role)
    }

    pub fn to_proto(&self) -> RangeGroupStatusProto {
        RangeGroupStatusProto {
            collection: self.collection.clone(),
            range_id: self.range_id,
            role: self.role_str().to_owned(),
            term: self.term,
            commit_index: self.commit_index,
            last_applied: self.last_applied,
            last_log_index: self.last_log_index,
            leader_id: self.leader_id.clone().unwrap_or_default(),
            epoch: self.epoch,
            voters: self.voters.clone(),
            is_joint: self.is_joint,
        }
    }
}

pub fn raft_role_as_str(role: RaftRole) -> &'static str {
    match role {
        RaftRole::Follower => "follower",
        RaftRole::Candidate => "candidate",
        RaftRole::Leader => "leader",
    }
}

struct PendingProposal {
    expected_term: u64,
    tx: oneshot::Sender<Result<u64, String>>,
}

#[derive(Clone, PartialEq, Eq)]
struct DurableFingerprint {
    term: u64,
    voted_for: Option<String>,
    log_len: usize,
    last_log_term: u64,
    epoch: u64,
    split_children_len: usize,
    role: RaftRole,
}

impl DurableFingerprint {
    fn from_replica(replica: &RangeRaftReplica) -> Self {
        Self {
            term: replica.current_term,
            voted_for: replica.voted_for.clone(),
            log_len: replica.log.len(),
            last_log_term: replica.last_log_term(),
            epoch: replica.epoch,
            split_children_len: replica.split_children.len(),
            role: replica.role,
        }
    }

    fn durable_changed(&self, after: &Self) -> bool {
        self.term != after.term
            || self.voted_for != after.voted_for
            || self.log_len != after.log_len
            || self.last_log_term != after.last_log_term
            || self.epoch != after.epoch
            || self.split_children_len != after.split_children_len
    }
}

#[derive(Default)]
struct StepPostEffects {
    messages: Vec<(String, RangeRaftMessage)>,
    committed: Vec<(RangeGroupId, Vec<RangeLogEntry>)>,
    splits: Vec<RangeGroupSplitPlan>,
    non_leader_groups: Vec<RangeGroupId>,
    elections_started: u64,
}

/// Thread-safe per-node Multi-Raft runtime engine driving all hosted range Raft groups.
///
/// Lock discipline:
/// - `router` is held while stepping the state machine and persisting hard state to `store`
///   (guaranteeing WAL-before-send durability and strictly ordered snapshots on disk).
/// - `router` is ALWAYS dropped before invoking `apply_sink`, resolving `pending_proposals`,
///   or dispatching coalesced peer batches over `transport`.
/// - When inserting a new waiter in `propose_write_wait`, `pending_proposals` is briefly
///   acquired while holding `router` (strict lock order: `router` -> `pending_proposals`).
pub struct MultiRaftEngine {
    node_id: String,
    router: Mutex<MultiRaftRouter>,
    store: Arc<dyn RangeRaftStateStore>,
    transport: Arc<dyn MultiRaftTransport>,
    apply_sink: Arc<dyn RangeRaftApplySink>,
    pending_proposals: Mutex<BTreeMap<(RangeGroupId, u64), PendingProposal>>,
    config: MultiRaftRuntimeConfig,
    metrics: MultiRaftMetrics,
}

impl fmt::Debug for MultiRaftEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MultiRaftEngine")
            .field("node_id", &self.node_id)
            .field("config", &self.config)
            .field("metrics", &self.metrics.snapshot())
            .finish_non_exhaustive()
    }
}

impl MultiRaftEngine {
    pub fn new(
        node_id: impl Into<String>,
        config: MultiRaftRuntimeConfig,
        store: Arc<dyn RangeRaftStateStore>,
        transport: Arc<dyn MultiRaftTransport>,
        apply_sink: Arc<dyn RangeRaftApplySink>,
    ) -> Self {
        let node_id = node_id.into();
        let config = config.sanitized();
        let router = MultiRaftRouter::new(
            node_id.clone(),
            config.election_timeout_ms,
            config.heartbeat_interval_ms,
        );
        Self {
            node_id,
            router: Mutex::new(router),
            store,
            transport,
            apply_sink,
            pending_proposals: Mutex::new(BTreeMap::new()),
            config,
            metrics: MultiRaftMetrics::default(),
        }
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn config(&self) -> &MultiRaftRuntimeConfig {
        &self.config
    }

    /// Reloads all persisted range Raft groups from `store` into this engine.
    pub fn recover_from_store(&self) -> Result<usize, String> {
        let loaded = self.store.load_all_groups()?;
        let count = loaded.len();
        let mut router = self.router.lock();
        for state in loaded {
            if state.node_id != self.node_id {
                return Err(format!(
                    "persisted raft group {} belongs to node '{}', expected '{}'",
                    state.group_id, state.node_id, self.node_id
                ));
            }
            let replica = RangeRaftReplica::restart_from_persistent_state(state);
            router.add_group(replica);
        }
        self.sync_gauges_locked(&router);
        Ok(count)
    }

    /// Idempotently creates and persists a range Raft group. Returns `true` if newly added.
    pub fn ensure_group(&self, replica: RangeRaftReplica) -> Result<bool, String> {
        if replica.node_id != self.node_id {
            return Err(format!(
                "replica node_id '{}' does not match engine node_id '{}'",
                replica.node_id, self.node_id
            ));
        }
        let mut router = self.router.lock();
        if router.group(&replica.group_id).is_some() {
            return Ok(false);
        }
        let persistent = replica.snapshot_persistent_state();
        self.store.save_group(&persistent)?;
        router.add_group(replica);
        self.sync_gauges_locked(&router);
        Ok(true)
    }

    /// Advances Raft logical timers across all hosted groups, persists durable changes,
    /// spawns committed split children, notifies waiters, and dispatches coalesced peer batches.
    pub fn step_tick(&self, elapsed_ms: u64) {
        let effects = {
            let mut router = self.router.lock();
            let before: BTreeMap<RangeGroupId, DurableFingerprint> = router
                .groups()
                .iter()
                .map(|(gid, rep)| (gid.clone(), DurableFingerprint::from_replica(rep)))
                .collect();
            let ticked = router.tick_all(elapsed_ms);
            let mut effects = StepPostEffects::default();
            let mut dirty = BTreeSet::new();

            for (gid, outbox) in ticked {
                collect_outbox_effects(&gid, outbox, &mut effects, &mut dirty);
            }
            for (gid, pre) in &before {
                if let Some(rep) = router.group(gid) {
                    let post = DurableFingerprint::from_replica(rep);
                    if pre.durable_changed(&post) {
                        dirty.insert(gid.clone());
                    }
                    if detect_election_started(pre.role, pre.term, post.role, post.term) {
                        effects.elections_started = effects.elections_started.saturating_add(1);
                    }
                    if post.role != RaftRole::Leader {
                        effects.non_leader_groups.push(gid.clone());
                    }
                }
            }
            self.persist_dirty_groups_locked(&router, &dirty);
            self.sync_gauges_locked(&router);
            effects
        };
        self.finish_step(effects);
    }

    /// Processes a batch of inbound `RangeRaftMessage` envelopes, persists durable state changes,
    /// resolves committed waiters, and dispatches coalesced per-peer responses.
    pub fn handle_inbound_batch(&self, messages: Vec<RangeRaftMessage>) -> usize {
        if messages.is_empty() {
            return 0;
        }
        let received_u64 = u64::try_from(messages.len()).unwrap_or(u64::MAX);
        self.metrics
            .messages_received_total
            .fetch_add(received_u64, Ordering::Relaxed);

        let (processed, effects) = {
            let mut router = self.router.lock();
            let mut effects = StepPostEffects::default();
            let mut dirty = BTreeSet::new();
            let mut processed = 0usize;

            for msg in messages {
                let gid = msg.group().clone();
                let non_empty_append = matches!(
                    &msg,
                    RangeRaftMessage::AppendEntries { entries, .. } if !entries.is_empty()
                );
                let Some(pre) = router.group(&gid).map(DurableFingerprint::from_replica) else {
                    continue;
                };
                processed = processed.saturating_add(1);
                let outbox = router.handle_message(msg);
                collect_outbox_effects(&gid, outbox, &mut effects, &mut dirty);
                if let Some(rep) = router.group(&gid) {
                    let post = DurableFingerprint::from_replica(rep);
                    if non_empty_append || pre.durable_changed(&post) {
                        dirty.insert(gid.clone());
                    }
                    if detect_election_started(pre.role, pre.term, post.role, post.term) {
                        effects.elections_started = effects.elections_started.saturating_add(1);
                    }
                    if post.role != RaftRole::Leader {
                        effects.non_leader_groups.push(gid);
                    }
                }
            }
            self.persist_dirty_groups_locked(&router, &dirty);
            self.sync_gauges_locked(&router);
            (processed, effects)
        };
        self.finish_step(effects);
        processed
    }

    /// Triggers an immediate election on `group` (primarily for deterministic failover tests
    /// or operator-initiated promotion).
    pub fn start_election_now(&self, group: &RangeGroupId) -> Result<u64, MultiRaftError> {
        let (term, effects) = {
            let mut router = self.router.lock();
            let replica = router
                .group_mut(group)
                .ok_or_else(|| MultiRaftError::UnknownGroup {
                    group: group.clone(),
                })?;
            let pre_role = replica.role;
            let pre_term = replica.current_term;
            let outbox = replica.start_election_now();
            let post_role = replica.role;
            let post_term = replica.current_term;

            let mut effects = StepPostEffects::default();
            let mut dirty = BTreeSet::new();
            dirty.insert(group.clone());
            collect_outbox_effects(group, outbox, &mut effects, &mut dirty);
            if detect_election_started(pre_role, pre_term, post_role, post_term) {
                effects.elections_started = 1;
            }
            self.persist_dirty_groups_locked(&router, &dirty);
            self.sync_gauges_locked(&router);
            (post_term, effects)
        };
        self.finish_step(effects);
        Ok(term)
    }

    /// Proposes a replicated key write batch on the leader of `group`.
    /// Returns the 1-indexed Raft log index assigned to the proposal.
    pub fn propose_write(
        &self,
        group: &RangeGroupId,
        key: Vec<u8>,
        payload_hash: [u8; 32],
    ) -> Result<u64, MultiRaftError> {
        let (index, effects) = {
            let mut router = self.router.lock();
            let outbox = router.propose_write(group, key, payload_hash)?;
            let index = router
                .group(group)
                .expect("invariant: group present after propose_write")
                .last_log_index();
            let effects = self.finalize_proposal_locked(&router, group, outbox);
            (index, effects)
        };
        self.finish_step(effects);
        Ok(index)
    }

    /// Proposes a write batch on `group` and awaits quorum commit up to `timeout`.
    pub async fn propose_write_wait(
        &self,
        group: &RangeGroupId,
        key: Vec<u8>,
        payload_hash: [u8; 32],
        timeout: Duration,
    ) -> Result<u64, String> {
        let (proposed_index, waiter_rx, effects) = {
            let mut router = self.router.lock();
            let outbox = router
                .propose_write(group, key, payload_hash)
                .map_err(|err| err.to_string())?;
            let replica = router
                .group(group)
                .expect("invariant: group present after propose_write");
            let proposed_index = replica.last_log_index();
            let proposed_term = replica.current_term;
            let already_committed = replica.commit_index >= proposed_index;
            let snapshot = replica.snapshot_persistent_state();
            // Enforce Raft WAL-before-send durability: abort dispatch if persistence fails.
            self.store.save_group(&snapshot)?;

            let mut effects = StepPostEffects::default();
            let mut dirty = BTreeSet::new();
            collect_outbox_effects(group, outbox, &mut effects, &mut dirty);
            dirty.remove(group);
            for split_gid in &dirty {
                if let Some(child) = router.group(split_gid) {
                    self.store.save_group(&child.snapshot_persistent_state())?;
                }
            }
            self.metrics.proposals_total.fetch_add(1, Ordering::Relaxed);
            self.sync_gauges_locked(&router);

            let waiter_rx = if already_committed {
                None
            } else {
                let (tx, rx) = oneshot::channel();
                self.pending_proposals.lock().insert(
                    (group.clone(), proposed_index),
                    PendingProposal {
                        expected_term: proposed_term,
                        tx,
                    },
                );
                Some(rx)
            };
            (proposed_index, waiter_rx, effects)
        };

        self.finish_step(effects);

        let Some(rx) = waiter_rx else {
            return Ok(proposed_index);
        };
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(commit_result)) => commit_result,
            Ok(Err(_closed)) => Err(format!(
                "multi-raft proposal waiter for {group} index {proposed_index} closed"
            )),
            Err(_elapsed) => {
                self.pending_proposals
                    .lock()
                    .remove(&(group.clone(), proposed_index));
                Err(format!(
                    "multi-raft proposal for {group} index {proposed_index} timed out after {}ms",
                    timeout.as_millis()
                ))
            }
        }
    }

    /// Proposes entering Raft joint consensus (`C_old,new`) with `next_voters`.
    pub fn propose_joint_reconfig(
        &self,
        group: &RangeGroupId,
        next_voters: BTreeSet<String>,
    ) -> Result<u64, MultiRaftError> {
        let (index, effects) = {
            let mut router = self.router.lock();
            let outbox = router.propose_joint_reconfig(group, next_voters)?;
            let index = router
                .group(group)
                .expect("invariant: group present after propose_joint_reconfig")
                .last_log_index();
            let effects = self.finalize_proposal_locked(&router, group, outbox);
            (index, effects)
        };
        self.finish_step(effects);
        Ok(index)
    }

    /// Finalizes a committed joint configuration into `C_new`.
    pub fn propose_leave_joint(&self, group: &RangeGroupId) -> Result<u64, MultiRaftError> {
        let (index, effects) = {
            let mut router = self.router.lock();
            let outbox = router.propose_leave_joint(group)?;
            let replica = router
                .group(group)
                .expect("invariant: group present after propose_leave_joint");
            let index = replica.last_log_index();
            let stepped_down = replica.role != RaftRole::Leader;
            let mut effects = self.finalize_proposal_locked(&router, group, outbox);
            if stepped_down {
                effects.non_leader_groups.push(group.clone());
            }
            (index, effects)
        };
        self.finish_step(effects);
        Ok(index)
    }

    /// Proposes an online range split at `split_key`, spawning sibling `right_range_id`.
    pub fn propose_split(
        &self,
        group: &RangeGroupId,
        split_key: Vec<u8>,
        right_range_id: u64,
    ) -> Result<u64, MultiRaftError> {
        let (index, effects) = {
            let mut router = self.router.lock();
            let outbox = router.propose_split(group, split_key, right_range_id)?;
            let index = router
                .group(group)
                .expect("invariant: group present after propose_split")
                .last_log_index();
            let effects = self.finalize_proposal_locked(&router, group, outbox);
            (index, effects)
        };
        self.finish_step(effects);
        Ok(index)
    }

    /// Initiates graceful leadership transfer for `group` to `target_id`.
    /// Returns the group's current Raft term.
    pub fn transfer_leadership(
        &self,
        group: &RangeGroupId,
        target_id: &str,
    ) -> Result<u64, MultiRaftError> {
        let (term, effects) = {
            let mut router = self.router.lock();
            let outbox = router.transfer_leadership(group, target_id)?;
            let replica = router
                .group(group)
                .expect("invariant: group present after transfer_leadership");
            let term = replica.current_term;
            let stepped_down = replica.role != RaftRole::Leader;

            let mut effects = StepPostEffects::default();
            let mut dirty = BTreeSet::new();
            dirty.insert(group.clone());
            collect_outbox_effects(group, outbox, &mut effects, &mut dirty);
            if stepped_down {
                effects.non_leader_groups.push(group.clone());
            }
            self.metrics
                .leader_transfers_total
                .fetch_add(1, Ordering::Relaxed);
            self.persist_dirty_groups_locked(&router, &dirty);
            self.sync_gauges_locked(&router);
            (term, effects)
        };
        self.finish_step(effects);
        Ok(term)
    }

    /// Returns snapshots for all hosted range groups (optionally filtered by `collection_filter`).
    pub fn group_statuses(&self, collection_filter: Option<&str>) -> Vec<RangeGroupStatusSnapshot> {
        let filter = collection_filter.map(str::trim).filter(|s| !s.is_empty());
        let router = self.router.lock();
        router
            .groups()
            .values()
            .filter(|rep| filter.is_none_or(|wanted| rep.group_id.collection == wanted))
            .map(RangeGroupStatusSnapshot::from_replica)
            .collect()
    }

    /// Returns the status snapshot of a single hosted range group, if present.
    pub fn group_status(&self, group_id: &RangeGroupId) -> Option<RangeGroupStatusSnapshot> {
        self.router
            .lock()
            .group(group_id)
            .map(RangeGroupStatusSnapshot::from_replica)
    }

    /// Verifies that all ranges hosted on this node for `collection` tile `[Min, Max)`.
    pub fn verify_keyspace_continuity(&self, collection: &str) -> Result<(), String> {
        self.router.lock().verify_keyspace_continuity(collection)
    }

    /// Renders operator-facing JSON status for this Multi-Raft engine.
    pub fn status_json(&self) -> serde_json::Value {
        serde_json::json!({
            "node_id": self.node_id,
            "enabled": self.config.enabled,
            "config": self.config,
            "metrics": self.metrics.snapshot(),
            "groups": self.group_statuses(None),
        })
    }

    pub fn metrics_snapshot(&self) -> MultiRaftMetricsSnapshot {
        self.metrics.snapshot()
    }

    fn finalize_proposal_locked(
        &self,
        router: &MultiRaftRouter,
        group: &RangeGroupId,
        outbox: RangeRaftOutbox,
    ) -> StepPostEffects {
        let mut effects = StepPostEffects::default();
        let mut dirty = BTreeSet::new();
        dirty.insert(group.clone());
        collect_outbox_effects(group, outbox, &mut effects, &mut dirty);
        self.metrics.proposals_total.fetch_add(1, Ordering::Relaxed);
        self.persist_dirty_groups_locked(router, &dirty);
        self.sync_gauges_locked(router);
        effects
    }

    fn persist_dirty_groups_locked(
        &self,
        router: &MultiRaftRouter,
        dirty: &BTreeSet<RangeGroupId>,
    ) {
        for gid in dirty {
            if let Some(replica) = router.group(gid) {
                let state = replica.snapshot_persistent_state();
                if let Err(err) = self.store.save_group(&state) {
                    tracing::error!(
                        target: "reddb::cluster::multi_raft",
                        node_id = %self.node_id,
                        group = %gid,
                        error = %err,
                        "failed to persist multi-raft hard state"
                    );
                }
            }
        }
    }

    fn sync_gauges_locked(&self, router: &MultiRaftRouter) {
        let groups_total = u64::try_from(router.group_count()).unwrap_or(u64::MAX);
        let leaders_count = router
            .groups()
            .values()
            .filter(|rep| rep.role == RaftRole::Leader)
            .count();
        let leaders_total = u64::try_from(leaders_count).unwrap_or(u64::MAX);
        self.metrics
            .groups_total
            .store(groups_total, Ordering::Relaxed);
        self.metrics
            .leaders_total
            .store(leaders_total, Ordering::Relaxed);
    }

    fn finish_step(&self, effects: StepPostEffects) {
        if effects.elections_started > 0 {
            self.metrics
                .elections_total
                .fetch_add(effects.elections_started, Ordering::Relaxed);
        }
        if !effects.splits.is_empty() {
            let split_count = u64::try_from(effects.splits.len()).unwrap_or(u64::MAX);
            self.metrics
                .splits_committed_total
                .fetch_add(split_count, Ordering::Relaxed);
            for plan in &effects.splits {
                self.apply_sink.on_split_spawned(plan);
            }
        }
        for (group, entries) in &effects.committed {
            let committed_count = u64::try_from(entries.len()).unwrap_or(u64::MAX);
            self.metrics
                .commits_total
                .fetch_add(committed_count, Ordering::Relaxed);
            self.apply_sink.on_committed(group, entries);
            self.resolve_committed_waiters(group, entries);
        }
        if !effects.non_leader_groups.is_empty() {
            self.fail_non_leader_waiters(&effects.non_leader_groups);
        }
        self.dispatch_coalesced_messages(effects.messages);
    }

    fn resolve_committed_waiters(&self, group: &RangeGroupId, entries: &[RangeLogEntry]) {
        let mut waiters = self.pending_proposals.lock();
        if waiters.is_empty() {
            return;
        }
        for entry in entries {
            if let Some(pending) = waiters.remove(&(group.clone(), entry.index)) {
                let outcome = if entry.term == pending.expected_term {
                    Ok(entry.index)
                } else {
                    Err(format!(
                        "proposal at {group} index {} superseded by term {} (proposed in term {})",
                        entry.index, entry.term, pending.expected_term
                    ))
                };
                let _ = pending.tx.send(outcome);
            }
        }
    }

    fn fail_non_leader_waiters(&self, non_leaders: &[RangeGroupId]) {
        let mut waiters = self.pending_proposals.lock();
        if waiters.is_empty() {
            return;
        }
        let non_leader_set: BTreeSet<&RangeGroupId> = non_leaders.iter().collect();
        let keys_to_fail: Vec<(RangeGroupId, u64)> = waiters
            .keys()
            .filter(|(gid, _)| non_leader_set.contains(gid))
            .cloned()
            .collect();
        for key in keys_to_fail {
            if let Some(pending) = waiters.remove(&key) {
                let _ = pending.tx.send(Err(format!(
                    "leadership lost on {} before log index {} committed",
                    key.0, key.1
                )));
            }
        }
    }

    fn dispatch_coalesced_messages(&self, messages: Vec<(String, RangeRaftMessage)>) {
        if messages.is_empty() {
            return;
        }
        let mut by_peer: BTreeMap<String, Vec<RangeRaftMessage>> = BTreeMap::new();
        for (peer_id, msg) in messages {
            by_peer.entry(peer_id).or_default().push(msg);
        }
        let max_batch = self
            .config
            .max_batch_messages
            .clamp(1, MAX_RAFT_BATCH_MESSAGES);
        for (peer_id, peer_msgs) in by_peer {
            let mut iter = peer_msgs.into_iter();
            loop {
                let chunk: Vec<RangeRaftMessage> = iter.by_ref().take(max_batch).collect();
                if chunk.is_empty() {
                    break;
                }
                let msg_count = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                self.metrics
                    .batches_sent_total
                    .fetch_add(1, Ordering::Relaxed);
                self.metrics
                    .messages_sent_total
                    .fetch_add(msg_count, Ordering::Relaxed);
                if let Err(err) = self.transport.send_batch(&peer_id, chunk) {
                    self.metrics
                        .transport_errors_total
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::debug!(
                        target: "reddb::cluster::multi_raft",
                        node_id = %self.node_id,
                        peer_node_id = %peer_id,
                        error = %err,
                        "multi-raft send_batch failed"
                    );
                }
            }
        }
    }
}

fn collect_outbox_effects(
    group: &RangeGroupId,
    outbox: RangeRaftOutbox,
    effects: &mut StepPostEffects,
    dirty: &mut BTreeSet<RangeGroupId>,
) {
    let splits = outbox.all_splits();
    for plan in &splits {
        dirty.insert(plan.right_group_id.clone());
        dirty.insert(group.clone());
    }
    effects.splits.extend(splits);
    if !outbox.committed.is_empty() {
        effects.committed.push((group.clone(), outbox.committed));
    }
    effects.messages.extend(outbox.messages);
}

fn detect_election_started(
    pre_role: RaftRole,
    pre_term: u64,
    post_role: RaftRole,
    post_term: u64,
) -> bool {
    let started_candidate = post_role == RaftRole::Candidate
        && (pre_role != RaftRole::Candidate || post_term > pre_term);
    let single_node_won =
        post_role == RaftRole::Leader && pre_role == RaftRole::Follower && post_term > pre_term;
    started_candidate || single_node_won
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_topology::multi_raft::{JointVoterSet, RangeRaftCommand};

    #[derive(Default)]
    struct RecordingApplySink {
        committed: Mutex<Vec<(RangeGroupId, RangeLogEntry)>>,
        splits: Mutex<Vec<RangeGroupSplitPlan>>,
    }

    impl RecordingApplySink {
        fn committed_writes(&self, group: &RangeGroupId) -> Vec<Vec<u8>> {
            self.committed
                .lock()
                .iter()
                .filter(|(g, _)| g == group)
                .filter_map(|(_, entry)| match &entry.command {
                    RangeRaftCommand::WriteBatch { key, .. } => Some(key.clone()),
                    _ => None,
                })
                .collect()
        }

        fn split_plans(&self) -> Vec<RangeGroupSplitPlan> {
            self.splits.lock().clone()
        }
    }

    impl RangeRaftApplySink for RecordingApplySink {
        fn on_committed(&self, group: &RangeGroupId, entries: &[RangeLogEntry]) {
            let mut guard = self.committed.lock();
            for entry in entries {
                guard.push((group.clone(), entry.clone()));
            }
        }

        fn on_split_spawned(&self, plan: &RangeGroupSplitPlan) {
            self.splits.lock().push(plan.clone());
        }
    }

    fn voter_set(ids: &[&str]) -> BTreeSet<String> {
        ids.iter().map(|id| (*id).to_owned()).collect()
    }

    fn test_cluster_config() -> MultiRaftRuntimeConfig {
        MultiRaftRuntimeConfig {
            enabled: true,
            tick_interval_ms: 25,
            election_timeout_ms: 150,
            heartbeat_interval_ms: 40,
            proposal_timeout_ms: 2_000,
            max_batch_messages: MAX_RAFT_BATCH_MESSAGES,
        }
    }

    struct TestCluster {
        hub: InMemoryMultiRaftTransport,
        engines: BTreeMap<String, Arc<MultiRaftEngine>>,
        sinks: BTreeMap<String, Arc<RecordingApplySink>>,
        stores: BTreeMap<String, Arc<InMemoryRangeRaftStore>>,
    }

    impl TestCluster {
        fn new(node_ids: &[&str], initial_voters: &[&str], group_id: &RangeGroupId) -> Self {
            let hub = InMemoryMultiRaftTransport::new("hub");
            let voters = JointVoterSet::single(voter_set(initial_voters));
            let mut engines = BTreeMap::new();
            let mut sinks = BTreeMap::new();
            let mut stores = BTreeMap::new();

            for (idx, name) in node_ids.iter().enumerate() {
                let offset = u64::try_from(idx).expect("node index fits u64") * 45;
                let mut cfg = test_cluster_config();
                cfg.election_timeout_ms = cfg.election_timeout_ms.saturating_add(offset);

                let store = Arc::new(InMemoryRangeRaftStore::new());
                let sink = Arc::new(RecordingApplySink::default());
                let transport = Arc::new(hub.for_node(*name));
                let engine = Arc::new(MultiRaftEngine::new(
                    *name,
                    cfg.clone(),
                    Arc::clone(&store) as Arc<dyn RangeRaftStateStore>,
                    transport,
                    Arc::clone(&sink) as Arc<dyn RangeRaftApplySink>,
                ));
                let replica = RangeRaftReplica::new(
                    group_id.clone(),
                    *name,
                    voters.clone(),
                    None,
                    None,
                    1,
                    cfg.election_timeout_ms,
                    cfg.heartbeat_interval_ms,
                );
                let added = engine.ensure_group(replica).expect("add initial group");
                assert!(added);
                engines.insert((*name).to_owned(), engine);
                sinks.insert((*name).to_owned(), sink);
                stores.insert((*name).to_owned(), store);
            }

            Self {
                hub,
                engines,
                sinks,
                stores,
            }
        }

        fn elect(&self, candidate: &str, group_id: &RangeGroupId) {
            self.engines[candidate]
                .start_election_now(group_id)
                .expect("start election");
            self.hub.deliver_pending(&self.engines);
        }

        fn leader_for(&self, group_id: &RangeGroupId) -> Option<String> {
            let leaders: Vec<String> = self
                .engines
                .iter()
                .filter_map(|(name, engine)| {
                    engine
                        .group_status(group_id)
                        .filter(|s| s.role == RaftRole::Leader)
                        .map(|_| name.clone())
                })
                .collect();
            if leaders.len() == 1 {
                leaders.into_iter().next()
            } else {
                None
            }
        }

        fn leader_count(&self, group_id: &RangeGroupId) -> usize {
            self.engines
                .values()
                .filter(|engine| {
                    engine
                        .group_status(group_id)
                        .is_some_and(|s| s.role == RaftRole::Leader)
                })
                .count()
        }

        fn spawn_delivery_pump(&self) -> tokio::task::JoinHandle<()> {
            let hub = self.hub.clone();
            let engines = self.engines.clone();
            tokio::spawn(async move {
                let notify = hub.notifier();
                loop {
                    hub.deliver_pending(&engines);
                    tokio::select! {
                        () = notify.notified() => {}
                        () = tokio::time::sleep(Duration::from_millis(5)) => {}
                    }
                }
            })
        }
    }

    #[test]
    fn runtime_config_from_lookup_parses_and_sanitizes_bounds() {
        let default_cfg = MultiRaftRuntimeConfig::from_lookup(|_| None);
        assert!(!default_cfg.enabled);
        assert_eq!(default_cfg.tick_interval_ms, 50);
        assert_eq!(default_cfg.election_timeout_ms, 600);
        assert_eq!(default_cfg.heartbeat_interval_ms, 150);
        assert_eq!(default_cfg.proposal_timeout_ms, 5_000);
        assert_eq!(default_cfg.max_batch_messages, MAX_RAFT_BATCH_MESSAGES);

        let custom = MultiRaftRuntimeConfig::from_lookup(|key| match key {
            ENV_MULTI_RAFT_ENABLED => Some("true".to_owned()),
            ENV_MULTI_RAFT_TICK_MS => Some("0".to_owned()),
            ENV_MULTI_RAFT_HEARTBEAT_MS => Some("100".to_owned()),
            ENV_MULTI_RAFT_ELECTION_TIMEOUT_MS => Some("50".to_owned()),
            ENV_MULTI_RAFT_MAX_BATCH => Some("9999".to_owned()),
            _ => None,
        });
        assert!(custom.enabled);
        assert_eq!(custom.tick_interval_ms, DEFAULT_MULTI_RAFT_TICK_INTERVAL_MS);
        assert!(custom.election_timeout_ms > custom.heartbeat_interval_ms);
        assert_eq!(custom.max_batch_messages, MAX_RAFT_BATCH_MESSAGES);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn three_node_cluster_elects_leader_commits_writes_and_coalesces_peer_batches() {
        let gid = RangeGroupId::new("orders", 1);
        let cluster = TestCluster::new(&["n1", "n2", "n3"], &["n1", "n2", "n3"], &gid);

        // Idempotent ensure_group returns false for an already registered group.
        let duplicate = RangeRaftReplica::new(
            gid.clone(),
            "n1",
            JointVoterSet::single(voter_set(&["n1", "n2", "n3"])),
            None,
            None,
            1,
            150,
            40,
        );
        assert!(!cluster.engines["n1"]
            .ensure_group(duplicate)
            .expect("duplicate ensure_group"));

        cluster.elect("n1", &gid);
        assert_eq!(cluster.leader_for(&gid).as_deref(), Some("n1"));
        assert_eq!(cluster.leader_count(&gid), 1);
        assert_eq!(cluster.engines["n1"].metrics_snapshot().leaders_total, 1);

        let pump = cluster.spawn_delivery_pump();
        let idx1 = cluster.engines["n1"]
            .propose_write_wait(
                &gid,
                b"order:1".to_vec(),
                [0x11; 32],
                Duration::from_secs(2),
            )
            .await
            .expect("first write commits");
        let idx2 = cluster.engines["n1"]
            .propose_write_wait(
                &gid,
                b"order:2".to_vec(),
                [0x22; 32],
                Duration::from_secs(2),
            )
            .await
            .expect("second write commits");
        pump.abort();

        assert_eq!(idx1, 2);
        assert_eq!(idx2, 3);
        let metrics = cluster.engines["n1"].metrics_snapshot();
        assert_eq!(metrics.leaders_total, 1);
        assert_eq!(metrics.proposals_total, 2);
        assert!(metrics.commits_total >= 3);
        assert_eq!(
            cluster.sinks["n1"].committed_writes(&gid),
            vec![b"order:1".to_vec(), b"order:2".to_vec()]
        );

        // Add a second group and verify heartbeats coalesce to O(peers) batches instead of O(ranges).
        let gid2 = RangeGroupId::new("accounts", 1);
        let voters = JointVoterSet::single(voter_set(&["n1", "n2", "n3"]));
        for name in ["n1", "n2", "n3"] {
            let rep =
                RangeRaftReplica::new(gid2.clone(), name, voters.clone(), None, None, 1, 150, 40);
            assert!(cluster.engines[name]
                .ensure_group(rep)
                .expect("add second group"));
        }
        cluster.elect("n1", &gid2);
        assert_eq!(cluster.leader_for(&gid2).as_deref(), Some("n1"));

        cluster.hub.clear_recorded_batches();
        cluster.engines["n1"].step_tick(40);
        let batches = cluster.hub.recorded_batches();
        assert_eq!(
            batches.len(),
            2,
            "heartbeat for 2 range groups across 2 peers must coalesce into 2 peer batches"
        );
        for (from, _to, msg_count) in &batches {
            assert_eq!(from, "n1");
            assert_eq!(*msg_count, 2);
        }

        let status = cluster.engines["n1"].status_json();
        assert_eq!(status["node_id"], "n1");
        assert_eq!(status["metrics"]["groups_total"], 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn leader_partition_triggers_failover_and_healed_old_leader_steps_down() {
        let gid = RangeGroupId::new("orders", 1);
        let cluster = TestCluster::new(&["n1", "n2", "n3"], &["n1", "n2", "n3"], &gid);
        cluster.elect("n1", &gid);
        assert_eq!(cluster.leader_for(&gid).as_deref(), Some("n1"));

        // Partition old leader n1 away from the quorum {n2, n3}.
        cluster.hub.isolate_node("n1");
        let mut new_leader = None;
        for _ in 0..25 {
            for name in ["n1", "n2", "n3"] {
                cluster.engines[name].step_tick(40);
            }
            cluster.hub.deliver_pending(&cluster.engines);
            for candidate in ["n2", "n3"] {
                if cluster.engines[candidate]
                    .group_status(&gid)
                    .is_some_and(|s| s.role == RaftRole::Leader)
                {
                    new_leader = Some(candidate.to_owned());
                }
            }
            if new_leader.is_some() {
                break;
            }
        }
        let successor = new_leader.expect("surviving quorum {n2, n3} must elect new leader");
        assert_ne!(successor, "n1");
        assert!(
            cluster.engines["n1"]
                .metrics_snapshot()
                .transport_errors_total
                > 0
        );

        // Commit a write on the new leader while n1 is still partitioned.
        let pump = cluster.spawn_delivery_pump();
        let committed_idx = cluster.engines[&successor]
            .propose_write_wait(
                &gid,
                b"after-failover".to_vec(),
                [0xAB; 32],
                Duration::from_secs(2),
            )
            .await
            .expect("new leader commits write across surviving quorum");
        pump.abort();
        assert!(committed_idx >= 3);

        // Heal n1 and send heartbeat from successor -> n1 must step down and catch up.
        cluster.hub.heal_node("n1");
        for _ in 0..3 {
            cluster.engines[&successor].step_tick(40);
            cluster.hub.deliver_pending(&cluster.engines);
        }

        let old_leader_status = cluster.engines["n1"].group_status(&gid).expect("n1 status");
        let successor_status = cluster.engines[&successor]
            .group_status(&gid)
            .expect("successor status");
        assert_eq!(old_leader_status.role, RaftRole::Follower);
        assert_eq!(old_leader_status.term, successor_status.term);
        assert_eq!(
            old_leader_status.commit_index,
            successor_status.commit_index
        );
        assert_eq!(cluster.leader_count(&gid), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn transfer_leadership_hands_leadership_to_target_voter() {
        let gid = RangeGroupId::new("orders", 1);
        let cluster = TestCluster::new(&["n1", "n2", "n3"], &["n1", "n2", "n3"], &gid);
        cluster.elect("n1", &gid);
        assert_eq!(cluster.leader_for(&gid).as_deref(), Some("n1"));

        let term = cluster.engines["n1"]
            .transfer_leadership(&gid, "n2")
            .expect("transfer_leadership to n2 succeeds");
        assert!(term >= 1);
        cluster.hub.deliver_pending(&cluster.engines);

        assert_eq!(cluster.leader_for(&gid).as_deref(), Some("n2"));
        assert_eq!(
            cluster.engines["n1"].group_status(&gid).expect("n1").role,
            RaftRole::Follower
        );
        assert_eq!(
            cluster.engines["n1"]
                .metrics_snapshot()
                .leader_transfers_total,
            1
        );

        let pump = cluster.spawn_delivery_pump();
        cluster.engines["n2"]
            .propose_write_wait(
                &gid,
                b"post-transfer".to_vec(),
                [0x55; 32],
                Duration::from_secs(2),
            )
            .await
            .expect("transferred leader commits writes");
        pump.abort();
    }

    #[test]
    fn propose_split_commits_and_spawns_child_group_preserving_keyspace_continuity() {
        let gid = RangeGroupId::new("orders", 1);
        let right_gid = RangeGroupId::new("orders", 2);
        let cluster = TestCluster::new(&["n1", "n2", "n3"], &["n1", "n2", "n3"], &gid);
        cluster.elect("n1", &gid);

        cluster.engines["n1"]
            .propose_split(&gid, b"m".to_vec(), 2)
            .expect("split proposal succeeds");
        cluster.hub.deliver_pending(&cluster.engines);
        // Heartbeat propagates committed split index to followers.
        cluster.engines["n1"].step_tick(40);
        cluster.hub.deliver_pending(&cluster.engines);

        for name in ["n1", "n2", "n3"] {
            let engine = &cluster.engines[name];
            assert!(
                engine.verify_keyspace_continuity("orders").is_ok(),
                "node {name} must preserve exact contiguous [Min, Max) keyspace"
            );
            assert_eq!(engine.group_statuses(Some("orders")).len(), 2);
            assert_eq!(engine.metrics_snapshot().splits_committed_total, 1);
            assert_eq!(engine.metrics_snapshot().groups_total, 2);
            assert_eq!(cluster.sinks[name].split_plans().len(), 1);
            assert!(
                cluster.stores[name].get(&right_gid).is_some(),
                "node {name} must persist spawned child group {right_gid}"
            );
        }

        // Right child group can independently elect a leader and accept keys >= b"m".
        cluster.elect("n2", &right_gid);
        assert_eq!(cluster.leader_for(&right_gid).as_deref(), Some("n2"));
        assert!(cluster.engines["n2"]
            .propose_write(&right_gid, b"zebra".to_vec(), [0x77; 32])
            .is_ok());
        assert!(matches!(
            cluster.engines["n1"].propose_write(&gid, b"zebra".to_vec(), [0x77; 32]),
            Err(MultiRaftError::KeyOutOfRange { .. })
        ));
    }

    #[test]
    fn fs_range_raft_store_persists_atomically_ignores_tmp_and_recovers_state() {
        let dir = tempfile::tempdir().expect("create temp raft dir");
        // Plant a simulated crashed temp file that must be ignored on recovery.
        fs::write(
            dir.path().join("orders__1.raft.json.tmp"),
            b"{corrupt-partial",
        )
        .expect("write stray tmp file");

        let gid = RangeGroupId::new("orders", 1);
        let store1 = Arc::new(FsRangeRaftStore::new(dir.path()));
        let transport1 = Arc::new(InMemoryMultiRaftTransport::new("n1"));
        let engine1 = MultiRaftEngine::new(
            "n1",
            test_cluster_config(),
            store1,
            transport1,
            Arc::new(NoopRangeRaftApplySink),
        );

        // Single-node replica so writes and splits commit immediately without peers.
        let replica = RangeRaftReplica::new(
            gid.clone(),
            "n1",
            JointVoterSet::single(voter_set(&["n1"])),
            None,
            None,
            1,
            150,
            40,
        );
        assert!(engine1.ensure_group(replica).expect("create group"));
        engine1
            .start_election_now(&gid)
            .expect("single-node election");
        engine1
            .propose_write(&gid, b"alpha".to_vec(), [0x33; 32])
            .expect("commit write");
        engine1
            .propose_split(&gid, b"m".to_vec(), 2)
            .expect("commit split");

        let before_left = engine1.group_status(&gid).expect("left before restart");
        let before_right = engine1
            .group_status(&RangeGroupId::new("orders", 2))
            .expect("right before restart");
        drop(engine1);

        // Restart into a fresh engine backed by a new FsRangeRaftStore over the same directory.
        let store2 = Arc::new(FsRangeRaftStore::new(dir.path()));
        let recovered_raw = store2.load_all_groups().expect("load persisted groups");
        assert_eq!(recovered_raw.len(), 2);
        let left_raw = recovered_raw
            .iter()
            .find(|s| s.group_id == gid)
            .expect("left persisted state");
        assert_eq!(left_raw.current_term, before_left.term);
        assert_eq!(left_raw.voted_for.as_deref(), Some("n1"));
        assert_eq!(left_raw.epoch, before_left.epoch);
        assert_eq!(
            u64::try_from(left_raw.log.len()).expect("log len fits u64"),
            before_left.last_log_index
        );

        let engine2 = MultiRaftEngine::new(
            "n1",
            test_cluster_config(),
            Arc::clone(&store2) as Arc<dyn RangeRaftStateStore>,
            Arc::new(InMemoryMultiRaftTransport::new("n1")),
            Arc::new(NoopRangeRaftApplySink),
        );
        let count = engine2.recover_from_store().expect("recover from fs store");
        assert_eq!(count, 2);
        let after_left = engine2.group_status(&gid).expect("left after restart");
        let after_right = engine2
            .group_status(&RangeGroupId::new("orders", 2))
            .expect("right after restart");
        assert_eq!(after_left.term, before_left.term);
        assert_eq!(after_left.last_log_index, before_left.last_log_index);
        assert_eq!(after_left.epoch, before_left.epoch);
        assert_eq!(after_right.epoch, before_right.epoch);
        assert!(engine2.verify_keyspace_continuity("orders").is_ok());

        // delete_group is idempotent and removes only the target file.
        store2.delete_group(&gid).expect("delete left group");
        store2
            .delete_group(&gid)
            .expect("second delete_group is idempotent");
        assert_eq!(
            store2.load_all_groups().expect("reload after delete").len(),
            1
        );
    }

    #[test]
    fn joint_consensus_reconfig_and_leave_joint_across_four_nodes() {
        let gid = RangeGroupId::new("orders", 1);
        let cluster = TestCluster::new(&["n1", "n2", "n3", "n4"], &["n1", "n2", "n3"], &gid);
        cluster.elect("n1", &gid);
        assert_eq!(cluster.leader_for(&gid).as_deref(), Some("n1"));

        let next_voters = voter_set(&["n2", "n3", "n4"]);
        cluster.engines["n1"]
            .propose_joint_reconfig(&gid, next_voters.clone())
            .expect("enter joint config");
        cluster.hub.deliver_pending(&cluster.engines);
        assert!(
            cluster.engines["n1"]
                .group_status(&gid)
                .expect("n1")
                .is_joint
        );

        cluster.engines["n1"]
            .propose_leave_joint(&gid)
            .expect("leave joint config");
        cluster.hub.deliver_pending(&cluster.engines);

        // Once LeaveJointConfig commits, removed leader n1 must step down cleanly.
        let n1_status = cluster.engines["n1"].group_status(&gid).expect("n1 status");
        assert_eq!(n1_status.role, RaftRole::Follower);
        assert!(!n1_status.is_joint);
        assert_eq!(
            n1_status.voters.into_iter().collect::<BTreeSet<_>>(),
            next_voters
        );

        // Remaining voters {n2, n3, n4} elect a leader among themselves and continue committing.
        cluster.elect("n4", &gid);
        assert_eq!(cluster.leader_for(&gid).as_deref(), Some("n4"));
        cluster.engines["n4"]
            .propose_write(&gid, b"on-new-quorum".to_vec(), [0x99; 32])
            .expect("new quorum leader accepts writes");
        cluster.hub.deliver_pending(&cluster.engines);
        assert!(cluster.sinks["n4"]
            .committed_writes(&gid)
            .contains(&b"on-new-quorum".to_vec()));
    }
}
