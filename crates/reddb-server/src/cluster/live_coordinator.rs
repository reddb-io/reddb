//! Live multi-writer sharded cluster coordinator (Phase C — ADR 0037 / PRD #987).
//!
//! Wires the pure-domain cluster state machines (`ShardOwnershipCatalog`,
//! 16,384 `blake3` hash slots, `plan_route`, `ForwardCoordinator`, `MovedRedirect`,
//! `ReadFanout`, `WriteTransactionPlan`, `hot_mirror_failover`, and
//! `LogicalChangeApplier::apply_fenced` range authority fencing) onto the live
//! [`SupervisorNode`] gRPC mesh and [`RedDBRuntime`].
//!
//! Design invariants:
//! - Every data node is simultaneously a **writer** for the hash-slot ranges it
//!   owns and a **hot-mirror replica** for ranges owned by peer nodes.
//! - Each node gets a unique non-zero 16-bit `EntityId` prefix (`1..=65535`) so
//!   concurrent multi-writer inserts across nodes never collide in local stores.
//! - Every ownership catalog mutation is serialized into
//!   `DurableControlPlaneKind::OwnershipTransition` in `FileControlPlaneLog` and
//!   replicated across quorum via `RedDbSupervisor::Heartbeat` (never user data,
//!   ADR 0052).
//! - Any-node routing (`plan_route`) forwards safe single-key point operations
//!   over pooled HTTP/2 channels (`ForwardCoordinator`, max 1 hop) or returns a
//!   typed `MOVED` redirect (`RedDBError::MovedRedirect`) when forwarding is
//!   disabled, payload exceeds budget, or the operation is a transaction/stream.
//! - Fencing always lives below routing: every local write verifies
//!   `ShardOwnershipCatalog::admit_public_write` + live cluster lease, and every
//!   replicated hot-mirror batch is fenced by `RangeAuthority` `(range_id, term,
//!   ownership_epoch)` inside `LogicalChangeApplier::apply_fenced`.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::{Condvar, Mutex, RwLock};
use reddb_file::{DurableControlPlaneKind, FileControlPlaneLog};
use reddb_grpc_proto::supervisor::{
    ClusterArchiveShardDeleteReply, ClusterArchiveShardDeleteRequest,
    ClusterArchiveShardFetchReply, ClusterArchiveShardFetchRequest, ClusterArchiveShardStoreReply,
    ClusterArchiveShardStoreRequest, ClusterBackfillRangeReply, ClusterBackfillRangeRequest,
    ClusterBulkForwardReply, ClusterBulkForwardRequest, ClusterDdlSyncReply, ClusterDdlSyncRequest,
    ClusterExportRangeArchiveReply, ClusterExportRangeArchiveRequest, ClusterForwardReply,
    ClusterForwardRequest, ClusterMetricsWrite, ClusterPeerEndpoint, ClusterRangeBatchReply,
    ClusterRangeBatchRequest, ClusterRangeStreamAck, ClusterRangeStreamFrame, ClusterTopologyRange,
    ClusterTopologyReply, ClusterTopologyRequest, RangeWatermark,
};
use reddb_rql::ast::{
    BinOp, CompareOp, Expr, Filter, InsertEntityType, InsertQuery, KvCommand, Projection,
    QueryExpr, SelectItem, TableQuery,
};
use reddb_rql::modes::{parse_multi, QueryMode};
use reddb_types::Value;
use reddb_wire::legacy::WireValue;
use reddb_wire::redwire::{
    decode_bulk_binary_payload, encode_bulk_binary_payload, BulkBinaryFlavor,
};
use reddb_wire::replication::{
    decode_change_batch_binary, encode_change_batch_binary, encode_change_record_fragments,
    frame_change_record_fragments, ChangeOperation, ChangeRecord, RangeAuthority,
    CHANGE_BATCH_CODEC_RAW, CHANGE_BATCH_CODEC_ZSTD, CHANGE_BATCH_MAGIC, CHANGE_BATCH_VERSION,
    DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
};
use reddb_wire::MovedRedirect;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use crate::api::{RedDBError, RedDBResult};
use crate::application::ports::RuntimeEntityPort;
use crate::cluster::archive_recovery::{
    recover_archive_replica, ArchiveRecoveryMode, ArchiveRecoveryRequest, ArchivedRangeReplica,
    RestoredArchiveReplica,
};
use crate::cluster::cross_range::{
    KeyTarget, ReadFanoutBudget, ReadFanoutPolicy, WriteTransactionReject,
};
use crate::cluster::erasure::{decode_erasure_shards, encode_erasure_shards, ErasureShard};
use crate::cluster::hot_mirror_failover::{
    execute_hot_mirror_failover, plan_hot_mirror_failover, HotMirrorInputs,
};
use crate::cluster::identity::NodeIdentity;
use crate::cluster::membership::ClusterId;
use crate::cluster::move_range::{split_range, SplitSide};
use crate::cluster::ownership::{
    CollectionId, OwnershipEpoch, PlacementMetadata, RangeBound, RangeBounds, RangeId,
    RangeOwnership, RangeRole, ShardKeyMode, ShardOwnershipCatalog,
};
use crate::cluster::ownership_force::{ForceTransitionCapability, OperatorReason};
use crate::cluster::ownership_transition::{CatchUpEvidence, CommitWatermark};
use crate::cluster::routing::{
    ForwardCoordinator, RedirectReason, RequestOperation, RouteDecision, RoutedRequest,
    RoutingPolicy,
};
use crate::cluster::slot::{hash_shard_key_to_slot, HashSlot, PRODUCTION_HASH_SLOT_COUNT};
use crate::replication::logical::{
    ApplyMode, LogicalApplyError, LogicalChangeApplier, PendingRangeAppliedPublish,
    RANGE_METRICS_FORMAT, RANGE_METRICS_KIND,
};
use crate::replication::supervisor::{ForwardQueryError, SupervisorNode, SupervisorPeer};
use crate::replication::CommitPolicy;
use crate::runtime::{RedDBRuntime, RuntimeQueryResult};
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::storage::unified::store::RangeCursor;
use crate::storage::{EntityId, UnifiedStore};

mod batch_insert;
pub(crate) use batch_insert::{capture_insert_ids, record_insert_ids, record_skipped_row};
#[cfg(test)]
pub(crate) mod deterministic_sim;
mod failure_domains;
mod managed;
mod mirror_rebalance;
mod read_coalescer;
pub use read_coalescer::ReadCoalescerTelemetry;
mod repair_slots;
mod snapshot_batches;
mod snapshot_installs;
mod wal_recovery;
use failure_domains::FailureDomains;
use mirror_rebalance::RangeWriteState;

const CLUSTER_RPC_TIMEOUT_MS: u64 = 5_000;
const MIRROR_DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);
// Full snapshots cross multiple durable batches. A checkpoint on a slow
// disk can outlive the normal write deadline. Keep connection, heartbeat,
// foreground write and election timeouts independent of bulk transfer.
const SNAPSHOT_CHUNK_TIMEOUT: Duration = Duration::from_secs(30);
const BACKFILL_TIMEOUT: Duration = Duration::from_secs(120);
pub(crate) const CLUSTER_NOT_READY: &str = "waiting for cluster admission and a valid lease";
pub(crate) const SCATTER_UNAVAILABLE: &str = "range ownership changed during distributed read";
pub(crate) const OWNER_UNAVAILABLE: &str = "range owner unavailable before dispatch";
pub(crate) const MIRROR_QUORUM_UNAVAILABLE: &str = "insufficient hot mirrors for write quorum";
pub(crate) const FORWARD_UNCERTAIN: &str = "forwarded query outcome unknown after dispatch";
const CATALOG_SYNC_WAIT_MS: u64 = 3_000;

thread_local! {
    /// Re-entrancy guard preventing cluster interception when executing an
    /// already-admitted local range write, local scatter leg, or DDL sync.
    static IN_CLUSTER_LOCAL_EXEC: Cell<bool> = const { Cell::new(false) };
}

/// An advisory count, never a publication or durability fence. Register
/// before waiting for storage so a checkpoint can see a blocked writer.
struct ClusterWrite<'a>(&'a AtomicU64);

impl Drop for ClusterWrite<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct LocalExecGuard {
    prev: bool,
}

impl LocalExecGuard {
    fn enter() -> Self {
        let prev = IN_CLUSTER_LOCAL_EXEC.with(|flag| {
            let p = flag.get();
            flag.set(true);
            p
        });
        Self { prev }
    }
}

impl Drop for LocalExecGuard {
    fn drop(&mut self) {
        IN_CLUSTER_LOCAL_EXEC.with(|flag| flag.set(self.prev));
    }
}

/// Returns `true` when the current thread is already inside a cluster-admitted
/// local storage execution.
pub(crate) fn in_cluster_local_exec() -> bool {
    IN_CLUSTER_LOCAL_EXEC.with(Cell::get)
}

/// Network endpoints advertised by one cluster member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterPeerInfo {
    pub node_id: String,
    pub grpc_addr: String,
    pub http_addr: String,
    pub redwire_addr: String,
    pub is_witness: bool,
}

impl ClusterPeerInfo {
    pub fn data(
        node_id: impl Into<String>,
        grpc_addr: impl Into<String>,
        http_addr: impl Into<String>,
        redwire_addr: impl Into<String>,
    ) -> Self {
        Self {
            node_id: node_id.into(),
            grpc_addr: normalize_http_url(&grpc_addr.into()),
            http_addr: normalize_http_url(&http_addr.into()),
            redwire_addr: redwire_addr.into(),
            is_witness: false,
        }
    }

    pub fn witness(node_id: impl Into<String>, grpc_addr: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            grpc_addr: normalize_http_url(&grpc_addr.into()),
            http_addr: String::new(),
            redwire_addr: String::new(),
            is_witness: true,
        }
    }

    pub fn identity(&self) -> NodeIdentity {
        node_identity_for_id(&self.node_id)
    }

    pub fn to_supervisor_peer(&self) -> SupervisorPeer {
        if self.is_witness {
            SupervisorPeer::witness(&self.node_id, &self.grpc_addr)
        } else {
            SupervisorPeer::data(&self.node_id, &self.grpc_addr)
        }
    }

    pub fn preferred_client_addr(&self) -> String {
        if !self.http_addr.is_empty() {
            self.http_addr.clone()
        } else if !self.redwire_addr.is_empty() {
            self.redwire_addr.clone()
        } else {
            self.grpc_addr.clone()
        }
    }
}

/// Configuration for booting a live multi-writer sharded cluster member.
#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub cluster_id: String,
    pub node_id: String,
    pub grpc_advertise_addr: String,
    pub http_advertise_addr: String,
    pub redwire_advertise_addr: String,
    pub peers: Vec<ClusterPeerInfo>,
    pub replication_factor: usize,
    /// Number of hash-slot ranges allocated per collection (`0` = auto `data_nodes * 2`).
    pub ranges_per_collection: usize,
    pub routing_policy: RoutingPolicy,
    pub default_commit_policy: CommitPolicy,
    /// How long a data peer must stay unreachable from the Supervisor leader
    /// before automatic per-range hot-mirror failover promotes its ranges.
    pub failover_unreachable_ms: u64,
}

impl ClusterConfig {
    pub fn new(
        cluster_id: impl Into<String>,
        node_id: impl Into<String>,
        grpc_advertise_addr: impl Into<String>,
        http_advertise_addr: impl Into<String>,
        redwire_advertise_addr: impl Into<String>,
        peers: Vec<ClusterPeerInfo>,
    ) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            node_id: node_id.into(),
            grpc_advertise_addr: normalize_http_url(&grpc_advertise_addr.into()),
            http_advertise_addr: normalize_http_url(&http_advertise_addr.into()),
            redwire_advertise_addr: redwire_advertise_addr.into(),
            peers,
            replication_factor: 3,
            ranges_per_collection: 0,
            routing_policy: RoutingPolicy::forwarding(),
            default_commit_policy: CommitPolicy::Quorum,
            failover_unreachable_ms: 600,
        }
    }

    pub fn with_replication_factor(mut self, rf: usize) -> Self {
        self.replication_factor = rf.max(1);
        self
    }

    pub fn with_ranges_per_collection(mut self, count: usize) -> Self {
        self.ranges_per_collection = count;
        self
    }

    pub fn with_routing_policy(mut self, policy: RoutingPolicy) -> Self {
        self.routing_policy = policy;
        self
    }

    pub fn with_default_commit_policy(mut self, policy: CommitPolicy) -> Self {
        self.default_commit_policy = policy;
        self
    }

    pub fn with_failover_unreachable_ms(mut self, ms: u64) -> Self {
        self.failover_unreachable_ms = ms.max(120);
        self
    }

    /// Resolve a live [`ClusterConfig`] from environment variables when
    /// `REDDB_TOPOLOGY=cluster` or `REDDB_CLUSTER_PEERS` is set.
    pub fn from_env(
        default_node_id: &str,
        default_grpc_addr: &str,
        default_http_addr: &str,
        default_redwire_addr: &str,
    ) -> Result<Option<Self>, String> {
        let topology_cluster = std::env::var("REDDB_TOPOLOGY")
            .ok()
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("cluster"));
        let peers_raw = std::env::var("REDDB_CLUSTER_PEERS")
            .ok()
            .filter(|v| !v.trim().is_empty());
        let sup_peers_raw = std::env::var("REDDB_SUPERVISOR_PEERS")
            .ok()
            .filter(|v| !v.trim().is_empty());

        if !topology_cluster && peers_raw.is_none() {
            return Ok(None);
        }

        let node_id = std::env::var("REDDB_NODE_ID")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| default_node_id.to_string());
        let cluster_id = std::env::var("REDDB_CLUSTER_ID")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| "reddb-cluster".to_string());
        let grpc_addr = std::env::var("REDDB_GRPC_ADVERTISE_ADDR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| default_grpc_addr.to_string());
        let http_addr = std::env::var("REDDB_HTTP_ADVERTISE_ADDR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| default_http_addr.to_string());
        let redwire_addr = std::env::var("REDDB_REDWIRE_ADVERTISE_ADDR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| default_redwire_addr.to_string());

        let mut peers = if let Some(raw) = peers_raw {
            parse_cluster_peers(&raw)?
        } else if let Some(raw) = sup_peers_raw {
            crate::replication::supervisor::parse_supervisor_peers(&raw)?
                .into_iter()
                .map(|p| {
                    if matches!(p.kind, crate::replication::election::MemberKind::Witness) {
                        ClusterPeerInfo::witness(p.id, p.addr)
                    } else {
                        ClusterPeerInfo::data(p.id, p.addr, "", "")
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        // Ensure self is represented with all advertised addresses.
        let self_info = ClusterPeerInfo::data(
            node_id.clone(),
            grpc_addr.clone(),
            http_addr.clone(),
            redwire_addr.clone(),
        );
        if let Some(existing) = peers.iter_mut().find(|p| p.node_id == node_id) {
            if existing.grpc_addr.is_empty() {
                existing.grpc_addr = self_info.grpc_addr.clone();
            }
            if existing.http_addr.is_empty() {
                existing.http_addr = self_info.http_addr.clone();
            }
            if existing.redwire_addr.is_empty() {
                existing.redwire_addr = self_info.redwire_addr.clone();
            }
        } else {
            peers.push(self_info);
        }

        let mut cfg = Self::new(
            cluster_id,
            node_id,
            grpc_addr,
            http_addr,
            redwire_addr,
            peers,
        );

        if let Ok(raw) = std::env::var("REDDB_CLUSTER_REPLICATION_FACTOR") {
            if let Ok(rf) = raw.trim().parse::<usize>() {
                cfg.replication_factor = rf.max(1);
            }
        }
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_RANGES_PER_COLLECTION") {
            if let Ok(cnt) = raw.trim().parse::<usize>() {
                cfg.ranges_per_collection = cnt;
            }
        }
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_ROUTING_POLICY") {
            if raw.trim().eq_ignore_ascii_case("redirect_only")
                || raw.trim().eq_ignore_ascii_case("redirect")
            {
                cfg.routing_policy = RoutingPolicy::redirect_only();
            }
        }
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_COMMIT_POLICY") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                cfg.default_commit_policy =
                    CommitPolicy::parse_strict(trimmed).ok_or_else(|| {
                        format!("REDDB_CLUSTER_COMMIT_POLICY: invalid policy `{trimmed}`")
                    })?;
            }
        }
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_FAILOVER_MS") {
            if let Ok(ms) = raw.trim().parse::<u64>() {
                cfg.failover_unreachable_ms = ms.max(120);
            }
        }
        Ok(Some(cfg))
    }

    pub fn data_peers_sorted(&self) -> Vec<ClusterPeerInfo> {
        let mut out: Vec<_> = self
            .peers
            .iter()
            .filter(|p| !p.is_witness)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        out.dedup_by(|a, b| a.node_id == b.node_id);
        out
    }

    /// Deterministic 16-bit non-zero node tag (`1..=65535`) used as the upper
    /// 16 bits of `EntityId` so concurrent writers never collide.
    pub fn entity_id_node_tag(&self) -> u16 {
        let sorted = self.data_peers_sorted();
        if let Some(pos) = sorted.iter().position(|p| p.node_id == self.node_id) {
            return ((pos as u16) + 1).max(1);
        }
        let digest = blake3::hash(self.node_id.as_bytes());
        let raw = u16::from_be_bytes([digest.as_bytes()[0], digest.as_bytes()[1]]);
        if raw == 0 {
            1
        } else {
            raw
        }
    }
}

/// Parse `REDDB_CLUSTER_PEERS`:
/// - Rich form: `node-1=grpc=http://127.0.0.1:5001;http=http://127.0.0.1:8001;wire=127.0.0.1:7001,node-2=...`
/// - Simple form: `node-1=http://127.0.0.1:5001,node-2=http://127.0.0.1:5002,witness-1=http://127.0.0.1:5003|witness`
pub fn parse_cluster_peers(raw: &str) -> Result<Vec<ClusterPeerInfo>, String> {
    let mut peers = Vec::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let (node_id_raw, spec) = entry.split_once('=').ok_or_else(|| {
            format!("invalid cluster peer `{entry}` (expected `node_id=<addr-or-kv-spec>`)")
        })?;
        let node_id = node_id_raw.trim();
        if node_id.is_empty() {
            return Err(format!("cluster peer `{entry}` has an empty node_id"));
        }
        if spec.contains(';') || spec.starts_with("grpc=") || spec.starts_with("http=") {
            let mut grpc_addr = String::new();
            let mut http_addr = String::new();
            let mut redwire_addr = String::new();
            let mut is_witness = false;
            for part in spec.split(';') {
                let part = part.trim();
                if part.is_empty() {
                    continue;
                }
                if part.eq_ignore_ascii_case("witness") {
                    is_witness = true;
                    continue;
                }
                if let Some((k, v)) = part.split_once('=') {
                    match k.trim().to_ascii_lowercase().as_str() {
                        "grpc" => grpc_addr = normalize_http_url(v.trim()),
                        "http" => http_addr = normalize_http_url(v.trim()),
                        "wire" | "redwire" => redwire_addr = v.trim().to_string(),
                        "role" | "kind" => is_witness = v.trim().eq_ignore_ascii_case("witness"),
                        other => {
                            return Err(format!(
                                "unknown cluster peer attribute `{other}` in `{entry}`"
                            ));
                        }
                    }
                }
            }
            if grpc_addr.is_empty() {
                return Err(format!("cluster peer `{entry}` is missing `grpc=<addr>`"));
            }
            peers.push(ClusterPeerInfo {
                node_id: node_id.to_string(),
                grpc_addr,
                http_addr,
                redwire_addr,
                is_witness,
            });
        } else {
            let (addr_part, is_witness) = match spec.rsplit_once('|') {
                Some((addr, kind)) => (addr.trim(), kind.trim().eq_ignore_ascii_case("witness")),
                None => (spec.trim(), false),
            };
            if is_witness {
                peers.push(ClusterPeerInfo::witness(node_id, addr_part));
            } else {
                peers.push(ClusterPeerInfo::data(node_id, addr_part, "", ""));
            }
        }
    }
    Ok(peers)
}

/// Canonical `NodeIdentity` derived from a cluster `node_id`.
pub fn node_identity_for_id(node_id: &str) -> NodeIdentity {
    let subject = if node_id.contains('=') {
        node_id.to_string()
    } else {
        format!("CN={node_id}")
    };
    NodeIdentity::from_certificate_subject(&subject)
        .unwrap_or_else(|_| NodeIdentity::from_certificate_subject("CN=unknown").expect("valid"))
}

/// Extract the plain `node_id` from a `NodeIdentity` (`CN=node-1` -> `node-1`).
pub fn node_id_from_identity(identity: &NodeIdentity) -> String {
    let raw = identity.as_str();
    raw.strip_prefix("CN=").unwrap_or(raw).to_string()
}

fn normalize_http_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}

/// Wire representation of one [`RangeOwnership`] persisted in `FileControlPlaneLog`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireRangeOwnership {
    pub collection: String,
    pub range_id: u64,
    pub shard_key_mode: String,
    pub slot_start: u16,
    /// Exclusive upper slot (`PRODUCTION_HASH_SLOT_COUNT` = unbounded `RangeBound::Max`).
    pub slot_end: u16,
    pub owner_id: String,
    pub hot_mirror_replicas: Vec<String>,
    pub replication_factor: u16,
    pub ownership_epoch: u64,
    pub catalog_version: u64,
}

impl WireRangeOwnership {
    pub fn from_range(range: &RangeOwnership) -> Self {
        let slot_start = match range.bounds().lower() {
            RangeBound::Min => 0,
            RangeBound::Key(bytes) if bytes.len() >= 2 => u16::from_be_bytes([bytes[0], bytes[1]]),
            _ => 0,
        };
        let slot_end = match range.bounds().upper() {
            RangeBound::Max => PRODUCTION_HASH_SLOT_COUNT,
            RangeBound::Key(bytes) if bytes.len() >= 2 => u16::from_be_bytes([bytes[0], bytes[1]]),
            _ => PRODUCTION_HASH_SLOT_COUNT,
        };
        Self {
            collection: range.collection().as_str().to_string(),
            range_id: range.range_id().value(),
            shard_key_mode: match range.shard_key_mode() {
                ShardKeyMode::Hash => "hash".to_string(),
                ShardKeyMode::Ordered => "ordered".to_string(),
            },
            slot_start,
            slot_end,
            owner_id: node_id_from_identity(range.owner()),
            hot_mirror_replicas: range
                .hot_mirror_replicas()
                .iter()
                .map(node_id_from_identity)
                .collect(),
            replication_factor: range.placement().replication_factor() as u16,
            ownership_epoch: range.epoch().value(),
            catalog_version: range.version().value(),
        }
    }

    pub fn to_range_ownership(&self) -> Result<RangeOwnership, String> {
        let collection = CollectionId::new(&self.collection).map_err(|e| e.to_string())?;
        let mode = if self.shard_key_mode.eq_ignore_ascii_case("ordered") {
            ShardKeyMode::Ordered
        } else {
            ShardKeyMode::Hash
        };
        let lower = if self.slot_start == 0 {
            RangeBound::Min
        } else {
            RangeBound::key(self.slot_start.to_be_bytes())
        };
        let upper = if self.slot_end >= PRODUCTION_HASH_SLOT_COUNT {
            RangeBound::Max
        } else {
            RangeBound::key(self.slot_end.to_be_bytes())
        };
        let bounds = RangeBounds::new(lower, upper).map_err(|e| e.to_string())?;
        let owner = node_identity_for_id(&self.owner_id);
        let replicas: Vec<NodeIdentity> = self
            .hot_mirror_replicas
            .iter()
            .filter(|id| id.as_str() != self.owner_id.as_str())
            .map(|id| node_identity_for_id(id))
            .collect();
        let placement =
            PlacementMetadata::with_replication_factor(usize::from(self.replication_factor.max(1)));
        let mut entry = RangeOwnership::establish(
            collection,
            RangeId::new(self.range_id),
            mode,
            bounds,
            owner.clone(),
            replicas.clone(),
            placement,
        );
        // Advance epoch and version deterministically to match the replicated log record.
        while entry.epoch().value() < self.ownership_epoch {
            entry = entry.transfer_to(owner.clone(), replicas.clone());
        }
        while entry.version().value() < self.catalog_version {
            entry = entry.update_replicas(replicas.clone());
        }
        Ok(entry)
    }
}

/// Durable control-plane manifest describing a Reed-Solomon erasure-coded
/// cold-tier archive replica of one cluster range (ADR 0045 / ADR 0086).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireRangeArchiveManifest {
    pub archive_id: String,
    pub collection: String,
    pub range_id: u64,
    pub shard_column: String,
    #[serde(default)]
    pub ddl_sql: String,
    pub records_count: u64,
    pub watermark_term: u64,
    pub watermark_lsn: u64,
    pub ownership_epoch: u64,
    pub raw_bytes_len: u64,
    pub raw_crc32: u32,
    pub compressed_bytes_len: u64,
    pub compressed_crc32: u32,
    pub data_shards: u8,
    pub parity_shards: u8,
    /// Ordered shard placement: index `i` is the `node_id` storing `shard_index = i`.
    pub shard_nodes: Vec<String>,
    pub total_erasure_bytes: u64,
    pub created_at_ms: u64,
}

/// Outcome returned by [`LiveClusterCoordinator::backup_range_to_file`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeFileBackupOutcome {
    pub archive_id: String,
    pub collection: String,
    pub range_id: u64,
    pub path: String,
    pub records_count: u64,
    pub watermark_term: u64,
    pub watermark_lsn: u64,
    pub ownership_epoch: u64,
    pub raw_bytes_len: u64,
    pub compressed_bytes_len: u64,
    pub raw_crc32: u32,
    pub compressed_crc32: u32,
}

/// Outcome returned by [`LiveClusterCoordinator::restore_range_from_erasure_archive`]
/// and [`LiveClusterCoordinator::restore_range_from_file`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeRestoreOutcome {
    pub archive_id: String,
    pub collection: String,
    pub range_id: u64,
    pub records_restored: u64,
    pub restored_watermark_term: u64,
    pub restored_watermark_lsn: u64,
    pub latest_watermark_term: u64,
    pub latest_watermark_lsn: u64,
    pub is_zero_rpo: bool,
    pub rpo_lsn: u64,
    pub repaired_nodes: Vec<String>,
    pub ownership_promoted_to: Option<String>,
    pub new_ownership_epoch: u64,
    pub data_shards_used: usize,
    pub parity_shards_used: usize,
    pub corrupt_shards_rejected: usize,
}

/// Binary file header for self-contained physical single-range backups (`RDAR` v1).
const RANGE_BACKUP_MAGIC: [u8; 4] = *b"RDAR";
const RANGE_BACKUP_VERSION: u8 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PhysicalRangeBackupHeader {
    archive_id: String,
    collection: String,
    range_id: u64,
    shard_column: String,
    ddl_sql: String,
    records_count: u64,
    watermark_term: u64,
    watermark_lsn: u64,
    ownership_epoch: u64,
    raw_bytes_len: u64,
    raw_crc32: u32,
    compressed_crc32: u32,
    created_at_ms: u64,
}

fn default_tiering_enabled() -> bool {
    true
}

fn default_tiering_min_rows() -> u64 {
    1
}

/// Replicated per-collection automation policy governing cold-tier Reed-Solomon
/// archival, archive retention rotation, and hot-range online auto-splitting.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireTieringPolicy {
    pub collection: String,
    /// Initial full copies including the owner. Independent of background automation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replication_factor: Option<u16>,
    /// At RF=3 the second hot mirror may spend more CPU compressing its pages.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub compress_third_replica: bool,
    #[serde(default = "default_tiering_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub data_shards: u8,
    #[serde(default)]
    pub parity_shards: u8,
    #[serde(default)]
    pub seal_interval_ms: u64,
    #[serde(default = "default_tiering_min_rows")]
    pub min_rows: u64,
    #[serde(default)]
    pub retain_archives_max: u32,
    #[serde(default)]
    pub auto_split_rows: u64,
}

impl WireTieringPolicy {
    pub fn validate(&self) -> Result<(), String> {
        if self.collection.trim().is_empty() {
            return Err("tiering policy requires a non-empty `collection`".to_string());
        }
        if self.replication_factor == Some(0) {
            return Err("replication_factor must include at least the owner".to_string());
        }
        if self.compress_third_replica && self.replication_factor != Some(3) {
            return Err("compress_third_replica requires replication_factor 3".to_string());
        }
        if self.seal_interval_ms > 0 || self.data_shards > 0 || self.parity_shards > 0 {
            let total = usize::from(self.data_shards) + usize::from(self.parity_shards);
            if self.data_shards == 0 || self.parity_shards == 0 || total > 255 {
                return Err(format!(
                    "invalid Reed-Solomon scheme {}+{} in tiering policy (require k >= 1, m >= 1, k+m <= 255)",
                    self.data_shards, self.parity_shards
                ));
            }
        }
        Ok(())
    }
}

/// Versioned control-plane payload persisted inside
/// `DurableControlPlaneKind::OwnershipTransition`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ClusterCatalogEvent {
    EstablishCollection {
        collection: String,
        shard_column: String,
        shard_key_mode: String,
        ranges: Vec<WireRangeOwnership>,
        #[serde(default)]
        time_bucket_ns: Option<u64>,
    },
    UpdateRange {
        range: WireRangeOwnership,
    },
    /// Atomic multi-range failover promotion emitted when an unreachable owner
    /// loses all its ranges in a single control-plane proposal + `fsync`.
    FailoverRanges {
        ranges: Vec<WireRangeOwnership>,
    },
    RegisterPeers {
        peers: Vec<ClusterPeerInfo>,
    },
    JoinMember {
        peer: ClusterPeerInfo,
    },
    SplitRange {
        retained: WireRangeOwnership,
        moved: WireRangeOwnership,
    },
    RegisterArchive {
        manifest: WireRangeArchiveManifest,
    },
    RemoveArchive {
        archive_id: String,
    },
    SetTieringPolicy {
        policy: WireTieringPolicy,
    },
}

// A displaced owner may be the sole candidate to fill its former range.
type Evictions = BTreeMap<(String, u64), (WireRangeOwnership, bool)>;
type RangeMirrors = Mutex<HashMap<(String, u64), Arc<RangeMirror>>>;

enum SnapshotInstall {
    Idle,
    /// The base may be partially evicted or applied. Only a fresh reset is safe.
    NeedsReset,
    Receiving {
        watermark: u64,
        rows: u64,
        owner: String,
        bounds: (u16, u16),
        receipts: Vec<blake3::Hash>,
        next: usize,
    },
}

struct RangeMirrorState {
    applier: LogicalChangeApplier,
    /// Reorder buffer for pipelined concurrent range writes so out-of-order
    /// HTTP/2 arrival drains sequentially into `LogicalChangeApplier::apply_fenced`.
    pending: BTreeMap<u64, ChangeRecord>,
    snapshot: SnapshotInstall,
    /// Small, already applied suffix available if this mirror becomes owner.
    applied_tail: VecDeque<ChangeRecord>,
    /// Only a fenced returning holder with no interrupted install may resume.
    resume_epoch: Option<u64>,
    // The only older cursor eligible for a position proof is one we
    // witnessed remaining a mirror across this exact failover.
    resume_predecessor: Option<u64>,
    last_epoch: u64,
    last_term: u64,
}

impl RangeMirrorState {
    fn remember_applied(&mut self, records: Vec<ChangeRecord>, req: &ClusterRangeBatchRequest) {
        self.remember_applied_for(records, &req.collection, req.range_id, req.ownership_epoch);
    }

    fn remember_applied_for(
        &mut self,
        records: Vec<ChangeRecord>,
        collection: &str,
        range_id: u64,
        ownership_epoch: u64,
    ) {
        // Move the decoded rows, never retain pending writes or an unbounded payload.
        // Larger gaps and complex payloads still use the existing snapshot repair.
        const KEEP: usize = 16;
        let skip = records.len().saturating_sub(KEEP);
        for rec in records.into_iter().skip(skip) {
            if rec.collection != collection
                || rec.range_id != Some(range_id)
                || rec.ownership_epoch != Some(ownership_epoch)
                || rec.entity_bytes.as_ref().map_or(0, Vec::capacity)
                    + rec.collection.capacity()
                    + rec.entity_kind.capacity()
                    > 4096
                || rec
                    .metadata
                    .as_ref()
                    .is_some_and(|m| !m.as_object().is_some_and(|o| o.is_empty()))
                || rec.old_key.is_some()
                || rec.publication.is_some()
                || rec.refresh_records.is_some()
            {
                self.applied_tail.clear();
                continue;
            }
            if self.applied_tail.len() == KEEP {
                self.applied_tail.pop_front();
            }
            self.applied_tail.push_back(rec);
        }
    }

    // While we own the range, our own durable writes do not pass through
    // apply_fenced_batch. Keep its cursor contiguous across the next demotion.
    fn record_owner_batch(
        &mut self,
        term: u64,
        epoch: u64,
        last_lsn: u64,
        count: usize,
    ) -> VecDeque<ChangeRecord> {
        if term < self.last_term
            || epoch < self.last_epoch
            || self.applier.last_applied_lsn().checked_add(count as u64) != Some(last_lsn)
        {
            return VecDeque::new();
        }
        let mut tail = std::mem::take(&mut self.applied_tail);
        if self.last_epoch.checked_add(1) != Some(epoch)
            || tail.back().map(|r| r.lsn) != Some(self.applier.last_applied_lsn())
        {
            tail.clear();
        }
        if epoch > self.last_epoch {
            self.pending.clear();
        }
        self.applier.set_snapshot_watermark(term, last_lsn);
        self.last_epoch = epoch;
        self.last_term = term;
        tail
    }

    fn new() -> Self {
        Self {
            applier: LogicalChangeApplier::new(0),
            pending: BTreeMap::new(),
            snapshot: SnapshotInstall::Idle,
            applied_tail: VecDeque::new(),
            resume_epoch: None,
            resume_predecessor: None,
            last_epoch: 0,
            last_term: 0,
        }
    }
}

struct RangeMirror {
    state: Mutex<RangeMirrorState>,
    applied_cv: Condvar,
    waiting_for_base: AtomicU64,
}

impl RangeMirror {
    fn new() -> Self {
        Self {
            state: Mutex::new(RangeMirrorState::new()),
            applied_cv: Condvar::new(),
            waiting_for_base: AtomicU64::new(0),
        }
    }
}

/// Completion verdict returned from a per-`(collection, range_id, peer_addr)`
/// ordered coalescing mirror shipper to synchronous (`QUORUM`/`AckN`/`RemoteWal`)
/// writers waiting on their batch.
#[derive(Debug, Clone)]
enum MirrorShipOutcome {
    Accepted,
    Fenced(String),
    Failed(String),
}

/// Poll the small set of replica replies in the writer's task. The ordered
/// shippers own the RPCs, so reaching quorum never cancels replication.
async fn wait_for_mirror_acks(
    mut waiters: Vec<tokio::sync::oneshot::Receiver<MirrorShipOutcome>>,
    needed: usize,
    timeout: Duration,
    mut on_failure: impl FnMut(String),
) -> (usize, Option<String>) {
    use std::task::Poll;

    let mut acks = 0;
    let mut fence = None;
    let mut uncertain = false;
    let replies = std::future::poll_fn(|cx| {
        waiters.retain_mut(|rx| {
            if acks >= needed {
                return false;
            }
            match std::pin::Pin::new(rx).poll(cx) {
                Poll::Pending => return true,
                Poll::Ready(Err(_)) => uncertain = true,
                Poll::Ready(Ok(MirrorShipOutcome::Accepted)) => acks += 1,
                Poll::Ready(Ok(MirrorShipOutcome::Fenced(msg))) => fence = Some(msg),
                Poll::Ready(Ok(MirrorShipOutcome::Failed(err))) => {
                    uncertain = true;
                    on_failure(err);
                }
            }
            false
        });
        if acks >= needed || waiters.is_empty() {
            // A lost reply is not proof of rejection. A fence from another
            // mirror must not authorize rollback of a possibly durable row.
            Poll::Ready((
                acks,
                if uncertain && acks == 0 {
                    None
                } else {
                    fence.take()
                },
            ))
        } else {
            Poll::Pending
        }
    });
    // A slow mirror can still apply this LSN after the writer stops waiting.
    // An outstanding reply makes the result uncertain, even if another
    // mirror fenced. Never roll back a possibly replicated insert here.
    match tokio::time::timeout(timeout, replies).await {
        Ok(result) => result,
        Err(_) => {
            on_failure("mirror acknowledgement timeout".into());
            (acks, None)
        }
    }
}

/// One ordered batch queued for hot-mirror shipping (used by BOTH synchronous
/// `QUORUM`/`AckN`/`RemoteWal` via `ack_tx = Some(..)` and asynchronous
/// `CommitPolicy::Local` via `ack_tx = None`).
struct MirrorShipItem {
    collection: String,
    range_id: u64,
    term: u64,
    ownership_epoch: u64,
    record_count: u32,
    /// Pre-encoded binary `ChangeRecord` fragments shared across all `RF - 1`
    /// hot-mirror replicas via `Arc` (zero per-replica cloning, zero JSON/hex).
    encoded_fragments: Arc<Vec<u8>>,
    /// Number of hot-mirror peers receiving this exact `Arc` fragment (e.g. 2 for RF=3).
    expected_peers: u8,
    ack_tx: Option<tokio::sync::oneshot::Sender<MirrorShipOutcome>>,
}

/// Maximum uncompressed batch length eligible for per-worker Zstd L1 context
/// reuse, bounded gather scratch, and cross-mirror identical-batch sharing.
/// Batches below `DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD` (4 KiB) bypass
/// compression directly; batches above 1 MiB fall back to
/// `frame_change_record_fragments` so rare mega-batches never bloat per-worker
/// C or Rust memory.
const MAX_REUSED_ZSTD_BATCH_BYTES: usize = 1024 * 1024;
/// Upper cap on retained multi-fragment gather scratch capacity per active
/// mirror shipper worker (256 KiB). Larger eligible batches release the
/// oversized scratch immediately after framing.
const MAX_RETAINED_MIRROR_SCRATCH_BYTES: usize = 256 * 1024;
/// Upper cap on retained libzstd `ZSTD_CCtx` size per active mirror shipper
/// worker (512 KiB). If a wide batch expands libzstd's internal tables beyond
/// this bound, the context is dropped so the next regular batch allocates a
/// compact context.
const MAX_RETAINED_ZSTD_CTX_BYTES: usize = 512 * 1024;
/// Idle interval after which an active mirror shipper drops its retained Zstd
/// context and raw gather scratch so small-memory devices stay lean at rest.
const MIRROR_ENCODER_IDLE_RELEASE: Duration = Duration::from_secs(30);

/// Number of range-hashed buckets and ways per bucket for bounded cross-mirror
/// identical-batch frame sharing (32 * 4 = 128 fixed slots, strictly capped by
/// `MIRROR_SHARE_CACHE_MAX_BYTES`).
const MIRROR_SHARE_BUCKETS: usize = 32;
const MIRROR_SHARE_WAYS: usize = 4;
const MIRROR_SHARE_SLOTS: usize = MIRROR_SHARE_BUCKETS * MIRROR_SHARE_WAYS;
/// Total retained bytes (encoded output + pinned raw fragment payload bytes)
/// allowed across all live slots in `MirrorFrameShareCache` (2 MiB).
const MIRROR_SHARE_CACHE_MAX_BYTES: usize = 2 * 1024 * 1024;
/// Upper bound a mirror shipper may await a peer's local in-flight CPU framing
/// of an identical ordered pinned-`Arc` batch before falling back immediately
/// to independent local encoding (zero network I/O, zero waiting on slow peers).
const MIRROR_SHARE_INFLIGHT_WAIT_CAP: Duration = Duration::from_millis(2);

/// Snapshot of cluster hot-mirror binary framing, Zstd L1 context reuse, and
/// identical-ordered-`Arc`-pin peer sharing telemetry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MirrorFrameMetricsSnapshot {
    pub frames_total: u64,
    pub tiny_bypass_total: u64,
    pub oversize_fallback_total: u64,
    pub single_frag_borrowed_total: u64,
    pub zstd_ctx_creations_total: u64,
    pub zstd_ctx_reused_total: u64,
    pub zstd_ctx_evictions_total: u64,
    pub scratch_evictions_total: u64,
    pub share_candidates_total: u64,
    pub share_exact_overlap_hits_total: u64,
    pub share_misses_total: u64,
    pub share_divergent_mismatches_total: u64,
    pub share_evictions_total: u64,
}

#[derive(Default)]
struct MirrorFrameMetrics {
    frames_total: AtomicU64,
    tiny_bypass_total: AtomicU64,
    oversize_fallback_total: AtomicU64,
    single_frag_borrowed_total: AtomicU64,
    zstd_ctx_creations_total: AtomicU64,
    zstd_ctx_reused_total: AtomicU64,
    zstd_ctx_evictions_total: AtomicU64,
    scratch_evictions_total: AtomicU64,
    share_candidates_total: AtomicU64,
    share_exact_overlap_hits_total: AtomicU64,
    share_misses_total: AtomicU64,
    share_divergent_mismatches_total: AtomicU64,
    share_evictions_total: AtomicU64,
}

impl MirrorFrameMetrics {
    fn snapshot(&self) -> MirrorFrameMetricsSnapshot {
        MirrorFrameMetricsSnapshot {
            frames_total: self.frames_total.load(Ordering::Relaxed),
            tiny_bypass_total: self.tiny_bypass_total.load(Ordering::Relaxed),
            oversize_fallback_total: self.oversize_fallback_total.load(Ordering::Relaxed),
            single_frag_borrowed_total: self.single_frag_borrowed_total.load(Ordering::Relaxed),
            zstd_ctx_creations_total: self.zstd_ctx_creations_total.load(Ordering::Relaxed),
            zstd_ctx_reused_total: self.zstd_ctx_reused_total.load(Ordering::Relaxed),
            zstd_ctx_evictions_total: self.zstd_ctx_evictions_total.load(Ordering::Relaxed),
            scratch_evictions_total: self.scratch_evictions_total.load(Ordering::Relaxed),
            share_candidates_total: self.share_candidates_total.load(Ordering::Relaxed),
            share_exact_overlap_hits_total: self
                .share_exact_overlap_hits_total
                .load(Ordering::Relaxed),
            share_misses_total: self.share_misses_total.load(Ordering::Relaxed),
            share_divergent_mismatches_total: self
                .share_divergent_mismatches_total
                .load(Ordering::Relaxed),
            share_evictions_total: self.share_evictions_total.load(Ordering::Relaxed),
        }
    }
}

/// Per-active-worker bounded binary frame encoder (`B-63`).
///
/// Owned exclusively by a single mirror shipper task so compression state has
/// zero cross-peer contention and is freed immediately on idle or shutdown.
#[derive(Default)]
struct MirrorFrameEncoder {
    zstd: Option<zstd::bulk::Compressor<'static>>,
    raw_scratch: Vec<u8>,
}

impl MirrorFrameEncoder {
    fn has_retained_state(&self) -> bool {
        self.zstd.is_some() || self.raw_scratch.capacity() > 0
    }

    fn release_idle_buffers(&mut self) {
        self.zstd = None;
        self.raw_scratch = Vec::new();
    }

    fn encode_batch(
        &mut self,
        record_count: u32,
        fragments: &[Arc<Vec<u8>>],
        raw_len: usize,
        metrics: &MirrorFrameMetrics,
    ) -> Vec<u8> {
        if raw_len < DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD {
            metrics.tiny_bypass_total.fetch_add(1, Ordering::Relaxed);
            let mut out = Vec::with_capacity(10 + raw_len);
            out.extend_from_slice(&CHANGE_BATCH_MAGIC);
            out.push(CHANGE_BATCH_VERSION);
            out.push(CHANGE_BATCH_CODEC_RAW);
            out.extend_from_slice(&record_count.to_le_bytes());
            for frag in fragments {
                out.extend_from_slice(frag);
            }
            return out;
        }
        if raw_len > MAX_REUSED_ZSTD_BATCH_BYTES {
            metrics
                .oversize_fallback_total
                .fetch_add(1, Ordering::Relaxed);
            let slices: Vec<&[u8]> = fragments.iter().map(|f| f.as_slice()).collect();
            return frame_change_record_fragments(
                record_count,
                &slices,
                DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
            );
        }

        let input: &[u8] = if fragments.len() == 1 {
            metrics
                .single_frag_borrowed_total
                .fetch_add(1, Ordering::Relaxed);
            fragments[0].as_slice()
        } else {
            self.raw_scratch.clear();
            if self.raw_scratch.capacity() < raw_len {
                self.raw_scratch.reserve(raw_len);
            }
            for frag in fragments {
                self.raw_scratch.extend_from_slice(frag);
            }
            self.raw_scratch.as_slice()
        };

        if self.zstd.is_none() {
            if let Ok(compressor) = zstd::bulk::Compressor::new(1) {
                self.zstd = Some(compressor);
                metrics
                    .zstd_ctx_creations_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        } else {
            metrics
                .zstd_ctx_reused_total
                .fetch_add(1, Ordering::Relaxed);
        }

        let compressed = self.zstd.as_mut().and_then(|c| c.compress(input).ok());
        let out = match compressed {
            Some(ref z) if z.len() + 4 < raw_len - (raw_len / 7) => {
                let mut out = Vec::with_capacity(14 + z.len());
                out.extend_from_slice(&CHANGE_BATCH_MAGIC);
                out.push(CHANGE_BATCH_VERSION);
                out.push(CHANGE_BATCH_CODEC_ZSTD);
                out.extend_from_slice(&record_count.to_le_bytes());
                out.extend_from_slice(&(raw_len as u32).to_le_bytes());
                out.extend_from_slice(z);
                out
            }
            _ => {
                let mut out = Vec::with_capacity(10 + raw_len);
                out.extend_from_slice(&CHANGE_BATCH_MAGIC);
                out.push(CHANGE_BATCH_VERSION);
                out.push(CHANGE_BATCH_CODEC_RAW);
                out.extend_from_slice(&record_count.to_le_bytes());
                out.extend_from_slice(input);
                out
            }
        };

        // Strictly bound retained worker memory after large bursts.
        self.raw_scratch.clear();
        if self.raw_scratch.capacity() > MAX_RETAINED_MIRROR_SCRATCH_BYTES {
            self.raw_scratch = Vec::new();
            metrics
                .scratch_evictions_total
                .fetch_add(1, Ordering::Relaxed);
        }
        if let Some(c) = self.zstd.as_mut() {
            if c.context_mut().sizeof() > MAX_RETAINED_ZSTD_CTX_BYTES {
                self.zstd = None;
                metrics
                    .zstd_ctx_evictions_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }

        out
    }
}

struct MirrorFrameShareKey<'a> {
    collection: &'a str,
    range_id: u64,
    term: u64,
    ownership_epoch: u64,
    total_records: u32,
    fragments: &'a [Arc<Vec<u8>>],
}

#[inline]
fn mirror_fnv1a_bytes(mut h: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01B3);
    }
    h
}

#[inline]
fn mirror_fnv1a_u64(h: u64, v: u64) -> u64 {
    mirror_fnv1a_bytes(h, &v.to_le_bytes())
}

fn mirror_fnv1a_str(s: &str) -> u64 {
    mirror_fnv1a_bytes(0xcbf2_9ce4_8422_2325, s.as_bytes())
}

fn mirror_range_bucket(collection: &str, range_id: u64) -> usize {
    let h = mirror_fnv1a_u64(mirror_fnv1a_str(collection), range_id);
    ((h ^ (h >> 32)) as usize) % MIRROR_SHARE_BUCKETS
}

fn mirror_share_key_hash(key: &MirrorFrameShareKey<'_>) -> u64 {
    let mut h = mirror_fnv1a_str(key.collection);
    h = mirror_fnv1a_u64(h, key.range_id);
    h = mirror_fnv1a_u64(h, key.term);
    h = mirror_fnv1a_u64(h, key.ownership_epoch);
    h = mirror_fnv1a_u64(h, key.total_records as u64);
    h = mirror_fnv1a_u64(h, key.fragments.len() as u64);
    for frag in key.fragments {
        h = mirror_fnv1a_u64(h, Arc::as_ptr(frag) as usize as u64);
    }
    h
}

enum SharedMirrorFrameState {
    InFlight {
        tx: tokio::sync::watch::Sender<Option<Arc<Vec<u8>>>>,
        claimed_waiters: u8,
    },
    Ready {
        encoded: Vec<u8>,
        remaining_uses: u8,
    },
}

struct SharedMirrorFrameEntry {
    key_hash: u64,
    collection: String,
    range_id: u64,
    term: u64,
    ownership_epoch: u64,
    total_records: u32,
    /// Pinned strong `Arc` handles guaranteeing allocator ABA-freedom while
    /// this cache entry exists.
    fragments: Vec<Arc<Vec<u8>>>,
    raw_len: usize,
    accounted_bytes: usize,
    expected_consumers: u8,
    publisher_peer_hash: u64,
    inserted_seq: u64,
    state: SharedMirrorFrameState,
}

impl SharedMirrorFrameEntry {
    fn matches(&self, key: &MirrorFrameShareKey<'_>) -> bool {
        self.range_id == key.range_id
            && self.term == key.term
            && self.ownership_epoch == key.ownership_epoch
            && self.total_records == key.total_records
            && self.collection == key.collection
            && self.fragments.len() == key.fragments.len()
            && self
                .fragments
                .iter()
                .zip(key.fragments.iter())
                .all(|(a, b)| Arc::ptr_eq(a, b))
    }
}

struct MirrorFrameShareCacheInner {
    slots: Box<[Option<SharedMirrorFrameEntry>; MIRROR_SHARE_SLOTS]>,
    total_accounted_bytes: usize,
    next_seq: u64,
}

impl Default for MirrorFrameShareCacheInner {
    fn default() -> Self {
        let vec: Vec<Option<SharedMirrorFrameEntry>> =
            (0..MIRROR_SHARE_SLOTS).map(|_| None).collect();
        let slots: Box<[Option<SharedMirrorFrameEntry>; MIRROR_SHARE_SLOTS]> = vec
            .into_boxed_slice()
            .try_into()
            .ok()
            .expect("fixed mirror share cache slot count");
        Self {
            slots,
            total_accounted_bytes: 0,
            next_seq: 0,
        }
    }
}

struct MirrorShareClaim<'a> {
    cache: &'a MirrorFrameShareCache,
    slot_idx: usize,
    claim_seq: u64,
    completed: bool,
}

impl<'a> MirrorShareClaim<'a> {
    fn finish(mut self, encoded: &[u8]) {
        self.completed = true;
        self.cache
            .complete_claim(self.slot_idx, self.claim_seq, encoded);
    }
}

impl Drop for MirrorShareClaim<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.cache.abort_claim(self.slot_idx, self.claim_seq);
        }
    }
}

enum ShareProbe<'a> {
    Hit(Vec<u8>),
    WaitInFlight(tokio::sync::watch::Receiver<Option<Arc<Vec<u8>>>>),
    Claimed(MirrorShareClaim<'a>),
    Skip,
}

/// Non-blocking bounded cache for sharing framed `RDCB` payloads across
/// hot-mirror peers ONLY when two peers drain an identical ordered batch
/// (exact collection, range, term, ownership epoch, record count, and ordered
/// pinned `Arc` fragments).
///
/// Hard invariants:
/// - The first peer NEVER waits for slower/dead peers to arrive or drain.
/// - Co-arriving peers on the exact same local CPU compression may subscribe
///   for up to `MIRROR_SHARE_INFLIGHT_WAIT_CAP` (2 ms) and fall back cleanly
///   to independent local encoding on abort, eviction, or timeout.
/// - Never shares sequence numbers, ACKs, backpressure permits, or fences.
/// - Evicts immediately once the final peer consumes an entry, and caps total
///   retained bytes (`encoded + pinned raw fragments`) strictly at 2 MiB.
struct MirrorFrameShareCache {
    inner: Mutex<MirrorFrameShareCacheInner>,
    metrics: MirrorFrameMetrics,
}

impl MirrorFrameShareCache {
    fn new() -> Self {
        Self {
            inner: Mutex::new(MirrorFrameShareCacheInner::default()),
            metrics: MirrorFrameMetrics::default(),
        }
    }

    fn clear(&self) {
        let mut inner = self.inner.lock();
        for slot in inner.slots.iter_mut() {
            *slot = None;
        }
        inner.total_accounted_bytes = 0;
    }

    fn metrics_snapshot(&self) -> MirrorFrameMetricsSnapshot {
        self.metrics.snapshot()
    }

    fn evict_for_budget(
        inner: &mut MirrorFrameShareCacheInner,
        needed_bytes: usize,
        protected_idx: Option<usize>,
        metrics: &MirrorFrameMetrics,
    ) {
        while inner.total_accounted_bytes.saturating_add(needed_bytes)
            > MIRROR_SHARE_CACHE_MAX_BYTES
        {
            // Prefer evicting oldest Ready entry before evicting any InFlight claim.
            let oldest_ready = inner
                .slots
                .iter()
                .enumerate()
                .filter(|(i, _)| Some(*i) != protected_idx)
                .filter_map(|(i, s)| match s.as_ref() {
                    Some(e) if matches!(e.state, SharedMirrorFrameState::Ready { .. }) => {
                        Some((i, e.inserted_seq))
                    }
                    _ => None,
                })
                .min_by_key(|&(_, seq)| seq)
                .map(|(i, _)| i);
            let victim = oldest_ready.or_else(|| {
                inner
                    .slots
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| Some(*i) != protected_idx)
                    .filter_map(|(i, s)| s.as_ref().map(|e| (i, e.inserted_seq)))
                    .min_by_key(|&(_, seq)| seq)
                    .map(|(i, _)| i)
            });
            let Some(evict_idx) = victim else {
                break;
            };
            if let Some(evicted) = inner.slots[evict_idx].take() {
                inner.total_accounted_bytes = inner
                    .total_accounted_bytes
                    .saturating_sub(evicted.accounted_bytes);
                metrics
                    .share_evictions_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn probe_or_claim<'a>(
        &'a self,
        key: &MirrorFrameShareKey<'_>,
        key_hash: u64,
        peer_hash: u64,
        raw_len: usize,
        expected_peers: u8,
    ) -> ShareProbe<'a> {
        let expected_consumers = expected_peers.saturating_sub(1);
        if expected_consumers == 0 || raw_len > MIRROR_SHARE_CACHE_MAX_BYTES {
            return ShareProbe::Skip;
        }
        let bucket = mirror_range_bucket(key.collection, key.range_id);
        let base = bucket * MIRROR_SHARE_WAYS;
        let mut inner = self.inner.lock();
        let mut divergent_same_range = false;

        for idx in base..base + MIRROR_SHARE_WAYS {
            if let Some(entry) = inner.slots[idx].as_mut() {
                if entry.key_hash == key_hash && entry.matches(key) {
                    if entry.publisher_peer_hash == peer_hash {
                        continue;
                    }
                    match &mut entry.state {
                        SharedMirrorFrameState::Ready {
                            encoded,
                            remaining_uses,
                        } => {
                            if *remaining_uses <= 1 {
                                let entry = inner.slots[idx].take().expect("slot present");
                                inner.total_accounted_bytes = inner
                                    .total_accounted_bytes
                                    .saturating_sub(entry.accounted_bytes);
                                self.metrics
                                    .share_exact_overlap_hits_total
                                    .fetch_add(1, Ordering::Relaxed);
                                let SharedMirrorFrameState::Ready { encoded, .. } = entry.state
                                else {
                                    unreachable!();
                                };
                                return ShareProbe::Hit(encoded);
                            }
                            *remaining_uses -= 1;
                            let out = encoded.clone();
                            self.metrics
                                .share_exact_overlap_hits_total
                                .fetch_add(1, Ordering::Relaxed);
                            return ShareProbe::Hit(out);
                        }
                        SharedMirrorFrameState::InFlight {
                            tx,
                            claimed_waiters,
                        } => {
                            if *claimed_waiters < entry.expected_consumers {
                                *claimed_waiters += 1;
                                return ShareProbe::WaitInFlight(tx.subscribe());
                            }
                            return ShareProbe::Skip;
                        }
                    }
                } else if entry.range_id == key.range_id && entry.collection == key.collection {
                    divergent_same_range = true;
                }
            }
        }

        self.metrics
            .share_misses_total
            .fetch_add(1, Ordering::Relaxed);
        if divergent_same_range {
            self.metrics
                .share_divergent_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }

        // First peer: publish an InFlight claim immediately so any co-arriving
        // mirror peer on the exact same batch can reuse our CPU compression.
        Self::evict_for_budget(&mut inner, raw_len, None, &self.metrics);

        let mut target_idx = None;
        let mut oldest_ready = (usize::MAX, u64::MAX);
        let mut oldest_any = (base, u64::MAX);
        for idx in base..base + MIRROR_SHARE_WAYS {
            match inner.slots[idx].as_ref() {
                None => {
                    target_idx = Some(idx);
                    break;
                }
                Some(entry) => {
                    if matches!(entry.state, SharedMirrorFrameState::Ready { .. })
                        && entry.inserted_seq < oldest_ready.1
                    {
                        oldest_ready = (idx, entry.inserted_seq);
                    }
                    if entry.inserted_seq < oldest_any.1 {
                        oldest_any = (idx, entry.inserted_seq);
                    }
                }
            }
        }
        let target_idx = match target_idx {
            Some(idx) => idx,
            None => {
                let evict_idx = if oldest_ready.0 != usize::MAX {
                    oldest_ready.0
                } else {
                    oldest_any.0
                };
                if let Some(evicted) = inner.slots[evict_idx].take() {
                    inner.total_accounted_bytes = inner
                        .total_accounted_bytes
                        .saturating_sub(evicted.accounted_bytes);
                    self.metrics
                        .share_evictions_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                evict_idx
            }
        };

        inner.next_seq = inner.next_seq.wrapping_add(1);
        let claim_seq = inner.next_seq;
        let (tx, _rx) = tokio::sync::watch::channel(None);
        inner.total_accounted_bytes = inner.total_accounted_bytes.saturating_add(raw_len);
        inner.slots[target_idx] = Some(SharedMirrorFrameEntry {
            key_hash,
            collection: key.collection.to_string(),
            range_id: key.range_id,
            term: key.term,
            ownership_epoch: key.ownership_epoch,
            total_records: key.total_records,
            fragments: key.fragments.to_vec(),
            raw_len,
            accounted_bytes: raw_len,
            expected_consumers,
            publisher_peer_hash: peer_hash,
            inserted_seq: claim_seq,
            state: SharedMirrorFrameState::InFlight {
                tx,
                claimed_waiters: 0,
            },
        });

        ShareProbe::Claimed(MirrorShareClaim {
            cache: self,
            slot_idx: target_idx,
            claim_seq,
            completed: false,
        })
    }

    fn complete_claim(&self, slot_idx: usize, claim_seq: u64, encoded: &[u8]) {
        let mut inner = self.inner.lock();
        let Some(entry) = inner.slots[slot_idx].as_ref() else {
            return;
        };
        if entry.inserted_seq != claim_seq {
            return;
        }
        let Some(mut entry) = inner.slots[slot_idx].take() else {
            return;
        };
        inner.total_accounted_bytes = inner
            .total_accounted_bytes
            .saturating_sub(entry.accounted_bytes);

        let SharedMirrorFrameState::InFlight {
            tx,
            claimed_waiters,
        } = entry.state
        else {
            return;
        };

        if claimed_waiters > 0 {
            let _ = tx.send(Some(Arc::new(encoded.to_vec())));
        }

        let leftover = entry.expected_consumers.saturating_sub(claimed_waiters);
        if leftover == 0 {
            // All expected peers already subscribed; unpin Arcs immediately.
            return;
        }

        let new_accounted = entry.raw_len.saturating_add(encoded.len());
        if new_accounted > MIRROR_SHARE_CACHE_MAX_BYTES {
            return;
        }
        Self::evict_for_budget(&mut inner, new_accounted, Some(slot_idx), &self.metrics);
        entry.accounted_bytes = new_accounted;
        entry.state = SharedMirrorFrameState::Ready {
            encoded: encoded.to_vec(),
            remaining_uses: leftover,
        };
        inner.total_accounted_bytes = inner.total_accounted_bytes.saturating_add(new_accounted);
        inner.slots[slot_idx] = Some(entry);
    }

    fn abort_claim(&self, slot_idx: usize, claim_seq: u64) {
        let mut inner = self.inner.lock();
        let matches = inner.slots[slot_idx]
            .as_ref()
            .is_some_and(|e| e.inserted_seq == claim_seq);
        if matches {
            if let Some(evicted) = inner.slots[slot_idx].take() {
                inner.total_accounted_bytes = inner
                    .total_accounted_bytes
                    .saturating_sub(evicted.accounted_bytes);
            }
        }
    }
}

async fn frame_mirror_batch_parts_async(
    key: &MirrorFrameShareKey<'_>,
    expected_peers: u8,
    encoder: &mut MirrorFrameEncoder,
    share_cache: &MirrorFrameShareCache,
    peer_hash: u64,
) -> Vec<u8> {
    share_cache
        .metrics
        .frames_total
        .fetch_add(1, Ordering::Relaxed);
    let raw_len: usize = key.fragments.iter().map(|f| f.len()).sum();
    let eligible_for_share = expected_peers >= 2
        && (DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD..=MAX_REUSED_ZSTD_BATCH_BYTES)
            .contains(&raw_len);
    if eligible_for_share {
        share_cache
            .metrics
            .share_candidates_total
            .fetch_add(1, Ordering::Relaxed);
        let key_hash = mirror_share_key_hash(key);
        match share_cache.probe_or_claim(key, key_hash, peer_hash, raw_len, expected_peers) {
            ShareProbe::Hit(shared) => return shared,
            ShareProbe::WaitInFlight(mut rx) => {
                let shared = {
                    let already = rx.borrow().clone();
                    if let Some(bytes) = already {
                        Some(bytes)
                    } else {
                        match tokio::time::timeout(MIRROR_SHARE_INFLIGHT_WAIT_CAP, rx.changed())
                            .await
                        {
                            Ok(Ok(())) | Ok(Err(_)) => rx.borrow().clone(),
                            Err(_) => None,
                        }
                    }
                };
                if let Some(bytes) = shared {
                    share_cache
                        .metrics
                        .share_exact_overlap_hits_total
                        .fetch_add(1, Ordering::Relaxed);
                    return (*bytes).clone();
                }
                share_cache
                    .metrics
                    .share_misses_total
                    .fetch_add(1, Ordering::Relaxed);
                return encoder.encode_batch(
                    key.total_records,
                    key.fragments,
                    raw_len,
                    &share_cache.metrics,
                );
            }
            ShareProbe::Claimed(claim) => {
                let binary = encoder.encode_batch(
                    key.total_records,
                    key.fragments,
                    raw_len,
                    &share_cache.metrics,
                );
                claim.finish(&binary);
                return binary;
            }
            ShareProbe::Skip => {}
        }
    }
    encoder.encode_batch(
        key.total_records,
        key.fragments,
        raw_len,
        &share_cache.metrics,
    )
}

#[cfg(test)]
fn frame_mirror_batch_parts(
    key: &MirrorFrameShareKey<'_>,
    expected_peers: u8,
    encoder: &mut MirrorFrameEncoder,
    share_cache: &MirrorFrameShareCache,
    peer_hash: u64,
) -> Vec<u8> {
    share_cache
        .metrics
        .frames_total
        .fetch_add(1, Ordering::Relaxed);
    let raw_len: usize = key.fragments.iter().map(|f| f.len()).sum();
    let eligible_for_share = expected_peers >= 2
        && (DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD..=MAX_REUSED_ZSTD_BATCH_BYTES)
            .contains(&raw_len);
    if eligible_for_share {
        share_cache
            .metrics
            .share_candidates_total
            .fetch_add(1, Ordering::Relaxed);
        let key_hash = mirror_share_key_hash(key);
        match share_cache.probe_or_claim(key, key_hash, peer_hash, raw_len, expected_peers) {
            ShareProbe::Hit(shared) => return shared,
            ShareProbe::Claimed(claim) => {
                let binary = encoder.encode_batch(
                    key.total_records,
                    key.fragments,
                    raw_len,
                    &share_cache.metrics,
                );
                claim.finish(&binary);
                return binary;
            }
            ShareProbe::WaitInFlight(_) | ShareProbe::Skip => {}
        }
    }
    encoder.encode_batch(
        key.total_records,
        key.fragments,
        raw_len,
        &share_cache.metrics,
    )
}

/// Live multi-writer sharded cluster coordinator mounted on [`RedDBRuntime`] and
/// [`SupervisorNode`].
/// Upper bound on concurrent non-empty full-range snapshot chunk decodes and
/// storage applies on a single receiver node. Bounding concurrency keeps peak
/// RSS and WAL burst pressure predictable inside tight memory limits (e.g.
/// 2 GiB Docker/K3s containers) when many ranges stream during node join or
/// recovery, while leaving live replication batches and empty snapshots free.
const MAX_CONCURRENT_SNAPSHOT_APPLIES: usize = 2;

struct SnapshotApplyGate {
    active: Mutex<usize>,
    active_count: AtomicUsize,
    cv: Condvar,
    limit: AtomicUsize,
}

struct SnapshotApplyGuard<'a> {
    gate: &'a SnapshotApplyGate,
}

impl SnapshotApplyGate {
    fn new(limit: usize) -> Self {
        Self {
            active: Mutex::new(0),
            active_count: AtomicUsize::new(0),
            cv: Condvar::new(),
            limit: AtomicUsize::new(limit.max(1)),
        }
    }

    fn active_count(&self) -> usize {
        self.active_count.load(Ordering::Acquire)
    }

    fn set_limit(&self, limit: usize) {
        let clamped = limit.max(1);
        let prev = self.limit.swap(clamped, Ordering::AcqRel);
        if clamped > prev {
            // Wake any queued snapshot receivers that can now proceed under
            // the hardware-tuned concurrency budget.
            let _guard = self.active.lock();
            self.cv.notify_all();
        }
    }

    fn current_limit(&self) -> usize {
        self.limit.load(Ordering::Acquire)
    }

    fn acquire(&self, timeout: Duration) -> Option<SnapshotApplyGuard<'_>> {
        let deadline = Instant::now() + timeout;
        let mut active = self.active.lock();
        while *active >= self.limit.load(Ordering::Acquire) {
            if self.cv.wait_until(&mut active, deadline).timed_out()
                && *active >= self.limit.load(Ordering::Acquire)
            {
                return None;
            }
        }
        *active += 1;
        self.active_count.store(*active, Ordering::Release);
        Some(SnapshotApplyGuard { gate: self })
    }
}

impl Drop for SnapshotApplyGuard<'_> {
    fn drop(&mut self) {
        let mut active = self.gate.active.lock();
        *active = active.saturating_sub(1);
        self.gate.active_count.store(*active, Ordering::Release);
        self.gate.cv.notify_one();
    }
}

/// Live cluster readiness snapshot surfaced by `/health/ready` and
/// `/health/startup` (B-09) so orchestrators and load balancers wait until
/// catalog recovery, range awareness, quorum lease, and local range snapshot
/// installs are complete before routing traffic to a restarted node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterReadinessSnapshot {
    pub node_id: String,
    pub has_quorum_lease: bool,
    pub catalog_version: u64,
    pub applied_cp_index: u64,
    pub owned_ranges: usize,
    pub mirror_ranges: usize,
    pub incomplete_snapshot_installs: usize,
    pub data_complete: bool,
}

pub struct LiveClusterCoordinator {
    config: ClusterConfig,
    cluster_id: ClusterId,
    local_identity: NodeIdentity,
    supervisor: Arc<SupervisorNode>,
    runtime: OnceLock<RedDBRuntime>,
    tokio_handle: OnceLock<tokio::runtime::Handle>,
    catalog: Arc<RwLock<ShardOwnershipCatalog>>,
    shard_columns: RwLock<BTreeMap<String, String>>,
    /// For time-bucketed hypertables (no `space_column`), stores `chunk_interval_ns`
    /// so shard keys align to chunk boundaries `(ts_ns / interval) * interval`.
    hypertable_time_buckets: RwLock<BTreeMap<String, u64>>,
    /// Original DDL statements `(sql, shard_column)` for every cluster-created
    /// collection/hypertable/timeseries so online `join_member` nodes automatically
    /// receive schema definitions before backfill.
    known_ddl_sqls: RwLock<BTreeMap<String, (String, String)>>,
    peers: RwLock<BTreeMap<String, ClusterPeerInfo>>,
    failure_domains: FailureDomains,
    managed: managed::Reconciliation,
    routing_policy: RwLock<RoutingPolicy>,
    forward_coordinator: ForwardCoordinator,
    /// Last committed `FileControlPlaneLog` entry index materialized locally.
    applied_cp_index: AtomicU64,
    apply_cp_lock: Mutex<()>,
    catalog_applied: tokio::sync::Notify,
    active_writes: Arc<AtomicU64>,
    /// Per-range local write serialization lock (`(collection, range_id)`) so
    /// CDC delta capture and monotonic per-range LSN assignment never race on
    /// the same range while different ranges run 100% concurrently.
    range_write_locks: RwLock<HashMap<String, HashMap<u64, Arc<Mutex<RangeWriteState>>>>>,
    handoff_fences: Mutex<reddb_file::control_store::PendingRangeHandoffs>,
    /// Monotonic per-range LSN generator for ranges owned by this node.
    range_lsn_counters: Mutex<HashMap<String, HashMap<u64, u64>>>,
    /// Per-range hot-mirror applier + reorder buffer for inbound `ReplicateRangeBatch`.
    range_mirrors: Arc<RangeMirrors>,
    snapshot_installs: snapshot_installs::SnapshotInstalls,
    recovery_wal: Mutex<wal_recovery::RecoveryWal>,
    mirror_base: Mutex<Option<Arc<wal_recovery::MirrorBase>>>,
    paged_proof_scan: Mutex<()>,
    /// Persistent pipelined bidirectional hot-mirror streams keyed by `peer_addr`,
    /// multiplexed across all `(collection, range_id)` pairs owned by this node
    /// (`M-08`), shared by BOTH `QUORUM`/`AckN`/`RemoteWal` and `CommitPolicy::Local`.
    mirror_shippers: RwLock<HashMap<String, tokio::sync::mpsc::UnboundedSender<MirrorShipItem>>>,
    /// Bounded non-blocking cross-mirror cache sharing framed `RDCB` outputs
    /// when peers drain identical ordered pinned-`Arc` batches (`B-63`).
    mirror_frame_share_cache: Arc<MirrorFrameShareCache>,
    /// Per-range applied watermark `(term, applied_lsn, epoch)` on this node
    /// (both as owner and as hot-mirror replica) — reported in heartbeats for
    /// zero-RPO `plan_hot_mirror_failover`.
    range_watermarks: RwLock<HashMap<(String, u64), (u64, u64, u64)>>,
    /// Per-connection explicit transaction targets for cross-range write validation.
    txn_targets: Mutex<HashMap<u64, Vec<KeyTarget>>>,
    /// Guard preventing concurrent failover storms on the same dead peer.
    failover_in_progress: Mutex<BTreeSet<String>>,
    /// Do not promote from a cached heartbeat during a coordinator-initiated reset.
    active_backfills: Mutex<BTreeSet<(String, String, u64)>>,
    /// Guard preventing overlapping background self-healing reconciliation passes.
    reconcile_in_progress: AtomicBool,
    repair_cursor: AtomicU64,
    repair_slots: repair_slots::RepairSlots,
    blocked_mirror_writes: AtomicU64,
    blocked_batches: Mutex<HashMap<(String, u64), usize>>,
    /// Tracks when a live hot-mirror first fell behind its owner so transient
    /// in-flight writes never trigger unnecessary snapshot backfills while
    /// stalled/rejoined replicas are healed promptly.
    lag_first_seen: Mutex<HashMap<(String, String, u64), (Instant, u64)>>,
    /// Total rows evicted locally after this node left a range's replica set.
    evicted_range_rows_total: Arc<AtomicU64>,
    /// Serializes background unowned-range eviction tasks so multi-range
    /// rebalances do not saturate the blocking pool or spike RAM/WAL at once.
    background_eviction_lock: Arc<Mutex<()>>,
    /// Bounds concurrent inbound full-range snapshot chunk decodes/applies.
    snapshot_apply_gate: SnapshotApplyGate,
    /// Total range repairs/catch-ups completed by automatic self-healing.
    healed_ranges_total: AtomicU64,
    /// Replicated catalog of sealed cold-tier erasure-coded range archives keyed
    /// by `archive_id`.
    range_archives: RwLock<BTreeMap<String, WireRangeArchiveManifest>>,
    /// Replicated per-collection cold-tier archival & hot-range auto-split
    /// policies keyed by collection name.
    tiering_policies: RwLock<BTreeMap<String, WireTieringPolicy>>,
    /// Serialize policy changes with first placement on the control leader.
    placement_proposal: tokio::sync::Mutex<()>,
    rebalance_pass: tokio::sync::Mutex<()>,
    /// Monotonic sequence suffix for auto-sealed archive IDs.
    auto_seal_seq: AtomicU64,
    /// Total cold-tier erasure archives sealed automatically by policy.
    auto_sealed_archives_total: AtomicU64,
    /// Total hot ranges automatically split by policy.
    auto_splits_total: AtomicU64,
    /// Bounded double-buffered single-flight coalescer for hot-key cluster reads.
    read_coalescer: read_coalescer::SingleFlightReadCoalescer,
    booted_at: Instant,
    /// Per-coordinator `#[cfg(test)]` deterministic failure-simulation hook
    /// (`M-18`). Strictly isolated per test instance (never process-global) and
    /// compiled completely away in non-test builds.
    #[cfg(test)]
    sim_hook: Mutex<Option<Arc<deterministic_sim::CoordinatorSimHook>>>,
}

impl LiveClusterCoordinator {
    pub fn new(config: ClusterConfig, supervisor: Arc<SupervisorNode>) -> Arc<Self> {
        let cluster_id = ClusterId::new(&config.cluster_id)
            .unwrap_or_else(|_| ClusterId::new("reddb-cluster").expect("valid default cluster id"));
        let local_identity = node_identity_for_id(&config.node_id);
        let mut peer_map: BTreeMap<_, _> = config
            .peers
            .iter()
            .filter(|p| supervisor.is_voter(&p.node_id))
            .map(|p| (p.node_id.clone(), p.clone()))
            .collect();
        if supervisor.is_voter(&config.node_id) {
            peer_map.entry(config.node_id.clone()).or_insert_with(|| {
                ClusterPeerInfo::data(
                    config.node_id.clone(),
                    config.grpc_advertise_addr.clone(),
                    config.http_advertise_addr.clone(),
                    config.redwire_advertise_addr.clone(),
                )
            });
        }
        let forward_coordinator = ForwardCoordinator::new(config.routing_policy);
        let routing_policy = RwLock::new(config.routing_policy);

        let coord = Arc::new(Self {
            config,
            cluster_id,
            local_identity,
            supervisor: Arc::clone(&supervisor),
            runtime: OnceLock::new(),
            tokio_handle: OnceLock::new(),
            catalog: Arc::new(RwLock::new(ShardOwnershipCatalog::new())),
            shard_columns: RwLock::new(BTreeMap::new()),
            hypertable_time_buckets: RwLock::new(BTreeMap::new()),
            known_ddl_sqls: RwLock::new(BTreeMap::new()),
            peers: RwLock::new(peer_map),
            failure_domains: FailureDomains::from_env(),
            managed: managed::Reconciliation::default(),
            routing_policy,
            forward_coordinator,
            applied_cp_index: AtomicU64::new(0),
            apply_cp_lock: Mutex::new(()),
            catalog_applied: tokio::sync::Notify::new(),
            active_writes: Arc::new(AtomicU64::new(0)),
            range_write_locks: RwLock::new(HashMap::new()),
            handoff_fences: Mutex::default(),
            range_lsn_counters: Mutex::new(HashMap::new()),
            range_mirrors: Default::default(),
            snapshot_installs: Default::default(),
            recovery_wal: Default::default(),
            mirror_base: Default::default(),
            paged_proof_scan: Default::default(),
            mirror_shippers: RwLock::new(HashMap::new()),
            mirror_frame_share_cache: Arc::new(MirrorFrameShareCache::new()),
            range_watermarks: RwLock::new(HashMap::new()),
            txn_targets: Mutex::new(HashMap::new()),
            failover_in_progress: Mutex::new(BTreeSet::new()),
            active_backfills: Mutex::new(BTreeSet::new()),
            reconcile_in_progress: AtomicBool::new(false),
            repair_cursor: AtomicU64::new(0),
            repair_slots: Default::default(),
            blocked_mirror_writes: AtomicU64::new(0),
            blocked_batches: Mutex::default(),
            lag_first_seen: Mutex::new(HashMap::new()),
            evicted_range_rows_total: Arc::new(AtomicU64::new(0)),
            background_eviction_lock: Arc::new(Mutex::new(())),
            snapshot_apply_gate: SnapshotApplyGate::new(MAX_CONCURRENT_SNAPSHOT_APPLIES),
            healed_ranges_total: AtomicU64::new(0),
            range_archives: RwLock::new(BTreeMap::new()),
            tiering_policies: RwLock::new(BTreeMap::new()),
            placement_proposal: tokio::sync::Mutex::new(()),
            rebalance_pass: tokio::sync::Mutex::new(()),
            auto_seal_seq: AtomicU64::new(0),
            auto_sealed_archives_total: AtomicU64::new(0),
            auto_splits_total: AtomicU64::new(0),
            read_coalescer: read_coalescer::SingleFlightReadCoalescer::new(),
            booted_at: Instant::now(),
            #[cfg(test)]
            sim_hook: Mutex::new(None),
        });
        supervisor.attach_cluster_coordinator(&coord);
        coord
    }

    #[cfg(test)]
    pub(crate) fn install_sim_hook(
        &self,
        hook: Option<Arc<deterministic_sim::CoordinatorSimHook>>,
    ) {
        *self.sim_hook.lock() = hook;
    }

    #[cfg(test)]
    pub(crate) fn sim_arrive(
        &self,
        point: deterministic_sim::Point,
    ) -> deterministic_sim::Decision {
        let hook = self.sim_hook.lock().clone();
        match hook {
            Some(hook) => hook.arrive_inline(point),
            None => deterministic_sim::Decision::Continue,
        }
    }

    /// Snapshot this cluster member's live readiness state (B-09).
    pub fn readiness_snapshot(&self) -> ClusterReadinessSnapshot {
        let (catalog_version, owned_ranges, mirror_ranges) = {
            let catalog = self.catalog.read();
            let mut owned = 0usize;
            let mut mirrors = 0usize;
            for range in catalog.entries() {
                match range.role_of(&self.local_identity) {
                    RangeRole::Owner => owned += 1,
                    RangeRole::Replica => mirrors += 1,
                    _ => {}
                }
            }
            (
                catalog.topology_snapshot().version().value(),
                owned,
                mirrors,
            )
        };
        let incomplete_snapshot_installs = self.snapshot_installs.incomplete_count();
        ClusterReadinessSnapshot {
            node_id: self.config.node_id.clone(),
            has_quorum_lease: self.supervisor.has_valid_cluster_lease(),
            catalog_version,
            applied_cp_index: self.applied_cp_index.load(Ordering::Acquire),
            owned_ranges,
            mirror_ranges,
            incomplete_snapshot_installs,
            data_complete: incomplete_snapshot_installs == 0,
        }
    }

    /// Return `(waves_executed, reads_coalesced)` from the cluster single-flight
    /// read coalescer.
    pub fn singleflight_read_metrics(&self) -> (u64, u64) {
        self.read_coalescer.metrics()
    }

    /// Return detailed shadow telemetry (local vs forward direct/coalesced counts,
    /// wave fanout, queue wait, and service-cost buckets) from the cluster
    /// single-flight read coalescer (`B-66`).
    pub fn singleflight_read_telemetry(&self) -> ReadCoalescerTelemetry {
        self.read_coalescer.telemetry()
    }

    #[cfg(test)]
    pub(crate) fn set_local_read_coalescing_for_test(&self, enabled: bool) {
        self.read_coalescer
            .set_local_coalescing_override(Some(enabled));
    }

    /// Attach the local [`RedDBRuntime`] and Tokio handle, install this node's
    /// collision-free 16-bit `EntityId` namespace prefix, and replay any
    /// already-committed control-plane catalog entries from disk.
    pub fn attach_runtime(
        self: &Arc<Self>,
        runtime: RedDBRuntime,
        handle: tokio::runtime::Handle,
    ) -> Result<(), String> {
        if let Some(path) = runtime.db().options().data_path.as_deref() {
            self.snapshot_installs.load(path)?;
            self.restore_handoff_fences(path)?;
        }
        let tag = self.config.entity_id_node_tag();
        runtime.db().store().set_cluster_entity_id_prefix(tag);
        let tuning = runtime.auto_tuning_plan();
        self.snapshot_apply_gate
            .set_limit(tuning.snapshot_apply_concurrency);
        let _ = self.runtime.set(runtime.clone());
        let _ = self.tokio_handle.set(handle);
        self.sync_from_supervisor_log();
        if runtime.db().options().data_path.is_some()
            && self.applied_cp_index.load(Ordering::Acquire) != 0
        {
            // A returning mirror has no durable proof of what happened while
            // it was down. Use only the final placement, never historical roles.
            let mirrors: Vec<_> = self
                .catalog
                .read()
                .entries()
                .filter(|range| range.role_of(&self.local_identity) == RangeRole::Replica)
                .map(WireRangeOwnership::from_range)
                .collect();
            for wire in mirrors {
                if !self.range_install_incomplete(&wire.collection, wire.range_id) {
                    let mirror = self.range_mirror_state(&wire.collection, wire.range_id);
                    mirror.state.lock().resume_epoch = Some(wire.ownership_epoch);
                    let position = runtime
                        .db()
                        .store()
                        .range_cursor(&wire.collection, wire.range_id)
                        .ok()
                        .flatten();
                    tracing::info!(target: "reddb::cluster", collection = %wire.collection,
                        range_id = wire.range_id, epoch = wire.ownership_epoch, ?position,
                        "mirror range position recovered");
                }
                self.snapshot_installs.begin(
                    None,
                    &wire.collection,
                    wire.range_id,
                    wire.slot_end,
                )?;
            }
        }
        runtime.attach_cluster_coordinator(Arc::clone(self));
        Ok(())
    }

    pub fn config(&self) -> &ClusterConfig {
        &self.config
    }

    pub fn cluster_id(&self) -> &ClusterId {
        &self.cluster_id
    }

    pub fn node_id(&self) -> &str {
        &self.config.node_id
    }

    pub fn local_identity(&self) -> &NodeIdentity {
        &self.local_identity
    }

    pub fn supervisor(&self) -> &Arc<SupervisorNode> {
        &self.supervisor
    }

    pub fn set_routing_policy(&self, policy: RoutingPolicy) {
        *self.routing_policy.write() = policy;
    }

    pub fn routing_policy(&self) -> RoutingPolicy {
        *self.routing_policy.read()
    }

    pub fn catalog_snapshot(&self) -> ShardOwnershipCatalog {
        self.catalog.read().clone()
    }

    fn track_write(&self) -> ClusterWrite<'_> {
        self.active_writes.fetch_add(1, Ordering::Relaxed);
        ClusterWrite(&self.active_writes)
    }

    /// True while this receiving node is actively applying or completing range
    /// snapshot installs during join/crash recovery (`B-37` / `B-35b` Part 2).
    /// Non-blocking (`try_read` / `try_lock`) so background checkpoint ticks
    /// never contend with active snapshot apply threads.
    pub(crate) fn snapshot_install_active(&self) -> bool {
        if self.snapshot_apply_gate.active_count() > 0 {
            return true;
        }
        self.has_active_incomplete_snapshot_installs()
    }

    /// True while any cataloged range has fewer active replicas (owner + hot
    /// mirrors) than its desired replication factor capped by admitted data
    /// peers (`B-37` Part 2).
    ///
    /// Non-blocking (`try_read`) so background checkpoint ticks on surviving
    /// hot mirrors, owners, and recovering receivers all defer non-hard-cap
    /// republishes during failover/backfill without contending with live
    /// topology transitions. Healthy 1-node or 2-node clusters with `rf=3`
    /// cap `desired_rf` by `data_peers` so they never falsely trigger.
    pub(crate) fn catalog_has_degraded_ranges(&self) -> bool {
        let Some(peers) = self.peers.try_read() else {
            return true;
        };
        let data_peers = peers.values().filter(|peer| !peer.is_witness).count();
        drop(peers);
        if data_peers <= 1 {
            return false;
        }
        let Some(catalog) = self.catalog.try_read() else {
            return true;
        };
        let degraded = catalog.entries().any(|range| {
            let desired_rf = range
                .placement()
                .replication_factor()
                .min(data_peers)
                .max(1);
            1usize.saturating_add(range.hot_mirror_replicas().len()) < desired_rf
        });
        degraded
    }

    pub(crate) fn checkpoint_recovery_pending(&self) -> bool {
        if self.snapshot_install_active() || self.catalog_has_degraded_ranges() {
            return true;
        }
        if self
            .active_backfills
            .try_lock()
            .is_none_or(|jobs| !jobs.is_empty())
        {
            return true;
        }
        // A down member cannot start a backfill yet. Only the managed leader
        // polls every admitted peer. Witnesses never need range repairs.
        if self.supervisor.inventory_id().is_none() || !self.supervisor.is_control_leader() {
            return false;
        }
        let threshold = Duration::from_millis(self.config.failover_unreachable_ms);
        let seen = self.supervisor.recently_seen_peers(threshold);
        self.peers.try_read().is_none_or(|peers| {
            peers.values().any(|peer| {
                !peer.is_witness
                    && peer.node_id != self.config.node_id
                    && !seen.contains(&peer.node_id)
            })
        })
    }

    // An unchanged WAL can mean the cluster is waiting to fence a failed
    // owner. Allow a full failure-detection interval before counting idle
    // time, and restart that wait while the mirror set is being repaired.
    pub(crate) fn checkpoint_quiet_period(&self) -> Option<Duration> {
        if self.active_writes.load(Ordering::Relaxed) != 0
            || !self.supervisor.has_valid_cluster_lease()
            || self.checkpoint_recovery_pending()
        {
            return None;
        }
        Some(Duration::from_millis(self.config.failover_unreachable_ms) + Duration::from_secs(1))
    }

    /// Snapshot placement once per collection. Never hold catalog locks while
    /// scanning rows or compressing values.
    pub(crate) fn third_replica_rows(
        &self,
        collection: &str,
    ) -> Option<crate::storage::unified::store::DenseCheckpointRows> {
        if !self
            .tiering_policies
            .read()
            .get(collection)?
            .compress_third_replica
        {
            return None;
        }
        let id = CollectionId::new(collection).ok()?;
        let mut slots = None;
        for range in self.catalog.read().ranges_for(&id) {
            if range.shard_key_mode() != ShardKeyMode::Hash
                || range.placement().replication_factor() != 3
                || range.hot_mirror_replicas().len() != 2
                || range.hot_mirror_replicas()[1] != self.local_identity
            {
                continue;
            }
            let wire = WireRangeOwnership::from_range(range);
            let mask =
                slots.get_or_insert_with(|| vec![false; usize::from(PRODUCTION_HASH_SLOT_COUNT)]);
            mask.get_mut(usize::from(wire.slot_start)..usize::from(wire.slot_end))?
                .fill(true);
        }
        let slots = slots?;
        let column = self.shard_column_for(collection);
        let bucket = self.time_bucket_ns_for(collection);
        let active_writes = Arc::clone(&self.active_writes);
        Some(Box::new(move |entity| {
            use reddb_file::native_value::ReplicaCompression;
            let key = extract_entity_shard_key_for_collection(entity, &column, bucket)?;
            if !slots[usize::from(hash_shard_key_to_slot(&key).value())] {
                return None;
            }
            // Never sleep under the publication lock. Reduce work at the next
            // row boundary, even when the write targets another collection.
            Some(if active_writes.load(Ordering::Relaxed) == 0 {
                ReplicaCompression::Dense
            } else {
                ReplicaCompression::Fast
            })
        }))
    }

    pub fn shard_column_for(&self, collection: &str) -> String {
        let column = self
            .shard_columns
            .read()
            .get(collection)
            .cloned()
            .unwrap_or_else(|| "id".to_string());
        // Older native placements advertised "id". Never infer a native
        // model from an ordinary table's column names.
        if column == "id" {
            use crate::catalog::CollectionModel;
            if let Some(contract) = self
                .runtime
                .get()
                .and_then(|rt| rt.db().collection_contract_arc(collection))
            {
                match contract.declared_model {
                    CollectionModel::Kv(_) => return "key".into(),
                    CollectionModel::Graph(_) => return "label".into(),
                    CollectionModel::Document => return DOCUMENT_SHARD_COLUMN.into(),
                    _ => {}
                }
            }
        }
        column
    }

    pub fn time_bucket_ns_for(&self, collection: &str) -> Option<u64> {
        self.hypertable_time_buckets.read().get(collection).copied()
    }

    /// Return `true` if `collection` is not range-sharded in cluster mode or
    /// the local node is the current range owner for `entity`'s shard key.
    /// Hot mirrors always return `false` so independent TTL/retention sweeps
    /// never cause clock-skew `mirror_digest` divergence (ADR 0087).
    pub fn local_node_owns_entity(
        &self,
        collection: &str,
        entity: &crate::storage::UnifiedEntity,
    ) -> bool {
        let Ok(coll_id) = CollectionId::new(collection) else {
            return true;
        };
        let shard_col = self.shard_column_for(collection);
        let bucket_ns = self.time_bucket_ns_for(collection);
        let catalog = self.catalog.read();
        if catalog.ranges_for(&coll_id).next().is_none() {
            return true;
        }
        let Some(shard_key) =
            extract_entity_shard_key_for_collection(entity, &shard_col, bucket_ns)
        else {
            return false;
        };
        catalog
            .route_shard_key(&coll_id, &shard_key)
            .is_some_and(|range| range.owner() == &self.local_identity)
    }

    /// Return `true` if `collection` is not placed in cluster mode or the
    /// local node owns the range covering `shard_key` (or at least one range
    /// when `shard_key` is `None`). Guards O(1) hypertable chunk drops so hot
    /// mirrors never drop chunks independently of the range owner (ADR 0087).
    pub fn local_node_owns_collection_range(
        &self,
        collection: &str,
        shard_key: Option<&[u8]>,
    ) -> bool {
        let Ok(coll_id) = CollectionId::new(collection) else {
            return true;
        };
        let catalog = self.catalog.read();
        let mut ranges = catalog.ranges_for(&coll_id).peekable();
        if ranges.peek().is_none() {
            return true;
        }
        match shard_key {
            Some(key) => catalog
                .route_shard_key(&coll_id, key)
                .is_some_and(|range| range.owner() == &self.local_identity),
            None => ranges.any(|range| range.owner() == &self.local_identity),
        }
    }

    pub fn peer_info(&self, node_id: &str) -> Option<ClusterPeerInfo> {
        self.peers.read().get(node_id).cloned()
    }

    pub fn forward_metrics(&self) -> crate::cluster::routing::ForwardMetricsSnapshot {
        self.forward_coordinator.metrics()
    }

    pub fn evicted_range_rows_total(&self) -> u64 {
        self.evicted_range_rows_total.load(Ordering::Relaxed)
    }

    pub fn healed_ranges_total(&self) -> u64 {
        self.healed_ranges_total.load(Ordering::Relaxed)
    }

    /// Snapshot of cluster hot-mirror binary framing, Zstd L1 context reuse,
    /// and cross-mirror identical-batch overlap metrics (`B-63`).
    pub fn mirror_frame_metrics(&self) -> MirrorFrameMetricsSnapshot {
        self.mirror_frame_share_cache.metrics_snapshot()
    }

    /// Close all background mirror shipper channels on shutdown so spawned
    /// shipper tasks exit promptly and release their `Arc<SupervisorNode>`.
    pub(crate) fn clear_mirror_shippers(&self) {
        self.mirror_shippers.write().clear();
        self.mirror_frame_share_cache.clear();
    }

    fn runtime_ref(&self) -> RedDBResult<&RedDBRuntime> {
        self.runtime
            .get()
            .ok_or_else(|| RedDBError::Internal("cluster coordinator runtime not attached".into()))
    }

    fn block_on_cluster<F: Future>(&self, fut: F) -> RedDBResult<F::Output> {
        if let Ok(current) = tokio::runtime::Handle::try_current() {
            if matches!(
                current.runtime_flavor(),
                tokio::runtime::RuntimeFlavor::MultiThread
            ) {
                // Cached peer channels must outlive a short-lived HTTP runtime.
                let handle = self.tokio_handle.get().unwrap_or(&current);
                return Ok(tokio::task::block_in_place(|| handle.block_on(fut)));
            }
        }
        let handle = self.tokio_handle.get().ok_or_else(|| {
            RedDBError::Internal("cluster coordinator tokio handle not attached".into())
        })?;
        Ok(handle.block_on(fut))
    }

    /// Synchronize the local `ShardOwnershipCatalog` from committed
    /// `FileControlPlaneLog` entries on the attached [`SupervisorNode`].
    ///
    /// Uses a lock-free atomic commit-index check on the hot path so queries
    /// perform zero disk I/O whenever no new control-plane entry has committed.
    pub fn sync_from_supervisor_log(&self) {
        let latest_committed = self.supervisor.cached_control_plane_commit_index();
        let already = self.applied_cp_index.load(Ordering::Acquire);
        if latest_committed <= already {
            return;
        }
        if let Ok((commit_index, entries)) = self.supervisor.control_log_entries() {
            self.apply_committed_entries(commit_index, &entries);
        }
    }

    /// Synchronize directly from a [`FileControlPlaneLog`] reference (called by
    /// `SupervisorNode` on heartbeat replication and proposal commit).
    pub fn sync_from_control_log(&self, log: &FileControlPlaneLog) {
        if let Ok(state) = log.load_state() {
            self.apply_committed_entries(state.commit_index, &state.entries);
        }
    }

    pub(crate) fn apply_committed_entries(
        &self,
        commit_index: u64,
        entries: &[reddb_file::DurableControlPlaneEntry],
    ) {
        // Heartbeat and foreground catch-up may replay the same prefix concurrently.
        let _apply = self.apply_cp_lock.lock();
        let already = self.applied_cp_index.load(Ordering::Acquire);
        if commit_index <= already {
            return;
        }
        // A range can leave and return within one committed prefix. Physical
        // deletion is safe only against its final placement, never an old epoch.
        let mut evictions = Evictions::new();
        let mut max_applied = already;
        for entry in entries {
            if entry.index <= already || entry.index > commit_index {
                continue;
            }
            if entry.kind == DurableControlPlaneKind::OwnershipTransition {
                if let Ok(event) = serde_json::from_slice::<ClusterCatalogEvent>(&entry.payload) {
                    self.apply_catalog_change(event, &mut evictions);
                }
            }
            max_applied = max_applied.max(entry.index);
        }
        self.schedule_evictions(evictions);
        self.applied_cp_index.store(max_applied, Ordering::Release);
        if max_applied > already {
            self.catalog_applied.notify_waiters();
        }
    }

    fn apply_catalog_event(&self, event: ClusterCatalogEvent) {
        let mut evictions = Evictions::new();
        self.apply_catalog_change(event, &mut evictions);
        self.schedule_evictions(evictions);
    }

    fn apply_catalog_change(&self, event: ClusterCatalogEvent, evictions: &mut Evictions) {
        match event {
            ClusterCatalogEvent::EstablishCollection {
                collection,
                shard_column,
                shard_key_mode,
                ranges,
                time_bucket_ns,
            } => {
                self.shard_columns
                    .write()
                    .insert(collection.clone(), shard_column);
                if let Some(interval) = time_bucket_ns.filter(|&v| v > 0) {
                    self.hypertable_time_buckets
                        .write()
                        .insert(collection.clone(), interval);
                } else {
                    self.hypertable_time_buckets.write().remove(&collection);
                }
                let mut catalog = self.catalog.write();
                if let Ok(coll_id) = CollectionId::new(&collection) {
                    let mode = if shard_key_mode.eq_ignore_ascii_case("ordered") {
                        ShardKeyMode::Ordered
                    } else {
                        ShardKeyMode::Hash
                    };
                    let _ = catalog.declare_collection(coll_id, mode);
                }
                for wire_range in ranges {
                    if let Ok(range) = wire_range.to_range_ownership() {
                        let _ = catalog.apply_update(range);
                    }
                }
            }
            ClusterCatalogEvent::UpdateRange { range } => {
                self.apply_range_updates_batch(vec![range], false, evictions);
            }
            ClusterCatalogEvent::FailoverRanges { ranges } => {
                self.apply_range_updates_batch(ranges, true, evictions);
                // The previous page was planned against a different set of owners.
                self.repair_cursor.store(0, Ordering::Relaxed);
            }
            ClusterCatalogEvent::RegisterPeers { peers } => {
                if self.supervisor.inventory_id().is_some() {
                    return;
                }
                let mut map = self.peers.write();
                for peer in peers {
                    self.supervisor.add_dynamic_peer(peer.to_supervisor_peer());
                    map.insert(peer.node_id.clone(), peer);
                }
            }
            ClusterCatalogEvent::JoinMember { peer } => {
                if self.supervisor.inventory_id().is_some() && !self.config.peers.contains(&peer) {
                    tracing::error!(node = %peer.node_id, "ignoring unconfigured cluster peer");
                    return;
                }
                self.supervisor.add_dynamic_peer(peer.to_supervisor_peer());
                self.peers.write().insert(peer.node_id.clone(), peer);
            }
            ClusterCatalogEvent::SplitRange { retained, moved } => {
                let mut catalog = self.catalog.write();
                self.snapshot_installs.split(&retained, &moved);
                // Narrow the retained child FIRST so the new moved child never
                // overlaps the un-narrowed parent bounds (`RangeSplit` invariant).
                if let Ok(ret_entry) = retained.to_range_ownership() {
                    let _ = catalog.apply_update(ret_entry);
                }
                if let Ok(moved_entry) = moved.to_range_ownership() {
                    let _ = catalog.apply_update(moved_entry);
                }
            }
            ClusterCatalogEvent::RegisterArchive { manifest } => {
                self.range_archives
                    .write()
                    .insert(manifest.archive_id.clone(), manifest);
            }
            ClusterCatalogEvent::RemoveArchive { archive_id } => {
                self.range_archives.write().remove(&archive_id);
            }
            ClusterCatalogEvent::SetTieringPolicy { policy } => {
                self.tiering_policies
                    .write()
                    .insert(policy.collection.clone(), policy);
            }
        }
    }

    fn apply_range_updates_batch(
        &self,
        ranges: Vec<WireRangeOwnership>,
        failover: bool,
        evictions: &mut Evictions,
    ) {
        let mut resume_epochs = Vec::new();
        let mut release_displaced = Vec::new();
        // Remember committed displacements on followers too. The control
        // leader can change between the outage and the member's return.
        // At RF == member count repair restores the copies, but it cannot
        // restore the displaced owner's share of primary ranges.
        let rebalance_on_return = failover && self.supervisor.inventory_id().is_none();
        {
            let mut catalog = self.catalog.write();
            for range in ranges {
                if let Ok(entry) = range.to_range_ownership() {
                    let prior = catalog.range(entry.collection(), entry.range_id());
                    let previous =
                        prior.map_or(RangeRole::NoCopy, |r| r.role_of(&self.local_identity));
                    let current = entry.role_of(&self.local_identity);
                    let resume_from = prior
                        .filter(|old| {
                            failover
                                && previous == RangeRole::Replica
                                && current == RangeRole::Replica
                                && old.bounds() == entry.bounds()
                                && old.owner() != entry.owner()
                                && old.epoch().value().checked_add(1) == Some(range.ownership_epoch)
                        })
                        .map(|old| old.epoch().value());
                    let coll_name = entry.collection().as_str().to_string();
                    let rid = entry.range_id().value();
                    if catalog.apply_update(entry).is_err() {
                        continue;
                    }
                    if rebalance_on_return {
                        self.managed.note_displacement(&coll_name);
                    }
                    let key = (coll_name, rid);
                    if current != RangeRole::NoCopy {
                        evictions.remove(&key);
                        if let Some(old_epoch) = resume_from {
                            resume_epochs.push((key, old_epoch, range.ownership_epoch));
                        }
                    } else if previous != RangeRole::NoCopy {
                        // A new mirror created after this transition belongs to
                        // the next installation, even before catalog admission.
                        self.range_watermarks.write().remove(&key);
                        self.range_mirrors.lock().remove(&key);
                        let displaced = failover && previous == RangeRole::Owner;
                        evictions.insert(key, (range, displaced));
                    } else if let Some((pending, _)) = evictions.get_mut(&key) {
                        // The vacancy may already have been filled elsewhere
                        // while we were offline. Keep the final mirror list for
                        // this departure, never authorize a different interval.
                        if pending.ownership_epoch == range.ownership_epoch
                            && pending.owner_id == range.owner_id
                            && pending.slot_start == range.slot_start
                            && pending.slot_end == range.slot_end
                        {
                            *pending = range;
                        }
                    } else if range.hot_mirror_replicas.len() + 1
                        >= usize::from(range.replication_factor)
                        && self.range_install_incomplete(&key.0, rid)
                    {
                        // Another node (e.g. a newly joined dynamic member)
                        // filled the open vacancy while this node retained a
                        // displaced base. Release the fence after dropping the
                        // catalog lock and schedule normal eviction.
                        release_displaced.push((key, range));
                    }
                }
            }
        }
        // Release retained displaced-owner fences whose vacancy was filled by
        // another member. Only clear unstarted displaced fences (NeedsReset +
        // resume_epoch), never an active or interrupted durable snapshot.
        for (key, range) in release_displaced {
            let displaced_fence =
                self.range_mirrors
                    .lock()
                    .get(&key)
                    .cloned()
                    .is_some_and(|mirror| {
                        mirror.state.try_lock().is_some_and(|state| {
                            state.resume_epoch.is_some()
                                && matches!(state.snapshot, SnapshotInstall::NeedsReset)
                        })
                    });
            if displaced_fence {
                self.range_mirrors.lock().remove(&key);
                let data_path = self
                    .runtime
                    .get()
                    .and_then(|rt| rt.db().options().data_path.clone());
                let _ = self.snapshot_installs.finish(
                    data_path.as_deref(),
                    &key.0,
                    key.1,
                    range.slot_end,
                );
                evictions.insert(key, (range, false));
            }
        }
        // Carry only an already armed WAL probe across promotion. Never wait
        // for mirror I/O on a heartbeat or clear the incomplete-install fence.
        for (key, old_epoch, new_epoch) in resume_epochs {
            let Some(mirror) = self.range_mirrors.lock().get(&key).cloned() else {
                continue;
            };
            let Some(mut state) = mirror.state.try_lock() else {
                continue;
            };
            if state.resume_epoch == Some(old_epoch) {
                state.resume_epoch = Some(new_epoch);
                state.resume_predecessor = Some(old_epoch);
            }
        }
    }

    fn schedule_evictions(&self, evictions: Evictions) {
        for (wire, displaced) in evictions.into_values() {
            if displaced && self.retain_displaced_base(&wire) {
                continue;
            }
            self.evict_range_if_unowned(wire, self.tokio_handle.get());
        }
    }

    /// A complete range can have LSN zero (including a new split). Missing
    /// evidence instead means the node must not take ownership.
    fn promotion_watermark(&self, range: &RangeOwnership, node_id: &str) -> Option<(u64, u64)> {
        let collection = range.collection().as_str();
        let rid = range.range_id().value();
        let active = self.active_backfills.lock();
        if !active.is_empty() && active.contains(&(node_id.to_owned(), collection.to_owned(), rid))
        {
            return None;
        }
        if node_id != self.config.node_id {
            return self.supervisor.peer_promotion_watermark(
                node_id,
                collection,
                rid,
                range.epoch().value(),
                Duration::from_millis(self.config.failover_unreachable_ms),
            );
        }
        if range.role_of(&self.local_identity) == RangeRole::NoCopy {
            return None;
        }
        let watermark = self
            .range_watermarks
            .read()
            .get(&(collection.to_owned(), rid))
            .map(|&(term, lsn, _)| (term.max(1), lsn))
            .unwrap_or((1, 0));
        (!self.range_install_incomplete(collection, rid)).then_some(watermark)
    }

    /// Snapshot of all local range watermarks to advertise on heartbeats.
    pub fn local_range_watermarks_proto(&self) -> Vec<RangeWatermark> {
        self.catalog
            .read()
            .entries()
            .filter_map(|range| {
                let (term, lsn) = self.promotion_watermark(range, &self.config.node_id)?;
                Some(RangeWatermark {
                    collection: range.collection().as_str().to_owned(),
                    range_id: range.range_id().value(),
                    applied_term: term,
                    applied_lsn: lsn,
                    applied_epoch: range.epoch().value(),
                    pending_write: self.batch_waiting(range),
                })
            })
            .collect()
    }

    /// Build the `ClusterTopologyReply` protobuf payload (also used for HTTP
    /// `GET /cluster/topology`).
    pub fn build_topology_reply(&self, filter_collection: &str) -> ClusterTopologyReply {
        self.sync_from_supervisor_log();
        let catalog = self.catalog.read();
        let peers_map = self.peers.read();
        let snapshot = catalog.topology_snapshot();

        let peers: Vec<ClusterPeerEndpoint> = peers_map
            .values()
            .map(|p| ClusterPeerEndpoint {
                node_id: p.node_id.clone(),
                grpc_addr: p.grpc_addr.clone(),
                http_addr: p.http_addr.clone(),
                redwire_addr: p.redwire_addr.clone(),
                is_witness: p.is_witness,
            })
            .collect();

        let mut ranges = Vec::new();
        for range in snapshot.ranges() {
            let coll_name = range.collection().as_str();
            if !filter_collection.is_empty() && coll_name != filter_collection {
                continue;
            }
            let owner_id = node_id_from_identity(range.owner());
            let owner_peer = peers_map.get(&owner_id);
            let slot_start = match range.bounds().lower() {
                RangeBound::Min => 0u32,
                RangeBound::Key(bytes) if bytes.len() >= 2 => {
                    u32::from(u16::from_be_bytes([bytes[0], bytes[1]]))
                }
                _ => 0,
            };
            let slot_end = match range.bounds().upper() {
                RangeBound::Max => u32::from(PRODUCTION_HASH_SLOT_COUNT),
                RangeBound::Key(bytes) if bytes.len() >= 2 => {
                    u32::from(u16::from_be_bytes([bytes[0], bytes[1]]))
                }
                _ => u32::from(PRODUCTION_HASH_SLOT_COUNT),
            };
            ranges.push(ClusterTopologyRange {
                collection: coll_name.to_string(),
                range_id: range.range_id().value(),
                shard_key_mode: match range.shard_key_mode() {
                    ShardKeyMode::Hash => "hash".to_string(),
                    ShardKeyMode::Ordered => "ordered".to_string(),
                },
                slot_start,
                slot_end,
                owner_id: owner_id.clone(),
                owner_grpc_addr: owner_peer.map(|p| p.grpc_addr.clone()).unwrap_or_default(),
                owner_http_addr: owner_peer.map(|p| p.http_addr.clone()).unwrap_or_default(),
                owner_redwire_addr: owner_peer
                    .map(|p| p.redwire_addr.clone())
                    .unwrap_or_default(),
                hot_mirror_replicas: range
                    .hot_mirror_replicas()
                    .iter()
                    .map(node_id_from_identity)
                    .collect(),
                ownership_epoch: range.epoch().value(),
                catalog_version: range.version().value(),
                shard_column: self.shard_column_for(coll_name),
            });
        }

        ClusterTopologyReply {
            cluster_id: self.cluster_id.as_str().to_string(),
            supervisor_term: self.supervisor.current_term(),
            catalog_version: snapshot.version().value(),
            supervisor_leader_id: self.supervisor.leader_id().unwrap_or_default(),
            supervisor_leader_addr: self.supervisor.leader_addr().unwrap_or_default(),
            peers,
            ranges,
        }
    }

    fn topology_local_applied_lsn(&self, projected: &ClusterTopologyRange) -> Option<u64> {
        // The HTTP projection runs after build_topology_reply releases its
        // catalog guard. Never attach progress from a different placement.
        let collection = CollectionId::new(&projected.collection).ok()?;
        let catalog = self.catalog.read();
        let range = catalog.range(&collection, RangeId::new(projected.range_id))?;
        if range.epoch().value() != projected.ownership_epoch
            || range.version().value() != projected.catalog_version
            || node_id_from_identity(range.owner()) != projected.owner_id
        {
            return None;
        }
        let before = self.collection_read_generation(&projected.collection);
        let (_, lsn) = self.promotion_watermark(range, &self.config.node_id)?;
        self.check_read_generation(&projected.collection, before)
            .ok()?;
        Some(lsn)
    }

    /// JSON projection of the live sharded cluster topology for HTTP
    /// `GET /cluster/topology` and smart clients.
    pub fn topology_json(&self, filter_collection: &str) -> crate::json::Value {
        let reply = self.build_topology_reply(filter_collection);
        let peers_json: Vec<crate::json::Value> = reply
            .peers
            .iter()
            .map(|p| {
                let mut m = crate::json::Map::new();
                m.insert(
                    "node_id".into(),
                    crate::json::Value::String(p.node_id.clone()),
                );
                m.insert(
                    "grpc_addr".into(),
                    crate::json::Value::String(p.grpc_addr.clone()),
                );
                m.insert(
                    "http_addr".into(),
                    crate::json::Value::String(p.http_addr.clone()),
                );
                m.insert(
                    "redwire_addr".into(),
                    crate::json::Value::String(p.redwire_addr.clone()),
                );
                m.insert("is_witness".into(), crate::json::Value::Bool(p.is_witness));
                if self.supervisor.inventory_id().is_some() {
                    self.describe_placement(&p.node_id, &mut m);
                }
                crate::json::Value::Object(m)
            })
            .collect();

        let ranges_json: Vec<crate::json::Value> = reply
            .ranges
            .iter()
            .map(|r| {
                let mut m = crate::json::Map::new();
                m.insert(
                    "collection".into(),
                    crate::json::Value::String(r.collection.clone()),
                );
                m.insert(
                    "range_id".into(),
                    crate::json::Value::Integer(r.range_id as i64),
                );
                m.insert(
                    "shard_key_mode".into(),
                    crate::json::Value::String(r.shard_key_mode.clone()),
                );
                m.insert(
                    "shard_column".into(),
                    crate::json::Value::String(r.shard_column.clone()),
                );
                m.insert(
                    "slot_start".into(),
                    crate::json::Value::Integer(r.slot_start as i64),
                );
                m.insert(
                    "slot_end".into(),
                    crate::json::Value::Integer(r.slot_end as i64),
                );
                m.insert(
                    "owner_id".into(),
                    crate::json::Value::String(r.owner_id.clone()),
                );
                m.insert(
                    "owner_grpc_addr".into(),
                    crate::json::Value::String(r.owner_grpc_addr.clone()),
                );
                m.insert(
                    "owner_http_addr".into(),
                    crate::json::Value::String(r.owner_http_addr.clone()),
                );
                m.insert(
                    "owner_redwire_addr".into(),
                    crate::json::Value::String(r.owner_redwire_addr.clone()),
                );
                m.insert(
                    "hot_mirror_replicas".into(),
                    crate::json::Value::Array(
                        r.hot_mirror_replicas
                            .iter()
                            .cloned()
                            .map(crate::json::Value::String)
                            .collect(),
                    ),
                );
                m.insert(
                    "ownership_epoch".into(),
                    crate::json::Value::Integer(r.ownership_epoch as i64),
                );
                m.insert(
                    "local_applied_lsn".into(),
                    self.topology_local_applied_lsn(r)
                        .map(|lsn| crate::json::Value::String(lsn.to_string()))
                        .unwrap_or(crate::json::Value::Null),
                );
                m.insert(
                    "catalog_version".into(),
                    crate::json::Value::Integer(r.catalog_version as i64),
                );
                crate::json::Value::Object(m)
            })
            .collect();

        let mut root = crate::json::Map::new();
        root.insert(
            "cluster_id".into(),
            crate::json::Value::String(reply.cluster_id),
        );
        root.insert(
            "node_id".into(),
            crate::json::Value::String(self.config.node_id.clone()),
        );
        if self.supervisor.inventory_id().is_some() {
            self.describe_membership(&mut root);
        }
        root.insert(
            "slot_count".into(),
            crate::json::Value::Integer(i64::from(PRODUCTION_HASH_SLOT_COUNT)),
        );
        root.insert(
            "supervisor_term".into(),
            crate::json::Value::Integer(reply.supervisor_term as i64),
        );
        root.insert(
            "catalog_version".into(),
            crate::json::Value::Integer(reply.catalog_version as i64),
        );
        root.insert(
            "supervisor_leader_id".into(),
            crate::json::Value::String(reply.supervisor_leader_id),
        );
        root.insert(
            "supervisor_leader_addr".into(),
            crate::json::Value::String(reply.supervisor_leader_addr),
        );
        root.insert(
            "evicted_range_rows_total".into(),
            crate::json::Value::Integer(self.evicted_range_rows_total() as i64),
        );
        root.insert(
            "healed_ranges_total".into(),
            crate::json::Value::Integer(self.healed_ranges_total() as i64),
        );
        root.insert(
            "auto_sealed_archives_total".into(),
            crate::json::Value::Integer(self.auto_sealed_archives_total() as i64),
        );
        root.insert(
            "auto_splits_total".into(),
            crate::json::Value::Integer(self.auto_splits_total() as i64),
        );
        let archives_json: Vec<crate::json::Value> = self
            .range_archives
            .read()
            .values()
            .filter(|a| filter_collection.is_empty() || a.collection == filter_collection)
            .filter_map(|a| {
                serde_json::to_string(a)
                    .ok()
                    .and_then(|s| crate::json::from_str(&s).ok())
            })
            .collect();
        let tiering_policies_json: Vec<crate::json::Value> = self
            .tiering_policies
            .read()
            .values()
            .filter(|p| filter_collection.is_empty() || p.collection == filter_collection)
            .filter_map(|p| {
                serde_json::to_string(p)
                    .ok()
                    .and_then(|s| crate::json::from_str(&s).ok())
            })
            .collect();
        root.insert("peers".into(), crate::json::Value::Array(peers_json));
        root.insert("ranges".into(), crate::json::Value::Array(ranges_json));
        root.insert("archives".into(), crate::json::Value::Array(archives_json));
        root.insert(
            "tiering_policies".into(),
            crate::json::Value::Array(tiering_policies_json),
        );
        crate::json::Value::Object(root)
    }

    pub fn tiering_policies(&self) -> Vec<WireTieringPolicy> {
        self.sync_from_supervisor_log();
        self.tiering_policies.read().values().cloned().collect()
    }

    pub fn auto_sealed_archives_total(&self) -> u64 {
        self.auto_sealed_archives_total.load(Ordering::Relaxed)
    }

    pub fn auto_splits_total(&self) -> u64 {
        self.auto_splits_total.load(Ordering::Relaxed)
    }

    fn initial_replication_factor(&self, collection: &str, members: usize) -> usize {
        self.tiering_policies
            .read()
            .get(collection)
            .and_then(|p| p.replication_factor)
            .map(usize::from)
            .unwrap_or_else(|| self.config.replication_factor.clamp(1, members))
    }

    /// A follower may have built its placement before seeing a committed policy.
    /// Check at the leader and retain the guard through the commit decision.
    pub(crate) async fn guard_placement_proposal(
        &self,
        payload: &[u8],
    ) -> Result<Option<tokio::sync::MutexGuard<'_, ()>>, String> {
        use ClusterCatalogEvent::{
            EstablishCollection, FailoverRanges, SetTieringPolicy, UpdateRange,
        };
        let proposal = match serde_json::from_slice::<ClusterCatalogEvent>(payload) {
            Ok(ClusterCatalogEvent::RegisterPeers { .. })
                if self.supervisor.inventory_id().is_some() =>
            {
                return Err("managed clusters require individual admission".into());
            }
            Ok(ClusterCatalogEvent::JoinMember { peer })
                if self.supervisor.inventory_id().is_some() =>
            {
                self.check_inventory_peer(&peer)?;
                return Ok(None);
            }
            Ok(UpdateRange { range }) => FailoverRanges {
                ranges: vec![range],
            },
            Ok(
                event @ (SetTieringPolicy { .. }
                | EstablishCollection { .. }
                | FailoverRanges { .. }),
            ) => event,
            _ => return Ok(None),
        };
        let guard = self.placement_proposal.lock().await;
        self.sync_from_supervisor_log();
        // A rebalance can arrive from a former leader while this leader
        // is replacing the target's rows. Keep the guard through commit.
        if let FailoverRanges { ranges } = proposal {
            let active = self.active_backfills.lock();
            let catalog = self.catalog.read();
            for range in ranges {
                let id = CollectionId::new(&range.collection).map_err(|e| e.to_string())?;
                let current = catalog
                    .range(&id, RangeId::new(range.range_id))
                    .ok_or("missing predecessor for range update")?;
                if current.version().value().checked_add(1) != Some(range.catalog_version) {
                    return Err("stale placement proposal".into());
                }
                if active.contains(&(range.owner_id, range.collection, range.range_id)) {
                    return Err("cannot transfer ownership to an active backfill target".into());
                }
            }
            return Ok(Some(guard));
        }
        let members = self.peers.read().values().filter(|p| !p.is_witness).count();
        match proposal {
            SetTieringPolicy { policy } => {
                policy.validate()?;
                if let Some(rf) = policy.replication_factor.map(usize::from) {
                    if rf > members {
                        return Err(format!(
                            "replication_factor {rf} requires {rf} data members, only {members} configured"
                        ));
                    }
                    let id = CollectionId::new(&policy.collection).map_err(|e| e.to_string())?;
                    if self
                        .catalog
                        .read()
                        .ranges_for(&id)
                        .any(|range| range.placement().replication_factor() != rf)
                    {
                        return Err(format!(
                            "cannot change replication_factor for already placed collection `{id}`"
                        ));
                    }
                }
            }
            EstablishCollection {
                collection, ranges, ..
            } => {
                let rf = self.initial_replication_factor(&collection, members);
                if rf > members
                    || ranges.iter().any(|r| {
                        usize::from(r.replication_factor) != rf
                            || r.hot_mirror_replicas.len() + 1 != rf
                    })
                {
                    return Err(format!(
                        "placement for `{collection}` must match replication_factor {rf} on the leader"
                    ));
                }
            }
            _ => unreachable!(),
        }
        Ok(Some(guard))
    }

    /// Persist a collection-level cold-tier archival & hot-range auto-split
    /// policy through the Supervisor control-plane log so every node (including
    /// future leaders after failover) enforces it identically.
    pub async fn set_tiering_policy(
        self: &Arc<Self>,
        mut policy: WireTieringPolicy,
    ) -> RedDBResult<WireTieringPolicy> {
        policy.collection = policy.collection.trim().to_string();
        policy.validate().map_err(RedDBError::InvalidOperation)?;
        let event = ClusterCatalogEvent::SetTieringPolicy {
            policy: policy.clone(),
        };
        let payload =
            serde_json::to_vec(&event).map_err(|e| RedDBError::Internal(e.to_string()))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(RedDBError::Internal)?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "cluster failed to commit SetTieringPolicy: {}",
                reply.error
            )));
        }
        // Apply in log order. A newer policy may already have committed.
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        loop {
            self.sync_from_supervisor_log();
            if self.applied_cp_index.load(Ordering::Acquire) >= reply.index {
                return Ok(policy);
            }
            if Instant::now() >= deadline {
                return Err(RedDBError::Internal(
                    "tiering policy committed but local catalog has not caught up".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    pub fn set_tiering_policy_blocking(
        self: &Arc<Self>,
        policy: WireTieringPolicy,
    ) -> RedDBResult<WireTieringPolicy> {
        self.block_on_cluster(self.set_tiering_policy(policy))?
    }

    /// Partition a collection evenly across all active data members spanning
    /// `0..16_384` hash slots. Explicit collection RF must fit the data
    /// members. Only the inherited cluster default may be capped.
    pub async fn ensure_collection_placed(
        self: &Arc<Self>,
        collection: &str,
        shard_column: &str,
    ) -> RedDBResult<()> {
        self.ensure_collection_placed_with_options(collection, shard_column, None)
            .await
    }

    pub async fn ensure_collection_placed_with_options(
        self: &Arc<Self>,
        collection: &str,
        shard_column: &str,
        time_bucket_ns: Option<u64>,
    ) -> RedDBResult<()> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        if self.catalog.read().ranges_for(&coll_id).next().is_some() {
            self.shard_columns
                .write()
                .entry(collection.to_string())
                .or_insert_with(|| shard_column.to_string());
            if let Some(interval) = time_bucket_ns.filter(|&v| v > 0) {
                self.hypertable_time_buckets
                    .write()
                    .entry(collection.to_string())
                    .or_insert(interval);
            }
            return Ok(());
        }

        let data_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness)
            .cloned()
            .collect();
        if data_peers.is_empty() {
            return Err(RedDBError::InvalidConfig(
                "cluster has no data members configured".into(),
            ));
        }

        let member_count = data_peers.len();
        let num_ranges = if self.config.ranges_per_collection > 0 {
            self.config.ranges_per_collection
        } else {
            member_count.max(1)
        }
        .clamp(1, usize::from(PRODUCTION_HASH_SLOT_COUNT));
        let rf = self.initial_replication_factor(collection, member_count);
        if rf > member_count {
            return Err(RedDBError::InvalidConfig(format!(
                "replication_factor {rf} for `{collection}` exceeds {member_count} data members"
            )));
        }

        // Continue the round robin across collections so the remainder of
        // every uneven split does not always land on the same data members.
        let first_owner = self.catalog.read().range_count() % member_count;
        let mut wire_ranges = Vec::with_capacity(num_ranges);
        for idx in 0..num_ranges {
            let slot_start =
                ((idx as u32 * u32::from(PRODUCTION_HASH_SLOT_COUNT)) / num_ranges as u32) as u16;
            let slot_end = if idx + 1 == num_ranges {
                PRODUCTION_HASH_SLOT_COUNT
            } else {
                (((idx + 1) as u32 * u32::from(PRODUCTION_HASH_SLOT_COUNT)) / num_ranges as u32)
                    as u16
            };
            let owner_idx = (first_owner + idx) % member_count;
            let owner_id = data_peers[owner_idx].node_id.clone();
            let candidates = (1..member_count).map(|offset| {
                data_peers[(owner_idx + offset) % member_count]
                    .node_id
                    .as_str()
            });
            let replicas = self.failure_domains.mirrors(&owner_id, candidates, rf - 1);
            if idx == 0
                && replicas.iter().enumerate().any(|(i, id)| {
                    let prior = std::iter::once(owner_id.as_str())
                        .chain(replicas[..i].iter().map(String::as_str));
                    self.failure_domains.occupied(id, prior)
                })
            {
                tracing::warn!(
                    collection,
                    rf,
                    "not enough distinct failure domains for all copies"
                );
            }
            wire_ranges.push(WireRangeOwnership {
                collection: collection.to_string(),
                range_id: (idx + 1) as u64,
                shard_key_mode: "hash".to_string(),
                slot_start,
                slot_end,
                owner_id,
                hot_mirror_replicas: replicas,
                replication_factor: rf as u16,
                ownership_epoch: 1,
                catalog_version: 1,
            });
        }

        let event = ClusterCatalogEvent::EstablishCollection {
            collection: collection.to_string(),
            shard_column: shard_column.to_string(),
            shard_key_mode: "hash".to_string(),
            ranges: wire_ranges,
            time_bucket_ns,
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize catalog event: {err}")))?;

        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(|err| RedDBError::Internal(format!("propose collection placement: {err}")))?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "collection placement not committed by supervisor quorum: {}",
                reply.error
            )));
        }

        // Wait briefly for the leader's heartbeat to replicate the committed
        // entry to this follower if this node was not the leader.
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        while Instant::now() < deadline {
            self.sync_from_supervisor_log();
            if self.catalog.read().ranges_for(&coll_id).next().is_some() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        // Fallback: apply directly if we received committed ack from leader.
        self.apply_catalog_event(event);
        Ok(())
    }

    /// Automatic per-range hot-mirror failover invoked by the Supervisor leader
    /// when a data peer has been unreachable past `failover_unreachable_ms`.
    pub async fn failover_unreachable_member(self: &Arc<Self>, dead_node_id: &str) -> usize {
        if !self.supervisor.is_control_leader() {
            return 0;
        }
        {
            let mut active = self.failover_in_progress.lock();
            if !active.insert(dead_node_id.to_string()) {
                return 0;
            }
        }
        struct ClearGuard<'a> {
            set: &'a Mutex<BTreeSet<String>>,
            id: String,
        }
        impl Drop for ClearGuard<'_> {
            fn drop(&mut self) {
                self.set.lock().remove(&self.id);
            }
        }
        let _guard = ClearGuard {
            set: &self.failover_in_progress,
            id: dead_node_id.to_string(),
        };

        self.sync_from_supervisor_log();
        let dead_identity = node_identity_for_id(dead_node_id);
        // Once the batch has committed, later heartbeats for the same
        // missing peer need no copies of the catalog or range watermarks.
        let mut scratch = {
            let catalog = self.catalog.read();
            if !catalog.entries().any(|r| r.owner() == &dead_identity) {
                return 0;
            }
            catalog.clone()
        };
        let live_peers = self
            .supervisor
            .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
        if live_peers.contains(dead_node_id) {
            return 0;
        }
        let mut owner_load = BTreeMap::<NodeIdentity, usize>::new();
        let mut owned_ranges = Vec::new();
        let mut urgent = Vec::new();
        let members = self.peers.read().values().filter(|p| !p.is_witness).count();
        for range in scratch.entries() {
            if range.owner() == &dead_identity {
                owned_ranges.push(range.clone());
            } else {
                *owner_load.entry(range.owner().clone()).or_default() += 1;
                if urgent.len() < 2
                    && self.supervisor.inventory_id().is_some()
                    && self.urgent_local_vacancy(range, &live_peers, members)
                {
                    urgent.push(range.clone());
                }
            }
        }

        // Plan and apply ALL promotions for `dead_node_id` into one scratch
        // catalog, then commit them in ONE atomic `FailoverRanges` quorum
        // proposal + 1 `fsync` + 1 immediate heartbeat push (instead of N
        // sequential proposals and waiting for the next heartbeat tick).
        let mut promoted_wire: Vec<WireRangeOwnership> = Vec::with_capacity(owned_ranges.len());
        let mut promoted_logs = Vec::with_capacity(owned_ranges.len());

        for range in owned_ranges {
            let coll_name = range.collection().as_str().to_string();
            let rid = range.range_id().value();

            // Gather catch-up evidence from surviving hot-mirror replicas.
            let mut candidates: Vec<(NodeIdentity, u64, u64)> = Vec::new();
            let mut max_term = 1u64;
            let mut max_lsn = 0u64;

            for replica_id in range.hot_mirror_replicas() {
                let rep_name = node_id_from_identity(replica_id);
                if rep_name == dead_node_id {
                    continue;
                }
                let is_alive = rep_name == self.config.node_id || live_peers.contains(&rep_name);
                if !is_alive {
                    continue;
                }
                let Some((term, lsn)) = self.promotion_watermark(&range, &rep_name) else {
                    continue;
                };
                if (term, lsn) > (max_term, max_lsn) {
                    max_term = term;
                    max_lsn = lsn;
                }
                candidates.push((replica_id.clone(), term, lsn));
            }

            if candidates.is_empty() {
                continue;
            }
            let watermark = CommitWatermark {
                term: max_term,
                lsn: max_lsn,
            };
            let mut inputs = HotMirrorInputs::new(
                &scratch,
                range.collection().clone(),
                range.range_id(),
                watermark,
            );
            for (cand, term, lsn) in &candidates {
                inputs = inputs.with_catch_up(CatchUpEvidence {
                    candidate: cand.clone(),
                    applied_term: *term,
                    applied_lsn: *lsn,
                });
            }

            let plan = match plan_hot_mirror_failover(&inputs) {
                Ok(plan) => plan,
                Err(err) => {
                    tracing::warn!(
                        target: "reddb::cluster",
                        collection = %coll_name,
                        range_id = rid,
                        dead_node = %dead_node_id,
                        error = %err,
                        "hot-mirror failover planning skipped range"
                    );
                    continue;
                }
            };
            // Only equally caught-up mirrors may compete on load. Include
            // promotions already planned for other collections in this batch.
            let Some(chosen) = plan
                .eligible_candidates()
                .iter()
                .min_by_key(|id| (owner_load.get(*id).copied().unwrap_or(0), *id))
            else {
                continue;
            };
            match execute_hot_mirror_failover(&mut scratch, &plan, chosen) {
                Ok(evidence) => {
                    let Some(updated) =
                        scratch.range(range.collection(), range.range_id()).cloned()
                    else {
                        continue;
                    };
                    promoted_wire.push(WireRangeOwnership::from_range(&updated));
                    *owner_load.entry(chosen.clone()).or_default() += 1;
                    promoted_logs.push(evidence);
                }
                Err(err) => {
                    tracing::warn!(
                        target: "reddb::cluster",
                        collection = %coll_name,
                        range_id = rid,
                        error = %err,
                        "hot-mirror failover transition failed"
                    );
                }
            }
        }

        if promoted_wire.is_empty() {
            return 0;
        }
        let event = ClusterCatalogEvent::FailoverRanges {
            ranges: promoted_wire,
        };
        let Ok(payload) = serde_json::to_vec(&event) else {
            return 0;
        };
        for range in urgent {
            self.start_urgent_fill(range).await;
        }
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await;
        if matches!(reply, Ok(ref r) if r.committed) {
            // The supervisor already broadcasts the committed index before
            // replying. A third round would wait on the same unavailable peer.
            self.sync_from_supervisor_log();
            // Committing the proposal does not mean every range changed.
            // A mirror update may have consumed the same catalog version.
            {
                let catalog = self.catalog.read();
                promoted_logs.retain(|entry| entry.is_current(&catalog));
            }
            let promoted_count = promoted_logs.len();
            for entry in promoted_logs {
                tracing::info!(
                    target: "reddb::cluster",
                    collection = %entry.range.collection,
                    range_id = entry.range.range_id.value(),
                    previous_owner = %entry.previous_owner,
                    promoted_owner = %entry.promoted_owner,
                    old_epoch = entry.epoch.previous.value(),
                    new_epoch = entry.epoch.new.value(),
                    batched_ranges = promoted_count,
                    "automatic hot-mirror range failover committed"
                );
            }
            promoted_count
        } else {
            0
        }
    }

    /// Online cluster scale-out: register a newly booted node into the live
    /// Supervisor quorum and cluster catalog without restarting existing nodes,
    /// and replay all known collection/hypertable DDLs onto the new member.
    pub async fn join_member(
        self: &Arc<Self>,
        peer: ClusterPeerInfo,
    ) -> RedDBResult<ClusterTopologyReply> {
        self.join_member_with_options(peer, false).await
    }

    /// Online cluster scale-out with optional automatic range splitting and
    /// rebalancing (`auto_rebalance = true` immediately reorganizes ranges
    /// across all live data nodes so the joining node starts serving traffic).
    pub async fn join_member_with_options(
        self: &Arc<Self>,
        peer: ClusterPeerInfo,
        auto_rebalance: bool,
    ) -> RedDBResult<ClusterTopologyReply> {
        if let Some(member) = self.admit_member(peer).await? {
            self.prepare_joined_member(&member, auto_rebalance).await?;
        }
        Ok(self.build_topology_reply(""))
    }

    /// HTTP acknowledges committed membership. A slow copy or a failed
    /// BackfillRange cannot roll back that commitment.
    pub(crate) fn join_member_for_http(
        self: &Arc<Self>,
        peer: ClusterPeerInfo,
        auto_rebalance: bool,
    ) -> RedDBResult<&'static str> {
        self.block_on_cluster(async {
            let Some(member) = self.admit_member(peer).await? else {
                return Ok("already_joined");
            };
            if !auto_rebalance || member.is_witness {
                self.prepare_joined_member(&member, false).await?;
                return Ok("not_requested");
            }
            let Some(handle) = self.tokio_handle.get() else {
                tracing::warn!(node = %member.node_id, "join committed without a cluster runtime for rebalance");
                self.prepare_joined_member(&member, false).await?;
                return Ok("not_started");
            };
            let coord = Arc::clone(self);
            handle.spawn(async move {
                if let Err(error) = coord.prepare_joined_member(&member, true).await {
                    tracing::warn!(node = %member.node_id, %error, "rebalance failed after committed join");
                } else {
                    tracing::info!(node = %member.node_id, "rebalance finished after committed join");
                }
            });
            Ok("scheduled")
        })?
    }

    async fn admit_member(
        self: &Arc<Self>,
        peer: ClusterPeerInfo,
    ) -> RedDBResult<Option<ClusterPeerInfo>> {
        if peer.node_id.trim().is_empty() || peer.grpc_addr.trim().is_empty() {
            return Err(RedDBError::InvalidOperation(
                "join_member requires non-empty `node_id` and `grpc_addr`".into(),
            ));
        }
        let normalized = ClusterPeerInfo {
            node_id: peer.node_id.trim().to_string(),
            grpc_addr: normalize_http_url(&peer.grpc_addr),
            http_addr: normalize_http_url(&peer.http_addr),
            redwire_addr: peer.redwire_addr.trim().to_string(),
            is_witness: peer.is_witness,
        };
        if self.supervisor.inventory_id().is_some() {
            self.check_inventory_peer(&normalized)
                .map_err(RedDBError::InvalidOperation)?;
            if self.peer_info(&normalized.node_id).is_some() {
                return Ok(None);
            }
            if !self
                .supervisor
                .matches_inventory(&normalized.to_supervisor_peer())
                .await
            {
                return Err(RedDBError::InvalidOperation(
                    "candidate is unavailable or has a different inventory".into(),
                ));
            }
            if !self.supervisor.is_control_leader() || !self.supervisor.has_valid_cluster_lease() {
                return Err(RedDBError::ReadOnly(
                    "managed admission requires a leased leader".into(),
                ));
            }
        }
        let event = ClusterCatalogEvent::JoinMember {
            peer: normalized.clone(),
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize JoinMember: {err}")))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(|err| RedDBError::Internal(format!("propose JoinMember: {err}")))?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "JoinMember not committed by supervisor quorum: {}",
                reply.error
            )));
        }

        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        while Instant::now() < deadline {
            self.sync_from_supervisor_log();
            if self.peers.read().contains_key(&normalized.node_id) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        self.apply_catalog_event(event);
        Ok(Some(normalized))
    }

    async fn prepare_joined_member(
        self: &Arc<Self>,
        normalized: &ClusterPeerInfo,
        auto_rebalance: bool,
    ) -> RedDBResult<()> {
        // Push every known collection / hypertable / timeseries DDL to the
        // joining data node so schemas & HypertableRegistry specs are ready
        // before any range backfill arrives.
        if !normalized.is_witness {
            let ddls: Vec<(String, String, String)> = self
                .known_ddl_sqls
                .read()
                .iter()
                .map(|(coll, (sql, shard_col))| (coll.clone(), sql.clone(), shard_col.clone()))
                .collect();
            let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
            for (coll, sql, shard_col) in ddls {
                let req = ClusterDdlSyncRequest {
                    collection: coll,
                    sql,
                    shard_column: shard_col,
                    origin_node_id: self.config.node_id.clone(),
                };
                let _ = self
                    .supervisor
                    .send_replicate_range_ddl_rpc(&normalized.grpc_addr, req, timeout)
                    .await;
            }
            if auto_rebalance {
                // A committed join survives a failed or timed-out copy. Have
                // the next quiet health passes check any remaining imbalance.
                if self.supervisor.inventory_id().is_none() {
                    for range in self.catalog.read().entries() {
                        self.managed.note_displacement(range.collection().as_str());
                    }
                }
                let _ = self.rebalance_cluster_online(None).await?;
            }
        }
        Ok(())
    }

    fn evict_range_if_unowned(
        &self,
        wire: WireRangeOwnership,
        background: Option<&tokio::runtime::Handle>,
    ) -> usize {
        let Ok(runtime) = self.runtime_ref() else {
            return 0;
        };
        let runtime = runtime.clone();
        let catalog = Arc::clone(&self.catalog);
        let local_id = self.local_identity.clone();
        let shard_col = self.shard_column_for(&wire.collection);
        let time_bucket = self.time_bucket_ns_for(&wire.collection);
        let counter = Arc::clone(&self.evicted_range_rows_total);
        let bg_lock = background.map(|_| Arc::clone(&self.background_eviction_lock));
        let range_lock = self.range_write_lock(&wire.collection, wire.range_id);
        let mirrors = Arc::clone(&self.range_mirrors);
        let evict = move || {
            let _bg_guard = bg_lock.as_ref().map(|lock| lock.lock());
            // Same lock order as snapshot and WAL installation. Never wait
            // for an active install while applying a control-log prefix.
            let Some(_write) = range_lock.try_lock() else {
                tracing::debug!(target: "reddb::cluster", collection = %wire.collection,
                    range_id = wire.range_id, "skipped eviction of busy range");
                return 0;
            };
            if mirrors
                .lock()
                .contains_key(&(wire.collection.clone(), wire.range_id))
            {
                tracing::info!(target: "reddb::cluster", collection = %wire.collection,
                    range_id = wire.range_id, epoch = wire.ownership_epoch,
                    "skipped stale eviction after mirror installation started");
                return 0;
            }
            evict_range_if_unowned_impl(
                &runtime,
                &catalog,
                &local_id,
                &wire,
                &shard_col,
                time_bucket,
                &counter,
            )
        };
        if let Some(handle) = background {
            handle.spawn_blocking(evict);
            0
        } else {
            evict()
        }
    }

    /// Evict all local entities in `[slot_start, slot_end)` of `collection`
    /// prior to installing a fenced full-range snapshot so keys deleted while
    /// this replica was offline never resurrect.
    fn evict_range_slot_rows(
        &self,
        collection: &str,
        range_id: u64,
        slot_start: u16,
        slot_end: u16,
    ) -> RedDBResult<usize> {
        let runtime = self.runtime_ref()?;
        // A reset replaces the history even if the replacement reuses the LSN.
        self.recovery_wal.lock().forget_range(collection, range_id);
        let shard_col = self.shard_column_for(collection);
        let time_bucket = self.time_bucket_ns_for(collection);
        let db = runtime.db();
        let store = db.store();
        let Some(coll) = store.get_collection(collection) else {
            return Ok(0);
        };
        let mut to_delete = Vec::new();
        coll.try_scan_for_each(None, usize::MAX, |entity| {
            if let Some(ent_key) =
                extract_entity_shard_key_for_collection(entity, &shard_col, time_bucket)
            {
                let slot = hash_shard_key_to_slot(&ent_key).value();
                if slot >= slot_start && slot < slot_end {
                    to_delete.push(entity.id);
                }
            }
            true
        })
        .map_err(|err| RedDBError::Internal(format!("scan reset {collection}: {err}")))?;
        if to_delete.is_empty() {
            return Ok(0);
        }
        let _guard = LocalExecGuard::enter();
        // These rows leave outside the range WAL stream. Forget the positions
        // first, so a crash in between cannot leave one that overstates them.
        store
            .stage_range_cursor(collection, range_id, None)
            .map_err(|err| RedDBError::Internal(format!("reset {collection} position: {err}")))?;
        store
            .delete_batch(collection, &to_delete)
            .map(|deleted| deleted.len())
            .map_err(|err| RedDBError::Internal(format!("reset {collection} range: {err}")))
    }

    /// Scan all placed collections and evict any local rows belonging to ranges
    /// where this node's role is `RangeRole::NoCopy`.
    pub fn evict_unowned_ranges(&self) -> usize {
        self.sync_from_supervisor_log();
        let targets: Vec<_> = {
            let catalog = self.catalog.read();
            catalog
                .entries()
                .filter(|r| r.role_of(&self.local_identity) == RangeRole::NoCopy)
                .map(WireRangeOwnership::from_range)
                .collect()
        };
        let mut total = 0usize;
        for wire in targets {
            total += self.evict_range_if_unowned(wire, None);
        }
        total
    }

    /// Quarantine (wipe) only the local rows belonging to `(collection, range_id)`
    /// without modifying any other range or collection on this node (ADR 0045
    /// isolated corrupt-range repair primitive).
    pub fn quarantine_local_range_rows(&self, collection: &str, range_id: u64) -> usize {
        self.sync_from_supervisor_log();
        let Ok(coll_id) = CollectionId::new(collection) else {
            return 0;
        };
        let lock = self.range_write_lock(collection, range_id);
        let _write = lock.lock();
        let mirror = self.range_mirror_state(collection, range_id);
        let mut state = mirror.state.lock();
        let bounds = {
            let catalog = self.catalog.read();
            catalog.range(&coll_id, RangeId::new(range_id)).map(|r| {
                let wire = WireRangeOwnership::from_range(r);
                (
                    wire.slot_start,
                    wire.slot_end,
                    r.role_of(&self.local_identity),
                )
            })
        };
        match bounds {
            Some((slot_start, slot_end, role)) => {
                if role == RangeRole::Replica {
                    let Ok(runtime) = self.runtime_ref() else {
                        return 0;
                    };
                    let db = runtime.db();
                    if self
                        .snapshot_installs
                        .begin(
                            db.options().data_path.as_deref(),
                            collection,
                            range_id,
                            slot_end,
                        )
                        .is_err()
                    {
                        return 0;
                    }
                    state.resume_epoch = None;
                    state.snapshot = SnapshotInstall::NeedsReset;
                }
                let removed = self
                    .evict_range_slot_rows(collection, range_id, slot_start, slot_end)
                    .unwrap_or(0);
                tracing::info!(target: "reddb::cluster", %collection, range_id,
                    rows = removed, "quarantined local range rows");
                removed
            }
            None => 0,
        }
    }

    /// Stream a fenced binary full-range snapshot of `(collection, range_id)`
    /// from THIS node (must be owner or hot-mirror) to `target_grpc_addr`.
    /// Returns `(records_sent, snapshot_lsn)`.
    pub async fn stream_range_snapshot_to_peer(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        target_node_id: &str,
        target_grpc_addr: &str,
    ) -> RedDBResult<(u64, u64)> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let range = {
            let catalog = self.catalog.read();
            catalog
                .range(&coll_id, RangeId::new(range_id))
                .cloned()
                .ok_or_else(|| {
                    RedDBError::InvalidOperation(format!(
                        "range {collection}/{range_id} not found for backfill"
                    ))
                })?
        };
        if range.role_of(&self.local_identity) == RangeRole::NoCopy {
            return Err(RedDBError::InvalidOperation(format!(
                "node `{}` holds no copy of {collection}/{range_id} for backfill",
                self.config.node_id
            )));
        }
        // A delayed backfill can reach the former owner after it became a
        // mirror. Never stamp the new owner's authority onto a reset of itself.
        if node_id_from_identity(range.owner()) == target_node_id {
            return Err(RedDBError::InvalidOperation(format!(
                "cannot backfill the current owner of {collection}/{range_id}"
            )));
        }
        self.stream_snapshot(&range, target_node_id, target_grpc_addr, false, None)
            .await
    }

    // Backfill and archive must see the same live rows, including a paged base
    // and its resident overlay. A read failure must abort before the first reset.
    fn snapshot_rows(
        &self,
        store: &UnifiedStore,
        range: &WireRangeOwnership,
        term: u64,
    ) -> RedDBResult<Vec<ChangeRecord>> {
        let collection = &range.collection;
        let Some(coll) = store.get_collection(collection) else {
            return Ok(Vec::new());
        };
        let version = store.format_version();
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let shard = self.shard_column_for(collection);
        let bucket = self.time_bucket_ns_for(collection);
        let mut records = Vec::new();
        let mut interned = Vec::new();
        let mut resident_meta_indices = Vec::new();
        coll.try_for_each_projected_record(
            usize::MAX,
            |_| false,
            |_, entity_opt, cold_meta| {
                let Some(entity) = entity_opt else {
                    return true;
                };
                if !crate::storage::SegmentManager::scan_entity_visible(None, &entity) {
                    return true;
                }
                let Some(key) = extract_entity_shard_key_for_collection(&entity, &shard, bucket)
                else {
                    return true;
                };
                let slot = hash_shard_key_to_slot(&key).value();
                if !(range.slot_start..range.slot_end).contains(&slot) {
                    return true;
                }
                let record_index = records.len();
                let entity_id = entity.id.raw();
                let is_resident = matches!(entity, std::borrow::Cow::Borrowed(_));
                let metadata = if is_resident {
                    resident_meta_indices.push(record_index);
                    None
                } else {
                    cold_meta.map(|m| {
                        crate::replication::cdc::server_json_to_wire_json(
                            crate::application::entity::metadata_to_json(&m),
                        )
                    })
                };
                let (entity_kind, bytes) = match &entity.data {
                    crate::storage::EntityData::TimeSeries(point) if point.series_id.is_some() => {
                        // Resolve the local dictionary once after the scan releases its locks.
                        interned.push((record_index, entity.into_owned()));
                        ("timeseries".to_string(), Vec::new())
                    }
                    _ => snapshot_entity(&entity, version),
                };
                records.push(ChangeRecord {
                    term,
                    lsn: record_index as u64 + 1,
                    timestamp,
                    operation: ChangeOperation::Insert,
                    collection: collection.clone(),
                    entity_id,
                    entity_kind,
                    entity_bytes: Some(bytes),
                    metadata,
                    publication: None,
                    old_key: None,
                    refresh_records: None,
                    range_id: Some(range.range_id),
                    ownership_epoch: Some(range.ownership_epoch),
                });
                true
            },
        )
        .map_err(|err| RedDBError::Internal(format!("scan snapshot {collection}: {err}")))?;
        // The scan callback cannot re-enter the collection. The caller still
        // holds both the range write lock and the mirror installation lock.
        if !interned.is_empty() {
            let mut series_tags = Some(crate::runtime::load_timeseries_series_tags_map(
                store, collection,
            )?);
            for (index, mut entity) in interned {
                inline_mirror_series_tags_cached(store, &mut entity, &mut series_tags)?;
                records[index].entity_bytes =
                    Some(UnifiedStore::serialize_entity(&entity, version));
            }
        }
        for index in resident_meta_indices {
            let id = EntityId::new(records[index].entity_id);
            records[index].metadata = Self::snapshot_metadata(&coll, id)?;
        }
        Ok(records)
    }

    fn scan_snapshot_range(
        &self,
        coll: &crate::storage::SegmentManager,
        range: &WireRangeOwnership,
        mut visit: impl FnMut(&crate::storage::UnifiedEntity),
    ) -> RedDBResult<()> {
        let collection = &range.collection;
        let shard = self.shard_column_for(collection);
        let bucket = self.time_bucket_ns_for(collection);
        coll.try_scan_for_each(None, usize::MAX, |entity| {
            let Some(key) = extract_entity_shard_key_for_collection(entity, &shard, bucket) else {
                return true;
            };
            let slot = hash_shard_key_to_slot(&key).value();
            if (range.slot_start..range.slot_end).contains(&slot) {
                visit(entity);
            }
            true
        })
        .map_err(|err| RedDBError::Internal(format!("scan snapshot {collection}: {err}")))
    }

    fn snapshot_metadata(
        coll: &crate::storage::SegmentManager,
        id: EntityId,
    ) -> RedDBResult<Option<reddb_wire::replication::ChangeRecordJsonValue>> {
        Ok(coll
            .try_get_metadata(id, usize::MAX)
            .map_err(|err| RedDBError::Internal(format!("snapshot metadata: {err}")))?
            .map(|m| {
                crate::replication::cdc::server_json_to_wire_json(
                    crate::application::entity::metadata_to_json(&m),
                )
            }))
    }

    async fn stream_snapshot(
        &self,
        range: &RangeOwnership,
        target_node_id: &str,
        target_grpc_addr: &str,
        filling_vacancy: bool,
        handoff_revision: Option<u64>,
    ) -> RedDBResult<(u64, u64)> {
        let collection = range.collection().as_str();
        let range_id = range.range_id().value();
        let started = Instant::now();
        // Ensure collection/hypertable DDL is installed on target first.
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let ddl_opt = self.known_ddl_sqls.read().get(collection).cloned();
        if let Some((sql, shard_col)) = ddl_opt {
            let req = ClusterDdlSyncRequest {
                collection: collection.to_string(),
                sql,
                shard_column: shard_col,
                origin_node_id: self.config.node_id.clone(),
            };
            let _ = self
                .supervisor
                .send_replicate_range_ddl_rpc(target_grpc_addr, req, timeout)
                .await;
        }

        let wire_cur = WireRangeOwnership::from_range(range);
        let owner_id = wire_cur.owner_id.clone();
        let runtime = self.runtime_ref()?;
        let term = self.supervisor.current_term().max(1);
        let cur_epoch = range.epoch().value();

        // A restarted mirror that recorded its position needs no capture.
        if handoff_revision.is_none()
            && range.owner() == &self.local_identity
            && range.role_of(&node_identity_for_id(target_node_id)) == RangeRole::Replica
            && self.supervisor.has_valid_cluster_lease()
        {
            if let Some((sent, lsn)) = self.try_range_position(range, target_grpc_addr, term).await
            {
                tracing::info!(target: "reddb::cluster", %collection, range_id, target_node_id,
                    lsn, sent, "mirror resumed from its durable position");
                return Ok((sent, lsn));
            }
        }

        // A bounded WAL repair can use election work or warm the index on
        // first contact. Cached hashes never substitute for either WAL digest.
        if filling_vacancy
            && range.owner() == &self.local_identity
            && self.supervisor.has_valid_cluster_lease()
        {
            let check = || self.range_hashes(range, &wire_cur, false);
            let prepared = if tokio::runtime::Handle::try_current()
                .is_ok_and(|rt| rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
            {
                tokio::task::block_in_place(check)
            } else {
                check()
            };
            if let Some((lsn, hashes)) = prepared {
                let base = wal_recovery::WalBase::Verified(range, hashes);
                if lsn > 0 {
                    if let Some(sent) = self
                        .try_range_wal(&wire_cur, target_grpc_addr, term, lsn, base)
                        .await
                    {
                        tracing::info!(target: "reddb::cluster", %collection, range_id, target_node_id,
                            lsn, sent, "mirror resumed from verified range hashes");
                        return Ok((sent, lsn));
                    }
                }
            }
        }

        // Briefly hold the per-range write lock ONLY to capture an atomic
        // `(snapshot_lsn, entities)` view so subsequent live writes strictly
        // follow `snapshot_lsn + 1` with zero gaps and zero stalls on peers!
        let range_lock = self.range_write_lock(collection, range_id);
        let capture = || {
            let waiting = Instant::now();
            let write_state = range_lock.lock();
            // A transfer may have waited on DDL since its first observation.
            // Ordinary repair must still run to unblock a waiting writer.
            if let Some(revision) = handoff_revision {
                if write_state.handoff_revision()? != revision {
                    return Err(RedDBError::InvalidOperation(
                        "range changed during handoff".into(),
                    ));
                }
            }
            if self
                .catalog
                .read()
                .range(range.collection(), range.range_id())
                != Some(range)
            {
                return Err(RedDBError::InvalidOperation(format!(
                    "placement changed before backfill of {collection}/{range_id}"
                )));
            }
            // A mirror may also be a backfill source. Serialize its scan with
            // incoming chunks so it cannot export a partial base.
            let mirror = self.range_mirror_state(collection, range_id);
            let state = mirror.state.lock();
            if !matches!(state.snapshot, SnapshotInstall::Idle)
                || self.range_install_incomplete(collection, range_id)
            {
                return Err(RedDBError::InvalidOperation(format!(
                    "snapshot incomplete for {collection}/{range_id}"
                )));
            }
            let snap_lsn = self.local_range_applied_lsn(collection, range_id);
            let lock_ms = waiting.elapsed().as_millis() as u64;
            let records = self.snapshot_rows(&runtime.db().store(), &wire_cur, term)?;
            Ok((snap_lsn, records, lock_ms))
        };
        // The receiver needs these same RPC workers for live acknowledgements.
        // Hand off the runtime worker before a cold scan or a blocking range lock.
        let (snapshot_lsn, snapshot_records, lock_ms) = if tokio::runtime::Handle::try_current()
            .is_ok_and(|rt| rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
        {
            tokio::task::block_in_place(capture)?
        } else {
            capture()?
        };

        let total_sent = snapshot_records.len() as u64;
        let capture_ms = started.elapsed().as_millis() as u64;
        if range.owner() == &self.local_identity
            && (filling_vacancy
                || range.role_of(&node_identity_for_id(target_node_id)) == RangeRole::Replica)
            && snapshot_lsn > 0
            && self.supervisor.has_valid_cluster_lease()
        {
            if let Some(sent) = self
                .try_range_wal(
                    &wire_cur,
                    target_grpc_addr,
                    term,
                    snapshot_lsn,
                    wal_recovery::WalBase::Rows(&snapshot_records),
                )
                .await
            {
                tracing::info!(target: "reddb::cluster", %collection, range_id, target_node_id,
                    snapshot_lsn, sent, total_sent, lock_ms, capture_ms, wal_ms = started.elapsed().as_millis() as u64 - capture_ms,
                    "mirror resumed from logical WAL");
                return Ok((sent, snapshot_lsn));
            }
        }
        let batches = snapshot_batches::stream(
            snapshot_records,
            ClusterRangeBatchRequest {
                collection: collection.to_string(),
                range_id,
                term,
                ownership_epoch: cur_epoch,
                owner_id,
                snapshot_watermark_lsn: snapshot_lsn,
                ..Default::default()
            },
            crate::transport::grpc_max_message_bytes(),
        )?;
        for (idx, req) in batches.enumerate() {
            let req = req?;
            let is_final = req.snapshot_final;
            let reply = self
                .supervisor
                .send_replicate_range_batch_rpc(target_grpc_addr, req, SNAPSHOT_CHUNK_TIMEOUT)
                .await
                .map_err(|err| {
                    RedDBError::Internal(format!(
                        "backfill {collection}/{range_id} chunk {idx} to {target_node_id}: {err}"
                    ))
                })?;
            if !reply.accepted || (is_final && reply.range_applied_lsn < snapshot_lsn) {
                return Err(RedDBError::Internal(format!(
                    "backfill {collection}/{range_id} on {target_node_id}: expected LSN {snapshot_lsn}, got {} ({})",
                    reply.range_applied_lsn, reply.error
                )));
            }
        }
        Ok((total_sent, snapshot_lsn))
    }

    /// Handle inbound `RedDbSupervisor::BackfillRange` RPC by streaming a
    /// fenced binary snapshot of `(collection, range_id)` to `target_grpc_addr`.
    pub async fn handle_backfill_range(
        self: &Arc<Self>,
        req: ClusterBackfillRangeRequest,
    ) -> ClusterBackfillRangeReply {
        // A versioned request without a legacy address asks the owner to
        // commit the mirror change. An empty previous ID fills a vacant slot.
        let replace = !req.replace_mirror_id.is_empty()
            || (req.expected_catalog_version != 0 && req.target_grpc_addr.is_empty());
        let result = if replace {
            self.replace_hot_mirror(&req).await
        } else {
            self.stream_range_snapshot_to_peer(
                &req.collection,
                req.range_id,
                &req.target_node_id,
                &req.target_grpc_addr,
            )
            .await
        };
        match result {
            Ok((records_sent, snapshot_lsn)) => ClusterBackfillRangeReply {
                ok: true,
                records_sent,
                snapshot_lsn,
                error: String::new(),
                mirror_replaced: replace,
            },
            Err(err) => ClusterBackfillRangeReply {
                error: err.to_string(),
                ..Default::default()
            },
        }
    }

    /// Ask `source_node_id` (either local or via `BackfillRange` RPC) to stream
    /// a full fenced range snapshot of `(collection, range_id)` to `target_node_id`.
    async fn backfill_range_from_source(
        self: &Arc<Self>,
        expected: &RangeOwnership,
        target_node_id: &str,
        fill_version: Option<u64>,
        handoff_revision: Option<u64>,
    ) -> RedDBResult<(u64, u64)> {
        let collection = expected.collection().as_str();
        let range_id = expected.range_id().value();
        let source_node_id = node_id_from_identity(expected.owner());
        let target_peer = self.peer_info(target_node_id).ok_or_else(|| {
            RedDBError::InvalidOperation(format!("unknown backfill target `{target_node_id}`"))
        })?;
        struct Backfill<'a> {
            active: &'a Mutex<BTreeSet<(String, String, u64)>>,
            key: (String, String, u64),
        }
        impl Drop for Backfill<'_> {
            fn drop(&mut self) {
                self.active.lock().remove(&self.key);
            }
        }
        // If a transfer won the race, never reset the new owner's rows.
        // Serialize only the reservation, never the copy or a nested proposal.
        let placement = self.placement_proposal.lock().await;
        self.sync_from_supervisor_log();
        if self
            .catalog
            .read()
            .range(expected.collection(), expected.range_id())
            != Some(expected)
        {
            return Err(RedDBError::InvalidOperation(format!(
                "placement changed before backfill of {collection}/{range_id}"
            )));
        }
        let key = (target_node_id.to_owned(), collection.to_owned(), range_id);
        if !self.active_backfills.lock().insert(key.clone()) {
            return Err(RedDBError::InvalidOperation(format!(
                "backfill already active for {collection}/{range_id} on {target_node_id}"
            )));
        }
        let _guard = Backfill {
            active: &self.active_backfills,
            key,
        };
        drop(placement);
        let req = ClusterBackfillRangeRequest {
            collection: collection.to_string(),
            range_id,
            target_node_id: target_node_id.to_string(),
            target_grpc_addr: if fill_version.is_some() {
                String::new()
            } else {
                target_peer.grpc_addr
            },
            expected_catalog_version: fill_version.unwrap_or_default(),
            ..Default::default()
        };
        if source_node_id == self.config.node_id {
            if fill_version.is_some() {
                return self.replace_hot_mirror(&req).await;
            }
            if handoff_revision.is_some() {
                return self
                    .stream_snapshot(
                        expected,
                        target_node_id,
                        &req.target_grpc_addr,
                        false,
                        handoff_revision,
                    )
                    .await;
            }
            return self
                .stream_range_snapshot_to_peer(
                    collection,
                    range_id,
                    target_node_id,
                    &req.target_grpc_addr,
                )
                .await;
        }
        let source_peer = self.peer_info(&source_node_id).ok_or_else(|| {
            RedDBError::InvalidOperation(format!("unknown backfill source `{source_node_id}`"))
        })?;
        let reply = self
            .supervisor
            .send_backfill_range_rpc(
                &source_peer.grpc_addr,
                req,
                if self.paged_proof(collection) {
                    BACKFILL_TIMEOUT * 3
                } else {
                    BACKFILL_TIMEOUT
                },
            )
            .await
            .map_err(|err| {
                RedDBError::Internal(format!(
                    "remote BackfillRange {collection}/{range_id} from {source_node_id} -> {target_node_id}: {err}"
                ))
            })?;
        // A legacy source can only perform the copy. Never publish that
        // snapshot as a mirror without the owner's joint-write barrier.
        if !reply.ok || (fill_version.is_some() && !reply.mirror_replaced) {
            return Err(RedDBError::Internal(format!(
                "remote BackfillRange {collection}/{range_id} failed: {}",
                reply.error
            )));
        }
        Ok((reply.records_sent, reply.snapshot_lsn))
    }

    // A missing heartbeat can be transient. A local, fenced restart that is
    // waiting for a WAL probe cannot advance on its own. Skip only the lag
    // observation delay, leaving the owner's and receiver's checks in place.
    fn restart_probe_ready(&self, range: &RangeOwnership, replica: &str) -> bool {
        let collection = range.collection().as_str();
        let id = range.range_id().value();
        if replica != self.config.node_id || !self.range_install_incomplete(collection, id) {
            return false;
        }
        let key = (collection.to_owned(), id);
        let Some(mirror) = self.range_mirrors.lock().get(&key).cloned() else {
            return false;
        };
        let Some(state) = mirror.state.try_lock() else {
            return false;
        };
        state.resume_epoch == Some(range.epoch().value())
            && state.pending.is_empty()
            && matches!(state.snapshot, SnapshotInstall::Idle)
    }

    /// Automatic cluster self-healing & rejoin catch-up run periodically by the
    /// Supervisor leader without blocking heartbeats:
    /// 1. **Under-replicated range repair:** if a range has fewer live hot-mirrors
    ///    than `min(RF - 1, live_data_nodes - 1)` (e.g., after a node kill in a
    ///    4+ node cluster, OR after a killed node restarts in a 3-node cluster),
    ///    backfill a healthy candidate node via `BackfillRange` and commit
    ///    `UpdateRange` restoring full `RF`.
    /// 2. **Post-crash / lagging hot-mirror catch-up:** if a live hot-mirror's
    ///    advertised watermark lags behind its range owner (e.g., restarted node
    ///    missed writes while down), stream a fenced binary snapshot from the
    ///    owner to bring it to 100% exact row parity.
    pub async fn reconcile_cluster_health(self: &Arc<Self>) {
        if !self.supervisor.is_control_leader() || self.supervisor.is_stopped() {
            return;
        }
        // Avoid premature churn during initial cluster bootstrap.
        let min_boot_ms = self.config.failover_unreachable_ms.max(250);
        let elapsed_ms = self.booted_at.elapsed().as_millis() as u64;
        if elapsed_ms < min_boot_ms {
            return;
        }
        if self
            .reconcile_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        struct ResetFlag<'a>(&'a AtomicBool);
        impl Drop for ResetFlag<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = ResetFlag(&self.reconcile_in_progress);

        self.sync_from_supervisor_log();
        let live_remote = self
            .supervisor
            .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
        let all_data_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness)
            .cloned()
            .collect();
        let live_data_ids: Vec<String> = all_data_peers
            .iter()
            .filter(|p| p.node_id == self.config.node_id || live_remote.contains(&p.node_id))
            .map(|p| p.node_id.clone())
            .collect();
        let live_set: BTreeSet<String> = live_data_ids.iter().cloned().collect();
        let all_present = live_data_ids.len() == all_data_peers.len();
        if !all_present {
            self.managed.reset_stability();
        }
        if !self.repair_slots.start_pass(elapsed_ms, &live_set) || live_data_ids.len() < 2 {
            return;
        }
        let peer_wms = self.supervisor.peer_range_watermarks();
        let local_wms = self.range_watermarks.read().clone();

        let ranges: Vec<RangeOwnership> = self.catalog.read().entries().cloned().collect();
        if ranges.is_empty() {
            if self.supervisor.inventory_id().is_some() {
                self.reconcile_membership(&live_set).await;
            }
            return;
        }

        // Count current mirror load per node so under-replicated repairs spread
        // evenly across healthy data members.
        let mut replica_load: BTreeMap<String, usize> = BTreeMap::new();
        for id in &live_data_ids {
            replica_load.insert(id.clone(), 0);
        }
        for r in &ranges {
            let owner_id = node_id_from_identity(r.owner());
            if let Some(c) = replica_load.get_mut(&owner_id) {
                *c += 1;
            }
            for rep in r.hot_mirror_replicas() {
                let rep_id = node_id_from_identity(rep);
                if let Some(c) = replica_load.get_mut(&rep_id) {
                    *c += 1;
                }
            }
        }

        // Reserve work before issuing RPCs. An existing mirror can be the
        // only remaining quorum partner if another owner dies during rejoin.
        #[derive(Clone)]
        enum Repair {
            Add(Vec<NodeIdentity>),
            CatchUp {
                owner_lsn: u64,
                reported: Option<u64>,
                not_before: Instant,
            },
        }
        // Bound the plan independently of the number of active transfers.
        const MAX_REPAIRS_PER_PASS: usize = 16;
        let cursor = self.repair_cursor.swap(0, Ordering::Relaxed) as usize;
        let mut repairs = Vec::new();
        let mut observed = 0;
        let term = self.supervisor.current_term();
        for (index, range) in repair_order(ranges, &live_set, cursor) {
            let full = repairs.len() >= MAX_REPAIRS_PER_PASS;
            if full {
                // Start tracking lag for at most one more window before we
                // copy. The next pass still checks placement and progress.
                if observed == 0 {
                    self.repair_cursor.store(index as u64, Ordering::Relaxed);
                }
                if observed == MAX_REPAIRS_PER_PASS {
                    break;
                }
                observed += 1;
            }
            if !self.supervisor.is_control_leader() {
                break;
            }
            let coll_name = range.collection().as_str().to_string();
            let rid = range.range_id().value();
            let owner_id = node_id_from_identity(range.owner());
            if !live_set.contains(&owner_id) {
                continue;
            }

            let owner_lsn = if owner_id == self.config.node_id {
                local_wms
                    .get(&(coll_name.clone(), rid))
                    .map(|&(_, lsn, _)| lsn)
                    .unwrap_or(0)
            } else {
                peer_wms
                    .get(&(owner_id.clone(), coll_name.clone(), rid))
                    .map(|&(_, lsn)| lsn)
                    .unwrap_or(0)
            };

            let target_rf = range
                .placement()
                .replication_factor()
                .max(1)
                .min(live_data_ids.len());
            let desired_mirrors = target_rf.saturating_sub(1);
            let live_mirrors: Vec<NodeIdentity> = range
                .hot_mirror_replicas()
                .iter()
                .filter(|rep| live_set.contains(&node_id_from_identity(rep)))
                .cloned()
                .collect();

            // 1. Under-replicated repair (node death in 4+ node cluster OR
            //    restarted node returning to a 3-node cluster after failover).
            if live_mirrors.len() < desired_mirrors {
                if full {
                    continue;
                }
                let mut current_holders: BTreeSet<String> = BTreeSet::new();
                current_holders.insert(owner_id.clone());
                for rep in &live_mirrors {
                    current_holders.insert(node_id_from_identity(rep));
                }
                let candidate = live_data_ids
                    .iter()
                    .filter(|id| !current_holders.contains(*id))
                    .min_by_key(|id| {
                        (
                            self.failure_domains
                                .occupied(id, current_holders.iter().map(String::as_str)),
                            replica_load.get(*id).copied().unwrap_or(0),
                            id.as_str(),
                        )
                    })
                    .cloned();
                if let Some(candidate) = candidate {
                    *replica_load.entry(candidate.clone()).or_insert(0) += 1;
                    repairs.push((
                        (candidate, coll_name, rid),
                        range,
                        Repair::Add(live_mirrors),
                    ));
                    continue;
                }
            }

            // 2. Lagging / freshly-restarted hot-mirror catch-up.
            // A restarted owner may have a complete base but no new writes.
            // Only an explicit owner watermark can repair a missing mirror.
            if owner_lsn == 0 && self.promotion_watermark(&range, &owner_id).is_none() {
                continue;
            }
            let now = Instant::now();
            for rep in &live_mirrors {
                let rep_id = node_id_from_identity(rep);
                let reported = if rep_id == self.config.node_id {
                    self.promotion_watermark(&range, &rep_id)
                        .map(|(_, lsn)| lsn)
                } else {
                    peer_wms
                        .get(&(rep_id.clone(), coll_name.clone(), rid))
                        .map(|&(_, lsn)| lsn)
                };
                let rep_lsn = reported.unwrap_or(0);
                let lag_key = (rep_id.clone(), coll_name.clone(), rid);
                if reported.is_some_and(|lsn| lsn >= owner_lsn) {
                    self.lag_first_seen.lock().remove(&lag_key);
                    continue;
                }
                let grace = if reported.is_none() && self.restart_probe_ready(&range, &rep_id) {
                    Duration::ZERO
                } else {
                    active_mirror_stall_grace(rep_lsn, self.config.failover_unreachable_ms)
                };
                let not_before = {
                    let mut lag = self.lag_first_seen.lock();
                    let (since, last) = lag.entry(lag_key.clone()).or_insert((now, rep_lsn));
                    if rep_lsn > *last {
                        *since = now;
                        *last = rep_lsn;
                    }
                    let Some(deadline) = since.checked_add(grace) else {
                        continue;
                    };
                    deadline
                };
                // Queuing a missing watermark still respects its not_before deadline.
                if !full && (reported.is_none() || now >= not_before) {
                    repairs.push((
                        lag_key,
                        range,
                        Repair::CatchUp {
                            owner_lsn,
                            reported,
                            not_before,
                        },
                    ));
                    break;
                }
            }
        }

        // Serialize membership proposals, and discard a plan if the leader
        // or placement changed during I/O.
        let repairs_this_pass = repairs.len();
        let replacement_members = if !all_present && self.supervisor.inventory_id().is_none() {
            all_data_peers.len()
        } else {
            0
        };
        let catalog_writer = tokio::sync::Mutex::new(());
        let transfer = |(key, range, repair): ((String, String, u64), RangeOwnership, Repair)| {
            let writer = &catalog_writer;
            async move {
                let (replica, collection, rid) = &key;
                let valid = || {
                    self.supervisor.is_control_leader()
                        && self.supervisor.current_term() == term
                        && !self.supervisor.is_stopped()
                        && self
                            .catalog
                            .read()
                            .range(range.collection(), range.range_id())
                            == Some(&range)
                };
                if let Repair::CatchUp {
                    reported,
                    not_before,
                    ..
                } = &repair
                {
                    if let Some(delay) = not_before.checked_duration_since(Instant::now()) {
                        tokio::time::sleep(delay).await;
                    }
                    // A delayed heartbeat or live WAL may have caught up while
                    // earlier ranges transferred. Never reset a moving target.
                    let current = self
                        .promotion_watermark(&range, replica)
                        .map(|(_, lsn)| lsn);
                    if current != *reported {
                        self.lag_first_seen.lock().remove(&key);
                        return;
                    }
                }
                if !valid() || self.active_backfills.lock().contains(&key) {
                    return;
                }
                let owner = node_id_from_identity(range.owner());
                let start = Instant::now();
                // A vacancy created by failover is filled on the owner.
                // Only the owner can compare the snapshot with its current
                // LSN and start joint writes under the same range lock.
                let fill_version = (matches!(&repair, Repair::Add(_))
                    && range.compressed_archive_replicas().is_empty()
                    && range.hot_mirror_replicas().len() + 1
                        < range.placement().replication_factor())
                .then(|| range.version().value());
                let result = self
                    .backfill_range_from_source(&range, replica, fill_version, None)
                    .await;
                self.lag_first_seen.lock().remove(&key);
                if let Err(error) = result {
                    tracing::warn!(
                        target: "reddb::cluster", %collection, range_id = *rid, %owner,
                        %replica, %error, "self-healing backfill failed"
                    );
                    return;
                }
                let copy_ms = start.elapsed().as_millis() as u64;
                match repair {
                    Repair::Add(_) if fill_version.is_some() => {
                        self.sync_from_supervisor_log();
                        tracing::info!(
                            target: "reddb::cluster", %collection, range_id = *rid, %owner,
                            added_replica = %replica, copy_ms, "self-healing restored hot-mirror replica"
                        );
                    }
                    Repair::Add(mut mirrors) => {
                        let _guard = writer.lock().await;
                        if !valid() {
                            return;
                        }
                        mirrors.push(node_identity_for_id(replica));
                        let event = ClusterCatalogEvent::UpdateRange {
                            range: WireRangeOwnership::from_range(&range.update_replicas(mirrors)),
                        };
                        let Ok(payload) = serde_json::to_vec(&event) else {
                            return;
                        };
                        let reply = self
                            .supervisor
                            .propose_to_leader(
                                DurableControlPlaneKind::OwnershipTransition,
                                payload,
                            )
                            .await;
                        if !matches!(reply, Ok(ref r) if r.committed) {
                            tracing::warn!(
                                target: "reddb::cluster", %collection, range_id = *rid,
                                added_replica = %replica, ?reply, "self-healing UpdateRange proposal failed"
                            );
                            return;
                        }
                        self.sync_from_supervisor_log();
                        if replacement_members > range.placement().replication_factor() {
                            self.managed.note_displacement(collection);
                        }
                        tracing::info!(
                            target: "reddb::cluster", %collection, range_id = *rid, %owner,
                            added_replica = %replica, copy_ms, "self-healing restored hot-mirror replica"
                        );
                    }
                    Repair::CatchUp {
                        owner_lsn,
                        reported,
                        ..
                    } => {
                        tracing::info!(
                            target: "reddb::cluster", %collection, range_id = *rid, %owner,
                            %replica, owner_lsn, replica_lsn = reported.unwrap_or(0), copy_ms,
                            "self-healing caught up lagging hot-mirror replica"
                        );
                    }
                }
                self.healed_ranges_total.fetch_add(1, Ordering::Relaxed);
            }
        };
        self.repair_slots
            .run(
                repairs,
                all_present && live_data_ids.len() >= 3,
                |(key, range, _)| self.blocks_live_wal(key) || self.blocks_batch(range),
                transfer,
            )
            .await;

        // 3. Automated cold-tier Reed-Solomon archival, retention rotation,
        //    and hot-range online auto-split (bounded so background policy work
        //    never competes with crash recovery or hot-path writes).
        if repairs_this_pass == 0 && self.supervisor.is_control_leader() {
            if self.supervisor.inventory_id().is_some() {
                self.reconcile_membership(&live_set).await;
            } else if all_present && self.supervisor.current_term() == term {
                self.reconcile_return(&live_data_ids, term).await;
            }
            self.reconcile_tiering_and_auto_split(&live_set, &local_wms, &peer_wms)
                .await;
        }
    }

    fn local_range_live_row_count(
        &self,
        collection: &str,
        slot_start: u16,
        slot_end: u16,
    ) -> Option<u64> {
        let rt = self.runtime_ref().ok()?;
        let db = rt.db();
        let store = db.store();
        let coll = store.get_collection(collection)?;
        let shard_col = self.shard_column_for(collection);
        let time_bucket = self.time_bucket_ns_for(collection);
        let mut count = 0u64;
        coll.try_scan_for_each(None, usize::MAX, |entity| {
            if entity.xmax == 0 {
                if let Some(ent_key) =
                    extract_entity_shard_key_for_collection(entity, &shard_col, time_bucket)
                {
                    let slot = hash_shard_key_to_slot(&ent_key).value();
                    if slot >= slot_start && slot < slot_end {
                        count += 1;
                    }
                }
            }
            true
        })
        .ok()?;
        Some(count)
    }

    async fn reconcile_tiering_and_auto_split(
        self: &Arc<Self>,
        live_set: &BTreeSet<String>,
        local_wms: &HashMap<(String, u64), (u64, u64, u64)>,
        peer_wms: &HashMap<(String, String, u64), (u64, u64)>,
    ) {
        let policies: Vec<WireTieringPolicy> = self
            .tiering_policies
            .read()
            .values()
            .filter(|p| p.enabled)
            .cloned()
            .collect();
        if policies.is_empty() {
            return;
        }

        // Pass A: Hot-range automatic online split (max 1 per pass).
        'split_policies: for policy in &policies {
            if policy.auto_split_rows == 0 {
                continue;
            }
            let Ok(coll_id) = CollectionId::new(&policy.collection) else {
                continue;
            };
            let mut candidates: Vec<RangeOwnership> =
                self.catalog.read().ranges_for(&coll_id).cloned().collect();
            candidates.sort_by_key(|r| r.range_id().value());

            for range in candidates {
                if !self.supervisor.is_control_leader() {
                    break 'split_policies;
                }
                let owner_id = node_id_from_identity(range.owner());
                if !live_set.contains(&owner_id) {
                    continue;
                }
                let wire = WireRangeOwnership::from_range(&range);
                if wire.slot_end.saturating_sub(wire.slot_start) < 2 {
                    continue;
                }
                let rid = wire.range_id;
                let owner_lsn = if owner_id == self.config.node_id {
                    local_wms
                        .get(&(policy.collection.clone(), rid))
                        .map(|&(_, lsn, _)| lsn)
                        .unwrap_or(0)
                } else {
                    peer_wms
                        .get(&(owner_id.clone(), policy.collection.clone(), rid))
                        .map(|&(_, lsn)| lsn)
                        .unwrap_or(0)
                };
                let row_count = if range.role_of(&self.local_identity) != RangeRole::NoCopy {
                    self.local_range_live_row_count(
                        &policy.collection,
                        wire.slot_start,
                        wire.slot_end,
                    )
                    .unwrap_or(0)
                } else if owner_lsn >= policy.auto_split_rows {
                    self.fetch_authoritative_range_archive(&policy.collection, rid)
                        .await
                        .map(|e| e.records_count)
                        .unwrap_or(0)
                } else {
                    0
                };
                if row_count < policy.auto_split_rows {
                    continue;
                }

                // A fresh child has inherited rows but starts at LSN zero.
                // Resetting a live mirror for immediate handoff can race the
                // first writes. Leave owner changes to the rebalance pass.
                match self.split_range_online(&policy.collection, rid, None).await {
                    Ok((_retained, moved)) => {
                        self.auto_splits_total.fetch_add(1, Ordering::Relaxed);
                        tracing::info!(
                            target: "reddb::cluster",
                            collection = %policy.collection,
                            parent_range_id = rid,
                            new_range_id = moved.range_id,
                            row_count,
                            threshold = policy.auto_split_rows,
                            owner = %owner_id,
                            "tiering policy auto-split hot range"
                        );
                        break 'split_policies;
                    }
                    Err(err) => {
                        tracing::warn!(
                            target: "reddb::cluster",
                            collection = %policy.collection,
                            range_id = rid,
                            error = %err,
                            "tiering policy auto-split failed"
                        );
                    }
                }
            }
        }

        // Pass B: Automated cold-tier Reed-Solomon archival & retention GC (max 1 per pass).
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        'seal_policies: for policy in &policies {
            if policy.seal_interval_ms == 0 {
                continue;
            }
            let needed_nodes = usize::from(policy.data_shards) + usize::from(policy.parity_shards);
            if needed_nodes == 0 || live_set.len() < needed_nodes {
                continue;
            }
            let Ok(coll_id) = CollectionId::new(&policy.collection) else {
                continue;
            };
            let existing_archives: Vec<WireRangeArchiveManifest> = self
                .range_archives
                .read()
                .values()
                .filter(|a| a.collection == policy.collection)
                .cloned()
                .collect();
            let mut latest_by_range: HashMap<u64, WireRangeArchiveManifest> = HashMap::new();
            for arch in existing_archives {
                latest_by_range
                    .entry(arch.range_id)
                    .and_modify(|cur| {
                        if (arch.created_at_ms, arch.watermark_lsn)
                            > (cur.created_at_ms, cur.watermark_lsn)
                        {
                            *cur = arch.clone();
                        }
                    })
                    .or_insert(arch);
            }

            let mut ranges: Vec<RangeOwnership> =
                self.catalog.read().ranges_for(&coll_id).cloned().collect();
            // Seal unarchived ranges first, then oldest-sealed ranges in round-robin order.
            ranges.sort_by_key(|r| {
                let rid = r.range_id().value();
                (
                    latest_by_range
                        .get(&rid)
                        .map(|a| a.created_at_ms)
                        .unwrap_or(0),
                    rid,
                )
            });

            for range in ranges {
                if !self.supervisor.is_control_leader() {
                    break 'seal_policies;
                }
                let owner_id = node_id_from_identity(range.owner());
                if !live_set.contains(&owner_id) {
                    continue;
                }
                let wire = WireRangeOwnership::from_range(&range);
                let rid = wire.range_id;
                let owner_lsn = if owner_id == self.config.node_id {
                    local_wms
                        .get(&(policy.collection.clone(), rid))
                        .map(|&(_, lsn, _)| lsn)
                        .unwrap_or(0)
                } else {
                    peer_wms
                        .get(&(owner_id.clone(), policy.collection.clone(), rid))
                        .map(|&(_, lsn)| lsn)
                        .unwrap_or(0)
                };
                let local_rows = if range.role_of(&self.local_identity) != RangeRole::NoCopy {
                    self.local_range_live_row_count(
                        &policy.collection,
                        wire.slot_start,
                        wire.slot_end,
                    )
                } else {
                    None
                };

                if let Some(latest) = latest_by_range.get(&rid) {
                    if now_ms.saturating_sub(latest.created_at_ms) < policy.seal_interval_ms {
                        continue;
                    }
                    let changed = owner_lsn > latest.watermark_lsn
                        || local_rows.is_some_and(|cnt| cnt != latest.records_count)
                        || (range.epoch().value() > latest.ownership_epoch && owner_lsn > 0);
                    if !changed {
                        continue;
                    }
                }

                let estimated_rows = local_rows.unwrap_or(owner_lsn);
                if estimated_rows < policy.min_rows {
                    continue;
                }

                let seq = self.auto_seal_seq.fetch_add(1, Ordering::Relaxed) + 1;
                let safe_coll: String = policy
                    .collection
                    .chars()
                    .map(|c| {
                        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                            c
                        } else {
                            '_'
                        }
                    })
                    .collect();
                let archive_id = format!("auto-{safe_coll}-r{rid}-{now_ms}-{seq}");
                match self
                    .seal_range_to_erasure_archive(
                        &policy.collection,
                        rid,
                        policy.data_shards,
                        policy.parity_shards,
                        Some(archive_id),
                    )
                    .await
                {
                    Ok(manifest) => {
                        self.auto_sealed_archives_total
                            .fetch_add(1, Ordering::Relaxed);
                        if policy.retain_archives_max > 0 {
                            let mut same_range: Vec<WireRangeArchiveManifest> = self
                                .range_archives
                                .read()
                                .values()
                                .filter(|a| a.collection == policy.collection && a.range_id == rid)
                                .cloned()
                                .collect();
                            same_range.sort_by(|a, b| {
                                (a.created_at_ms, a.watermark_lsn, a.archive_id.as_str()).cmp(&(
                                    b.created_at_ms,
                                    b.watermark_lsn,
                                    b.archive_id.as_str(),
                                ))
                            });
                            let excess = same_range
                                .len()
                                .saturating_sub(policy.retain_archives_max as usize);
                            for old in same_range.into_iter().take(excess) {
                                let _ = self.delete_erasure_archive(&old.archive_id).await;
                            }
                        }
                        tracing::info!(
                            target: "reddb::cluster",
                            collection = %policy.collection,
                            range_id = rid,
                            archive_id = %manifest.archive_id,
                            records = manifest.records_count,
                            erasure_bytes = manifest.total_erasure_bytes,
                            "tiering policy auto-sealed cold-tier erasure archive"
                        );
                        break 'seal_policies;
                    }
                    Err(err) => {
                        tracing::warn!(
                            target: "reddb::cluster",
                            collection = %policy.collection,
                            range_id = rid,
                            error = %err,
                            "tiering policy auto-seal failed"
                        );
                    }
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Cold-tier Reed-Solomon Erasure Coding, Live ArchiveReplica, and
    // Physical Single-Range Backup / Isolated Corrupt-Range Repair (Phase G)
    // -------------------------------------------------------------------------

    /// Root directory where this data node persists local Reed-Solomon
    /// cold-tier archive shards (`<node_data_dir>/archive_shards`).
    pub fn archive_shards_root(&self) -> PathBuf {
        if let Ok(rt) = self.runtime_ref() {
            if let Some(data_path) = rt.db().options().data_path.as_ref() {
                if let Some(parent) = data_path.parent() {
                    return parent.join("archive_shards");
                }
            }
        }
        reddb_file::host::temp_dir().join(format!(
            "reddb-archive-shards-{}-{}",
            std::process::id(),
            sanitize_archive_segment(&self.config.node_id, "node_id")
                .unwrap_or_else(|_| "node".to_string())
        ))
    }

    /// Canonical on-disk path for one erasure shard stored on this node:
    /// `<archive_shards_root>/<collection>/range_<range_id>/<archive_id>/shard_<idx>.rds`.
    pub fn archive_shard_file_path(
        &self,
        collection: &str,
        range_id: u64,
        archive_id: &str,
        shard_index: u32,
    ) -> Result<PathBuf, String> {
        let coll = sanitize_archive_segment(collection, "collection")?;
        let aid = sanitize_archive_segment(archive_id, "archive_id")?;
        Ok(self
            .archive_shards_root()
            .join(coll)
            .join(format!("range_{range_id}"))
            .join(aid)
            .join(format!("shard_{shard_index}.rds")))
    }

    /// List all replicated cold-tier range archive manifests known to this node.
    pub fn list_range_archives(
        &self,
        filter_collection: Option<&str>,
    ) -> Vec<WireRangeArchiveManifest> {
        self.sync_from_supervisor_log();
        self.range_archives
            .read()
            .values()
            .filter(|m| filter_collection.is_none_or(|c| c.is_empty() || m.collection == c))
            .cloned()
            .collect()
    }

    /// Handle inbound `RedDbSupervisor::StoreArchiveShard` RPC.
    pub fn handle_store_archive_shard(
        &self,
        req: ClusterArchiveShardStoreRequest,
    ) -> ClusterArchiveShardStoreReply {
        let decoded = match ErasureShard::decode_file(&req.shard_file_bytes) {
            Ok(s) => s,
            Err(err) => {
                return ClusterArchiveShardStoreReply {
                    ok: false,
                    bytes_written: 0,
                    local_path: String::new(),
                    error: format!("invalid erasure shard payload: {err}"),
                };
            }
        };
        if !decoded.verify_shard_crc() {
            return ClusterArchiveShardStoreReply {
                ok: false,
                bytes_written: 0,
                local_path: String::new(),
                error: "erasure shard failed CRC32 verification on write".to_string(),
            };
        }
        let path = match self.archive_shard_file_path(
            &req.collection,
            req.range_id,
            &req.archive_id,
            req.shard_index,
        ) {
            Ok(p) => p,
            Err(err) => {
                return ClusterArchiveShardStoreReply {
                    ok: false,
                    bytes_written: 0,
                    local_path: String::new(),
                    error: err,
                };
            }
        };
        match write_file_atomic(&path, &req.shard_file_bytes) {
            Ok(written) => ClusterArchiveShardStoreReply {
                ok: true,
                bytes_written: written,
                local_path: path.to_string_lossy().into_owned(),
                error: String::new(),
            },
            Err(err) => ClusterArchiveShardStoreReply {
                ok: false,
                bytes_written: 0,
                local_path: String::new(),
                error: err,
            },
        }
    }

    /// Handle inbound `RedDbSupervisor::FetchArchiveShard` RPC.
    ///
    /// Returns raw on-disk shard bytes without swallowing bit-rot here so the
    /// caller's Reed-Solomon decoder detects corrupted shards via per-shard
    /// CRC32 and heals them automatically from surviving parity shards.
    pub fn handle_fetch_archive_shard(
        &self,
        req: ClusterArchiveShardFetchRequest,
    ) -> ClusterArchiveShardFetchReply {
        let path = match self.archive_shard_file_path(
            &req.collection,
            req.range_id,
            &req.archive_id,
            req.shard_index,
        ) {
            Ok(p) => p,
            Err(err) => {
                return ClusterArchiveShardFetchReply {
                    ok: false,
                    found: false,
                    shard_file_bytes: Vec::new(),
                    error: err,
                };
            }
        };
        match std::fs::read(&path) {
            Ok(bytes) => ClusterArchiveShardFetchReply {
                ok: true,
                found: true,
                shard_file_bytes: bytes,
                error: String::new(),
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                ClusterArchiveShardFetchReply {
                    ok: true,
                    found: false,
                    shard_file_bytes: Vec::new(),
                    error: String::new(),
                }
            }
            Err(err) => ClusterArchiveShardFetchReply {
                ok: false,
                found: false,
                shard_file_bytes: Vec::new(),
                error: format!("read archive shard {}: {err}", path.display()),
            },
        }
    }

    /// Handle inbound `RedDbSupervisor::DeleteArchiveShard` RPC.
    pub fn handle_delete_archive_shard(
        &self,
        req: ClusterArchiveShardDeleteRequest,
    ) -> ClusterArchiveShardDeleteReply {
        let path = match self.archive_shard_file_path(
            &req.collection,
            req.range_id,
            &req.archive_id,
            req.shard_index,
        ) {
            Ok(p) => p,
            Err(err) => {
                return ClusterArchiveShardDeleteReply {
                    ok: false,
                    deleted: false,
                    error: err,
                };
            }
        };
        match std::fs::remove_file(&path) {
            Ok(()) => ClusterArchiveShardDeleteReply {
                ok: true,
                deleted: true,
                error: String::new(),
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                ClusterArchiveShardDeleteReply {
                    ok: true,
                    deleted: false,
                    error: String::new(),
                }
            }
            Err(err) => ClusterArchiveShardDeleteReply {
                ok: false,
                deleted: false,
                error: format!("delete archive shard {}: {err}", path.display()),
            },
        }
    }

    /// Handle inbound `RedDbSupervisor::ExportRangeArchive` RPC by capturing a
    /// consistent fenced binary `RDCB` snapshot of `(collection, range_id)`,
    /// computing `raw_crc32`, and zstd-compressing it for physical backup or
    /// Reed-Solomon cold-tier archival.
    pub fn handle_export_range_archive(
        &self,
        req: ClusterExportRangeArchiveRequest,
    ) -> ClusterExportRangeArchiveReply {
        self.sync_from_supervisor_log();
        let coll_id = match CollectionId::new(&req.collection) {
            Ok(id) => id,
            Err(err) => {
                return ClusterExportRangeArchiveReply {
                    ok: false,
                    error: err.to_string(),
                    ..Default::default()
                };
            }
        };
        let range = match self
            .catalog
            .read()
            .range(&coll_id, RangeId::new(req.range_id))
            .cloned()
        {
            Some(r) => r,
            None => {
                return ClusterExportRangeArchiveReply {
                    ok: false,
                    error: format!(
                        "range {}/{} not found in catalog",
                        req.collection, req.range_id
                    ),
                    ..Default::default()
                };
            }
        };
        if range.role_of(&self.local_identity) == RangeRole::NoCopy {
            return ClusterExportRangeArchiveReply {
                ok: false,
                error: format!(
                    "node `{}` holds no copy of {}/{}",
                    self.config.node_id, req.collection, req.range_id
                ),
                ..Default::default()
            };
        }
        let runtime = match self.runtime_ref() {
            Ok(rt) => rt,
            Err(err) => {
                return ClusterExportRangeArchiveReply {
                    ok: false,
                    error: err.to_string(),
                    ..Default::default()
                };
            }
        };

        let wire_cur = WireRangeOwnership::from_range(&range);
        let ddl_sql = self
            .known_ddl_sqls
            .read()
            .get(&req.collection)
            .map(|(sql, _)| sql.clone())
            .unwrap_or_default();
        let cur_epoch = range.epoch().value();

        let range_lock = self.range_write_lock(&req.collection, req.range_id);
        let (wm_term, wm_lsn, records) = {
            let _lock = range_lock.lock();
            // An archive may be served by a mirror. Hold off incoming snapshot
            // chunks for the entire scan, just as for a peer backfill.
            let mirror = self.range_mirror_state(&req.collection, req.range_id);
            let state = mirror.state.lock();
            if !matches!(state.snapshot, SnapshotInstall::Idle)
                || self.range_install_incomplete(&req.collection, req.range_id)
            {
                return ClusterExportRangeArchiveReply {
                    error: "snapshot incomplete for range archive".into(),
                    ..Default::default()
                };
            }
            let (local_term, local_lsn) = self
                .range_watermarks
                .read()
                .get(&(req.collection.clone(), req.range_id))
                .map(|&(t, l, _)| (t, l))
                .unwrap_or((self.supervisor.current_term().max(1), 0));
            let term = local_term.max(self.supervisor.current_term()).max(1);
            let records = match self.snapshot_rows(&runtime.db().store(), &wire_cur, term) {
                Ok(records) => records,
                Err(err) => {
                    return ClusterExportRangeArchiveReply {
                        error: err.to_string(),
                        ..Default::default()
                    };
                }
            };
            (term, local_lsn, records)
        };

        let records_count = records.len() as u64;
        // Encode raw uncompressed `RDCB` payload so outer `zstd` in
        // `ArchivedRangeReplica` achieves single-pass maximum compression.
        let fragments = encode_change_record_fragments(&records);
        let raw_bytes = frame_change_record_fragments(
            records.len() as u32,
            &[fragments.as_slice()],
            usize::MAX,
        );
        let raw_crc32 = crc32fast::hash(&raw_bytes);
        let compressed_payload = match zstd::stream::encode_all(raw_bytes.as_slice(), 3) {
            Ok(c) => c,
            Err(err) => {
                return ClusterExportRangeArchiveReply {
                    ok: false,
                    error: format!("zstd compress range archive failed: {err}"),
                    ..Default::default()
                };
            }
        };

        ClusterExportRangeArchiveReply {
            ok: true,
            records_count,
            watermark_term: wm_term,
            watermark_lsn: wm_lsn,
            ownership_epoch: cur_epoch,
            raw_crc32,
            raw_bytes_len: raw_bytes.len() as u64,
            compressed_payload,
            shard_column: self.shard_column_for(&req.collection),
            ddl_sql,
            error: String::new(),
        }
    }

    async fn fetch_authoritative_range_archive(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
    ) -> RedDBResult<ClusterExportRangeArchiveReply> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let range = self
            .catalog
            .read()
            .range(&coll_id, RangeId::new(range_id))
            .cloned()
            .ok_or_else(|| {
                RedDBError::InvalidOperation(format!(
                    "range {collection}/{range_id} not found in cluster catalog"
                ))
            })?;

        let owner_id = node_id_from_identity(range.owner());
        let mut sources = vec![owner_id];
        for rep in range.hot_mirror_replicas() {
            let rid = node_id_from_identity(rep);
            if !sources.contains(&rid) {
                sources.push(rid);
            }
        }

        let mut last_err = String::new();
        for src_id in sources {
            let req = ClusterExportRangeArchiveRequest {
                collection: collection.to_string(),
                range_id,
            };
            if src_id == self.config.node_id {
                let reply = self.handle_export_range_archive(req);
                if reply.ok {
                    return Ok(reply);
                }
                last_err = reply.error;
                continue;
            }
            if let Some(peer) = self.peer_info(&src_id) {
                match self
                    .supervisor
                    .send_export_range_archive_rpc(
                        &peer.grpc_addr,
                        req,
                        Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS * 2),
                    )
                    .await
                {
                    Ok(reply) if reply.ok => return Ok(reply),
                    Ok(reply) => last_err = reply.error,
                    Err(err) => last_err = err,
                }
            }
        }
        Err(RedDBError::Internal(format!(
            "failed to export range archive {collection}/{range_id}: {last_err}"
        )))
    }

    /// Seal `(collection, range_id)` into a cold-tier Reed-Solomon `k + m`
    /// erasure-coded archive distributed across `k + m` distinct cluster data
    /// nodes and durably registered in the Supervisor control-plane log.
    ///
    /// Reduces cold storage amplification from `3.0x` (RF=3) to `(k + m) / k`
    /// (e.g., `1.5x` for `2+1` or `4+2`) while surviving up to `m` simultaneous
    /// node losses or on-disk shard corruptions with CRC32 verification.
    pub async fn seal_range_to_erasure_archive(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        data_shards: u8,
        parity_shards: u8,
        archive_id: Option<String>,
    ) -> RedDBResult<WireRangeArchiveManifest> {
        let total_shards = usize::from(data_shards) + usize::from(parity_shards);
        if data_shards == 0 || parity_shards == 0 || total_shards > 255 {
            return Err(RedDBError::InvalidOperation(format!(
                "invalid Reed-Solomon scheme {data_shards}+{parity_shards}"
            )));
        }

        let exported = self
            .fetch_authoritative_range_archive(collection, range_id)
            .await?;

        let created_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let archive_id = archive_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("ec-{collection}-r{range_id}-{created_at_ms}"));
        sanitize_archive_segment(&archive_id, "archive_id")
            .map_err(RedDBError::InvalidOperation)?;

        // Pick `k + m` distinct healthy data nodes (excluding witness nodes).
        let live_remote = self.supervisor.recently_seen_peers(Duration::from_millis(
            self.config.failover_unreachable_ms.max(1_500),
        ));
        let mut data_nodes: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness)
            .cloned()
            .collect();
        data_nodes.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        let mut healthy: Vec<ClusterPeerInfo> = data_nodes
            .iter()
            .filter(|p| p.node_id == self.config.node_id || live_remote.contains(&p.node_id))
            .cloned()
            .collect();
        if healthy.len() < total_shards {
            // Fall back to all registered data peers if heartbeats are still warming.
            healthy = data_nodes;
        }
        if healthy.len() < total_shards {
            return Err(RedDBError::InvalidOperation(format!(
                "erasure coding {data_shards}+{parity_shards} requires {total_shards} distinct data nodes, only {} available",
                healthy.len()
            )));
        }
        let target_peers: Vec<ClusterPeerInfo> = healthy.into_iter().take(total_shards).collect();

        let compressed_len = exported.compressed_payload.len() as u64;
        let compressed_crc32 = crc32fast::hash(&exported.compressed_payload);
        let shards = encode_erasure_shards(
            &archive_id,
            &exported.compressed_payload,
            data_shards,
            parity_shards,
        )
        .map_err(|err| RedDBError::Internal(err.to_string()))?;

        let total_erasure_bytes: u64 = shards.iter().map(|s| s.bytes.len() as u64).sum();
        let shard_nodes: Vec<String> = target_peers.iter().map(|p| p.node_id.clone()).collect();

        // Distribute all `k + m` shards in parallel to distinct data nodes.
        let mut set = JoinSet::new();
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS * 2);
        for (shard, peer) in shards.into_iter().zip(target_peers.into_iter()) {
            let coord = Arc::clone(self);
            let coll = collection.to_string();
            let aid = archive_id.clone();
            let shard_idx = u32::from(shard.shard_index);
            let file_bytes = shard
                .encode_file()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            set.spawn(async move {
                let req = ClusterArchiveShardStoreRequest {
                    collection: coll,
                    range_id,
                    archive_id: aid,
                    shard_index: shard_idx,
                    shard_file_bytes: file_bytes,
                };
                if peer.node_id == coord.config.node_id {
                    let reply = coord.handle_store_archive_shard(req);
                    if reply.ok {
                        Ok::<(), String>(())
                    } else {
                        Err(format!("local store shard {shard_idx}: {}", reply.error))
                    }
                } else {
                    let reply = coord
                        .supervisor
                        .send_store_archive_shard_rpc(&peer.grpc_addr, req, timeout)
                        .await
                        .map_err(|e| {
                            format!("rpc store shard {shard_idx} on {}: {e}", peer.node_id)
                        })?;
                    if reply.ok {
                        Ok(())
                    } else {
                        Err(format!(
                            "peer {} rejected shard {shard_idx}: {}",
                            peer.node_id, reply.error
                        ))
                    }
                }
            });
        }
        while let Some(joined) = set.join_next().await {
            joined
                .map_err(|e| RedDBError::Internal(e.to_string()))?
                .map_err(RedDBError::Internal)?;
        }

        let manifest = WireRangeArchiveManifest {
            archive_id,
            collection: collection.to_string(),
            range_id,
            shard_column: exported.shard_column,
            ddl_sql: exported.ddl_sql,
            records_count: exported.records_count,
            watermark_term: exported.watermark_term,
            watermark_lsn: exported.watermark_lsn,
            ownership_epoch: exported.ownership_epoch,
            raw_bytes_len: exported.raw_bytes_len,
            raw_crc32: exported.raw_crc32,
            compressed_bytes_len: compressed_len,
            compressed_crc32,
            data_shards,
            parity_shards,
            shard_nodes,
            total_erasure_bytes,
            created_at_ms,
        };

        let event = ClusterCatalogEvent::RegisterArchive {
            manifest: manifest.clone(),
        };
        let payload =
            serde_json::to_vec(&event).map_err(|e| RedDBError::Internal(e.to_string()))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(RedDBError::Internal)?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "cluster failed to commit RegisterArchive manifest: {}",
                reply.error
            )));
        }
        self.apply_catalog_event(event);
        Ok(manifest)
    }

    pub fn seal_range_to_erasure_archive_blocking(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        data_shards: u8,
        parity_shards: u8,
        archive_id: Option<String>,
    ) -> RedDBResult<WireRangeArchiveManifest> {
        self.block_on_cluster(self.seal_range_to_erasure_archive(
            collection,
            range_id,
            data_shards,
            parity_shards,
            archive_id,
        ))?
    }

    /// Export one physical self-contained checksummed range backup file (`RDAR`
    /// v1 + zstd-compressed `RDCB` snapshot + watermark + DDL) without affecting
    /// any other range in the cluster.
    pub async fn backup_range_to_file(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        backup_path: &Path,
        archive_id: Option<String>,
    ) -> RedDBResult<RangeFileBackupOutcome> {
        if backup_path.as_os_str().is_empty() {
            return Err(RedDBError::InvalidOperation(
                "backup path must not be empty".to_string(),
            ));
        }
        let exported = self
            .fetch_authoritative_range_archive(collection, range_id)
            .await?;
        let created_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let archive_id = archive_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("file-{collection}-r{range_id}-{created_at_ms}"));
        let compressed_crc32 = crc32fast::hash(&exported.compressed_payload);
        let compressed_bytes_len = exported.compressed_payload.len() as u64;

        let header = PhysicalRangeBackupHeader {
            archive_id: archive_id.clone(),
            collection: collection.to_string(),
            range_id,
            shard_column: exported.shard_column,
            ddl_sql: exported.ddl_sql,
            records_count: exported.records_count,
            watermark_term: exported.watermark_term,
            watermark_lsn: exported.watermark_lsn,
            ownership_epoch: exported.ownership_epoch,
            raw_bytes_len: exported.raw_bytes_len,
            raw_crc32: exported.raw_crc32,
            compressed_crc32,
            created_at_ms,
        };
        let header_json =
            serde_json::to_vec(&header).map_err(|e| RedDBError::Internal(e.to_string()))?;
        let mut envelope = Vec::with_capacity(
            RANGE_BACKUP_MAGIC.len()
                + 1
                + 4
                + header_json.len()
                + 8
                + exported.compressed_payload.len(),
        );
        envelope.extend_from_slice(&RANGE_BACKUP_MAGIC);
        envelope.push(RANGE_BACKUP_VERSION);
        envelope.extend_from_slice(&(header_json.len() as u32).to_le_bytes());
        envelope.extend_from_slice(&header_json);
        envelope.extend_from_slice(&compressed_bytes_len.to_le_bytes());
        envelope.extend_from_slice(&exported.compressed_payload);

        write_file_atomic(backup_path, &envelope).map_err(RedDBError::Internal)?;

        Ok(RangeFileBackupOutcome {
            archive_id,
            collection: collection.to_string(),
            range_id,
            path: backup_path.to_string_lossy().into_owned(),
            records_count: exported.records_count,
            watermark_term: exported.watermark_term,
            watermark_lsn: exported.watermark_lsn,
            ownership_epoch: exported.ownership_epoch,
            raw_bytes_len: exported.raw_bytes_len,
            compressed_bytes_len,
            raw_crc32: exported.raw_crc32,
            compressed_crc32,
        })
    }

    pub fn backup_range_to_file_blocking(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        backup_path: &Path,
        archive_id: Option<String>,
    ) -> RedDBResult<RangeFileBackupOutcome> {
        self.block_on_cluster(self.backup_range_to_file(
            collection,
            range_id,
            backup_path,
            archive_id,
        ))?
    }

    /// Reconstruct a range from a distributed Reed-Solomon `k + m` cold archive
    /// (surviving up to `m` dead nodes or bit-rotted shard files via parity +
    /// per-shard CRC32), validate it through [`ArchivedRangeReplica::restore`],
    /// and restore/repair the range in isolation.
    pub async fn restore_range_from_erasure_archive(
        self: &Arc<Self>,
        archive_id: &str,
        target_node_id: Option<&str>,
        repair_all_replicas: bool,
        promote_target_as_owner: bool,
        force_with_rpo_evidence: bool,
        operator_reason: Option<&str>,
    ) -> RedDBResult<RangeRestoreOutcome> {
        self.sync_from_supervisor_log();
        let manifest = self
            .range_archives
            .read()
            .get(archive_id)
            .cloned()
            .ok_or_else(|| {
                RedDBError::InvalidOperation(format!(
                    "erasure archive `{archive_id}` not found in cluster catalog"
                ))
            })?;

        // Fetch all `k + m` shards in parallel; unavailable or dead nodes simply
        // omit their shard so Reed-Solomon reconstructs from surviving nodes.
        let mut set = JoinSet::new();
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        for (idx, node_id) in manifest.shard_nodes.iter().enumerate() {
            let coord = Arc::clone(self);
            let node_id = node_id.clone();
            let coll = manifest.collection.clone();
            let rid = manifest.range_id;
            let aid = manifest.archive_id.clone();
            let shard_idx = idx as u32;
            set.spawn(async move {
                let req = ClusterArchiveShardFetchRequest {
                    collection: coll,
                    range_id: rid,
                    archive_id: aid,
                    shard_index: shard_idx,
                };
                if node_id == coord.config.node_id {
                    let reply = coord.handle_fetch_archive_shard(req);
                    if reply.ok && reply.found {
                        ErasureShard::decode_file(&reply.shard_file_bytes).ok()
                    } else {
                        None
                    }
                } else {
                    let peer = coord.peer_info(&node_id)?;
                    let reply = coord
                        .supervisor
                        .send_fetch_archive_shard_rpc(&peer.grpc_addr, req, timeout)
                        .await
                        .ok()?;
                    if reply.ok && reply.found {
                        ErasureShard::decode_file(&reply.shard_file_bytes).ok()
                    } else {
                        None
                    }
                }
            });
        }

        let mut fetched_shards = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok(Some(shard)) = joined {
                fetched_shards.push(shard);
            }
        }

        let decoded = decode_erasure_shards(
            &fetched_shards,
            manifest.data_shards,
            manifest.parity_shards,
            manifest.compressed_bytes_len,
            manifest.compressed_crc32,
        )
        .map_err(|err| RedDBError::Internal(format!("Reed-Solomon decode failed: {err}")))?;

        let coll_id = CollectionId::new(&manifest.collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let archived = ArchivedRangeReplica::new(
            coll_id,
            RangeId::new(manifest.range_id),
            manifest.archive_id.clone(),
            decoded.payload,
            manifest.raw_crc32,
            CommitWatermark::new(manifest.watermark_term, manifest.watermark_lsn),
        );
        let restored = archived
            .restore()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;

        let ddl_opt = if manifest.ddl_sql.is_empty() {
            None
        } else {
            Some((manifest.ddl_sql.clone(), manifest.shard_column.clone()))
        };
        let mut outcome = self
            .apply_restored_archive_seed(
                &manifest.collection,
                manifest.range_id,
                restored,
                ddl_opt,
                target_node_id,
                repair_all_replicas,
                promote_target_as_owner,
                force_with_rpo_evidence,
                operator_reason,
            )
            .await?;
        outcome.data_shards_used = decoded.data_shards_used;
        outcome.parity_shards_used = decoded.parity_shards_used;
        outcome.corrupt_shards_rejected = decoded.corrupt_shards_rejected;
        Ok(outcome)
    }

    pub fn restore_range_from_erasure_archive_blocking(
        self: &Arc<Self>,
        archive_id: &str,
        target_node_id: Option<&str>,
        repair_all_replicas: bool,
        promote_target_as_owner: bool,
        force_with_rpo_evidence: bool,
        operator_reason: Option<&str>,
    ) -> RedDBResult<RangeRestoreOutcome> {
        self.block_on_cluster(self.restore_range_from_erasure_archive(
            archive_id,
            target_node_id,
            repair_all_replicas,
            promote_target_as_owner,
            force_with_rpo_evidence,
            operator_reason,
        ))?
    }

    /// Restore or repair a single range in isolation from a physical `RDAR` v1
    /// range backup file via [`ArchivedRangeReplica::restore`].
    pub async fn restore_range_from_file(
        self: &Arc<Self>,
        backup_path: &Path,
        target_node_id: Option<&str>,
        repair_all_replicas: bool,
        promote_target_as_owner: bool,
        force_with_rpo_evidence: bool,
        operator_reason: Option<&str>,
    ) -> RedDBResult<RangeRestoreOutcome> {
        let raw_file = std::fs::read(backup_path).map_err(|err| {
            RedDBError::InvalidOperation(format!(
                "read range backup {}: {err}",
                backup_path.display()
            ))
        })?;
        if raw_file.len() < 17 || raw_file[0..4] != RANGE_BACKUP_MAGIC {
            return Err(RedDBError::InvalidOperation(
                "invalid range backup file magic (expected RDAR)".to_string(),
            ));
        }
        if raw_file[4] != RANGE_BACKUP_VERSION {
            return Err(RedDBError::InvalidOperation(format!(
                "unsupported range backup version {}",
                raw_file[4]
            )));
        }
        let header_len = u32::from_le_bytes(raw_file[5..9].try_into().unwrap()) as usize;
        let header_end = 9 + header_len;
        if raw_file.len() < header_end + 8 {
            return Err(RedDBError::InvalidOperation(
                "range backup file truncated before payload".to_string(),
            ));
        }
        let header: PhysicalRangeBackupHeader = serde_json::from_slice(&raw_file[9..header_end])
            .map_err(|err| RedDBError::InvalidOperation(format!("invalid backup header: {err}")))?;
        let payload_len =
            u64::from_le_bytes(raw_file[header_end..header_end + 8].try_into().unwrap()) as usize;
        let payload_start = header_end + 8;
        if raw_file.len() != payload_start + payload_len {
            return Err(RedDBError::InvalidOperation(
                "range backup payload length mismatch".to_string(),
            ));
        }
        let compressed_payload = raw_file[payload_start..].to_vec();
        let computed_comp_crc = crc32fast::hash(&compressed_payload);
        if computed_comp_crc != header.compressed_crc32 {
            return Err(RedDBError::InvalidOperation(format!(
                "range backup compressed CRC32 mismatch: expected {:#010x}, computed {:#010x}",
                header.compressed_crc32, computed_comp_crc
            )));
        }

        let coll_id = CollectionId::new(&header.collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let archived = ArchivedRangeReplica::new(
            coll_id,
            RangeId::new(header.range_id),
            header.archive_id,
            compressed_payload,
            header.raw_crc32,
            CommitWatermark::new(header.watermark_term, header.watermark_lsn),
        );
        let restored = archived
            .restore()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;

        let ddl_opt = if header.ddl_sql.is_empty() {
            None
        } else {
            Some((header.ddl_sql, header.shard_column))
        };
        self.apply_restored_archive_seed(
            &header.collection,
            header.range_id,
            restored,
            ddl_opt,
            target_node_id,
            repair_all_replicas,
            promote_target_as_owner,
            force_with_rpo_evidence,
            operator_reason,
        )
        .await
    }

    pub fn restore_range_from_file_blocking(
        self: &Arc<Self>,
        backup_path: &Path,
        target_node_id: Option<&str>,
        repair_all_replicas: bool,
        promote_target_as_owner: bool,
        force_with_rpo_evidence: bool,
        operator_reason: Option<&str>,
    ) -> RedDBResult<RangeRestoreOutcome> {
        self.block_on_cluster(self.restore_range_from_file(
            backup_path,
            target_node_id,
            repair_all_replicas,
            promote_target_as_owner,
            force_with_rpo_evidence,
            operator_reason,
        ))?
    }

    /// Delete every distributed shard belonging to `archive_id` across all
    /// nodes in its manifest (cold archive retention/GC).
    pub async fn delete_erasure_archive(self: &Arc<Self>, archive_id: &str) -> RedDBResult<usize> {
        self.sync_from_supervisor_log();
        let manifest = self
            .range_archives
            .read()
            .get(archive_id)
            .cloned()
            .ok_or_else(|| {
                RedDBError::InvalidOperation(format!(
                    "erasure archive `{archive_id}` not found in cluster catalog"
                ))
            })?;
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let mut deleted_count = 0usize;
        for (idx, node_id) in manifest.shard_nodes.iter().enumerate() {
            let req = ClusterArchiveShardDeleteRequest {
                collection: manifest.collection.clone(),
                range_id: manifest.range_id,
                archive_id: manifest.archive_id.clone(),
                shard_index: idx as u32,
            };
            if node_id == &self.config.node_id {
                let reply = self.handle_delete_archive_shard(req);
                if reply.ok && reply.deleted {
                    deleted_count += 1;
                }
            } else if let Some(peer) = self.peer_info(node_id) {
                if let Ok(reply) = self
                    .supervisor
                    .send_delete_archive_shard_rpc(&peer.grpc_addr, req, timeout)
                    .await
                {
                    if reply.ok && reply.deleted {
                        deleted_count += 1;
                    }
                }
            }
        }
        let event = ClusterCatalogEvent::RemoveArchive {
            archive_id: archive_id.to_string(),
        };
        if let Ok(payload) = serde_json::to_vec(&event) {
            if let Ok(reply) = self
                .supervisor
                .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
                .await
            {
                if reply.committed {
                    self.apply_catalog_event(event);
                }
            }
        }
        Ok(deleted_count)
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_restored_archive_seed(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        restored: RestoredArchiveReplica,
        ddl_opt: Option<(String, String)>,
        target_node_id: Option<&str>,
        repair_all_replicas: bool,
        promote_target_as_owner: bool,
        force_with_rpo_evidence: bool,
        operator_reason: Option<&str>,
    ) -> RedDBResult<RangeRestoreOutcome> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let range = self
            .catalog
            .read()
            .range(&coll_id, RangeId::new(range_id))
            .cloned()
            .ok_or_else(|| {
                RedDBError::InvalidOperation(format!(
                    "range {collection}/{range_id} not found in cluster catalog"
                ))
            })?;

        let cur_owner_id = node_id_from_identity(range.owner());
        let primary_target_id = target_node_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&cur_owner_id)
            .to_string();

        // Compute the highest committed range watermark across local + peer watermarks.
        let mut latest_wm = CommitWatermark::new(0, 0);
        if let Some(&(t, l, _)) = self
            .range_watermarks
            .read()
            .get(&(collection.to_string(), range_id))
        {
            latest_wm = CommitWatermark::new(t, l);
        }
        for ((_, c, rid), (t, l)) in self.supervisor.peer_range_watermarks() {
            if c == collection
                && rid == range_id
                && (t > latest_wm.term || (t == latest_wm.term && l > latest_wm.lsn))
            {
                latest_wm = CommitWatermark::new(t, l);
            }
        }
        let restored_wm = restored.covered_watermark();
        let mode = if force_with_rpo_evidence {
            ArchiveRecoveryMode::ForceWithEvidence
        } else {
            ArchiveRecoveryMode::RequireFullWatermark
        };

        let archive_id = restored.archive_id().to_string();
        let mut decoded_records = decode_change_batch_binary(restored.seed_bytes())
            .map_err(|err| RedDBError::Internal(format!("decode restored RDCB seed: {err}")))?;
        let records_restored = decoded_records.len() as u64;

        let mut new_ownership_epoch = range.epoch().value();
        let mut ownership_promoted_to = None;
        let is_zero_rpo;
        let rpo_lsn;

        if promote_target_as_owner {
            let mut catalog_copy = self.catalog.read().clone();
            let new_replicas: Vec<NodeIdentity> = range
                .hot_mirror_replicas()
                .iter()
                .filter(|r| node_id_from_identity(r) != primary_target_id)
                .cloned()
                .collect();
            let reason = OperatorReason::new(
                operator_reason
                    .unwrap_or("disaster recovery restore from validated archive replica"),
            )
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
            let recovery_req = ArchiveRecoveryRequest::new(
                coll_id.clone(),
                RangeId::new(range_id),
                node_identity_for_id(&primary_target_id),
                latest_wm,
                mode,
                ForceTransitionCapability::granted_to(self.local_identity.clone()),
                reason,
            )
            .with_replicas(new_replicas)
            .with_restored_archive(restored);
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            let recovery_outcome =
                recover_archive_replica(&mut catalog_copy, &recovery_req, now_ms)
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
            is_zero_rpo = recovery_outcome.is_zero_rpo();
            rpo_lsn = recovery_outcome.rpo_lsn();

            let updated_range = catalog_copy
                .range(&coll_id, RangeId::new(range_id))
                .cloned()
                .ok_or_else(|| {
                    RedDBError::Internal("recovered range missing from catalog".to_string())
                })?;
            new_ownership_epoch = updated_range.epoch().value();
            ownership_promoted_to = Some(primary_target_id.clone());

            let event = ClusterCatalogEvent::UpdateRange {
                range: WireRangeOwnership::from_range(&updated_range),
            };
            let payload =
                serde_json::to_vec(&event).map_err(|e| RedDBError::Internal(e.to_string()))?;
            let reply = self
                .supervisor
                .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
                .await
                .map_err(RedDBError::Internal)?;
            if !reply.committed {
                return Err(RedDBError::Internal(format!(
                    "failed to commit archive recovery ownership transition: {}",
                    reply.error
                )));
            }
            self.apply_catalog_event(event);
        } else {
            let covers = restored_wm.term > latest_wm.term
                || (restored_wm.term == latest_wm.term && restored_wm.lsn >= latest_wm.lsn);
            if covers {
                is_zero_rpo = true;
                rpo_lsn = 0;
            } else {
                let gap = if restored_wm.term == latest_wm.term {
                    latest_wm.lsn.saturating_sub(restored_wm.lsn)
                } else {
                    latest_wm.lsn
                };
                if mode == ArchiveRecoveryMode::RequireFullWatermark {
                    return Err(RedDBError::InvalidOperation(format!(
                        "archive `{archive_id}` watermark (term={}, lsn={}) is behind latest committed watermark (term={}, lsn={}); pass force_with_rpo_evidence=true to restore with RPO gap of {gap} LSNs",
                        restored_wm.term, restored_wm.lsn, latest_wm.term, latest_wm.lsn
                    )));
                }
                is_zero_rpo = false;
                rpo_lsn = gap;
            }
        }

        // Choose which node(s) receive the isolated range snapshot repair.
        let mut targets: Vec<String> = Vec::new();
        if let Some(explicit) = target_node_id.filter(|s| !s.trim().is_empty()) {
            targets.push(explicit.to_string());
        } else {
            targets.push(primary_target_id.clone());
        }
        if repair_all_replicas && target_node_id.is_none() {
            if let Some(cur) = self.catalog.read().range(&coll_id, RangeId::new(range_id)) {
                let live_remote = self.supervisor.recently_seen_peers(Duration::from_millis(
                    self.config.failover_unreachable_ms.max(1_500),
                ));
                let owner_id = node_id_from_identity(cur.owner());
                if !targets.contains(&owner_id)
                    && (owner_id == self.config.node_id || live_remote.contains(&owner_id))
                {
                    targets.push(owner_id);
                }
                for rep in cur.hot_mirror_replicas() {
                    let rid = node_id_from_identity(rep);
                    if !targets.contains(&rid)
                        && (rid == self.config.node_id || live_remote.contains(&rid))
                    {
                        targets.push(rid);
                    }
                }
            }
        }

        // Stamp restored records under the live term & ownership epoch so
        // RangeAuthority fencing admits this operator-authorized restore while
        // preserving strict LSN continuity for subsequent live writes.
        let apply_term = self
            .supervisor
            .current_term()
            .max(latest_wm.term)
            .max(restored_wm.term)
            .max(1);
        let effective_watermark_lsn = restored_wm.lsn.max(latest_wm.lsn);
        for (i, rec) in decoded_records.iter_mut().enumerate() {
            rec.term = apply_term;
            rec.lsn = (i as u64) + 1;
            rec.range_id = Some(range_id);
            rec.ownership_epoch = Some(new_ownership_epoch);
        }

        // A local-only restore does not cross the gRPC transport.
        let message_limit = if targets.iter().any(|id| id != &self.config.node_id) {
            crate::transport::grpc_max_message_bytes()
        } else {
            usize::MAX
        };
        let batches = snapshot_batches::prepare(
            decoded_records,
            ClusterRangeBatchRequest {
                collection: collection.to_string(),
                range_id,
                term: apply_term,
                ownership_epoch: new_ownership_epoch,
                owner_id: primary_target_id,
                snapshot_watermark_lsn: effective_watermark_lsn,
                ..Default::default()
            },
            message_limit,
        )?;
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS * 2);
        let mut repaired_nodes = Vec::new();
        for node_id in targets {
            // Ensure DDL schema exists on the target node before applying rows.
            if let Some((ref sql, ref shard_col)) = ddl_opt {
                let ddl_req = ClusterDdlSyncRequest {
                    collection: collection.to_string(),
                    sql: sql.clone(),
                    shard_column: shard_col.clone(),
                    origin_node_id: self.config.node_id.clone(),
                };
                if node_id == self.config.node_id {
                    let _ = self.handle_replicate_range_ddl(ddl_req);
                } else if let Some(peer) = self.peer_info(&node_id) {
                    let _ = self
                        .supervisor
                        .send_replicate_range_ddl_rpc(&peer.grpc_addr, ddl_req, timeout)
                        .await;
                }
            }

            for batch_req in batches.iter().cloned() {
                let reply = if node_id == self.config.node_id {
                    self.handle_replicate_range_batch(batch_req)
                } else {
                    let peer = self.peer_info(&node_id).ok_or_else(|| {
                        RedDBError::InvalidOperation(format!("unknown restore target `{node_id}`"))
                    })?;
                    self.supervisor
                        .send_replicate_range_batch_rpc(&peer.grpc_addr, batch_req, timeout)
                        .await
                        .map_err(|err| {
                            RedDBError::Internal(format!(
                                "restore snapshot RPC to {node_id} failed: {err}"
                            ))
                        })?
                };
                if !reply.accepted {
                    return Err(RedDBError::Internal(format!(
                        "target `{node_id}` rejected range restore for {collection}/{range_id}: {}",
                        reply.error
                    )));
                }
            }
            repaired_nodes.push(node_id);
        }

        self.healed_ranges_total.fetch_add(1, Ordering::Relaxed);
        Ok(RangeRestoreOutcome {
            archive_id,
            collection: collection.to_string(),
            range_id,
            records_restored,
            restored_watermark_term: restored_wm.term,
            restored_watermark_lsn: restored_wm.lsn,
            latest_watermark_term: latest_wm.term,
            latest_watermark_lsn: latest_wm.lsn,
            is_zero_rpo,
            rpo_lsn,
            repaired_nodes,
            ownership_promoted_to,
            new_ownership_epoch,
            data_shards_used: 0,
            parity_shards_used: 0,
            corrupt_shards_rejected: 0,
        })
    }

    /// Online range split: divides `(collection, range_id)` at its slot midpoint
    /// using [`split_range`] (narrowing the retained parent first, then creating
    /// the upper child) and commits both atomically via the Supervisor quorum.
    pub async fn split_range_online(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        target_replica_id: Option<&str>,
    ) -> RedDBResult<(WireRangeOwnership, WireRangeOwnership)> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;

        let (range, max_range_id) = {
            let catalog = self.catalog.read();
            let Some(range) = catalog.range(&coll_id, RangeId::new(range_id)).cloned() else {
                return Err(RedDBError::InvalidOperation(format!(
                    "range {collection}/{range_id} not found in cluster catalog"
                )));
            };
            let max_id = catalog
                .ranges_for(&coll_id)
                .map(|r| r.range_id().value())
                .max()
                .unwrap_or(range_id);
            (range, max_id)
        };

        // Both children inherit their parent's local contents.
        self.require_complete_range(collection, range.range_id())?;
        let wire_orig = WireRangeOwnership::from_range(&range);
        if wire_orig.slot_end.saturating_sub(wire_orig.slot_start) < 2 {
            return Err(RedDBError::InvalidOperation(format!(
                "range {collection}/{range_id} covers fewer than 2 slots ([{}, {})) and cannot be split",
                wire_orig.slot_start, wire_orig.slot_end
            )));
        }
        let mid_slot = wire_orig.slot_start + (wire_orig.slot_end - wire_orig.slot_start) / 2;
        let new_range_id = RangeId::new(max_range_id.saturating_add(1));

        // An untargeted split inherits exactly the parent's copies. A later
        // owner transfer backfills its own target before changing placement.
        let target_identity = target_replica_id
            .filter(|s| !s.is_empty())
            .map(node_identity_for_id)
            .unwrap_or_else(|| range.owner().clone());

        let split = split_range(
            &range,
            &mid_slot.to_be_bytes(),
            SplitSide::Upper,
            new_range_id,
            target_identity,
        )
        .map_err(|err| RedDBError::InvalidOperation(format!("split_range failed: {err}")))?;

        let retained_wire = WireRangeOwnership::from_range(split.retained());
        let moved_wire = WireRangeOwnership::from_range(split.moved());
        let event = ClusterCatalogEvent::SplitRange {
            retained: retained_wire.clone(),
            moved: moved_wire.clone(),
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize SplitRange: {err}")))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(|err| RedDBError::Internal(format!("propose SplitRange: {err}")))?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "SplitRange not committed by supervisor quorum: {}",
                reply.error
            )));
        }

        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        while Instant::now() < deadline {
            self.sync_from_supervisor_log();
            if self.catalog.read().range(&coll_id, new_range_id).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        self.apply_catalog_event(event);
        if self.supervisor.is_control_leader() {
            let _ = self.supervisor.broadcast_heartbeat_once().await;
        }
        Ok((retained_wire, moved_wire))
    }

    /// Online zero-downtime range transfer: backfills all existing rows of
    /// `(collection, range_id)` to `new_owner_id` (skipped if `new_owner_id` is
    /// already an up-to-date hot-mirror replica), then atomically commits
    /// ownership at `epoch + 1` via the Supervisor quorum.
    pub async fn rebalance_range_online(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        new_owner_id: &str,
    ) -> RedDBResult<WireRangeOwnership> {
        self.transfer_range(collection, range_id, new_owner_id, None)
            .await
    }

    pub(crate) async fn transfer_range_as_owner(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        new_owner_id: &str,
        version: u64,
    ) -> RedDBResult<WireRangeOwnership> {
        self.transfer_range(collection, range_id, new_owner_id, Some(version))
            .await
    }

    async fn transfer_range(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        new_owner_id: &str,
        expected_version: Option<u64>,
    ) -> RedDBResult<WireRangeOwnership> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let target_peer = self.peer_info(new_owner_id).ok_or_else(|| {
            RedDBError::InvalidOperation(format!("unknown target node `{new_owner_id}`"))
        })?;
        if target_peer.is_witness {
            return Err(RedDBError::InvalidOperation(format!(
                "cannot transfer data range to witness node `{new_owner_id}`"
            )));
        }

        let range = {
            let catalog = self.catalog.read();
            catalog
                .range(&coll_id, RangeId::new(range_id))
                .cloned()
                .ok_or_else(|| {
                    RedDBError::InvalidOperation(format!("range {collection}/{range_id} not found"))
                })?
        };
        let old_owner_id = node_id_from_identity(range.owner());
        let stale = || RedDBError::InvalidOperation("range changed during owner transfer".into());
        if expected_version.is_some_and(|version| {
            version != range.version().value() || range.owner() != &self.local_identity
        }) {
            return Err(stale());
        }
        if old_owner_id == new_owner_id {
            return Ok(WireRangeOwnership::from_range(&range));
        }
        if range.owner() != &self.local_identity {
            let source = self.peer_info(&old_owner_id).ok_or_else(stale)?;
            self.supervisor
                .send_transfer_range_rpc(
                    &source.grpc_addr,
                    ClusterBackfillRangeRequest {
                        collection: collection.to_string(),
                        range_id,
                        target_node_id: new_owner_id.to_string(),
                        expected_catalog_version: range.version().value(),
                        ..Default::default()
                    },
                    BACKFILL_TIMEOUT * 3,
                )
                .await
                .map_err(RedDBError::Internal)?;
            self.sync_from_supervisor_log();
            return self
                .catalog
                .read()
                .range(&coll_id, RangeId::new(range_id))
                .filter(|current| {
                    current.epoch() > range.epoch()
                        && current.owner() == &node_identity_for_id(new_owner_id)
                })
                .map(WireRangeOwnership::from_range)
                .ok_or_else(stale);
        }

        let term = self.supervisor.current_term();
        let new_owner_identity = node_identity_for_id(new_owner_id);
        let already_replica = range
            .hot_mirror_replicas()
            .iter()
            .any(|id| id == &new_owner_identity);

        // Ensure schema / HypertableRegistry DDL exists on `new_owner_id`.
        let known_ddl = self.known_ddl_sqls.read().get(collection).cloned();
        if let Some((sql, shard_col)) = known_ddl {
            let req = ClusterDdlSyncRequest {
                collection: collection.to_string(),
                sql,
                shard_column: shard_col,
                origin_node_id: self.config.node_id.clone(),
            };
            let _ = self
                .supervisor
                .send_replicate_range_ddl_rpc(
                    &target_peer.grpc_addr,
                    req,
                    Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                )
                .await;
        }

        // Verify whether `new_owner_id` is proven caught up to `old_owner_id`'s
        // authoritative commit watermark on `(collection, range_id)`. Under
        // `CommitPolicy::Quorum` (RF=3), a hot-mirror replica may lag behind the
        // owner by in-flight async batches, and a freshly split child range
        // starts at `owner_lsn == 0` while inheriting rows from its parent.
        // Backfill directly from `old_owner_id` (never a potentially lagging
        // mirror) whenever catch-up is not proven so zero committed rows can
        // ever be lost across an online ownership transfer.
        let revision = self
            .range_write_lock(collection, range_id)
            .lock()
            .handoff_revision()?;
        let proven_lsn = self
            .promotion_watermark(&range, &old_owner_id)
            .zip(self.promotion_watermark(&range, new_owner_id))
            .filter(|&((owner_term, owner_lsn), (target_term, target_lsn))| {
                revision == 0
                    && target_term >= owner_term
                    && rebalance_target_proven_caught_up(already_replica, owner_lsn, target_lsn)
            })
            .map(|((_, lsn), _)| lsn);
        let copied_lsn = match proven_lsn {
            Some(lsn) => lsn,
            None => {
                self.backfill_range_from_source(&range, new_owner_id, None, Some(revision))
                    .await?
                    .1
            }
        };

        // Build updated replica set of size `min(rf - 1, live_data_peers - 1)`,
        // keeping `old_owner_id` as the first hot-mirror replica so RF=3 never drops.
        let rf = range.placement().replication_factor().max(1);
        let target_replica_count = rf.saturating_sub(1);
        let mut new_replicas: Vec<NodeIdentity> = Vec::with_capacity(target_replica_count);
        if target_replica_count > 0 {
            new_replicas.push(range.owner().clone());
        }
        for rep in range.hot_mirror_replicas() {
            if new_replicas.len() >= target_replica_count {
                break;
            }
            if rep != &new_owner_identity && !new_replicas.contains(rep) {
                new_replicas.push(rep.clone());
            }
        }
        if new_replicas.len() < target_replica_count {
            let data_peers: Vec<NodeIdentity> = self
                .peers
                .read()
                .values()
                .filter(|p| !p.is_witness && p.node_id != new_owner_id)
                .map(ClusterPeerInfo::identity)
                .collect();
            for cand in data_peers {
                if new_replicas.len() >= target_replica_count {
                    break;
                }
                if !new_replicas.contains(&cand) {
                    new_replicas.push(cand);
                }
            }
        }

        let updated = range.transfer_to(new_owner_identity, new_replicas);
        let updated_wire = WireRangeOwnership::from_range(&updated);
        let event = ClusterCatalogEvent::UpdateRange {
            range: updated_wire.clone(),
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize UpdateRange: {err}")))?;
        // A quorum write can finish on the other mirror while the snapshot
        // streams. Check the owner's actual LSN under the same lock used by
        // both write paths, then close admission until the catalog advances.
        {
            let lock = self.range_write_lock(collection, range_id);
            let mut state = lock.lock();
            self.sync_from_supervisor_log();
            if self.catalog.read().range(&coll_id, RangeId::new(range_id)) != Some(&range)
                || self.supervisor.current_term() != term
                || !self.supervisor.has_valid_cluster_lease()
                || self.supervisor.is_stopped()
            {
                return Err(stale());
            }
            state.fence_handoff(
                range.version().value(),
                revision,
                copied_lsn,
                self.local_range_applied_lsn(collection, range_id),
            )?;
            if let Some(path) = self.runtime_ref()?.db().options().data_path.as_deref() {
                self.persist_handoff_fence(path, collection, range_id, range.version().value())?;
            }
        }
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(|err| RedDBError::Internal(format!("propose rebalance UpdateRange: {err}")))?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "rebalance UpdateRange not committed by supervisor quorum: {}",
                reply.error
            )));
        }

        // Only log order can decide between two proposals based on the
        // same version. A timeout never authorizes a local placement change.
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        loop {
            self.sync_from_supervisor_log();
            let current = self
                .catalog
                .read()
                .range(&coll_id, RangeId::new(range_id))
                .cloned();
            if let Some(current) = current.filter(|r| r.version() > range.version()) {
                if current.owner() != updated.owner() || current.epoch() != updated.epoch() {
                    return Err(stale());
                }
                if self.supervisor.is_control_leader() {
                    let _ = self.supervisor.broadcast_heartbeat_once().await;
                }
                return Ok(WireRangeOwnership::from_range(&current));
            }
            if Instant::now() >= deadline {
                return Err(stale());
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    /// Rebalance all placed collections (or one specific `filter_collection`)
    /// across all active data members. If a collection currently has fewer
    /// ranges than live data nodes (e.g., scaling a 3-range collection from 3
    /// to 4 nodes), automatically splits the widest range first so every node
    /// owns live hash-slot ranges!
    pub async fn rebalance_cluster_online(
        self: &Arc<Self>,
        filter_collection: Option<&str>,
    ) -> RedDBResult<Vec<WireRangeOwnership>> {
        // HTTP joins acknowledge membership before copying data. Overlapping
        // joins must plan against the final catalog of the preceding pass.
        let _pass = self.rebalance_pass.lock().await;
        self.sync_from_supervisor_log();
        let data_peers: Vec<String> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness)
            .map(|p| p.node_id.clone())
            .collect();
        if data_peers.len() < 2 {
            return Ok(Vec::new());
        }

        let collections: Vec<String> = {
            let catalog = self.catalog.read();
            let mut set = BTreeSet::new();
            for r in catalog.entries() {
                let name = r.collection().as_str();
                if filter_collection.is_none_or(|f| f.is_empty() || f == name) {
                    set.insert(name.to_string());
                }
            }
            set.into_iter().collect()
        };

        let mut moved_ranges = Vec::new();
        for coll_name in collections {
            let Ok(coll_id) = CollectionId::new(&coll_name) else {
                continue;
            };
            // Ensure at least `data_peers.len()` ranges exist by splitting the
            // widest range if needed (e.g. 3 -> 4 nodes on a 3-range table).
            loop {
                let current_ranges: Vec<WireRangeOwnership> = self
                    .catalog
                    .read()
                    .ranges_for(&coll_id)
                    .map(WireRangeOwnership::from_range)
                    .collect();
                if current_ranges.len() >= data_peers.len() {
                    break;
                }
                let Some(widest) = current_ranges
                    .iter()
                    .filter(|r| r.slot_end.saturating_sub(r.slot_start) >= 2)
                    .max_by_key(|r| r.slot_end.saturating_sub(r.slot_start))
                else {
                    break;
                };
                let _ = self
                    .split_range_online(&coll_name, widest.range_id, None)
                    .await?;
            }

            for _step in 0..64 {
                self.sync_from_supervisor_log();
                let Some((range_id, target_owner)) =
                    next_rebalance_move(&self.catalog.read(), &coll_id, &data_peers)
                else {
                    break;
                };
                let moved = self
                    .rebalance_range_online(&coll_name, range_id, &target_owner)
                    .await?;
                moved_ranges.push(moved);
            }
        }

        self.rebalance_hot_mirrors(filter_collection, &data_peers, &mut moved_ranges, 64)
            .await;
        Ok(moved_ranges)
    }

    pub fn join_member_blocking(
        self: &Arc<Self>,
        peer: ClusterPeerInfo,
    ) -> RedDBResult<ClusterTopologyReply> {
        self.block_on_cluster(self.join_member(peer))?
    }

    pub fn join_member_with_options_blocking(
        self: &Arc<Self>,
        peer: ClusterPeerInfo,
        auto_rebalance: bool,
    ) -> RedDBResult<ClusterTopologyReply> {
        self.block_on_cluster(self.join_member_with_options(peer, auto_rebalance))?
    }

    pub fn split_range_online_blocking(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        target_replica_id: Option<&str>,
    ) -> RedDBResult<(WireRangeOwnership, WireRangeOwnership)> {
        self.block_on_cluster(self.split_range_online(collection, range_id, target_replica_id))?
    }

    pub fn rebalance_range_online_blocking(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        new_owner_id: &str,
    ) -> RedDBResult<WireRangeOwnership> {
        self.block_on_cluster(self.rebalance_range_online(collection, range_id, new_owner_id))?
    }

    pub fn rebalance_cluster_online_blocking(
        self: &Arc<Self>,
        filter_collection: Option<&str>,
    ) -> RedDBResult<Vec<WireRangeOwnership>> {
        self.block_on_cluster(self.rebalance_cluster_online(filter_collection))?
    }

    fn require_complete_range(&self, collection: &str, range_id: RangeId) -> RedDBResult<()> {
        if self.range_install_incomplete(collection, range_id.value()) {
            return Err(RedDBError::Query(OWNER_UNAVAILABLE.into()));
        }
        Ok(())
    }

    // No placement or no usable routing key: falling back to the local
    // runtime would expose even the ranges held here only as mirrors.
    fn require_complete_local_collection(&self, collection: &str) -> RedDBResult<()> {
        if self.collection_install_incomplete(collection) {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        Ok(())
    }

    // A second range can complete during the read while the first stays fenced.
    fn check_read_generation(
        &self,
        name: &str,
        before: snapshot_installs::ReadGeneration,
    ) -> RedDBResult<()> {
        if before.completed != self.collection_read_generation(name).completed {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        Ok(())
    }

    /// Main query entrypoint intercepted by `QueryRequestExecutor` whenever
    /// this runtime is part of a sharded cluster.
    ///
    /// Returns `Ok(Some(result))` when the coordinator handled the query
    /// (locally with range fencing + hot-mirror replication, forwarded to the
    /// owner, or scatter-gathered across owners) or `Ok(None)` to let the local
    /// runtime execute non-sharded/system/session statements directly.
    pub fn intercept_query(
        self: &Arc<Self>,
        sql: &str,
        params: &[Value],
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        local_only: bool,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        self.intercept_query_with_expr(
            sql,
            params,
            None,
            requested_commit_policy,
            incoming_hops,
            local_only,
        )
    }

    /// Cluster query entrypoint accepting an optional already-parsed and
    /// parameter-bound [`QueryExpr`] (used by prepared statements and to avoid
    /// re-parsing SQL twice on the local owner hot path).
    pub fn intercept_query_with_expr(
        self: &Arc<Self>,
        sql: &str,
        params: &[Value],
        preparsed_expr: Option<&QueryExpr>,
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        local_only: bool,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        if in_cluster_local_exec() {
            return Ok(None);
        }
        self.sync_from_supervisor_log();
        let runtime = self.runtime_ref()?;
        let connection_id = crate::runtime::execution_context::current_connection_id();
        let in_transaction = runtime.current_xid().is_some();

        let (classified, parsed_expr) = classify_cluster_query_with_expr(
            runtime,
            sql,
            params,
            preparsed_expr,
            |coll| self.shard_column_for(coll),
            |coll| self.time_bucket_ns_for(coll),
        );

        // Only a top-level point operation or insert batch can wait for a new owner. Keep
        // forwarded calls, transactions and administrative paths fail-fast.
        let deadline = (!local_only
            && incoming_hops == 0
            && !in_transaction
            && self.supervisor.inventory_id().is_some()
            && matches!(
                classified,
                ClusterStatement::SingleKeyOp { .. } | ClusterStatement::MultiRowInsert { .. }
            ))
        .then(|| Instant::now() + Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS));
        if !local_only {
            self.wait_for_admission(deadline)?;
        }

        match classified {
            ClusterStatement::LocalOnly => {
                if let Some(expr) = parsed_expr.as_ref() {
                    for name in crate::runtime::impl_core::collect_table_refs(expr) {
                        self.require_complete_local_collection(&name)?;
                    }
                }
                Ok(None)
            }
            ClusterStatement::TxnEnd => {
                self.txn_targets.lock().remove(&connection_id);
                Ok(None)
            }
            ClusterStatement::ClusterBroadcastSelect => {
                let res = {
                    let _guard = LocalExecGuard::enter();
                    runtime.execute_query_with_params(sql, params)?
                };
                if !local_only {
                    self.block_on_cluster(self.broadcast_local_select_to_peers(sql, params))??;
                }
                Ok(Some(res))
            }
            ClusterStatement::Ddl {
                collection,
                shard_column,
                time_bucket_ns,
                is_create,
            } => {
                let res = {
                    let _guard = LocalExecGuard::enter();
                    runtime.execute_query_with_params(sql, params)?
                };
                if !local_only {
                    if is_create {
                        self.block_on_cluster(self.broadcast_ddl_and_place(
                            &collection,
                            sql,
                            &shard_column,
                            time_bucket_ns,
                        ))??;
                    } else {
                        let broadcast_sql = if !params.is_empty() {
                            if let Some(QueryExpr::SetConfig { key, value }) = parsed_expr.as_ref()
                            {
                                let rendered_val = match value {
                                    Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
                                    Value::Integer(n) => n.to_string(),
                                    Value::BigInt(n) => n.to_string(),
                                    Value::UnsignedInteger(n) => n.to_string(),
                                    Value::Float(f) => f.to_string(),
                                    Value::Boolean(b) => b.to_string(),
                                    other => {
                                        format!("'{}'", other.to_string().replace('\'', "''"))
                                    }
                                };
                                std::borrow::Cow::Owned(format!(
                                    "SET CONFIG {key} = {rendered_val}"
                                ))
                            } else {
                                std::borrow::Cow::Borrowed(sql)
                            }
                        } else {
                            std::borrow::Cow::Borrowed(sql)
                        };
                        self.block_on_cluster(
                            self.broadcast_ddl_only(&collection, &broadcast_sql),
                        )??;
                    }
                }
                Ok(Some(res))
            }
            ClusterStatement::SingleKeyOp {
                collection,
                shard_key,
                is_write,
            } => {
                let coll_id = CollectionId::new(&collection)
                    .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
                // Auto-place collection on first access if created out-of-band
                // (or on first write for auto-creating key models such as Config/KV).
                if self.catalog.read().ranges_for(&coll_id).next().is_none() {
                    self.require_complete_local_collection(&collection)?;
                    let auto_place_keyed_write = is_write
                        && matches!(
                            parsed_expr,
                            Some(
                                QueryExpr::ConfigCommand(_)
                                    | QueryExpr::KvCommand(_)
                                    | QueryExpr::ProbabilisticCommand(_)
                            )
                        );
                    if !local_only
                        && (runtime.db().store().get_collection(&collection).is_some()
                            || auto_place_keyed_write)
                    {
                        let col = if auto_place_keyed_write {
                            "key".to_string()
                        } else {
                            self.shard_column_for(&collection)
                        };
                        self.block_on_cluster(self.ensure_collection_placed(&collection, &col))??;
                    } else {
                        return Ok(None);
                    }
                }

                // Explicit multi-statement transaction guard (PRD #987 / issue #1002):
                // never silently forward transactions, and reject cross-writer txns.
                if in_transaction && is_write {
                    let catalog = self.catalog.read();
                    let mut targets = self.txn_targets.lock();
                    let entry = targets.entry(connection_id).or_default();
                    entry.push(KeyTarget::new(coll_id.clone(), shard_key.clone()));
                    match catalog.plan_write_transaction(entry) {
                        Ok(plan) => {
                            if plan.writer() != &self.local_identity {
                                // Transaction targets a remote owner: MUST redirect, never forward!
                                let routed = RoutedRequest::new(
                                    coll_id.clone(),
                                    shard_key.clone(),
                                    RequestOperation::Transaction,
                                )
                                .with_payload_len(sql.len());
                                let decision = catalog.plan_route(
                                    &self.local_identity,
                                    &routed,
                                    &self.routing_policy(),
                                );
                                if let RouteDecision::Redirect { hint, reason } = decision {
                                    return Err(RedDBError::MovedRedirect(
                                        self.build_moved_redirect(&hint, &shard_key, reason),
                                    ));
                                }
                            }
                        }
                        Err(WriteTransactionReject::CrossRange { writers }) => {
                            entry.pop();
                            return Err(RedDBError::InvalidOperation(
                                WriteTransactionReject::CrossRange { writers }.to_string(),
                            ));
                        }
                        Err(other) => {
                            entry.pop();
                            return Err(RedDBError::InvalidOperation(other.to_string()));
                        }
                    }
                }

                let operation = if in_transaction {
                    RequestOperation::Transaction
                } else {
                    RequestOperation::SafePointOp
                };
                let routed = RoutedRequest::new(coll_id.clone(), shard_key.clone(), operation)
                    .with_payload_len(sql.len());
                let policy = if local_only {
                    RoutingPolicy::redirect_only()
                } else {
                    self.routing_policy()
                };
                let can_retry_transition = !in_transaction
                    && !local_only
                    && incoming_hops == 0
                    && policy.forwarding_enabled();
                let is_coalesceable_read_kind = parsed_expr.is_none()
                    || matches!(
                        parsed_expr,
                        Some(
                            QueryExpr::Table(_)
                                | QueryExpr::KvCommand(_)
                                | QueryExpr::ConfigCommand(_)
                                | QueryExpr::QueueCommand(_)
                                | QueryExpr::QueueSelect(_)
                                | QueryExpr::ProbabilisticCommand(_)
                        )
                    );
                let read_until = (can_retry_transition && !is_write && is_coalesceable_read_kind)
                    .then(|| self.read_reassignment_deadline());
                let is_eligible_single_key_read = !is_write
                    && !in_transaction
                    && is_coalesceable_read_kind
                    && read_coalescer::is_sql_coalesceable(sql);
                // Lazily construct a `SingleFlightKey` only when entering the
                // coalescer (remote forwards or opt-in local coalescing rollback),
                // avoiding 6 heap allocations per hot local direct read (`B-66`).
                let build_sf_key = |range_id: u64, epoch: u64| {
                    let params_json = encode_values_json(params).ok()?;
                    let auth_identity = crate::runtime::execution_context::current_auth_identity()
                        .map(|(user, role)| (user, format!("{role:?}")));
                    let auth_principal =
                        crate::runtime::execution_context::current_auth_principal()
                            .map(|u| u.to_string());
                    let tenant = crate::runtime::execution_context::current_tenant();
                    Some(read_coalescer::SingleFlightKey {
                        collection: collection.clone(),
                        range_id,
                        epoch,
                        sql: sql.to_string(),
                        params_json,
                        auth_identity,
                        auth_principal,
                        tenant,
                    })
                };
                let mut attempt = 0;
                let mut skip_retry_sleep = false;
                loop {
                    if attempt > 0 {
                        if !skip_retry_sleep {
                            std::thread::sleep(Duration::from_millis(50));
                        }
                        skip_retry_sleep = false;
                        self.sync_from_supervisor_log();
                        self.wait_for_admission(deadline)?;
                    }
                    attempt += 1;
                    let decision = {
                        let catalog = self.catalog.read();
                        catalog.plan_route(&self.local_identity, &routed, &policy)
                    };

                    let step = match decision {
                        RouteDecision::Local { range_id, epoch } => {
                            if is_eligible_single_key_read {
                                if !self.read_coalescer.local_coalescing_enabled() {
                                    // B-66: execute cheap local eligible reads directly,
                                    // preserving 100% of owner/epoch/generation/MVCC/RLS
                                    // fences inside `execute_local_single_key` without
                                    // single-flight shard mutex or wave serialization.
                                    let started = Instant::now();
                                    let result = self.execute_local_single_key(
                                        &coll_id,
                                        &shard_key,
                                        range_id,
                                        epoch,
                                        sql,
                                        params,
                                        parsed_expr.clone(),
                                        false,
                                        requested_commit_policy,
                                    );
                                    self.read_coalescer.record_local_direct(started.elapsed());
                                    result.map(Some)
                                } else if let Some(sf_key) =
                                    build_sf_key(range_id.value(), epoch.value())
                                {
                                    self.read_coalescer.execute_path(
                                        read_coalescer::ReadPath::Local,
                                        sf_key,
                                        || {
                                            self.execute_local_single_key(
                                                &coll_id,
                                                &shard_key,
                                                range_id,
                                                epoch,
                                                sql,
                                                params,
                                                parsed_expr.clone(),
                                                false,
                                                requested_commit_policy,
                                            )
                                            .map(Some)
                                        },
                                    )
                                } else {
                                    let started = Instant::now();
                                    let result = self.execute_local_single_key(
                                        &coll_id,
                                        &shard_key,
                                        range_id,
                                        epoch,
                                        sql,
                                        params,
                                        parsed_expr.clone(),
                                        false,
                                        requested_commit_policy,
                                    );
                                    self.read_coalescer.record_local_direct(started.elapsed());
                                    result.map(Some)
                                }
                            } else {
                                self.execute_local_single_key(
                                    &coll_id,
                                    &shard_key,
                                    range_id,
                                    epoch,
                                    sql,
                                    params,
                                    parsed_expr.clone(),
                                    is_write,
                                    requested_commit_policy,
                                )
                                .map(Some)
                            }
                        }
                        RouteDecision::Forward { ref hint } => {
                            let forwarded = if is_eligible_single_key_read {
                                if let Some(sf_key) =
                                    build_sf_key(hint.range_id().value(), hint.epoch().value())
                                {
                                    self.read_coalescer.execute_path(
                                        read_coalescer::ReadPath::Forward,
                                        sf_key,
                                        || {
                                            self.forward_single_key_to_owner(
                                                &decision,
                                                &routed,
                                                hint,
                                                &shard_key,
                                                sql,
                                                params,
                                                requested_commit_policy,
                                                incoming_hops,
                                                read_until,
                                            )
                                        },
                                    )
                                } else {
                                    let started = Instant::now();
                                    let res = self.forward_single_key_to_owner(
                                        &decision,
                                        &routed,
                                        hint,
                                        &shard_key,
                                        sql,
                                        params,
                                        requested_commit_policy,
                                        incoming_hops,
                                        read_until,
                                    );
                                    self.read_coalescer.record_forward_direct(started.elapsed());
                                    res
                                }
                            } else {
                                let started = (!is_write).then(Instant::now);
                                let res = self.forward_single_key_to_owner(
                                    &decision,
                                    &routed,
                                    hint,
                                    &shard_key,
                                    sql,
                                    params,
                                    requested_commit_policy,
                                    incoming_hops,
                                    read_until,
                                );
                                if let Some(started) = started {
                                    self.read_coalescer.record_forward_direct(started.elapsed());
                                }
                                res
                            };
                            match forwarded {
                                // Either no mutation was sent, or a SELECT has a new owner.
                                Ok(None)
                                    if can_retry_transition
                                        && deadline
                                            .or(read_until)
                                            .is_some_and(|t| Instant::now() < t) =>
                                {
                                    if read_until.is_some() {
                                        // `wait_for_read_reassignment` already observed
                                        // the catalog change; route immediately without
                                        // burning a 50ms backoff sleep.
                                        skip_retry_sleep = true;
                                    }
                                    continue;
                                }
                                Ok(None) => {
                                    return Err(RedDBError::Query(OWNER_UNAVAILABLE.into()))
                                }
                                Ok(Some(res)) => {
                                    if let Some(QueryExpr::QueueCommand(cmd)) = parsed_expr.as_ref()
                                    {
                                        let notify_target = match cmd {
                                            reddb_rql::ast::QueueCommand::Nack {
                                                queue, ..
                                            } => Some((queue.as_str(), true)),
                                            reddb_rql::ast::QueueCommand::Push {
                                                queue, ..
                                            }
                                            | reddb_rql::ast::QueueCommand::PushBatch {
                                                queue,
                                                ..
                                            }
                                            | reddb_rql::ast::QueueCommand::GroupSeek {
                                                queue,
                                                ..
                                            } => Some((queue.as_str(), false)),
                                            reddb_rql::ast::QueueCommand::Move {
                                                destination,
                                                ..
                                            } => Some((destination.as_str(), false)),
                                            _ => None,
                                        };
                                        if let Some((queue, always_notify)) = notify_target {
                                            let is_local_mirror = !always_notify
                                                && self
                                                    .catalog
                                                    .read()
                                                    .range(&coll_id, hint.range_id())
                                                    .is_some_and(|r| {
                                                        r.role_of(&self.local_identity)
                                                            != RangeRole::NoCopy
                                                    });
                                            if always_notify || !is_local_mirror {
                                                runtime
                                                    .queue_wait_registry()
                                                    .notify_queue_all_scopes(queue);
                                            }
                                        }
                                    }
                                    Ok(Some(res))
                                }
                                Err(err) => Err(err),
                            }
                        }
                        RouteDecision::Redirect { hint, reason } => Err(RedDBError::MovedRedirect(
                            self.build_moved_redirect(&hint, &shard_key, reason),
                        )),
                        RouteDecision::Unroutable { .. } if attempt > 1 => {
                            Err(RedDBError::Query(OWNER_UNAVAILABLE.into()))
                        }
                        RouteDecision::Unroutable { .. } => {
                            self.require_complete_local_collection(&collection)?;
                            Ok(None)
                        }
                    };

                    match step {
                        Ok(res) => return Ok(res),
                        Err(err)
                            if can_retry_transition
                                && attempt < 8
                                && is_transient_epoch_transition_error(&err) =>
                        {
                            continue;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            ClusterStatement::MultiRowInsert {
                collection,
                entity_type,
                rows,
                columns,
                shard_keys,
            } => {
                let coll_id = CollectionId::new(&collection)
                    .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
                if self.catalog.read().ranges_for(&coll_id).next().is_none() {
                    self.require_complete_local_collection(&collection)?;
                    if runtime.db().store().get_collection(&collection).is_some() && !local_only {
                        let col = self.shard_column_for(&collection);
                        self.block_on_cluster(self.ensure_collection_placed(&collection, &col))??;
                    } else {
                        return Ok(None);
                    }
                }

                let targets: Vec<KeyTarget> = shard_keys
                    .iter()
                    .map(|k| KeyTarget::new(coll_id.clone(), k.clone()))
                    .collect();

                if in_transaction {
                    let catalog = self.catalog.read();
                    let mut txn_map = self.txn_targets.lock();
                    let entry = txn_map.entry(connection_id).or_default();
                    let prev_len = entry.len();
                    entry.extend(targets.iter().cloned());
                    if let Err(err) = catalog.plan_write_transaction(entry) {
                        entry.truncate(prev_len);
                        return Err(RedDBError::InvalidOperation(err.to_string()));
                    }
                }

                let grouped = self.group_insert(&coll_id, &shard_keys, 0..shard_keys.len())?;

                // Single-owner batch fast path: keep original SQL/AST untouched!
                if grouped.len() == 1 {
                    let ((owner, range_id, epoch), _) = grouped.into_iter().next().unwrap();
                    if owner == self.local_identity {
                        let res = self.execute_local_single_key(
                            &coll_id,
                            &shard_keys[0],
                            range_id,
                            epoch,
                            sql,
                            params,
                            parsed_expr,
                            true,
                            requested_commit_policy,
                        )?;
                        return Ok(Some(res));
                    }
                    let routed = RoutedRequest::new(
                        coll_id.clone(),
                        shard_keys[0].clone(),
                        if in_transaction {
                            RequestOperation::Transaction
                        } else {
                            RequestOperation::SafePointOp
                        },
                    )
                    .with_payload_len(sql.len());
                    let decision = self.catalog.read().plan_route(
                        &self.local_identity,
                        &routed,
                        &self.routing_policy(),
                    );
                    return match decision {
                        RouteDecision::Forward { ref hint } => Ok(Some(
                            self.forward_single_key_to_owner(
                                &decision,
                                &routed,
                                hint,
                                &shard_keys[0],
                                sql,
                                params,
                                requested_commit_policy,
                                incoming_hops,
                                None,
                            )?
                            .ok_or_else(|| RedDBError::Query(OWNER_UNAVAILABLE.into()))?,
                        )),
                        RouteDecision::Redirect { hint, reason } => Err(RedDBError::MovedRedirect(
                            self.build_moved_redirect(&hint, &shard_keys[0], reason),
                        )),
                        _ => {
                            self.require_complete_local_collection(&collection)?;
                            Ok(None)
                        }
                    };
                }

                // Multi-owner autocommit batch: reject if explicit transaction
                // or redirect-only policy; otherwise split & fan out per owner!
                if in_transaction {
                    let catalog = self.catalog.read();
                    let err = catalog
                        .plan_write_transaction(&targets)
                        .expect_err("multi-owner batch must be rejected in transaction");
                    return Err(RedDBError::InvalidOperation(err.to_string()));
                }

                let conflict = batch_insert::retry_key(
                    parsed_expr.as_ref(),
                    &self.shard_column_for(&collection),
                    &rows,
                )?;
                let total_affected = self.insert_groups(
                    &coll_id,
                    &shard_keys,
                    entity_type,
                    &columns,
                    &rows,
                    grouped,
                    conflict,
                    requested_commit_policy,
                    incoming_hops,
                    deadline,
                )?;
                Ok(Some(RuntimeQueryResult::dml_result(
                    sql.to_string(),
                    total_affected,
                    "insert",
                    "cluster",
                )))
            }
            ClusterStatement::ScatterRead {
                collection,
                is_count_star,
                has_filter,
                limit,
            } => {
                let coll_id = CollectionId::new(&collection)
                    .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
                if self.catalog.read().ranges_for(&coll_id).next().is_none() {
                    self.require_complete_local_collection(&collection)?;
                    return Ok(None);
                }
                let res = self.execute_scatter_read(
                    &coll_id,
                    sql,
                    params,
                    parsed_expr,
                    is_count_star,
                    has_filter,
                    limit,
                    local_only,
                )?;
                Ok(Some(res))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_local_single_key(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        shard_key: &[u8],
        range_id: RangeId,
        epoch: OwnershipEpoch,
        sql: &str,
        params: &[Value],
        parsed_expr: Option<QueryExpr>,
        is_write: bool,
        requested_commit_policy: Option<CommitPolicy>,
    ) -> RedDBResult<RuntimeQueryResult> {
        let runtime = self.runtime_ref()?;
        if !is_write {
            let generation = self.collection_read_generation(coll_id.as_str());
            let check_owner = || {
                let catalog = self.catalog.read();
                if !catalog
                    .route_shard_key(coll_id, shard_key)
                    .is_some_and(|r| {
                        r.range_id() == range_id
                            && r.epoch() == epoch
                            && r.owner() == &self.local_identity
                    })
                {
                    return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                }
                self.require_complete_range(coll_id.as_str(), range_id)
            };
            check_owner()?;
            let _guard = LocalExecGuard::enter();
            let result = match parsed_expr {
                Some(expr) => runtime.execute_prepared_query(sql, expr),
                None => runtime.execute_query_with_params(sql, params),
            }?;
            check_owner()?;
            self.check_read_generation(coll_id.as_str(), generation)?;
            return Ok(result);
        }

        if let Some(QueryExpr::QueueCommand(reddb_rql::ast::QueueCommand::GroupSeek {
            queue,
            group,
            ..
        })) = parsed_expr.as_ref()
        {
            // Consumer-group seek offsets live in `red.queue.meta` rather than
            // the queue's entity collection, so the queue range WAL does not
            // capture them. Execute authoritatively on the range owner under
            // the owner fence and lease, then replicate the resolved position
            // watermark idempotently across all data peers via DDL sync.
            let queue_name = queue.clone();
            let group_name = group.clone();
            let _write = self.track_write();
            let range_lock = self.range_write_lock(coll_id.as_str(), range_id.value());
            let _write_state = range_lock.lock();
            self.require_complete_range(coll_id.as_str(), range_id)?;
            {
                let catalog = self.catalog.read();
                catalog
                    .admit_public_write(&self.local_identity, coll_id, shard_key, epoch)
                    .map_err(|reject| match reject {
                        crate::cluster::RangeWriteReject::NotOwner {
                            collection,
                            range_id,
                            owner,
                            ..
                        } => {
                            let slot = Some(u64::from(hash_shard_key_to_slot(shard_key).value()));
                            let owner_id = node_id_from_identity(&owner);
                            let owner_addr = self
                                .peer_info(&owner_id)
                                .map(|p| p.preferred_client_addr())
                                .unwrap_or(owner_id);
                            RedDBError::MovedRedirect(MovedRedirect {
                                slot,
                                collection: collection.as_str().to_string(),
                                range_id: range_id.value(),
                                owner_addr,
                                ownership_epoch: epoch.value(),
                                catalog_version: catalog.topology_snapshot().version().value(),
                                reason: "not_owner".to_string(),
                            })
                        }
                        other => RedDBError::ReadOnly(other.to_string()),
                    })?;
            }
            if !self.supervisor.has_valid_cluster_lease() {
                return Err(RedDBError::ReadOnly(format!(
                    "cluster owner lease expired for {}/{} — self-fenced until quorum is restored",
                    coll_id, range_id
                )));
            }
            let result = {
                let _guard = LocalExecGuard::enter();
                match parsed_expr {
                    Some(expr) => runtime.execute_prepared_query(sql, expr),
                    None => runtime.execute_query_with_params(sql, params),
                }?
            };
            let committed_position = result
                .result
                .records
                .first()
                .and_then(|row| row.get("committed_position"))
                .and_then(|v| match v {
                    Value::UnsignedInteger(n) => Some(*n),
                    Value::Integer(n) | Value::BigInt(n) if *n >= 0 => Some(*n as u64),
                    _ => None,
                })
                .unwrap_or(0);
            let resolved_target = if committed_position == 0 {
                reddb_rql::ast::QueueGroupSeekTarget::Earliest
            } else {
                reddb_rql::ast::QueueGroupSeekTarget::Position(committed_position.saturating_add(1))
            };
            let mirror_sql = reddb_rql::renderer::render(&QueryExpr::QueueCommand(
                reddb_rql::ast::QueueCommand::GroupSeek {
                    queue: queue_name,
                    group: group_name,
                    target: resolved_target,
                },
            ));
            drop(_write_state);
            self.block_on_cluster(self.broadcast_ddl_only(coll_id.as_str(), &mirror_sql))??;
            return Ok(result);
        }

        // Replaying a keyed fragment while its only quorum partner is
        // offline advances the owner LSN on each attempt and can outrun a
        // replacement snapshot. Probe before taking any write lock. Actual
        // admission and mirror ACKs are still required under the owner fence.
        if self.supervisor.inventory_id().is_some() {
            let policy = requested_commit_policy.unwrap_or(self.config.default_commit_policy);
            let peers = self.degraded_write_peers(coll_id, range_id, epoch, policy);
            if !peers.is_empty()
                && !self.peers_reachable(
                    peers,
                    Instant::now() + Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                )?
            {
                return Err(RedDBError::Query(MIRROR_QUORUM_UNAVAILABLE.into()));
            }
        }

        self.execute_local_range_write(
            coll_id,
            shard_key,
            range_id,
            epoch,
            requested_commit_policy,
            batch_insert::owner_ack_budget(self.supervisor.inventory_id().is_some(), sql.len()),
            || {
                let before = runtime.cdc_current_lsn();
                let is_kv_write = matches!(
                    parsed_expr,
                    Some(QueryExpr::KvCommand(
                        KvCommand::Put {
                            model: crate::catalog::CollectionModel::KV,
                            ..
                        } | KvCommand::Incr {
                            model: crate::catalog::CollectionModel::KV,
                            ..
                        } | KvCommand::Cas {
                            model: crate::catalog::CollectionModel::KV,
                            ..
                        }
                    ))
                ) || (parsed_expr.is_none()
                    && runtime
                        .db()
                        .collection_contract_arc(coll_id.as_str())
                        .is_some_and(|contract| {
                            contract.declared_model == crate::catalog::CollectionModel::KV
                        }));
                let prior_kv_id = if is_kv_write {
                    std::str::from_utf8(shard_key)
                        .ok()
                        .and_then(|key| runtime.get_kv(coll_id.as_str(), key).ok().flatten())
                        .map(|(_, id)| id)
                } else {
                    None
                };
                let capture = runtime.current_xid().is_none()
                    && match &parsed_expr {
                        Some(QueryExpr::Insert(query)) => query.on_conflict.is_some(),
                        // Local fragments are parsed inside the mutation engine.
                        None => true,
                        _ => false,
                    };
                let write = || match parsed_expr {
                    Some(expr) => runtime.execute_prepared_query(sql, expr),
                    None => runtime.execute_query_with_params(sql, params),
                };
                let (result, captured) = if capture {
                    batch_insert::capture_insert(
                        coll_id.as_str(),
                        &self.shard_column_for(coll_id.as_str()),
                        write,
                    )?
                } else {
                    (write()?, None)
                };
                // A global CDC poll can truncate a large batch or include concurrent writers.
                // For keyed replays use the exact mutation outputs instead.
                let cdc = if let Some(batch) = &captured {
                    if result.affected_rows != batch.inserted.len() as u64 {
                        return Err(RedDBError::Query(FORWARD_UNCERTAIN.into()));
                    }
                    Vec::new()
                } else {
                    runtime.cdc_poll(before, 4096)
                };
                // Atomic non-versioned KV replacements (`kv_write::create(..., Some(old_id))`)
                // physically remove `old_id` and insert `new_id` on the owner while emitting
                // only `Insert(new_id)` to `CdcBuffer` (1P+2R synthesizes `Delete(old_id)`
                // inside `impl_cdc.rs`, whereas cluster range replication polls `CdcBuffer`).
                // Prepend `Delete(old_id)` when `old_id` was physically removed so mirrors
                // never retain duplicate stale rows for the replaced key.
                let replaced_kv_delete = if result.affected_rows > 0 {
                    if let Some(old_id) = prior_kv_id {
                        let has_insert = cdc.iter().any(|event| {
                            event.collection == coll_id.as_str()
                                && event.operation == ChangeOperation::Insert
                        });
                        let already_deleted = cdc.iter().any(|event| {
                            event.collection == coll_id.as_str()
                                && event.operation == ChangeOperation::Delete
                                && event.entity_id == old_id.raw()
                        });
                        let removed = has_insert
                            && !already_deleted
                            && runtime
                                .db()
                                .store()
                                .try_get(coll_id.as_str(), old_id, usize::MAX)
                                .map_err(RedDBError::from)?
                                .is_none();
                        removed.then(|| (ChangeOperation::Delete, old_id.raw(), "kv".to_string()))
                    } else {
                        None
                    }
                } else {
                    None
                };
                let batch = captured.unwrap_or_default();
                let changes = replaced_kv_delete
                    .into_iter()
                    .chain(
                        cdc.into_iter()
                            .filter(move |event| {
                                event.collection == coll_id.as_str()
                                    && (!is_kv_write
                                        || event.operation != ChangeOperation::Delete
                                        || prior_kv_id
                                            .is_some_and(|id| id.raw() == event.entity_id))
                            })
                            .map(|event| (event.operation, event.entity_id, event.entity_kind)),
                    )
                    .chain(
                        batch
                            .inserted
                            .into_iter()
                            .map(|id| (ChangeOperation::Insert, id, "row".into())),
                    )
                    .chain(
                        batch
                            .skipped
                            .into_iter()
                            .map(|id| (ChangeOperation::Update, id, "row".into())),
                    );
                let affected = result.affected_rows;
                Ok((result, affected, changes))
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_local_range_write<R, I>(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        shard_key: &[u8],
        range_id: RangeId,
        epoch: OwnershipEpoch,
        requested_commit_policy: Option<CommitPolicy>,
        ack_timeout: Duration,
        write: impl FnOnce() -> RedDBResult<(R, u64, I)>,
    ) -> RedDBResult<R>
    where
        I: Iterator<Item = (ChangeOperation, u64, String)>,
    {
        let runtime = self.runtime_ref()?;
        // Select mirrors and enqueue under the same lock as a mirror cutover.
        let _write = self.track_write();
        let range_lock = self.range_write_lock(coll_id.as_str(), range_id.value());
        let mut write_state = range_lock.lock();
        self.require_complete_range(coll_id.as_str(), range_id)?;
        let effective_policy = requested_commit_policy.unwrap_or(self.config.default_commit_policy);
        // Fencing below routing (ADR 0037 / issue #990 / #997):
        // 1. Verify catalog owner + epoch via `admit_public_write`.
        let (replica_addrs, needed_remote_acks, range_slot_start, range_slot_end) = {
            let catalog = self.catalog.read();
            let range = catalog
                .admit_public_write(&self.local_identity, coll_id, shard_key, epoch)
                .map_err(|reject| match reject {
                    crate::cluster::RangeWriteReject::NotOwner {
                        collection,
                        range_id,
                        owner,
                        ..
                    } => {
                        let slot = Some(u64::from(hash_shard_key_to_slot(shard_key).value()));
                        let owner_id = node_id_from_identity(&owner);
                        let owner_addr = self
                            .peer_info(&owner_id)
                            .map(|p| p.preferred_client_addr())
                            .unwrap_or(owner_id);
                        RedDBError::MovedRedirect(MovedRedirect {
                            slot,
                            collection: collection.as_str().to_string(),
                            range_id: range_id.value(),
                            owner_addr,
                            ownership_epoch: epoch.value(),
                            catalog_version: catalog.topology_snapshot().version().value(),
                            reason: "not_owner".to_string(),
                        })
                    }
                    other => RedDBError::ReadOnly(other.to_string()),
                })?;
            let slot_start = match range.bounds().lower() {
                RangeBound::Min => 0,
                RangeBound::Key(bytes) if bytes.len() >= 2 => {
                    u16::from_be_bytes([bytes[0], bytes[1]])
                }
                _ => 0,
            };
            let slot_end = match range.bounds().upper() {
                RangeBound::Max => PRODUCTION_HASH_SLOT_COUNT,
                RangeBound::Key(bytes) if bytes.len() >= 2 => {
                    u16::from_be_bytes([bytes[0], bytes[1]])
                }
                _ => PRODUCTION_HASH_SLOT_COUNT,
            };
            let (addrs, needed) = write_state.targets(self, range, effective_policy)?;
            (addrs, needed, slot_start, slot_end)
        };

        // 2. Verify live cluster lease (owner self-fence when partitioned from quorum).
        if !self.supervisor.has_valid_cluster_lease() {
            return Err(RedDBError::ReadOnly(format!(
                "cluster owner lease expired for {}/{} — self-fenced until quorum is restored",
                coll_id, range_id
            )));
        }

        let coll_name = coll_id.as_str().to_string();
        let shard_col = self.shard_column_for(&coll_name);
        let time_bucket_ns = self.time_bucket_ns_for(&coll_name);

        // Serialize per-(collection, range_id) during local write staging + CDC
        // capture + monotonic range-LSN assignment + ordered coalescing shipper
        // enqueue, while deferring local `WalDurableGrouped` `fdatasync` until
        // right after `range_write_lock` is released!
        //
        // That drops lock hold time from ~900 µs to ~40 µs so concurrent
        // writers on the same range coalesce into ONE owner WAL fsync AND ONE
        // mirror gRPC RPC, AND overlaps owner local `fdatasync` in parallel
        // with in-flight mirror replication RPCs before client acknowledgement.
        let db_for_fsync = runtime.db();
        let store_for_fsync = db_for_fsync.store();
        let (
            result,
            ack_waiters,
            highest_range_lsn,
            inserted_entity_ids,
            expected,
            new_records,
            pending_local_fsyncs,
        ) = {
            // Capture `term` INSIDE `range_write_lock` so concurrent writers
            // during a supervisor election emit strictly monotonic `(term, lsn)`.
            let term = self.supervisor.current_term().max(1);
            let fsync_scope = store_for_fsync.begin_deferred_fsync_scope();
            let (result, expected, changes) = {
                let _guard = LocalExecGuard::enter();
                write()?
            };
            let db_snap = runtime.db();
            let store = db_snap.store();
            let format_version = store.format_version();
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;

            let mut records = Vec::new();
            let mut inserted_ids = Vec::new();
            let mut highest_lsn = 0u64;
            let mut series_tags_cache: Option<HashMap<u64, HashMap<String, String>>> = None;
            for (operation, entity_id, entity_kind) in changes {
                let entity_opt = mirror_change_entity_cached(
                    &store,
                    &coll_name,
                    operation,
                    entity_id,
                    &entity_kind,
                    &mut series_tags_cache,
                )?;
                if operation != ChangeOperation::Delete && entity_opt.is_none() {
                    // Concurrent replacement or deletion on another range of the
                    // same collection on this node physically removed the entity
                    // before our node-wide `cdc_poll` could inspect its shard
                    // key (`B-45b`). Never emit a payload-less `Insert`/`Update`
                    // record (which permanently wedges hot mirrors on missing
                    // entity payload); if this range's own write somehow lacked
                    // a live row, `check_replication_coverage` still fails closed.
                    continue;
                }
                let entity_id = entity_opt.as_ref().map_or(entity_id, |e| e.id.raw());
                // Filter out concurrent writes to OTHER ranges of the same
                // collection on this node so range streams never cross-contaminate.
                if let Some(ref entity) = entity_opt {
                    if let Some(ent_key) =
                        extract_entity_shard_key_for_collection(entity, &shard_col, time_bucket_ns)
                    {
                        let slot = hash_shard_key_to_slot(&ent_key).value();
                        if slot < range_slot_start || slot >= range_slot_end {
                            continue;
                        }
                    }
                }
                if operation == ChangeOperation::Insert {
                    inserted_ids.push(EntityId::new(entity_id));
                }
                let range_lsn = self.next_range_lsn(&coll_name, range_id.value());
                highest_lsn = highest_lsn.max(range_lsn);
                let version = if entity_kind == RANGE_METRICS_KIND {
                    RANGE_METRICS_FORMAT
                } else {
                    format_version
                };
                let entity_bytes = entity_opt
                    .as_ref()
                    .map(|e| UnifiedStore::serialize_entity(e, version));
                let metadata = if entity_opt.is_some() {
                    store
                        .try_get_metadata(&coll_name, EntityId::new(entity_id), usize::MAX)?
                        .map(|m| {
                            crate::replication::cdc::server_json_to_wire_json(
                                crate::application::entity::metadata_to_json(&m),
                            )
                        })
                } else {
                    None
                };
                let record = ChangeRecord {
                    term,
                    lsn: range_lsn,
                    timestamp,
                    operation,
                    collection: coll_name.clone(),
                    entity_id,
                    entity_kind,
                    entity_bytes,
                    metadata,
                    publication: None,
                    old_key: None,
                    refresh_records: None,
                    range_id: Some(range_id.value()),
                    ownership_epoch: Some(epoch.value()),
                };
                records.push(record);
            }
            let new_records = records.len();
            if highest_lsn > 0 {
                self.record_owner_commit(
                    &coll_name,
                    range_id.value(),
                    term,
                    highest_lsn,
                    epoch.value(),
                    &mut records,
                );
            }
            let mut waiters = Vec::new();
            if !records.is_empty() && !replica_addrs.is_empty() {
                let record_count = records.len() as u32;
                let encoded_fragments = self.encode_for_mirrors(&records, new_records);
                let expected_peers = replica_addrs.len().min(u8::MAX as usize) as u8;
                for addr in &replica_addrs {
                    if let Some(rx) = self.enqueue_mirror_batch_for_peers(
                        &coll_name,
                        range_id.value(),
                        addr,
                        term,
                        epoch.value(),
                        record_count,
                        Arc::clone(&encoded_fragments),
                        expected_peers,
                        needed_remote_acks > 0,
                    ) {
                        waiters.push(rx);
                    }
                }
            }
            let pending_local_fsyncs = fsync_scope.finish();
            (
                result,
                waiters,
                highest_lsn,
                inserted_ids,
                expected,
                new_records,
                pending_local_fsyncs,
            )
        };
        let waiting = needed_remote_acks > 0 && highest_range_lsn > 0;
        let _pending = waiting.then(|| write_state.await_ack());
        drop(write_state);

        // Complete the owner's coalesced local WAL `fdatasync` OUTSIDE
        // `range_write_lock` while the mirror shippers are already transmitting
        // and fsyncing on remote peers in parallel.
        store_for_fsync
            .complete_deferred_fsyncs(pending_local_fsyncs)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;

        if waiting {
            // Wait for `needed_remote_acks` ordered shippers to confirm durable
            // mirror application. Dropping remaining `oneshot::Receiver`s does
            // NOT cancel the remaining shipper tasks — every RF=3 mirror still
            // completes its batch cleanly in strict LSN order!
            let (acks, fenced_err) = self.block_on_cluster(wait_for_mirror_acks(
                ack_waiters,
                needed_remote_acks,
                ack_timeout,
                |error| {
                    tracing::warn!(
                        collection = %coll_name,
                        range_id = range_id.value(),
                        %error,
                        "range write was not acknowledged by a mirror"
                    );
                },
            ))?;

            if let Some(msg) = fenced_err {
                if acks == 0 {
                    // Zero hot-mirror replicas accepted this aborted epoch write:
                    // roll back uncommitted local inserts so a transparent retry
                    // on the new epoch+1 owner never leaves ghost duplicate rows.
                    if !inserted_entity_ids.is_empty() {
                        let mut state = range_lock.lock();
                        state.note_rollback();
                        self.recovery_wal
                            .lock()
                            .forget_range(&coll_name, range_id.value());
                        let _guard = LocalExecGuard::enter();
                        let db = runtime.db();
                        let store = db.store();
                        store
                            .stage_range_cursor(&coll_name, range_id.value(), None)
                            .map_err(|error| RedDBError::CommitUncertain {
                                lsn: highest_range_lsn,
                                detail: format!("invalidate rollback cursor: {error}"),
                            })?;
                        let removed = store
                            .delete_batch(&coll_name, &inserted_entity_ids)
                            .map_err(|error| RedDBError::CommitUncertain {
                                lsn: highest_range_lsn,
                                detail: format!("rollback fenced inserts: {error}"),
                            })?;
                        tracing::warn!(target: "reddb::cluster", collection = %coll_name,
                            range_id = range_id.value(), epoch = epoch.value(), lsn = highest_range_lsn,
                            removed = removed.len(), "rolled back fenced range inserts");
                    }
                    self.sync_from_supervisor_log();
                    return Err(RedDBError::ReadOnly(format!(
                        "range {coll_name}/{} fenced by hot-mirror replica: {msg}",
                        range_id.value()
                    )));
                }
                self.sync_from_supervisor_log();
                return Err(RedDBError::CommitUncertain {
                    lsn: highest_range_lsn,
                    detail: format!(
                        "range {coll_name}/{} partially acknowledged before epoch fence (acks={acks}): {msg}",
                        range_id.value()
                    ),
                });
            }
            if acks < needed_remote_acks {
                return Err(RedDBError::CommitUncertain {
                    lsn: highest_range_lsn,
                    detail: format!(
                        "cluster hot-mirror quorum not met for {coll_name}/{} (acks={acks} needed={needed_remote_acks})",
                        range_id.value()
                    ),
                });
            }
        }

        check_replication_coverage(needed_remote_acks, expected, new_records, highest_range_lsn)?;
        Ok(result)
    }

    // A dynamic cluster may elect a supervisor before it detects the missing
    // owner. Share one bounded wait across the entire read and leave an RPC
    // for the new owner within the default 30 s handler budget.
    fn read_reassignment_deadline(&self) -> Instant {
        let ms = self.config.failover_unreachable_ms.saturating_mul(2);
        Instant::now() + Duration::from_millis(ms.clamp(CLUSTER_RPC_TIMEOUT_MS, 25_000))
    }

    async fn wait_for_read_reassignment(
        &self,
        collection: &CollectionId,
        ranges: &[u64],
        owner: &NodeIdentity,
        until: Instant,
    ) -> bool {
        while Instant::now() < until && !self.supervisor.is_stopped() {
            let applied = self.catalog_applied.notified();
            let changed = {
                let catalog = self.catalog.read();
                ranges.iter().any(|&id| {
                    catalog
                        .range(collection, RangeId::new(id))
                        .is_some_and(|r| r.owner() != owner)
                })
            };
            if changed {
                return true;
            }
            if tokio::time::timeout_at(until.into(), applied)
                .await
                .is_err()
            {
                break;
            }
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    fn forward_single_key_to_owner(
        self: &Arc<Self>,
        decision: &RouteDecision,
        routed: &RoutedRequest,
        hint: &crate::cluster::routing::RoutingHint,
        shard_key: &[u8],
        sql: &str,
        params: &[Value],
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        read_until: Option<Instant>,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        let params_json = encode_values_json(params)?;
        let commit_policy_str = requested_commit_policy
            .map(CommitPolicy::detail_label)
            .unwrap_or_default();
        let owner_id = node_id_from_identity(hint.owner());
        let owner_peer = self.peer_info(&owner_id).ok_or_else(|| {
            RedDBError::Internal(format!("unknown range owner peer `{owner_id}`"))
        })?;
        let forward_result = self.forward_coordinator.execute(
            decision,
            routed,
            incoming_hops,
            CLUSTER_RPC_TIMEOUT_MS,
            |ctx| {
                let req = ClusterForwardRequest {
                    sql: sql.to_string(),
                    params_json,
                    commit_policy: commit_policy_str,
                    hop: u32::from(ctx.hop()),
                    collection: hint.collection().as_str().to_string(),
                    expected_range_id: ctx.range_id().value(),
                    expected_epoch: hint.epoch().value(),
                    local_only: false,
                    principal: String::new(),
                    tenant: String::new(),
                };
                self.block_on_cluster(async {
                    let rpc = self.supervisor.forward_query_with_stage(
                        &owner_peer.grpc_addr,
                        req,
                        Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                    );
                    if let Some(until) = read_until {
                        let range_ids = [hint.range_id().value()];
                        tokio::select! {
                            res = rpc => res,
                            changed = self.wait_for_read_reassignment(
                                hint.collection(),
                                &range_ids,
                                hint.owner(),
                                until,
                            ) => {
                                if changed {
                                    Err(ForwardQueryError::Connect(
                                        "range owner reassigned during in-flight read".to_string(),
                                    ))
                                } else {
                                    Err(ForwardQueryError::Connect(OWNER_UNAVAILABLE.to_string()))
                                }
                            }
                        }
                    } else {
                        rpc.await
                    }
                })
            },
        );

        let reply = match forward_result {
            Ok(outcome) => match outcome.into_response()? {
                Ok(reply) => reply,
                Err(ForwardQueryError::Connect(_))
                    if self.supervisor.inventory_id().is_some() && read_until.is_none() =>
                {
                    return Ok(None);
                }
                Err(ForwardQueryError::Dispatched(_))
                    if self.supervisor.inventory_id().is_some() && read_until.is_none() =>
                {
                    return Err(RedDBError::Query(FORWARD_UNCERTAIN.into()));
                }
                Err(ForwardQueryError::Connect(err) | ForwardQueryError::Dispatched(err)) => {
                    if let Some(until) = read_until {
                        if self.block_on_cluster(self.wait_for_read_reassignment(
                            hint.collection(),
                            &[hint.range_id().value()],
                            hint.owner(),
                            until,
                        ))? {
                            return Ok(None);
                        }
                        return Err(RedDBError::Query(OWNER_UNAVAILABLE.into()));
                    }
                    return Err(RedDBError::Internal(format!(
                        "forward RPC to {owner_id}: {err}"
                    )));
                }
            },
            Err(crate::cluster::routing::ForwardError::HopLimitExceeded { .. }) => {
                return Err(RedDBError::MovedRedirect(self.build_moved_redirect(
                    hint,
                    shard_key,
                    RedirectReason::ForwardingDisabled,
                )));
            }
            Err(err) => return Err(RedDBError::Internal(err.to_string())),
        };

        if !reply.moved_json.is_empty() {
            if let Ok(moved) = reddb_wire::decode_moved_redirect(&reply.moved_json) {
                return Err(RedDBError::MovedRedirect(moved));
            }
        }
        if !reply.ok {
            return Err(RedDBError::Query(reply.error));
        }

        decode_forward_reply_to_runtime_result(sql, reply).map(Some)
    }

    /// Execute a bounded scatter-gather read (`ReadFanout`) across every distinct
    /// range owner of `collection`, filtering each node's local leg strictly to
    /// rows whose shard key hashes into a range owned by that node (preventing
    /// double-counting of RF=3 hot-mirror copies!).
    #[allow(clippy::too_many_arguments)]
    fn execute_scatter_read(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        sql: &str,
        params: &[Value],
        parsed_expr: Option<QueryExpr>,
        is_count_star: bool,
        has_filter: bool,
        limit: Option<u64>,
        local_only: bool,
    ) -> RedDBResult<RuntimeQueryResult> {
        let runtime = self.runtime_ref()?;
        let coll_name = coll_id.as_str();
        let shard_col = self.shard_column_for(coll_name);
        let time_bucket_ns = self.time_bucket_ns_for(coll_name);
        let parsed_tq = match &parsed_expr {
            Some(QueryExpr::Table(tq)) => Some(tq.clone()),
            _ => None,
        };
        let count_star_col = count_star_output_name(parsed_tq.as_ref());
        let agg_spec = if is_count_star {
            None
        } else if let Some(ref tq) = parsed_tq {
            match plan_distributed_agg(tq) {
                DistributedAggPlan::NotAggregate => None,
                DistributedAggPlan::Supported(spec) => Some(spec),
                DistributedAggPlan::Unsupported(reason) => {
                    return Err(RedDBError::InvalidOperation(reason));
                }
            }
        } else {
            None
        };

        let check_owned_ranges = || -> RedDBResult<()> {
            if self.collection_install_incomplete(coll_name)
                && self.catalog.read().ranges_for(coll_id).any(|range| {
                    range.owner() == &self.local_identity
                        && self.range_install_incomplete(coll_name, range.range_id().value())
                })
            {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            }
            Ok(())
        };
        let execute_local_leg = || -> RedDBResult<RuntimeQueryResult> {
            let generation = self.collection_read_generation(coll_name);
            check_owned_ranges()?;
            let _guard = LocalExecGuard::enter();
            let result = if is_count_star {
                let count = if has_filter {
                    self.count_local_owned_filtered_rows(
                        runtime,
                        coll_id,
                        &shard_col,
                        time_bucket_ns,
                        sql,
                        parsed_expr.clone(),
                    )?
                } else {
                    self.count_local_owned_rows(runtime, coll_id, &shard_col, time_bucket_ns)?
                };
                build_count_star_result_with_name(sql, count_star_col, count)
            } else if let Some(ref spec) = agg_spec {
                let tq = parsed_tq.as_ref().expect("agg_spec derived from parsed_tq");
                let partials = self.compute_local_partial_agg(
                    runtime,
                    coll_id,
                    &shard_col,
                    time_bucket_ns,
                    sql,
                    tq,
                    spec,
                )?;
                encode_partial_agg_result(sql, spec, &partials)
            } else {
                let source = scatter_shard_field(&shard_col);
                let mut local = parsed_tq.clone();
                let hidden = local
                    .as_mut()
                    .and_then(|tq| project_shard_field(tq, source));
                let key = hidden.as_deref().unwrap_or(source);
                let mut raw = if let Some(mut tq) =
                    local.filter(|q| hidden.is_some() || q.limit.is_some() || q.offset.is_some())
                {
                    // Strip local LIMIT/OFFSET before filtering out RF=3 hot-mirror
                    // rows so surviving owned rows are never prematurely truncated.
                    tq.limit = None;
                    tq.offset = None;
                    runtime.execute_prepared_query(sql, QueryExpr::Table(tq))?
                } else {
                    runtime.execute_query_with_params(sql, params)?
                };
                // A projection can omit (or alias another column as) the shard
                // key. During a reset we must prove every row belongs to us.
                let needs_explicit_key = generation.pending
                    && (hidden.is_none() || !self.only_displaced_installs(coll_id));
                if needs_explicit_key || generation != self.collection_read_generation(coll_name) {
                    let projects_key = parsed_tq.as_ref().is_some_and(|tq| {
                        tq.select_items.iter().any(|item| match item {
                            SelectItem::Wildcard => true,
                            SelectItem::Expr {
                                expr: Expr::Column { field, .. },
                                alias: None,
                            } => field_ref_matches(field, source),
                            _ => false,
                        })
                    });
                    if hidden.is_some()
                        || !projects_key
                        || raw.result.records.iter().any(|r| r.get(key).is_none())
                    {
                        return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                    }
                }
                self.filter_result_to_owned_ranges(
                    &mut raw,
                    coll_id,
                    &shard_col,
                    key,
                    time_bucket_ns,
                )?;
                if let Some(hidden) = hidden {
                    raw.result.columns.retain(|c| c != &hidden);
                    for row in &mut raw.result.records {
                        row.remove_column(&hidden);
                    }
                }
                raw
            };
            check_owned_ranges()?;
            self.check_read_generation(coll_name, generation)?;
            Ok(result)
        };

        if local_only {
            return execute_local_leg();
        }

        // Only the coordinator can retry a read. A local install invalidates
        // the entire round just like a peer reporting a changed placement.
        let try_local_leg = || match execute_local_leg() {
            Err(RedDBError::Query(msg)) if msg == SCATTER_UNAVAILABLE => Ok(None),
            result => result.map(Some),
        };
        let params_json = encode_values_json(params)?;
        let mut completed = None;
        let read_until = (runtime.current_xid().is_none() && parsed_tq.is_some())
            .then(|| self.read_reassignment_deadline());

        let mut skip_scatter_sleep = false;
        for scatter_round in 0..8usize {
            if scatter_round > 0 {
                if !skip_scatter_sleep {
                    std::thread::sleep(Duration::from_millis(50));
                }
                skip_scatter_sleep = false;
                self.sync_from_supervisor_log();
            }

            // Snapshot exact collection range partition (`expected_all = local ⊔ remote`).
            let (expected_all, local_expected, remote_owners): (
                BTreeSet<u64>,
                Vec<u64>,
                Vec<(String, Vec<u64>)>,
            ) = {
                let catalog = self.catalog.read();
                let mut all_ids = BTreeSet::new();
                let mut local_ids = Vec::new();
                let mut by_owner: BTreeMap<String, Vec<u64>> = BTreeMap::new();
                for range in catalog.ranges_for(coll_id) {
                    let rid = range.range_id().value();
                    all_ids.insert(rid);
                    let owner_id = node_id_from_identity(range.owner());
                    if owner_id == self.config.node_id {
                        local_ids.push(rid);
                    } else {
                        by_owner.entry(owner_id).or_default().push(rid);
                    }
                }
                local_ids.sort_unstable();
                for ids in by_owner.values_mut() {
                    ids.sort_unstable();
                }
                let _policy = ReadFanoutPolicy::explicit(ReadFanoutBudget::new(
                    by_owner.len().saturating_add(1).max(1),
                    all_ids.len().max(1),
                    1_000_000,
                ));
                (all_ids, local_ids, by_owner.into_iter().collect())
            };

            if remote_owners.is_empty() {
                let Some(local_result) = try_local_leg()? else {
                    continue;
                };
                let local_after: Vec<u64> = {
                    let catalog = self.catalog.read();
                    let mut ids: Vec<u64> = catalog
                        .ranges_for(coll_id)
                        .filter(|r| r.owner() == &self.local_identity)
                        .map(|r| r.range_id().value())
                        .collect();
                    ids.sort_unstable();
                    ids
                };
                if local_after != local_expected || local_expected.is_empty() {
                    continue;
                }
                if let Some(ref spec) = agg_spec {
                    let merged = merge_partial_agg_results(sql, spec, vec![local_result])?;
                    return Ok(merged);
                }
                let mut single = local_result;
                if let Some(ref tq) = parsed_tq {
                    apply_scatter_order_offset_limit(
                        &mut single.result.records,
                        &tq.order_by,
                        tq.offset,
                        limit,
                    );
                } else if let Some(lim) = limit {
                    single.result.records.truncate(lim as usize);
                }
                single.result.pre_serialized_json = None;
                return Ok(single);
            }

            // Overlap remote peer gRPC scans with the local storage scan:
            // spawn all remote legs onto the tokio runtime first so network
            // packets leave immediately, then execute the local leg inline
            // while peers scan in parallel, then await the remote replies.
            let round = self.block_on_cluster(async {
                let mut set = JoinSet::new();
                let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
                for (owner_id, expected_ranges) in remote_owners {
                    let coord = Arc::clone(self);
                    let sql_owned = sql.to_string();
                    let params_owned = params_json.clone();
                    let coll = coll_id.clone();
                    set.spawn(async move {
                        let peer = coord.peer_info(&owner_id).ok_or_else(|| {
                            RedDBError::Internal(format!("unknown scatter peer `{owner_id}`"))
                        })?;
                        for attempt in 0..4usize {
                            let rpc = coord.supervisor.send_forward_query_rpc(
                                &peer.grpc_addr,
                                ClusterForwardRequest {
                                    sql: sql_owned.clone(),
                                    params_json: params_owned.clone(),
                                    commit_policy: String::new(),
                                    hop: 1,
                                    collection: coll.as_str().to_string(),
                                    expected_range_id: 0,
                                    expected_epoch: 0,
                                    local_only: true,
                                    principal: String::new(),
                                    tenant: String::new(),
                                },
                                timeout,
                            );
                            let reply = if let Some(until) = read_until {
                                let owner_ident = peer.identity();
                                tokio::select! {
                                    res = rpc => res,
                                    changed = coord.wait_for_read_reassignment(
                                        &coll,
                                        &expected_ranges,
                                        &owner_ident,
                                        until,
                                    ) => {
                                        if changed {
                                            return Ok::<_, RedDBError>((None, true));
                                        }
                                        return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                                    }
                                }
                            } else {
                                rpc.await
                            };
                            let reply = match reply {
                                Ok(reply) => reply,
                                Err(err) => {
                                    let Some(until) = read_until else {
                                        return Err(RedDBError::Internal(format!(
                                            "scatter read leg to {owner_id}: {err}"
                                        )));
                                    };
                                    if coord
                                        .wait_for_read_reassignment(
                                            &coll,
                                            &expected_ranges,
                                            &peer.identity(),
                                            until,
                                        )
                                        .await
                                    {
                                        // Discard this round. The next plan must cover
                                        // every range exactly once under its new owner.
                                        return Ok::<_, RedDBError>((None, true));
                                    }
                                    return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                                }
                            };
                            if !reply.ok {
                                if reply.error == SCATTER_UNAVAILABLE {
                                    break;
                                }
                                return Err(RedDBError::Query(reply.error));
                            }
                            let mut served = reply.served_ranges.clone();
                            served.sort_unstable();
                            if served == expected_ranges {
                                return Ok::<_, RedDBError>((Some(reply), false));
                            }
                            // An unexpected range needs a fresh coordinator snapshot.
                            if attempt == 3
                                || served.iter().any(|rid| !expected_ranges.contains(rid))
                            {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(40)).await;
                        }
                        Ok((None, false))
                    });
                }
                // A mirror-only ingress contributes no rows. Avoid touching
                // storage under repair, but keep scoped authorization checks.
                let local_res = if local_expected.is_empty()
                    && crate::runtime::execution_context::current_auth_identity().is_none()
                    && crate::runtime::execution_context::current_tenant().is_none()
                    && self.can_use_direct_storage_scan(runtime, coll_id, parsed_tq.as_ref())
                {
                    None
                } else {
                    let Some(result) = try_local_leg()? else {
                        set.shutdown().await;
                        return Ok(None);
                    };
                    Some(result)
                };
                let mut replies = Vec::new();
                while let Some(joined) = set.join_next().await {
                    let (maybe_reply, leg_reassigned) =
                        joined.map_err(|e| RedDBError::Internal(e.to_string()))??;
                    if leg_reassigned {
                        set.shutdown().await;
                        return Ok::<_, RedDBError>(Some((local_res, Vec::new(), true)));
                    }
                    if let Some(reply) = maybe_reply {
                        replies.push(reply);
                    }
                }
                Ok::<_, RedDBError>(Some((local_res, replies, false)))
            })??;
            let Some((local_result, remote_replies, reassigned)) = round else {
                continue;
            };
            if reassigned {
                skip_scatter_sleep = true;
                continue;
            }

            // Verify our local catalog did not shift mid-local-scan.
            let local_after: Vec<u64> = {
                let catalog = self.catalog.read();
                let mut ids: Vec<u64> = catalog
                    .ranges_for(coll_id)
                    .filter(|r| r.owner() == &self.local_identity)
                    .map(|r| r.range_id().value())
                    .collect();
                ids.sort_unstable();
                ids
            };
            if local_after != local_expected {
                continue;
            }

            // Enforce exact disjoint partition invariant across local + all remote
            // legs (zero dropped ranges AND zero double-counted ranges during live
            // online splits or rebalances!).
            let remote_served_refs: Vec<&[u64]> = remote_replies
                .iter()
                .map(|r| r.served_ranges.as_slice())
                .collect();
            let exact =
                scatter_partition_is_exact(&local_expected, &remote_served_refs, &expected_all);
            if exact {
                completed = Some((local_result, remote_replies));
                break;
            }
        }
        // Exhausting retries cannot make a missing or overlapping range safe.
        let (local_result, mut remote_replies) =
            completed.ok_or_else(|| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?;
        // With no local leg, use a covered owner's real schema and metadata.
        let local_result = match local_result {
            Some(result) => result,
            None => decode_forward_reply_to_runtime_result(
                sql,
                remote_replies
                    .pop()
                    .ok_or_else(|| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?,
            )?,
        };

        if is_count_star {
            let mut total = checked_count_star(&local_result)?;
            for reply in remote_replies {
                let leg = decode_forward_reply_to_runtime_result(sql, reply)?;
                total = total
                    .checked_add(checked_count_star(&leg)?)
                    .filter(|n| *n <= i64::MAX as u64)
                    .ok_or_else(|| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?;
            }
            let mut merged = build_count_star_result_with_name(sql, count_star_col, total);
            if let Some(ref tq) = parsed_tq {
                apply_scatter_order_offset_limit(
                    &mut merged.result.records,
                    &tq.order_by,
                    tq.offset,
                    limit,
                );
            } else if let Some(lim) = limit {
                merged.result.records.truncate(lim as usize);
            }
            merged.result.pre_serialized_json = None;
            return Ok(merged);
        }

        if let Some(ref spec) = agg_spec {
            let mut legs = Vec::with_capacity(1 + remote_replies.len());
            legs.push(local_result);
            for reply in remote_replies {
                legs.push(decode_forward_reply_to_runtime_result(sql, reply)?);
            }
            return merge_partial_agg_results(sql, spec, legs);
        }

        let mut merged = local_result;
        for reply in remote_replies {
            let leg = decode_forward_reply_to_runtime_result(sql, reply)?;
            if merged.result.columns.is_empty() && !leg.result.columns.is_empty() {
                merged.result.columns = leg.result.columns;
            }
            merged.result.records.extend(leg.result.records);
        }
        if let Some(ref tq) = parsed_tq {
            apply_scatter_order_offset_limit(
                &mut merged.result.records,
                &tq.order_by,
                tq.offset,
                limit,
            );
        } else if let Some(lim) = limit {
            merged.result.records.truncate(lim as usize);
        }
        merged.result.pre_serialized_json = None;
        Ok(merged)
    }

    /// Execute the local owned-ranges partial aggregation pass for a distributed
    /// `SUM`/`AVG`/`MIN`/`MAX`/`COUNT`/`GROUP BY` query.
    ///
    /// Fast path: when the query has simple conjunctive predicates (or none) on
    /// a resident non-RLS/non-TTL/non-VCS hash-sharded table, scans
    /// `SegmentManager::scan_for_each_zoned_with_stats` directly under an MVCC
    /// snapshot with zero per-row `QueryRecord` heap allocations, segment
    /// zone-map pruning, schema-pointer slot caching, filter-first rejection
    /// before shard-key hashing, and low-cardinality text ownership memoization.
    /// Falls back cleanly to `runtime.execute_prepared_query` for any complex
    /// expression, ordered sharding, RLS, TTL, VCS, or cold-evicted store.
    #[allow(clippy::too_many_arguments)]
    fn compute_local_partial_agg(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        sql: &str,
        tq: &TableQuery,
        spec: &DistributedAggSpec,
    ) -> RedDBResult<BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>> {
        if let Some(direct) = self.try_compute_local_partial_agg_direct(
            runtime,
            coll_id,
            shard_col,
            time_bucket_ns,
            tq,
            spec,
        )? {
            return Ok(direct);
        }
        self.compute_local_partial_agg_sql_fallback(
            runtime,
            coll_id,
            shard_col,
            time_bucket_ns,
            sql,
            tq,
            spec,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn compute_local_partial_agg_sql_fallback(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        sql: &str,
        tq: &TableQuery,
        spec: &DistributedAggSpec,
    ) -> RedDBResult<BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>> {
        let mut needed_cols: Vec<String> = Vec::new();
        let mut push_unique = |name: &str| {
            if !needed_cols.iter().any(|c| c.eq_ignore_ascii_case(name)) {
                needed_cols.push(name.to_string());
            }
        };
        let source = scatter_shard_field(shard_col);
        push_unique(source);
        for g in &spec.group_cols {
            push_unique(g);
        }
        for item in &spec.items {
            if let DistAggItem::Agg {
                arg_col: Some(col), ..
            } = item
            {
                push_unique(col);
            }
        }

        let mut scan_tq = tq.clone();
        scan_tq.columns = needed_cols
            .iter()
            .map(|c| Projection::Column(c.clone()))
            .collect();
        scan_tq.select_items = needed_cols
            .iter()
            .map(|c| SelectItem::Expr {
                expr: Expr::Column {
                    field: reddb_rql::ast::FieldRef::TableColumn {
                        table: coll_id.as_str().to_string(),
                        column: c.clone(),
                    },
                    span: reddb_rql::ast::Span::default(),
                },
                alias: None,
            })
            .collect();
        scan_tq.group_by.clear();
        scan_tq.group_by_exprs.clear();
        scan_tq.order_by.clear();
        scan_tq.limit = None;
        scan_tq.offset = None;

        let raw = runtime.execute_prepared_query(sql, QueryExpr::Table(scan_tq))?;
        let mut owned_filter = self.owned_hash_filter_for(coll_id, time_bucket_ns);
        let catalog = self.catalog.read();
        let mut groups: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();

        for rec in &raw.result.records {
            let owned = match rec.get(source) {
                Some(val) if shard_col == DOCUMENT_SHARD_COLUMN => catalog
                    .route_shard_key(coll_id, &native_document_key(val))
                    .is_some_and(|r| r.role_of(&self.local_identity) == RangeRole::Owner),
                Some(val) => {
                    if let Some(ref mut hf) = owned_filter {
                        hf.is_value_owned(val)
                    } else {
                        let key_bytes = value_to_shard_key_bytes_bucketed(val, time_bucket_ns);
                        catalog
                            .route_shard_key(coll_id, &key_bytes)
                            .is_some_and(|r| r.role_of(&self.local_identity) == RangeRole::Owner)
                    }
                }
                None => false,
            };
            if !owned {
                continue;
            }
            let group_key: Vec<OrdGroupValue> = spec
                .group_cols
                .iter()
                .map(|g| {
                    OrdGroupValue::from_value(record_get_ci(rec, g).cloned().unwrap_or(Value::Null))
                })
                .collect();
            let states = groups
                .entry(group_key)
                .or_insert_with(|| spec.init_states());
            for (item_idx, item) in spec.items.iter().enumerate() {
                if let DistAggItem::Agg { kind, arg_col, .. } = item {
                    let val = arg_col.as_deref().and_then(|c| record_get_ci(rec, c));
                    states[item_idx].accumulate(*kind, val);
                }
            }
        }
        Ok(groups)
    }

    fn owned_hash_filter_for(
        &self,
        coll_id: &CollectionId,
        time_bucket_ns: Option<u64>,
    ) -> Option<OwnedHashFilter> {
        let catalog = self.catalog.read();
        if catalog.shard_key_mode(coll_id) != Some(ShardKeyMode::Hash) {
            return None;
        }
        let mut spans: Vec<(u16, u16)> = Vec::new();
        for range in catalog.ranges_for(coll_id) {
            if range.role_of(&self.local_identity) == RangeRole::Owner {
                let wire = WireRangeOwnership::from_range(range);
                spans.push((wire.slot_start, wire.slot_end));
            }
        }
        spans.sort_unstable();
        Some(OwnedHashFilter {
            spans,
            time_bucket_ns,
            text_memo: HashMap::new(),
        })
    }

    fn can_use_direct_storage_scan(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        tq: Option<&TableQuery>,
    ) -> bool {
        if runtime.current_xid().is_some() {
            return false;
        }
        let coll = coll_id.as_str();
        if crate::runtime::rls_injection::rls_is_enabled(runtime, coll)
            || runtime.tenant_column(coll).is_some()
            || runtime.vcs_is_versioned(coll).unwrap_or(true)
        {
            return false;
        }
        let db = runtime.db();
        let store = db.store();
        if store.config().resident_memory_bytes_max.is_some() {
            return false;
        }
        if let Some(tq) = tq {
            // These direct predicate/aggregate scans only handle plain rows.
            if db.collection_contract_arc(coll).is_some_and(|contract| {
                use crate::catalog::CollectionModel;
                matches!(
                    contract.declared_model,
                    CollectionModel::Document
                        | CollectionModel::GRAPH
                        | CollectionModel::Vector
                        | CollectionModel::TIME_SERIES
                )
            }) {
                return false;
            }
            if tq.distinct
                || !tq.distinct_on.is_empty()
                || tq.as_of.is_some()
                || tq.sessionize.is_some()
                || tq.expand.is_some()
                || tq.having.is_some()
                || tq.having_expr.is_some()
            {
                return false;
            }
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    fn try_compute_local_partial_agg_direct(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        tq: &TableQuery,
        spec: &DistributedAggSpec,
    ) -> RedDBResult<Option<BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>>> {
        if !self.can_use_direct_storage_scan(runtime, coll_id, Some(tq)) {
            return Ok(None);
        }
        let Some(preds) = compile_direct_predicates(tq) else {
            return Ok(None);
        };
        let Some(mut owned_filter) = self.owned_hash_filter_for(coll_id, time_bucket_ns) else {
            return Ok(None);
        };
        if owned_filter.spans.is_empty() {
            return Ok(Some(BTreeMap::new()));
        }
        let db = runtime.db();
        let store = db.store();
        let Some(coll) = store.get_collection(coll_id.as_str()) else {
            return Ok(Some(BTreeMap::new()));
        };
        if coll.scheduled_metadata_expiry_count() > 0 {
            return Ok(None);
        }
        let (snapshot_ctx, _retention) = runtime.native_read_snapshot()?;
        let zone_preds = build_zone_preds(&preds);

        // Pre-collect aggregate column names for O(1) schema slot caching.
        let agg_specs: Vec<(usize, DistAggKind, Option<&str>)> = spec
            .items
            .iter()
            .enumerate()
            .filter_map(|(idx, item)| match item {
                DistAggItem::Agg { kind, arg_col, .. } => Some((idx, *kind, arg_col.as_deref())),
                DistAggItem::GroupKey { .. } => None,
            })
            .collect();

        let no_groups = spec.group_cols.is_empty();
        let single_group = spec.group_cols.len() == 1;
        let mut single_states = if no_groups {
            Some(spec.init_states())
        } else {
            None
        };
        let mut single_any_row = false;
        let mut text_groups: HashMap<String, Vec<PartialAggState>> = HashMap::new();
        let mut groups: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();

        // Schema-pointer slot cache (99.99% of rows share one Arc<Vec<String>>).
        let mut cached_schema_ptr: usize = 0;
        let mut shard_slot: Option<usize> = None;
        let mut pred_slots: Vec<Option<usize>> = vec![None; preds.len()];
        let mut group_slots: Vec<Option<usize>> = vec![None; spec.group_cols.len()];
        let mut agg_slots: Vec<Option<usize>> = vec![None; agg_specs.len()];

        coll.scan_for_each_zoned_with_stats(Some(&snapshot_ctx), &zone_preds, |entity| {
            let crate::storage::EntityData::Row(row) = &entity.data else {
                return true;
            };
            if row.named.is_none() {
                if let Some(schema) = &row.schema {
                    let ptr = Arc::as_ptr(schema) as usize;
                    if ptr != cached_schema_ptr {
                        cached_schema_ptr = ptr;
                        shard_slot = schema
                            .iter()
                            .position(|c| c.eq_ignore_ascii_case(shard_col));
                        for (i, pred) in preds.iter().enumerate() {
                            pred_slots[i] = schema
                                .iter()
                                .position(|c| c.eq_ignore_ascii_case(&pred.col_name));
                        }
                        for (i, gcol) in spec.group_cols.iter().enumerate() {
                            group_slots[i] =
                                schema.iter().position(|c| c.eq_ignore_ascii_case(gcol));
                        }
                        for (i, &(_, _, col)) in agg_specs.iter().enumerate() {
                            agg_slots[i] = col.and_then(|name| {
                                schema.iter().position(|c| c.eq_ignore_ascii_case(name))
                            });
                        }
                    }

                    // 1. Evaluate WHERE predicates FIRST — rejects non-matching rows
                    //    in ~2ns before ever hashing the shard key!
                    for (i, pred) in preds.iter().enumerate() {
                        let val = pred_slots[i].and_then(|idx| row.columns.get(idx));
                        if !eval_direct_pred(val, pred) {
                            return true;
                        }
                    }
                    // 2. Check hash-slot ownership (with memoized Text hosts / stack ints).
                    let shard_val = shard_slot
                        .and_then(|idx| row.columns.get(idx))
                        .or_else(|| row.columns.first());
                    let Some(sv) = shard_val else {
                        return true;
                    };
                    if !owned_filter.is_value_owned(sv) {
                        return true;
                    }
                    // 3. Accumulate partial states directly (zero QueryRecord allocs!).
                    if no_groups {
                        single_any_row = true;
                        let states = single_states.as_mut().expect("no_groups state");
                        for (i, &(item_idx, kind, _)) in agg_specs.iter().enumerate() {
                            let val = agg_slots[i].and_then(|idx| row.columns.get(idx));
                            states[item_idx].accumulate(kind, val);
                        }
                    } else if single_group {
                        let gval = group_slots[0].and_then(|idx| row.columns.get(idx));
                        if let Some(Value::Text(s)) = gval {
                            let states = if let Some(existing) = text_groups.get_mut(s.as_ref()) {
                                existing
                            } else {
                                text_groups
                                    .entry(s.to_string())
                                    .or_insert_with(|| spec.init_states())
                            };
                            for (i, &(item_idx, kind, _)) in agg_specs.iter().enumerate() {
                                let val = agg_slots[i].and_then(|idx| row.columns.get(idx));
                                states[item_idx].accumulate(kind, val);
                            }
                        } else {
                            let gk = vec![OrdGroupValue::from_value(
                                gval.cloned().unwrap_or(Value::Null),
                            )];
                            let states = groups.entry(gk).or_insert_with(|| spec.init_states());
                            for (i, &(item_idx, kind, _)) in agg_specs.iter().enumerate() {
                                let val = agg_slots[i].and_then(|idx| row.columns.get(idx));
                                states[item_idx].accumulate(kind, val);
                            }
                        }
                    } else {
                        let gk: Vec<OrdGroupValue> = group_slots
                            .iter()
                            .map(|slot| {
                                OrdGroupValue::from_value(
                                    slot.and_then(|idx| row.columns.get(idx))
                                        .cloned()
                                        .unwrap_or(Value::Null),
                                )
                            })
                            .collect();
                        let states = groups.entry(gk).or_insert_with(|| spec.init_states());
                        for (i, &(item_idx, kind, _)) in agg_specs.iter().enumerate() {
                            let val = agg_slots[i].and_then(|idx| row.columns.get(idx));
                            states[item_idx].accumulate(kind, val);
                        }
                    }
                    return true;
                }
            }

            // Fallback branch for rows carrying a `named` field map.
            for pred in &preds {
                let val = row_field_ci(row, &pred.col_name);
                if !eval_direct_pred(val, pred) {
                    return true;
                }
            }
            let shard_val = row_field_ci(row, shard_col).or_else(|| row.columns.first());
            let Some(sv) = shard_val else {
                return true;
            };
            if !owned_filter.is_value_owned(sv) {
                return true;
            }
            if no_groups {
                single_any_row = true;
                let states = single_states.as_mut().expect("no_groups state");
                for &(item_idx, kind, col) in &agg_specs {
                    let val = col.and_then(|c| row_field_ci(row, c));
                    states[item_idx].accumulate(kind, val);
                }
            } else {
                let gk: Vec<OrdGroupValue> = spec
                    .group_cols
                    .iter()
                    .map(|g| {
                        OrdGroupValue::from_value(
                            row_field_ci(row, g).cloned().unwrap_or(Value::Null),
                        )
                    })
                    .collect();
                let states = groups.entry(gk).or_insert_with(|| spec.init_states());
                for &(item_idx, kind, col) in &agg_specs {
                    let val = col.and_then(|c| row_field_ci(row, c));
                    states[item_idx].accumulate(kind, val);
                }
            }
            true
        });

        if no_groups {
            if single_any_row {
                if let Some(states) = single_states {
                    groups.insert(Vec::new(), states);
                }
            }
        } else if !text_groups.is_empty() {
            for (k, v) in text_groups {
                groups.insert(vec![OrdGroupValue::Text(k)], v);
            }
        }
        Ok(Some(groups))
    }

    fn count_local_owned_rows(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
    ) -> RedDBResult<u64> {
        let db = runtime.db();
        let store = db.store();
        let Some(coll) = store.get_collection(coll_id.as_str()) else {
            return Ok(0);
        };
        let (snapshot_ctx, _retention) = runtime.native_read_snapshot()?;
        if let Some(mut owned_filter) = self.owned_hash_filter_for(coll_id, time_bucket_ns) {
            if owned_filter.spans.is_empty() {
                return Ok(0);
            }
            if shard_col != DOCUMENT_SHARD_COLUMN
                && coll.scheduled_metadata_expiry_count() == 0
                && self.can_use_direct_storage_scan(runtime, coll_id, None)
            {
                let mut count = 0u64;
                let mut cached_schema_ptr: usize = 0;
                let mut shard_slot: Option<usize> = None;
                coll.scan_for_each(Some(&snapshot_ctx), |entity| {
                    match &entity.data {
                        crate::storage::EntityData::Row(row) if row.named.is_none() => {
                            if let Some(schema) = &row.schema {
                                let ptr = Arc::as_ptr(schema) as usize;
                                if ptr != cached_schema_ptr {
                                    cached_schema_ptr = ptr;
                                    shard_slot = schema
                                        .iter()
                                        .position(|c| c.eq_ignore_ascii_case(shard_col));
                                }
                                let sv = shard_slot
                                    .and_then(|idx| row.columns.get(idx))
                                    .or_else(|| row.columns.first());
                                if sv.is_some_and(|v| owned_filter.is_value_owned(v)) {
                                    count += 1;
                                }
                                return true;
                            }
                        }
                        _ => {}
                    }
                    if let Some(key_bytes) =
                        extract_entity_shard_key_for_collection(entity, shard_col, time_bucket_ns)
                    {
                        let slot = hash_shard_key_to_slot(&key_bytes).value();
                        if owned_filter.contains_slot(slot) {
                            count += 1;
                        }
                    }
                    true
                });
                return Ok(count);
            }
        }
        let catalog = self.catalog.read();
        let mut count = 0u64;
        coll.scan_for_each(Some(&snapshot_ctx), |entity| {
            if let Some(key_bytes) =
                extract_entity_shard_key_for_collection(entity, shard_col, time_bucket_ns)
            {
                if let Some(range) = catalog.route_shard_key(coll_id, &key_bytes) {
                    if range.role_of(&self.local_identity) == RangeRole::Owner {
                        count += 1;
                    }
                }
            }
            true
        });
        Ok(count)
    }

    /// Execute a filtered `SELECT COUNT(*) FROM <coll> WHERE <pred>` leg locally.
    /// Uses the direct zero-alloc zone-mapped storage scan when eligible, falling
    /// back seamlessly to `runtime.execute_prepared_query` for complex expressions.
    fn count_local_owned_filtered_rows(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        sql: &str,
        parsed_expr: Option<QueryExpr>,
    ) -> RedDBResult<u64> {
        let Some(QueryExpr::Table(mut tq)) = parsed_expr else {
            return self.count_local_owned_rows(runtime, coll_id, shard_col, time_bucket_ns);
        };
        if let Some(direct_count) = self.try_count_local_owned_filtered_direct(
            runtime,
            coll_id,
            shard_col,
            time_bucket_ns,
            &tq,
        )? {
            return Ok(direct_count);
        }
        let source = scatter_shard_field(shard_col);
        tq.columns = vec![Projection::Column(source.to_string())];
        tq.select_items = vec![SelectItem::Expr {
            expr: Expr::Column {
                field: reddb_rql::ast::FieldRef::TableColumn {
                    table: coll_id.as_str().to_string(),
                    column: source.to_string(),
                },
                span: reddb_rql::ast::Span::default(),
            },
            alias: None,
        }];
        tq.limit = None;
        tq.offset = None;
        let raw = runtime.execute_prepared_query(sql, QueryExpr::Table(tq))?;
        let mut owned_filter = self.owned_hash_filter_for(coll_id, time_bucket_ns);
        let catalog = self.catalog.read();
        let mut count = 0u64;
        for rec in &raw.result.records {
            let owned = match rec.get(source) {
                Some(val) if shard_col == DOCUMENT_SHARD_COLUMN => catalog
                    .route_shard_key(coll_id, &native_document_key(val))
                    .is_some_and(|r| r.role_of(&self.local_identity) == RangeRole::Owner),
                Some(val) => {
                    if let Some(ref mut hf) = owned_filter {
                        hf.is_value_owned(val)
                    } else {
                        let key_bytes = value_to_shard_key_bytes_bucketed(val, time_bucket_ns);
                        catalog
                            .route_shard_key(coll_id, &key_bytes)
                            .is_some_and(|r| r.role_of(&self.local_identity) == RangeRole::Owner)
                    }
                }
                None => false,
            };
            if owned {
                count += 1;
            }
        }
        Ok(count)
    }

    fn try_count_local_owned_filtered_direct(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        tq: &TableQuery,
    ) -> RedDBResult<Option<u64>> {
        if !self.can_use_direct_storage_scan(runtime, coll_id, Some(tq)) {
            return Ok(None);
        }
        let Some(preds) = compile_direct_predicates(tq) else {
            return Ok(None);
        };
        let Some(mut owned_filter) = self.owned_hash_filter_for(coll_id, time_bucket_ns) else {
            return Ok(None);
        };
        if owned_filter.spans.is_empty() {
            return Ok(Some(0));
        }
        let db = runtime.db();
        let store = db.store();
        let Some(coll) = store.get_collection(coll_id.as_str()) else {
            return Ok(Some(0));
        };
        if coll.scheduled_metadata_expiry_count() > 0 {
            return Ok(None);
        }
        let (snapshot_ctx, _retention) = runtime.native_read_snapshot()?;
        let zone_preds = build_zone_preds(&preds);

        let mut count = 0u64;
        let mut cached_schema_ptr: usize = 0;
        let mut shard_slot: Option<usize> = None;
        let mut pred_slots: Vec<Option<usize>> = vec![None; preds.len()];

        coll.scan_for_each_zoned_with_stats(Some(&snapshot_ctx), &zone_preds, |entity| {
            let crate::storage::EntityData::Row(row) = &entity.data else {
                return true;
            };
            if row.named.is_none() {
                if let Some(schema) = &row.schema {
                    let ptr = Arc::as_ptr(schema) as usize;
                    if ptr != cached_schema_ptr {
                        cached_schema_ptr = ptr;
                        shard_slot = schema
                            .iter()
                            .position(|c| c.eq_ignore_ascii_case(shard_col));
                        for (i, pred) in preds.iter().enumerate() {
                            pred_slots[i] = schema
                                .iter()
                                .position(|c| c.eq_ignore_ascii_case(&pred.col_name));
                        }
                    }
                    for (i, pred) in preds.iter().enumerate() {
                        let val = pred_slots[i].and_then(|idx| row.columns.get(idx));
                        if !eval_direct_pred(val, pred) {
                            return true;
                        }
                    }
                    let shard_val = shard_slot
                        .and_then(|idx| row.columns.get(idx))
                        .or_else(|| row.columns.first());
                    if shard_val.is_some_and(|v| owned_filter.is_value_owned(v)) {
                        count += 1;
                    }
                    return true;
                }
            }
            for pred in &preds {
                let val = row_field_ci(row, &pred.col_name);
                if !eval_direct_pred(val, pred) {
                    return true;
                }
            }
            let shard_val = row_field_ci(row, shard_col).or_else(|| row.columns.first());
            if shard_val.is_some_and(|v| owned_filter.is_value_owned(v)) {
                count += 1;
            }
            true
        });
        Ok(Some(count))
    }

    fn filter_result_to_owned_ranges(
        &self,
        result: &mut RuntimeQueryResult,
        coll_id: &CollectionId,
        shard_col: &str,
        key: &str,
        time_bucket_ns: Option<u64>,
    ) -> RedDBResult<()> {
        let optional_content = shard_col == "content"
            && self
                .runtime_ref()?
                .db()
                .collection_contract_arc(coll_id.as_str())
                .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::Vector);
        let catalog = self.catalog.read();
        let mut missing = false;
        result.result.records.retain(|rec| {
            let Some(val) = rec.get(key).or(optional_content.then_some(&Value::Null)) else {
                missing = true;
                return false;
            };
            let key_bytes = if shard_col == DOCUMENT_SHARD_COLUMN {
                native_document_key(val)
            } else {
                value_to_shard_key_bytes_bucketed(val, time_bucket_ns)
            };
            catalog
                .route_shard_key(coll_id, &key_bytes)
                .is_some_and(|r| r.role_of(&self.local_identity) == RangeRole::Owner)
        });
        if missing {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        result.result.pre_serialized_json = None;
        Ok(())
    }

    async fn broadcast_ddl_and_place(
        self: &Arc<Self>,
        collection: &str,
        sql: &str,
        shard_column: &str,
        time_bucket_ns: Option<u64>,
    ) -> RedDBResult<()> {
        self.known_ddl_sqls.write().insert(
            collection.to_string(),
            (sql.to_string(), shard_column.to_string()),
        );
        // 1. Place collection ranges across the cluster in the control-plane log.
        self.ensure_collection_placed_with_options(collection, shard_column, time_bucket_ns)
            .await?;

        // 2. Replicate DDL schema idempotently to all remote data peers.
        let remote_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness && p.node_id != self.config.node_id)
            .cloned()
            .collect();
        if remote_peers.is_empty() {
            return Ok(());
        }

        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let mut set = JoinSet::new();
        for peer in remote_peers {
            let sup = Arc::clone(&self.supervisor);
            let req = ClusterDdlSyncRequest {
                collection: collection.to_string(),
                sql: sql.to_string(),
                shard_column: shard_column.to_string(),
                origin_node_id: self.config.node_id.clone(),
            };
            set.spawn(async move {
                let _ = sup
                    .send_replicate_range_ddl_rpc(&peer.grpc_addr, req, timeout)
                    .await;
            });
        }
        while set.join_next().await.is_some() {}
        Ok(())
    }

    async fn broadcast_ddl_only(self: &Arc<Self>, collection: &str, sql: &str) -> RedDBResult<()> {
        if sql.trim_start().to_ascii_uppercase().starts_with("DROP ") {
            self.known_ddl_sqls.write().remove(collection);
        }
        let remote_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness && p.node_id != self.config.node_id)
            .cloned()
            .collect();
        if remote_peers.is_empty() {
            return Ok(());
        }
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let mut set = JoinSet::new();
        for peer in remote_peers {
            let sup = Arc::clone(&self.supervisor);
            let req = ClusterDdlSyncRequest {
                collection: collection.to_string(),
                sql: sql.to_string(),
                shard_column: String::new(),
                origin_node_id: self.config.node_id.clone(),
            };
            set.spawn(async move {
                let _ = sup
                    .send_replicate_range_ddl_rpc(&peer.grpc_addr, req, timeout)
                    .await;
            });
        }
        while set.join_next().await.is_some() {}
        Ok(())
    }

    async fn broadcast_local_select_to_peers(
        self: &Arc<Self>,
        sql: &str,
        params: &[Value],
    ) -> RedDBResult<()> {
        let remote_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness && p.node_id != self.config.node_id)
            .cloned()
            .collect();
        if remote_peers.is_empty() {
            return Ok(());
        }
        let params_json = encode_values_json(params)?;
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let mut set = JoinSet::new();
        for peer in remote_peers {
            let sup = Arc::clone(&self.supervisor);
            let req = ClusterForwardRequest {
                sql: sql.to_string(),
                params_json: params_json.clone(),
                commit_policy: String::new(),
                hop: 1,
                collection: String::new(),
                expected_range_id: 0,
                expected_epoch: 0,
                local_only: true,
                principal: String::new(),
                tenant: String::new(),
            };
            set.spawn(async move {
                let _ = sup
                    .send_forward_query_rpc(&peer.grpc_addr, req, timeout)
                    .await;
            });
        }
        while set.join_next().await.is_some() {}
        Ok(())
    }

    /// Cluster-aware zero-SQL-parse binary bulk insert entrypoint invoked by
    /// RedWire `BulkInsertBinary` / `BulkInsertPrevalidated` and internal
    /// `ForwardBulkInsert` RPCs.
    ///
    /// Partitions rows ONCE in memory into:
    /// - locally owned `(range_id, epoch)` batches (written via columnar bulk +
    ///   1 WAL flush per range + ordered coalescing hot-mirror shipping)
    /// - per-remote-owner binary sub-batches (1 `ForwardBulkInsert` RPC per
    ///   distinct remote owner node — max `N - 1` RPCs regardless of range count!)
    ///
    /// All local range batches AND all remote owner forwards execute concurrently
    /// in parallel inside one `JoinSet`.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_cluster_bulk_insert(
        self: &Arc<Self>,
        collection: String,
        columns: Vec<String>,
        rows: Vec<Vec<WireValue>>,
        prevalidated: bool,
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
    ) -> RedDBResult<u64> {
        if rows.is_empty() {
            return Ok(0);
        }
        self.sync_from_supervisor_log();
        self.wait_for_admission(None)?;
        let runtime = self.runtime_ref()?;
        let coll_id = CollectionId::new(&collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;

        if self.catalog.read().ranges_for(&coll_id).next().is_none() {
            self.require_complete_local_collection(&collection)?;
            if runtime.db().store().get_collection(&collection).is_some() {
                let col = self.shard_column_for(&collection);
                self.block_on_cluster(self.ensure_collection_placed(&collection, &col))??;
            } else {
                // Non-placed / local-only collection fallback.
                let schema = Arc::new(columns);
                let mut val_rows = Vec::with_capacity(rows.len());
                for row in rows {
                    let mut vals = Vec::with_capacity(row.len());
                    for wv in row {
                        vals.push(Value::try_from(wv).map_err(|e| {
                            RedDBError::InvalidOperation(format!("binary bulk: {e}"))
                        })?);
                    }
                    val_rows.push(vals);
                }
                let _guard = LocalExecGuard::enter();
                let count = if prevalidated {
                    runtime.create_rows_batch_prevalidated_columnar(collection, schema, val_rows)?
                } else {
                    runtime.create_rows_batch_columnar(collection, schema, val_rows)?
                };
                return Ok(count as u64);
            }
        }

        let shard_col = self.shard_column_for(&collection);
        let time_bucket_ns = self.time_bucket_ns_for(&collection);
        let shard_col_idx = columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(&shard_col))
            .unwrap_or(0);

        let mut local_groups: BTreeMap<(RangeId, OwnershipEpoch), (Vec<u8>, Vec<Vec<Value>>)> =
            BTreeMap::new();
        let mut remote_groups: BTreeMap<String, Vec<Vec<WireValue>>> = BTreeMap::new();
        let mut first_remote_redirect: Option<MovedRedirect> = None;

        {
            let catalog = self.catalog.read();
            for row in rows {
                let key_bytes = row
                    .get(shard_col_idx)
                    .map(|wv| wire_value_to_shard_key_bytes(wv, time_bucket_ns))
                    .unwrap_or_default();
                let Some(range) = catalog.route_shard_key(&coll_id, &key_bytes) else {
                    return Err(RedDBError::InvalidOperation(format!(
                        "no range covers shard key for collection {collection}"
                    )));
                };
                if range.owner() == &self.local_identity {
                    let mut vals = Vec::with_capacity(row.len());
                    for wv in row {
                        vals.push(Value::try_from(wv).map_err(|e| {
                            RedDBError::InvalidOperation(format!("binary bulk: {e}"))
                        })?);
                    }
                    let entry = local_groups
                        .entry((range.range_id(), range.epoch()))
                        .or_insert_with(|| (key_bytes, Vec::new()));
                    entry.1.push(vals);
                } else {
                    let owner_id = node_id_from_identity(range.owner());
                    if first_remote_redirect.is_none() {
                        let owner_addr = self
                            .peer_info(&owner_id)
                            .map(|p| p.preferred_client_addr())
                            .unwrap_or_else(|| owner_id.clone());
                        first_remote_redirect = Some(MovedRedirect {
                            slot: Some(u64::from(hash_shard_key_to_slot(&key_bytes).value())),
                            collection: collection.clone(),
                            range_id: range.range_id().value(),
                            owner_addr,
                            ownership_epoch: range.epoch().value(),
                            catalog_version: catalog.topology_snapshot().version().value(),
                            reason: "bulk_hop_limit".to_string(),
                        });
                    }
                    remote_groups.entry(owner_id).or_default().push(row);
                }
            }
        }

        if !remote_groups.is_empty() && incoming_hops >= 2 {
            if let Some(moved) = first_remote_redirect {
                return Err(RedDBError::MovedRedirect(moved));
            }
        }

        let schema_arc = Arc::new(columns.clone());

        // Single-node fast path (all rows owned locally): execute ONE coalesced
        // local WAL batch across all touched local ranges — ZERO JoinSet spawn!
        if remote_groups.is_empty() {
            return self.execute_local_bulk_insert_ranges(
                &coll_id,
                local_groups,
                schema_arc,
                prevalidated,
                requested_commit_policy,
            );
        }

        let commit_policy_str = requested_commit_policy
            .map(CommitPolicy::detail_label)
            .unwrap_or_default();
        let col_refs: Vec<&str> = columns.iter().map(String::as_str).collect();
        let mut encoded_remote_batches: Vec<(String, Vec<u8>)> =
            Vec::with_capacity(remote_groups.len());
        for (owner_id, owner_rows) in remote_groups {
            let payload = encode_bulk_binary_payload(&collection, &col_refs, &owner_rows)
                .map_err(|e| RedDBError::Internal(format!("encode remote bulk batch: {e}")))?;
            encoded_remote_batches.push((owner_id, payload));
        }

        self.block_on_cluster(async {
            let mut set = JoinSet::new();
            if !local_groups.is_empty() {
                let coord = Arc::clone(self);
                let cid = coll_id.clone();
                let schema = Arc::clone(&schema_arc);
                set.spawn_blocking(move || {
                    coord.execute_local_bulk_insert_ranges(
                        &cid,
                        local_groups,
                        schema,
                        prevalidated,
                        requested_commit_policy,
                    )
                });
            }
            for (owner_id, payload) in encoded_remote_batches {
                let coord = Arc::clone(self);
                let cp = commit_policy_str.clone();
                let coll = collection.clone();
                set.spawn(async move {
                    let peer = coord.peer_info(&owner_id).ok_or_else(|| {
                        RedDBError::Internal(format!("unknown cluster peer `{owner_id}`"))
                    })?;
                    let reply = coord
                        .supervisor
                        .send_forward_bulk_insert_rpc(
                            &peer.grpc_addr,
                            ClusterBulkForwardRequest {
                                collection: coll,
                                bulk_binary_payload: payload,
                                prevalidated,
                                commit_policy: cp,
                                hop: u32::from(incoming_hops.saturating_add(1)),
                                metrics: None,
                            },
                            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                        )
                        .await
                        .map_err(|err| {
                            RedDBError::Internal(format!(
                                "forward_bulk_insert RPC to {owner_id}: {err}"
                            ))
                        })?;
                    if !reply.moved_json.is_empty() {
                        if let Ok(moved) = reddb_wire::decode_moved_redirect(&reply.moved_json) {
                            return Err(RedDBError::MovedRedirect(moved));
                        }
                    }
                    if !reply.ok {
                        return Err(RedDBError::Query(reply.error));
                    }
                    Ok::<u64, RedDBError>(reply.inserted)
                });
            }
            let mut total = 0u64;
            while let Some(joined) = set.join_next().await {
                let n = joined.map_err(|e| RedDBError::Internal(e.to_string()))??;
                total = total.saturating_add(n);
            }
            Ok::<u64, RedDBError>(total)
        })?
    }

    /// Execute one or more locally-owned ranges of a bulk insert in a **SINGLE**
    /// durable local WAL batch (`create_rows_batch_columnar`) while upholding
    /// strict per-range `admit_public_write` fencing, deadlock-free sorted
    /// `range_write_lock` ordering, monotonic per-range LSNs, and parallel
    /// `QUORUM` hot-mirror ack waiting across all touched ranges.
    #[allow(clippy::too_many_arguments)]
    fn execute_local_bulk_insert_ranges(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        local_groups: BTreeMap<(RangeId, OwnershipEpoch), (Vec<u8>, Vec<Vec<Value>>)>,
        schema: Arc<Vec<String>>,
        prevalidated: bool,
        requested_commit_policy: Option<CommitPolicy>,
    ) -> RedDBResult<u64> {
        if local_groups.is_empty() {
            return Ok(0);
        }
        let _write = self.track_write();
        let runtime = self.runtime_ref()?;
        let effective_policy = requested_commit_policy.unwrap_or(self.config.default_commit_policy);
        let coll_name = coll_id.as_str().to_string();
        let shard_col = self.shard_column_for(&coll_name);
        let time_bucket_ns = self.time_bucket_ns_for(&coll_name);

        struct AdmittedRange {
            range_id: RangeId,
            epoch: OwnershipEpoch,
            slot_start: u16,
            slot_end: u16,
            replica_addrs: Vec<String>,
            needed_remote_acks: usize,
        }

        // Lock in ascending range order before selecting any mirror destinations.
        let lock_arcs: Vec<_> = local_groups
            .keys()
            .map(|(id, _)| self.range_write_lock(&coll_name, id.value()))
            .collect();
        let mut guards: Vec<_> = lock_arcs.iter().map(|m| m.lock()).collect();
        // 1. Admit EVERY touched range under catalog fencing BEFORE mutating storage.
        let mut admitted: Vec<AdmittedRange> = Vec::with_capacity(local_groups.len());
        let mut combined_rows: Vec<Vec<Value>> =
            Vec::with_capacity(local_groups.values().map(|(_, r)| r.len()).sum());
        {
            let catalog = self.catalog.read();
            for (((range_id, epoch), (sample_key, batch_rows)), state) in
                local_groups.into_iter().zip(&mut guards)
            {
                self.require_complete_range(&coll_name, range_id)?;
                let range = catalog
                    .admit_public_write(&self.local_identity, coll_id, &sample_key, epoch)
                    .map_err(|reject| match reject {
                        crate::cluster::RangeWriteReject::NotOwner {
                            collection,
                            range_id,
                            owner,
                            ..
                        } => {
                            let slot = Some(u64::from(hash_shard_key_to_slot(&sample_key).value()));
                            let owner_id = node_id_from_identity(&owner);
                            let owner_addr = self
                                .peer_info(&owner_id)
                                .map(|p| p.preferred_client_addr())
                                .unwrap_or(owner_id);
                            RedDBError::MovedRedirect(MovedRedirect {
                                slot,
                                collection: collection.as_str().to_string(),
                                range_id: range_id.value(),
                                owner_addr,
                                ownership_epoch: epoch.value(),
                                catalog_version: catalog.topology_snapshot().version().value(),
                                reason: "not_owner".to_string(),
                            })
                        }
                        other => RedDBError::ReadOnly(other.to_string()),
                    })?;
                let slot_start = match range.bounds().lower() {
                    RangeBound::Min => 0,
                    RangeBound::Key(bytes) if bytes.len() >= 2 => {
                        u16::from_be_bytes([bytes[0], bytes[1]])
                    }
                    _ => 0,
                };
                let slot_end = match range.bounds().upper() {
                    RangeBound::Max => PRODUCTION_HASH_SLOT_COUNT,
                    RangeBound::Key(bytes) if bytes.len() >= 2 => {
                        u16::from_be_bytes([bytes[0], bytes[1]])
                    }
                    _ => PRODUCTION_HASH_SLOT_COUNT,
                };
                let (replica_addrs, needed_remote_acks) =
                    state.targets(self, range, effective_policy)?;
                admitted.push(AdmittedRange {
                    range_id,
                    epoch,
                    slot_start,
                    slot_end,
                    replica_addrs,
                    needed_remote_acks,
                });
                combined_rows.extend(batch_rows);
            }
        }

        if !self.supervisor.has_valid_cluster_lease() {
            return Err(RedDBError::ReadOnly(format!(
                "cluster owner lease expired for {coll_name} — self-fenced until quorum is restored"
            )));
        }

        // 2. One local WAL commit covers all touched ranges on this node.
        let mut pending_quorum: Vec<(
            RangeId,
            usize,
            u64,
            Vec<tokio::sync::oneshot::Receiver<MirrorShipOutcome>>,
            mirror_rebalance::PendingRangeAck,
        )> = Vec::new();
        let inserted: u64 = {
            let term = self.supervisor.current_term().max(1);
            let before_cdc_lsn = runtime.cdc_current_lsn();
            let inserted = {
                let _guard = LocalExecGuard::enter();
                if prevalidated {
                    runtime.create_rows_batch_prevalidated_columnar(
                        coll_name.clone(),
                        schema,
                        combined_rows,
                    )?
                } else {
                    runtime.create_rows_batch_columnar(coll_name.clone(), schema, combined_rows)?
                }
            };
            let events = runtime.cdc_poll(before_cdc_lsn, inserted.saturating_add(4096));
            let db_snap = runtime.db();
            let store = db_snap.store();
            let format_version = store.format_version();
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;

            let mut per_range_records: Vec<Vec<ChangeRecord>> =
                (0..admitted.len()).map(|_| Vec::new()).collect();
            let mut per_range_highest: Vec<u64> = vec![0u64; admitted.len()];

            let mut series_tags_cache: Option<HashMap<u64, HashMap<String, String>>> = None;
            for event in events {
                if event.collection != coll_name {
                    continue;
                }
                let entity_opt = mirror_change_entity_cached(
                    &store,
                    &coll_name,
                    event.operation,
                    event.entity_id,
                    &event.entity_kind,
                    &mut series_tags_cache,
                )?;
                let entity_id = entity_opt.as_ref().map_or(event.entity_id, |e| e.id.raw());
                let target_idx = if let Some(ref entity) = entity_opt {
                    let Some(ent_key) =
                        extract_entity_shard_key_for_collection(entity, &shard_col, time_bucket_ns)
                    else {
                        continue;
                    };
                    let slot = hash_shard_key_to_slot(&ent_key).value();
                    match admitted
                        .iter()
                        .position(|r| slot >= r.slot_start && slot < r.slot_end)
                    {
                        Some(i) => i,
                        None => continue,
                    }
                } else {
                    continue;
                };

                let rinfo = &admitted[target_idx];
                let range_lsn = self.next_range_lsn(&coll_name, rinfo.range_id.value());
                per_range_highest[target_idx] = per_range_highest[target_idx].max(range_lsn);
                let entity_bytes = entity_opt
                    .as_ref()
                    .map(|e| UnifiedStore::serialize_entity(e, format_version));
                let metadata = if entity_opt.is_some() {
                    store
                        .get_metadata(&coll_name, EntityId::new(entity_id))
                        .map(|m| {
                            crate::replication::cdc::server_json_to_wire_json(
                                crate::application::entity::metadata_to_json(&m),
                            )
                        })
                } else {
                    None
                };
                per_range_records[target_idx].push(ChangeRecord {
                    term,
                    lsn: range_lsn,
                    timestamp,
                    operation: event.operation,
                    collection: coll_name.clone(),
                    entity_id,
                    entity_kind: event.entity_kind,
                    entity_bytes,
                    metadata,
                    publication: None,
                    old_key: None,
                    refresh_records: None,
                    range_id: Some(rinfo.range_id.value()),
                    ownership_epoch: Some(rinfo.epoch.value()),
                });
            }

            for (idx, rinfo) in admitted.iter().enumerate() {
                let highest_lsn = per_range_highest[idx];
                let new_records = per_range_records[idx].len();
                if highest_lsn > 0 {
                    self.record_owner_commit(
                        &coll_name,
                        rinfo.range_id.value(),
                        term,
                        highest_lsn,
                        rinfo.epoch.value(),
                        &mut per_range_records[idx],
                    );
                }
                let records = &per_range_records[idx];
                if records.is_empty() || rinfo.replica_addrs.is_empty() {
                    continue;
                }
                let record_count = records.len() as u32;
                let encoded_fragments = self.encode_for_mirrors(records, new_records);
                let expected_peers = rinfo.replica_addrs.len().min(u8::MAX as usize) as u8;
                let mut waiters = Vec::with_capacity(rinfo.replica_addrs.len());
                for addr in &rinfo.replica_addrs {
                    if let Some(rx) = self.enqueue_mirror_batch_for_peers(
                        &coll_name,
                        rinfo.range_id.value(),
                        addr,
                        term,
                        rinfo.epoch.value(),
                        record_count,
                        Arc::clone(&encoded_fragments),
                        expected_peers,
                        rinfo.needed_remote_acks > 0,
                    ) {
                        waiters.push(rx);
                    }
                }
                if rinfo.needed_remote_acks > 0 && !waiters.is_empty() {
                    pending_quorum.push((
                        rinfo.range_id,
                        rinfo.needed_remote_acks,
                        highest_lsn,
                        waiters,
                        guards[idx].await_ack(),
                    ));
                }
            }
            inserted as u64
        };
        drop(guards);

        // 3. Await `QUORUM` acks across ALL touched ranges concurrently in parallel!
        if !pending_quorum.is_empty() {
            self.block_on_cluster(async {
                let mut outer = JoinSet::new();
                for (range_id, needed, highest_lsn, waiters, pending) in pending_quorum {
                    let coll = coll_name.clone();
                    outer.spawn(async move {
                        let _pending = pending;
                        let (acks, fenced_msg) = wait_for_mirror_acks(
                            waiters, needed, Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS), |_| {},
                        ).await;
                        if let Some(msg) = fenced_msg {
                            return Err(RedDBError::ReadOnly(format!(
                                "range {coll}/{} fenced by hot-mirror replica: {msg}",
                                range_id.value()
                            )));
                        }
                        if acks < needed {
                            return Err(RedDBError::CommitUncertain {
                                lsn: highest_lsn,
                                detail: format!(
                                    "cluster hot-mirror quorum not met for {coll}/{} (acks={acks} needed={needed})",
                                    range_id.value()
                                ),
                            });
                        }
                        Ok::<(), RedDBError>(())
                    });
                }
                while let Some(joined) = outer.join_next().await {
                    joined.map_err(|e| RedDBError::Internal(e.to_string()))??;
                }
                Ok::<(), RedDBError>(())
            })??;
        }

        Ok(inserted)
    }

    /// Only the authenticated ingress may forward. A stale recipient fails
    /// instead of bouncing the write between two catalog versions.
    pub(crate) fn execute_metrics_write(
        self: &Arc<Self>,
        collection: &str,
        write: ClusterMetricsWrite,
        forwarded: bool,
    ) -> RedDBResult<u64> {
        self.sync_from_supervisor_log();
        let id = CollectionId::new(collection)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        let key = metrics_shard_key(&write.tenant, &write.namespace);
        let (owner, range_id, epoch) = {
            let catalog = self.catalog.read();
            let range = catalog.route_shard_key(&id, &key).ok_or_else(|| {
                RedDBError::Internal(format!("missing metrics placement for {collection}"))
            })?;
            (range.owner().clone(), range.range_id(), range.epoch())
        };
        if owner != self.local_identity {
            if forwarded {
                return Err(RedDBError::Internal(
                    "metrics owner changed during forward".into(),
                ));
            }
            let peer = self
                .peer_info(&node_id_from_identity(&owner))
                .ok_or_else(|| RedDBError::Internal("metrics owner unavailable".into()))?;
            let request = ClusterBulkForwardRequest {
                collection: collection.to_string(),
                metrics: Some(write),
                hop: 1,
                ..Default::default()
            };
            let reply = self
                .block_on_cluster(self.supervisor.send_forward_bulk_insert_rpc(
                    &peer.grpc_addr,
                    request,
                    Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                ))?
                .map_err(RedDBError::Internal)?;
            return match (reply.ok, reply.invalid_request) {
                (true, _) => Ok(reply.inserted),
                (false, true) => Err(RedDBError::Query(reply.error)),
                (false, false) => Err(RedDBError::Internal(reply.error)),
            };
        }

        let runtime = self.runtime_ref()?;
        let policy =
            runtime.validated_request_commit_policy(Some(self.config.default_commit_policy))?;
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        self.execute_local_range_write(&id, &key, range_id, epoch, Some(policy), timeout, || {
            // Use exactly the IDs returned by this WAL batch. A CDC poll can include
            // concurrent writers or truncate a large Prometheus request.
            let ids = runtime.insert_cluster_metrics(collection, write)?;
            let count = ids.len() as u64;
            let changes = ids.into_iter().map(|id| {
                (
                    ChangeOperation::Insert,
                    id.raw(),
                    RANGE_METRICS_KIND.to_string(),
                )
            });
            Ok((count, count, changes))
        })
    }

    /// Handle inbound `RedDbSupervisor::ForwardBulkInsert` RPC.
    pub fn handle_forward_bulk_insert(
        self: &Arc<Self>,
        req: ClusterBulkForwardRequest,
    ) -> ClusterBulkForwardReply {
        if let Some(write) = req.metrics {
            return Self::bulk_reply(self.execute_metrics_write(&req.collection, write, true));
        }
        let flavor = if req.prevalidated {
            BulkBinaryFlavor::Prevalidated
        } else {
            BulkBinaryFlavor::Binary
        };
        let decoded = match decode_bulk_binary_payload(&req.bulk_binary_payload, flavor) {
            Ok(d) => d,
            Err(err) => {
                return ClusterBulkForwardReply {
                    error: err.to_string(),
                    ..Default::default()
                };
            }
        };
        let commit_policy = if req.commit_policy.is_empty() {
            None
        } else {
            CommitPolicy::parse_strict(&req.commit_policy)
        };
        Self::bulk_reply(self.execute_cluster_bulk_insert(
            decoded.collection,
            decoded.columns,
            decoded.rows,
            req.prevalidated,
            commit_policy,
            req.hop.min(u32::from(u8::MAX)) as u8,
        ))
    }

    fn bulk_reply(result: RedDBResult<u64>) -> ClusterBulkForwardReply {
        match result {
            Ok(inserted) => ClusterBulkForwardReply {
                ok: true,
                inserted,
                ..Default::default()
            },
            Err(RedDBError::MovedRedirect(moved)) => ClusterBulkForwardReply {
                error: format!("MOVED {}", moved.owner_addr),
                moved_json: reddb_wire::encode_moved_redirect(&moved),
                ..Default::default()
            },
            Err(err) => ClusterBulkForwardReply {
                error: forward_error(&err),
                invalid_request: matches!(err, RedDBError::Query(_)),
                ..Default::default()
            },
        }
    }

    /// Handle inbound `RedDbSupervisor::ForwardQuery` RPC.
    pub fn handle_forward_query(
        self: &Arc<Self>,
        req: ClusterForwardRequest,
    ) -> ClusterForwardReply {
        self.sync_from_supervisor_log();
        let Ok(params) = decode_values_json(&req.params_json) else {
            return ClusterForwardReply {
                error: "invalid forwarded parameters".into(),
                ..Default::default()
            };
        };
        let commit_policy = if req.commit_policy.is_empty() {
            None
        } else {
            CommitPolicy::parse_strict(&req.commit_policy)
        };

        // Verify expected_epoch if provided (fencing stale forwarded writes).
        if req.expected_epoch > 0 && req.expected_range_id > 0 && !req.collection.is_empty() {
            if let Ok(coll_id) = CollectionId::new(&req.collection) {
                let catalog = self.catalog.read();
                if let Some(range) = catalog.range(&coll_id, RangeId::new(req.expected_range_id)) {
                    if range.owner() != &self.local_identity
                        || range.epoch().value() > req.expected_epoch
                    {
                        let owner_id = node_id_from_identity(range.owner());
                        let owner_addr = self
                            .peer_info(&owner_id)
                            .map(|p| p.preferred_client_addr())
                            .unwrap_or(owner_id);
                        let moved = MovedRedirect {
                            slot: None,
                            collection: req.collection.clone(),
                            range_id: range.range_id().value(),
                            owner_addr,
                            ownership_epoch: range.epoch().value(),
                            catalog_version: range.version().value(),
                            reason: "stale_forward_epoch".to_string(),
                        };
                        return ClusterForwardReply {
                            ok: false,
                            statement_type: String::new(),
                            affected: 0,
                            rows_json: Vec::new(),
                            bookmark: String::new(),
                            error: format!("MOVED {}", moved.owner_addr),
                            moved_json: reddb_wire::encode_moved_redirect(&moved),
                            served_ranges: Vec::new(),
                        };
                    }
                }
            }
        }

        let owned_ranges_now = |coll: &str| -> Vec<u64> {
            if !req.local_only || coll.is_empty() {
                return Vec::new();
            }
            if let Ok(coll_id) = CollectionId::new(coll) {
                let mut ids: Vec<u64> = self
                    .catalog
                    .read()
                    .ranges_for(&coll_id)
                    .filter(|r| r.owner() == &self.local_identity)
                    .map(|r| r.range_id().value())
                    .collect();
                ids.sort_unstable();
                ids
            } else {
                Vec::new()
            }
        };

        let hop_u8 = req.hop.min(u32::from(u8::MAX)) as u8;
        let local_served_ranges = owned_ranges_now(&req.collection);
        let exec =
            match self.intercept_query(&req.sql, &params, commit_policy, hop_u8, req.local_only) {
                Ok(Some(res)) => Ok(res),
                Ok(None) => match self.runtime_ref() {
                    Ok(rt) => {
                        let _guard = LocalExecGuard::enter();
                        rt.execute_query_with_params(&req.sql, &params)
                    }
                    Err(err) => Err(err),
                },
                Err(err) => Err(err),
            };
        // Let the coordinator retry the entire read against one fresh placement.
        if exec.is_ok()
            && req.local_only
            && owned_ranges_now(&req.collection) != local_served_ranges
        {
            return ClusterForwardReply {
                error: SCATTER_UNAVAILABLE.into(),
                ..Default::default()
            };
        }

        match exec.and_then(encode_runtime_result_to_forward_reply) {
            Ok(mut reply) => {
                reply.served_ranges = local_served_ranges;
                reply
            }
            Err(RedDBError::MovedRedirect(moved)) => ClusterForwardReply {
                ok: false,
                statement_type: String::new(),
                affected: 0,
                rows_json: Vec::new(),
                bookmark: String::new(),
                error: format!("MOVED {}", moved.owner_addr),
                moved_json: reddb_wire::encode_moved_redirect(&moved),
                served_ranges: Vec::new(),
            },
            Err(err) => ClusterForwardReply {
                ok: false,
                statement_type: String::new(),
                affected: 0,
                rows_json: Vec::new(),
                bookmark: String::new(),
                error: forward_error(&err),
                moved_json: Vec::new(),
                served_ranges: Vec::new(),
            },
        }
    }

    /// Handle inbound `RedDbSupervisor::ReplicateRangeBatch` RPC on a hot-mirror
    /// replica. Enforces `RangeAuthority` `(range_id, min_term, min_ownership_epoch)`
    /// fencing at the storage apply boundary (`LogicalChangeApplier::apply_fenced`).
    pub fn handle_replicate_range_batch(
        &self,
        req: ClusterRangeBatchRequest,
    ) -> ClusterRangeBatchReply {
        let _write = self.track_write();
        self.sync_from_supervisor_log();
        let runtime = match self.runtime_ref() {
            Ok(rt) => rt,
            Err(err) => {
                return ClusterRangeBatchReply {
                    accepted: false,
                    range_applied_lsn: 0,
                    fenced: false,
                    error: err.to_string(),
                };
            }
        };

        // Check catalog fencing before touching storage.
        let (min_epoch, min_term, range_slots) = {
            let catalog = self.catalog.read();
            let current_term = self.supervisor.current_term();
            if let Ok(coll_id) = CollectionId::new(&req.collection) {
                if let Some(range) = catalog.range(&coll_id, RangeId::new(req.range_id)) {
                    let catalog_epoch = range.epoch().value();
                    if req.ownership_epoch < catalog_epoch {
                        return ClusterRangeBatchReply {
                            accepted: false,
                            range_applied_lsn: self
                                .local_range_applied_lsn(&req.collection, req.range_id),
                            fenced: true,
                            error: format!(
                                "stale ownership epoch {} < catalog epoch {} for {}/{}",
                                req.ownership_epoch, catalog_epoch, req.collection, req.range_id
                            ),
                        };
                    }
                    let wire = WireRangeOwnership::from_range(range);
                    (
                        catalog_epoch,
                        current_term.min(req.term.max(1)),
                        Some((wire.slot_start, wire.slot_end)),
                    )
                } else {
                    (1, 1, None)
                }
            } else {
                (1, 1, None)
            }
        };

        // Bound concurrent full-range snapshot chunk decodes and storage
        // applies BEFORE allocating decoded `Vec<ChangeRecord>` buffers or
        // taking range/mirror locks. Live replication batches and empty
        // snapshots bypass this gate completely.
        let _snapshot_apply_permit = if req.is_range_snapshot
            && (!req.change_records_binary.is_empty() || !req.change_records_json.is_empty())
        {
            match self.snapshot_apply_gate.acquire(SNAPSHOT_CHUNK_TIMEOUT) {
                Some(guard) => Some(guard),
                None => {
                    return ClusterRangeBatchReply {
                        accepted: false,
                        range_applied_lsn: self
                            .local_range_applied_lsn(&req.collection, req.range_id),
                        fenced: false,
                        error: format!(
                            "inbound snapshot concurrency limit reached for {}/{}",
                            req.collection, req.range_id
                        ),
                    };
                }
            }
        } else {
            None
        };

        let mut decoded = Vec::with_capacity(req.change_records_json.len());
        if !req.change_records_binary.is_empty() {
            match decode_change_batch_binary(&req.change_records_binary) {
                Ok(recs) => decoded.extend(recs),
                Err(err) => {
                    return ClusterRangeBatchReply {
                        accepted: false,
                        range_applied_lsn: self
                            .local_range_applied_lsn(&req.collection, req.range_id),
                        fenced: false,
                        error: format!("decode binary ChangeRecord batch: {err}"),
                    };
                }
            }
        }
        for raw in &req.change_records_json {
            match ChangeRecord::decode(raw) {
                Ok(rec) => decoded.push(rec),
                Err(err) => {
                    return ClusterRangeBatchReply {
                        accepted: false,
                        range_applied_lsn: self
                            .local_range_applied_lsn(&req.collection, req.range_id),
                        fenced: false,
                        error: format!("decode ChangeRecord: {err}"),
                    };
                }
            }
        }

        let receipt = (req.is_range_snapshot && !req.snapshot_final && !decoded.is_empty())
            .then(|| snapshot_batches::receipt(&mut decoded));
        // A restore can target an owner. Drain writes before reset and keep
        // writers out until the final chunk publishes its LSN and counter.
        let snapshot_lock = req
            .is_range_snapshot
            .then(|| self.range_write_lock(&req.collection, req.range_id));
        let _snapshot = snapshot_lock.as_ref().map(|lock| lock.lock());
        let mirror = self.range_mirror_state(&req.collection, req.range_id);
        let mut state = mirror.state.lock();
        if matches!(state.snapshot, SnapshotInstall::Idle)
            && self.range_install_incomplete(&req.collection, req.range_id)
        {
            state.snapshot = SnapshotInstall::NeedsReset;
        }
        // A returning mirror may still need a full base across several ranges.
        // Use the writer's existing budget only for recovery, keeping the short
        // reorder window for live mirrors and a single deadline for both waits.
        let wait_ms = if state.applier.last_applied_lsn() == 0
            || !matches!(state.snapshot, SnapshotInstall::Idle)
        {
            CLUSTER_RPC_TIMEOUT_MS
        } else {
            500
        };
        #[cfg(test)]
        let wait_ms = if self.sim_hook.lock().is_some() {
            wait_ms.min(20)
        } else {
            wait_ms
        };
        let wait_deadline = Instant::now() + Duration::from_millis(wait_ms);
        // Waiting drops the mirror lock. An LSN from another owner, term or
        // mirror installation cannot stand in for the batch we received.
        let still_current = |state: &RangeMirrorState| {
            let Ok(id) = CollectionId::new(&req.collection) else {
                return false;
            };
            let catalog = self.catalog.read();
            let Some(range) = catalog.range(&id, RangeId::new(req.range_id)) else {
                return false;
            };
            let wire = WireRangeOwnership::from_range(range);
            req.ownership_epoch == state.last_epoch
                && req.term == state.last_term
                && wire.ownership_epoch == req.ownership_epoch
                && wire.owner_id == req.owner_id
                && Some((wire.slot_start, wire.slot_end)) == range_slots
                && range.hot_mirror_replicas().contains(&self.local_identity)
                && self
                    .range_mirrors
                    .lock()
                    .get(&(req.collection.clone(), req.range_id))
                    .is_some_and(|current| Arc::ptr_eq(current, &mirror))
        };
        // An interrupted reset has no complete base for live WAL. Bound the wait
        // without growing the reorder buffer while a replacement is offline.
        while !req.is_range_snapshot && !matches!(state.snapshot, SnapshotInstall::Idle) {
            mirror.waiting_for_base.fetch_add(1, Ordering::Relaxed);
            self.blocked_mirror_writes.fetch_add(1, Ordering::Release);
            let wait = mirror.applied_cv.wait_until(&mut state, wait_deadline);
            self.blocked_mirror_writes.fetch_sub(1, Ordering::Release);
            mirror.waiting_for_base.fetch_sub(1, Ordering::Relaxed);
            if wait.timed_out() || !still_current(&state) {
                return ClusterRangeBatchReply {
                    error: "waiting for range snapshot to finish".into(),
                    ..Default::default()
                };
            }
        }
        let effective_min_epoch = min_epoch.max(state.last_epoch);
        let effective_min_term = min_term.max(state.last_term);
        let mut authority = RangeAuthority {
            range_id: req.range_id,
            min_term: effective_min_term,
            min_ownership_epoch: effective_min_epoch,
        };

        let mut target_lsn = 0u64;
        let db = runtime.db();
        let _guard = LocalExecGuard::enter();
        if req.is_range_snapshot {
            if req.ownership_epoch < effective_min_epoch || req.term < effective_min_term {
                return ClusterRangeBatchReply {
                    accepted: false,
                    range_applied_lsn: state.applier.last_applied_lsn(),
                    fenced: true,
                    error: format!(
                        "stale range snapshot (term={}, epoch={}) fenced by ({}, {})",
                        req.term, req.ownership_epoch, effective_min_term, effective_min_epoch
                    ),
                };
            }
            authority = RangeAuthority {
                range_id: req.range_id,
                min_term: req.term,
                min_ownership_epoch: req.ownership_epoch,
            };
            if decoded.iter().any(|rec| {
                rec.range_id != Some(req.range_id)
                    || rec.ownership_epoch != Some(req.ownership_epoch)
                    || rec.term != req.term
            }) {
                return ClusterRangeBatchReply {
                    range_applied_lsn: state.applier.last_applied_lsn(),
                    fenced: true,
                    error: "snapshot authority does not match request".into(),
                    ..Default::default()
                };
            }
            let applied = state.applier.last_applied_lsn();
            let watermark = req.snapshot_watermark_lsn;
            // A timed-out caller can restart the transfer while the blocking
            // storage worker is still applying it. Only acknowledge previously
            // applied non-final chunks of this exact, still fenced installation.
            let mut replay = None;
            if let SnapshotInstall::Receiving {
                watermark: lsn,
                owner,
                bounds,
                receipts,
                next,
                ..
            } = &state.snapshot
            {
                if *lsn == watermark
                    && owner == &req.owner_id
                    && req.term == state.last_term
                    && req.ownership_epoch == state.last_epoch
                    && Some(*bounds) == range_slots
                    && self.range_install_incomplete(&req.collection, req.range_id)
                {
                    let index = if req.reset_range_before_apply {
                        0
                    } else {
                        *next
                    };
                    if let Some(hash) = receipts.get(index) {
                        if Some(*hash) == receipt {
                            replay = Some(index);
                        } else if !req.reset_range_before_apply {
                            // The sender must prove the entire prefix again, in
                            // order, before it can append or seal a new chunk.
                            state.snapshot = SnapshotInstall::NeedsReset;
                            return ClusterRangeBatchReply {
                                error: "snapshot prefix changed during retry".into(),
                                ..Default::default()
                            };
                        }
                    }
                }
            }
            let offset = if req.reset_range_before_apply {
                if req.ownership_epoch == state.last_epoch && watermark < applied {
                    return ClusterRangeBatchReply {
                        range_applied_lsn: applied,
                        error: format!("snapshot LSN {watermark} precedes applied LSN {applied}"),
                        ..Default::default()
                    };
                }
                0
            } else {
                match &state.snapshot {
                    SnapshotInstall::Receiving {
                        watermark: lsn,
                        rows,
                        owner,
                        bounds,
                        ..
                    } if *lsn == watermark
                        && owner == &req.owner_id
                        && Some(*bounds) == range_slots
                        && req.term == state.last_term
                        && req.ownership_epoch == state.last_epoch =>
                    {
                        *rows
                    }
                    _ => {
                        return ClusterRangeBatchReply {
                            error: "snapshot continuation without matching reset".into(),
                            ..Default::default()
                        }
                    }
                }
            };
            // Both backfill and restore number snapshot rows from one. Validate
            // before eviction so a delayed or skipped chunk cannot seal a gap.
            if replay.is_none()
                && ((decoded.is_empty() && !(req.reset_range_before_apply && req.snapshot_final))
                    || decoded.iter().enumerate().any(|(i, rec)| {
                        rec.lsn != offset + i as u64 + 1 || rec.collection != req.collection
                    }))
            {
                return ClusterRangeBatchReply {
                    error: "non-contiguous or mismatched range snapshot".into(),
                    ..Default::default()
                };
            }
            // SplitRange must see the parent fence if it changes the bounds
            // between validation and eviction. It takes the catalog write lock.
            let catalog = self.catalog.read();
            let current = CollectionId::new(&req.collection).ok().and_then(|id| {
                let range = catalog.range(&id, RangeId::new(req.range_id))?;
                let wire = WireRangeOwnership::from_range(range);
                Some((range.epoch().value(), (wire.slot_start, wire.slot_end)))
            });
            if current.is_none() || current != range_slots.map(|slots| (min_epoch, slots)) {
                return ClusterRangeBatchReply {
                    error: "range placement unavailable or changed during snapshot".into(),
                    ..Default::default()
                };
            }
            // Storage errors can follow a partial delete or write. Require a
            // reset until this whole chunk has applied, including on error.
            if let (Some(index), SnapshotInstall::Receiving { next, .. }) =
                (replay, &mut state.snapshot)
            {
                *next = index + 1;
                return ClusterRangeBatchReply {
                    accepted: true,
                    ..Default::default()
                };
            }
            let mut receipts =
                match std::mem::replace(&mut state.snapshot, SnapshotInstall::NeedsReset) {
                    SnapshotInstall::Receiving { receipts, .. }
                        if !req.reset_range_before_apply =>
                    {
                        receipts
                    }
                    _ => Vec::new(),
                };
            let (_, slot_end) = range_slots.expect("validated range bounds");
            if req.reset_range_before_apply {
                state.resume_epoch = None;
                if let Err(error) = self.snapshot_installs.begin(
                    db.options().data_path.as_deref(),
                    &req.collection,
                    req.range_id,
                    slot_end,
                ) {
                    return ClusterRangeBatchReply {
                        error: format!("persist snapshot fence: {error}"),
                        ..Default::default()
                    };
                }
            }
            drop(catalog);
            if req.reset_range_before_apply {
                self.range_watermarks
                    .write()
                    .remove(&(req.collection.clone(), req.range_id));
                state.applied_tail.clear();
                if req.ownership_epoch > state.last_epoch && state.last_epoch > 0 {
                    state.pending.clear();
                }
                state.pending.retain(|&lsn, _| lsn > watermark);
                state.last_epoch = req.ownership_epoch;
                state.last_term = req.term;
                if let Some((slot_start, slot_end)) = range_slots {
                    match self.evict_range_slot_rows(
                        &req.collection,
                        req.range_id,
                        slot_start,
                        slot_end,
                    ) {
                        Ok(removed) => tracing::info!(target: "reddb::cluster",
                            collection = %req.collection, range_id = req.range_id, term = req.term,
                            epoch = req.ownership_epoch, owner = %req.owner_id, watermark,
                            rows = removed, incoming = decoded.len(), "reset range rows for snapshot"),
                        Err(err) => {
                            return ClusterRangeBatchReply {
                                error: err.to_string(),
                                ..Default::default()
                            };
                        }
                    }
                }
            }
            if !decoded.is_empty() {
                let snap_applier = LogicalChangeApplier::new(0);
                if let Err(err) = snap_applier.apply_fenced_batch(
                    &db,
                    &decoded,
                    ApplyMode::Replica,
                    Some(&authority),
                ) {
                    let fenced = matches!(
                        err,
                        LogicalApplyError::RangeFenced { .. }
                            | LogicalApplyError::StaleTermFenced { .. }
                    );
                    return ClusterRangeBatchReply {
                        accepted: false,
                        range_applied_lsn: state.applier.last_applied_lsn(),
                        fenced,
                        error: format!("apply snapshot batch failed: {err}"),
                    };
                }
                for rec in &decoded {
                    if needs_replicated_aux_sync(&rec.entity_kind) {
                        runtime.sync_replicated_aux_state(
                            &rec.collection,
                            rec.entity_id,
                            &rec.entity_kind,
                            rec.operation,
                        );
                    }
                }
            }
            if !req.snapshot_final {
                // At most 8 KiB per partial transfer. Beyond this limit a retry
                // falls back to a fresh reset. Never retain rows or WAL buffers.
                if receipts.len() < 256 && (req.reset_range_before_apply || !receipts.is_empty()) {
                    receipts.push(receipt.expect("non-final chunks are nonempty"));
                } else {
                    receipts.clear();
                }
                state.snapshot = SnapshotInstall::Receiving {
                    watermark,
                    rows: offset + decoded.len() as u64,
                    owner: req.owner_id.clone(),
                    bounds: range_slots.expect("validated range bounds"),
                    next: receipts.len(),
                    receipts,
                };
                return ClusterRangeBatchReply {
                    accepted: true,
                    ..Default::default()
                };
            }
            // A crash after clearing the fence must replay the entire base.
            // The fence outlives the position the owner vouches for here.
            let store = db.store();
            let certified = RangeCursor {
                epoch: req.ownership_epoch,
                term: req.term,
                lsn: watermark,
                tail: None,
            };
            let finish = store
                .stage_range_cursor(&req.collection, req.range_id, Some(certified))
                .and_then(|()| store.sync_control_metadata())
                .map_err(|err| err.to_string())
                .and_then(|()| {
                    self.snapshot_installs.finish(
                        db.options().data_path.as_deref(),
                        &req.collection,
                        req.range_id,
                        slot_end,
                    )
                });
            if let Err(error) = finish {
                return ClusterRangeBatchReply {
                    error: format!("complete snapshot install: {error}"),
                    ..Default::default()
                };
            }
            state.snapshot = SnapshotInstall::Idle;
            state
                .applier
                .set_snapshot_watermark(state.last_term, watermark);
            mirror.applied_cv.notify_all();
        } else {
            if req.ownership_epoch > state.last_epoch && state.last_epoch > 0 {
                state.pending.clear();
            }
            for rec in decoded {
                if let Err(reason) = authority.admit(&rec) {
                    return ClusterRangeBatchReply {
                        accepted: false,
                        range_applied_lsn: state.applier.last_applied_lsn(),
                        fenced: true,
                        error: format!("range authority fence rejected record: {reason:?}"),
                    };
                }
                target_lsn = target_lsn.max(rec.lsn);
                if rec.lsn > state.applier.last_applied_lsn() {
                    state.pending.insert(rec.lsn, rec);
                }
            }
        }

        let mut woke_queue_waiters = false;
        loop {
            // Drain ALL contiguous ready records into one durable WAL batch so
            // multi-row batches and coalesced writers pay ONE group-commit fsync!
            let mut ready_batch: Vec<ChangeRecord> = Vec::new();
            let mut cursor_lsn = state.applier.last_applied_lsn();
            while let Some((&next_lsn, _)) = state.pending.iter().next() {
                // Strictly require contiguous LSNs from `cursor_lsn + 1` (even when
                // `cursor_lsn == 0` after a restart!) so a restarted mirror never
                // jumps over missed LSNs and always triggers snapshot catch-up.
                if next_lsn > cursor_lsn.saturating_add(1) {
                    break;
                }
                let rec = state.pending.remove(&next_lsn).expect("checked");
                cursor_lsn = cursor_lsn.max(rec.lsn);
                ready_batch.push(rec);
            }
            let progressed = if !ready_batch.is_empty() {
                let max_rec_term = ready_batch.iter().map(|r| r.term).max().unwrap_or(0);
                match state
                    .applier
                    .apply_range_batch(&db, &ready_batch, &authority)
                {
                    Ok(_) => {
                        for rec in &ready_batch {
                            if needs_replicated_aux_sync(&rec.entity_kind)
                                && runtime.sync_replicated_aux_state(
                                    &rec.collection,
                                    rec.entity_id,
                                    &rec.entity_kind,
                                    rec.operation,
                                )
                            {
                                woke_queue_waiters = true;
                            }
                        }
                        if req.ownership_epoch > state.last_epoch {
                            state.applied_tail.clear();
                        }
                        self.retain_applied_wal(&ready_batch);
                        state.remember_applied(ready_batch, &req);
                        state.last_epoch = state.last_epoch.max(req.ownership_epoch);
                        state.last_term = state.last_term.max(max_rec_term);
                        true
                    }
                    Err(err) => {
                        let applied = state.applier.last_applied_lsn();
                        // A retry may replace a bad record. Keep any later records
                        // that have not committed, including post-snapshot writes.
                        state.pending.extend(
                            ready_batch
                                .into_iter()
                                .filter(|r| r.lsn > applied)
                                .map(|r| (r.lsn, r)),
                        );
                        let fenced = matches!(
                            err,
                            LogicalApplyError::RangeFenced { .. }
                                | LogicalApplyError::StaleTermFenced { .. }
                        );
                        return ClusterRangeBatchReply {
                            accepted: false,
                            range_applied_lsn: applied,
                            fenced,
                            error: err.to_string(),
                        };
                    }
                }
            } else {
                false
            };
            if progressed {
                mirror.applied_cv.notify_all();
            }
            // Never acknowledge a batch until every record in it has actually
            // been durably applied past any in-flight preceding pipelined LSN.
            if target_lsn == 0 || state.applier.last_applied_lsn() >= target_lsn {
                break;
            }
            if mirror
                .applied_cv
                .wait_until(&mut state, wait_deadline)
                .timed_out()
            {
                return ClusterRangeBatchReply {
                    accepted: false,
                    range_applied_lsn: state.applier.last_applied_lsn(),
                    fenced: false,
                    error: format!(
                        "timed out waiting for preceding range LSN before {target_lsn} (applied={})",
                        state.applier.last_applied_lsn()
                    ),
                };
            }
            // Report uncertainty, never a definitive fence that could trigger rollback.
            if !still_current(&state) || !matches!(state.snapshot, SnapshotInstall::Idle) {
                return ClusterRangeBatchReply {
                    error: "range changed while waiting for preceding LSN".into(),
                    ..Default::default()
                };
            }
        }

        let applied = state.applier.last_applied_lsn();
        let term_seen = state.last_term.max(req.term);
        let epoch_seen = state.last_epoch.max(req.ownership_epoch);
        self.record_local_range_watermark(
            &req.collection,
            req.range_id,
            term_seen,
            applied,
            epoch_seen,
        );
        drop(state);
        if woke_queue_waiters {
            runtime
                .queue_wait_registry()
                .notify_queue_all_scopes(&req.collection);
        }
        if req.is_range_snapshot {
            let mut counters = self.range_lsn_counters.lock();
            let entry = counters
                .entry(req.collection)
                .or_default()
                .entry(req.range_id)
                .or_insert(0);
            *entry = (*entry).max(applied);
        }

        ClusterRangeBatchReply {
            accepted: true,
            range_applied_lsn: applied,
            fenced: false,
            error: String::new(),
        }
    }

    /// Process a drained batch of pipelined `ReplicateRangeStream` frames in
    /// one pass: merges consecutive same-range frames, enforces identical
    /// `range_install_incomplete` / `NeedsReset` and `(state.last_epoch, state.last_term)`
    /// fencing invariants as `handle_replicate_range_batch`, holds each range's
    /// `mirror.state` lock in canonical `(collection, range_id)` order across
    /// `apply_range_batch_staged` + the single coalesced `DeferredFsyncScope`
    /// `.rdb` WAL `fdatasync` + `commit_pending_applied`, and synchronously
    /// retains applied WAL suffixes before emitting any durable ACKs.
    pub(crate) fn handle_replicate_range_stream_batch(
        &self,
        frames: Vec<ClusterRangeStreamFrame>,
    ) -> Vec<ClusterRangeStreamAck> {
        if frames.is_empty() {
            return Vec::new();
        }
        let _write = self.track_write();
        self.sync_from_supervisor_log();
        let runtime = match self.runtime_ref() {
            Ok(rt) => rt,
            Err(err) => {
                let msg = err.to_string();
                return frames
                    .into_iter()
                    .map(|f| ClusterRangeStreamAck {
                        seq: f.seq,
                        accepted: false,
                        range_applied_lsn: 0,
                        fenced: false,
                        error: msg.clone(),
                    })
                    .collect();
            }
        };

        let mut acks: Vec<Option<ClusterRangeStreamAck>> = vec![None; frames.len()];
        let mut fallback_frames: Vec<(usize, ClusterRangeStreamFrame)> = Vec::new();

        struct DecodedStreamGroup {
            collection: String,
            range_id: u64,
            term: u64,
            ownership_epoch: u64,
            min_term: u64,
            min_epoch: u64,
            member_seqs: Vec<(usize, u64)>,
            records: Vec<ChangeRecord>,
            raw_frames: Vec<(usize, ClusterRangeStreamFrame)>,
        }

        let mut groups: Vec<DecodedStreamGroup> = Vec::new();
        {
            let catalog = self.catalog.read();
            let current_term = self.supervisor.current_term();
            for (idx, frame) in frames.into_iter().enumerate() {
                let (min_epoch, min_term) =
                    if let Ok(coll_id) = CollectionId::new(&frame.collection) {
                        if let Some(range) = catalog.range(&coll_id, RangeId::new(frame.range_id)) {
                            let catalog_epoch = range.epoch().value();
                            if frame.ownership_epoch < catalog_epoch {
                                acks[idx] = Some(ClusterRangeStreamAck {
                                    seq: frame.seq,
                                    accepted: false,
                                    range_applied_lsn: self
                                        .local_range_applied_lsn(&frame.collection, frame.range_id),
                                    fenced: true,
                                    error: format!(
                                        "stale ownership epoch {} < catalog epoch {} for {}/{}",
                                        frame.ownership_epoch,
                                        catalog_epoch,
                                        frame.collection,
                                        frame.range_id
                                    ),
                                });
                                continue;
                            }
                            (catalog_epoch, current_term.min(frame.term.max(1)))
                        } else {
                            (1, 1)
                        }
                    } else {
                        (1, 1)
                    };

                let decoded = if frame.change_records_binary.is_empty() {
                    Vec::new()
                } else {
                    match decode_change_batch_binary(&frame.change_records_binary) {
                        Ok(recs) => recs,
                        Err(err) => {
                            acks[idx] = Some(ClusterRangeStreamAck {
                                seq: frame.seq,
                                accepted: false,
                                range_applied_lsn: self
                                    .local_range_applied_lsn(&frame.collection, frame.range_id),
                                fenced: false,
                                error: format!("decode binary ChangeRecord batch: {err}"),
                            });
                            continue;
                        }
                    }
                };

                if let Some(existing) = groups
                    .iter_mut()
                    .rev()
                    .find(|g| g.collection == frame.collection && g.range_id == frame.range_id)
                {
                    if existing.term == frame.term
                        && existing.ownership_epoch == frame.ownership_epoch
                    {
                        existing.min_epoch = existing.min_epoch.max(min_epoch);
                        existing.min_term = existing.min_term.max(min_term);
                        existing.member_seqs.push((idx, frame.seq));
                        existing.records.extend(decoded);
                        existing.raw_frames.push((idx, frame));
                    } else {
                        // Mid-drain term/epoch bump for the same range: run
                        // sequentially via fallback after the current batch commits.
                        fallback_frames.push((idx, frame));
                    }
                } else {
                    let seq = frame.seq;
                    groups.push(DecodedStreamGroup {
                        collection: frame.collection.clone(),
                        range_id: frame.range_id,
                        term: frame.term,
                        ownership_epoch: frame.ownership_epoch,
                        min_term,
                        min_epoch,
                        member_seqs: vec![(idx, seq)],
                        records: decoded,
                        raw_frames: vec![(idx, frame)],
                    });
                }
            }
        }

        // Sort strictly by canonical `(collection, range_id)` so holding
        // `mirror.state` guards across the coalesced `DeferredFsyncScope`
        // `fdatasync` is 100% deadlock-free and leaves zero unlocked window
        // between storage staging and watermark publication.
        groups.sort_by(|a, b| {
            a.collection
                .cmp(&b.collection)
                .then_with(|| a.range_id.cmp(&b.range_id))
        });

        let mirrors: Vec<Arc<RangeMirror>> = groups
            .iter()
            .map(|g| self.range_mirror_state(&g.collection, g.range_id))
            .collect();

        struct StagedMirrorGroup<'a> {
            mirror: &'a Arc<RangeMirror>,
            state: parking_lot::MutexGuard<'a, RangeMirrorState>,
            collection: String,
            range_id: u64,
            term: u64,
            ownership_epoch: u64,
            max_rec_term: u64,
            member_seqs: Vec<(usize, u64)>,
            ready_batch: Vec<ChangeRecord>,
            pending_publish: Option<PendingRangeAppliedPublish>,
            wake_queue: bool,
        }

        let db = runtime.db();
        let store = db.store();
        let _local_exec = LocalExecGuard::enter();
        {
            let mut staged_groups: Vec<StagedMirrorGroup<'_>> = Vec::with_capacity(groups.len());
            #[cfg(test)]
            let mut sim_staged_abort: Option<String> = None;
            let pending_fsyncs = {
                let fsync_scope = store.begin_deferred_fsync_scope();
                for (group, mirror) in groups.into_iter().zip(mirrors.iter()) {
                    let mut state = mirror.state.lock();
                    // Parity with `handle_replicate_range_batch`: a returning
                    // mirror marked incomplete on restart MUST transition to
                    // `NeedsReset` and block live WAL until its snapshot or
                    // WAL-resume completes — never apply live WAL onto a stale
                    // pre-crash disk image!
                    if matches!(state.snapshot, SnapshotInstall::Idle)
                        && self.range_install_incomplete(&group.collection, group.range_id)
                    {
                        state.snapshot = SnapshotInstall::NeedsReset;
                    }
                    if !matches!(state.snapshot, SnapshotInstall::Idle) {
                        drop(state);
                        fallback_frames.extend(group.raw_frames);
                        continue;
                    }

                    // Enforce per-mirror monotonic `(state.last_epoch, state.last_term)`
                    // authority fencing identical to `handle_replicate_range_batch`.
                    let effective_min_epoch = group.min_epoch.max(state.last_epoch);
                    let effective_min_term = group.min_term.max(state.last_term);
                    if group.ownership_epoch < effective_min_epoch
                        || group.term < effective_min_term
                    {
                        let applied = state.applier.last_applied_lsn();
                        drop(state);
                        let err = format!(
                            "stale stream batch (term={}, epoch={}) fenced by ({}, {}) for {}/{}",
                            group.term,
                            group.ownership_epoch,
                            effective_min_term,
                            effective_min_epoch,
                            group.collection,
                            group.range_id
                        );
                        for (idx, seq) in group.member_seqs {
                            acks[idx] = Some(ClusterRangeStreamAck {
                                seq,
                                accepted: false,
                                range_applied_lsn: applied,
                                fenced: true,
                                error: err.clone(),
                            });
                        }
                        continue;
                    }
                    let authority = RangeAuthority {
                        range_id: group.range_id,
                        min_term: effective_min_term,
                        min_ownership_epoch: effective_min_epoch,
                    };

                    if group.ownership_epoch > state.last_epoch && state.last_epoch > 0 {
                        state.pending.clear();
                    }
                    let mut target_lsn = 0u64;
                    let mut fenced_err: Option<String> = None;
                    let applied_before = state.applier.last_applied_lsn();
                    let mut admitted_lsns: Vec<u64> = Vec::with_capacity(group.records.len());
                    for rec in group.records {
                        if let Err(reason) = authority.admit(&rec) {
                            fenced_err =
                                Some(format!("range authority fence rejected record: {reason:?}"));
                            break;
                        }
                        target_lsn = target_lsn.max(rec.lsn);
                        if rec.lsn > applied_before {
                            admitted_lsns.push(rec.lsn);
                            state.pending.insert(rec.lsn, rec);
                        }
                    }
                    if let Some(err) = fenced_err {
                        for lsn in admitted_lsns {
                            state.pending.remove(&lsn);
                        }
                        let applied = state.applier.last_applied_lsn();
                        drop(state);
                        for (idx, seq) in group.member_seqs {
                            acks[idx] = Some(ClusterRangeStreamAck {
                                seq,
                                accepted: false,
                                range_applied_lsn: applied,
                                fenced: true,
                                error: err.clone(),
                            });
                        }
                        continue;
                    }
                    #[cfg(test)]
                    {
                        let _ = self.sim_arrive(deterministic_sim::Point::MirrorAdmitted);
                    }

                    let mut ready_batch: Vec<ChangeRecord> = Vec::new();
                    let mut cursor_lsn = applied_before;
                    while let Some((&next_lsn, _)) = state.pending.iter().next() {
                        if next_lsn > cursor_lsn.saturating_add(1) {
                            break;
                        }
                        let rec = state.pending.remove(&next_lsn).expect("checked");
                        cursor_lsn = cursor_lsn.max(rec.lsn);
                        ready_batch.push(rec);
                    }

                    if target_lsn > 0 && cursor_lsn < target_lsn {
                        // Gap before `target_lsn`: restore ready_batch + fall back
                        // to the full `applied_cv.wait_until` handler after fsync.
                        for rec in ready_batch {
                            state.pending.insert(rec.lsn, rec);
                        }
                        for lsn in admitted_lsns {
                            state.pending.remove(&lsn);
                        }
                        drop(state);
                        fallback_frames.extend(group.raw_frames);
                        continue;
                    }

                    if ready_batch.is_empty() {
                        let applied = state.applier.last_applied_lsn();
                        let term_seen = state.last_term.max(group.term);
                        let epoch_seen = state.last_epoch.max(group.ownership_epoch);
                        self.record_local_range_watermark(
                            &group.collection,
                            group.range_id,
                            term_seen,
                            applied,
                            epoch_seen,
                        );
                        drop(state);
                        for (idx, seq) in group.member_seqs {
                            acks[idx] = Some(ClusterRangeStreamAck {
                                seq,
                                accepted: true,
                                range_applied_lsn: applied,
                                fenced: false,
                                error: String::new(),
                            });
                        }
                        continue;
                    }

                    let max_rec_term = ready_batch.iter().map(|r| r.term).max().unwrap_or(0);
                    match state
                        .applier
                        .apply_range_batch_staged(&db, &ready_batch, &authority)
                    {
                        Ok((_, pending_publish)) => {
                            let mut wake_queue = false;
                            for rec in &ready_batch {
                                if needs_replicated_aux_sync(&rec.entity_kind)
                                    && runtime.sync_replicated_aux_state(
                                        &rec.collection,
                                        rec.entity_id,
                                        &rec.entity_kind,
                                        rec.operation,
                                    )
                                {
                                    wake_queue = true;
                                }
                            }
                            staged_groups.push(StagedMirrorGroup {
                                mirror,
                                state,
                                collection: group.collection,
                                range_id: group.range_id,
                                term: group.term,
                                ownership_epoch: group.ownership_epoch,
                                max_rec_term,
                                member_seqs: group.member_seqs,
                                ready_batch,
                                pending_publish,
                                wake_queue,
                            });
                            #[cfg(test)]
                            match self.sim_arrive(deterministic_sim::Point::MirrorStaged) {
                                deterministic_sim::Decision::Continue => {}
                                deterministic_sim::Decision::FailIo => {
                                    sim_staged_abort
                                        .get_or_insert_with(|| "sim: MirrorStaged FailIo".into());
                                }
                                deterministic_sim::Decision::StopBeforeNextStage => {
                                    sim_staged_abort.get_or_insert_with(|| {
                                        "sim: stopped after MirrorStaged before sync".into()
                                    });
                                }
                            }
                        }
                        Err(err) => {
                            let applied = state.applier.last_applied_lsn();
                            state.pending.extend(
                                ready_batch
                                    .into_iter()
                                    .filter(|r| r.lsn > applied)
                                    .map(|r| (r.lsn, r)),
                            );
                            drop(state);
                            let fenced = matches!(
                                err,
                                LogicalApplyError::RangeFenced { .. }
                                    | LogicalApplyError::StaleTermFenced { .. }
                            );
                            let msg = err.to_string();
                            for (idx, seq) in group.member_seqs {
                                acks[idx] = Some(ClusterRangeStreamAck {
                                    seq,
                                    accepted: false,
                                    range_applied_lsn: applied,
                                    fenced,
                                    error: msg.clone(),
                                });
                            }
                        }
                    }
                }
                fsync_scope.finish()
            };

            let fsync_result: Result<(), String> = {
                #[cfg(test)]
                {
                    let sim_err = if let Some(msg) = sim_staged_abort {
                        Some(msg)
                    } else if !staged_groups.is_empty() {
                        match self.sim_arrive(deterministic_sim::Point::BeforeSync) {
                            deterministic_sim::Decision::Continue => None,
                            deterministic_sim::Decision::FailIo => {
                                Some("sim: injected deferred flush FailIo".to_string())
                            }
                            deterministic_sim::Decision::StopBeforeNextStage => {
                                Some("sim: stopped at BeforeSync".to_string())
                            }
                        }
                    } else {
                        None
                    };
                    if let Some(msg) = sim_err {
                        drop(pending_fsyncs);
                        Err(msg)
                    } else {
                        store
                            .complete_deferred_fsyncs(pending_fsyncs)
                            .map_err(|err| err.to_string())
                    }
                }
                #[cfg(not(test))]
                {
                    store
                        .complete_deferred_fsyncs(pending_fsyncs)
                        .map_err(|err| err.to_string())
                }
            };

            match fsync_result {
                Ok(()) => {
                    #[cfg(test)]
                    let stop_before_publish = !staged_groups.is_empty()
                        && !matches!(
                            self.sim_arrive(deterministic_sim::Point::SyncedBeforePublish),
                            deterministic_sim::Decision::Continue
                        );
                    #[cfg(not(test))]
                    let stop_before_publish = false;
                    if stop_before_publish {
                        for mut group in staged_groups {
                            let applied = group.state.applier.last_applied_lsn();
                            group.state.pending.extend(
                                group
                                    .ready_batch
                                    .into_iter()
                                    .filter(|r| r.lsn > applied)
                                    .map(|r| (r.lsn, r)),
                            );
                            drop(group.state);
                            for (idx, seq) in group.member_seqs {
                                acks[idx] = Some(ClusterRangeStreamAck {
                                    seq,
                                    accepted: false,
                                    range_applied_lsn: applied,
                                    fenced: false,
                                    error: "sim: stopped at SyncedBeforePublish".to_string(),
                                });
                            }
                        }
                    } else {
                        for mut group in staged_groups {
                            if let Some(pending_publish) = group.pending_publish.take() {
                                group.state.applier.commit_pending_applied(pending_publish);
                            }
                            if group.ownership_epoch > group.state.last_epoch {
                                group.state.applied_tail.clear();
                            }
                            self.retain_applied_wal(&group.ready_batch);
                            group.state.remember_applied_for(
                                group.ready_batch,
                                &group.collection,
                                group.range_id,
                                group.ownership_epoch,
                            );
                            group.state.last_epoch =
                                group.state.last_epoch.max(group.ownership_epoch);
                            group.state.last_term = group.state.last_term.max(group.max_rec_term);
                            group.mirror.applied_cv.notify_all();
                            let applied = group.state.applier.last_applied_lsn();
                            let term_seen = group.state.last_term.max(group.term);
                            let epoch_seen = group.state.last_epoch.max(group.ownership_epoch);
                            self.record_local_range_watermark(
                                &group.collection,
                                group.range_id,
                                term_seen,
                                applied,
                                epoch_seen,
                            );
                            drop(group.state);
                            if group.wake_queue {
                                runtime
                                    .queue_wait_registry()
                                    .notify_queue_all_scopes(&group.collection);
                            }
                            for (idx, seq) in group.member_seqs {
                                acks[idx] = Some(ClusterRangeStreamAck {
                                    seq,
                                    accepted: true,
                                    range_applied_lsn: applied,
                                    fenced: false,
                                    error: String::new(),
                                });
                            }
                        }
                    }
                }
                Err(msg) => {
                    for mut group in staged_groups {
                        let applied = group.state.applier.last_applied_lsn();
                        group.state.pending.extend(
                            group
                                .ready_batch
                                .into_iter()
                                .filter(|r| r.lsn > applied)
                                .map(|r| (r.lsn, r)),
                        );
                        drop(group.state);
                        for (idx, seq) in group.member_seqs {
                            acks[idx] = Some(ClusterRangeStreamAck {
                                seq,
                                accepted: false,
                                range_applied_lsn: applied,
                                fenced: false,
                                error: msg.clone(),
                            });
                        }
                    }
                }
            }
        }

        // Handle any out-of-order / incomplete / concurrent-snapshot frames via
        // the full unary path after the batched fast-path fsync completes and
        // all `mirror.state` guards have been released.
        for (idx, frame) in fallback_frames {
            let seq = frame.seq;
            let reply = self.handle_replicate_range_batch(ClusterRangeBatchRequest {
                collection: frame.collection,
                range_id: frame.range_id,
                term: frame.term,
                ownership_epoch: frame.ownership_epoch,
                owner_id: frame.owner_id,
                change_records_json: Vec::new(),
                change_records_binary: frame.change_records_binary,
                is_range_snapshot: false,
                reset_range_before_apply: false,
                snapshot_final: false,
                snapshot_watermark_lsn: 0,
            });
            acks[idx] = Some(ClusterRangeStreamAck {
                seq,
                accepted: reply.accepted,
                range_applied_lsn: reply.range_applied_lsn,
                fenced: reply.fenced,
                error: reply.error,
            });
        }

        acks.into_iter().flatten().collect()
    }

    /// Handle inbound `RedDbSupervisor::ReplicateRangeDdl` RPC idempotently.
    pub fn handle_replicate_range_ddl(&self, req: ClusterDdlSyncRequest) -> ClusterDdlSyncReply {
        if !req.collection.is_empty() && !req.shard_column.is_empty() {
            self.shard_columns
                .write()
                .insert(req.collection.clone(), req.shard_column.clone());
            self.known_ddl_sqls.write().insert(
                req.collection.clone(),
                (req.sql.clone(), req.shard_column.clone()),
            );
        } else if !req.collection.is_empty()
            && req
                .sql
                .trim_start()
                .to_ascii_uppercase()
                .starts_with("DROP ")
        {
            self.known_ddl_sqls.write().remove(&req.collection);
        }
        let runtime = match self.runtime_ref() {
            Ok(rt) => rt,
            Err(err) => {
                return ClusterDdlSyncReply {
                    ok: false,
                    error: err.to_string(),
                };
            }
        };
        let _guard = LocalExecGuard::enter();
        match runtime.execute_query_with_params(&req.sql, &[]) {
            Ok(_) => {
                if !req.collection.is_empty()
                    && req
                        .sql
                        .trim_start()
                        .to_ascii_uppercase()
                        .starts_with("QUEUE GROUP SEEK ")
                {
                    runtime
                        .queue_wait_registry()
                        .notify_queue_all_scopes(&req.collection);
                }
                ClusterDdlSyncReply {
                    ok: true,
                    error: String::new(),
                }
            }
            Err(err) => {
                let msg = err.to_string();
                let lower = msg.to_ascii_lowercase();
                if lower.contains("already exists")
                    || lower.contains("does not exist")
                    || lower.contains("not found")
                {
                    ClusterDdlSyncReply {
                        ok: true,
                        error: String::new(),
                    }
                } else {
                    ClusterDdlSyncReply {
                        ok: false,
                        error: msg,
                    }
                }
            }
        }
    }

    fn build_moved_redirect(
        &self,
        hint: &crate::cluster::routing::RoutingHint,
        shard_key: &[u8],
        reason: RedirectReason,
    ) -> MovedRedirect {
        let slot = Some(u64::from(hash_shard_key_to_slot(shard_key).value()));
        let mut moved = hint.to_moved_redirect(slot, reason);
        let owner_id = node_id_from_identity(hint.owner());
        if let Some(peer) = self.peer_info(&owner_id) {
            moved.owner_addr = peer.preferred_client_addr();
        } else {
            moved.owner_addr = owner_id;
        }
        moved
    }

    fn range_write_lock(&self, collection: &str, range_id: u64) -> Arc<Mutex<RangeWriteState>> {
        if let Some(lock) = self
            .range_write_locks
            .read()
            .get(collection)
            .and_then(|ranges| ranges.get(&range_id))
        {
            return Arc::clone(lock);
        }
        let mut map = self.range_write_locks.write();
        Arc::clone(
            map.entry(collection.to_string())
                .or_default()
                .entry(range_id)
                .or_default(),
        )
    }

    fn next_range_lsn(&self, collection: &str, range_id: u64) -> u64 {
        let mut map = self.range_lsn_counters.lock();
        // Ensure a promoted hot-mirror continues monotonically past its applied watermark!
        let existing_wm = self.local_range_applied_lsn(collection, range_id);
        if let Some(entry) = map
            .get_mut(collection)
            .and_then(|ranges| ranges.get_mut(&range_id))
        {
            if *entry < existing_wm {
                *entry = existing_wm;
            }
            *entry += 1;
            return *entry;
        }
        let entry = map
            .entry(collection.to_string())
            .or_default()
            .entry(range_id)
            .or_insert(0);
        if *entry < existing_wm {
            *entry = existing_wm;
        }
        *entry += 1;
        *entry
    }

    pub(crate) async fn yield_background_repair(&self, collection: &str, range: u64) {
        if self.blocked_mirror_writes.load(Ordering::Acquire) == 0
            || !self.reconcile_in_progress.load(Ordering::Acquire)
        {
            return;
        }
        let key = (self.config.node_id.clone(), collection.to_owned(), range);
        if self.active_backfills.lock().contains(&key) && !self.blocks_live_wal(&key) {
            self.repair_slots.yield_block().await;
        }
    }

    fn blocks_live_wal(&self, (peer, collection, range): &(String, String, u64)) -> bool {
        peer == &self.config.node_id
            && self
                .range_mirrors
                .lock()
                .get(&(collection.clone(), *range))
                .is_some_and(|m| m.waiting_for_base.load(Ordering::Relaxed) != 0)
    }

    fn range_mirror_state(&self, collection: &str, range_id: u64) -> Arc<RangeMirror> {
        let mut map = self.range_mirrors.lock();
        Arc::clone(
            map.entry((collection.to_string(), range_id))
                .or_insert_with(|| Arc::new(RangeMirror::new())),
        )
    }

    /// Enqueue pre-encoded binary `ChangeRecord` fragments into this node's
    /// persistent pipelined bidirectional `ReplicateRangeStream` for `peer_addr`
    /// (`M-08`).
    ///
    /// Called while holding `range_write_lock` so records enter the channel in
    /// strict per-range monotonic LSN order; multiplexes all `(collection, range_id)`
    /// streams onto 1 pipelined HTTP/2 bidi stream per peer (up to 64 in-flight
    /// frames with zero HoL wait), merges consecutive same-range items before
    /// framing, and falls back transparently to unary `ReplicateRangeBatch` if
    /// an older peer returns `UNIMPLEMENTED`.
    #[allow(clippy::too_many_arguments)]
    fn enqueue_mirror_batch(
        &self,
        collection: &str,
        range_id: u64,
        peer_addr: &str,
        term: u64,
        ownership_epoch: u64,
        record_count: u32,
        encoded_fragments: Arc<Vec<u8>>,
        await_ack: bool,
    ) -> Option<tokio::sync::oneshot::Receiver<MirrorShipOutcome>> {
        self.enqueue_mirror_batch_for_peers(
            collection,
            range_id,
            peer_addr,
            term,
            ownership_epoch,
            record_count,
            encoded_fragments,
            1,
            await_ack,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_mirror_batch_for_peers(
        &self,
        collection: &str,
        range_id: u64,
        peer_addr: &str,
        term: u64,
        ownership_epoch: u64,
        record_count: u32,
        encoded_fragments: Arc<Vec<u8>>,
        expected_peers: u8,
        await_ack: bool,
    ) -> Option<tokio::sync::oneshot::Receiver<MirrorShipOutcome>> {
        let handle = self.tokio_handle.get()?;
        let (ack_tx, ack_rx) = if await_ack {
            let (tx, rx) = tokio::sync::oneshot::channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let item = MirrorShipItem {
            collection: collection.to_string(),
            range_id,
            term,
            ownership_epoch,
            record_count,
            encoded_fragments,
            expected_peers,
            ack_tx,
        };
        // Fast path: shared read-lock hit without allocating `peer_addr.to_string()`
        // or contending across concurrent range owners on the same node (`B-54`).
        let recovered_item = {
            let shippers = self.mirror_shippers.read();
            if let Some(tx) = shippers.get(peer_addr) {
                match tx.send(item) {
                    Ok(()) => return ack_rx,
                    Err(send_err) => send_err.0,
                }
            } else {
                item
            }
        };
        let key = peer_addr.to_string();
        let mut shippers = self.mirror_shippers.write();
        if let Some(tx) = shippers.get(&key) {
            match tx.send(recovered_item) {
                Ok(()) => return ack_rx,
                Err(send_err) => {
                    shippers.remove(&key);
                    let recovered = send_err.0;
                    let (new_tx, rx) = tokio::sync::mpsc::unbounded_channel::<MirrorShipItem>();
                    let _ = new_tx.send(recovered);
                    shippers.insert(key.clone(), new_tx);
                    Self::spawn_peer_mirror_stream_task(
                        handle,
                        Arc::clone(&self.supervisor),
                        Arc::clone(&self.mirror_frame_share_cache),
                        key,
                        self.config.node_id.clone(),
                        rx,
                    );
                    return ack_rx;
                }
            }
        }
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<MirrorShipItem>();
        let _ = tx.send(recovered_item);
        shippers.insert(key.clone(), tx);
        Self::spawn_peer_mirror_stream_task(
            handle,
            Arc::clone(&self.supervisor),
            Arc::clone(&self.mirror_frame_share_cache),
            key,
            self.config.node_id.clone(),
            rx,
        );
        ack_rx
    }

    fn spawn_peer_mirror_stream_task(
        handle: &tokio::runtime::Handle,
        sup: Arc<SupervisorNode>,
        share_cache: Arc<MirrorFrameShareCache>,
        addr: String,
        owner_id: String,
        mut rx: tokio::sync::mpsc::UnboundedReceiver<MirrorShipItem>,
    ) {
        const MAX_INFLIGHT_STREAM_FRAMES: usize = 64;

        struct MergedFrame {
            collection: String,
            range_id: u64,
            term: u64,
            ownership_epoch: u64,
            total_records: u32,
            expected_peers: u8,
            fragments: Vec<Arc<Vec<u8>>>,
            waiters: Vec<tokio::sync::oneshot::Sender<MirrorShipOutcome>>,
        }

        struct ActivePeerStream {
            out_tx: tokio::sync::mpsc::Sender<ClusterRangeStreamFrame>,
            inflight:
                Arc<Mutex<HashMap<u64, Vec<tokio::sync::oneshot::Sender<MirrorShipOutcome>>>>>,
            permits: Arc<tokio::sync::Semaphore>,
            dead_rx: tokio::sync::oneshot::Receiver<String>,
            reader_task: tokio::task::JoinHandle<()>,
        }

        fn fail_inflight(
            inflight: &Mutex<HashMap<u64, Vec<tokio::sync::oneshot::Sender<MirrorShipOutcome>>>>,
            reason: &str,
        ) {
            let drained: Vec<_> = inflight.lock().drain().collect();
            for (_, waiters) in drained {
                for tx in waiters {
                    let _ = tx.send(MirrorShipOutcome::Failed(reason.to_string()));
                }
            }
        }

        fn drain_and_merge(
            first: MirrorShipItem,
            rx: &mut tokio::sync::mpsc::UnboundedReceiver<MirrorShipItem>,
        ) -> Vec<MergedFrame> {
            let mut merged: Vec<MergedFrame> = Vec::with_capacity(4);
            let mut push_item = |item: MirrorShipItem| {
                if let Some(last) = merged.last_mut() {
                    if last.collection == item.collection
                        && last.range_id == item.range_id
                        && last.term == item.term
                        && last.ownership_epoch == item.ownership_epoch
                        && last.total_records < 4096
                    {
                        last.total_records = last.total_records.saturating_add(item.record_count);
                        last.expected_peers = last.expected_peers.min(item.expected_peers);
                        last.fragments.push(item.encoded_fragments);
                        if let Some(tx) = item.ack_tx {
                            last.waiters.push(tx);
                        }
                        return;
                    }
                }
                let mut waiters = Vec::with_capacity(4);
                if let Some(tx) = item.ack_tx {
                    waiters.push(tx);
                }
                merged.push(MergedFrame {
                    collection: item.collection,
                    range_id: item.range_id,
                    term: item.term,
                    ownership_epoch: item.ownership_epoch,
                    total_records: item.record_count,
                    expected_peers: item.expected_peers,
                    fragments: vec![item.encoded_fragments],
                    waiters,
                });
            };
            let mut total_items = 1usize;
            let mut total_records = first.record_count;
            push_item(first);
            while total_items < 64 && total_records < 4096 {
                match rx.try_recv() {
                    Ok(next) => {
                        total_items += 1;
                        total_records = total_records.saturating_add(next.record_count);
                        push_item(next);
                    }
                    Err(_) => break,
                }
            }
            merged
        }

        async fn frame_merged(
            batch: &MergedFrame,
            encoder: &mut MirrorFrameEncoder,
            share_cache: &MirrorFrameShareCache,
            peer_hash: u64,
        ) -> Vec<u8> {
            let key = MirrorFrameShareKey {
                collection: &batch.collection,
                range_id: batch.range_id,
                term: batch.term,
                ownership_epoch: batch.ownership_epoch,
                total_records: batch.total_records,
                fragments: &batch.fragments,
            };
            frame_mirror_batch_parts_async(
                &key,
                batch.expected_peers,
                encoder,
                share_cache,
                peer_hash,
            )
            .await
        }

        async fn flush_unary(
            sup: &Arc<SupervisorNode>,
            addr: &str,
            owner_id: &str,
            batch: MergedFrame,
            encoder: &mut MirrorFrameEncoder,
            share_cache: &MirrorFrameShareCache,
            peer_hash: u64,
        ) {
            let binary = frame_merged(&batch, encoder, share_cache, peer_hash).await;
            let req = ClusterRangeBatchRequest {
                collection: batch.collection,
                range_id: batch.range_id,
                term: batch.term,
                ownership_epoch: batch.ownership_epoch,
                owner_id: owner_id.to_string(),
                change_records_json: Vec::new(),
                change_records_binary: binary,
                is_range_snapshot: false,
                reset_range_before_apply: false,
                snapshot_final: false,
                snapshot_watermark_lsn: 0,
            };
            let outcome = match sup
                .send_replicate_range_batch_rpc(addr, req, MIRROR_DELIVERY_TIMEOUT)
                .await
            {
                Ok(reply) if reply.accepted => MirrorShipOutcome::Accepted,
                Ok(reply) if reply.fenced => MirrorShipOutcome::Fenced(reply.error),
                Ok(reply) => MirrorShipOutcome::Failed(reply.error),
                Err(err) => MirrorShipOutcome::Failed(err),
            };
            for tx in batch.waiters {
                let _ = tx.send(outcome.clone());
            }
        }

        handle.spawn(async move {
            let mut next_seq: u64 = 1;
            let mut active: Option<ActivePeerStream> = None;
            let mut use_unary_fallback = false;
            let mut encoder = MirrorFrameEncoder::default();
            let peer_hash = mirror_fnv1a_str(&addr);

            loop {
                let first = match (active.as_mut(), encoder.has_retained_state()) {
                    (Some(stream), true) => {
                        tokio::select! {
                            biased;
                            dead = &mut stream.dead_rx => {
                                let reason = dead.unwrap_or_else(|_| "mirror stream closed".to_string());
                                let old = active.take().expect("active");
                                old.reader_task.abort();
                                fail_inflight(&old.inflight, &reason);
                                continue;
                            }
                            item = rx.recv() => match item {
                                Some(it) => it,
                                None => break,
                            },
                            _ = tokio::time::sleep(MIRROR_ENCODER_IDLE_RELEASE) => {
                                encoder.release_idle_buffers();
                                continue;
                            }
                        }
                    }
                    (Some(stream), false) => {
                        tokio::select! {
                            biased;
                            dead = &mut stream.dead_rx => {
                                let reason = dead.unwrap_or_else(|_| "mirror stream closed".to_string());
                                let old = active.take().expect("active");
                                old.reader_task.abort();
                                fail_inflight(&old.inflight, &reason);
                                continue;
                            }
                            item = rx.recv() => match item {
                                Some(it) => it,
                                None => break,
                            }
                        }
                    }
                    (None, true) => {
                        tokio::select! {
                            biased;
                            item = rx.recv() => match item {
                                Some(it) => it,
                                None => break,
                            },
                            _ = tokio::time::sleep(MIRROR_ENCODER_IDLE_RELEASE) => {
                                encoder.release_idle_buffers();
                                continue;
                            }
                        }
                    }
                    (None, false) => match rx.recv().await {
                        Some(it) => it,
                        None => break,
                    },
                };

                if sup.is_stopped() {
                    if let Some(tx) = first.ack_tx {
                        let _ = tx.send(MirrorShipOutcome::Failed("node stopped".into()));
                    }
                    break;
                }

                let batches = drain_and_merge(first, &mut rx);
                if use_unary_fallback {
                    for batch in batches {
                        flush_unary(
                            &sup,
                            &addr,
                            &owner_id,
                            batch,
                            &mut encoder,
                            &share_cache,
                            peer_hash,
                        )
                        .await;
                    }
                    continue;
                }

                // Lazily open persistent bidirectional stream on first write or
                // after a peer restart/network partition recovery.
                if active.is_none() {
                    let (out_tx, out_rx) =
                        tokio::sync::mpsc::channel::<ClusterRangeStreamFrame>(128);
                    match sup
                        .open_replicate_range_stream(
                            &addr,
                            tokio_stream::wrappers::ReceiverStream::new(out_rx),
                            MIRROR_DELIVERY_TIMEOUT,
                        )
                        .await
                    {
                        Ok(mut ack_stream) => {
                            let inflight: Arc<
                                Mutex<HashMap<u64, Vec<tokio::sync::oneshot::Sender<MirrorShipOutcome>>>>,
                            > = Arc::new(Mutex::new(HashMap::new()));
                            let permits =
                                Arc::new(tokio::sync::Semaphore::new(MAX_INFLIGHT_STREAM_FRAMES));
                            let (dead_tx, dead_rx) = tokio::sync::oneshot::channel::<String>();
                            let inflight_r = Arc::clone(&inflight);
                            let permits_r = Arc::clone(&permits);
                            let sup_r = Arc::clone(&sup);
                            let addr_r = addr.clone();
                            let reader_task = tokio::spawn(async move {
                                let reason = loop {
                                    match ack_stream.message().await {
                                        Ok(Some(ack)) => {
                                            permits_r.add_permits(1);
                                            if let Some(waiters) = inflight_r.lock().remove(&ack.seq)
                                            {
                                                let outcome = if ack.accepted {
                                                    MirrorShipOutcome::Accepted
                                                } else if ack.fenced {
                                                    MirrorShipOutcome::Fenced(ack.error)
                                                } else {
                                                    MirrorShipOutcome::Failed(ack.error)
                                                };
                                                for tx in waiters {
                                                    let _ = tx.send(outcome.clone());
                                                }
                                            }
                                        }
                                        Ok(None) => break "mirror stream EOF".to_string(),
                                        Err(status) => {
                                            sup_r.evict_peer_channel(&addr_r);
                                            break status.to_string();
                                        }
                                    }
                                };
                                fail_inflight(&inflight_r, &reason);
                                let _ = dead_tx.send(reason);
                            });
                            active = Some(ActivePeerStream {
                                out_tx,
                                inflight,
                                permits,
                                dead_rx,
                                reader_task,
                            });
                        }
                        Err(status) if status.code() == tonic::Code::Unimplemented => {
                            use_unary_fallback = true;
                            for batch in batches {
                                flush_unary(
                                    &sup,
                                    &addr,
                                    &owner_id,
                                    batch,
                                    &mut encoder,
                                    &share_cache,
                                    peer_hash,
                                )
                                .await;
                            }
                            continue;
                        }
                        Err(status) => {
                            let err = status.to_string();
                            for batch in batches {
                                for tx in batch.waiters {
                                    let _ = tx.send(MirrorShipOutcome::Failed(err.clone()));
                                }
                            }
                            continue;
                        }
                    }
                }

                // Pipeline every merged frame immediately onto the HTTP/2 bidi
                // stream without waiting for prior ACKs!
                let mut stream_broken = false;
                let mut broken_reason = String::new();
                for batch in batches {
                    if stream_broken {
                        for tx in batch.waiters {
                            let _ = tx.send(MirrorShipOutcome::Failed(broken_reason.clone()));
                        }
                        continue;
                    }
                    let Some(stream) = active.as_mut() else {
                        for tx in batch.waiters {
                            let _ = tx.send(MirrorShipOutcome::Failed(
                                "mirror stream unavailable".into(),
                            ));
                        }
                        continue;
                    };

                    // Bound max in-flight frames while staying immediately
                    // responsive to stream disconnects or timeouts.
                    let permit_ok = tokio::select! {
                        biased;
                        dead = &mut stream.dead_rx => {
                            broken_reason = dead.unwrap_or_else(|_| "mirror stream closed".to_string());
                            false
                        }
                        res = tokio::time::timeout(
                            MIRROR_DELIVERY_TIMEOUT,
                            stream.permits.acquire(),
                        ) => match res {
                            Ok(Ok(permit)) => {
                                permit.forget();
                                true
                            }
                            Ok(Err(_)) => {
                                broken_reason = "mirror stream permit closed".to_string();
                                false
                            }
                            Err(_) => {
                                broken_reason = "mirror stream backpressure timeout".to_string();
                                sup.evict_peer_channel(&addr);
                                false
                            }
                        }
                    };
                    if !permit_ok {
                        stream_broken = true;
                        for tx in batch.waiters {
                            let _ = tx.send(MirrorShipOutcome::Failed(broken_reason.clone()));
                        }
                        continue;
                    }

                    let seq = next_seq;
                    next_seq = next_seq.wrapping_add(1).max(1);
                    let binary = frame_merged(&batch, &mut encoder, &share_cache, peer_hash).await;
                    let frame = ClusterRangeStreamFrame {
                        seq,
                        collection: batch.collection,
                        range_id: batch.range_id,
                        term: batch.term,
                        ownership_epoch: batch.ownership_epoch,
                        owner_id: owner_id.clone(),
                        change_records_binary: binary,
                    };
                    if !batch.waiters.is_empty() {
                        stream.inflight.lock().insert(seq, batch.waiters);
                    }
                    if stream.out_tx.send(frame).await.is_err() {
                        stream_broken = true;
                        broken_reason = "mirror stream send closed".to_string();
                    }
                }

                if stream_broken {
                    if let Some(old) = active.take() {
                        old.reader_task.abort();
                        fail_inflight(&old.inflight, &broken_reason);
                    }
                }
            }

            if let Some(old) = active.take() {
                old.reader_task.abort();
                fail_inflight(&old.inflight, "mirror shipper stopped");
            }
        });
    }

    fn record_owner_commit(
        &self,
        collection: &str,
        range_id: u64,
        term: u64,
        lsn: u64,
        epoch: u64,
        records: &mut Vec<ChangeRecord>,
    ) {
        // Both owner paths hold the range write lock through LSN assignment.
        let mirror = self.range_mirror_state(collection, range_id);
        let tail = mirror
            .state
            .lock()
            .record_owner_batch(term, epoch, lsn, records.len());
        // The promoted owner vouches for its applied prefix under the new
        // authority. Peers skip LSNs they have and still require a contiguous WAL.
        if !tail.is_empty() {
            records.splice(
                0..0,
                tail.into_iter().map(|mut r| {
                    r.term = term;
                    r.ownership_epoch = Some(epoch);
                    r
                }),
            );
        }
        self.record_local_range_watermark(collection, range_id, term, lsn, epoch);
    }

    fn record_local_range_watermark(
        &self,
        collection: &str,
        range_id: u64,
        term: u64,
        lsn: u64,
        epoch: u64,
    ) {
        let mut map = self.range_watermarks.write();
        let entry = map
            .entry((collection.to_string(), range_id))
            .or_insert((0, 0, 0));
        if (term, lsn) >= (entry.0, entry.1) {
            *entry = (term, lsn, epoch.max(entry.2));
        }
    }

    pub fn local_range_applied_lsn(&self, collection: &str, range_id: u64) -> u64 {
        self.range_watermarks
            .read()
            .get(&(collection.to_string(), range_id))
            .map(|&(_, lsn, _)| lsn)
            .unwrap_or(0)
    }
}

/// Balance the collection first. When its counts differ by just one, only
/// move that extra range if doing so strictly reduces catalog-wide skew.
fn next_rebalance_move(
    catalog: &ShardOwnershipCatalog,
    collection: &CollectionId,
    peers: &[String],
) -> Option<(u64, String)> {
    let mut load = BTreeMap::new();
    for peer in peers {
        load.insert(node_identity_for_id(peer), (0usize, Vec::new()));
    }
    for range in catalog.entries() {
        if let Some((total, ranges)) = load.get_mut(range.owner()) {
            *total += 1;
            if range.collection() == collection {
                ranges.push(range);
            }
        }
    }
    let (_, (source_total, source)) = load
        .iter()
        .max_by_key(|(_, (total, ranges))| (ranges.len(), *total))?;
    let (target_id, (target_total, target)) = load
        .iter()
        .min_by_key(|(_, (total, ranges))| (ranges.len(), *total))?;
    let gap = source.len() - target.len();
    if gap == 0 || (gap == 1 && source_total.saturating_sub(*target_total) < 2) {
        return None;
    }

    // Prefer a mirror that already stores this range. The transfer still
    // checks the owner's watermark and backfills if the mirror is behind.
    let mirror = source
        .iter()
        .rev()
        .find(|r| r.hot_mirror_replicas().contains(target_id));
    // Do not create a new physical copy just to swap a collection's remainder.
    let selected = if gap == 1 {
        mirror?
    } else {
        mirror.or_else(|| source.last())?
    };
    Some((
        selected.range_id().value(),
        node_id_from_identity(target_id),
    ))
}

// ---------------------------------------------------------------------------
// SQL / KV statement classification & shard-key extraction
// ---------------------------------------------------------------------------

enum ClusterStatement {
    LocalOnly,
    TxnEnd,
    ClusterBroadcastSelect,
    Ddl {
        collection: String,
        shard_column: String,
        time_bucket_ns: Option<u64>,
        is_create: bool,
    },
    SingleKeyOp {
        collection: String,
        shard_key: Vec<u8>,
        is_write: bool,
    },
    MultiRowInsert {
        collection: String,
        entity_type: InsertEntityType,
        columns: Vec<String>,
        rows: Vec<Vec<Value>>,
        shard_keys: Vec<Vec<u8>>,
    },
    ScatterRead {
        collection: String,
        is_count_star: bool,
        has_filter: bool,
        limit: Option<u64>,
    },
}

fn classify_cluster_query_with_expr<F, B>(
    runtime: &RedDBRuntime,
    sql: &str,
    params: &[Value],
    preparsed_expr: Option<&QueryExpr>,
    shard_col_lookup: F,
    time_bucket_lookup: B,
) -> (ClusterStatement, Option<QueryExpr>)
where
    F: Fn(&str) -> String,
    B: Fn(&str) -> Option<u64>,
{
    if preparsed_expr.is_none() {
        if let Some(fast) = runtime.try_classify_cluster_fast_key(sql, params, &shard_col_lookup) {
            match fast {
                crate::runtime::ClusterFastKey::TableValue {
                    table,
                    value,
                    is_write,
                } if !is_system_collection(&table) => {
                    let shard_key =
                        value_to_shard_key_bytes_bucketed(&value, time_bucket_lookup(&table));
                    return (
                        ClusterStatement::SingleKeyOp {
                            collection: table,
                            shard_key,
                            is_write,
                        },
                        None,
                    );
                }
                crate::runtime::ClusterFastKey::KvKey {
                    collection,
                    key,
                    is_write,
                } if !is_system_collection(&collection) => {
                    return (
                        ClusterStatement::SingleKeyOp {
                            collection,
                            shard_key: key.into_bytes(),
                            is_write,
                        },
                        None,
                    );
                }
                _ => {}
            }
        }
    }

    let bound_expr = if let Some(expr) = preparsed_expr {
        expr.clone()
    } else {
        let Ok(expr) = parse_multi(sql) else {
            return (ClusterStatement::LocalOnly, None);
        };
        if params.is_empty() {
            expr
        } else {
            crate::storage::query::user_params::bind(&expr, params).unwrap_or(expr)
        }
    };

    let classified = match &bound_expr {
        QueryExpr::TransactionControl(ctrl) => match ctrl {
            reddb_rql::ast::TxnControl::Commit | reddb_rql::ast::TxnControl::Rollback => {
                ClusterStatement::TxnEnd
            }
            _ => ClusterStatement::LocalOnly,
        },
        QueryExpr::CreateTable(ct) => {
            if is_system_collection(&ct.name) {
                ClusterStatement::LocalOnly
            } else {
                use crate::catalog::CollectionModel;
                let shard_col = match ct.collection_model {
                    CollectionModel::KV | CollectionModel::CONFIG => Some("key".into()),
                    CollectionModel::GRAPH => Some("label".into()),
                    CollectionModel::Document => Some(DOCUMENT_SHARD_COLUMN.into()),
                    _ => ct.partition_by.as_ref().map(|p| p.column.clone()),
                }
                .or_else(|| {
                    ct.columns
                        .iter()
                        .find(|c| c.primary_key)
                        .map(|c| c.name.clone())
                })
                .or_else(|| {
                    ct.unique_constraints
                        .iter()
                        .find(|u| u.primary_key)
                        .and_then(|u| u.columns.first().cloned())
                })
                .or_else(|| ct.columns.first().map(|c| c.name.clone()))
                .unwrap_or_else(|| "id".to_string());
                ClusterStatement::Ddl {
                    collection: ct.name.clone(),
                    shard_column: shard_col,
                    time_bucket_ns: None,
                    is_create: true,
                }
            }
        }
        QueryExpr::CreateTimeSeries(ts) => {
            if is_system_collection(&ts.name) {
                ClusterStatement::LocalOnly
            } else if let Some(ht) = &ts.hypertable {
                // 2D space×time sharding when `SPACE_COLUMN` / `PARTITION BY HASH`
                // is specified; chunk-aligned time bucketing otherwise!
                let (shard_col, time_bucket_ns) = match &ht.space_column {
                    Some(space_col) => (space_col.clone(), None),
                    None => (ht.time_column.clone(), Some(ht.chunk_interval_ns)),
                };
                ClusterStatement::Ddl {
                    collection: ts.name.clone(),
                    shard_column: shard_col,
                    time_bucket_ns,
                    is_create: true,
                }
            } else {
                let shard_col = ts
                    .session_key
                    .clone()
                    .unwrap_or_else(|| "metric".to_string());
                ClusterStatement::Ddl {
                    collection: ts.name.clone(),
                    shard_column: shard_col,
                    time_bucket_ns: None,
                    is_create: true,
                }
            }
        }
        QueryExpr::DropTimeSeries(dt) => {
            if is_system_collection(&dt.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: dt.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                }
            }
        }
        QueryExpr::DropTable(dt) => {
            if is_system_collection(&dt.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: dt.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                }
            }
        }
        QueryExpr::CreateVector(cv) if !is_system_collection(&cv.name) => ClusterStatement::Ddl {
            collection: cv.name.clone(),
            shard_column: "content".into(),
            time_bucket_ns: None,
            is_create: true,
        },
        QueryExpr::CreateCollection(cc) => {
            if is_system_collection(&cc.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: cc.name.clone(),
                    shard_column: match cc.kind.as_str() {
                        "config" | "kv" => "key",
                        "queue" => "queue",
                        "graph" => "label",
                        "document" => DOCUMENT_SHARD_COLUMN,
                        "vector.turbo" => "content",
                        _ => "id",
                    }
                    .into(),
                    time_bucket_ns: None,
                    is_create: true,
                }
            }
        }
        QueryExpr::Insert(ins) => {
            classify_insert(runtime, ins.clone(), &shard_col_lookup, &time_bucket_lookup)
        }
        QueryExpr::Update(upd) => {
            if is_system_collection(&upd.table) {
                ClusterStatement::LocalOnly
            } else {
                let shard_col = shard_col_lookup(&upd.table);
                let bucket = time_bucket_lookup(&upd.table);
                if let Some(key) = extract_equality_key_from_where(
                    upd.where_expr.as_ref(),
                    upd.filter.as_ref(),
                    &shard_col,
                    bucket,
                ) {
                    ClusterStatement::SingleKeyOp {
                        collection: upd.table.clone(),
                        shard_key: key,
                        is_write: true,
                    }
                } else {
                    ClusterStatement::LocalOnly
                }
            }
        }
        QueryExpr::Delete(del) => {
            if is_system_collection(&del.table) {
                ClusterStatement::LocalOnly
            } else {
                let shard_col = shard_col_lookup(&del.table);
                let bucket = time_bucket_lookup(&del.table);
                if let Some(key) = extract_equality_key_from_where(
                    del.where_expr.as_ref(),
                    del.filter.as_ref(),
                    &shard_col,
                    bucket,
                ) {
                    ClusterStatement::SingleKeyOp {
                        collection: del.table.clone(),
                        shard_key: key,
                        is_write: true,
                    }
                } else {
                    ClusterStatement::LocalOnly
                }
            }
        }
        QueryExpr::Table(tq) => {
            classify_table_read(tq.clone(), &shard_col_lookup, &time_bucket_lookup)
        }
        QueryExpr::KvCommand(kv) => match kv {
            KvCommand::Put {
                collection, key, ..
            }
            | KvCommand::Incr {
                collection, key, ..
            }
            | KvCommand::Cas {
                collection, key, ..
            }
            | KvCommand::Delete {
                collection, key, ..
            }
            | KvCommand::Rotate {
                collection, key, ..
            }
            | KvCommand::Purge { collection, key }
                if !is_system_collection(collection)
                    && !crate::runtime::impl_kv::is_red_config_name(collection) =>
            {
                ClusterStatement::SingleKeyOp {
                    collection: collection.clone(),
                    shard_key: key.as_bytes().to_vec(),
                    is_write: true,
                }
            }
            KvCommand::Get {
                collection, key, ..
            }
            | KvCommand::Reveal {
                collection, key, ..
            }
            | KvCommand::History { collection, key }
                if !is_system_collection(collection)
                    && !crate::runtime::impl_kv::is_red_config_name(collection) =>
            {
                ClusterStatement::SingleKeyOp {
                    collection: collection.clone(),
                    shard_key: key.as_bytes().to_vec(),
                    is_write: false,
                }
            }
            _ => ClusterStatement::LocalOnly,
        },
        QueryExpr::ConfigCommand(cfg) => {
            use reddb_rql::ast::ConfigCommand;
            match cfg {
                ConfigCommand::Put {
                    collection, key, ..
                }
                | ConfigCommand::Rotate {
                    collection, key, ..
                }
                | ConfigCommand::Delete { collection, key }
                    if !is_system_collection(collection) =>
                {
                    ClusterStatement::SingleKeyOp {
                        collection: collection.clone(),
                        shard_key: key.as_bytes().to_vec(),
                        is_write: true,
                    }
                }
                ConfigCommand::Get { collection, key }
                | ConfigCommand::Resolve { collection, key }
                | ConfigCommand::History { collection, key }
                    if !is_system_collection(collection) =>
                {
                    ClusterStatement::SingleKeyOp {
                        collection: collection.clone(),
                        shard_key: key.as_bytes().to_vec(),
                        is_write: false,
                    }
                }
                _ => ClusterStatement::LocalOnly,
            }
        }
        QueryExpr::CreateQueue(q) if !is_system_collection(&q.name) => ClusterStatement::Ddl {
            collection: q.name.clone(),
            shard_column: "queue".into(),
            time_bucket_ns: None,
            is_create: true,
        },
        QueryExpr::AlterQueue(q) if !is_system_collection(&q.name) => ClusterStatement::Ddl {
            collection: q.name.clone(),
            shard_column: String::new(),
            time_bucket_ns: None,
            is_create: false,
        },
        QueryExpr::DropQueue(q) if !is_system_collection(&q.name) => ClusterStatement::Ddl {
            collection: q.name.clone(),
            shard_column: String::new(),
            time_bucket_ns: None,
            is_create: false,
        },
        QueryExpr::QueueCommand(q) => {
            use reddb_rql::ast::QueueCommand;
            match q {
                QueueCommand::GroupCreate { queue, .. } if !is_system_collection(queue) => {
                    ClusterStatement::Ddl {
                        collection: queue.clone(),
                        shard_column: String::new(),
                        time_bucket_ns: None,
                        is_create: false,
                    }
                }
                QueueCommand::Push { queue, .. }
                | QueueCommand::PushBatch { queue, .. }
                | QueueCommand::Pop { queue, .. }
                | QueueCommand::Purge { queue }
                | QueueCommand::GroupSeek { queue, .. }
                | QueueCommand::GroupRead { queue, .. }
                | QueueCommand::Claim { queue, .. }
                | QueueCommand::Ack { queue, .. }
                | QueueCommand::AckBatch { queue, .. }
                | QueueCommand::Extend { queue, .. }
                | QueueCommand::Nack { queue, .. }
                    if !is_system_collection(queue) =>
                {
                    ClusterStatement::SingleKeyOp {
                        collection: queue.clone(),
                        shard_key: queue.as_bytes().to_vec(),
                        is_write: true,
                    }
                }
                QueueCommand::Peek { queue, .. }
                | QueueCommand::Len { queue }
                | QueueCommand::Pending { queue, .. }
                    if !is_system_collection(queue) =>
                {
                    ClusterStatement::SingleKeyOp {
                        collection: queue.clone(),
                        shard_key: queue.as_bytes().to_vec(),
                        is_write: false,
                    }
                }
                QueueCommand::Move {
                    source,
                    destination,
                    ..
                } if source == destination && !is_system_collection(source) => {
                    ClusterStatement::SingleKeyOp {
                        collection: source.clone(),
                        shard_key: source.as_bytes().to_vec(),
                        is_write: true,
                    }
                }
                _ => ClusterStatement::LocalOnly,
            }
        }
        QueryExpr::QueueSelect(q) if !is_system_collection(&q.queue) => {
            ClusterStatement::SingleKeyOp {
                collection: q.queue.clone(),
                shard_key: q.queue.as_bytes().to_vec(),
                is_write: false,
            }
        }
        QueryExpr::ProbabilisticCommand(p) => {
            use crate::runtime::SKETCHES_STATE_COLLECTION;
            use reddb_rql::ast::ProbabilisticCommand;
            match p {
                ProbabilisticCommand::CreateHll { name, .. }
                | ProbabilisticCommand::CreateSketch { name, .. }
                | ProbabilisticCommand::CreateFilter { name, .. }
                | ProbabilisticCommand::DropHll { name, .. }
                | ProbabilisticCommand::DropSketch { name, .. }
                | ProbabilisticCommand::DropFilter { name, .. }
                | ProbabilisticCommand::HllAdd { name, .. }
                | ProbabilisticCommand::SketchAdd { name, .. }
                | ProbabilisticCommand::FilterAdd { name, .. }
                | ProbabilisticCommand::FilterDelete { name, .. }
                    if !is_system_collection(name) =>
                {
                    ClusterStatement::SingleKeyOp {
                        collection: SKETCHES_STATE_COLLECTION.to_string(),
                        shard_key: name.as_bytes().to_vec(),
                        is_write: true,
                    }
                }
                ProbabilisticCommand::HllCount { names }
                    if names.len() == 1 && !is_system_collection(&names[0]) =>
                {
                    ClusterStatement::SingleKeyOp {
                        collection: SKETCHES_STATE_COLLECTION.to_string(),
                        shard_key: names[0].as_bytes().to_vec(),
                        is_write: false,
                    }
                }
                ProbabilisticCommand::HllInfo { name }
                | ProbabilisticCommand::SketchCount { name, .. }
                | ProbabilisticCommand::SketchInfo { name }
                | ProbabilisticCommand::FilterCheck { name, .. }
                | ProbabilisticCommand::FilterCount { name }
                | ProbabilisticCommand::FilterInfo { name }
                    if !is_system_collection(name) =>
                {
                    ClusterStatement::SingleKeyOp {
                        collection: SKETCHES_STATE_COLLECTION.to_string(),
                        shard_key: name.as_bytes().to_vec(),
                        is_write: false,
                    }
                }
                _ => ClusterStatement::LocalOnly,
            }
        }
        // Scope cluster-wide config broadcast strictly to runtime durability
        // settings (`durability.mode` / `durability.*`) so switching a cluster
        // to `async_window(...)` or back to `sync`/`strict` applies uniformly
        // across owners and hot mirrors while keeping node-local config keys
        // strictly `LocalOnly` (`B-54`).
        QueryExpr::SetConfig { key, .. }
            if key == "durability.mode" || key.starts_with("durability.") =>
        {
            ClusterStatement::Ddl {
                collection: String::new(),
                shard_column: String::new(),
                time_bucket_ns: None,
                is_create: false,
            }
        }
        _ => ClusterStatement::LocalOnly,
    };
    (classified, Some(bound_expr))
}

fn classify_insert<F, B>(
    runtime: &RedDBRuntime,
    ins: InsertQuery,
    shard_col_lookup: &F,
    time_bucket_lookup: &B,
) -> ClusterStatement
where
    F: Fn(&str) -> String,
    B: Fn(&str) -> Option<u64>,
{
    if is_system_collection(&ins.table) || ins.source.is_some() {
        return ClusterStatement::LocalOnly;
    }
    let shard_col = shard_col_lookup(&ins.table);
    let time_bucket_ns = time_bucket_lookup(&ins.table);
    let column = |name: &str| {
        ins.columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(name))
    };
    let col_idx = column(&shard_col)
        .or_else(|| {
            if !shard_col.eq_ignore_ascii_case("metric") {
                return None;
            }
            let event = column("event_name")?;
            let contract = runtime.db().collection_contract_arc(&ins.table)?;
            (contract.declared_model == crate::catalog::CollectionModel::TIME_SERIES)
                .then_some(event)
        })
        .unwrap_or(0);

    let rows: Vec<Vec<Value>> = if !ins.values.is_empty() {
        ins.values
    } else {
        ins.value_exprs
            .iter()
            .map(|row| {
                row.iter()
                    .map(|e| match e {
                        Expr::Literal { value, .. } => value.clone(),
                        _ => Value::Null,
                    })
                    .collect()
            })
            .collect()
    };

    if rows.is_empty() {
        return ClusterStatement::LocalOnly;
    }

    let shard_keys: Vec<Vec<u8>> = rows
        .iter()
        .filter_map(|row| {
            if shard_col == DOCUMENT_SHARD_COLUMN {
                return row.first().map(native_document_key);
            }
            if ins.entity_type == InsertEntityType::Vector
                && shard_col == "content"
                && !ins
                    .columns
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case("content"))
            {
                return Some(value_to_shard_key_bytes(&Value::Null));
            }
            row.get(col_idx)
                .map(|v| value_to_shard_key_bytes_bucketed(v, time_bucket_ns))
        })
        .collect();
    if shard_keys.len() != rows.len() {
        return ClusterStatement::LocalOnly;
    }

    if rows.len() == 1 {
        ClusterStatement::SingleKeyOp {
            collection: ins.table,
            shard_key: shard_keys.into_iter().next().unwrap(),
            is_write: true,
        }
    } else {
        ClusterStatement::MultiRowInsert {
            collection: ins.table,
            entity_type: ins.entity_type,
            columns: ins.columns,
            rows,
            shard_keys,
        }
    }
}

fn classify_table_read<F, B>(
    tq: TableQuery,
    shard_col_lookup: &F,
    time_bucket_lookup: &B,
) -> ClusterStatement
where
    F: Fn(&str) -> String,
    B: Fn(&str) -> Option<u64>,
{
    // Cluster-wide hypertable maintenance functions (`SELECT HYPERTABLE_DROP_CHUNKS_BEFORE(...)`,
    // `SELECT HYPERTABLE_SWEEP_EXPIRED(...)`, `SELECT HYPERTABLE_SET_TTL(...)`) parse with
    // `table = ""` or `"ANY"` or `"dual"` and must fan out to every data node so
    // chunks drop identically on owners & hot-mirrors!
    if is_cluster_hypertable_maintenance_select(&tq) {
        return ClusterStatement::ClusterBroadcastSelect;
    }
    if tq.table.is_empty() || is_system_collection(&tq.table) {
        return ClusterStatement::LocalOnly;
    }
    let shard_col = shard_col_lookup(&tq.table);
    let time_bucket_ns = time_bucket_lookup(&tq.table);
    if let Some(key) = extract_equality_key_from_where(
        tq.where_expr.as_ref(),
        tq.filter.as_ref(),
        &shard_col,
        time_bucket_ns,
    ) {
        return ClusterStatement::SingleKeyOp {
            collection: tq.table,
            shard_key: key,
            is_write: false,
        };
    }
    // Single-chunk 1-hop fast path for time-bucketed hypertables when the WHERE
    // time window falls entirely within one chunk interval!
    if let Some(interval_ns) = time_bucket_ns.filter(|&v| v > 0) {
        if let Some(chunk_key) = extract_single_chunk_bucket_from_where(
            tq.where_expr.as_ref(),
            tq.filter.as_ref(),
            &shard_col,
            interval_ns,
        ) {
            return ClusterStatement::SingleKeyOp {
                collection: tq.table,
                shard_key: chunk_key,
                is_write: false,
            };
        }
    }
    let is_count_star = is_count_star_query(&tq);
    let has_filter = tq.where_expr.is_some() || tq.filter.is_some();
    ClusterStatement::ScatterRead {
        collection: tq.table,
        is_count_star,
        has_filter,
        limit: tq.limit,
    }
}

fn is_cluster_hypertable_maintenance_select(tq: &TableQuery) -> bool {
    let matches_fn = |name: &str| {
        name.eq_ignore_ascii_case("HYPERTABLE_DROP_CHUNKS_BEFORE")
            || name.eq_ignore_ascii_case("HYPERTABLE_SWEEP_EXPIRED")
            || name.eq_ignore_ascii_case("HYPERTABLE_SWEEP_ALL_EXPIRED")
            || name.eq_ignore_ascii_case("HYPERTABLE_SET_TTL")
    };
    for item in &tq.select_items {
        if let SelectItem::Expr {
            expr: Expr::FunctionCall { name, .. },
            ..
        } = item
        {
            if matches_fn(name) {
                return true;
            }
        }
    }
    for col in &tq.columns {
        if let Projection::Function(func, _) = col {
            if matches_fn(func) {
                return true;
            }
        }
    }
    false
}

fn is_literal_count_star_call(name: &str, args: &[Expr]) -> bool {
    if !name.eq_ignore_ascii_case("count") {
        return false;
    }
    match args {
        [] => true,
        [Expr::Column { field, .. }] => field_ref_column_name(field).as_deref() == Some("*"),
        _ => false,
    }
}

fn is_count_star_query(tq: &TableQuery) -> bool {
    if tq.distinct
        || !tq.distinct_on.is_empty()
        || !tq.group_by.is_empty()
        || !tq.group_by_exprs.is_empty()
        || !tq.grouping_sets.is_empty()
        || tq.having_expr.is_some()
        || tq.having.is_some()
        || tq.sessionize.is_some()
        || tq.expand.is_some()
        || !tq.order_by.is_empty()
    {
        return false;
    }
    if !tq.select_items.is_empty() {
        if tq.select_items.len() != 1 {
            return false;
        }
        return matches!(
            &tq.select_items[0],
            SelectItem::Expr {
                expr: Expr::FunctionCall { name, args, .. },
                ..
            } if is_literal_count_star_call(name, args)
        );
    }
    if tq.columns.len() == 1 {
        if let Projection::Function(func, args) = &tq.columns[0] {
            return func.eq_ignore_ascii_case("count")
                && (args.is_empty()
                    || matches!(args.as_slice(), [Projection::All])
                    || matches!(args.as_slice(), [Projection::Column(c)] if c == "*"));
        }
    }
    false
}

fn count_star_output_name(tq: Option<&TableQuery>) -> &str {
    let Some(tq) = tq else {
        return "count";
    };
    if let [SelectItem::Expr {
        alias: Some(alias), ..
    }] = tq.select_items.as_slice()
    {
        return alias.as_str();
    }
    if let [Projection::Alias(_, alias)] = tq.columns.as_slice() {
        return alias.as_str();
    }
    "count"
}

fn is_system_collection(name: &str) -> bool {
    name.starts_with("red.")
        || name.starts_with("pg_")
        || name.starts_with("information_schema")
        || name.eq_ignore_ascii_case("any")
}

fn extract_equality_key_from_where(
    where_expr: Option<&Expr>,
    filter: Option<&Filter>,
    shard_col: &str,
    time_bucket_ns: Option<u64>,
) -> Option<Vec<u8>> {
    if let Some(expr) = where_expr {
        if let Some(key) = extract_eq_from_expr(expr, shard_col, time_bucket_ns) {
            return Some(key);
        }
    }
    if let Some(f) = filter {
        return extract_eq_from_filter(f, shard_col, time_bucket_ns);
    }
    None
}

fn scatter_shard_field(shard: &str) -> &str {
    if shard == DOCUMENT_SHARD_COLUMN {
        "body"
    } else {
        shard
    }
}

// Resolve the real shard key in the same scan and snapshot as the user's
// projection. Never infer ownership from an unrelated value aliased as the key.
fn project_shard_field(tq: &mut TableQuery, source: &str) -> Option<String> {
    if tq.distinct
        || !tq.distinct_on.is_empty()
        || !tq.group_by.is_empty()
        || !tq.group_by_exprs.is_empty()
        || tq.sessionize.is_some()
    {
        return None;
    }
    let projections = reddb_rql::sql_lowering::effective_table_projections(tq);
    let mut present = false;
    let mut shadowed = false;
    for projection in &projections {
        match projection {
            Projection::All => present = true,
            Projection::Column(name) => present |= name == source,
            Projection::Field(field, None) => present |= field_ref_matches(field, source),
            Projection::Alias(_, alias) | Projection::Field(_, Some(alias)) => {
                shadowed |= alias == source;
            }
            _ => return None,
        }
    }
    if present && !shadowed {
        return None;
    }
    let mut hidden = "__reddb_shard_key".to_string();
    while projections.iter().any(|p| match p {
        Projection::Column(name)
        | Projection::Alias(_, name)
        | Projection::Field(_, Some(name)) => name == &hidden,
        Projection::Field(field, None) => field_ref_matches(field, &hidden),
        _ => false,
    }) {
        hidden.push('_');
    }
    if !tq.select_items.is_empty() {
        tq.select_items.push(SelectItem::Expr {
            expr: Expr::Column {
                field: reddb_rql::ast::FieldRef::TableColumn {
                    table: tq.alias.clone().unwrap_or_else(|| tq.table.clone()),
                    column: source.to_string(),
                },
                span: reddb_rql::ast::Span::default(),
            },
            alias: Some(hidden.clone()),
        });
    }
    tq.columns
        .push(Projection::Alias(source.to_string(), hidden.clone()));
    Some(hidden)
}

fn field_ref_matches(field: &reddb_rql::ast::FieldRef, shard_col: &str) -> bool {
    match field {
        reddb_rql::ast::FieldRef::TableColumn { column, .. } => {
            column.eq_ignore_ascii_case(shard_col)
        }
        reddb_rql::ast::FieldRef::NodeProperty { property, .. }
        | reddb_rql::ast::FieldRef::EdgeProperty { property, .. } => {
            property.eq_ignore_ascii_case(shard_col)
        }
        reddb_rql::ast::FieldRef::NodeId { .. } => shard_col.eq_ignore_ascii_case("id"),
    }
}

fn extract_eq_from_expr(
    expr: &Expr,
    shard_col: &str,
    time_bucket_ns: Option<u64>,
) -> Option<Vec<u8>> {
    match expr {
        Expr::BinaryOp { op, lhs, rhs, .. } => match op {
            reddb_rql::ast::BinOp::Eq => match (lhs.as_ref(), rhs.as_ref()) {
                (Expr::Column { field, .. }, Expr::Literal { value, .. })
                | (Expr::Literal { value, .. }, Expr::Column { field, .. })
                    if field_ref_matches(field, shard_col) =>
                {
                    Some(value_to_shard_key_bytes_bucketed(value, time_bucket_ns))
                }
                _ => None,
            },
            reddb_rql::ast::BinOp::And => extract_eq_from_expr(lhs, shard_col, time_bucket_ns)
                .or_else(|| extract_eq_from_expr(rhs, shard_col, time_bucket_ns)),
            _ => None,
        },
        _ => None,
    }
}

fn extract_eq_from_filter(
    filter: &Filter,
    shard_col: &str,
    time_bucket_ns: Option<u64>,
) -> Option<Vec<u8>> {
    match filter {
        Filter::Compare { field, op, value }
            if *op == CompareOp::Eq && field_ref_matches(field, shard_col) =>
        {
            Some(value_to_shard_key_bytes_bucketed(value, time_bucket_ns))
        }
        Filter::And(lhs, rhs) => extract_eq_from_filter(lhs, shard_col, time_bucket_ns)
            .or_else(|| extract_eq_from_filter(rhs, shard_col, time_bucket_ns)),
        _ => None,
    }
}

fn extract_single_chunk_bucket_from_where(
    where_expr: Option<&Expr>,
    filter: Option<&Filter>,
    time_col: &str,
    interval_ns: u64,
) -> Option<Vec<u8>> {
    let mut lower_inc: Option<u64> = None;
    let mut upper_inc: Option<u64> = None;

    fn visit_expr(expr: &Expr, time_col: &str, lower: &mut Option<u64>, upper: &mut Option<u64>) {
        if let Expr::BinaryOp { op, lhs, rhs, .. } = expr {
            match op {
                reddb_rql::ast::BinOp::And => {
                    visit_expr(lhs, time_col, lower, upper);
                    visit_expr(rhs, time_col, lower, upper);
                }
                reddb_rql::ast::BinOp::Ge
                | reddb_rql::ast::BinOp::Gt
                | reddb_rql::ast::BinOp::Le
                | reddb_rql::ast::BinOp::Lt => {
                    if let (Expr::Column { field, .. }, Expr::Literal { value, .. }) =
                        (lhs.as_ref(), rhs.as_ref())
                    {
                        if field_ref_matches(field, time_col) {
                            if let Some(ts) = value_as_u64_ns(value) {
                                match op {
                                    reddb_rql::ast::BinOp::Ge => {
                                        *lower = Some(lower.map_or(ts, |v| v.max(ts)));
                                    }
                                    reddb_rql::ast::BinOp::Gt => {
                                        let v = ts.saturating_add(1);
                                        *lower = Some(lower.map_or(v, |cur| cur.max(v)));
                                    }
                                    reddb_rql::ast::BinOp::Le => {
                                        *upper = Some(upper.map_or(ts, |v| v.min(ts)));
                                    }
                                    reddb_rql::ast::BinOp::Lt => {
                                        if ts > 0 {
                                            let v = ts - 1;
                                            *upper = Some(upper.map_or(v, |cur| cur.min(v)));
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    fn visit_filter(
        filter: &Filter,
        time_col: &str,
        lower: &mut Option<u64>,
        upper: &mut Option<u64>,
    ) {
        match filter {
            Filter::And(l, r) => {
                visit_filter(l, time_col, lower, upper);
                visit_filter(r, time_col, lower, upper);
            }
            Filter::Compare { field, op, value } if field_ref_matches(field, time_col) => {
                if let Some(ts) = value_as_u64_ns(value) {
                    match op {
                        CompareOp::Ge => *lower = Some(lower.map_or(ts, |v| v.max(ts))),
                        CompareOp::Gt => {
                            let v = ts.saturating_add(1);
                            *lower = Some(lower.map_or(v, |cur| cur.max(v)));
                        }
                        CompareOp::Le => *upper = Some(upper.map_or(ts, |v| v.min(ts))),
                        CompareOp::Lt if ts > 0 => {
                            let v = ts - 1;
                            *upper = Some(upper.map_or(v, |cur| cur.min(v)));
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }

    if let Some(expr) = where_expr {
        visit_expr(expr, time_col, &mut lower_inc, &mut upper_inc);
    }
    if let Some(f) = filter {
        visit_filter(f, time_col, &mut lower_inc, &mut upper_inc);
    }
    let (lo, hi) = (lower_inc?, upper_inc?);
    if lo <= hi && (lo / interval_ns) == (hi / interval_ns) {
        let bucket_start = (lo / interval_ns) * interval_ns;
        return Some(bucket_start.to_string().into_bytes());
    }
    None
}

fn value_as_u64_ns(val: &Value) -> Option<u64> {
    match val {
        Value::Integer(n) | Value::BigInt(n) | Value::Timestamp(n) if *n >= 0 => Some(*n as u64),
        Value::UnsignedInteger(n) => Some(*n),
        _ => None,
    }
}

// A local commit may already be visible. Never report it as replicated
// when the capture omitted mutations, including the all-filtered case.
fn check_replication_coverage(
    required_acks: usize,
    affected: u64,
    captured: usize,
    lsn: u64,
) -> RedDBResult<()> {
    if required_acks > 0 && (captured as u64) < affected {
        return Err(RedDBError::CommitUncertain {
            lsn,
            detail: format!("range WAL captured {captured} of {affected} affected rows"),
        });
    }
    Ok(())
}

/// Fast guard before calling `runtime.sync_replicated_aux_state`: TimeSeries,
/// Vector, Graph, and Metrics entities never own Config, Queue, or Probabilistic
/// auxiliary state, so skipping the per-row `store.get()` avoids hundreds of
/// redundant lookups during snapshot and WAL replay.
fn needs_replicated_aux_sync(entity_kind: &str) -> bool {
    !matches!(
        entity_kind,
        "timeseries" | "vector" | "node" | "edge" | RANGE_METRICS_KIND
    )
}

#[cfg(test)]
fn mirror_change_entity(
    store: &UnifiedStore,
    collection: &str,
    operation: ChangeOperation,
    entity_id: u64,
    kind: &str,
) -> RedDBResult<Option<crate::storage::UnifiedEntity>> {
    let mut cache = None;
    mirror_change_entity_cached(store, collection, operation, entity_id, kind, &mut cache)
}

fn mirror_change_entity_cached(
    store: &UnifiedStore,
    collection: &str,
    operation: ChangeOperation,
    entity_id: u64,
    kind: &str,
    series_tags_cache: &mut Option<HashMap<u64, HashMap<String, String>>>,
) -> RedDBResult<Option<crate::storage::UnifiedEntity>> {
    let id = EntityId::new(entity_id);
    match operation {
        ChangeOperation::Delete => Ok(None),
        // Public CDC uses a stable logical ID. After an MVCC update, fetching
        // that physical ID would ship the retired predecessor to both mirrors.
        // Returning `Ok(None)` when no live row remains lets range writers skip
        // cross-range rows removed concurrently while still failing closed via
        // `check_replication_coverage` for the local range.
        ChangeOperation::Update if matches!(kind, "row" | "table") => Ok(store
            .try_get_table_row_by_logical_id(collection, id)?
            .filter(|row| row.xmax == 0)),
        _ => {
            let mut entity = store.try_get(collection, id, usize::MAX)?;
            if let Some(entity) = &mut entity {
                inline_mirror_series_tags_cached(store, entity, series_tags_cache)?;
            }
            Ok(entity)
        }
    }
}

// A series ID is meaningful only in the dictionary of the node that allocated it.
fn inline_mirror_series_tags_cached(
    store: &UnifiedStore,
    entity: &mut crate::storage::UnifiedEntity,
    series_tags_cache: &mut Option<HashMap<u64, HashMap<String, String>>>,
) -> RedDBResult<()> {
    if let crate::storage::EntityData::TimeSeries(point) = &mut entity.data {
        if let Some(id) = point.series_id.take() {
            if point.tags.is_empty() {
                let collection = entity.kind.collection();
                let map = match series_tags_cache {
                    Some(map) => map,
                    None => {
                        let loaded =
                            crate::runtime::load_timeseries_series_tags_map(store, collection)?;
                        series_tags_cache.insert(loaded)
                    }
                };
                point.tags = map
                    .get(&id)
                    .cloned()
                    .or_else(|| {
                        crate::runtime::resolve_timeseries_series_tags(store, collection, id)
                    })
                    .ok_or_else(|| {
                        RedDBError::Internal(format!("missing series {id} for {collection}"))
                    })?;
            }
        }
    }
    Ok(())
}

fn snapshot_entity(
    entity: &crate::storage::UnifiedEntity,
    format_version: u32,
) -> (String, Vec<u8>) {
    let (kind, version) = match &entity.data {
        crate::storage::EntityData::TimeSeries(point)
            if point.tags.contains_key("__reddb_kind") =>
        {
            (RANGE_METRICS_KIND, RANGE_METRICS_FORMAT)
        }
        crate::storage::EntityData::TimeSeries(_) => ("timeseries", format_version),
        crate::storage::EntityData::QueueMessage(_) => ("queue_message", format_version),
        _ => ("row", format_version),
    };
    (
        kind.to_string(),
        UnifiedStore::serialize_entity(entity, version),
    )
}

// A remote_write request has exactly one authenticated tenant and namespace.
// Keep that batch on one range, including during backfill, split and failover.
fn metrics_shard_key(tenant: &str, namespace: &str) -> Vec<u8> {
    format!("{}:{tenant}{namespace}", tenant.len()).into_bytes()
}

// Internal placement selector, distinct from a relational column named "body".
// An anonymous document must keep the same slot even if its payload is edited
// or the storage codec changes. Its physical entity ID is allocated after routing.
const DOCUMENT_SHARD_COLUMN: &str = "__reddb_document_id";

fn native_document_key(value: &Value) -> Vec<u8> {
    if let crate::json::Value::Object(fields) = value.to_json() {
        if let Some(id) = fields.get("id") {
            return id.to_string().into_bytes();
        }
    }
    value_to_shard_key_bytes(&Value::Null)
}

fn extract_entity_shard_key_for_collection(
    entity: &crate::storage::UnifiedEntity,
    shard_col: &str,
    time_bucket_ns: Option<u64>,
) -> Option<Vec<u8>> {
    match &entity.data {
        crate::storage::EntityData::Row(row) if shard_col == DOCUMENT_SHARD_COLUMN => {
            row_field_ci(row, "body")
                .or_else(|| row.columns.first())
                .map(native_document_key)
        }
        crate::storage::EntityData::Row(row) => {
            if let Some(named) = &row.named {
                if let Some(val) = named
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(shard_col))
                    .map(|(_, v)| v)
                {
                    return Some(value_to_shard_key_bytes_bucketed(val, time_bucket_ns));
                }
            }
            if let Some(schema) = &row.schema {
                if let Some(idx) = schema
                    .iter()
                    .position(|n| n.eq_ignore_ascii_case(shard_col))
                {
                    if let Some(val) = row.columns.get(idx) {
                        return Some(value_to_shard_key_bytes_bucketed(val, time_bucket_ns));
                    }
                }
            }
            row.columns
                .first()
                .map(|v| value_to_shard_key_bytes_bucketed(v, time_bucket_ns))
        }
        crate::storage::EntityData::TimeSeries(point)
            if point.tags.contains_key("__reddb_kind") =>
        {
            match (point.tags.get("__tenant_id"), point.tags.get("__namespace")) {
                (Some(tenant), Some(namespace)) => Some(metrics_shard_key(tenant, namespace)),
                _ => Some(entity.id.raw().to_be_bytes().to_vec()),
            }
        }
        crate::storage::EntityData::TimeSeries(point) => {
            if shard_col.eq_ignore_ascii_case("metric") {
                return Some(point.metric.as_bytes().to_vec());
            }
            point
                .fields
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(shard_col))
                .map(|(_, value)| value_to_shard_key_bytes_bucketed(value, time_bucket_ns))
                .or_else(|| Some(entity.id.raw().to_be_bytes().to_vec()))
        }
        crate::storage::EntityData::Node(_) | crate::storage::EntityData::Edge(_)
            if shard_col == "label" =>
        {
            Some(entity.kind.collection().as_bytes().to_vec())
        }
        crate::storage::EntityData::QueueMessage(_) => {
            Some(entity.kind.collection().as_bytes().to_vec())
        }
        crate::storage::EntityData::Vector(vector) if shard_col == "content" => Some(
            vector
                .content
                .as_deref()
                .map(|s| s.as_bytes().to_vec())
                .unwrap_or_else(|| value_to_shard_key_bytes(&Value::Null)),
        ),
        crate::storage::EntityData::Node(node) => node
            .properties
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(shard_col))
            .map(|(_, v)| value_to_shard_key_bytes_bucketed(v, time_bucket_ns))
            .or_else(|| Some(entity.id.raw().to_be_bytes().to_vec())),
        _ => Some(entity.id.raw().to_be_bytes().to_vec()),
    }
}

fn value_to_shard_key_bytes_bucketed(value: &Value, time_bucket_ns: Option<u64>) -> Vec<u8> {
    if let Some(interval) = time_bucket_ns.filter(|&v| v > 0) {
        if let Some(ts_ns) = value_as_u64_ns(value) {
            let bucket_start = (ts_ns / interval) * interval;
            return bucket_start.to_string().into_bytes();
        }
    }
    value_to_shard_key_bytes(value)
}

fn wire_value_to_shard_key_bytes(value: &WireValue, time_bucket_ns: Option<u64>) -> Vec<u8> {
    if let Some(interval) = time_bucket_ns.filter(|&v| v > 0) {
        match value {
            WireValue::I64(n) if *n >= 0 => {
                let bucket_start = ((*n as u64) / interval) * interval;
                return bucket_start.to_string().into_bytes();
            }
            WireValue::U64(n) | WireValue::Timestamp(n) => {
                let bucket_start = (*n / interval) * interval;
                return bucket_start.to_string().into_bytes();
            }
            _ => {}
        }
    }
    match value {
        WireValue::I64(i) => i.to_string().into_bytes(),
        WireValue::U64(u) | WireValue::Timestamp(u) => u.to_string().into_bytes(),
        WireValue::F64(f) => f.to_string().into_bytes(),
        WireValue::Text(s) => s.as_bytes().to_vec(),
        WireValue::Bool(b) => {
            if *b {
                b"true".to_vec()
            } else {
                b"false".to_vec()
            }
        }
        WireValue::Bytes(b) => b.clone(),
        WireValue::Null => b"Null".to_vec(),
    }
}

/// Deterministic canonical byte encoding of a shard-key [`Value`] so SQL,
/// KV, and smart clients all hash the same key into the exact same slot (`0..16_384`).
pub fn value_to_shard_key_bytes(value: &Value) -> Vec<u8> {
    match value {
        Value::Integer(i) | Value::BigInt(i) | Value::Duration(i) => i.to_string().into_bytes(),
        Value::UnsignedInteger(u) => u.to_string().into_bytes(),
        Value::Float(f) => f.to_string().into_bytes(),
        Value::Text(s) => s.as_bytes().to_vec(),
        Value::Boolean(b) => {
            if *b {
                b"true".to_vec()
            } else {
                b"false".to_vec()
            }
        }
        Value::Blob(b) => b.clone(),
        Value::Uuid(u) => u.to_vec(),
        Value::DecimalText(s) => s.as_bytes().to_vec(),
        Value::Timestamp(t) | Value::TimestampMs(t) => t.to_string().into_bytes(),
        Value::Date(d) => d.to_string().into_bytes(),
        Value::Port(p) => p.to_string().into_bytes(),
        other => format!("{other:?}").into_bytes(),
    }
}

/// Compute the 16,384 hash slot for a string shard key.
pub fn slot_for_key(key: &str) -> HashSlot {
    hash_shard_key_to_slot(key.as_bytes())
}

// ---------------------------------------------------------------------------
// Wire encoding helpers for ForwardQuery & sub-batch SQL
// ---------------------------------------------------------------------------

fn build_sub_insert_sql(
    table: &str,
    entity_type: InsertEntityType,
    columns: &[String],
    rows: &[Vec<Value>],
    indices: &[usize],
) -> String {
    let mut sql = String::with_capacity(64 + indices.len() * 48);
    sql.push_str("INSERT INTO ");
    sql.push_str(&reddb_rql::renderer::render_identifier(table));
    sql.push_str(match entity_type {
        InsertEntityType::Row => "",
        InsertEntityType::Node => " NODE",
        InsertEntityType::Edge => " EDGE",
        InsertEntityType::Vector => " VECTOR",
        InsertEntityType::Document => " DOCUMENT",
        InsertEntityType::Kv => " KV",
    });
    // The parser synthesizes "body" for DOCUMENT but rejects an explicit list.
    if entity_type != InsertEntityType::Document && !columns.is_empty() {
        sql.push_str(" (");
        for (i, c) in columns.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&reddb_rql::renderer::render_identifier(c));
        }
        sql.push(')');
    }
    sql.push_str(" VALUES ");
    for (ri, &row_idx) in indices.iter().enumerate() {
        if ri > 0 {
            sql.push_str(", ");
        }
        sql.push('(');
        for (ci, val) in rows[row_idx].iter().enumerate() {
            if ci > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&format_sql_literal(val));
        }
        sql.push(')');
    }
    sql
}

fn format_sql_literal(val: &Value) -> String {
    match val {
        Value::Null => "NULL".to_string(),
        Value::Boolean(b) => {
            if *b {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        Value::Integer(i) | Value::BigInt(i) | Value::Duration(i) => i.to_string(),
        Value::UnsignedInteger(u) => u.to_string(),
        Value::Float(_) => reddb_rql::renderer::render_value_sql(val),
        Value::Json(bytes) if serde_json::from_slice::<serde::de::IgnoredAny>(bytes).is_ok() => {
            reddb_rql::renderer::render_value_sql(val)
        }
        Value::Array(items) => {
            let values: Vec<_> = items.iter().map(format_sql_literal).collect();
            format!("[{}]", values.join(", "))
        }
        Value::Vector(items) => {
            let values: Vec<_> = items.iter().map(f32::to_string).collect();
            format!("[{}]", values.join(", "))
        }
        Value::Text(s) if s.contains('\\') => {
            format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
        }
        Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
        Value::DecimalText(s) => s.clone(),
        Value::Timestamp(t) | Value::TimestampMs(t) => t.to_string(),
        other => format!("'{}'", format!("{other:?}").replace('\'', "''")),
    }
}

fn encode_values_json(params: &[Value]) -> RedDBResult<Vec<u8>> {
    if params.is_empty() {
        return Ok(Vec::new());
    }
    let arr = params
        .iter()
        .map(value_to_serde_json)
        .collect::<RedDBResult<Vec<_>>>()?;
    serde_json::to_vec(&arr).map_err(|e| RedDBError::Query(e.to_string()))
}

fn decode_values_json(bytes: &[u8]) -> serde_json::Result<Vec<Value>> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let arr = serde_json::from_slice::<Vec<serde_json::Value>>(bytes)?;
    Ok(arr.into_iter().map(serde_json_to_value).collect())
}

fn value_to_serde_json(val: &Value) -> RedDBResult<serde_json::Value> {
    Ok(match val {
        Value::Null => serde_json::Value::Null,
        Value::Boolean(b) => serde_json::Value::Bool(*b),
        Value::Integer(i) | Value::BigInt(i) | Value::Duration(i) => {
            serde_json::Value::Number((*i).into())
        }
        Value::UnsignedInteger(u) => serde_json::Value::Number((*u).into()),
        Value::Float(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::Text(s) => serde_json::Value::String(s.to_string()),
        Value::DecimalText(s) => serde_json::Value::String(s.clone()),
        Value::Timestamp(t) | Value::TimestampMs(t) => serde_json::Value::Number((*t).into()),
        Value::Date(d) => serde_json::Value::Number((*d).into()),
        Value::Port(p) => serde_json::Value::Number((*p).into()),
        Value::Array(items) => serde_json::Value::Array(
            items
                .iter()
                .map(value_to_serde_json)
                .collect::<RedDBResult<_>>()?,
        ),
        Value::Json(_) | Value::Vector(_) => serde_json::from_str(&val.to_json().to_string())
            .map_err(|e| RedDBError::Query(e.to_string()))?,
        other => serde_json::Value::String(format!("{other:?}")),
    })
}

fn serde_json_to_value(val: serde_json::Value) -> Value {
    match val {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Boolean(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Integer(i)
            } else if let Some(u) = n.as_u64() {
                Value::UnsignedInteger(u)
            } else if let Some(f) = n.as_f64() {
                Value::Float(f)
            } else {
                Value::Null
            }
        }
        serde_json::Value::String(s) => Value::text(s),
        serde_json::Value::Array(items) => {
            Value::Array(items.into_iter().map(serde_json_to_value).collect())
        }
        serde_json::Value::Object(map) => {
            Value::Json(serde_json::to_vec(&serde_json::Value::Object(map)).unwrap_or_default())
        }
    }
}

// The ingress wraps a forwarded error in Query. Preserve the exact availability
// signal used by the HTTP handler without changing the wire format.
fn forward_error(err: &RedDBError) -> String {
    match err {
        RedDBError::ReadOnly(msg) if msg == CLUSTER_NOT_READY => msg.clone(),
        RedDBError::Query(msg)
            if matches!(
                msg.as_str(),
                MIRROR_QUORUM_UNAVAILABLE
                    | FORWARD_UNCERTAIN
                    | OWNER_UNAVAILABLE
                    | SCATTER_UNAVAILABLE
            ) =>
        {
            msg.clone()
        }
        RedDBError::CommitUncertain { .. } => FORWARD_UNCERTAIN.into(),
        _ => err.to_string(),
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ForwardRows {
    columns: Vec<String>,
    rows: Vec<serde_json::Map<String, serde_json::Value>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    unsigned: Vec<(usize, String)>,
}

fn encode_runtime_result_to_forward_reply(
    res: RuntimeQueryResult,
) -> RedDBResult<ClusterForwardReply> {
    let mut rows_out = Vec::with_capacity(res.result.records.len());
    let mut unsigned = Vec::new();
    for rec in &res.result.records {
        let mut obj = serde_json::Map::new();
        for (k, v) in rec.iter_fields() {
            // Positive JSON numbers alone cannot distinguish i64 from u64.
            if matches!(v, Value::UnsignedInteger(_)) {
                unsigned.push((rows_out.len(), k.to_string()));
            }
            obj.insert(k.to_string(), value_to_serde_json(v)?);
        }
        rows_out.push(obj);
    }
    let envelope = ForwardRows {
        columns: res.result.columns,
        rows: rows_out,
        unsigned,
    };
    Ok(ClusterForwardReply {
        ok: true,
        statement_type: res.statement_type.to_string(),
        affected: res.affected_rows,
        rows_json: serde_json::to_vec(&envelope).map_err(|e| RedDBError::Query(e.to_string()))?,
        bookmark: res.bookmark.unwrap_or_default(),
        error: String::new(),
        moved_json: Vec::new(),
        served_ranges: Vec::new(),
    })
}

fn decode_forward_reply_to_runtime_result(
    sql: &str,
    reply: ClusterForwardReply,
) -> RedDBResult<RuntimeQueryResult> {
    let stmt_type: &'static str = match reply.statement_type.as_str() {
        "select" => "select",
        "insert" => "insert",
        "update" => "update",
        "delete" => "delete",
        "create" => "create",
        "drop" => "drop",
        "alter" => "alter",
        _ => "select",
    };

    let mut unified = UnifiedResult::empty();
    {
        let env: ForwardRows = serde_json::from_slice(&reply.rows_json)
            .map_err(|_| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?;
        unified.columns = env.columns;
        for row in env.rows {
            let mut record = UnifiedRecord::new();
            for (key, value) in row {
                record.set(key.as_str(), serde_json_to_value(value));
            }
            unified.push(record);
        }
        for (index, key) in env.unsigned {
            let Some(record) = unified.records.get_mut(index) else {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            };
            match record.get(&key) {
                Some(Value::Integer(n)) if *n >= 0 => {
                    let value = Value::UnsignedInteger(*n as u64);
                    record.set(key.as_str(), value);
                }
                Some(Value::UnsignedInteger(_)) => {}
                _ => return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into())),
            }
        }
    }

    Ok(RuntimeQueryResult {
        query: sql.to_string(),
        mode: QueryMode::Sql,
        statement: stmt_type,
        engine: "cluster",
        result: unified,
        affected_rows: reply.affected,
        statement_type: stmt_type,
        bookmark: (!reply.bookmark.is_empty()).then_some(reply.bookmark),
        notice: None,
    })
}

fn build_count_star_result_with_name(
    sql: &str,
    column_name: &str,
    count: u64,
) -> RuntimeQueryResult {
    let mut unified = UnifiedResult::with_columns(vec![column_name.to_string()]);
    let mut rec = UnifiedRecord::new();
    rec.set(column_name, Value::Integer(count as i64));
    unified.push(rec);
    RuntimeQueryResult {
        query: sql.to_string(),
        mode: QueryMode::Sql,
        statement: "select",
        engine: "cluster",
        result: unified,
        affected_rows: 0,
        statement_type: "select",
        bookmark: None,
        notice: None,
    }
}

#[cfg(test)]
fn build_count_star_result(sql: &str, count: u64) -> RuntimeQueryResult {
    build_count_star_result_with_name(sql, "count", count)
}

fn evict_range_if_unowned_impl(
    runtime: &RedDBRuntime,
    catalog: &RwLock<ShardOwnershipCatalog>,
    local_identity: &NodeIdentity,
    wire: &WireRangeOwnership,
    shard_col: &str,
    time_bucket: Option<u64>,
    counter: &AtomicU64,
) -> usize {
    let collection = wire.collection.as_str();
    let Ok(coll_id) = CollectionId::new(collection) else {
        return 0;
    };
    let db = runtime.db();
    let store = db.store();
    let Some(coll) = store.get_collection(collection) else {
        return 0;
    };

    // Keep the placement stable through deletion. A worker queued before a
    // rejoin must not delete the new holder's rows after its scan.
    let cat = catalog.read();
    let Some(range) = cat.range(&coll_id, RangeId::new(wire.range_id)) else {
        return 0;
    };
    if range.role_of(local_identity) != RangeRole::NoCopy
        || WireRangeOwnership::from_range(range) != *wire
    {
        return 0;
    }
    // A crash can erase the in-memory mirror between a successful snapshot
    // and publication of its membership. Keep that durable image outside
    // placement until the vacancy is filled. A cursor never grants authority.
    if range.hot_mirror_replicas().len() + 1 < range.placement().replication_factor() {
        match store.range_cursor(collection, wire.range_id) {
            Ok(Some(cursor)) if cursor.epoch >= wire.ownership_epoch => {
                tracing::info!(target: "reddb::cluster", %collection, range_id = wire.range_id,
                    ?cursor, "skipped eviction of a staged mirror before admission");
                return 0;
            }
            Err(error) => {
                tracing::warn!(target: "reddb::cluster", %collection, range_id = wire.range_id,
                    %error, "cannot verify mirror position before eviction");
                return 0;
            }
            _ => {}
        }
    }
    let to_delete: Vec<EntityId> = {
        let mut ids = Vec::new();
        let scan = coll.try_scan_for_each(None, usize::MAX, |entity| {
            if let Some(ent_key) =
                extract_entity_shard_key_for_collection(entity, shard_col, time_bucket)
            {
                let slot = hash_shard_key_to_slot(&ent_key).value();
                if (wire.slot_start..wire.slot_end).contains(&slot) {
                    let is_no_copy = cat
                        .route_shard_key(&coll_id, &ent_key)
                        .is_some_and(|r| r.role_of(local_identity) == RangeRole::NoCopy);
                    if is_no_copy {
                        ids.push(entity.id);
                    }
                }
            }
            true
        });
        if let Err(error) = scan {
            tracing::warn!(%collection, %error, "failed to scan unowned range");
            return 0;
        }
        ids
    };

    if to_delete.is_empty() {
        return 0;
    }
    let _guard = LocalExecGuard::enter();
    // As in `evict_range_slot_rows`, the positions go before the rows.
    if store
        .stage_range_cursor(collection, wire.range_id, None)
        .is_err()
    {
        return 0;
    }
    match store.delete_batch(collection, &to_delete) {
        Ok(deleted) => {
            let n = deleted.len();
            counter.fetch_add(n as u64, Ordering::Relaxed);
            tracing::info!(target: "reddb::cluster", %collection, range_id = wire.range_id,
                epoch = wire.ownership_epoch, version = wire.catalog_version,
                owner = %wire.owner_id, rows = n, "evicted unowned range rows");
            n
        }
        Err(error) => {
            tracing::warn!(target: "reddb::cluster", %collection, range_id = wire.range_id,
                %error, "failed to evict unowned range rows");
            0
        }
    }
}

fn checked_count_star(res: &RuntimeQueryResult) -> RedDBResult<u64> {
    extract_count_star(res).ok_or_else(|| RedDBError::Query(SCATTER_UNAVAILABLE.into()))
}

fn extract_count_star(res: &RuntimeQueryResult) -> Option<u64> {
    let [row] = res.result.records.as_slice() else {
        return None;
    };
    let mut fields = row.iter_fields();
    let (_, value) = fields.next()?;
    if fields.next().is_some() {
        return None;
    }
    match value {
        Value::Integer(i) | Value::BigInt(i) if *i >= 0 => Some(*i as u64),
        Value::UnsignedInteger(u) if *u <= i64::MAX as u64 => Some(*u),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Distributed two-phase partial-state aggregations (`SUM`, `AVG`, `MIN`,
// `MAX`, `COUNT`, `APPROX_COUNT_DISTINCT`, `APPROX_PERCENTILE`, `APPROX_TOP_K`,
// `HLL_STATE`, `HLL_MERGE`, `TDIGEST_STATE`, `TDIGEST_MERGE`, `GROUP BY`,
// `ORDER BY`, `OFFSET`, `LIMIT`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DistAggKind {
    CountStar,
    CountCol,
    /// `COUNT(NULL)` — always evaluates to `0`, never misclassified as `COUNT(*)`.
    CountNull,
    /// `COUNT(<non-null literal>)` — counts every matching row without being `COUNT(*)`.
    CountNonNullLit,
    Sum,
    Avg,
    Min,
    Max,
    ApproxCountDistinct,
    HllState,
    HllMerge,
    /// Quantile in `[0.0, 1.0]` stored as `f64::to_bits()`.
    ApproxPercentile(u64),
    TDigestState,
    TDigestMerge,
    ApproxTopK(usize),
}

impl DistAggKind {
    fn contract_tag(self) -> String {
        match self {
            Self::CountStar => "count_star".to_string(),
            Self::CountCol => "count_col".to_string(),
            Self::CountNull => "count_null".to_string(),
            Self::CountNonNullLit => "count_non_null_lit".to_string(),
            Self::Sum => "sum".to_string(),
            Self::Avg => "avg".to_string(),
            Self::Min => "min".to_string(),
            Self::Max => "max".to_string(),
            Self::ApproxCountDistinct => "approx_cd".to_string(),
            Self::HllState => "hll_state".to_string(),
            Self::HllMerge => "hll_merge".to_string(),
            Self::ApproxPercentile(bits) => format!("approx_pct:{bits:016x}"),
            Self::TDigestState => "td_state".to_string(),
            Self::TDigestMerge => "td_merge".to_string(),
            Self::ApproxTopK(k) => format!("approx_topk:{k}"),
        }
    }
}

#[derive(Debug, Clone)]
enum DistAggItem {
    GroupKey {
        group_idx: usize,
        source_col: String,
        output_name: String,
    },
    Agg {
        kind: DistAggKind,
        arg_col: Option<String>,
        output_name: String,
    },
}

impl DistAggItem {
    fn output_name(&self) -> &str {
        match self {
            Self::GroupKey { output_name, .. } | Self::Agg { output_name, .. } => output_name,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ResolvedAggOrderBy {
    item_idx: usize,
    ascending: bool,
    nulls_first: bool,
}

#[derive(Debug, Clone)]
struct DistributedAggSpec {
    group_cols: Vec<String>,
    items: Vec<DistAggItem>,
    resolved_order_by: Vec<ResolvedAggOrderBy>,
    limit: Option<u64>,
    offset: Option<u64>,
}

impl DistributedAggSpec {
    fn init_states(&self) -> Vec<PartialAggState> {
        self.items
            .iter()
            .map(|_| PartialAggState::default())
            .collect()
    }

    fn partial_wire_columns(&self) -> Vec<String> {
        let mut cols = Vec::with_capacity(self.group_cols.len() + self.items.len() * 2);
        for gi in 0..self.group_cols.len() {
            cols.push(format!("__g_{gi}"));
        }
        for (ii, item) in self.items.iter().enumerate() {
            let DistAggItem::Agg { kind, .. } = item else {
                continue;
            };
            match kind {
                DistAggKind::CountStar
                | DistAggKind::CountCol
                | DistAggKind::CountNull
                | DistAggKind::CountNonNullLit => {
                    cols.push(format!("__c_{ii}"));
                }
                DistAggKind::Sum => {
                    cols.push(format!("__c_{ii}"));
                    cols.push(format!("__s_{ii}"));
                    cols.push(format!("__si_{ii}"));
                    cols.push(format!("__sint_{ii}"));
                }
                DistAggKind::Avg => {
                    cols.push(format!("__c_{ii}"));
                    cols.push(format!("__s_{ii}"));
                }
                DistAggKind::Min | DistAggKind::Max => {
                    cols.push(format!("__m_{ii}"));
                }
                DistAggKind::ApproxCountDistinct
                | DistAggKind::HllState
                | DistAggKind::HllMerge => {
                    cols.push(format!("__hll_{ii}"));
                }
                DistAggKind::ApproxPercentile(_)
                | DistAggKind::TDigestState
                | DistAggKind::TDigestMerge => {
                    cols.push(format!("__td_{ii}"));
                }
                DistAggKind::ApproxTopK(_) => {
                    cols.push(format!("__tk_{ii}"));
                }
            }
        }
        cols
    }

    /// Canonical wire contract signature covering schema, aliases, resolved
    /// `ORDER BY` slots, and pagination so mismatched partial legs fail closed.
    fn partial_contract_tag(&self) -> String {
        use std::fmt::Write;
        let mut out = String::from("dist_agg_v1|g=");
        for (idx, col) in self.group_cols.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let _ = write!(out, "{}:{}", col.len(), col.to_ascii_lowercase());
        }
        out.push_str("|i=");
        for (idx, item) in self.items.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            match item {
                DistAggItem::GroupKey {
                    group_idx,
                    source_col,
                    output_name,
                } => {
                    let _ = write!(
                        out,
                        "G:{group_idx}:{}:{}->{}:{}",
                        source_col.len(),
                        source_col.to_ascii_lowercase(),
                        output_name.len(),
                        output_name
                    );
                }
                DistAggItem::Agg {
                    kind,
                    arg_col,
                    output_name,
                } => {
                    let arg = arg_col.as_deref().unwrap_or("");
                    let _ = write!(
                        out,
                        "A:{}:{}:{}->{}:{}",
                        kind.contract_tag(),
                        arg.len(),
                        arg.to_ascii_lowercase(),
                        output_name.len(),
                        output_name
                    );
                }
            }
        }
        out.push_str("|o=");
        for (idx, ord) in self.resolved_order_by.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{}:{}:{}",
                ord.item_idx,
                if ord.ascending { 'a' } else { 'd' },
                if ord.nulls_first { 'f' } else { 'l' }
            );
        }
        let _ = write!(out, "|l={:?}|off={:?}", self.limit, self.offset);
        out
    }
}

enum DistributedAggPlan {
    /// Not an aggregate/grouped query; use standard row scatter-gather.
    NotAggregate,
    /// Supported two-phase partial-state distributed aggregation.
    Supported(DistributedAggSpec),
    /// Aggregate/grouped query shape not supported across distributed ranges;
    /// must fail closed with an explicit error.
    Unsupported(String),
}

#[derive(Debug, Clone, PartialEq)]
enum OrdGroupValue {
    Null,
    Bool(bool),
    Int(i64),
    FloatBits(u64),
    Text(String),
}

impl Eq for OrdGroupValue {}

impl Ord for OrdGroupValue {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        fn rank(v: &OrdGroupValue) -> u8 {
            match v {
                OrdGroupValue::Null => 0,
                OrdGroupValue::Bool(_) => 1,
                OrdGroupValue::Int(_) => 2,
                OrdGroupValue::FloatBits(_) => 3,
                OrdGroupValue::Text(_) => 4,
            }
        }
        rank(self)
            .cmp(&rank(other))
            .then_with(|| match (self, other) {
                (OrdGroupValue::Null, OrdGroupValue::Null) => std::cmp::Ordering::Equal,
                (OrdGroupValue::Bool(a), OrdGroupValue::Bool(b)) => a.cmp(b),
                (OrdGroupValue::Int(a), OrdGroupValue::Int(b)) => a.cmp(b),
                (OrdGroupValue::FloatBits(a), OrdGroupValue::FloatBits(b)) => {
                    f64::from_bits(*a).total_cmp(&f64::from_bits(*b))
                }
                (OrdGroupValue::Text(a), OrdGroupValue::Text(b)) => a.cmp(b),
                _ => std::cmp::Ordering::Equal,
            })
    }
}

impl PartialOrd for OrdGroupValue {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl OrdGroupValue {
    fn from_value(v: Value) -> Self {
        match v {
            Value::Null => Self::Null,
            Value::Boolean(b) => Self::Bool(b),
            Value::Integer(i) | Value::BigInt(i) | Value::Timestamp(i) => Self::Int(i),
            Value::UnsignedInteger(u) => Self::Int(u as i64),
            Value::Float(f) => Self::FloatBits(f.to_bits()),
            Value::Text(s) => Self::Text(s.to_string()),
            other => Self::Text(format!("{other:?}")),
        }
    }

    fn to_value(&self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Bool(b) => Value::Boolean(*b),
            Self::Int(i) => Value::Integer(*i),
            Self::FloatBits(bits) => Value::Float(f64::from_bits(*bits)),
            Self::Text(s) => Value::text(s.clone()),
        }
    }
}

#[derive(Debug, Clone)]
struct PartialAggState {
    count: u64,
    sum_f64: f64,
    sum_i64: i64,
    all_int: bool,
    extrema: Option<Value>,
    hll: Option<reddb_engine::query::runtime::sketches::HyperLogLog>,
    tdigest: Option<reddb_engine::query::runtime::sketches::TDigest>,
    top_k: Option<reddb_engine::query::runtime::sketches::SpaceSavingTopK>,
}

impl Default for PartialAggState {
    fn default() -> Self {
        Self {
            count: 0,
            sum_f64: 0.0,
            sum_i64: 0,
            all_int: true,
            extrema: None,
            hll: None,
            tdigest: None,
            top_k: None,
        }
    }
}

fn approx_hll_value_key(value: &Value) -> String {
    use std::fmt::Write;
    let mut buf = String::with_capacity(32);
    match value {
        Value::Null => buf.push_str("null"),
        Value::Boolean(v) => {
            buf.push_str("b:");
            let _ = write!(buf, "{v}");
        }
        Value::Integer(v) | Value::BigInt(v) => {
            buf.push_str("i:");
            let _ = write!(buf, "{v}");
        }
        Value::UnsignedInteger(v) => {
            buf.push_str("u:");
            let _ = write!(buf, "{v}");
        }
        Value::Float(v) => {
            buf.push_str("f:");
            let _ = write!(buf, "{:016x}", v.to_bits());
        }
        Value::Text(v) => {
            buf.push_str("t:");
            buf.push_str(v);
        }
        other => {
            buf.push_str("o:");
            buf.push_str(&other.display_string());
        }
    }
    buf
}

fn value_as_finite_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Integer(i) | Value::BigInt(i) => Some(*i as f64),
        Value::UnsignedInteger(u) => Some(*u as f64),
        Value::Float(f) if f.is_finite() => Some(*f),
        _ => None,
    }
}

fn decode_blob_from_value(value: &Value) -> Option<Vec<u8>> {
    match value {
        Value::Blob(bytes) => Some(bytes.clone()),
        Value::Text(encoded) => {
            reddb_types::encoding::base64::Base64::Standard.decode(encoded.as_ref())
        }
        _ => None,
    }
}

impl PartialAggState {
    fn accumulate(&mut self, kind: DistAggKind, val: Option<&Value>) {
        use reddb_engine::query::runtime::sketches::{HyperLogLog, SpaceSavingTopK, TDigest};

        match kind {
            DistAggKind::CountStar | DistAggKind::CountNonNullLit => {
                self.count = self.count.saturating_add(1);
            }
            DistAggKind::CountNull => {}
            DistAggKind::CountCol => {
                if let Some(v) = val {
                    if !matches!(v, Value::Null) {
                        self.count = self.count.saturating_add(1);
                    }
                }
            }
            DistAggKind::Sum | DistAggKind::Avg => {
                let Some(v) = val else {
                    return;
                };
                match v {
                    Value::Integer(i) | Value::BigInt(i) => {
                        self.count = self.count.saturating_add(1);
                        self.sum_f64 += *i as f64;
                        if self.all_int {
                            if let Some(next) = self.sum_i64.checked_add(*i) {
                                self.sum_i64 = next;
                            } else {
                                self.all_int = false;
                            }
                        }
                    }
                    Value::UnsignedInteger(u) => {
                        self.count = self.count.saturating_add(1);
                        self.sum_f64 += *u as f64;
                        if self.all_int {
                            if let Ok(i) = i64::try_from(*u) {
                                if let Some(next) = self.sum_i64.checked_add(i) {
                                    self.sum_i64 = next;
                                } else {
                                    self.all_int = false;
                                }
                            } else {
                                self.all_int = false;
                            }
                        }
                    }
                    Value::Float(f) if f.is_finite() => {
                        self.count = self.count.saturating_add(1);
                        self.sum_f64 += *f;
                        self.all_int = false;
                    }
                    _ => {}
                }
            }
            DistAggKind::Min => {
                let Some(v) = val else {
                    return;
                };
                if matches!(v, Value::Null) {
                    return;
                }
                match &self.extrema {
                    None => self.extrema = Some(v.clone()),
                    Some(cur) if compare_values_for_sort(v, cur) == std::cmp::Ordering::Less => {
                        self.extrema = Some(v.clone());
                    }
                    _ => {}
                }
            }
            DistAggKind::Max => {
                let Some(v) = val else {
                    return;
                };
                if matches!(v, Value::Null) {
                    return;
                }
                match &self.extrema {
                    None => self.extrema = Some(v.clone()),
                    Some(cur) if compare_values_for_sort(v, cur) == std::cmp::Ordering::Greater => {
                        self.extrema = Some(v.clone());
                    }
                    _ => {}
                }
            }
            DistAggKind::ApproxCountDistinct | DistAggKind::HllState => {
                let Some(v) = val else {
                    return;
                };
                if !matches!(v, Value::Null) {
                    let key = approx_hll_value_key(v);
                    self.hll
                        .get_or_insert_with(HyperLogLog::new)
                        .add(key.as_bytes());
                }
            }
            DistAggKind::HllMerge => {
                let Some(v) = val else {
                    return;
                };
                if let Some(bytes) = decode_blob_from_value(v) {
                    if let Some(incoming) = HyperLogLog::from_bytes(bytes) {
                        match &mut self.hll {
                            Some(existing) => existing.merge(&incoming),
                            None => self.hll = Some(incoming),
                        }
                    }
                }
            }
            DistAggKind::ApproxPercentile(_) | DistAggKind::TDigestState => {
                let Some(n) = val.and_then(value_as_finite_f64) else {
                    return;
                };
                self.tdigest.get_or_insert_with(TDigest::new).add(n);
            }
            DistAggKind::TDigestMerge => {
                let Some(v) = val else {
                    return;
                };
                if let Some(bytes) = decode_blob_from_value(v) {
                    if let Some(incoming) = TDigest::from_bytes(&bytes) {
                        match &mut self.tdigest {
                            Some(existing) => existing.merge(&incoming),
                            None => self.tdigest = Some(incoming),
                        }
                    }
                }
            }
            DistAggKind::ApproxTopK(_) => {
                let Some(v) = val else {
                    return;
                };
                if !matches!(v, Value::Null) {
                    let text = match v {
                        Value::Text(s) => s.to_string(),
                        other => other.display_string(),
                    };
                    self.top_k
                        .get_or_insert_with(SpaceSavingTopK::new)
                        .add(text, 1);
                }
            }
        }
    }

    fn merge(&mut self, kind: DistAggKind, other: &PartialAggState) {
        match kind {
            DistAggKind::CountStar
            | DistAggKind::CountCol
            | DistAggKind::CountNull
            | DistAggKind::CountNonNullLit => {
                self.count = self.count.saturating_add(other.count);
            }
            DistAggKind::Sum | DistAggKind::Avg => {
                if other.count == 0 {
                    return;
                }
                self.count = self.count.saturating_add(other.count);
                self.sum_f64 += other.sum_f64;
                if self.all_int && other.all_int {
                    if let Some(next) = self.sum_i64.checked_add(other.sum_i64) {
                        self.sum_i64 = next;
                    } else {
                        self.all_int = false;
                    }
                } else {
                    self.all_int = false;
                }
            }
            DistAggKind::Min => {
                if let Some(v) = &other.extrema {
                    self.accumulate(DistAggKind::Min, Some(v));
                }
            }
            DistAggKind::Max => {
                if let Some(v) = &other.extrema {
                    self.accumulate(DistAggKind::Max, Some(v));
                }
            }
            DistAggKind::ApproxCountDistinct | DistAggKind::HllState | DistAggKind::HllMerge => {
                if let Some(incoming) = &other.hll {
                    match &mut self.hll {
                        Some(existing) => existing.merge(incoming),
                        None => self.hll = Some(incoming.clone()),
                    }
                }
            }
            DistAggKind::ApproxPercentile(_)
            | DistAggKind::TDigestState
            | DistAggKind::TDigestMerge => {
                if let Some(incoming) = &other.tdigest {
                    match &mut self.tdigest {
                        Some(existing) => existing.merge(incoming),
                        None => self.tdigest = Some(incoming.clone()),
                    }
                }
            }
            DistAggKind::ApproxTopK(_) => {
                if let Some(incoming) = &other.top_k {
                    match &mut self.top_k {
                        Some(existing) => existing.merge(incoming),
                        None => self.top_k = Some(incoming.clone()),
                    }
                }
            }
        }
    }

    fn finalize(&self, kind: DistAggKind) -> Value {
        match kind {
            DistAggKind::CountStar
            | DistAggKind::CountCol
            | DistAggKind::CountNull
            | DistAggKind::CountNonNullLit => Value::Integer(self.count as i64),
            DistAggKind::Sum => {
                if self.count == 0 {
                    Value::Null
                } else if self.all_int {
                    Value::Integer(self.sum_i64)
                } else {
                    Value::Float(self.sum_f64)
                }
            }
            DistAggKind::Avg => {
                if self.count == 0 {
                    Value::Null
                } else {
                    Value::Float(self.sum_f64 / (self.count as f64))
                }
            }
            DistAggKind::Min | DistAggKind::Max => self.extrema.clone().unwrap_or(Value::Null),
            DistAggKind::ApproxCountDistinct => {
                Value::Integer(self.hll.as_ref().map(|hll| hll.count()).unwrap_or(0) as i64)
            }
            DistAggKind::HllState | DistAggKind::HllMerge => match self.hll.as_ref() {
                Some(hll) => Value::Blob(hll.as_bytes().to_vec()),
                None => Value::Null,
            },
            DistAggKind::ApproxPercentile(q_bits) => {
                let q = f64::from_bits(q_bits).clamp(0.0, 1.0);
                self.tdigest
                    .as_ref()
                    .and_then(|td| td.quantile(q))
                    .map(Value::Float)
                    .unwrap_or(Value::Null)
            }
            DistAggKind::TDigestState | DistAggKind::TDigestMerge => match self.tdigest.as_ref() {
                Some(td) if !td.is_empty() => Value::Blob(td.to_bytes()),
                _ => Value::Null,
            },
            DistAggKind::ApproxTopK(k) => match self.top_k.as_ref() {
                Some(sketch) => Value::Array(
                    sketch
                        .top_k(k)
                        .into_iter()
                        .map(|(item, _)| Value::text(item))
                        .collect(),
                ),
                None => Value::Array(Vec::new()),
            },
        }
    }
}

fn field_ref_column_name(field: &reddb_rql::ast::FieldRef) -> Option<String> {
    match field {
        reddb_rql::ast::FieldRef::TableColumn { column, .. } => Some(column.clone()),
        reddb_rql::ast::FieldRef::NodeProperty { property, .. }
        | reddb_rql::ast::FieldRef::EdgeProperty { property, .. } => Some(property.clone()),
        reddb_rql::ast::FieldRef::NodeId { .. } => Some("id".to_string()),
    }
}

fn is_sql_aggregate_fn_name(upper: &str) -> bool {
    matches!(
        upper,
        "COUNT"
            | "AVG"
            | "SUM"
            | "MIN"
            | "MAX"
            | "STDDEV"
            | "VARIANCE"
            | "MEDIAN"
            | "PERCENTILE"
            | "GROUP_CONCAT"
            | "STRING_AGG"
            | "FIRST"
            | "LAST"
            | "ARRAY_AGG"
            | "COUNT_DISTINCT"
            | "SUM_DISTINCT"
            | "APPROX_COUNT_DISTINCT"
            | "APPROX_PERCENTILE"
            | "APPROX_TOP_K"
            | "HLL_STATE"
            | "HLL_MERGE"
            | "TDIGEST_STATE"
            | "TDIGEST_MERGE"
    )
}

fn expr_contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::FunctionCall { name, args, .. } => {
            is_sql_aggregate_fn_name(&name.to_ascii_uppercase())
                || args.iter().any(expr_contains_aggregate)
        }
        Expr::BinaryOp { lhs, rhs, .. } => {
            expr_contains_aggregate(lhs) || expr_contains_aggregate(rhs)
        }
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => {
            expr_contains_aggregate(operand)
        }
        Expr::Cast { inner, .. } => expr_contains_aggregate(inner),
        Expr::Case {
            branches, else_, ..
        } => {
            branches
                .iter()
                .any(|(c, v)| expr_contains_aggregate(c) || expr_contains_aggregate(v))
                || else_.as_deref().is_some_and(expr_contains_aggregate)
        }
        Expr::InList { target, values, .. } => {
            expr_contains_aggregate(target) || values.iter().any(expr_contains_aggregate)
        }
        Expr::Between {
            target, low, high, ..
        } => {
            expr_contains_aggregate(target)
                || expr_contains_aggregate(low)
                || expr_contains_aggregate(high)
        }
        Expr::Literal { .. }
        | Expr::Column { .. }
        | Expr::Parameter { .. }
        | Expr::Subquery { .. }
        | Expr::WindowFunctionCall { .. } => false,
    }
}

fn projection_contains_aggregate(proj: &Projection) -> bool {
    match proj {
        Projection::Function(name, args) => {
            is_sql_aggregate_fn_name(&name.to_ascii_uppercase())
                || args.iter().any(projection_contains_aggregate)
        }
        _ => false,
    }
}

fn query_has_aggregation(tq: &TableQuery) -> bool {
    if !tq.group_by.is_empty()
        || !tq.group_by_exprs.is_empty()
        || !tq.grouping_sets.is_empty()
        || tq.having_expr.is_some()
        || tq.having.is_some()
    {
        return true;
    }
    if tq.select_items.iter().any(|item| match item {
        SelectItem::Expr { expr, .. } => expr_contains_aggregate(expr),
        SelectItem::Wildcard => false,
    }) {
        return true;
    }
    if tq
        .order_by
        .iter()
        .any(|c| c.expr.as_ref().is_some_and(expr_contains_aggregate))
    {
        return true;
    }
    if tq.select_items.is_empty() && tq.columns.iter().any(projection_contains_aggregate) {
        return true;
    }
    false
}

fn parse_supported_dist_agg_call(
    name: &str,
    args: &[Expr],
) -> Result<(DistAggKind, Option<String>, String), String> {
    let upper = name.to_ascii_uppercase();
    match upper.as_str() {
        "COUNT" => {
            if args.is_empty() {
                Ok((DistAggKind::CountStar, None, "COUNT(*)".to_string()))
            } else if args.len() == 1 {
                match &args[0] {
                    Expr::Column { field, .. } => {
                        let c = field_ref_column_name(field).ok_or_else(|| {
                            "distributed aggregate query does not support complex COUNT(...) target"
                                .to_string()
                        })?;
                        if c == "*" {
                            Ok((DistAggKind::CountStar, None, "COUNT(*)".to_string()))
                        } else {
                            let lbl = format!("COUNT({c})");
                            Ok((DistAggKind::CountCol, Some(c), lbl))
                        }
                    }
                    Expr::Literal {
                        value: Value::Null, ..
                    } => Ok((DistAggKind::CountNull, None, "COUNT(NULL)".to_string())),
                    Expr::Literal { value, .. } => Ok((
                        DistAggKind::CountNonNullLit,
                        None,
                        format!("COUNT({})", value.display_string()),
                    )),
                    _ => Err(
                        "distributed aggregate query does not support complex COUNT(...) expressions"
                            .to_string(),
                    ),
                }
            } else {
                Err("distributed aggregate query expects at most one COUNT(...) argument"
                    .to_string())
            }
        }
        "SUM" | "AVG" | "MIN" | "MAX" => {
            if args.len() != 1 {
                return Err(format!(
                    "distributed aggregate query expects exactly one {upper}(...) argument"
                ));
            }
            let Expr::Column { field, .. } = &args[0] else {
                return Err(format!(
                    "distributed aggregate query does not support non-column {upper}(...) expressions"
                ));
            };
            let col = field_ref_column_name(field).ok_or_else(|| {
                format!("distributed aggregate query does not support {upper}(...) field reference")
            })?;
            let kind = match upper.as_str() {
                "SUM" => DistAggKind::Sum,
                "AVG" => DistAggKind::Avg,
                "MIN" => DistAggKind::Min,
                _ => DistAggKind::Max,
            };
            let lbl = format!("{upper}({col})");
            Ok((kind, Some(col), lbl))
        }
        "APPROX_COUNT_DISTINCT"
        | "HLL_STATE"
        | "HLL_MERGE"
        | "TDIGEST_STATE"
        | "TDIGEST_MERGE" => {
            if args.len() != 1 {
                return Err(format!(
                    "distributed aggregate query expects exactly one {upper}(...) argument"
                ));
            }
            let Expr::Column { field, .. } = &args[0] else {
                return Err(format!(
                    "distributed aggregate query does not support non-column {upper}(...) expressions"
                ));
            };
            let col = field_ref_column_name(field).ok_or_else(|| {
                format!("distributed aggregate query does not support {upper}(...) field reference")
            })?;
            let kind = match upper.as_str() {
                "APPROX_COUNT_DISTINCT" => DistAggKind::ApproxCountDistinct,
                "HLL_STATE" => DistAggKind::HllState,
                "HLL_MERGE" => DistAggKind::HllMerge,
                "TDIGEST_STATE" => DistAggKind::TDigestState,
                _ => DistAggKind::TDigestMerge,
            };
            let lbl = format!("{upper}({col})");
            Ok((kind, Some(col), lbl))
        }
        "APPROX_PERCENTILE" => {
            if args.is_empty() || args.len() > 2 {
                return Err(
                    "distributed aggregate query expects 1 or 2 APPROX_PERCENTILE(...) arguments"
                        .to_string(),
                );
            }
            let Expr::Column { field, .. } = &args[0] else {
                return Err(
                    "distributed aggregate query requires a column argument for APPROX_PERCENTILE"
                        .to_string(),
                );
            };
            let col = field_ref_column_name(field).ok_or_else(|| {
                "distributed aggregate query does not support APPROX_PERCENTILE field reference"
                    .to_string()
            })?;
            let q = match args.get(1) {
                None => 0.5,
                Some(Expr::Literal { value, .. }) => {
                    value_as_finite_f64(value).ok_or_else(|| {
                        "distributed aggregate query requires a finite numeric quantile for APPROX_PERCENTILE"
                            .to_string()
                    })?
                }
                Some(_) => {
                    return Err(
                        "distributed aggregate query requires a literal quantile for APPROX_PERCENTILE"
                            .to_string(),
                    )
                }
            }
            .clamp(0.0, 1.0);
            let lbl = format!("APPROX_PERCENTILE({col})");
            Ok((DistAggKind::ApproxPercentile(q.to_bits()), Some(col), lbl))
        }
        "APPROX_TOP_K" => {
            if args.is_empty() || args.len() > 2 {
                return Err(
                    "distributed aggregate query expects 1 or 2 APPROX_TOP_K(...) arguments"
                        .to_string(),
                );
            }
            let Expr::Column { field, .. } = &args[0] else {
                return Err(
                    "distributed aggregate query requires a column argument for APPROX_TOP_K"
                        .to_string(),
                );
            };
            let col = field_ref_column_name(field).ok_or_else(|| {
                "distributed aggregate query does not support APPROX_TOP_K field reference"
                    .to_string()
            })?;
            let k = match args.get(1) {
                None => 10usize,
                Some(Expr::Literal { value, .. }) => value_as_finite_f64(value)
                    .ok_or_else(|| {
                        "distributed aggregate query requires a finite numeric k for APPROX_TOP_K"
                            .to_string()
                    })?
                    .max(1.0) as usize,
                Some(_) => {
                    return Err(
                        "distributed aggregate query requires a literal k for APPROX_TOP_K"
                            .to_string(),
                    )
                }
            };
            let lbl = format!("APPROX_TOP_K({col})");
            Ok((DistAggKind::ApproxTopK(k), Some(col), lbl))
        }
        "COUNT_DISTINCT" => Err(
            "unsupported distributed aggregate query: COUNT(DISTINCT ...) is not yet supported across sharded ranges"
                .to_string(),
        ),
        "SUM_DISTINCT" => Err(
            "unsupported distributed aggregate query: SUM(DISTINCT ...) is not yet supported across sharded ranges"
                .to_string(),
        ),
        other if is_sql_aggregate_fn_name(other) => Err(format!(
            "unsupported distributed aggregate query: {other}(...) is not yet supported across sharded ranges"
        )),
        _ => Err(format!(
            "unsupported distributed aggregate query: expression `{name}(...)` is not supported in distributed aggregate projection"
        )),
    }
}

fn resolve_distributed_agg_order_by(
    order_by: &[reddb_rql::ast::OrderByClause],
    items: &[DistAggItem],
) -> Result<Vec<ResolvedAggOrderBy>, String> {
    let mut resolved = Vec::with_capacity(order_by.len());
    for clause in order_by {
        let item_idx = match &clause.expr {
            Some(Expr::FunctionCall { name, args, .. }) => {
                let (kind, arg_col, default_label) = parse_supported_dist_agg_call(name, args)
                    .map_err(|msg| {
                        format!(
                            "unsupported distributed aggregate ORDER BY expression `{name}(...)`: {msg}"
                        )
                    })?;
                items
                    .iter()
                    .position(|item| match item {
                        DistAggItem::Agg {
                            kind: item_kind,
                            arg_col: item_arg,
                            ..
                        } => {
                            *item_kind == kind
                                && match (item_arg.as_deref(), arg_col.as_deref()) {
                                    (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
                                    (None, None) => true,
                                    _ => false,
                                }
                        }
                        DistAggItem::GroupKey { .. } => false,
                    })
                    .ok_or_else(|| {
                        format!(
                            "unsupported distributed aggregate ORDER BY `{default_label}`: expression is not present in the SELECT projection"
                        )
                    })?
            }
            Some(Expr::Literal {
                value: Value::Integer(pos) | Value::BigInt(pos),
                ..
            }) => {
                if *pos >= 1 && (*pos as usize) <= items.len() {
                    (*pos - 1) as usize
                } else {
                    return Err(format!(
                        "unsupported distributed aggregate ORDER BY ordinal {pos}: out of range 1..={}",
                        items.len()
                    ));
                }
            }
            Some(Expr::Column { field, .. }) => {
                let col = field_ref_column_name(field).ok_or_else(|| {
                    "unsupported distributed aggregate ORDER BY: unrecognized column reference"
                        .to_string()
                })?;
                items
                    .iter()
                    .position(|item| item.output_name().eq_ignore_ascii_case(&col))
                    .or_else(|| {
                        items.iter().position(|item| match item {
                            DistAggItem::GroupKey { source_col, .. } => {
                                source_col.eq_ignore_ascii_case(&col)
                            }
                            DistAggItem::Agg { .. } => false,
                        })
                    })
                    .ok_or_else(|| {
                        format!(
                            "unsupported distributed aggregate ORDER BY `{col}`: does not match any projected group key or aggregate alias"
                        )
                    })?
            }
            None => {
                let col = field_ref_column_name(&clause.field).ok_or_else(|| {
                    "unsupported distributed aggregate ORDER BY: unrecognized sort field"
                        .to_string()
                })?;
                items
                    .iter()
                    .position(|item| item.output_name().eq_ignore_ascii_case(&col))
                    .or_else(|| {
                        items.iter().position(|item| match item {
                            DistAggItem::GroupKey { source_col, .. } => {
                                source_col.eq_ignore_ascii_case(&col)
                            }
                            DistAggItem::Agg { .. } => false,
                        })
                    })
                    .ok_or_else(|| {
                        format!(
                            "unsupported distributed aggregate ORDER BY `{col}`: does not match any projected group key or aggregate alias"
                        )
                    })?
            }
            Some(_) => {
                return Err(
                    "unsupported distributed aggregate ORDER BY expression: only projected group keys, aliases, ordinals, and projected aggregates are supported"
                        .to_string(),
                );
            }
        };
        resolved.push(ResolvedAggOrderBy {
            item_idx,
            ascending: clause.ascending,
            nulls_first: clause.nulls_first,
        });
    }
    Ok(resolved)
}

fn plan_distributed_agg(tq: &TableQuery) -> DistributedAggPlan {
    if !query_has_aggregation(tq) {
        return DistributedAggPlan::NotAggregate;
    }
    if tq.having_expr.is_some() || tq.having.is_some() {
        return DistributedAggPlan::Unsupported(
            "unsupported distributed aggregate query: HAVING is not yet supported across sharded ranges"
                .to_string(),
        );
    }
    if !tq.grouping_sets.is_empty() {
        return DistributedAggPlan::Unsupported(
            "unsupported distributed aggregate query: GROUPING SETS / ROLLUP / CUBE are not yet supported across sharded ranges"
                .to_string(),
        );
    }
    if tq.distinct || !tq.distinct_on.is_empty() {
        return DistributedAggPlan::Unsupported(
            "unsupported distributed aggregate query: SELECT DISTINCT over aggregates is not yet supported across sharded ranges"
                .to_string(),
        );
    }
    if tq.sessionize.is_some() || tq.expand.is_some() {
        return DistributedAggPlan::Unsupported(
            "unsupported distributed aggregate query: SESSIONIZE/EXPAND with aggregation is not supported across sharded ranges"
                .to_string(),
        );
    }
    if tq.select_items.is_empty() {
        return DistributedAggPlan::Unsupported(
            "unsupported distributed aggregate query: empty or legacy aggregate projection is not supported across sharded ranges"
                .to_string(),
        );
    }

    let mut group_cols: Vec<String> = Vec::new();
    if !tq.group_by_exprs.is_empty() {
        for expr in &tq.group_by_exprs {
            if let Expr::Column { field, .. } = expr {
                let Some(col) = field_ref_column_name(field) else {
                    return DistributedAggPlan::Unsupported(
                        "unsupported distributed aggregate query: complex GROUP BY field is not supported across sharded ranges"
                            .to_string(),
                    );
                };
                if !group_cols.iter().any(|g| g.eq_ignore_ascii_case(&col)) {
                    group_cols.push(col);
                }
            } else {
                return DistributedAggPlan::Unsupported(
                    "unsupported distributed aggregate query: expression GROUP BY is not yet supported across sharded ranges"
                        .to_string(),
                );
            }
        }
    } else {
        for col in &tq.group_by {
            if !group_cols.iter().any(|g| g.eq_ignore_ascii_case(col)) {
                group_cols.push(col.clone());
            }
        }
    }

    let mut items = Vec::with_capacity(tq.select_items.len());
    let mut has_agg = false;
    for sel in &tq.select_items {
        let SelectItem::Expr { expr, alias } = sel else {
            return DistributedAggPlan::Unsupported(
                "unsupported distributed aggregate query: wildcard projection is not supported with aggregation across sharded ranges"
                    .to_string(),
            );
        };
        match expr {
            Expr::Column { field, .. } => {
                let Some(col) = field_ref_column_name(field) else {
                    return DistributedAggPlan::Unsupported(
                        "unsupported distributed aggregate query: complex column reference in aggregate projection"
                            .to_string(),
                    );
                };
                let Some(group_idx) = group_cols.iter().position(|g| g.eq_ignore_ascii_case(&col))
                else {
                    return DistributedAggPlan::Unsupported(format!(
                        "unsupported distributed aggregate query: non-grouped column `{col}` in aggregate projection"
                    ));
                };
                let output_name = alias.clone().unwrap_or_else(|| col.clone());
                items.push(DistAggItem::GroupKey {
                    group_idx,
                    source_col: col,
                    output_name,
                });
            }
            Expr::FunctionCall { name, args, .. } => {
                let (kind, arg_col, default_label) = match parse_supported_dist_agg_call(name, args)
                {
                    Ok(parsed) => parsed,
                    Err(reason) => return DistributedAggPlan::Unsupported(reason),
                };
                has_agg = true;
                items.push(DistAggItem::Agg {
                    kind,
                    arg_col,
                    output_name: alias.clone().unwrap_or(default_label),
                });
            }
            _ => {
                return DistributedAggPlan::Unsupported(
                    "unsupported distributed aggregate query: computed expressions in aggregate SELECT list are not yet supported across sharded ranges"
                        .to_string(),
                );
            }
        }
    }

    if !has_agg && group_cols.is_empty() {
        return DistributedAggPlan::Unsupported(
            "unsupported distributed aggregate query: aggregate ORDER BY without projected aggregates is not supported across sharded ranges"
                .to_string(),
        );
    }

    let resolved_order_by = match resolve_distributed_agg_order_by(&tq.order_by, &items) {
        Ok(resolved) => resolved,
        Err(reason) => return DistributedAggPlan::Unsupported(reason),
    };

    DistributedAggPlan::Supported(DistributedAggSpec {
        group_cols,
        items,
        resolved_order_by,
        limit: tq.limit,
        offset: tq.offset,
    })
}

#[cfg(test)]
fn extract_distributed_agg_spec(tq: &TableQuery) -> Option<DistributedAggSpec> {
    match plan_distributed_agg(tq) {
        DistributedAggPlan::Supported(spec) => Some(spec),
        DistributedAggPlan::NotAggregate | DistributedAggPlan::Unsupported(_) => None,
    }
}

fn encode_partial_agg_result(
    sql: &str,
    spec: &DistributedAggSpec,
    partials: &BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>,
) -> RuntimeQueryResult {
    let mut unified = UnifiedResult::with_columns(spec.partial_wire_columns());
    for (gkey, states) in partials {
        let mut rec = UnifiedRecord::new();
        for (gi, gv) in gkey.iter().enumerate() {
            rec.set(&format!("__g_{gi}"), gv.to_value());
        }
        for (ii, item) in spec.items.iter().enumerate() {
            let DistAggItem::Agg { kind, .. } = item else {
                continue;
            };
            let st = &states[ii];
            match kind {
                DistAggKind::CountStar
                | DistAggKind::CountCol
                | DistAggKind::CountNull
                | DistAggKind::CountNonNullLit => {
                    rec.set(&format!("__c_{ii}"), Value::Integer(st.count as i64));
                }
                DistAggKind::Sum => {
                    rec.set(&format!("__c_{ii}"), Value::Integer(st.count as i64));
                    rec.set(&format!("__s_{ii}"), Value::Float(st.sum_f64));
                    rec.set(&format!("__si_{ii}"), Value::Integer(st.sum_i64));
                    rec.set(&format!("__sint_{ii}"), Value::Boolean(st.all_int));
                }
                DistAggKind::Avg => {
                    rec.set(&format!("__c_{ii}"), Value::Integer(st.count as i64));
                    rec.set(&format!("__s_{ii}"), Value::Float(st.sum_f64));
                }
                DistAggKind::Min | DistAggKind::Max => {
                    rec.set(
                        &format!("__m_{ii}"),
                        st.extrema.clone().unwrap_or(Value::Null),
                    );
                }
                DistAggKind::ApproxCountDistinct
                | DistAggKind::HllState
                | DistAggKind::HllMerge => {
                    let encoded = st.hll.as_ref().map(|hll| {
                        Value::text(reddb_types::encoding::base64_encode(hll.as_bytes()))
                    });
                    rec.set(&format!("__hll_{ii}"), encoded.unwrap_or(Value::Null));
                }
                DistAggKind::ApproxPercentile(_)
                | DistAggKind::TDigestState
                | DistAggKind::TDigestMerge => {
                    let encoded = st.tdigest.as_ref().filter(|td| !td.is_empty()).map(|td| {
                        Value::text(reddb_types::encoding::base64_encode(&td.to_bytes()))
                    });
                    rec.set(&format!("__td_{ii}"), encoded.unwrap_or(Value::Null));
                }
                DistAggKind::ApproxTopK(_) => {
                    let encoded = st.top_k.as_ref().map(|tk| {
                        Value::text(reddb_types::encoding::base64_encode(&tk.to_bytes()))
                    });
                    rec.set(&format!("__tk_{ii}"), encoded.unwrap_or(Value::Null));
                }
            }
        }
        unified.push(rec);
    }
    RuntimeQueryResult {
        query: sql.to_string(),
        mode: QueryMode::Sql,
        statement: "select",
        engine: "cluster",
        result: unified,
        affected_rows: 0,
        statement_type: "select",
        bookmark: Some(spec.partial_contract_tag()),
        notice: None,
    }
}

fn malformed_partial_err(leg_idx: usize, detail: impl std::fmt::Display) -> RedDBError {
    RedDBError::Query(format!(
        "malformed distributed partial aggregate in leg {leg_idx}: {detail}"
    ))
}

fn require_partial_field<'a>(
    rec: &'a UnifiedRecord,
    field: &str,
    leg_idx: usize,
) -> RedDBResult<&'a Value> {
    rec.get(field)
        .ok_or_else(|| malformed_partial_err(leg_idx, format!("missing required field `{field}`")))
}

fn require_partial_u64(rec: &UnifiedRecord, field: &str, leg_idx: usize) -> RedDBResult<u64> {
    match require_partial_field(rec, field, leg_idx)? {
        Value::Integer(i) | Value::BigInt(i) if *i >= 0 => Ok(*i as u64),
        Value::UnsignedInteger(u) if *u <= i64::MAX as u64 => Ok(*u),
        other => Err(malformed_partial_err(
            leg_idx,
            format!("field `{field}` expected non-negative integer, got {other:?}"),
        )),
    }
}

fn require_partial_i64(rec: &UnifiedRecord, field: &str, leg_idx: usize) -> RedDBResult<i64> {
    match require_partial_field(rec, field, leg_idx)? {
        Value::Integer(i) | Value::BigInt(i) => Ok(*i),
        Value::UnsignedInteger(u) => i64::try_from(*u).map_err(|_| {
            malformed_partial_err(
                leg_idx,
                format!("field `{field}` unsigned integer {u} overflows i64"),
            )
        }),
        other => Err(malformed_partial_err(
            leg_idx,
            format!("field `{field}` expected integer, got {other:?}"),
        )),
    }
}

fn require_partial_finite_f64(
    rec: &UnifiedRecord,
    field: &str,
    leg_idx: usize,
) -> RedDBResult<f64> {
    match require_partial_field(rec, field, leg_idx)? {
        Value::Float(f) if f.is_finite() => Ok(*f),
        Value::Integer(i) | Value::BigInt(i) => Ok(*i as f64),
        Value::UnsignedInteger(u) => Ok(*u as f64),
        other => Err(malformed_partial_err(
            leg_idx,
            format!("field `{field}` expected finite number, got {other:?}"),
        )),
    }
}

fn require_partial_bool(rec: &UnifiedRecord, field: &str, leg_idx: usize) -> RedDBResult<bool> {
    match require_partial_field(rec, field, leg_idx)? {
        Value::Boolean(b) => Ok(*b),
        other => Err(malformed_partial_err(
            leg_idx,
            format!("field `{field}` expected boolean, got {other:?}"),
        )),
    }
}

fn merge_partial_agg_results(
    sql: &str,
    spec: &DistributedAggSpec,
    legs: Vec<RuntimeQueryResult>,
) -> RedDBResult<RuntimeQueryResult> {
    let expected_cols = spec.partial_wire_columns();
    let expected_contract = spec.partial_contract_tag();
    let mut merged: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();

    for (leg_idx, leg) in legs.into_iter().enumerate() {
        if leg.bookmark.as_deref() != Some(expected_contract.as_str()) {
            return Err(malformed_partial_err(
                leg_idx,
                "partial contract metadata mismatch",
            ));
        }
        if leg.result.columns != expected_cols {
            return Err(malformed_partial_err(
                leg_idx,
                format!(
                    "partial schema mismatch (expected {:?}, got {:?})",
                    expected_cols, leg.result.columns
                ),
            ));
        }
        for rec in &leg.result.records {
            let field_count = rec.iter_fields().count();
            if field_count != expected_cols.len() {
                return Err(malformed_partial_err(
                    leg_idx,
                    format!(
                        "expected {} partial fields, got {field_count}",
                        expected_cols.len()
                    ),
                ));
            }
            let mut group_key = Vec::with_capacity(spec.group_cols.len());
            for gi in 0..spec.group_cols.len() {
                let gv = require_partial_field(rec, &format!("__g_{gi}"), leg_idx)?;
                group_key.push(OrdGroupValue::from_value(gv.clone()));
            }
            let mut partials = Vec::with_capacity(spec.items.len());
            for (ii, item) in spec.items.iter().enumerate() {
                let DistAggItem::Agg { kind, .. } = item else {
                    partials.push(None);
                    continue;
                };
                let partial = match kind {
                    DistAggKind::CountStar
                    | DistAggKind::CountCol
                    | DistAggKind::CountNonNullLit => PartialAggState {
                        count: require_partial_u64(rec, &format!("__c_{ii}"), leg_idx)?,
                        ..Default::default()
                    },
                    DistAggKind::CountNull => {
                        let count = require_partial_u64(rec, &format!("__c_{ii}"), leg_idx)?;
                        if count != 0 {
                            return Err(malformed_partial_err(
                                leg_idx,
                                format!("field `__c_{ii}` for COUNT(NULL) must be 0, got {count}"),
                            ));
                        }
                        PartialAggState::default()
                    }
                    DistAggKind::Sum => {
                        let count = require_partial_u64(rec, &format!("__c_{ii}"), leg_idx)?;
                        let sum_f64 =
                            require_partial_finite_f64(rec, &format!("__s_{ii}"), leg_idx)?;
                        let all_int = require_partial_bool(rec, &format!("__sint_{ii}"), leg_idx)?;
                        let sum_i64 = require_partial_i64(rec, &format!("__si_{ii}"), leg_idx)?;
                        if count == 0 && (sum_i64 != 0 || sum_f64 != 0.0) {
                            return Err(malformed_partial_err(
                                leg_idx,
                                format!(
                                    "zero-count SUM slot {ii} has non-zero partial sum ({sum_i64}, {sum_f64})"
                                ),
                            ));
                        }
                        PartialAggState {
                            count,
                            sum_f64,
                            sum_i64,
                            all_int,
                            ..Default::default()
                        }
                    }
                    DistAggKind::Avg => {
                        let count = require_partial_u64(rec, &format!("__c_{ii}"), leg_idx)?;
                        let sum_f64 =
                            require_partial_finite_f64(rec, &format!("__s_{ii}"), leg_idx)?;
                        if count == 0 && sum_f64 != 0.0 {
                            return Err(malformed_partial_err(
                                leg_idx,
                                format!(
                                    "zero-count AVG slot {ii} has non-zero partial sum {sum_f64}"
                                ),
                            ));
                        }
                        PartialAggState {
                            count,
                            sum_f64,
                            all_int: false,
                            ..Default::default()
                        }
                    }
                    DistAggKind::Min | DistAggKind::Max => {
                        let raw = require_partial_field(rec, &format!("__m_{ii}"), leg_idx)?;
                        let extrema = (!matches!(raw, Value::Null)).then(|| raw.clone());
                        PartialAggState {
                            extrema,
                            ..Default::default()
                        }
                    }
                    DistAggKind::ApproxCountDistinct
                    | DistAggKind::HllState
                    | DistAggKind::HllMerge => {
                        let raw = require_partial_field(rec, &format!("__hll_{ii}"), leg_idx)?;
                        let hll = if matches!(raw, Value::Null) {
                            None
                        } else {
                            let bytes = decode_blob_from_value(raw).ok_or_else(|| {
                                malformed_partial_err(
                                    leg_idx,
                                    format!("field `__hll_{ii}` has invalid blob encoding"),
                                )
                            })?;
                            let parsed =
                                reddb_engine::query::runtime::sketches::HyperLogLog::from_bytes(
                                    bytes,
                                )
                                .ok_or_else(|| {
                                    malformed_partial_err(
                                        leg_idx,
                                        format!("field `__hll_{ii}` has corrupt HyperLogLog state"),
                                    )
                                })?;
                            Some(parsed)
                        };
                        PartialAggState {
                            hll,
                            ..Default::default()
                        }
                    }
                    DistAggKind::ApproxPercentile(_)
                    | DistAggKind::TDigestState
                    | DistAggKind::TDigestMerge => {
                        let raw = require_partial_field(rec, &format!("__td_{ii}"), leg_idx)?;
                        let tdigest = if matches!(raw, Value::Null) {
                            None
                        } else {
                            let bytes = decode_blob_from_value(raw).ok_or_else(|| {
                                malformed_partial_err(
                                    leg_idx,
                                    format!("field `__td_{ii}` has invalid blob encoding"),
                                )
                            })?;
                            let parsed =
                                reddb_engine::query::runtime::sketches::TDigest::from_bytes(&bytes)
                                    .ok_or_else(|| {
                                        malformed_partial_err(
                                            leg_idx,
                                            format!("field `__td_{ii}` has corrupt TDigest state"),
                                        )
                                    })?;
                            Some(parsed)
                        };
                        PartialAggState {
                            tdigest,
                            ..Default::default()
                        }
                    }
                    DistAggKind::ApproxTopK(_) => {
                        let raw = require_partial_field(rec, &format!("__tk_{ii}"), leg_idx)?;
                        let top_k = if matches!(raw, Value::Null) {
                            None
                        } else {
                            let bytes = decode_blob_from_value(raw).ok_or_else(|| {
                                malformed_partial_err(
                                    leg_idx,
                                    format!("field `__tk_{ii}` has invalid blob encoding"),
                                )
                            })?;
                            let parsed =
                                reddb_engine::query::runtime::sketches::SpaceSavingTopK::from_bytes(
                                    &bytes,
                                )
                                .ok_or_else(|| {
                                    malformed_partial_err(
                                        leg_idx,
                                        format!(
                                            "field `__tk_{ii}` has corrupt SpaceSavingTopK state"
                                        ),
                                    )
                                })?;
                            Some(parsed)
                        };
                        PartialAggState {
                            top_k,
                            ..Default::default()
                        }
                    }
                };
                partials.push(Some((*kind, partial)));
            }
            let accs = merged
                .entry(group_key)
                .or_insert_with(|| spec.init_states());
            for (ii, maybe_partial) in partials.into_iter().enumerate() {
                if let Some((kind, partial)) = maybe_partial {
                    accs[ii].merge(kind, &partial);
                }
            }
        }
    }

    // Standard SQL semantics: ungrouped aggregate over 0 rows returns 1 row
    // with `COUNT = 0` and `SUM/AVG/MIN/MAX = NULL`.
    if spec.group_cols.is_empty() && merged.is_empty() {
        merged.insert(Vec::new(), spec.init_states());
    }

    let mut finalized_rows: Vec<Vec<Value>> = Vec::with_capacity(merged.len());
    for (gkey, states) in merged {
        let mut row = Vec::with_capacity(spec.items.len());
        for (ii, item) in spec.items.iter().enumerate() {
            let value = match item {
                DistAggItem::GroupKey { group_idx, .. } => gkey[*group_idx].to_value(),
                DistAggItem::Agg { kind, .. } => states[ii].finalize(*kind),
            };
            row.push(value);
        }
        finalized_rows.push(row);
    }

    if !spec.resolved_order_by.is_empty() {
        finalized_rows.sort_by(|a, b| {
            for ord_spec in &spec.resolved_order_by {
                let va = &a[ord_spec.item_idx];
                let vb = &b[ord_spec.item_idx];
                let ord = match (matches!(va, Value::Null), matches!(vb, Value::Null)) {
                    (true, true) => std::cmp::Ordering::Equal,
                    (true, false) => {
                        if ord_spec.nulls_first {
                            std::cmp::Ordering::Less
                        } else {
                            std::cmp::Ordering::Greater
                        }
                    }
                    (false, true) => {
                        if ord_spec.nulls_first {
                            std::cmp::Ordering::Greater
                        } else {
                            std::cmp::Ordering::Less
                        }
                    }
                    (false, false) => {
                        let base = compare_values_for_sort(va, vb);
                        if ord_spec.ascending {
                            base
                        } else {
                            base.reverse()
                        }
                    }
                };
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        });
    }

    if let Some(off) = spec.offset {
        let off = (off as usize).min(finalized_rows.len());
        if off > 0 {
            finalized_rows.drain(0..off);
        }
    }
    if let Some(lim) = spec.limit {
        finalized_rows.truncate(lim as usize);
    }

    let columns: Vec<String> = spec
        .items
        .iter()
        .map(|item| item.output_name().to_string())
        .collect();
    let mut unified = UnifiedResult::with_columns(columns);
    for row_vals in finalized_rows {
        let mut rec = UnifiedRecord::new();
        for (item, val) in spec.items.iter().zip(row_vals) {
            rec.set(item.output_name(), val);
        }
        unified.push(rec);
    }

    Ok(RuntimeQueryResult {
        query: sql.to_string(),
        mode: QueryMode::Sql,
        statement: "select",
        engine: "cluster",
        result: unified,
        affected_rows: 0,
        statement_type: "select",
        bookmark: None,
        notice: None,
    })
}

fn compare_values_for_sort(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
        (Value::Null, _) => std::cmp::Ordering::Less,
        (_, Value::Null) => std::cmp::Ordering::Greater,
        (
            Value::Integer(x) | Value::BigInt(x) | Value::Timestamp(x),
            Value::Integer(y) | Value::BigInt(y) | Value::Timestamp(y),
        ) => x.cmp(y),
        (Value::UnsignedInteger(x), Value::UnsignedInteger(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => x.total_cmp(y),
        (Value::Integer(x) | Value::BigInt(x), Value::Float(y)) => (*x as f64).total_cmp(y),
        (Value::Float(x), Value::Integer(y) | Value::BigInt(y)) => x.total_cmp(&(*y as f64)),
        (Value::Text(x), Value::Text(y)) => x.cmp(y),
        (Value::Boolean(x), Value::Boolean(y)) => x.cmp(y),
        _ => format!("{a:?}").cmp(&format!("{b:?}")),
    }
}

fn order_clause_column_key(clause: &reddb_rql::ast::OrderByClause) -> Option<String> {
    if let Some(Expr::FunctionCall { name, args, .. }) = &clause.expr {
        let upper = name.to_ascii_uppercase();
        if args.is_empty() {
            return Some(format!("{upper}(*)"));
        }
        if let Some(Expr::Column { field, .. }) = args.first() {
            if let Some(col) = field_ref_column_name(field) {
                return Some(format!("{upper}({col})"));
            }
        }
    }
    if let Some(Expr::Column { field, .. }) = &clause.expr {
        if let Some(col) = field_ref_column_name(field) {
            return Some(col);
        }
    }
    field_ref_column_name(&clause.field)
}

fn record_get_ci<'a>(rec: &'a UnifiedRecord, col: &str) -> Option<&'a Value> {
    if let Some(v) = rec.get(col) {
        return Some(v);
    }
    for (k, v) in rec.iter_fields() {
        if k.eq_ignore_ascii_case(col) {
            return Some(v);
        }
    }
    None
}

fn apply_scatter_order_offset_limit(
    records: &mut Vec<UnifiedRecord>,
    order_by: &[reddb_rql::ast::OrderByClause],
    offset: Option<u64>,
    limit: Option<u64>,
) {
    if !order_by.is_empty() {
        let keys: Vec<(Option<String>, bool, bool)> = order_by
            .iter()
            .map(|c| (order_clause_column_key(c), c.ascending, c.nulls_first))
            .collect();
        records.sort_by(|a, b| {
            for (col_opt, asc, nulls_first) in &keys {
                let Some(col) = col_opt.as_deref() else {
                    continue;
                };
                let va = record_get_ci(a, col).unwrap_or(&Value::Null);
                let vb = record_get_ci(b, col).unwrap_or(&Value::Null);
                let ord = match (matches!(va, Value::Null), matches!(vb, Value::Null)) {
                    (true, true) => std::cmp::Ordering::Equal,
                    (true, false) => {
                        if *nulls_first {
                            std::cmp::Ordering::Less
                        } else {
                            std::cmp::Ordering::Greater
                        }
                    }
                    (false, true) => {
                        if *nulls_first {
                            std::cmp::Ordering::Greater
                        } else {
                            std::cmp::Ordering::Less
                        }
                    }
                    (false, false) => {
                        let base = compare_values_for_sort(va, vb);
                        if *asc {
                            base
                        } else {
                            base.reverse()
                        }
                    }
                };
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        });
    }
    if let Some(off) = offset {
        let off = (off as usize).min(records.len());
        if off > 0 {
            records.drain(0..off);
        }
    }
    if let Some(lim) = limit {
        records.truncate(lim as usize);
    }
}

// Filling a vacancy can move an unrepaired range ahead of the saved
// index. Wrap once so a partial pass can still reach it without a third pass.
fn repair_order(
    mut ranges: Vec<RangeOwnership>,
    live: &BTreeSet<String>,
    cursor: usize,
) -> impl Iterator<Item = (usize, RangeOwnership)> {
    ranges.sort_by_cached_key(|range| repair_priority(range, live));
    let start = cursor.min(ranges.len());
    ranges.rotate_left(start);
    (start..ranges.len()).chain(0..start).zip(ranges)
}

// Place ranges without a live majority ahead of other missing copies,
// then fill vacancies before refreshing the remaining live mirrors.
fn repair_priority(range: &RangeOwnership, live: &BTreeSet<String>) -> (bool, bool) {
    let mirrors = range
        .hot_mirror_replicas()
        .iter()
        .filter(|id| live.contains(&node_id_from_identity(id)))
        .count();
    let rf = range.placement().replication_factor();
    (mirrors >= rf / 2, mirrors + 1 >= rf.min(live.len()))
}

fn active_mirror_stall_grace(rep_lsn: u64, failover_unreachable_ms: u64) -> Duration {
    if rep_lsn == 0 {
        // Freshly restarted or empty mirror has no live watermark yet and needs
        // rapid snapshot catch-up so contiguous-LSN gating clears quickly.
        Duration::from_millis(250)
    } else {
        // An already-active mirror may pause briefly during an automatic `.rdb`
        // checkpoint or heavy coalesced bulk commit; require a sustained period
        // of strictly zero forward progress before firing a full-range reset.
        Duration::from_millis(failover_unreachable_ms.saturating_mul(3).max(5_000))
    }
}

fn sanitize_archive_segment(raw: &str, label: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        return Err(format!("{label} must be a non-empty safe identifier"));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(format!(
            "{label} `{trimmed}` contains disallowed path characters"
        ));
    }
    Ok(trimmed.to_string())
}

fn write_file_atomic(path: &Path, bytes: &[u8]) -> Result<u64, String> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .map_err(|err| format!("create dir {}: {err}", parent.display()))?;
        }
    }
    let tmp_name = format!(
        ".{}.tmp-{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("archive"),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    let tmp_path = path.with_file_name(tmp_name);
    {
        let mut file = std::fs::File::create(&tmp_path)
            .map_err(|err| format!("create temp file {}: {err}", tmp_path.display()))?;
        file.write_all(bytes)
            .map_err(|err| format!("write temp file {}: {err}", tmp_path.display()))?;
        file.sync_all()
            .map_err(|err| format!("fsync temp file {}: {err}", tmp_path.display()))?;
    }
    #[cfg(windows)]
    if path.exists() {
        let _ = std::fs::remove_file(path);
    }
    std::fs::rename(&tmp_path, path).map_err(|err| {
        let _ = std::fs::remove_file(&tmp_path);
        format!("rename {} -> {}: {err}", tmp_path.display(), path.display())
    })?;
    Ok(bytes.len() as u64)
}

fn rebalance_target_proven_caught_up(
    already_replica: bool,
    owner_lsn: u64,
    target_lsn: u64,
) -> bool {
    already_replica && owner_lsn > 0 && target_lsn >= owner_lsn
}

fn scatter_partition_is_exact(
    local_served: &[u64],
    remote_served_sets: &[&[u64]],
    expected_all: &BTreeSet<u64>,
) -> bool {
    let mut seen: BTreeSet<u64> = BTreeSet::new();
    for &rid in local_served {
        if !expected_all.contains(&rid) || !seen.insert(rid) {
            return false;
        }
    }
    for served in remote_served_sets {
        for &rid in *served {
            if !expected_all.contains(&rid) || !seen.insert(rid) {
                return false;
            }
        }
    }
    seen == *expected_all
}

fn is_transient_epoch_transition_error(err: &RedDBError) -> bool {
    match err {
        RedDBError::ReadOnly(msg) | RedDBError::Query(msg) => {
            !msg.contains("lease expired")
                && (msg.contains("fenced by hot-mirror replica")
                    || msg.contains("stale ownership epoch")
                    || msg.contains("not range owner")
                    || msg.contains("expected epoch"))
        }
        RedDBError::MovedRedirect(_) => true,
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// Zero-alloc direct storage scan helpers for distributed COUNT / partial aggs
// ---------------------------------------------------------------------------

struct OwnedHashFilter {
    spans: Vec<(u16, u16)>,
    time_bucket_ns: Option<u64>,
    text_memo: HashMap<String, bool>,
}

impl OwnedHashFilter {
    #[inline]
    fn contains_slot(&self, slot: u16) -> bool {
        self.spans.iter().any(|&(s, e)| slot >= s && slot < e)
    }

    #[inline]
    fn is_value_owned(&mut self, val: &Value) -> bool {
        match val {
            Value::Text(s) => {
                if let Some(&cached) = self.text_memo.get(s.as_ref()) {
                    return cached;
                }
                let slot = hash_shard_key_to_slot(s.as_bytes()).value();
                let owned = self.contains_slot(slot);
                if self.text_memo.len() < 4096 {
                    self.text_memo.insert(s.to_string(), owned);
                }
                owned
            }
            Value::Integer(i) | Value::BigInt(i) | Value::Timestamp(i) => {
                let mut buf = [0u8; 24];
                let slice = if let Some(interval) = self.time_bucket_ns.filter(|&v| v > 0) {
                    if *i >= 0 {
                        let bucket = ((*i as u64) / interval) * interval;
                        fmt_u64_stack(bucket, &mut buf)
                    } else {
                        fmt_i64_stack(*i, &mut buf)
                    }
                } else {
                    fmt_i64_stack(*i, &mut buf)
                };
                self.contains_slot(hash_shard_key_to_slot(slice).value())
            }
            Value::UnsignedInteger(u) => {
                let mut buf = [0u8; 24];
                let n = if let Some(interval) = self.time_bucket_ns.filter(|&v| v > 0) {
                    (*u / interval) * interval
                } else {
                    *u
                };
                let slice = fmt_u64_stack(n, &mut buf);
                self.contains_slot(hash_shard_key_to_slot(slice).value())
            }
            other => {
                let bytes = value_to_shard_key_bytes_bucketed(other, self.time_bucket_ns);
                self.contains_slot(hash_shard_key_to_slot(&bytes).value())
            }
        }
    }
}

#[inline]
fn fmt_u64_stack(mut n: u64, buf: &mut [u8; 24]) -> &[u8] {
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    &buf[i..]
}

#[inline]
fn fmt_i64_stack(n: i64, buf: &mut [u8; 24]) -> &[u8] {
    let neg = n < 0;
    let mut u = n.unsigned_abs();
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (u % 10) as u8;
        u /= 10;
        if u == 0 {
            break;
        }
    }
    if neg {
        i -= 1;
        buf[i] = b'-';
    }
    &buf[i..]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DirectPredOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    IsNull,
    IsNotNull,
}

#[derive(Debug, Clone)]
struct DirectColPred {
    col_name: String,
    op: DirectPredOp,
    rhs: Value,
}

fn flip_direct_op(op: DirectPredOp) -> DirectPredOp {
    match op {
        DirectPredOp::Eq => DirectPredOp::Eq,
        DirectPredOp::Ne => DirectPredOp::Ne,
        DirectPredOp::Lt => DirectPredOp::Gt,
        DirectPredOp::Le => DirectPredOp::Ge,
        DirectPredOp::Gt => DirectPredOp::Lt,
        DirectPredOp::Ge => DirectPredOp::Le,
        other => other,
    }
}

fn binop_to_direct(op: BinOp) -> Option<DirectPredOp> {
    match op {
        BinOp::Eq => Some(DirectPredOp::Eq),
        BinOp::Ne => Some(DirectPredOp::Ne),
        BinOp::Lt => Some(DirectPredOp::Lt),
        BinOp::Le => Some(DirectPredOp::Le),
        BinOp::Gt => Some(DirectPredOp::Gt),
        BinOp::Ge => Some(DirectPredOp::Ge),
        _ => None,
    }
}

fn compare_op_to_direct(op: CompareOp) -> DirectPredOp {
    match op {
        CompareOp::Eq => DirectPredOp::Eq,
        CompareOp::Ne => DirectPredOp::Ne,
        CompareOp::Lt => DirectPredOp::Lt,
        CompareOp::Le => DirectPredOp::Le,
        CompareOp::Gt => DirectPredOp::Gt,
        CompareOp::Ge => DirectPredOp::Ge,
    }
}

fn collect_expr_direct_preds(expr: &Expr, out: &mut Vec<DirectColPred>) -> bool {
    match expr {
        Expr::BinaryOp {
            op: BinOp::And,
            lhs,
            rhs,
            ..
        } => collect_expr_direct_preds(lhs, out) && collect_expr_direct_preds(rhs, out),
        Expr::BinaryOp { op, lhs, rhs, .. } => {
            let Some(dop) = binop_to_direct(*op) else {
                return false;
            };
            match (lhs.as_ref(), rhs.as_ref()) {
                (Expr::Column { field, .. }, Expr::Literal { value, .. }) => {
                    let Some(col) = field_ref_column_name(field) else {
                        return false;
                    };
                    out.push(DirectColPred {
                        col_name: col,
                        op: dop,
                        rhs: value.clone(),
                    });
                    true
                }
                (Expr::Literal { value, .. }, Expr::Column { field, .. }) => {
                    let Some(col) = field_ref_column_name(field) else {
                        return false;
                    };
                    out.push(DirectColPred {
                        col_name: col,
                        op: flip_direct_op(dop),
                        rhs: value.clone(),
                    });
                    true
                }
                _ => false,
            }
        }
        Expr::Between {
            target,
            low,
            high,
            negated: false,
            ..
        } => {
            let (
                Expr::Column { field, .. },
                Expr::Literal { value: lo, .. },
                Expr::Literal { value: hi, .. },
            ) = (target.as_ref(), low.as_ref(), high.as_ref())
            else {
                return false;
            };
            let Some(col) = field_ref_column_name(field) else {
                return false;
            };
            out.push(DirectColPred {
                col_name: col.clone(),
                op: DirectPredOp::Ge,
                rhs: lo.clone(),
            });
            out.push(DirectColPred {
                col_name: col,
                op: DirectPredOp::Le,
                rhs: hi.clone(),
            });
            true
        }
        Expr::IsNull {
            operand, negated, ..
        } => {
            let Expr::Column { field, .. } = operand.as_ref() else {
                return false;
            };
            let Some(col) = field_ref_column_name(field) else {
                return false;
            };
            out.push(DirectColPred {
                col_name: col,
                op: if *negated {
                    DirectPredOp::IsNotNull
                } else {
                    DirectPredOp::IsNull
                },
                rhs: Value::Null,
            });
            true
        }
        _ => false,
    }
}

fn collect_filter_direct_preds(filter: &Filter, out: &mut Vec<DirectColPred>) -> bool {
    match filter {
        Filter::And(a, b) => {
            collect_filter_direct_preds(a, out) && collect_filter_direct_preds(b, out)
        }
        Filter::Compare { field, op, value } => {
            let Some(col) = field_ref_column_name(field) else {
                return false;
            };
            out.push(DirectColPred {
                col_name: col,
                op: compare_op_to_direct(*op),
                rhs: value.clone(),
            });
            true
        }
        _ => false,
    }
}

fn compile_direct_predicates(tq: &TableQuery) -> Option<Vec<DirectColPred>> {
    let mut out = Vec::new();
    if let Some(expr) = &tq.where_expr {
        if !collect_expr_direct_preds(expr, &mut out) {
            return None;
        }
        return Some(out);
    }
    if let Some(filter) = &tq.filter {
        if !collect_filter_direct_preds(filter, &mut out) {
            return None;
        }
        return Some(out);
    }
    Some(out)
}

fn build_zone_preds(
    preds: &[DirectColPred],
) -> Vec<(&str, crate::storage::unified::segment::ZoneColPred<'_>)> {
    use crate::storage::unified::segment::ZoneColPred;
    preds
        .iter()
        .filter_map(|p| {
            if matches!(p.rhs, Value::Null) {
                return None;
            }
            let zp = match p.op {
                DirectPredOp::Eq => ZoneColPred::Eq(&p.rhs),
                DirectPredOp::Gt => ZoneColPred::Gt(&p.rhs),
                DirectPredOp::Ge => ZoneColPred::Gte(&p.rhs),
                DirectPredOp::Lt => ZoneColPred::Lt(&p.rhs),
                DirectPredOp::Le => ZoneColPred::Lte(&p.rhs),
                DirectPredOp::Ne | DirectPredOp::IsNull | DirectPredOp::IsNotNull => return None,
            };
            Some((p.col_name.as_str(), zp))
        })
        .collect()
}

#[inline]
fn value_as_i64_fast(v: &Value) -> Option<i64> {
    match v {
        Value::Integer(i) | Value::BigInt(i) | Value::Timestamp(i) => Some(*i),
        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

#[inline]
fn eval_direct_pred(val: Option<&Value>, pred: &DirectColPred) -> bool {
    match pred.op {
        DirectPredOp::IsNull => matches!(val, None | Some(Value::Null)),
        DirectPredOp::IsNotNull => !matches!(val, None | Some(Value::Null)),
        _ => {
            let Some(v) = val else {
                return false;
            };
            if matches!(v, Value::Null) || matches!(pred.rhs, Value::Null) {
                return false;
            }
            let ord =
                if let (Some(a), Some(b)) = (value_as_i64_fast(v), value_as_i64_fast(&pred.rhs)) {
                    a.cmp(&b)
                } else if let (Value::Text(a), Value::Text(b)) = (v, &pred.rhs) {
                    a.as_ref().cmp(b.as_ref())
                } else {
                    compare_values_for_sort(v, &pred.rhs)
                };
            match pred.op {
                DirectPredOp::Eq => ord == std::cmp::Ordering::Equal,
                DirectPredOp::Ne => ord != std::cmp::Ordering::Equal,
                DirectPredOp::Lt => ord == std::cmp::Ordering::Less,
                DirectPredOp::Le => ord != std::cmp::Ordering::Greater,
                DirectPredOp::Gt => ord == std::cmp::Ordering::Greater,
                DirectPredOp::Ge => ord != std::cmp::Ordering::Less,
                DirectPredOp::IsNull | DirectPredOp::IsNotNull => unreachable!(),
            }
        }
    }
}

#[inline]
fn row_field_ci<'a>(row: &'a crate::storage::RowData, col: &str) -> Option<&'a Value> {
    if let Some(named) = &row.named {
        if let Some((_, v)) = named.iter().find(|(k, _)| k.eq_ignore_ascii_case(col)) {
            return Some(v);
        }
    }
    if let Some(schema) = &row.schema {
        if let Some(idx) = schema.iter().position(|c| c.eq_ignore_ascii_case(col)) {
            return row.columns.get(idx);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replicated_mutations_need_matching_wal_coverage() {
        for (affected, captured) in [(1, 0), (12, 4)] {
            assert!(matches!(
                check_replication_coverage(1, affected, captured, 7),
                Err(RedDBError::CommitUncertain { lsn: 7, .. })
            ));
        }
        check_replication_coverage(1, 0, 0, 0).unwrap();
        check_replication_coverage(1, 12, 12, 12).unwrap();
        check_replication_coverage(0, 1, 0, 0).unwrap();
    }

    fn check_native_route(ddl: &str, insert: &str, expected: &str) {
        let runtime = RedDBRuntime::in_memory().unwrap();
        runtime.execute_query(ddl).unwrap();
        let ClusterStatement::Ddl {
            collection,
            shard_column,
            ..
        } = classify_cluster_query_with_expr(&runtime, ddl, &[], None, |_| "id".into(), |_| None).0
        else {
            panic!("local DDL for {ddl}");
        };
        assert_eq!(shard_column, expected);
        let ClusterStatement::SingleKeyOp { shard_key, .. } = classify_cluster_query_with_expr(
            &runtime,
            insert,
            &[],
            None,
            |_| shard_column.clone(),
            |_| None,
        )
        .0
        else {
            panic!("not a single-key write for {insert}");
        };
        runtime.execute_query(insert).unwrap();
        let store = runtime.db().store();
        let coll = store.get_collection(&collection).unwrap();
        let mut keys = Vec::new();
        coll.scan_for_each(None, |entity| {
            keys.push(
                extract_entity_shard_key_for_collection(entity, &shard_column, None).unwrap(),
            );
            true
        });
        assert_eq!(keys, [shard_key], "routing and WAL differ for {insert}");
    }

    #[test]
    fn queue_group_create_uses_ddl_and_group_seek_routes_to_owner() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        let (create_stmt, _) = classify_cluster_query_with_expr(
            &runtime,
            "QUEUE GROUP CREATE events grp_a",
            &[],
            None,
            |_| "queue".into(),
            |_| None,
        );
        assert!(matches!(
            create_stmt,
            ClusterStatement::Ddl {
                ref collection,
                is_create: false,
                ..
            } if collection == "events"
        ));

        let (seek_stmt, _) = classify_cluster_query_with_expr(
            &runtime,
            "QUEUE GROUP SEEK events grp_a TO EARLIEST",
            &[],
            None,
            |_| "queue".into(),
            |_| None,
        );
        assert!(matches!(
            seek_stmt,
            ClusterStatement::SingleKeyOp {
                ref collection,
                ref shard_key,
                is_write: true,
            } if collection == "events" && shard_key == b"events"
        ));
    }

    #[test]
    fn native_kv_uses_key_even_when_value_is_first() {
        check_native_route(
            "CREATE KV receipts",
            "INSERT INTO receipts KV (value,key) VALUES ('paid','order-7')",
            "key",
        );
    }

    #[test]
    fn native_graph_routes_by_the_persisted_node_label() {
        check_native_route(
            "CREATE GRAPH links",
            "INSERT INTO links NODE (node_type,label) VALUES ('pet','pet1')",
            "label",
        );
    }

    #[test]
    fn native_vector_ddl_and_writes_reach_the_same_range() {
        check_native_route(
            "CREATE VECTOR products DIM 4 METRIC cosine",
            "INSERT INTO products VECTOR (dense,content) VALUES ([2,2,2,2],'sku-1')",
            "content",
        );
        check_native_route(
            "CREATE VECTOR products DIM 4 METRIC cosine",
            "INSERT INTO products VECTOR (dense) VALUES ([2,2,2,2])",
            "content",
        );
    }

    #[test]
    fn native_document_key_survives_storage_encoding() {
        for insert in [
            r#"INSERT INTO pets DOCUMENT VALUES ({"name":"Luna","id":7})"#,
            r#"INSERT INTO pets DOCUMENT VALUES ({"name":"Bia","vaccines":[1,2]})"#,
        ] {
            check_native_route("CREATE DOCUMENT pets", insert, DOCUMENT_SHARD_COLUMN);
        }
    }

    #[test]
    fn native_timeseries_routes_by_metric_before_and_after_storage() {
        check_native_route("CREATE TIMESERIES latency",
            "INSERT INTO latency (metric,value,timestamp) VALUES ('request_ms',20,1796601600000000000)",
            "metric");
    }

    #[test]
    fn analytics_inserts_route_by_event_name_when_metric_is_omitted() {
        check_native_route(
            "CREATE TIMESERIES latency",
            "INSERT INTO latency (value,event_name,timestamp) VALUES (1,'checkout',1796601600000000000)",
            "metric",
        );
    }

    #[test]
    fn legacy_native_topology_advertises_the_actual_routing_key() {
        for (ddl, key) in [
            (r#"CREATE KV "kv""#, "key"),
            (r#"CREATE GRAPH "kv""#, "label"),
            (
                r#"CREATE TABLE "kv" (id INT PRIMARY KEY, label TEXT)"#,
                "id",
            ),
        ] {
            let rt = RedDBRuntime::in_memory().unwrap();
            rt.execute_query(ddl).unwrap();
            let (coord, _, _) = two_mirrored_ranges(rt.clone());
            assert!(coord.runtime.set(rt).is_ok());
            let topology = coord.build_topology_reply("kv");
            assert_eq!(topology.ranges.len(), 2);
            assert!(topology.ranges.iter().all(|r| r.shard_column == key));
            assert_eq!(coord.shard_column_for("kv"), key);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http_join_distinguishes_committed_membership_from_rebalance_start() {
        use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};

        for (attached, expected) in [(false, "not_started"), (true, "scheduled")] {
            let dir = tempfile::tempdir().unwrap();
            let runtime = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
                dir.path().join("join.rdb"),
            ))
            .unwrap();
            let local = ClusterPeerInfo::data("a", "a:5001", "", "");
            let config = SupervisorConfig::from_failover_profile(
                "a",
                "a:5001",
                vec![local.to_supervisor_peer()],
                crate::replication::FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            let sup = SupervisorNode::new_data(runtime, config);
            let cfg = ClusterConfig::new("test", "a", "a:5001", "", "", vec![local]);
            let coord = LiveClusterCoordinator::new(cfg, sup);
            if attached {
                coord
                    .tokio_handle
                    .set(tokio::runtime::Handle::current())
                    .unwrap();
            }
            let _ = coord.supervisor.run_election_round().await;
            assert!(coord.supervisor.is_control_leader());
            let invalid = ClusterPeerInfo::data("b", "", "", "");
            assert!(coord.join_member_for_http(invalid, true).is_err());
            assert!(coord.peer_info("b").is_none());
            let worker = ClusterPeerInfo::data("b", "127.0.0.1:0", "", "");
            assert_eq!(coord.join_member_for_http(worker, true).unwrap(), expected);
            assert!(coord.peer_info("b").is_some());
        }
    }

    #[tokio::test]
    async fn overlapping_join_rebalances_wait_and_refresh_membership_before_planning() {
        let (peer, _, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let first = peer.rebalance_pass.lock().await;
        let queued = peer.rebalance_cluster_online(None);
        tokio::pin!(queued);
        tokio::select! {
            biased;
            result = &mut queued => panic!("concurrent join planned a second copy: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        // A stale snapshot would attempt to split two ranges over three
        // members. When the second pass starts there is only one data peer.
        peer.peers.write().retain(|id, _| id == "node-1");
        drop(first);
        assert!(queued.await.unwrap().is_empty());
        assert_eq!(peer.catalog_snapshot().range_count(), 2);
    }

    #[tokio::test]
    async fn managed_leader_waits_for_missing_data_peer_before_quiet_checkpoint() {
        use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};

        let dir = tempfile::tempdir().unwrap();
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("checkpoint.rdb"),
        ))
        .unwrap();
        let local = ClusterPeerInfo::data("a", "a:5001", "", "");
        let worker = ClusterPeerInfo::data("b", "b:5001", "", "");
        let config = SupervisorConfig::from_failover_profile(
            "a",
            "a:5001",
            vec![local.to_supervisor_peer()],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data_with_inventory(runtime, config, Some("test".into()));
        let cfg = ClusterConfig::new("test", "a", "a:5001", "", "", vec![local, worker.clone()]);
        let coord = LiveClusterCoordinator::new(cfg, sup);
        let _ = coord.supervisor.run_election_round().await;
        assert!(coord.supervisor.is_control_leader());
        // Configured but not yet admitted workers do not block a checkpoint.
        assert!(!coord.checkpoint_recovery_pending());
        assert!(coord.checkpoint_quiet_period().is_some());
        coord.peers.write().insert(worker.node_id.clone(), worker);
        assert!(coord.checkpoint_recovery_pending());
        assert_eq!(coord.checkpoint_quiet_period(), None);
        coord
            .peers
            .write()
            .insert("b".into(), ClusterPeerInfo::witness("b", "b:5001"));
        assert!(!coord.checkpoint_recovery_pending());
        assert!(coord.checkpoint_quiet_period().is_some());
    }

    #[tokio::test]
    async fn b37_snapshot_install_marks_receiver_repair_active_until_complete() {
        use crate::replication::supervisor::SupervisorMode;
        use crate::replication::SupervisorConfig;
        use crate::RedDBOptions;

        let local = ClusterPeerInfo::data("a", "a:5001", "", "");
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        let config = SupervisorConfig::from_failover_profile(
            "a",
            "a:5001",
            vec![local.to_supervisor_peer()],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data_with_inventory(runtime, config, Some("test".into()));
        let cfg = ClusterConfig::new("test", "a", "a:5001", "", "", vec![local]);
        let coord = LiveClusterCoordinator::new(cfg, sup);
        let _ = coord.supervisor.run_election_round().await;
        assert!(!coord.snapshot_install_active());
        assert!(!coord.checkpoint_recovery_pending());

        // 1. Active `SnapshotApplyGate` guard marks receiver repair active even
        //    before or between durable `snapshot_installs` fence transitions.
        {
            let _guard = coord
                .snapshot_apply_gate
                .acquire(Duration::from_millis(50))
                .expect("acquire gate");
            assert_eq!(coord.snapshot_apply_gate.active_count(), 1);
            assert!(coord.snapshot_install_active());
            assert!(coord.checkpoint_recovery_pending());
            assert_eq!(coord.checkpoint_quiet_period(), None);
        }
        assert_eq!(coord.snapshot_apply_gate.active_count(), 0);
        assert!(!coord.snapshot_install_active());

        // 2. Non-displaced incomplete range snapshot installs mark receiver
        //    repair active until `finish` clears the pending fence.
        coord
            .snapshot_installs
            .begin(None, "logs", 1, 8192)
            .expect("begin install");
        assert!(coord.snapshot_install_active());
        assert!(coord.checkpoint_recovery_pending());
        coord
            .snapshot_installs
            .finish(None, "logs", 1, 8192)
            .expect("finish install");
        assert!(!coord.snapshot_install_active());
        assert!(!coord.checkpoint_recovery_pending());
    }

    #[tokio::test]
    async fn b37_pt2_degraded_range_marks_surviving_hot_mirror_recovery_pending() {
        use crate::replication::supervisor::SupervisorMode;
        use crate::replication::SupervisorConfig;
        use crate::RedDBOptions;

        let n1 = ClusterPeerInfo::data("node-1", "n1:5001", "", "");
        let n2 = ClusterPeerInfo::data("node-2", "n2:5001", "", "");
        let n3 = ClusterPeerInfo::data("node-3", "n3:5001", "", "");
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        let config = SupervisorConfig::from_failover_profile(
            "node-2",
            "n2:5001",
            vec![
                n1.to_supervisor_peer(),
                n2.to_supervisor_peer(),
                n3.to_supervisor_peer(),
            ],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data_with_inventory(runtime, config, Some("test".into()));
        let cfg = ClusterConfig::new(
            "test",
            "node-2",
            "n2:5001",
            "",
            "",
            vec![n1.clone(), n2.clone(), n3.clone()],
        );
        let coord = LiveClusterCoordinator::new(cfg, sup);
        // Node-2 is a non-leader surviving hot mirror (zero local backfills,
        // zero snapshot installs). Admit all 3 data peers into `peers`.
        {
            let mut peers = coord.peers.write();
            peers.insert(n1.node_id.clone(), n1);
            peers.insert(n2.node_id.clone(), n2);
            peers.insert(n3.node_id.clone(), n3);
        }
        assert!(!coord.supervisor.is_control_leader());
        assert!(!coord.catalog_has_degraded_ranges());

        let coll = CollectionId::new("items").unwrap();
        let healthy = RangeOwnership::establish(
            coll.clone(),
            RangeId::new(0),
            ShardKeyMode::Hash,
            RangeBounds::new(
                RangeBound::key(0u16.to_be_bytes()),
                RangeBound::key(16384u16.to_be_bytes()),
            )
            .unwrap(),
            node_identity_for_id("node-1"),
            [
                node_identity_for_id("node-2"),
                node_identity_for_id("node-3"),
            ],
            PlacementMetadata::with_replication_factor(3),
        );
        coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
            collection: "items".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![WireRangeOwnership::from_range(&healthy)],
            time_bucket_ns: None,
        });
        assert!(!coord.catalog_has_degraded_ranges());
        assert!(!coord.checkpoint_recovery_pending());

        // RF=1 range on a 3-node cluster must never be flagged degraded.
        let rf1_coll = CollectionId::new("ephemeral").unwrap();
        let rf1 = RangeOwnership::establish(
            rf1_coll,
            RangeId::new(0),
            ShardKeyMode::Hash,
            RangeBounds::new(
                RangeBound::key(0u16.to_be_bytes()),
                RangeBound::key(16384u16.to_be_bytes()),
            )
            .unwrap(),
            node_identity_for_id("node-1"),
            [],
            PlacementMetadata::with_replication_factor(1),
        );
        coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
            collection: "ephemeral".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![WireRangeOwnership::from_range(&rf1)],
            time_bucket_ns: None,
        });
        assert!(!coord.catalog_has_degraded_ranges());

        // Strip node-3 from hot mirrors (simulating Phase 4 SIGKILL / Phase 5
        // recovery): surviving hot mirror node-2 MUST see degraded state.
        let mut degraded_wire = WireRangeOwnership::from_range(&healthy);
        degraded_wire.hot_mirror_replicas = vec!["node-2".to_string()];
        degraded_wire.ownership_epoch += 1;
        coord.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: degraded_wire,
        });
        assert!(coord.catalog_has_degraded_ranges());
        assert!(coord.checkpoint_recovery_pending());
        assert_eq!(coord.checkpoint_quiet_period(), None);

        // Restore node-3 into hot mirrors: degraded deferral clears immediately.
        let mut recovered_wire = WireRangeOwnership::from_range(&healthy);
        recovered_wire.ownership_epoch += 2;
        coord.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: recovered_wire,
        });
        assert!(!coord.catalog_has_degraded_ranges());
        assert!(!coord.checkpoint_recovery_pending());
    }

    #[test]
    fn owner_cursor_requires_contiguous_commits_and_current_authority() {
        let mut state = RangeMirrorState::new();
        state.record_owner_batch(4, 2, 159, 159);
        state.record_owner_batch(4, 2, 261, 102);
        state.record_owner_batch(5, 3, 281, 2);
        state.record_owner_batch(3, 3, 279, 18);
        state.record_owner_batch(5, 1, 279, 18);
        assert_eq!(state.applier.last_applied_lsn(), 261);
        assert_eq!((state.last_term, state.last_epoch), (4, 2));
        state.record_owner_batch(5, 3, 279, 18);
        assert_eq!(state.applier.last_applied_lsn(), 279);
        let mut restarted = RangeMirrorState::new();
        restarted.record_owner_batch(5, 3, 281, 2);
        assert_eq!(restarted.applier.last_applied_lsn(), 0);
    }

    #[tokio::test]
    async fn mirror_quorum_timeout_does_not_cancel_delivery_or_report_a_definite_fence() {
        use tokio::sync::oneshot::channel;

        let (slow, first) = channel();
        let (fenced, second) = channel();
        fenced
            .send(MirrorShipOutcome::Fenced("epoch".into()))
            .unwrap();
        let (release, pause) = channel();
        let delivery = tokio::spawn(async move {
            pause.await.unwrap();
            slow.send(MirrorShipOutcome::Accepted).is_err()
        });
        let mut failures = Vec::new();
        let wait = wait_for_mirror_acks(vec![first, second], 1, Duration::from_millis(50), |e| {
            failures.push(e)
        });
        let result = tokio::time::timeout(Duration::from_secs(10), wait)
            .await
            .expect("the writer must stop waiting before the delayed mirror replies");
        assert_eq!(result, (0, None));
        assert_eq!(failures, ["mirror acknowledgement timeout"]);
        release.send(()).unwrap();
        assert!(delivery.await.unwrap());
    }

    #[tokio::test]
    async fn one_epoch_fence_cannot_authorize_rollback_after_another_ack_was_lost() {
        use tokio::sync::oneshot::channel;
        for outcome in [
            None,
            Some(MirrorShipOutcome::Failed("lost reply".into())),
            Some(MirrorShipOutcome::Fenced("epoch".into())),
        ] {
            let definite = matches!(outcome, Some(MirrorShipOutcome::Fenced(_)));
            let (a, first) = channel();
            let (b, second) = channel();
            a.send(MirrorShipOutcome::Fenced("epoch".into())).unwrap();
            if let Some(msg) = outcome {
                b.send(msg).unwrap();
            } else {
                drop(b);
            }
            let (acks, fence) =
                wait_for_mirror_acks(vec![first, second], 1, Duration::from_secs(1), |_| {}).await;
            assert_eq!(acks, 0);
            assert_eq!(fence.is_some(), definite);
        }
    }

    #[tokio::test]
    async fn mirror_quorum_accepts_any_peer_and_preserves_failures_and_fences() {
        use tokio::sync::oneshot::channel;

        let (slow, first) = channel();
        let (fast, second) = channel();
        fast.send(MirrorShipOutcome::Accepted).unwrap();
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let result =
            wait_for_mirror_acks(vec![first, second], 1, timeout, |_| unreachable!()).await;
        assert_eq!(result, (1, None));
        assert!(slow.is_closed());

        let (lost, first) = channel();
        let (failed, second) = channel();
        let (fenced, third) = channel();
        let (ok, fourth) = channel();
        drop(lost);
        failed
            .send(MirrorShipOutcome::Failed("timeout".into()))
            .unwrap();
        fenced
            .send(MirrorShipOutcome::Fenced("epoch".into()))
            .unwrap();
        let mut failures = Vec::new();
        let wait = wait_for_mirror_acks(vec![first, second, third, fourth], 2, timeout, |e| {
            failures.push(e)
        });
        let (result, ()) = tokio::join!(wait, async {
            tokio::task::yield_now().await;
            ok.send(MirrorShipOutcome::Accepted).unwrap();
        });
        assert_eq!(result, (1, Some("epoch".into())));
        assert_eq!(failures, ["timeout"]);
    }

    #[test]
    fn parse_cluster_peers_supports_rich_and_simple_specs() {
        let rich = parse_cluster_peers(
            "n1=grpc=127.0.0.1:5001;http=127.0.0.1:8001;wire=127.0.0.1:7001,n2=grpc=http://127.0.0.1:5002;http=http://127.0.0.1:8002,w1=grpc=127.0.0.1:5003;witness",
        )
        .expect("parse rich");
        assert_eq!(rich.len(), 3);
        assert_eq!(rich[0].grpc_addr, "http://127.0.0.1:5001");
        assert_eq!(rich[0].http_addr, "http://127.0.0.1:8001");
        assert_eq!(rich[0].redwire_addr, "127.0.0.1:7001");
        assert!(!rich[0].is_witness);
        assert!(rich[2].is_witness);

        let simple = parse_cluster_peers("n1=127.0.0.1:5001,w1=127.0.0.1:5002|witness")
            .expect("parse simple");
        assert_eq!(simple.len(), 2);
        assert!(!simple[0].is_witness);
        assert!(simple[1].is_witness);
    }

    #[test]
    fn wire_range_ownership_round_trips_bounds_epoch_and_replicas() {
        let range = RangeOwnership::establish(
            CollectionId::new("orders").unwrap(),
            RangeId::new(2),
            ShardKeyMode::Hash,
            RangeBounds::new(
                RangeBound::key(5461u16.to_be_bytes()),
                RangeBound::key(10922u16.to_be_bytes()),
            )
            .unwrap(),
            node_identity_for_id("node-2"),
            [
                node_identity_for_id("node-3"),
                node_identity_for_id("node-1"),
            ],
            PlacementMetadata::with_replication_factor(3),
        )
        .transfer_to(
            node_identity_for_id("node-3"),
            [node_identity_for_id("node-1")],
        );

        let wire = WireRangeOwnership::from_range(&range);
        assert_eq!(wire.slot_start, 5461);
        assert_eq!(wire.slot_end, 10922);
        assert_eq!(wire.owner_id, "node-3");
        assert_eq!(wire.ownership_epoch, 2);
        assert_eq!(wire.catalog_version, 2);

        let restored = wire.to_range_ownership().expect("restore");
        assert_eq!(restored.owner(), range.owner());
        assert_eq!(restored.epoch(), range.epoch());
        assert_eq!(restored.version(), range.version());
        assert_eq!(restored.bounds(), range.bounds());
    }

    #[test]
    fn entity_id_node_tags_are_unique_and_non_zero() {
        let peers = vec![
            ClusterPeerInfo::data("node-1", "127.0.0.1:5001", "127.0.0.1:8001", ""),
            ClusterPeerInfo::data("node-2", "127.0.0.1:5002", "127.0.0.1:8002", ""),
            ClusterPeerInfo::data("node-3", "127.0.0.1:5003", "127.0.0.1:8003", ""),
        ];
        let t1 = ClusterConfig::new("c", "node-1", "127.0.0.1:5001", "", "", peers.clone())
            .entity_id_node_tag();
        let t2 = ClusterConfig::new("c", "node-2", "127.0.0.1:5002", "", "", peers.clone())
            .entity_id_node_tag();
        let t3 =
            ClusterConfig::new("c", "node-3", "127.0.0.1:5003", "", "", peers).entity_id_node_tag();
        assert_eq!((t1, t2, t3), (1, 2, 3));
    }

    #[test]
    fn lagging_active_mirror_grace_prevents_checkpoint_snapshot_storm() {
        // Restarted / empty mirror (`rep_lsn == 0`) heals rapidly.
        assert_eq!(
            active_mirror_stall_grace(0, 600),
            Duration::from_millis(250)
        );
        assert_eq!(
            active_mirror_stall_grace(0, 3_000),
            Duration::from_millis(250)
        );
        // Active live mirror (`rep_lsn > 0`) must NEVER trigger a snapshot
        // reset storm during a ~500ms automatic checkpoint or bulk burst.
        assert_eq!(
            active_mirror_stall_grace(1_953, 600),
            Duration::from_millis(5_000)
        );
        assert_eq!(
            active_mirror_stall_grace(1_953, 3_000),
            Duration::from_millis(9_000)
        );
    }

    #[test]
    fn wire_tiering_policy_validates_and_round_trips() {
        let valid = WireTieringPolicy {
            collection: "telemetry".to_string(),
            replication_factor: Some(2),
            compress_third_replica: false,
            enabled: true,
            data_shards: 2,
            parity_shards: 1,
            seal_interval_ms: 5_000,
            min_rows: 10,
            retain_archives_max: 2,
            auto_split_rows: 1_000,
        };
        assert!(valid.validate().is_ok());
        let encoded = serde_json::to_string(&valid).expect("serialize policy");
        let decoded: WireTieringPolicy =
            serde_json::from_str(&encoded).expect("deserialize policy");
        assert_eq!(decoded, valid);

        let legacy: WireTieringPolicy =
            serde_json::from_str(r#"{"collection":"orders"}"#).expect("legacy policy");
        assert_eq!(legacy.replication_factor, None);
        assert!(!legacy.compress_third_replica);
        assert!(!encoded.contains("compress_third_replica"));
        let mut dense = valid.clone();
        dense.compress_third_replica = true;
        assert!(dense.validate().is_err());
        dense.replication_factor = None;
        assert!(dense.validate().is_err());
        dense.replication_factor = Some(3);
        assert!(dense.validate().is_ok());
        assert_eq!(
            serde_json::from_slice::<WireTieringPolicy>(&serde_json::to_vec(&dense).unwrap())
                .unwrap(),
            dense
        );
        assert!(!serde_json::to_string(&legacy)
            .expect("serialize legacy policy")
            .contains("replication_factor"));
        let mut invalid = valid.clone();
        invalid.replication_factor = Some(0);
        assert!(invalid.validate().is_err());

        // Empty collection must be rejected.
        let mut empty_coll = valid.clone();
        empty_coll.collection = "   ".to_string();
        assert!(empty_coll.validate().is_err());

        // Invalid Reed-Solomon scheme (0 parity shards with seal_interval_ms > 0) rejected.
        let mut bad_rs = valid.clone();
        bad_rs.parity_shards = 0;
        assert!(bad_rs.validate().is_err());

        // Split-only policy (seal_interval_ms == 0, k == 0, m == 0) is valid.
        let split_only = WireTieringPolicy {
            collection: "hot_events".to_string(),
            replication_factor: None,
            compress_third_replica: false,
            enabled: true,
            data_shards: 0,
            parity_shards: 0,
            seal_interval_ms: 0,
            min_rows: 1,
            retain_archives_max: 0,
            auto_split_rows: 500,
        };
        assert!(split_only.validate().is_ok());
    }

    #[test]
    fn transient_epoch_transition_error_classifier_distinguishes_rebalance_from_lease_loss() {
        assert!(is_transient_epoch_transition_error(&RedDBError::Query(
            "read-only violation: range telemetry/6 fenced by hot-mirror replica: stale ownership epoch 1 < catalog epoch 2".to_string()
        )));
        assert!(is_transient_epoch_transition_error(&RedDBError::ReadOnly(
            "range telemetry/6 fenced by hot-mirror replica: stale ownership epoch".to_string()
        )));
        // Quorum lease expiry must NEVER be masked as a transient rebalance retry.
        assert!(!is_transient_epoch_transition_error(&RedDBError::ReadOnly(
            "cluster owner lease expired for telemetry/6 — self-fenced until quorum is restored"
                .to_string()
        )));
        assert!(!is_transient_epoch_transition_error(&RedDBError::Query(
            "syntax error near FROM".to_string()
        )));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scatter_never_returns_a_mismatched_partition_after_retries() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::SupervisorConfig;
        use crate::replication::FailoverProfile;

        // Two stable but incompatible catalogs. The peer reports range 2
        // while ingress needs range 1, even on the very last RPC.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let url = format!("http://{addr}");
        let coll = CollectionId::new("orders").unwrap();
        let node = |name: &str, id: u64| {
            let rt = RedDBRuntime::in_memory().unwrap();
            rt.execute_query("CREATE TABLE orders (id BIGINT PRIMARY KEY)")
                .unwrap();
            let sup = SupervisorNode::new_data(
                rt.clone(),
                SupervisorConfig::from_failover_profile(
                    name,
                    &url,
                    vec![],
                    FailoverProfile::AGGRESSIVE,
                ),
            );
            let peers = vec![ClusterPeerInfo::data("b", &url, "", "")];
            let config = ClusterConfig::new("cluster", name, &url, "", "", peers);
            let coord = LiveClusterCoordinator::new(config, sup);
            coord
                .attach_runtime(rt, tokio::runtime::Handle::current())
                .unwrap();
            coord
                .catalog
                .write()
                .apply_update(RangeOwnership::establish(
                    coll.clone(),
                    RangeId::new(id),
                    ShardKeyMode::Hash,
                    RangeBounds::full(),
                    node_identity_for_id("b"),
                    [],
                    PlacementMetadata::with_replication_factor(1),
                ))
                .unwrap();
            coord
        };
        let ingress = node("a", 1);
        let peer = node("b", 2);
        let server = RedDBGrpcServer::with_options(
            peer.runtime_ref().unwrap().clone(),
            GrpcServerOptions {
                bind_addr: addr,
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                require_auth: false,
                ..AuthConfig::default()
            })),
        )
        .with_supervisor(Arc::clone(peer.supervisor()));
        let task = tokio::spawn(async move { server.serve_on(listener).await.unwrap() });
        let count = || {
            ingress.execute_scatter_read(
                &coll,
                "SELECT COUNT(*) FROM orders",
                &[],
                None,
                true,
                false,
                None,
                false,
            )
        };
        let result = count();
        assert!(
            matches!(result, Err(RedDBError::Query(ref msg)) if msg == SCATTER_UNAVAILABLE),
            "expected a retryable read failure, got {result:?}"
        );
        *peer.catalog.write() = ingress.catalog_snapshot();
        assert_eq!(extract_count_star(&count().unwrap()), Some(0));
        task.abort();
    }

    #[test]
    fn forwarded_native_rows_keep_nested_json_and_unsigned_time() {
        let mut result = build_count_star_result("", 1);
        let row = &mut result.result.records[0];
        let time = Value::UnsignedInteger(1_796_602_200_000_000_000);
        let body = Value::Json(br#"{"visits":[1,2]}"#.to_vec());
        row.set("timestamp", time.clone());
        row.set("body", body.clone());
        row.set("visits", Value::Json(b"[1,2]".to_vec()));
        let reply = encode_runtime_result_to_forward_reply(result).unwrap();
        let decoded = decode_forward_reply_to_runtime_result("", reply).unwrap();
        let row = &decoded.result.records[0];
        assert_eq!(row.get("timestamp"), Some(&time));
        assert_eq!(row.get("count"), Some(&Value::Integer(1)));
        assert_eq!(row.get("body").unwrap().to_json(), body.to_json());
        assert_eq!(row.get("visits").unwrap().to_json().to_string(), "[1,2]");
    }

    #[test]
    fn damaged_forwarding_never_looks_like_an_empty_or_partial_result() {
        assert!(decode_values_json(b"[1,").is_err());
        let mut reply =
            encode_runtime_result_to_forward_reply(build_count_star_result("", 1)).unwrap();
        assert!(!String::from_utf8_lossy(&reply.rows_json).contains("unsigned"));
        reply.rows_json = br#"{"columns":["count"],"rows":[{"count":1},null]}"#.to_vec();
        assert!(decode_forward_reply_to_runtime_result("", reply.clone()).is_err());
        reply.rows_json.clear();
        assert!(decode_forward_reply_to_runtime_result("", reply).is_err());
    }

    #[test]
    fn count_rejects_missing_or_ambiguous_partial_results() {
        let mut result = build_count_star_result("", 0);
        assert_eq!(checked_count_star(&result).unwrap(), 0);
        result.result.push(result.result.records[0].clone());
        assert!(checked_count_star(&result).is_err());
        result.result.records.clear();
        let reply = encode_runtime_result_to_forward_reply(result).unwrap();
        let empty = decode_forward_reply_to_runtime_result("", reply).unwrap();
        assert!(checked_count_star(&empty).is_err());
    }

    #[test]
    fn scatter_kv_uses_the_real_key_even_when_omitted_or_shadowed() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE KV "kv""#).unwrap();
        let key_in = |lower: bool| {
            (0..100)
                .map(|n| format!("pedido{n}"))
                .find(|s| (hash_shard_key_to_slot(s.as_bytes()).value() < 8192) == lower)
                .unwrap()
        };
        let owned = key_in(true);
        let mirrored = key_in(false);
        for (key, value) in [(&owned, &mirrored), (&mirrored, &owned)] {
            rt.execute_query(&format!(
                r#"INSERT INTO "kv" KV (key,value) VALUES ('{key}','{value}')"#
            ))
            .unwrap();
        }
        // The older placement advertises "id". Only the lower half belongs to us.
        let (coord, lower, _) = two_mirrored_ranges(rt.clone());
        assert!(coord.runtime.set(rt).is_ok());
        coord.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
            ranges: vec![WireRangeOwnership::from_range(&lower.transfer_to(
                coord.local_identity.clone(),
                [node_identity_for_id("node-3")],
            ))],
        });
        let read = |sql: &str| {
            coord
                .intercept_query(sql, &[], None, 0, true)
                .unwrap_or_else(|err| panic!("{sql}: {err}"))
                .unwrap_or_else(|| panic!("expected a scatter leg for {sql}"))
        };
        let count = read(r#"SELECT COUNT(*) FROM "kv""#);
        assert_eq!(extract_count_star(&count), Some(1));
        let all = read(r#"SELECT * FROM "kv""#);
        assert_eq!(all.result.records.len(), 1);
        assert_eq!(
            all.result.records[0].get("key"),
            Some(&Value::text(owned.as_str()))
        );
        for (projection, field) in [
            (r#""value""#, "value"),
            (r#""value" AS "key""#, "key"),
            (r#""value" AS "__reddb_shard_key""#, "__reddb_shard_key"),
        ] {
            let result = read(&format!(r#"SELECT {projection} FROM "kv" LIMIT 1"#));
            assert_eq!(result.result.records.len(), 1);
            let record = &result.result.records[0];
            assert_eq!(record.get(field), Some(&Value::text(mirrored.as_str())));
            assert!(record.iter_fields().all(|(name, _)| {
                !name.starts_with("__reddb_shard_key") || name.as_ref() == field
            }));
            assert!(result
                .result
                .columns
                .iter()
                .all(|name| { !name.starts_with("__reddb_shard_key") || name == field }));
            if field != "key" {
                assert!(record.get("key").is_none());
            }
        }
    }

    #[test]
    fn scatter_retries_after_a_local_install_finishes() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3)"#)
            .unwrap();
        let (coord, lower, upper) = two_mirrored_ranges(rt.clone());
        assert!(coord.runtime.set(rt).is_ok());
        coord.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
            ranges: [lower, upper]
                .iter()
                .map(|range| {
                    WireRangeOwnership::from_range(&range.transfer_to(
                        coord.local_identity.clone(),
                        [node_identity_for_id("node-3")],
                    ))
                })
                .collect(),
        });
        let count = |local_only| {
            coord.execute_scatter_read(
                &CollectionId::new("kv").unwrap(),
                r#"SELECT COUNT(*) FROM "kv""#,
                &[],
                None,
                true,
                false,
                None,
                local_only,
            )
        };
        let installs = &coord.snapshot_installs;
        installs.begin(None, "kv", 0, 8192).unwrap();
        assert!(matches!(
            count(true),
            Err(RedDBError::Query(msg)) if msg == SCATTER_UNAVAILABLE
        ));
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(10));
                installs.finish(None, "kv", 0, 8192).unwrap();
            });
            assert_eq!(extract_count_star(&count(false).unwrap()), Some(2));
        });
    }

    #[test]
    fn scatter_partition_is_exact_rejects_overlap_double_count_and_missing_ranges() {
        let all: BTreeSet<u64> = [1, 2, 3, 4].into_iter().collect();
        // Exact disjoint partition across local + 2 remote owners.
        assert!(scatter_partition_is_exact(&[1], &[&[2, 4], &[3]], &all));
        // Double-counted range 4 (local stale catalog still owned 4, remote already owns 4).
        assert!(!scatter_partition_is_exact(&[1, 4], &[&[2, 4], &[3]], &all));
        // Double-counted range 4 across two remote owners.
        assert!(!scatter_partition_is_exact(&[1], &[&[2, 4], &[3, 4]], &all));
        // Missing range 4 (remote owner not yet updated after rebalance).
        assert!(!scatter_partition_is_exact(&[1], &[&[2], &[3]], &all));
        // Unexpected newly-split range 5 reported by fresher remote peer.
        assert!(!scatter_partition_is_exact(&[1], &[&[2, 5], &[3, 4]], &all));
    }

    #[test]
    fn rebalance_spreads_remainders_only_when_it_improves_global_load() {
        let peers = ["n1", "n2", "n3"].map(str::to_string);
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = CollectionId::new("orders").expect("orders");
        for name in ["orders", "events", "metrics"] {
            let collection = CollectionId::new(name).expect("collection");
            for (idx, owner) in ["n1", "n2", "n3", "n1"].iter().enumerate() {
                let lower = idx as u16 * 4096;
                let mirror = ["n2", "n3", "n1", "n3"][idx];
                let range = RangeOwnership::establish(
                    collection.clone(),
                    RangeId::new(idx as u64 + 1),
                    ShardKeyMode::Hash,
                    RangeBounds::new(
                        RangeBound::key(lower.to_be_bytes()),
                        RangeBound::key((lower + 4096).to_be_bytes()),
                    )
                    .expect("range bounds"),
                    node_identity_for_id(owner),
                    [node_identity_for_id(mirror)],
                    PlacementMetadata::with_replication_factor(2),
                );
                catalog.apply_update(range).expect("place range");
            }
            if name == "orders" {
                assert_eq!(next_rebalance_move(&catalog, &orders, &peers), None);
            }
        }
        // Every collection is already locally balanced at 2/1/1. Transfer
        // to a current mirror, not the last range (which would need a new copy).
        for (name, id, target) in [("orders", 1, "n2"), ("events", 4, "n3")] {
            let collection = CollectionId::new(name).expect("collection");
            assert_eq!(
                next_rebalance_move(&catalog, &collection, &peers),
                Some((id, target.to_string()))
            );
            let old = catalog
                .range(&collection, RangeId::new(id))
                .expect("source");
            let moved = old.transfer_to(node_identity_for_id(target), [old.owner().clone()]);
            catalog.apply_update(moved).expect("transfer range");
        }
        let metrics = CollectionId::new("metrics").expect("metrics");
        assert_eq!(next_rebalance_move(&catalog, &metrics, &peers), None);
    }

    #[test]
    fn rebalance_target_proven_caught_up_requires_backfill_on_quorum_lag_and_fresh_splits() {
        // Non-replica always needs backfill.
        assert!(!rebalance_target_proven_caught_up(false, 30, 30));
        // Freshly split child (owner_lsn == 0) inherits rows from parent -> must backfill from old owner.
        assert!(!rebalance_target_proven_caught_up(true, 0, 0));
        // Hot-mirror lagging under RF=3 QUORUM -> must backfill from old owner before cutover.
        assert!(!rebalance_target_proven_caught_up(true, 30, 27));
        // Hot-mirror proven caught up to authoritative owner watermark -> zero-copy cutover allowed.
        assert!(rebalance_target_proven_caught_up(true, 30, 30));
        assert!(rebalance_target_proven_caught_up(true, 30, 31));
    }

    #[test]
    fn stack_integer_formatting_matches_std_to_string_byte_for_byte() {
        let mut buf = [0u8; 24];
        for n in [
            i64::MIN,
            -9_999_999_999,
            -1,
            0,
            1,
            42,
            1_700_000_000_000_000_000,
            i64::MAX,
        ] {
            assert_eq!(fmt_i64_stack(n, &mut buf), n.to_string().as_bytes());
        }
        for u in [0u64, 1, 42, 1_700_000_000_000_000_000, u64::MAX] {
            assert_eq!(fmt_u64_stack(u, &mut buf), u.to_string().as_bytes());
        }
    }

    pub(super) fn two_mirrored_ranges(
        runtime: RedDBRuntime,
    ) -> (Arc<LiveClusterCoordinator>, RangeOwnership, RangeOwnership) {
        mirrored_ranges_with_inventory(runtime, None, None)
    }

    pub(super) fn mirrored_ranges_with_inventory(
        runtime: RedDBRuntime,
        inventory: Option<String>,
        standby: Option<ClusterPeerInfo>,
    ) -> (Arc<LiveClusterCoordinator>, RangeOwnership, RangeOwnership) {
        let mut peers = vec![
            ClusterPeerInfo::data("node-1", "127.0.0.1:5001", "127.0.0.1:8001", ""),
            ClusterPeerInfo::data("node-2", "127.0.0.1:5002", "127.0.0.1:8002", ""),
            ClusterPeerInfo::data("node-3", "127.0.0.1:5003", "127.0.0.1:8003", ""),
        ];
        let sup_peers: Vec<_> = peers
            .iter()
            .map(ClusterPeerInfo::to_supervisor_peer)
            .collect();
        let sup = SupervisorNode::new_data_with_inventory(
            runtime,
            crate::replication::supervisor::SupervisorConfig::from_failover_profile(
                "node-1",
                "127.0.0.1:5001",
                sup_peers,
                crate::replication::FailoverProfile::AGGRESSIVE,
            ),
            inventory,
        );
        peers.extend(standby);
        let cfg = ClusterConfig::new(
            "test-cluster",
            "node-1",
            "127.0.0.1:5001",
            "http://127.0.0.1:8001",
            "",
            peers,
        );
        let coord = LiveClusterCoordinator::new(cfg, sup);

        let coll = CollectionId::new("kv").unwrap();
        let r0 = RangeOwnership::establish(
            coll.clone(),
            RangeId::new(0),
            ShardKeyMode::Hash,
            RangeBounds::new(
                RangeBound::key(0u16.to_be_bytes()),
                RangeBound::key(8192u16.to_be_bytes()),
            )
            .unwrap(),
            node_identity_for_id("node-2"),
            [
                node_identity_for_id("node-1"),
                node_identity_for_id("node-3"),
            ],
            PlacementMetadata::with_replication_factor(3),
        );
        let r1 = RangeOwnership::establish(
            coll.clone(),
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::new(
                RangeBound::key(8192u16.to_be_bytes()),
                RangeBound::key(16384u16.to_be_bytes()),
            )
            .unwrap(),
            node_identity_for_id("node-2"),
            [
                node_identity_for_id("node-3"),
                node_identity_for_id("node-1"),
            ],
            PlacementMetadata::with_replication_factor(3),
        );
        coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
            collection: "kv".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![
                WireRangeOwnership::from_range(&r0),
                WireRangeOwnership::from_range(&r1),
            ],
            time_bucket_ns: None,
        });

        (coord, r0, r1)
    }

    #[test]
    fn catalog_replay_evicts_only_ranges_still_unowned_at_commit() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#)
            .unwrap();
        let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
        // No Tokio handle. Run any eviction synchronously, including one
        // triggered by an intermediate placement during control-log replay.
        assert!(peer.runtime.set(rt.clone()).is_ok());
        let image = |range: &RangeOwnership| {
            let wire = WireRangeOwnership::from_range(range);
            let mut rows: Vec<_> = peer
                .snapshot_rows(&rt.db().store(), &wire, 1)
                .unwrap()
                .into_iter()
                .map(|row| (row.entity_id, row.entity_bytes.unwrap()))
                .collect();
            rows.sort_unstable_by_key(|row| row.0);
            rows
        };
        let before_lower = image(&lower);
        let before_upper = image(&upper);
        assert_eq!((before_lower.len(), before_upper.len()), (2, 2));

        let local = peer.local_identity.clone();
        let other = node_identity_for_id("node-3");
        let removed = lower.update_replicas([other.clone()]);
        let rejoined = removed.update_replicas([local.clone(), other.clone()]);
        let promoted = rejoined.transfer_to(local, [lower.owner().clone(), other.clone()]);
        let departed = promoted.transfer_to(lower.owner().clone(), [other]);
        let entry = |index, range: &RangeOwnership| reddb_file::DurableControlPlaneEntry {
            index,
            term: 1,
            kind: DurableControlPlaneKind::OwnershipTransition,
            payload: serde_json::to_vec(&ClusterCatalogEvent::UpdateRange {
                range: WireRangeOwnership::from_range(range),
            })
            .unwrap(),
        };
        let entries = [
            entry(1, &removed),
            entry(2, &rejoined),
            entry(3, &promoted),
            entry(4, &departed),
        ];
        let current = || {
            peer.catalog
                .read()
                .range(lower.collection(), lower.range_id())
                .map(WireRangeOwnership::from_range)
        };

        // Only the first three entries were committed when this node restarted.
        peer.apply_committed_entries(3, &entries);
        assert_eq!(current(), Some(WireRangeOwnership::from_range(&promoted)));
        assert_eq!(image(&lower), before_lower);
        assert_eq!(image(&upper), before_upper);
        assert_eq!(peer.evicted_range_rows_total(), 0);

        // A later, committed departure must still reclaim just the lower half.
        peer.apply_committed_entries(4, &entries);
        assert_eq!(current(), Some(WireRangeOwnership::from_range(&departed)));
        assert!(image(&lower).is_empty());
        assert_eq!(image(&upper), before_upper);
        assert_eq!(peer.evicted_range_rows_total(), before_lower.len() as u64);
    }

    #[test]
    fn replaying_a_departure_and_its_replacement_evicts_only_the_displaced_rows() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#)
            .unwrap();
        let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
        assert!(peer.runtime.set(rt.clone()).is_ok());
        let local_owner = lower.transfer_to(
            peer.local_identity.clone(),
            [lower.owner().clone(), node_identity_for_id("node-3")],
        );
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&local_owner),
        });
        let departed =
            local_owner.transfer_to(lower.owner().clone(), [node_identity_for_id("node-3")]);
        let full = departed.update_replicas([
            node_identity_for_id("node-3"),
            node_identity_for_id("node-4"),
        ]);
        // Both commits arrived while this node was offline. It owns neither
        // placement, and no longer has a vacancy to fill.
        let mut pending = Evictions::new();
        peer.apply_catalog_change(
            ClusterCatalogEvent::FailoverRanges {
                ranges: vec![WireRangeOwnership::from_range(&departed)],
            },
            &mut pending,
        );
        peer.apply_catalog_change(
            ClusterCatalogEvent::UpdateRange {
                range: WireRangeOwnership::from_range(&full),
            },
            &mut pending,
        );
        peer.schedule_evictions(pending);
        let rows = |range| {
            peer.snapshot_rows(&rt.db().store(), &WireRangeOwnership::from_range(range), 1)
                .unwrap()
                .len()
        };
        assert_eq!(rows(&lower), 0);
        assert_eq!(rows(&upper), 2);
        assert_eq!(peer.evicted_range_rows_total(), 2);
    }

    #[test]
    fn delayed_eviction_preserves_staged_snapshot_before_admission_and_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("staged.rdb");
        for restart in [false, true] {
            let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
            if !restart {
                rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                    .unwrap();
            }
            let (peer, lower, _) = two_mirrored_ranges(rt.clone());
            assert!(peer.runtime.set(rt.clone()).is_ok());
            // Two successive owner losses leave the range on node-2 alone.
            let prior = lower.transfer_to(peer.local_identity.clone(), [lower.owner().clone()]);
            peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
                ranges: vec![WireRangeOwnership::from_range(&prior)],
            });
            let vacant = prior.transfer_to(lower.owner().clone(), []);
            let wire = WireRangeOwnership::from_range(&vacant);
            let mut delayed = Evictions::new();
            peer.apply_catalog_change(
                ClusterCatalogEvent::FailoverRanges {
                    ranges: vec![wire.clone()],
                },
                &mut delayed,
            );
            assert_eq!(delayed.len(), 1);
            let epoch = wire.ownership_epoch;
            if !restart {
                let mut rows = Vec::new();
                for id in 1..=1024 {
                    let key = value_to_shard_key_bytes(&Value::Integer(id));
                    if hash_shard_key_to_slot(&key).value() < wire.slot_end {
                        let mut row = mirror_row(id as u64, epoch);
                        row.lsn = rows.len() as u64 + 1;
                        rows.push(row);
                        if rows.len() == 19 {
                            break;
                        }
                    }
                }
                assert_eq!(rows.len(), 19);
                let ack = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
                    owner_id: wire.owner_id.clone(),
                    is_range_snapshot: true,
                    reset_range_before_apply: true,
                    snapshot_final: true,
                    snapshot_watermark_lsn: 21,
                    ..mirror_batch(&rows, epoch)
                });
                assert!(ack.accepted, "{}", ack.error);
            }
            // The copying RPC succeeded, but placement still says NoCopy.
            let count = || {
                peer.snapshot_rows(&rt.db().store(), &wire, epoch)
                    .unwrap()
                    .len()
            };
            assert_eq!(count(), 19);
            peer.schedule_evictions(delayed);
            assert_eq!(count(), 19);
            assert_eq!(peer.evicted_range_rows_total(), 0);
            assert!(peer.promotion_watermark(&vacant, "node-1").is_none());
            if restart {
                let joined = vacant.update_replicas([peer.local_identity.clone()]);
                let replaced = joined.update_replicas([
                    node_identity_for_id("node-3"),
                    node_identity_for_id("node-4"),
                ]);
                for range in [joined, replaced] {
                    peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                        range: WireRangeOwnership::from_range(&range),
                    });
                }
                assert_eq!(count(), 0, "a subsequent replacement can reclaim the rows");
                assert_eq!(peer.evicted_range_rows_total(), 19);
            }
        }
    }

    #[test]
    fn repair_cursor_wraps_when_filling_a_vacancy_reorders_ranges() {
        let (_, lower, upper) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let live = BTreeSet::from(["node-1".into(), "node-2".into(), "node-3".into()]);
        let order = |upper, cursor| {
            repair_order(vec![lower.clone(), upper], &live, cursor)
                .map(|(index, range)| (index, range.range_id().value()))
                .collect::<Vec<_>>()
        };
        let vacant = upper.update_replicas([node_identity_for_id("node-1")]);
        assert_eq!(order(vacant, 0), [(0, 1), (1, 0)]);
        // After the first repair, range 0 moves before the saved index.
        assert_eq!(order(upper.clone(), 1), [(1, 1), (0, 0)]);
        assert_eq!(order(upper, 3), [(0, 0), (1, 1)]);
    }

    #[test]
    fn repair_counts_live_destinations_before_catalog_vacancies() {
        let (_, range, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let live = BTreeSet::from(["node-1".to_owned(), "node-2".to_owned()]);
        let lost = range.update_replicas([node_identity_for_id("node-3")]);
        let vacant = range.update_replicas([node_identity_for_id("node-1")]);
        assert!(repair_priority(&lost, &live) < repair_priority(&vacant, &live));

        let mut restored = live;
        restored.insert("node-3".to_owned());
        assert!(repair_priority(&vacant, &restored) < repair_priority(&range, &restored));
    }

    #[test]
    fn only_the_owner_probes_required_mirrors_during_recovery() {
        let (coord, range, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let mirror = node_identity_for_id("node-3");
        let peers = |r: &RangeOwnership, policy| {
            coord.degraded_write_peers(r.collection(), r.range_id(), r.epoch(), policy)
        };
        let apply = |r: &RangeOwnership| {
            coord.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                range: WireRangeOwnership::from_range(r),
            });
        };
        let remote = range.update_replicas(vec![mirror.clone()]);
        apply(&remote);
        assert!(peers(&remote, CommitPolicy::Quorum).is_empty());

        let local = remote.transfer_to(coord.local_identity.clone(), [mirror.clone()]);
        apply(&local);
        assert_eq!(peers(&local, CommitPolicy::Quorum), [mirror.clone()]);
        assert!(peers(&local, CommitPolicy::Local).is_empty());
        assert!(peers(&remote, CommitPolicy::Quorum).is_empty());

        let restored = local.update_replicas([mirror, node_identity_for_id("node-2")]);
        apply(&restored);
        assert!(peers(&restored, CommitPolicy::Quorum).is_empty());
    }

    #[tokio::test]
    async fn interrupted_snapshot_stays_fenced_after_restart() {
        const CHILD_DB: &str = "REDDB_TEST_INTERRUPTED_RANGE_DB";
        let dir = tempfile::tempdir().unwrap();
        let child = std::env::var_os(CHILD_DB);
        let path = child
            .clone()
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| dir.path().join("mirror.rdb"));
        if child.is_none() {
            let run = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "cluster::live_coordinator::tests::interrupted_snapshot_stays_fenced_after_restart", "--nocapture"])
                .env(CHILD_DB, &path)
                .output().unwrap();
            assert_eq!(
                run.status.code(),
                Some(86),
                "{}",
                String::from_utf8_lossy(&run.stderr)
            );
        }
        let rt = RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(path)
                .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                .unwrap(),
        )
        .unwrap();
        if child.is_some() {
            rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                .unwrap();
        }
        let (peer, _, _) = two_mirrored_ranges(rt.clone());
        peer.attach_runtime(rt.clone(), tokio::runtime::Handle::current())
            .unwrap();
        let mut reset = ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_watermark_lsn: 2,
            ..mirror_batch(&[mirror_row(1, 1)], 1)
        };
        if child.is_some() {
            let reply = peer.handle_replicate_range_batch(reset);
            assert!(reply.accepted, "{}", reply.error);
            // No destructors or graceful shutdown checkpoint.
            std::process::exit(86);
        }
        let server = crate::RedDBServer::new(rt);
        server.assert_local_collection_reads("kv", true);
        let error = peer
            .stream_range_snapshot_to_peer("kv", 0, "node-3", "127.0.0.1:0")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("snapshot incomplete"), "{error}");
        reset.snapshot_final = true;
        reset.change_records_binary =
            encode_change_batch_binary(&[mirror_row(1, 1), mirror_row(2, 1)]);
        let reply = peer.handle_replicate_range_batch(reset);
        assert!(reply.accepted, "{}", reply.error);
        assert_eq!(reply.range_applied_lsn, 2);
        server.assert_local_collection_reads("kv", false);
    }

    #[test]
    fn paged_range_reset_deletes_only_the_replaced_slots_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("paged.rdb");
        let open = || {
            RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
            )
            .unwrap()
        };
        {
            let rt = open();
            rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                .unwrap();
            rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(7)"#)
                .unwrap();
            rt.checkpoint().unwrap();
        }
        let rt = open();
        let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
        assert!(peer.runtime.set(rt.clone()).is_ok());
        let coll = rt.db().store().get_collection("kv").unwrap();
        assert!(coll.has_backing());
        let count = || {
            let mut n = 0;
            coll.try_scan_for_each(None, usize::MAX, |_| {
                n += 1;
                true
            })
            .unwrap();
            n
        };
        assert_eq!(count(), 4);
        let expected = [2, 3, 6, 7]
            .into_iter()
            .filter(|&id| {
                hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Integer(id))).value()
                    < 8192
            })
            .count();
        for (range, n) in [(lower, expected), (upper, 4 - expected)] {
            let wire = WireRangeOwnership::from_range(&range);
            let rows = peer.snapshot_rows(&rt.db().store(), &wire, 1).unwrap();
            assert_eq!(rows.len(), n);
        }
        let store = rt.db().store();
        let held = RangeCursor {
            epoch: 1,
            term: 1,
            lsn: 4,
            tail: Some([4; 32]),
        };
        for name in ["kv", "other"] {
            store.stage_range_cursor(name, 0, Some(held)).unwrap();
            store.stage_range_cursor(name, 1, Some(held)).unwrap();
        }
        let removed = peer.evict_range_slot_rows("kv", 0, 0, 8192).unwrap();
        assert_eq!(removed, expected);
        // The rows left outside the range WAL, so their position is void.
        assert_eq!(store.range_cursor("kv", 0).unwrap(), None);
        assert_eq!(store.range_cursor("other", 0).unwrap(), Some(held));
        assert_eq!(store.range_cursor("kv", 1).unwrap(), Some(held));
        assert_eq!(count(), 4 - expected);
        assert_eq!(
            peer.evict_range_slot_rows("kv", 1, 8192, 16384).unwrap(),
            4 - expected
        );
        assert_eq!(count(), 0);
    }

    #[test]
    fn live_and_snapshot_series_use_the_receivers_tag_dictionary() {
        let source = RedDBRuntime::in_memory().unwrap();
        let ddl = "CREATE TIMESERIES cpu_metrics";
        source.execute_query(ddl).unwrap();
        source
            .execute_query(
                r#"INSERT INTO cpu_metrics (metric,value,tags,timestamp)
                   VALUES ('cpu',42,{"host":"east"},1796601600000000000)"#,
            )
            .unwrap();
        let (peer, lower, _) = two_mirrored_ranges(source.clone());
        let mut wire = WireRangeOwnership::from_range(&lower);
        wire.collection = "cpu_metrics".into();
        wire.slot_end = PRODUCTION_HASH_SLOT_COUNT;
        let store = source.db().store();
        let rows = peer.snapshot_rows(&store, &wire, 1).unwrap();
        assert_eq!(rows.len(), 1);
        let live = mirror_change_entity(
            &store,
            "cpu_metrics",
            ChangeOperation::Insert,
            rows[0].entity_id,
            "timeseries",
        )
        .unwrap()
        .unwrap();
        let authority = RangeAuthority {
            range_id: 0,
            min_term: 1,
            min_ownership_epoch: 1,
        };
        for snapshot in [true, false] {
            let target = RedDBRuntime::in_memory().unwrap();
            target.execute_query(ddl).unwrap();
            // Both nodes allocated series zero, but for different hosts.
            crate::runtime::intern_timeseries_series(
                &target.db().store(),
                "cpu_metrics",
                "cpu",
                &HashMap::from([("host".to_string(), "west".to_string())]),
            )
            .unwrap();
            let apply = LogicalChangeApplier::new(0);
            if snapshot {
                apply
                    .apply_fenced_batch(&target.db(), &rows, ApplyMode::Replica, Some(&authority))
                    .unwrap();
            } else {
                let mut change = rows[0].clone();
                // A generic row envelope still carries the typed entity.
                change.entity_kind = "row".into();
                change.entity_bytes = Some(UnifiedStore::serialize_entity(
                    &live,
                    store.format_version(),
                ));
                apply
                    .apply_range_batch(&target.db(), &[change], &authority)
                    .unwrap();
            }
            for (host, count) in [("east", 1), ("west", 0)] {
                let sql =
                    format!("SELECT metric, tags FROM cpu_metrics WHERE tags.host = '{host}'");
                let result = target.execute_query(&sql).unwrap();
                assert_eq!(
                    result.result.records.len(),
                    count,
                    "{host} snapshot={snapshot}"
                );
            }
        }
    }

    fn mirror_replica() -> Arc<LiveClusterCoordinator> {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        let (coord, _, _) = two_mirrored_ranges(rt.clone());
        assert!(coord.runtime.set(rt).is_ok());
        coord
    }

    pub(super) fn mirror_row(lsn: u64, epoch: u64) -> ChangeRecord {
        use crate::replication::cdc::change_record_from_entity;
        use crate::storage::{EntityData, EntityKind, RowData, UnifiedEntity};

        let entity = UnifiedEntity::new(
            EntityId::new(lsn),
            EntityKind::TableRow {
                table: Arc::from("kv"),
                row_id: lsn,
            },
            EntityData::Row(RowData::with_names(
                vec![Value::Integer(lsn as i64)],
                vec!["id".into()],
            )),
        );
        change_record_from_entity(
            lsn,
            lsn,
            ChangeOperation::Insert,
            "kv",
            "row",
            &entity,
            crate::api::REDDB_FORMAT_VERSION,
            None,
        )
        .with_term(epoch)
        .with_range_authority(0, epoch)
    }

    fn mirror_batch(records: &[ChangeRecord], epoch: u64) -> ClusterRangeBatchRequest {
        ClusterRangeBatchRequest {
            collection: "kv".into(),
            range_id: 0,
            term: epoch,
            ownership_epoch: epoch,
            owner_id: if epoch == 1 { "node-2" } else { "node-1" }.into(),
            change_records_binary: encode_change_batch_binary(records),
            ..Default::default()
        }
    }

    fn wait_for_missing_predecessor(
        peer: &Arc<LiveClusterCoordinator>,
    ) -> std::thread::JoinHandle<ClusterRangeBatchReply> {
        let waiter = Arc::clone(peer);
        let ack = std::thread::spawn(move || {
            waiter.handle_replicate_range_batch(mirror_batch(&[mirror_row(2, 1)], 1))
        });
        let mirror = peer.range_mirror_state("kv", 0);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !mirror.state.lock().pending.contains_key(&2) {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        ack
    }

    #[test]
    fn live_wal_prioritizes_only_its_blocking_mirror_until_the_base_is_ready() {
        let peer = mirror_replica();
        peer.snapshot_installs.begin(None, "kv", 0, 8192).unwrap();
        let local = ("node-1".to_owned(), "kv".to_owned(), 0);
        assert!(!peer.blocks_live_wal(&local));
        let receiver = Arc::clone(&peer);
        let waiter = std::thread::spawn(move || {
            receiver.handle_replicate_range_batch(mirror_batch(&[mirror_row(2, 1)], 1))
        });
        let deadline = Instant::now() + Duration::from_secs(3);
        while !peer.blocks_live_wal(&local) {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert!(!peer.blocks_live_wal(&("node-3".to_owned(), "kv".to_owned(), 0)));
        assert!(!peer.blocks_live_wal(&("node-1".to_owned(), "kv".to_owned(), 1)));
        assert_eq!(peer.local_range_applied_lsn("kv", 0), 0);
        let snapshot = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_final: true,
            snapshot_watermark_lsn: 1,
            ..mirror_batch(&[mirror_row(1, 1)], 1)
        });
        assert!(snapshot.accepted, "{}", snapshot.error);
        let ack = waiter.join().unwrap();
        assert!(ack.accepted, "{}", ack.error);
        assert_eq!(ack.range_applied_lsn, 2);
        assert!(!peer.blocks_live_wal(&local));
    }

    #[test]
    fn restarting_mirror_waits_for_its_snapshot_before_acknowledging_live_wal() {
        let peer = mirror_replica();
        let ack = wait_for_missing_predecessor(&peer);
        std::thread::sleep(Duration::from_millis(650));
        let snapshot = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_final: true,
            snapshot_watermark_lsn: 1,
            ..mirror_batch(&[mirror_row(1, 1)], 1)
        });
        assert!(snapshot.accepted, "{}", snapshot.error);
        let ack = ack.join().unwrap();
        assert!(ack.accepted, "{}", ack.error);
        assert_eq!(ack.range_applied_lsn, 2);
        assert_eq!(
            peer.runtime_ref()
                .unwrap()
                .db()
                .store()
                .get_collection("kv")
                .unwrap()
                .count(),
            2
        );
    }

    #[test]
    fn newer_snapshot_cannot_acknowledge_a_waiting_write_from_an_old_epoch() {
        let peer = mirror_replica();
        let ack = wait_for_missing_predecessor(&peer);
        let snapshot = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_final: true,
            snapshot_watermark_lsn: 2,
            ..mirror_batch(&[mirror_row(1, 2)], 2)
        });
        assert!(snapshot.accepted, "{}", snapshot.error);
        let ack = ack.join().unwrap();
        assert!(
            !ack.accepted && !ack.fenced,
            "expected uncertain outcome, got {ack:?}"
        );
    }

    #[test]
    fn removed_mirror_cannot_publish_progress_after_waking_up() {
        let peer = mirror_replica();
        let ack = wait_for_missing_predecessor(&peer);
        let mirror = peer.range_mirror_state("kv", 0);
        let mut state = mirror.state.lock();
        let catalog = peer.catalog_snapshot();
        let range = catalog
            .range(&CollectionId::new("kv").unwrap(), RangeId::new(0))
            .unwrap()
            .update_replicas(vec![node_identity_for_id("node-3")]);
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&range),
        });
        state.last_epoch = 1;
        state.last_term = 1;
        state.applier.set_snapshot_watermark(1, 2);
        state.pending.clear();
        mirror.applied_cv.notify_all();
        drop(state);
        let ack = ack.join().unwrap();
        assert!(!ack.accepted && !ack.fenced);
        assert_eq!(peer.local_range_applied_lsn("kv", 0), 0);
    }

    #[test]
    fn range_snapshot_must_not_erase_newer_writes() {
        let peer = mirror_replica();
        let rows = (1..=3).map(|lsn| mirror_row(lsn, 1)).collect::<Vec<_>>();
        let reply = peer.handle_replicate_range_batch(mirror_batch(&rows, 1));
        assert!(reply.accepted, "{}", reply.error);
        let stale = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_final: true,
            snapshot_watermark_lsn: 2,
            ..mirror_batch(&[], 1)
        });
        assert!(!stale.accepted, "stale reset was acknowledged");
        assert_eq!(stale.range_applied_lsn, 3);
        let store = peer.runtime_ref().unwrap().db().store();
        assert!(store.get("kv", EntityId::new(3)).is_some());
    }

    #[test]
    fn range_snapshot_reports_pending_failure_and_preserves_the_suffix() {
        let peer = mirror_replica();
        let mut bad = mirror_row(2, 1);
        bad.entity_bytes = Some(vec![0xff]);
        let pending = mirror_batch(&[bad, mirror_row(3, 1)], 1);
        assert!(!peer.handle_replicate_range_batch(pending).accepted);
        let reply = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_final: true,
            snapshot_watermark_lsn: 1,
            ..mirror_batch(&[mirror_row(1, 1)], 1)
        });
        assert!(!reply.accepted && !reply.fenced, "unexpected ACK {reply:?}");
        assert_eq!(reply.range_applied_lsn, 1);
        let retry = peer.handle_replicate_range_batch(mirror_batch(&[mirror_row(2, 1)], 1));
        assert!(retry.accepted, "{}", retry.error);
        assert_eq!(retry.range_applied_lsn, 3);
        let store = peer.runtime_ref().unwrap().db().store();
        for id in 1..=3 {
            assert!(store.get("kv", EntityId::new(id)).is_some());
        }
    }

    #[test]
    fn range_snapshot_checks_authority_before_reset_and_restarts_after_failed_apply() {
        let peer = mirror_replica();
        let row = mirror_row(1, 1);
        assert!(
            peer.handle_replicate_range_batch(mirror_batch(&[row.clone()], 1))
                .accepted
        );
        let snapshot = |row: ChangeRecord| ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_final: true,
            snapshot_watermark_lsn: 1,
            ..mirror_batch(&[row], 1)
        };
        let mut wrong = row.clone();
        wrong.range_id = Some(1);
        assert!(peer.handle_replicate_range_batch(snapshot(wrong)).fenced);
        assert_eq!(peer.local_range_applied_lsn("kv", 0), 1);
        let mut invalid = row.clone();
        invalid.entity_bytes = Some(vec![0xff]);
        assert!(
            !peer
                .handle_replicate_range_batch(snapshot(invalid))
                .accepted
        );
        assert_eq!(peer.local_range_applied_lsn("kv", 0), 0);
        let continuation = ClusterRangeBatchRequest {
            reset_range_before_apply: false,
            ..snapshot(row.clone())
        };
        assert!(!peer.handle_replicate_range_batch(continuation).accepted);
        assert!(peer.handle_replicate_range_batch(snapshot(row)).accepted);
        assert_eq!(peer.local_range_applied_lsn("kv", 0), 1);
    }

    #[test]
    fn topology_reports_only_complete_local_copies_at_the_projected_placement() {
        use crate::json::Value as Json;

        let peer = mirror_replica();
        let applied = || {
            let topology = peer.topology_json("kv");
            let range = topology["ranges"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["range_id"].as_u64() == Some(0))
                .unwrap();
            range.get("local_applied_lsn").unwrap().clone()
        };
        assert_eq!(applied(), Json::String("0".into()));
        peer.record_local_range_watermark("kv", 0, 1, u64::MAX, 1);
        assert_eq!(applied(), Json::String(u64::MAX.to_string()));
        let mut projected = peer
            .build_topology_reply("kv")
            .ranges
            .into_iter()
            .find(|r| r.range_id == 0)
            .unwrap();
        projected.ownership_epoch += 1;
        assert_eq!(peer.topology_local_applied_lsn(&projected), None);
        projected.ownership_epoch -= 1;
        projected.owner_id = "node-3".into();
        assert_eq!(peer.topology_local_applied_lsn(&projected), None);
        peer.snapshot_installs.begin(None, "kv", 0, 8192).unwrap();
        assert_eq!(applied(), Json::Null);
        peer.snapshot_installs.finish(None, "kv", 0, 8192).unwrap();
        assert_eq!(applied(), Json::String(u64::MAX.to_string()));
        let catalog = peer.catalog_snapshot();
        let range = catalog
            .range(&CollectionId::new("kv").unwrap(), RangeId::new(0))
            .unwrap();
        let vacant = range.update_replicas([node_identity_for_id("node-3")]);
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&vacant),
        });
        assert_eq!(applied(), Json::Null);
    }

    #[test]
    fn retrying_an_interrupted_snapshot_does_not_rewrite_its_verified_prefix() {
        let peer = mirror_replica();
        let chunk = |lsn: u64, timestamp: u64| {
            let mut row = mirror_row(lsn, 1);
            row.timestamp = timestamp;
            ClusterRangeBatchRequest {
                is_range_snapshot: true,
                reset_range_before_apply: lsn == 1,
                snapshot_watermark_lsn: 3,
                snapshot_final: lsn == 3,
                ..mirror_batch(&[row], 1)
            }
        };
        let send = |lsn, timestamp| {
            let reply = peer.handle_replicate_range_batch(chunk(lsn, timestamp));
            assert!(reply.accepted, "{}", reply.error);
            reply.range_applied_lsn
        };
        send(1, 10);
        send(2, 10);
        let coll = peer
            .runtime_ref()
            .unwrap()
            .db()
            .store()
            .get_collection("kv")
            .unwrap();
        let revisions = coll.checkpoint_revisions();
        // The source timed out before receiving the second reply and rescanned.
        send(1, 20);
        assert_eq!(coll.checkpoint_revisions(), revisions);
        send(2, 20);
        assert_eq!(coll.checkpoint_revisions(), revisions);
        assert!(peer.range_install_incomplete("kv", 0));
        assert_eq!(peer.local_range_applied_lsn("kv", 0), 0);
        assert_eq!(send(3, 20), 3);
        assert!(!peer.range_install_incomplete("kv", 0));
        assert_eq!(coll.count(), 3);
    }

    #[test]
    fn snapshot_replay_cannot_skip_a_previously_applied_chunk_or_mix_images() {
        for changed in [false, true] {
            let peer = mirror_replica();
            let batch = |lsn| ClusterRangeBatchRequest {
                is_range_snapshot: true,
                reset_range_before_apply: lsn == 1,
                snapshot_watermark_lsn: 3,
                snapshot_final: lsn == 3,
                ..mirror_batch(&[mirror_row(lsn, 1)], 1)
            };
            for lsn in [1, 2, 1] {
                assert!(peer.handle_replicate_range_batch(batch(lsn)).accepted);
            }
            let mut bad = batch(3);
            if changed {
                let mut row = mirror_row(2, 1);
                row.entity_bytes = mirror_row(4, 1).entity_bytes;
                bad = batch(2);
                bad.change_records_binary = encode_change_batch_binary(&[row]);
            }
            assert!(!peer.handle_replicate_range_batch(bad).accepted);
            assert!(!peer.handle_replicate_range_batch(batch(3)).accepted);
            assert!(peer.range_install_incomplete("kv", 0));
            for lsn in 1..=3 {
                assert!(peer.handle_replicate_range_batch(batch(lsn)).accepted);
            }
            assert_eq!(peer.local_range_applied_lsn("kv", 0), 3);
        }
    }

    #[test]
    fn partial_snapshot_withdraws_even_zero_lsn_promotion_evidence() {
        let peer = mirror_replica();
        let range = peer
            .catalog
            .read()
            .range(&CollectionId::new("kv").unwrap(), RangeId::new(0))
            .unwrap()
            .clone();
        let advertised = || {
            peer.local_range_watermarks_proto()
                .into_iter()
                .find(|wm| wm.collection == "kv" && wm.range_id == 0)
                .map(|wm| wm.applied_lsn)
        };
        assert_eq!(peer.promotion_watermark(&range, "node-3"), None);
        assert_eq!(advertised(), Some(0));
        let key = ("node-1".to_string(), "kv".to_string(), 0);
        peer.active_backfills.lock().insert(key.clone());
        assert_eq!(advertised(), None);
        peer.active_backfills.lock().remove(&key);
        let reset = ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_watermark_lsn: 2,
            ..mirror_batch(&[mirror_row(1, 1)], 1)
        };
        assert!(peer.handle_replicate_range_batch(reset).accepted);
        assert_eq!(advertised(), None);
        assert_eq!(peer.promotion_watermark(&range, "node-1"), None);
        let finish = ClusterRangeBatchRequest {
            is_range_snapshot: true,
            snapshot_final: true,
            snapshot_watermark_lsn: 2,
            ..mirror_batch(&[mirror_row(2, 1)], 1)
        };
        assert!(peer.handle_replicate_range_batch(finish).accepted);
        assert_eq!(advertised(), Some(2));
    }

    #[tokio::test]
    async fn partial_snapshot_cannot_become_a_backfill_source() {
        let peer = mirror_replica();
        let reset = ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_watermark_lsn: 2,
            ..mirror_batch(&[mirror_row(1, 1)], 1)
        };
        assert!(peer.handle_replicate_range_batch(reset).accepted);
        let error = peer
            .stream_range_snapshot_to_peer("kv", 0, "node-3", "127.0.0.1:0")
            .await
            .expect_err("incomplete source");
        assert!(error.to_string().contains("snapshot incomplete"));
    }

    #[test]
    fn completing_a_second_snapshot_invalidates_an_overlapping_read() {
        let peer = mirror_replica();
        let installs = &peer.snapshot_installs;
        installs.begin(None, "kv", 0, 8192).unwrap();
        let before = peer.collection_read_generation("kv");
        installs.begin(None, "kv", 1, 16384).unwrap();
        installs.finish(None, "kv", 1, 16384).unwrap();
        assert!(peer.check_read_generation("kv", before).is_err());
        assert!(peer.range_install_incomplete("kv", 0));
    }

    #[test]
    fn split_during_snapshot_fences_both_children_and_rejects_parent_finish() {
        let peer = mirror_replica();
        let catalog = peer.catalog_snapshot();
        let coll = CollectionId::new("kv").unwrap();
        let range = catalog.range(&coll, RangeId::new(0)).unwrap();
        let parent = WireRangeOwnership::from_range(range);
        let installs = &peer.snapshot_installs;
        installs.begin(None, "kv", 0, parent.slot_end).unwrap();
        let split = parent.slot_end / 2;
        let retained = WireRangeOwnership {
            slot_end: split,
            ..parent.clone()
        };
        let moved = WireRangeOwnership {
            range_id: 2,
            slot_start: split,
            ..parent.clone()
        };
        installs.split(&retained, &moved);
        assert!(installs.finish(None, "kv", 0, parent.slot_end).is_err());
        installs.finish(None, "kv", 0, split).unwrap();
        assert!(peer.range_install_incomplete("kv", 2));
        assert!(!peer.range_install_incomplete("kv", 0));
    }

    #[test]
    fn displaced_mirror_fence_does_not_block_document_projections() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE DOCUMENT "kv""#).unwrap();
        rt.execute_query(r#"INSERT INTO "kv" DOCUMENT VALUES ({"pet":1,"anexo":"Luna"})"#)
            .unwrap();
        let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
        assert!(peer.runtime.set(rt).is_ok());
        peer.shard_columns
            .write()
            .insert("kv".into(), DOCUMENT_SHARD_COLUMN.into());
        // A document without an explicit id routes by the null key.
        let slot = hash_shard_key_to_slot(&native_document_key(&Value::Null)).value();
        let (owned, mirror) = if slot < 8192 {
            (lower, upper)
        } else {
            (upper, lower)
        };
        let apply = |range: &RangeOwnership| {
            peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                range: WireRangeOwnership::from_range(range),
            });
        };
        let other = node_identity_for_id("node-3");
        apply(&owned.transfer_to(peer.local_identity.clone(), [other.clone()]));
        let wire = WireRangeOwnership::from_range(&mirror);
        peer.snapshot_installs
            .begin(None, "kv", wire.range_id, wire.slot_end)
            .unwrap();
        let read = |sql: &str| peer.intercept_query(sql, &[], None, 0, true);
        let scan = r#"SELECT anexo FROM "kv" LIMIT 5"#;
        let blocked = || {
            assert!(matches!(
                read(scan),
                Err(RedDBError::Query(msg)) if msg == SCATTER_UNAVAILABLE
            ));
        };
        blocked();
        let removed = mirror.update_replicas([other.clone()]);
        apply(&removed);
        let count = read(r#"SELECT COUNT(*) FROM "kv""#).unwrap().unwrap();
        assert_eq!(extract_count_star(&count), Some(1));
        for sql in [scan, r#"SELECT anexo FROM "kv" WHERE pet = 1 LIMIT 5"#] {
            let result = read(sql).unwrap().unwrap().result;
            assert_eq!(result.records.len(), 1);
            assert_eq!(result.records[0].get("anexo"), Some(&Value::text("Luna")));
            assert_eq!(result.columns, ["anexo"]);
        }
        assert!(peer.range_install_incomplete("kv", wire.range_id));
        let _staged = peer.range_mirror_state("kv", wire.range_id);
        blocked();
        apply(&removed.update_replicas([peer.local_identity.clone(), other]));
        blocked();
    }

    #[test]
    fn partial_snapshot_fences_only_the_affected_owner_range() {
        let peer = mirror_replica();
        let snapshot = ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_watermark_lsn: 2,
            ..mirror_batch(&[mirror_row(1, 1)], 1)
        };
        assert!(peer.handle_replicate_range_batch(snapshot).accepted);

        // Simulate a placement that reached this peer before it finished installing range 0.
        let coll = CollectionId::new("kv").unwrap();
        let promote = |id| {
            let range = peer
                .catalog_snapshot()
                .range(&coll, RangeId::new(id))
                .unwrap()
                .transfer_to(
                    peer.local_identity.clone(),
                    [
                        node_identity_for_id("node-2"),
                        node_identity_for_id("node-3"),
                    ],
                );
            peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                range: WireRangeOwnership::from_range(&range),
            });
            range.epoch()
        };
        let local = |sql: &str| {
            peer.handle_forward_query(ClusterForwardRequest {
                sql: sql.into(),
                collection: "kv".into(),
                local_only: true,
                hop: 1,
                ..Default::default()
            })
        };
        promote(1);
        let healthy = local(r#"SELECT id FROM "kv" WHERE id = 2"#);
        assert!(healthy.ok, "{}", healthy.error);
        let ambiguous = local(r#"SELECT id AS other_id FROM "kv""#);
        assert!(!ambiguous.ok && ambiguous.rows_json.is_empty());
        let scan = local(r#"SELECT id FROM "kv""#);
        assert!(scan.ok, "{}", scan.error);
        assert_eq!(scan.served_ranges, [1]);
        assert!(decode_forward_reply_to_runtime_result("", scan)
            .unwrap()
            .result
            .records
            .is_empty());

        let epoch = promote(0);
        for sql in [
            r#"SELECT id FROM "kv" WHERE id = 1"#,
            r#"SELECT id FROM "kv""#,
            r#"SELECT COUNT(*) FROM "kv""#,
            r#"SELECT SUM(id) FROM "kv""#,
        ] {
            let reply = local(sql);
            assert!(!reply.ok && reply.rows_json.is_empty(), "{sql}: {reply:?}");
            assert!(reply.served_ranges.is_empty());
        }
        assert!(local(r#"SELECT id FROM "kv" WHERE id = 2"#).ok);
        let result = peer.execute_local_range_write::<(), std::iter::Empty<_>>(
            &coll,
            b"1",
            RangeId::new(0),
            epoch,
            None,
            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
            || panic!("partial owner mutated storage"),
        );
        assert!(matches!(result, Err(RedDBError::Query(msg)) if msg == OWNER_UNAVAILABLE));
    }

    #[test]
    fn incomplete_mirror_cannot_export_a_range_archive() {
        let peer = mirror_replica();
        let snapshot = ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_watermark_lsn: 2,
            ..mirror_batch(&[mirror_row(1, 1)], 1)
        };
        assert!(peer.handle_replicate_range_batch(snapshot).accepted);
        let archive = peer.handle_export_range_archive(ClusterExportRangeArchiveRequest {
            collection: "kv".into(),
            range_id: 0,
            ..Default::default()
        });
        assert!(!archive.ok && archive.compressed_payload.is_empty());
    }

    #[test]
    fn range_snapshot_defers_live_writes_until_matching_final() {
        let peer = mirror_replica();
        let snapshot = ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_watermark_lsn: 2,
            ..mirror_batch(&[mirror_row(1, 1)], 1)
        };
        assert!(peer.handle_replicate_range_batch(snapshot.clone()).accepted);
        let live = mirror_batch(&[mirror_row(1, 1)], 1);
        let blocked = peer.handle_replicate_range_batch(live.clone());
        assert!(
            !blocked.accepted,
            "live write acknowledged on partial snapshot"
        );
        let finish = ClusterRangeBatchRequest {
            reset_range_before_apply: false,
            snapshot_final: true,
            change_records_binary: encode_change_batch_binary(&[mirror_row(2, 1)]),
            ..snapshot
        };
        let other = ClusterRangeBatchRequest {
            snapshot_watermark_lsn: 5,
            ..finish.clone()
        };
        assert!(!peer.handle_replicate_range_batch(other).accepted);
        let empty = ClusterRangeBatchRequest {
            change_records_binary: Vec::new(),
            ..finish.clone()
        };
        assert!(!peer.handle_replicate_range_batch(empty).accepted);
        let gap = ClusterRangeBatchRequest {
            change_records_binary: encode_change_batch_binary(&[mirror_row(3, 1)]),
            ..finish.clone()
        };
        assert!(!peer.handle_replicate_range_batch(gap).accepted);
        let reply = peer.handle_replicate_range_batch(finish.clone());
        assert!(reply.accepted, "{}", reply.error);
        assert_eq!(reply.range_applied_lsn, 2);
        assert!(!peer.handle_replicate_range_batch(finish).accepted);
        assert!(peer.handle_replicate_range_batch(live).accepted);
        assert_eq!(peer.local_range_applied_lsn("kv", 0), 2);
        assert_eq!(peer.next_range_lsn("kv", 0), 3);
    }

    #[test]
    fn promoted_mirror_repairs_missing_predecessor_before_acknowledging_new_write() {
        let owner = mirror_replica();
        let peer = mirror_replica();
        let first: Vec<_> = (1..=33).map(|lsn| mirror_row(lsn, 1)).collect();
        assert!(
            owner
                .handle_replicate_range_batch(mirror_batch(&first, 1))
                .accepted
        );
        assert!(
            peer.handle_replicate_range_batch(mirror_batch(&first[..32], 1))
                .accepted
        );
        let mut next = vec![mirror_row(34, 2)];
        // The same batch without the applied suffix reproduces the original gap.
        let stalled = peer.handle_replicate_range_batch(mirror_batch(&next, 2));
        assert!(!stalled.accepted && !stalled.fenced);
        assert_eq!(stalled.range_applied_lsn, 32);
        assert!(stalled.error.contains("preceding range LSN before 34"));
        owner.record_owner_commit("kv", 0, 2, 34, 2, &mut next);
        assert_eq!(next.len(), 17);
        let reply = peer.handle_replicate_range_batch(mirror_batch(&next, 2));
        assert!(reply.accepted, "{}", reply.error);
        assert_eq!(reply.range_applied_lsn, 34);
        assert!(
            peer.handle_replicate_range_batch(mirror_batch(&next, 2))
                .accepted
        );
        assert!(
            peer.handle_replicate_range_batch(mirror_batch(&first, 1))
                .fenced
        );
        let rt = peer.runtime_ref().unwrap();
        assert_eq!(
            rt.execute_query(r#"SELECT id FROM "kv""#)
                .unwrap()
                .result
                .records
                .len(),
            34
        );
        for id in 1..=34 {
            assert!(rt.db().store().get("kv", EntityId::new(id)).is_some());
        }

        // A fresh peer still needs a snapshot. A zero watermark cannot
        // authorize jumping to the start of the retained suffix.
        let fresh = mirror_replica();
        let gap = fresh.handle_replicate_range_batch(mirror_batch(&next, 2));
        assert!(!gap.accepted && !gap.fenced);
        assert_eq!(gap.range_applied_lsn, 0);
        let empty = fresh.handle_replicate_range_batch(ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_final: true,
            ..mirror_batch(&[], 2)
        });
        assert!(empty.accepted);
        assert_eq!(empty.range_applied_lsn, 0);
        let mut following = vec![mirror_row(35, 2)];
        owner.record_owner_commit("kv", 0, 2, 35, 2, &mut following);
        assert_eq!(following.len(), 1);
    }

    #[test]
    fn mirror_upsert_ships_the_live_successor_of_the_public_cdc_id() {
        let db = RedDBRuntime::in_memory().unwrap();
        db.execute_query("CREATE TABLE events (id BIGINT PRIMARY KEY, payload TEXT)")
            .unwrap();
        db.execute_query("INSERT INTO events (id, payload) VALUES (7, 'initial')")
            .unwrap();
        let cursor = db.cdc_current_lsn();
        db.execute_query(
            "INSERT INTO events (id, payload) VALUES (7, 'updated') \
             ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload",
        )
        .unwrap();
        let event = db
            .cdc_poll(cursor, 16)
            .into_iter()
            .find(|e| e.collection == "events")
            .unwrap();
        assert_eq!(event.operation, ChangeOperation::Update);
        let store = db.db().store();
        let row = mirror_change_entity(
            &store,
            &event.collection,
            event.operation,
            event.entity_id,
            &event.entity_kind,
        )
        .unwrap()
        .unwrap();
        assert_eq!(row.logical_id().raw(), event.entity_id);
        assert_ne!(row.id.raw(), event.entity_id);
        assert_eq!(row.xmax, 0);
    }

    #[test]
    fn kv_put_uses_the_key_to_select_the_compressed_third_copy() {
        let dir = tempfile::tempdir().unwrap();
        let db = RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(dir.path().join("kv.rdb"))
                .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                .unwrap(),
        )
        .unwrap();
        let (coord, _, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let policy = serde_json::from_value(serde_json::json!({
            "collection": "kv", "replication_factor": 3, "compress_third_replica": true
        }))
        .unwrap();
        coord.apply_catalog_event(ClusterCatalogEvent::SetTieringPolicy { policy });
        let store = db.db().store();
        assert!(store
            .checkpoint_compression
            .set(Box::new(move |name| coord.third_replica_rows(name)))
            .is_ok());
        db.execute_query(r#"CREATE KV "kv""#).unwrap();
        let payload = "sensor-reading:".repeat(80);
        for upper in [false, true] {
            let key = (0..1000)
                .map(|n| format!("item{n}"))
                .find(|key| (hash_shard_key_to_slot(key.as_bytes()).value() >= 8192) == upper)
                .unwrap();
            db.execute_query(&format!(r#"KV PUT "kv".{key} = '{payload}'"#))
                .unwrap();
        }
        db.checkpoint().unwrap();
        let tree = store.get_or_create_btree("kv").unwrap();
        let mut cursor = tree.cursor_first().unwrap();
        let mut lengths = Vec::new();
        while let Some((_, bytes)) = cursor.next().unwrap() {
            let (entity, _) =
                UnifiedStore::deserialize_entity_record(&bytes, store.format_version()).unwrap();
            let row = entity.data.as_row().unwrap();
            let key = row.get_field("key").unwrap().display_string();
            let upper = hash_shard_key_to_slot(key.as_bytes()).value() >= 8192;
            assert_eq!(row.get_field("value"), Some(&Value::text(payload.clone())));
            lengths.push((upper, bytes.len()));
        }
        lengths.sort_unstable();
        assert_eq!(lengths.len(), 2);
        assert!(
            matches!(lengths[..], [(false, 1200..), (true, ..=255)]),
            "{lengths:?}"
        );
    }

    #[test]
    fn compressed_third_replica_selects_by_range_and_reopens_without_a_coordinator() {
        use reddb_file::native_value::ReplicaCompression::{Dense, Fast};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("third.rdb");
        let payload = Value::text("sensor-reading:".repeat(80));
        let key = |upper: bool| {
            (1..1000i64)
                .find(|n| {
                    (hash_shard_key_to_slot(n.to_string().as_bytes()).value() >= 8192) == upper
                })
                .unwrap()
        };
        {
            let runtime = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).unwrap();
            let (coord, _, _) = two_mirrored_ranges(runtime);
            let store = UnifiedStore::open(&path).unwrap();
            let selector = Arc::clone(&coord);
            assert!(store
                .checkpoint_compression
                .set(Box::new(move |name| selector.third_replica_rows(name)))
                .is_ok());
            store.create_collection("kv").unwrap();
            let set_policy = |dense: bool| {
                let policy = serde_json::from_value(serde_json::json!({
                    "collection": "kv", "replication_factor": 3,
                    "compress_third_replica": dense, "enabled": false
                }))
                .unwrap();
                coord.apply_catalog_event(ClusterCatalogEvent::SetTieringPolicy { policy });
            };
            let insert = |id, upper| {
                let row = crate::storage::UnifiedEntity::table_row(
                    EntityId::new(id),
                    "kv",
                    id,
                    vec![Value::Integer(key(upper)), payload.clone()],
                );
                store.insert("kv", row).unwrap();
            };
            let sizes = || {
                store.persist().unwrap();
                let tree = store.get_or_create_btree("kv").unwrap();
                let mut cursor = tree.cursor_first().unwrap();
                let mut lengths = Vec::new();
                while let Some((_, bytes)) = cursor.next().unwrap() {
                    lengths.push(bytes.len());
                }
                lengths
            };
            set_policy(true);
            insert(1, false); // node-1 is the first mirror for the lower half.
            insert(2, true);
            let initial = sizes();
            eprintln!("RF3 checkpoint row bytes [normal, dense]: {initial:?}");
            assert!(initial[0] > 1200 && initial[1] < 200);
            let snapshot = store.to_binary_dump_bytes().expect("encode test snapshot");
            let restored = UnifiedStore::load_from_bytes(&snapshot).unwrap();
            let row = restored.get("kv", EntityId::new(2)).unwrap();
            assert_eq!(row.data.as_row().unwrap().columns[1], payload);
            // A running checkpoint reacts to new writers without rebuilding
            // its placement snapshot. Only the second mirror changes mode.
            let select = coord.third_replica_rows("kv").unwrap();
            assert_eq!(select(&row), Some(Dense));
            let first = coord.track_write();
            let second = coord.track_write();
            assert_eq!(select(&row), Some(Fast));
            assert_eq!(select(&restored.get("kv", EntityId::new(1)).unwrap()), None);
            drop(first);
            assert_eq!(select(&row), Some(Fast));
            let fast = store.to_binary_dump_bytes().expect("encode test snapshot");
            let busy = UnifiedStore::load_from_bytes(&fast).unwrap();
            let saved = busy.get("kv", EntityId::new(2)).unwrap();
            assert_eq!(saved.data.as_row().unwrap().columns[1], payload);
            drop(second);
            assert_eq!(select(&row), Some(Dense));
            set_policy(false);
            assert!(coord.third_replica_rows("kv").is_none());
            assert!(
                store
                    .to_binary_dump_bytes()
                    .expect("encode test snapshot")
                    .len()
                    > snapshot.len() + 1000
            );
            insert(3, true);
            assert!(sizes()[2] > 1200);
            set_policy(true);
            insert(4, true);
            let _write = coord.track_write();
            assert!(sizes()[3] < 200);
        }
        let reopened = UnifiedStore::open(&path).unwrap();
        for id in 1..=4 {
            let row = reopened.get("kv", EntityId::new(id)).unwrap();
            assert_eq!(row.data.as_row().unwrap().columns[1], payload);
        }
    }

    #[tokio::test]
    async fn delayed_owner_proposal_cannot_override_a_committed_mirror_change() {
        let (peer, lower, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let transfer = lower.transfer_to(
            node_identity_for_id("node-3"),
            [peer.local_identity.clone()],
        );
        let payload = serde_json::to_vec(&ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&transfer),
        })
        .unwrap();
        let newer = lower.update_replicas(lower.hot_mirror_replicas().to_vec());
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&newer),
        });
        assert!(peer.guard_placement_proposal(&payload).await.is_err());
    }

    #[tokio::test]
    async fn ownership_proposal_cannot_publish_an_active_backfill_target() {
        let (peer, lower, upper) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let transfer = |range: &RangeOwnership| {
            let next = range.transfer_to(
                node_identity_for_id("node-3"),
                [peer.local_identity.clone()],
            );
            serde_json::to_vec(&ClusterCatalogEvent::UpdateRange {
                range: WireRangeOwnership::from_range(&next),
            })
            .unwrap()
        };
        let key = ("node-3".to_string(), "kv".to_string(), 0);
        peer.active_backfills.lock().insert(key.clone());
        let payload = transfer(&lower);
        assert!(peer.guard_placement_proposal(&payload).await.is_err());
        assert!(peer
            .guard_placement_proposal(&transfer(&upper))
            .await
            .is_ok());
        peer.active_backfills.lock().remove(&key);
        assert!(peer
            .guard_placement_proposal(&payload)
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn failover_batch_checks_every_destination_before_commit() {
        let (peer, lower, upper) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let ranges = [&upper, &lower]
            .map(|range| {
                WireRangeOwnership::from_range(&range.transfer_to(
                    node_identity_for_id("node-3"),
                    [peer.local_identity.clone()],
                ))
            })
            .to_vec();
        let batch = serde_json::to_vec(&ClusterCatalogEvent::FailoverRanges { ranges }).unwrap();
        let key = (
            "node-3".to_string(),
            "kv".to_string(),
            lower.range_id().value(),
        );
        peer.active_backfills.lock().insert(key.clone());
        assert!(peer.guard_placement_proposal(&batch).await.is_err());
        peer.active_backfills.lock().remove(&key);
        let guard = peer
            .guard_placement_proposal(&batch)
            .await
            .unwrap()
            .unwrap();
        assert!(peer.placement_proposal.try_lock().is_err());
        drop(guard);
        assert!(peer.placement_proposal.try_lock().is_ok());
    }

    #[tokio::test]
    async fn delayed_backfill_rpc_cannot_reset_the_new_owner() {
        let (peer, lower, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let prior = lower.transfer_to(
            peer.local_identity.clone(),
            [node_identity_for_id("node-3")],
        );
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&prior),
        });
        let request = ClusterBackfillRangeRequest {
            collection: "kv".into(),
            range_id: 0,
            target_node_id: "node-3".into(),
            target_grpc_addr: "127.0.0.1:0".into(),
            ..Default::default()
        };
        let promoted = prior.transfer_to(
            node_identity_for_id("node-3"),
            [peer.local_identity.clone()],
        );
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&promoted),
        });
        let reply = peer.handle_backfill_range(request).await;
        assert!(!reply.ok);
        assert!(reply.error.contains("current owner"), "{}", reply.error);
        assert_eq!(reply.records_sent, 0);
    }

    #[tokio::test]
    async fn queued_backfill_rechecks_placement_after_an_ownership_commit() {
        let (peer, lower, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let next = lower.transfer_to(
            node_identity_for_id("node-3"),
            [peer.local_identity.clone()],
        );
        let event = ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&next),
        };
        let guard = peer
            .guard_placement_proposal(&serde_json::to_vec(&event).unwrap())
            .await
            .unwrap()
            .unwrap();
        let copy = peer.backfill_range_from_source(&lower, "node-3", None, None);
        tokio::pin!(copy);
        tokio::select! {
            biased;
            result = &mut copy => panic!("backfill bypassed placement guard: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        peer.apply_catalog_event(event);
        drop(guard);
        let err = copy.await.unwrap_err();
        assert!(err.to_string().contains("placement changed"), "{err}");
        assert!(peer.active_backfills.lock().is_empty());
    }

    #[test]
    fn only_an_idle_fenced_local_restart_can_skip_lag_observation() {
        let (peer, range, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let mirror = peer.range_mirror_state("kv", 0);
        let ready = || peer.restart_probe_ready(&range, "node-1");
        mirror.state.lock().resume_epoch = Some(range.epoch().value());
        assert!(!ready());
        peer.snapshot_installs.begin(None, "kv", 0, 8192).unwrap();
        assert!(ready());
        assert!(!peer.restart_probe_ready(&range, "node-3"));
        assert!(peer.promotion_watermark(&range, "node-1").is_none());
        {
            let mut state = mirror.state.lock();
            assert!(!ready());
            state.snapshot = SnapshotInstall::NeedsReset;
        }
        assert!(!ready());
        mirror.state.lock().snapshot = SnapshotInstall::Idle;
        mirror.state.lock().resume_epoch = Some(range.epoch().value() + 1);
        assert!(!ready());
        mirror.state.lock().resume_epoch = None;
        assert!(!ready());
    }

    #[test]
    fn failover_advances_only_an_armed_probe_on_the_same_mirror_range() {
        let transition = |armed, change: fn(&mut WireRangeOwnership)| {
            let (coord, lower, _) =
                two_mirrored_ranges(RedDBRuntime::in_memory().expect("in-memory runtime"));
            let mirror = coord.range_mirror_state("kv", 0);
            mirror.state.lock().resume_epoch = armed;
            coord
                .snapshot_installs
                .begin(None, "kv", 0, 8192)
                .expect("in-memory install fence");
            let mut wire = WireRangeOwnership::from_range(&lower.transfer_to(
                node_identity_for_id("node-3"),
                [coord.local_identity.clone()],
            ));
            change(&mut wire);
            coord.apply_catalog_event(ClusterCatalogEvent::FailoverRanges { ranges: vec![wire] });
            assert!(coord.range_install_incomplete("kv", 0));
            assert!(coord
                .local_range_watermarks_proto()
                .iter()
                .all(|w| w.range_id != 0));
            let state = mirror.state.lock();
            state.resume_epoch
        };
        assert_eq!(transition(Some(1), |_| {}), Some(2));
        assert_eq!(transition(None, |_| {}), None);
        assert_eq!(transition(Some(7), |_| {}), Some(7));
        assert_eq!(transition(Some(1), |r| r.slot_end = 4096), Some(1));
        assert_eq!(transition(Some(1), |r| r.ownership_epoch = 3), Some(1));
        assert_eq!(
            transition(Some(1), |r| r.owner_id = "node-1".into()),
            Some(1)
        );
        assert_eq!(
            transition(Some(1), |r| r.owner_id = "node-2".into()),
            Some(1)
        );
    }

    #[test]
    fn failover_skips_a_busy_mirror_without_waiting_for_io() {
        let (coord, lower, _) =
            two_mirrored_ranges(RedDBRuntime::in_memory().expect("in-memory runtime"));
        let mirror = coord.range_mirror_state("kv", 0);
        let mut busy = mirror.state.lock();
        busy.resume_epoch = Some(1);
        let promoted = lower.transfer_to(
            node_identity_for_id("node-3"),
            [coord.local_identity.clone()],
        );
        coord.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
            ranges: vec![WireRangeOwnership::from_range(&promoted)],
        });
        assert_eq!(busy.resume_epoch, Some(1));
        let catalog = coord.catalog.read();
        let current = catalog
            .range(lower.collection(), lower.range_id())
            .expect("failover keeps the range in the catalog");
        assert_eq!(current.epoch(), promoted.epoch());
    }

    #[test]
    fn failover_ranges_event_applies_atomically_across_all_promoted_ranges() {
        let runtime =
            RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("in-memory rt");
        let (coord, r0, r1) = two_mirrored_ranges(runtime);
        let coll = CollectionId::new("kv").unwrap();
        // Promote BOTH ranges of dead node-2 in ONE atomic FailoverRanges event.
        let r0_promoted = r0.transfer_to(
            node_identity_for_id("node-1"),
            [node_identity_for_id("node-3")],
        );
        let r1_promoted = r1.transfer_to(
            node_identity_for_id("node-3"),
            [node_identity_for_id("node-1")],
        );
        let event = ClusterCatalogEvent::FailoverRanges {
            ranges: vec![
                WireRangeOwnership::from_range(&r0_promoted),
                WireRangeOwnership::from_range(&r1_promoted),
            ],
        };
        let encoded = serde_json::to_vec(&event).expect("encode FailoverRanges");
        let decoded: ClusterCatalogEvent =
            serde_json::from_slice(&encoded).expect("decode FailoverRanges");
        coord.apply_catalog_event(decoded);

        let cat = coord.catalog.read();
        let after0 = cat.range(&coll, RangeId::new(0)).unwrap();
        let after1 = cat.range(&coll, RangeId::new(1)).unwrap();
        assert_eq!(node_id_from_identity(after0.owner()), "node-1");
        assert_eq!(after0.epoch().value(), 2);
        assert_eq!(node_id_from_identity(after1.owner()), "node-3");
        assert_eq!(after1.epoch().value(), 2);
    }

    #[test]
    fn direct_storage_partial_agg_and_filtered_count_match_sql_with_mvcc_and_rf3_mirrors() {
        let peers = vec![
            ClusterPeerInfo::data("node-1", "127.0.0.1:5001", "127.0.0.1:8001", ""),
            ClusterPeerInfo::data("node-2", "127.0.0.1:5002", "127.0.0.1:8002", ""),
        ];
        let runtime =
            RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("in-memory rt");
        let sup_peers: Vec<_> = peers
            .iter()
            .map(ClusterPeerInfo::to_supervisor_peer)
            .collect();
        let sup = SupervisorNode::new_data(
            runtime.clone(),
            crate::replication::supervisor::SupervisorConfig::from_failover_profile(
                "node-1",
                "127.0.0.1:5001",
                sup_peers,
                crate::replication::FailoverProfile::AGGRESSIVE,
            ),
        );
        let cfg = ClusterConfig::new(
            "test-cluster",
            "node-1",
            "127.0.0.1:5001",
            "http://127.0.0.1:8001",
            "",
            peers,
        );
        let coord = LiveClusterCoordinator::new(cfg, sup);

        // Node-1 owns [0, 8192) and mirrors [8192, 16384) (owned by node-2).
        let coll = CollectionId::new("metrics").unwrap();
        let r0 = RangeOwnership::establish(
            coll.clone(),
            RangeId::new(0),
            ShardKeyMode::Hash,
            RangeBounds::new(
                RangeBound::key(0u16.to_be_bytes()),
                RangeBound::key(8192u16.to_be_bytes()),
            )
            .unwrap(),
            node_identity_for_id("node-1"),
            [node_identity_for_id("node-2")],
            PlacementMetadata::with_replication_factor(2),
        );
        let r1 = RangeOwnership::establish(
            coll.clone(),
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::new(
                RangeBound::key(8192u16.to_be_bytes()),
                RangeBound::key(16384u16.to_be_bytes()),
            )
            .unwrap(),
            node_identity_for_id("node-2"),
            [node_identity_for_id("node-1")],
            PlacementMetadata::with_replication_factor(2),
        );
        coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
            collection: "metrics".into(),
            shard_column: "host".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![
                WireRangeOwnership::from_range(&r0),
                WireRangeOwnership::from_range(&r1),
            ],
            time_bucket_ns: None,
        });

        runtime
            .execute_query("CREATE TABLE metrics (host TEXT, ts BIGINT, cpu DOUBLE, mem DOUBLE)")
            .expect("create table");
        for i in 0..120i64 {
            let host = format!("srv-{:02}", i % 12);
            let ts = 1_000 + (i / 12) * 100;
            let cpu = 10.0 + (i % 7) as f64 * 5.0;
            let mem = 50.0 + (i % 5) as f64 * 2.0;
            runtime
                .execute_query(&format!(
                    "INSERT INTO metrics (host, ts, cpu, mem) VALUES ('{host}', {ts}, {cpu}, {mem})"
                ))
                .expect("insert");
        }
        // Delete one window bucket to prove MVCC tombstones (`xmax != 0`) are excluded!
        runtime
            .execute_query("DELETE FROM metrics WHERE ts = 1300")
            .expect("delete mvcc rows");

        // 1. Window multi-agg (zero GROUP BY)
        let sql_win = "SELECT COUNT(*) AS cnt, AVG(cpu) AS avg_cpu, MIN(cpu) AS min_cpu, MAX(cpu) AS max_cpu, SUM(mem) AS sum_mem FROM metrics WHERE ts >= 1200 AND ts < 1600";
        let QueryExpr::Table(tq_win) = parse_multi(sql_win).unwrap() else {
            panic!("expected TableQuery");
        };
        let spec_win = extract_distributed_agg_spec(&tq_win).expect("agg spec");
        let direct_win = coord
            .try_compute_local_partial_agg_direct(&runtime, &coll, "host", None, &tq_win, &spec_win)
            .expect("direct win")
            .expect("direct eligible");
        let fallback_win = coord
            .compute_local_partial_agg_sql_fallback(
                &runtime, &coll, "host", None, sql_win, &tq_win, &spec_win,
            )
            .expect("fallback win");
        assert_eq!(direct_win.len(), fallback_win.len());
        assert_eq!(direct_win.len(), 1);
        let d_st = &direct_win[&Vec::new()];
        let f_st = &fallback_win[&Vec::new()];
        for i in 0..d_st.len() {
            assert_eq!(d_st[i].count, f_st[i].count);
            assert!((d_st[i].sum_f64 - f_st[i].sum_f64).abs() < 1e-9);
            assert_eq!(d_st[i].extrema, f_st[i].extrema);
        }
        // Confirm non-owned mirror rows were filtered out (< 36 surviving rows in [1200, 1600)).
        assert!(d_st[0].count > 0 && d_st[0].count < 36);

        // 2. GROUP BY host multi-agg
        let sql_gb = "SELECT host, COUNT(*) AS pts, AVG(cpu) AS avg_cpu, MAX(cpu) AS max_cpu, MIN(cpu) AS min_cpu FROM metrics WHERE ts >= 1200 AND ts < 1600 GROUP BY host";
        let QueryExpr::Table(tq_gb) = parse_multi(sql_gb).unwrap() else {
            panic!("expected TableQuery");
        };
        let spec_gb = extract_distributed_agg_spec(&tq_gb).expect("agg spec gb");
        let direct_gb = coord
            .try_compute_local_partial_agg_direct(&runtime, &coll, "host", None, &tq_gb, &spec_gb)
            .expect("direct gb")
            .expect("direct gb eligible");
        let fallback_gb = coord
            .compute_local_partial_agg_sql_fallback(
                &runtime, &coll, "host", None, sql_gb, &tq_gb, &spec_gb,
            )
            .expect("fallback gb");
        assert_eq!(direct_gb.len(), fallback_gb.len());
        for (gk, f_st) in &fallback_gb {
            let d_st = direct_gb.get(gk).expect("matching group key");
            for i in 0..d_st.len() {
                assert_eq!(d_st[i].count, f_st[i].count);
                assert!((d_st[i].sum_f64 - f_st[i].sum_f64).abs() < 1e-9);
                assert_eq!(d_st[i].extrema, f_st[i].extrema);
            }
        }

        // 3. Filtered COUNT(*) matches direct multi-agg count identically.
        let sql_cnt = "SELECT COUNT(*) FROM metrics WHERE ts >= 1200 AND ts < 1600";
        let QueryExpr::Table(tq_cnt) = parse_multi(sql_cnt).unwrap() else {
            panic!("expected TableQuery");
        };
        let direct_cnt = coord
            .try_count_local_owned_filtered_direct(&runtime, &coll, "host", None, &tq_cnt)
            .expect("direct cnt")
            .expect("direct cnt eligible");
        assert_eq!(direct_cnt, d_st[0].count);

        // 4. Unfiltered COUNT(*) excludes MVCC tombstones + non-owned mirrors.
        let total_owned = coord
            .count_local_owned_rows(&runtime, &coll, "host", None)
            .expect("total owned");
        assert!(total_owned > 0 && total_owned < 108);
    }

    #[test]
    fn snapshot_apply_gate_bounds_concurrency_and_unblocks_on_drop() {
        let gate = Arc::new(SnapshotApplyGate::new(2));
        let p1 = gate
            .acquire(Duration::from_millis(50))
            .expect("first permit");
        let p2 = gate
            .acquire(Duration::from_millis(50))
            .expect("second permit");
        assert!(
            gate.acquire(Duration::from_millis(30)).is_none(),
            "third concurrent snapshot apply must wait/timeout when saturated"
        );
        let gate_bg = Arc::clone(&gate);
        let handle = std::thread::spawn(move || {
            let _p3 = gate_bg
                .acquire(Duration::from_secs(2))
                .expect("unblocked once a permit drops");
        });
        std::thread::sleep(Duration::from_millis(25));
        drop(p1);
        handle.join().unwrap();
        drop(p2);
        assert_eq!(*gate.active.lock(), 0);
    }

    #[test]
    fn distributed_agg_merges_approx_count_distinct_percentile_and_top_k() {
        let sql = "SELECT APPROX_COUNT_DISTINCT(tenant) AS approx_tenants, \
                   APPROX_PERCENTILE(revenue_cents, 0.99) AS p99_rev, \
                   APPROX_TOP_K(tenant, 2) AS top_tenants FROM kpis";
        let QueryExpr::Table(tq) = parse_multi(sql).unwrap() else {
            panic!("expected TableQuery");
        };
        let spec = extract_distributed_agg_spec(&tq).expect("approx agg spec");

        // Simulate two disjoint shard legs whose partial states are encoded into
        // ForwardRows JSON (exact wire path) and merged at the coordinator.
        let mut leg1_states = spec.init_states();
        let mut leg2_states = spec.init_states();
        for i in 1..=500i64 {
            let tenant = Value::text(format!("t-{:02}", i % 10));
            let rev = Value::Integer(i * 100);
            for (idx, item) in spec.items.iter().enumerate() {
                if let DistAggItem::Agg { kind, arg_col, .. } = item {
                    let v = match arg_col.as_deref() {
                        Some("tenant") => Some(&tenant),
                        Some("revenue_cents") => Some(&rev),
                        _ => None,
                    };
                    if i % 2 == 0 {
                        leg1_states[idx].accumulate(*kind, v);
                    } else {
                        leg2_states[idx].accumulate(*kind, v);
                    }
                }
            }
        }
        // Bias two heavy-hitter tenants so APPROX_TOP_K order is deterministic.
        for _ in 0..200 {
            let t0 = Value::text("hot-alpha");
            let t1 = Value::text("hot-beta");
            for (idx, item) in spec.items.iter().enumerate() {
                if let DistAggItem::Agg {
                    kind: DistAggKind::ApproxTopK(_),
                    ..
                } = item
                {
                    leg1_states[idx].accumulate(DistAggKind::ApproxTopK(2), Some(&t0));
                    leg2_states[idx].accumulate(DistAggKind::ApproxTopK(2), Some(&t1));
                }
            }
        }

        let mut p1 = BTreeMap::new();
        p1.insert(Vec::new(), leg1_states);
        let mut p2 = BTreeMap::new();
        p2.insert(Vec::new(), leg2_states);
        let r1 = encode_partial_agg_result(sql, &spec, &p1);
        let r2 = encode_partial_agg_result(sql, &spec, &p2);
        let merged =
            merge_partial_agg_results(sql, &spec, vec![r1, r2]).expect("merge partial agg");
        assert_eq!(merged.result.records.len(), 1);
        let row = &merged.result.records[0];
        let approx_tenants = match row.get("approx_tenants") {
            Some(Value::Integer(n)) => *n,
            other => panic!("expected Integer approx_tenants, got {other:?}"),
        };
        assert!(
            (9..=11).contains(&approx_tenants),
            "expected ~10 distinct tenants, got {approx_tenants}"
        );
        let p99 = match row.get("p99_rev") {
            Some(Value::Float(f)) => *f,
            other => panic!("expected Float p99_rev, got {other:?}"),
        };
        assert!(
            (48_000.0..=50_000.0).contains(&p99),
            "expected p99 ~49500, got {p99}"
        );
        let top = match row.get("top_tenants") {
            Some(Value::Array(items)) => items
                .iter()
                .filter_map(|v| match v {
                    Value::Text(s) => Some(s.as_ref()),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            other => panic!("expected Array top_tenants, got {other:?}"),
        };
        assert_eq!(top.len(), 2);
        assert!(top.contains(&"hot-alpha"));
        assert!(top.contains(&"hot-beta"));
    }

    #[test]
    fn snapshot_apply_gate_set_limit_updates_capacity_and_wakes_waiters() {
        let gate = SnapshotApplyGate::new(1);
        assert_eq!(gate.current_limit(), 1);
        let _g1 = gate
            .acquire(Duration::from_millis(20))
            .expect("first slot acquired");
        assert!(
            gate.acquire(Duration::from_millis(10)).is_none(),
            "second slot should block while limit=1"
        );
        gate.set_limit(3);
        assert_eq!(gate.current_limit(), 3);
        let _g2 = gate
            .acquire(Duration::from_millis(20))
            .expect("second slot acquired after raising limit");
        let _g3 = gate
            .acquire(Duration::from_millis(20))
            .expect("third slot acquired after raising limit");
        assert!(
            gate.acquire(Duration::from_millis(10)).is_none(),
            "fourth slot should block while limit=3"
        );
    }

    #[test]
    fn b09_readiness_snapshot_reflects_incomplete_snapshot_installs() {
        let installs = snapshot_installs::SnapshotInstalls::default();
        assert_eq!(installs.incomplete_count(), 0);
        installs.begin(None, "orders", 0, 8192).expect("begin 0");
        installs.begin(None, "orders", 1, 16384).expect("begin 1");
        assert_eq!(installs.incomplete_count(), 2);
        installs.finish(None, "orders", 0, 8192).expect("finish 0");
        assert_eq!(installs.incomplete_count(), 1);
        installs.finish(None, "orders", 1, 16384).expect("finish 1");
        assert_eq!(installs.incomplete_count(), 0);
    }

    #[tokio::test]
    async fn replicate_range_stream_batch_coalesces_multi_range_into_single_fsync_and_fences_stale_epoch(
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("mirror_stream.rdb");
        let opts = crate::api::RedDBOptions::persistent(&path)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        let rt = RedDBRuntime::with_options(opts).expect("open mirror runtime");
        rt.execute_query("CREATE TABLE m_a (id INT PRIMARY KEY, v TEXT)")
            .expect("create m_a");
        rt.execute_query("CREATE TABLE m_b (id INT PRIMARY KEY, v TEXT)")
            .expect("create m_b");

        let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
            "n2",
            "http://127.0.0.1:19992",
            vec![crate::replication::supervisor::SupervisorPeer::data(
                "n2",
                "http://127.0.0.1:19992",
            )],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
        let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
        let coord = LiveClusterCoordinator::new(
            ClusterConfig::new("test", "n2", "127.0.0.1:19992", "", "", vec![]),
            Arc::clone(&sup),
        );
        coord
            .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
            .expect("attach runtime");

        let store = rt.db().store();
        let fmt = store.format_version();
        let make_rec = |coll: &str, range_id: u64, epoch: u64, lsn: u64, eid: u64| {
            let entity = crate::storage::unified::entity::UnifiedEntity::new(
                crate::storage::unified::entity::EntityId::new(eid),
                crate::storage::unified::entity::EntityKind::TableRow {
                    table: Arc::from(coll),
                    row_id: eid,
                },
                crate::storage::unified::entity::EntityData::Row(
                    crate::storage::unified::entity::RowData {
                        columns: Vec::new(),
                        named: Some(Box::new(
                            [
                                ("id".to_string(), Value::Integer(eid as i64)),
                                ("v".to_string(), Value::text(format!("val-{eid}"))),
                            ]
                            .into_iter()
                            .collect(),
                        )),
                        schema: None,
                    },
                ),
            );
            ChangeRecord {
                term: 1,
                lsn,
                timestamp: 1000,
                operation: ChangeOperation::Insert,
                collection: coll.to_string(),
                entity_id: eid,
                entity_kind: "table_row".to_string(),
                entity_bytes: Some(crate::storage::unified::UnifiedStore::serialize_entity(
                    &entity, fmt,
                )),
                metadata: None,
                publication: None,
                old_key: None,
                refresh_records: None,
                range_id: Some(range_id),
                ownership_epoch: Some(epoch),
            }
        };

        let f1 = ClusterRangeStreamFrame {
            seq: 10,
            collection: "m_a".into(),
            range_id: 1,
            term: 1,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_rec("m_a", 1, 2, 1, 1001)]),
        };
        let f2 = ClusterRangeStreamFrame {
            seq: 11,
            collection: "m_a".into(),
            range_id: 1,
            term: 1,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_rec("m_a", 1, 2, 2, 1002)]),
        };
        let f3 = ClusterRangeStreamFrame {
            seq: 12,
            collection: "m_b".into(),
            range_id: 2,
            term: 1,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_rec("m_b", 2, 2, 1, 2001)]),
        };

        let fsyncs_before = store.wal_fsync_count();
        let acks = coord.handle_replicate_range_stream_batch(vec![f1, f2, f3]);
        let fsyncs_after = store.wal_fsync_count();
        assert_eq!(acks.len(), 3);
        assert!(acks.iter().all(|a| a.accepted && !a.fenced));
        assert_eq!(acks[0].seq, 10);
        assert_eq!(acks[1].seq, 11);
        assert_eq!(acks[2].seq, 12);
        assert_eq!(acks[1].range_applied_lsn, 2);
        assert_eq!(acks[2].range_applied_lsn, 1);
        assert!(
            fsyncs_after.saturating_sub(fsyncs_before) <= 1,
            "expected <= 1 coalesced WAL fsync across 3 stream frames / 2 ranges (got {})",
            fsyncs_after.saturating_sub(fsyncs_before)
        );
        assert_eq!(coord.local_range_applied_lsn("m_a", 1), 2);
        assert_eq!(coord.local_range_applied_lsn("m_b", 2), 1);

        // Stale epoch record inside a frame must be fenced without advancing LSN.
        let stale = ClusterRangeStreamFrame {
            seq: 13,
            collection: "m_a".into(),
            range_id: 1,
            term: 1,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_rec("m_a", 1, 1, 3, 1003)]),
        };
        let stale_acks = coord.handle_replicate_range_stream_batch(vec![stale]);
        assert_eq!(stale_acks.len(), 1);
        assert!(!stale_acks[0].accepted);
        assert!(stale_acks[0].fenced);
        assert_eq!(coord.local_range_applied_lsn("m_a", 1), 2);

        // Stale frame-level epoch (< state.last_epoch) must also be fenced even
        // when local catalog has not caught up yet (P0 SIGKILL regression).
        let stale_frame_epoch = ClusterRangeStreamFrame {
            seq: 14,
            collection: "m_a".into(),
            range_id: 1,
            term: 1,
            ownership_epoch: 1,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_rec("m_a", 1, 1, 3, 1004)]),
        };
        let stale_epoch_acks = coord.handle_replicate_range_stream_batch(vec![stale_frame_epoch]);
        assert_eq!(stale_epoch_acks.len(), 1);
        assert!(!stale_epoch_acks[0].accepted);
        assert!(stale_epoch_acks[0].fenced);
        assert_eq!(coord.local_range_applied_lsn("m_a", 1), 2);

        // Returning mirror with `range_install_incomplete == true` (while
        // `state.snapshot == SnapshotInstall::Idle`) MUST transition to
        // `NeedsReset` and refuse live stream WAL instead of applying on top of
        // a stale pre-crash disk image (P0 Phase 4 SIGKILL regression).
        coord
            .snapshot_installs
            .begin(None, "m_c", 3, 16_384)
            .expect("mark incomplete install");
        let incomplete_frame = ClusterRangeStreamFrame {
            seq: 15,
            collection: "m_c".into(),
            range_id: 3,
            term: 1,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_rec("m_c", 3, 2, 1, 3001)]),
        };
        let incomplete_acks = coord.handle_replicate_range_stream_batch(vec![incomplete_frame]);
        assert_eq!(incomplete_acks.len(), 1);
        assert!(
            !incomplete_acks[0].accepted,
            "incomplete restarting mirror must never accept live stream WAL before snapshot reset"
        );
        assert_eq!(coord.local_range_applied_lsn("m_c", 3), 0);
        assert!(matches!(
            coord.range_mirror_state("m_c", 3).state.lock().snapshot,
            SnapshotInstall::NeedsReset
        ));

        // Also verify full live gRPC bidirectional streaming over loopback TCP.
        sup.attach_cluster_coordinator(&coord);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = format!("http://{}", listener.local_addr().expect("local addr"));
        let svc = crate::grpc::GrpcSupervisorService::new(Arc::clone(&sup));
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc.into_server())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await;
        });

        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let mut ack_stream = sup
            .open_replicate_range_stream(
                &addr,
                tokio_stream::wrappers::ReceiverStream::new(rx),
                Duration::from_secs(5),
            )
            .await
            .expect("open bidi mirror stream");
        tx.send(ClusterRangeStreamFrame {
            seq: 21,
            collection: "m_a".into(),
            range_id: 1,
            term: 1,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_rec("m_a", 1, 2, 3, 1004)]),
        })
        .await
        .expect("send frame 21");
        tx.send(ClusterRangeStreamFrame {
            seq: 22,
            collection: "m_b".into(),
            range_id: 2,
            term: 1,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_rec("m_b", 2, 2, 2, 2002)]),
        })
        .await
        .expect("send frame 22");
        let mut got = Vec::new();
        for _ in 0..2 {
            let ack = tokio::time::timeout(Duration::from_secs(5), ack_stream.message())
                .await
                .expect("ack timeout")
                .expect("ack status")
                .expect("ack frame");
            got.push(ack);
        }
        assert_eq!(got.len(), 2);
        assert!(got.iter().all(|a| a.accepted && !a.fenced));
        assert_eq!(coord.local_range_applied_lsn("m_a", 1), 3);
        assert_eq!(coord.local_range_applied_lsn("m_b", 2), 2);
        drop(tx);
        srv.abort();
    }

    #[test]
    fn cluster_zero_parse_fast_path_executes_param_insert_and_point_lookup_with_cdc() {
        let dir = tempfile::tempdir().expect("tempdir");
        let opts = crate::api::RedDBOptions::persistent(dir.path().join("fast_cluster.rdb"))
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        let rt = RedDBRuntime::with_options(opts).expect("runtime");
        rt.execute_query("CREATE TABLE fp_cluster (id BIGINT PRIMARY KEY, val TEXT NOT NULL)")
            .expect("create table");

        // Verify zero-parse classifier produces `parsed_expr == None` for
        // parameterized INSERT, parameterized SELECT, and literal SELECT.
        let insert_sql = "INSERT INTO fp_cluster (id, val) VALUES ($1, $2)";
        let (stmt, expr) = classify_cluster_query_with_expr(
            &rt,
            insert_sql,
            &[Value::BigInt(42), Value::text("hello")],
            None,
            |_| "id".to_string(),
            |_| None,
        );
        assert!(
            expr.is_none(),
            "parameterized INSERT should use zero-parse fast classifier"
        );
        assert!(matches!(
            stmt,
            ClusterStatement::SingleKeyOp {
                ref collection,
                ref shard_key,
                is_write: true,
            } if collection == "fp_cluster" && shard_key == b"42"
        ));

        let select_param_sql = "SELECT id, val FROM fp_cluster WHERE id = $1";
        let (stmt, expr) = classify_cluster_query_with_expr(
            &rt,
            select_param_sql,
            &[Value::BigInt(42)],
            None,
            |_| "id".to_string(),
            |_| None,
        );
        assert!(
            expr.is_none(),
            "parameterized SELECT should use zero-parse fast classifier"
        );
        assert!(matches!(
            stmt,
            ClusterStatement::SingleKeyOp {
                ref collection,
                ref shard_key,
                is_write: false,
            } if collection == "fp_cluster" && shard_key == b"42"
        ));

        let select_lit_sql = "SELECT id, val FROM fp_cluster WHERE id = 42";
        let (stmt, expr) = classify_cluster_query_with_expr(
            &rt,
            select_lit_sql,
            &[],
            None,
            |_| "id".to_string(),
            |_| None,
        );
        assert!(
            expr.is_none(),
            "literal integer point SELECT should use zero-parse fast classifier"
        );
        assert!(matches!(
            stmt,
            ClusterStatement::SingleKeyOp {
                ref collection,
                ref shard_key,
                is_write: false,
            } if collection == "fp_cluster" && shard_key == b"42"
        ));

        // Attach a live single-node cluster coordinator and confirm that
        // executing inside `LocalExecGuard` routes through `runtime-dml-fast`
        // AND emits CDC events for mirror replication!
        let handle = tokio::runtime::Runtime::new().expect("tokio rt");
        let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
            "n1",
            "http://127.0.0.1:19991",
            vec![crate::replication::supervisor::SupervisorPeer::data(
                "n1",
                "http://127.0.0.1:19991",
            )],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
        let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
        let coord = LiveClusterCoordinator::new(
            ClusterConfig::new("test", "n1", "127.0.0.1:19991", "", "", vec![]),
            Arc::clone(&sup),
        );
        coord
            .attach_runtime(rt.clone(), handle.handle().clone())
            .expect("attach runtime");
        rt.attach_cluster_coordinator(Arc::clone(&coord));
        handle
            .block_on(coord.ensure_collection_placed("fp_cluster", "id"))
            .expect("place collection");

        let cdc_before = rt.cdc_current_lsn();
        let ins_res = coord
            .intercept_query_with_expr(
                insert_sql,
                &[Value::BigInt(42), Value::text("hello")],
                None,
                None,
                0,
                false,
            )
            .expect("cluster fast param insert")
            .expect("intercepted by cluster coordinator");
        assert_eq!(ins_res.affected_rows, 1);
        assert_eq!(
            ins_res.engine, "runtime-dml-fast",
            "cluster local single-key insert must execute via try_fast_param_insert"
        );
        let cdc_events = rt.cdc_poll(cdc_before, 16);
        assert!(
            cdc_events
                .iter()
                .any(|e| e.collection == "fp_cluster" && e.operation == ChangeOperation::Insert),
            "fast-path cluster insert must still emit CDC for mirror replication"
        );

        let sel_param = coord
            .intercept_query_with_expr(select_param_sql, &[Value::BigInt(42)], None, None, 0, false)
            .expect("cluster fast param select")
            .expect("intercepted by cluster coordinator");
        assert_eq!(sel_param.result.records.len(), 1);
        assert_eq!(
            sel_param.result.records[0].get("val"),
            Some(&Value::text("hello"))
        );

        let sel_lit = coord
            .intercept_query_with_expr(select_lit_sql, &[], None, None, 0, false)
            .expect("cluster fast literal select")
            .expect("intercepted by cluster coordinator");
        assert_eq!(sel_lit.result.records.len(), 1);
        assert_eq!(
            sel_lit.result.records[0].get("val"),
            Some(&Value::text("hello"))
        );
    }

    /// Reference durability & authority oracle for `B-32` mirror replication
    /// (`IMPLEMENTATION.md` §M-18).
    struct B32MirrorOracle {
        durable_contiguous: HashMap<(String, u64), u64>,
        min_authority: HashMap<(String, u64), (u64, u64)>,
        incomplete: std::collections::HashSet<(String, u64)>,
    }

    impl B32MirrorOracle {
        fn new() -> Self {
            Self {
                durable_contiguous: HashMap::new(),
                min_authority: HashMap::new(),
                incomplete: std::collections::HashSet::new(),
            }
        }

        fn set_incomplete(&mut self, coll: &str, range_id: u64, flag: bool) {
            let key = (coll.to_string(), range_id);
            if flag {
                self.incomplete.insert(key);
            } else {
                self.incomplete.remove(&key);
            }
        }

        fn note_durable_sync(
            &mut self,
            coll: &str,
            range_id: u64,
            lsn: u64,
            term: u64,
            epoch: u64,
        ) {
            let key = (coll.to_string(), range_id);
            let cur = self.durable_contiguous.entry(key.clone()).or_insert(0);
            *cur = (*cur).max(lsn);
            let auth = self.min_authority.entry(key).or_insert((0, 0));
            auth.0 = auth.0.max(term);
            auth.1 = auth.1.max(epoch);
        }

        fn check_ack_and_watermark(
            &self,
            coll: &str,
            range_id: u64,
            ack: &ClusterRangeStreamAck,
            observed_watermark: Option<(u64, u64, u64)>,
        ) -> Result<(), String> {
            let key = (coll.to_string(), range_id);
            let durable = self.durable_contiguous.get(&key).copied().unwrap_or(0);
            let (min_term, min_epoch) = self.min_authority.get(&key).copied().unwrap_or((0, 0));

            if self.incomplete.contains(&key) {
                if ack.accepted {
                    return Err(format!(
                        "B-32 oracle violation on {coll}/{range_id}: accepted live frame seq={} on incomplete snapshot install",
                        ack.seq
                    ));
                }
                if ack.range_applied_lsn > durable {
                    return Err(format!(
                        "B-32 oracle violation on {coll}/{range_id}: applied_lsn={} advanced beyond durable={} on incomplete install",
                        ack.range_applied_lsn, durable
                    ));
                }
            }

            if ack.accepted && ack.range_applied_lsn > durable {
                return Err(format!(
                    "B-32 oracle violation on {coll}/{range_id}: positive ACK seq={} reported applied_lsn={} > durable_contiguous={durable}",
                    ack.seq, ack.range_applied_lsn
                ));
            }

            if let Some((wm_term, wm_lsn, wm_epoch)) = observed_watermark {
                if wm_lsn > durable {
                    return Err(format!(
                        "B-32 oracle violation on {coll}/{range_id}: published watermark lsn={wm_lsn} exceeds durable_contiguous={durable}"
                    ));
                }
                if wm_term < min_term || wm_epoch < min_epoch {
                    return Err(format!(
                        "B-32 oracle violation on {coll}/{range_id}: authority lowered to ({wm_term},{wm_epoch}) below ({min_term},{min_epoch})"
                    ));
                }
            }
            Ok(())
        }
    }

    fn build_b32_mirror_fixture(
        path: &std::path::Path,
        create_tables: bool,
    ) -> (RedDBRuntime, Arc<LiveClusterCoordinator>) {
        let opts = crate::api::RedDBOptions::persistent(path)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        let rt = RedDBRuntime::with_options(opts).expect("open mirror runtime");
        if create_tables {
            rt.execute_query("CREATE TABLE m_a (id INT PRIMARY KEY, v TEXT)")
                .expect("create m_a");
            rt.execute_query("CREATE TABLE m_b (id INT PRIMARY KEY, v TEXT)")
                .expect("create m_b");
        }
        let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
            "n2",
            "http://127.0.0.1:19996",
            vec![crate::replication::supervisor::SupervisorPeer::data(
                "n2",
                "http://127.0.0.1:19996",
            )],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
        let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
        let coord = LiveClusterCoordinator::new(
            ClusterConfig::new("test-b32", "n2", "127.0.0.1:19996", "", "", vec![]),
            Arc::clone(&sup),
        );
        // Bind runtime/handle without creating an `rt <-> coord` Arc cycle so
        // persistent reopen tests cleanly release the `.rdb` file lock on Drop.
        assert!(coord.runtime.set(rt.clone()).is_ok());
        assert!(coord
            .tokio_handle
            .set(tokio::runtime::Handle::current())
            .is_ok());
        (rt, coord)
    }

    fn make_b32_record(
        fmt: u32,
        coll: &str,
        range_id: u64,
        term: u64,
        epoch: u64,
        lsn: u64,
        eid: u64,
    ) -> ChangeRecord {
        let entity = crate::storage::unified::entity::UnifiedEntity::new(
            crate::storage::unified::entity::EntityId::new(eid),
            crate::storage::unified::entity::EntityKind::TableRow {
                table: Arc::from(coll),
                row_id: eid,
            },
            crate::storage::unified::entity::EntityData::Row(
                crate::storage::unified::entity::RowData {
                    columns: Vec::new(),
                    named: Some(Box::new(
                        [
                            ("id".to_string(), Value::Integer(eid as i64)),
                            ("v".to_string(), Value::text(format!("val-{eid}"))),
                        ]
                        .into_iter()
                        .collect(),
                    )),
                    schema: None,
                },
            ),
        );
        ChangeRecord {
            term,
            lsn,
            timestamp: 1_700_000_000 + lsn,
            operation: ChangeOperation::Insert,
            collection: coll.to_string(),
            entity_id: eid,
            entity_kind: "table_row".to_string(),
            entity_bytes: Some(crate::storage::unified::UnifiedStore::serialize_entity(
                &entity, fmt,
            )),
            metadata: None,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: Some(range_id),
            ownership_epoch: Some(epoch),
        }
    }

    #[tokio::test]
    async fn m18_b32_mirror_retry_durability_history_replay_and_reopen() {
        use deterministic_sim::{
            CoordinatorSimHook, Decision, Point, ReplaySchedule, Schedule, ScriptedSchedule,
            SimConfig, Step,
        };

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("m18_b32.rdb");
        let (rt, coord) = build_b32_mirror_fixture(&path, true);
        let fmt = rt.db().store().format_version();
        let mut oracle = B32MirrorOracle::new();

        // Install a per-instance observation hook so fallback reorder/reset
        // waits stay bounded inside deterministic tests (zero global state).
        let base_sched = Arc::new(ScriptedSchedule::new(SimConfig::new(
            "b32_phase1_to_3",
            31,
            "m_b/2+m_a/1",
        )));
        coord.install_sim_hook(Some(CoordinatorSimHook::new(
            0,
            base_sched as Arc<dyn deterministic_sim::Schedule>,
        )));

        // 1. Incomplete snapshot install MUST reject live stream frames without
        //    advancing applied LSN or applying onto a partial image.
        coord
            .snapshot_installs
            .begin(None, "m_a", 1, 1)
            .expect("mark m_a/1 install incomplete");
        oracle.set_incomplete("m_a", 1, true);
        let live_on_incomplete = ClusterRangeStreamFrame {
            seq: 1,
            collection: "m_a".into(),
            range_id: 1,
            term: 2,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_b32_record(
                fmt, "m_a", 1, 2, 2, 1, 1001,
            )]),
        };
        let acks = coord.handle_replicate_range_stream_batch(vec![live_on_incomplete.clone()]);
        assert_eq!(acks.len(), 1);
        assert!(!acks[0].accepted, "incomplete install must reject live WAL");
        oracle
            .check_ack_and_watermark(
                "m_a",
                1,
                &acks[0],
                coord
                    .range_watermarks
                    .read()
                    .get(&("m_a".into(), 1))
                    .copied(),
            )
            .expect("oracle: incomplete install");
        // Finish install and clear NeedsReset so live apply resumes cleanly.
        coord
            .snapshot_installs
            .finish(None, "m_a", 1, 1)
            .expect("finish install");
        coord.range_mirror_state("m_a", 1).state.lock().snapshot = SnapshotInstall::Idle;
        oracle.set_incomplete("m_a", 1, false);

        // 2. Two ranges delivered in REVERSED input order (m_b/2 BEFORE m_a/1)
        //    must sort canonically and coalesce into <= 1 WAL fsync.
        let f_b1 = ClusterRangeStreamFrame {
            seq: 10,
            collection: "m_b".into(),
            range_id: 2,
            term: 2,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_b32_record(
                fmt, "m_b", 2, 2, 2, 1, 2001,
            )]),
        };
        let f_a1 = ClusterRangeStreamFrame {
            seq: 11,
            collection: "m_a".into(),
            range_id: 1,
            term: 2,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_b32_record(
                fmt, "m_a", 1, 2, 2, 1, 1001,
            )]),
        };
        let acks = coord.handle_replicate_range_stream_batch(vec![f_b1, f_a1]);
        assert!(acks.iter().all(|a| a.accepted && !a.fenced));
        oracle.note_durable_sync("m_b", 2, 1, 2, 2);
        oracle.note_durable_sync("m_a", 1, 1, 2, 2);
        oracle
            .check_ack_and_watermark(
                "m_b",
                2,
                &acks[0],
                coord
                    .range_watermarks
                    .read()
                    .get(&("m_b".into(), 2))
                    .copied(),
            )
            .expect("oracle: reversed m_b");
        oracle
            .check_ack_and_watermark(
                "m_a",
                1,
                &acks[1],
                coord
                    .range_watermarks
                    .read()
                    .get(&("m_a".into(), 1))
                    .copied(),
            )
            .expect("oracle: reversed m_a");

        // 3. Stale term, stale epoch, and gapped LSN (lsn=4 when applied=1)
        //    must be fenced/rejected without advancing watermark or lowering authority.
        let stale_epoch = ClusterRangeStreamFrame {
            seq: 12,
            collection: "m_a".into(),
            range_id: 1,
            term: 2,
            ownership_epoch: 1,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_b32_record(
                fmt, "m_a", 1, 2, 1, 2, 1002,
            )]),
        };
        let stale_term = ClusterRangeStreamFrame {
            seq: 13,
            collection: "m_a".into(),
            range_id: 1,
            term: 1,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_b32_record(
                fmt, "m_a", 1, 1, 2, 2, 1002,
            )]),
        };
        let gapped_lsn = ClusterRangeStreamFrame {
            seq: 14,
            collection: "m_a".into(),
            range_id: 1,
            term: 2,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_b32_record(
                fmt, "m_a", 1, 2, 2, 10, 1010,
            )]),
        };
        let fenced_acks = coord.handle_replicate_range_stream_batch(vec![stale_epoch, stale_term]);
        assert!(fenced_acks.iter().all(|a| !a.accepted && a.fenced));
        for a in &fenced_acks {
            oracle
                .check_ack_and_watermark(
                    "m_a",
                    1,
                    a,
                    coord
                        .range_watermarks
                        .read()
                        .get(&("m_a".into(), 1))
                        .copied(),
                )
                .expect("oracle: stale fence");
        }
        // Gap must not acknowledge lsn=4 (falls back and times out/rejects without advancing past 1).
        let gap_acks = coord.handle_replicate_range_stream_batch(vec![gapped_lsn]);
        assert!(!gap_acks[0].accepted);
        oracle
            .check_ack_and_watermark(
                "m_a",
                1,
                &gap_acks[0],
                coord
                    .range_watermarks
                    .read()
                    .get(&("m_a".into(), 1))
                    .copied(),
            )
            .expect("oracle: gapped LSN");

        // 4. Deterministic scripted fault injection:
        //    - occ 0 at MirrorStaged -> StopBeforeNextStage (no sync, no watermark advance)
        //    - occ 0 at BeforeSync   -> FailIo on actual deferred flush (no watermark advance)
        //    - Retry + duplicate frame (lsn=1 + lsn=2 + duplicate lsn=2) -> succeeds cleanly!
        let schedule = Arc::new(
            ScriptedSchedule::new(SimConfig::new("b32_stage_failio_retry", 32, "m_a/1:lsn=2"))
                .on_step(
                    Step::new(0, Point::MirrorStaged, 0),
                    Decision::StopBeforeNextStage,
                )
                .on_step(Step::new(0, Point::BeforeSync, 0), Decision::FailIo),
        );
        let hook = CoordinatorSimHook::new(
            0,
            Arc::clone(&schedule) as Arc<dyn deterministic_sim::Schedule>,
        );
        coord.install_sim_hook(Some(Arc::clone(&hook)));

        let f_a2 = ClusterRangeStreamFrame {
            seq: 20,
            collection: "m_a".into(),
            range_id: 1,
            term: 2,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_b32_record(
                fmt, "m_a", 1, 2, 2, 2, 1002,
            )]),
        };
        // Attempt A: stops after MirrorStaged before sync.
        let ack_stop = coord.handle_replicate_range_stream_batch(vec![f_a2.clone()]);
        assert!(!ack_stop[0].accepted);
        oracle
            .check_ack_and_watermark(
                "m_a",
                1,
                &ack_stop[0],
                coord
                    .range_watermarks
                    .read()
                    .get(&("m_a".into(), 1))
                    .copied(),
            )
            .expect("oracle: stop after stage");

        // Attempt B: reaches BeforeSync and injects FailIo on deferred flush.
        let ack_fail = coord.handle_replicate_range_stream_batch(vec![f_a2.clone()]);
        assert!(!ack_fail[0].accepted);
        assert!(ack_fail[0].error.contains("FailIo"));
        oracle
            .check_ack_and_watermark(
                "m_a",
                1,
                &ack_fail[0],
                coord
                    .range_watermarks
                    .read()
                    .get(&("m_a".into(), 1))
                    .copied(),
            )
            .expect("oracle: FailIo before sync");

        // Attempt C: retry with duplicate lsn=1 and duplicate lsn=2 frames in one batch!
        let f_a1_dup = ClusterRangeStreamFrame {
            seq: 21,
            collection: "m_a".into(),
            range_id: 1,
            term: 2,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_b32_record(
                fmt, "m_a", 1, 2, 2, 1, 1001,
            )]),
        };
        let f_a2_dup = ClusterRangeStreamFrame {
            seq: 22,
            ..f_a2.clone()
        };
        let ack_retry =
            coord.handle_replicate_range_stream_batch(vec![f_a1_dup, f_a2.clone(), f_a2_dup]);
        assert!(ack_retry.iter().all(|a| a.accepted && !a.fenced));
        oracle.note_durable_sync("m_a", 1, 2, 2, 2);
        for a in &ack_retry {
            oracle
                .check_ack_and_watermark(
                    "m_a",
                    1,
                    a,
                    coord
                        .range_watermarks
                        .read()
                        .get(&("m_a".into(), 1))
                        .copied(),
                )
                .expect("oracle: retry + duplicate");
        }
        // Verify exact row count & values (zero double application).
        let rows = rt
            .execute_query("SELECT id, v FROM m_a ORDER BY id")
            .expect("select m_a")
            .result
            .records;
        assert_eq!(rows.len(), 2, "duplicate frames must never double-apply");
        assert_eq!(rows[0].get("id"), Some(&Value::Integer(1001)));
        assert_eq!(rows[1].get("id"), Some(&Value::Integer(1002)));

        // Capture trace and verify authoritative ReplaySchedule matches identically.
        let recorded_trace = schedule.trace("b32_stage_failio_retry_ok");
        assert!(recorded_trace.actual_steps.len() >= 6);
        let replay = ReplaySchedule::from_trace(&recorded_trace);
        for (step, decision) in &recorded_trace.decisions {
            assert_eq!(replay.arrive(*step), *decision);
        }
        replay
            .verify_complete()
            .expect("authoritative replay of recorded B-32 trace must succeed");

        // 5. Real durable sync succeeds, then stop right at SyncedBeforePublish
        //    (lost reply / process death before watermark publication & ACK),
        //    reopen from disk, and verify idempotent retry leaves exact state!
        let pre_publish_sched = Arc::new(
            ScriptedSchedule::new(SimConfig::new(
                "b32_synced_before_publish",
                33,
                "m_a/1:lsn=3",
            ))
            .on_step(
                Step::new(0, Point::SyncedBeforePublish, 0),
                Decision::StopBeforeNextStage,
            ),
        );
        coord.install_sim_hook(Some(CoordinatorSimHook::new(
            0,
            Arc::clone(&pre_publish_sched) as Arc<dyn deterministic_sim::Schedule>,
        )));
        let f_a3 = ClusterRangeStreamFrame {
            seq: 30,
            collection: "m_a".into(),
            range_id: 1,
            term: 2,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[make_b32_record(
                fmt, "m_a", 1, 2, 2, 3, 1003,
            )]),
        };
        let fsyncs_before = rt.db().store().wal_fsync_count();
        let ack_lost = coord.handle_replicate_range_stream_batch(vec![f_a3.clone()]);
        assert!(
            !ack_lost[0].accepted,
            "lost reply before publish must not ACK"
        );
        assert_eq!(
            coord.local_range_applied_lsn("m_a", 1),
            2,
            "watermark must not advance when stopped at SyncedBeforePublish"
        );
        assert!(
            rt.db().store().wal_fsync_count() > fsyncs_before,
            "real WAL fsync must have completed before SyncedBeforePublish cut"
        );
        drop(coord);
        drop(rt);

        // Reopen persistent DB from disk: durable lsn=3 transaction survived,
        // and idempotent retry of f_a3 succeeds with zero duplicate rows!
        let (rt2, coord2) = build_b32_mirror_fixture(&path, false);
        let persisted_rows = rt2
            .execute_query("SELECT id, v FROM m_a ORDER BY id")
            .expect("select after reopen")
            .result
            .records;
        assert_eq!(
            persisted_rows.len(),
            3,
            "durable WAL write before SyncedBeforePublish must survive restart"
        );
        // Simulate idempotent retry of lsn=1..=3 on fresh coordinator instance.
        let retry_all = coord2.handle_replicate_range_stream_batch(vec![ClusterRangeStreamFrame {
            seq: 31,
            collection: "m_a".into(),
            range_id: 1,
            term: 2,
            ownership_epoch: 2,
            owner_id: "n1".into(),
            change_records_binary: encode_change_batch_binary(&[
                make_b32_record(fmt, "m_a", 1, 2, 2, 1, 1001),
                make_b32_record(fmt, "m_a", 1, 2, 2, 2, 1002),
                make_b32_record(fmt, "m_a", 1, 2, 2, 3, 1003),
            ]),
        }]);
        assert!(retry_all[0].accepted);
        assert_eq!(retry_all[0].range_applied_lsn, 3);
        let after_retry = rt2
            .execute_query("SELECT id, v FROM m_a ORDER BY id")
            .expect("select after idempotent retry")
            .result
            .records;
        assert_eq!(
            after_retry.len(),
            3,
            "idempotent retry after SyncedBeforePublish reopen must not duplicate rows"
        );
    }

    #[tokio::test]
    async fn m18_b32_negative_control_pre_sync_watermark_advance_trips_oracle() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("m18_b32_neg.rdb");
        let (_rt, coord) = build_b32_mirror_fixture(&path, true);
        let mut oracle = B32MirrorOracle::new();
        oracle.note_durable_sync("m_a", 1, 2, 2, 2);

        // Deliberately inject the B-32 bug: advance watermark to lsn=3 BEFORE
        // durable_contiguous (2) has been synced!
        coord.record_local_range_watermark("m_a", 1, 2, 3, 2);
        let bogus_ack = ClusterRangeStreamAck {
            seq: 99,
            accepted: false,
            range_applied_lsn: 2,
            fenced: false,
            error: "sim: pre-sync failure".into(),
        };
        let err = oracle
            .check_ack_and_watermark(
                "m_a",
                1,
                &bogus_ack,
                coord
                    .range_watermarks
                    .read()
                    .get(&("m_a".into(), 1))
                    .copied(),
            )
            .expect_err("negative control: pre-sync watermark advance MUST trip B-32 oracle");
        assert!(
            err.contains("published watermark lsn=3 exceeds durable_contiguous=2"),
            "unexpected oracle error: {err}"
        );

        // Also prove positive ACK beyond durable_contiguous trips the oracle.
        let bogus_pos_ack = ClusterRangeStreamAck {
            seq: 100,
            accepted: true,
            range_applied_lsn: 3,
            fenced: false,
            error: String::new(),
        };
        let err2 = oracle
            .check_ack_and_watermark("m_a", 1, &bogus_pos_ack, Some((2, 2, 2)))
            .expect_err("negative control: positive ACK beyond durable prefix MUST trip oracle");
        assert!(
            err2.contains("positive ACK"),
            "unexpected oracle error: {err2}"
        );
    }

    #[test]
    fn b45_kv_incr_decr_and_cas_classify_as_single_key_writes() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        let cases = [
            ("KV INCR hits", "kv_default", "hits"),
            ("KV INCR counters.hits BY 5", "counters", "hits"),
            ("KV DECR stock", "kv_default", "stock"),
            ("KV DECR counters.hits BY 2", "counters", "hits"),
            ("KV CAS lock EXPECT NULL SET 'held'", "kv_default", "lock"),
            ("KV CAS counters.hits EXPECT 4 SET 10", "counters", "hits"),
        ];
        for (sql, expected_coll, expected_key) in cases {
            let (stmt, expr) = classify_cluster_query_with_expr(
                &runtime,
                sql,
                &[],
                None,
                |_| "key".into(),
                |_| None,
            );
            assert!(
                matches!(expr, Some(QueryExpr::KvCommand(_))),
                "expected parsed KvCommand for `{sql}`, got {expr:?}"
            );
            assert!(
                matches!(
                    stmt,
                    ClusterStatement::SingleKeyOp {
                        ref collection,
                        ref shard_key,
                        is_write: true,
                    } if collection == expected_coll && shard_key == expected_key.as_bytes()
                ),
                "expected SingleKeyOp write ({expected_coll}/{expected_key}) for `{sql}`"
            );
        }

        // System collections must remain LocalOnly so reject_red_config_kv handles them.
        let (sys_stmt, _) = classify_cluster_query_with_expr(
            &runtime,
            "KV INCR red.config.hits",
            &[],
            None,
            |_| "key".into(),
            |_| None,
        );
        assert!(
            matches!(sys_stmt, ClusterStatement::LocalOnly),
            "system collection KV INCR must remain LocalOnly"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn b45_three_node_cluster_replicates_kv_incr_decr_cas_and_replaces_prior_rows() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorPeer};
        use crate::replication::FailoverProfile;

        let dir = tempfile::tempdir().expect("tempdir");
        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port"))
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
        let node_ids = ["n1", "n2", "n3"];

        let all_cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
            .collect();
        let all_sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();

        let mut runtimes = Vec::new();
        let mut coords = Vec::new();
        let mut servers = Vec::new();

        for (i, listener) in listeners.into_iter().enumerate() {
            let db_path = dir.path().join(format!("{}.rdb", node_ids[i]));
            let rt = RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(db_path)
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect("cluster preset"),
            )
            .expect("persistent runtime");
            let sup_cfg = SupervisorConfig::from_failover_profile(
                node_ids[i],
                &urls[i],
                all_sup_peers.clone(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
            let mut cfg = ClusterConfig::new(
                "b45-cluster",
                node_ids[i],
                &urls[i],
                "",
                "",
                all_cluster_peers.clone(),
            );
            cfg.default_commit_policy = CommitPolicy::AckN(2);
            let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach runtime");

            let server = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addrs[i].clone(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(sup);
            let task = tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            });
            runtimes.push(rt);
            coords.push(coord);
            servers.push(task);
        }

        // Establish a 3-copy range for `counters` owned by n1 with hot mirrors n2 and n3.
        let coll = CollectionId::new("counters").unwrap();
        let range = RangeOwnership::establish(
            coll,
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::full(),
            node_identity_for_id("n1"),
            [node_identity_for_id("n2"), node_identity_for_id("n3")],
            PlacementMetadata::with_replication_factor(3),
        );
        let event = ClusterCatalogEvent::EstablishCollection {
            collection: "counters".into(),
            shard_column: "key".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![WireRangeOwnership::from_range(&range)],
            time_bucket_ns: None,
        };
        for coord in &coords {
            coord.apply_catalog_event(event.clone());
        }

        // Create the KV collection on every node (mirrors normal CREATE KV DDL broadcast).
        for rt in &runtimes {
            let _guard = LocalExecGuard::enter();
            rt.execute_query("CREATE KV counters").expect("create kv");
        }

        // Execute cluster KV operations from a mix of non-owner mirrors (n2, n3) and owner (n1)
        // via `intercept_query` (the exact cluster ingress path invoked by `QueryRequest`).
        let exec = |node_idx: usize, sql: &'static str| {
            let coord = Arc::clone(&coords[node_idx]);
            tokio::task::spawn_blocking(move || {
                coord
                    .intercept_query(sql, &[], None, 0, false)
                    .map(|opt| opt.expect("KV command must be intercepted by cluster coordinator"))
            })
        };

        // 1. KV INCR on missing key from non-owner n2 -> 1
        let r1 = exec(1, "KV INCR counters.hits")
            .await
            .unwrap()
            .expect("incr 1");
        assert_eq!(r1.result.records[0].get("value"), Some(&Value::Integer(1)));

        // 2. KV INCR BY 5 on existing key from non-owner n3 -> 6
        let r2 = exec(2, "KV INCR counters.hits BY 5")
            .await
            .unwrap()
            .expect("incr +5");
        assert_eq!(r2.result.records[0].get("value"), Some(&Value::Integer(6)));

        // 3. KV DECR BY 2 from owner n1 -> 4
        let r3 = exec(0, "KV DECR counters.hits BY 2")
            .await
            .unwrap()
            .expect("decr -2");
        assert_eq!(r3.result.records[0].get("value"), Some(&Value::Integer(4)));

        // 4. KV CAS matching value from non-owner n2 -> ok=true, value=10
        let r4 = exec(1, "KV CAS counters.hits EXPECT 4 SET 10")
            .await
            .unwrap()
            .expect("cas match");
        assert_eq!(r4.result.records[0].get("ok"), Some(&Value::Boolean(true)));
        assert_eq!(
            r4.result.records[0].get("current"),
            Some(&Value::Integer(4))
        );
        assert_eq!(r4.affected_rows, 1);

        // 5. KV CAS mismatch from non-owner n3 -> ok=false, affected_rows=0, no coverage error
        let r5 = exec(2, "KV CAS counters.hits EXPECT 999 SET 20")
            .await
            .unwrap()
            .expect("cas mismatch");
        assert_eq!(r5.result.records[0].get("ok"), Some(&Value::Boolean(false)));
        assert_eq!(
            r5.result.records[0].get("current"),
            Some(&Value::Integer(10))
        );
        assert_eq!(r5.affected_rows, 0);

        // 6. KV CAS EXPECT NULL on absent key from non-owner n2 -> ok=true; second attempt -> ok=false
        let r6 = exec(1, "KV CAS counters.lock EXPECT NULL SET 'holder-a'")
            .await
            .unwrap()
            .expect("cas expect null");
        assert_eq!(r6.result.records[0].get("ok"), Some(&Value::Boolean(true)));
        let r7 = exec(2, "KV CAS counters.lock EXPECT NULL SET 'holder-b'")
            .await
            .unwrap()
            .expect("cas expect null conflict");
        assert_eq!(r7.result.records[0].get("ok"), Some(&Value::Boolean(false)));
        assert_eq!(
            r7.result.records[0].get("current"),
            Some(&Value::text("holder-a"))
        );

        let live_kv_count = |rt: &RedDBRuntime| -> usize {
            let mut live = 0usize;
            rt.db()
                .store()
                .get_collection("counters")
                .expect("counters collection")
                .try_for_each_entity(usize::MAX, |entity| {
                    if entity.xmax == 0 {
                        live += 1;
                    }
                    true
                })
                .expect("scan counters");
            live
        };

        // 7. Verify ALL 3 nodes (owner + both hot mirrors) have the exact latest values
        //    and ZERO leaked live replaced rows — both live AND after checkpoint!
        //    (Hot mirrors retain MVCC tombstones `xmax != 0` until normal MVCC vacuum
        //    so in-flight snapshots stay consistent; live `xmax == 0` rows must be 2.)
        for (idx, rt) in runtimes.iter().enumerate() {
            let hits = rt
                .get_kv("counters", "hits")
                .expect("get_kv hits")
                .map(|(v, _)| v);
            assert_eq!(
                hits,
                Some(Value::Integer(10)),
                "node {} live hits mismatch",
                node_ids[idx]
            );
            let lock = rt
                .get_kv("counters", "lock")
                .expect("get_kv lock")
                .map(|(v, _)| v);
            assert_eq!(
                lock,
                Some(Value::text("holder-a")),
                "node {} live lock mismatch",
                node_ids[idx]
            );
            assert_eq!(
                live_kv_count(rt),
                2,
                "node {} must retain exactly 2 live KV rows without stale replacements",
                node_ids[idx]
            );

            // Checkpoint to cold B-tree backing (where non-versioned key lookup stops at
            // the first live physical row in ID order) and re-verify exact values.
            rt.checkpoint().expect("checkpoint node");
            let hits_after = rt
                .get_kv("counters", "hits")
                .expect("get_kv hits after checkpoint")
                .map(|(v, _)| v);
            assert_eq!(
                hits_after,
                Some(Value::Integer(10)),
                "node {} post-checkpoint hits mismatch (stale replaced row leaked!)",
                node_ids[idx]
            );
            assert_eq!(
                live_kv_count(rt),
                2,
                "node {} post-checkpoint live count mismatch",
                node_ids[idx]
            );
            let listed = {
                let _guard = LocalExecGuard::enter();
                rt.execute_query("KV LIST counters").expect("kv list")
            };
            assert_eq!(
                listed.result.records.len(),
                2,
                "node {} KV LIST must return exactly 2 live entries",
                node_ids[idx]
            );
        }

        // 8. Also verify fast-path KV PUT replacement tombstones/replaces prior row on mirrors.
        exec(1, "KV PUT counters.hits = '42'")
            .await
            .unwrap()
            .expect("kv put replace");
        for (idx, rt) in runtimes.iter().enumerate() {
            rt.checkpoint().expect("checkpoint after kv put");
            let hits = rt
                .get_kv("counters", "hits")
                .expect("get_kv hits after put")
                .map(|(v, _)| v);
            assert_eq!(
                hits,
                Some(Value::text("42")),
                "node {} post-PUT checkpoint hits mismatch",
                node_ids[idx]
            );
            assert_eq!(
                live_kv_count(rt),
                2,
                "node {} post-PUT live count mismatch",
                node_ids[idx]
            );
        }

        for task in servers {
            task.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn b54_set_config_durability_mode_broadcasts_strictly_durability_keys_and_eliminates_quorum_fsyncs(
    ) {
        use crate::api::DurabilityMode;
        use crate::auth::{AuthConfig, AuthStore};
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::SupervisorMode;
        use crate::replication::{FailoverProfile, SupervisorConfig, SupervisorPeer};
        use std::net::TcpListener;

        let dir = tempfile::tempdir().expect("tempdir");
        let node_ids = ["n1", "n2", "n3"];

        // 1. Verify classification scoping: `durability.*` broadcasts as DDL;
        //    unrelated node-local `SET CONFIG` keys remain strictly `LocalOnly`.
        let rt_check = RedDBRuntime::in_memory().expect("in-memory rt");
        let (dur_stmt, _) = classify_cluster_query_with_expr(
            &rt_check,
            "SET CONFIG durability.mode = 'async_window(1000)'",
            &[],
            None,
            |_| "id".to_string(),
            |_| None,
        );
        assert!(
            matches!(
                dur_stmt,
                ClusterStatement::Ddl {
                    ref collection,
                    is_create: false,
                    ..
                } if collection.is_empty()
            ),
            "SET CONFIG durability.mode must classify as broadcast DDL"
        );
        let (local_stmt, _) = classify_cluster_query_with_expr(
            &rt_check,
            "SET CONFIG log.level = 'debug'",
            &[],
            None,
            |_| "id".to_string(),
            |_| None,
        );
        assert!(
            matches!(local_stmt, ClusterStatement::LocalOnly),
            "non-durability SET CONFIG must remain strictly LocalOnly"
        );

        let mut listeners = Vec::new();
        let mut addrs = Vec::new();
        let mut urls = Vec::new();
        for _ in 0..3 {
            let l = TcpListener::bind("127.0.0.1:0").expect("bind");
            let a = l.local_addr().expect("addr").to_string();
            urls.push(format!("http://{a}"));
            addrs.push(a);
            listeners.push(l);
        }

        let all_cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
            .collect();
        let all_sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();

        let mut runtimes = Vec::new();
        let mut coords = Vec::new();
        let mut servers = Vec::new();

        for (i, listener) in listeners.into_iter().enumerate() {
            let db_path = dir.path().join(format!("{}.rdb", node_ids[i]));
            let rt = RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(db_path)
                    .with_durability_mode(DurabilityMode::WalDurableGrouped)
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect("cluster preset"),
            )
            .expect("persistent runtime");
            let sup_cfg = SupervisorConfig::from_failover_profile(
                node_ids[i],
                &urls[i],
                all_sup_peers.clone(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
            let mut cfg = ClusterConfig::new(
                "b54-cluster",
                node_ids[i],
                &urls[i],
                "",
                "",
                all_cluster_peers.clone(),
            );
            cfg.default_commit_policy = CommitPolicy::Quorum;
            let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach runtime");

            let server = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addrs[i].clone(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(sup);
            let task = tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            });
            runtimes.push(rt);
            coords.push(coord);
            servers.push(task);
        }

        // Establish 3 RF=3 ranges across n1/n2/n3 for `fastkv` and `fasttbl`.
        let make_ranges = |name: &str| {
            let coll = CollectionId::new(name).unwrap();
            let slots = [
                (
                    RangeBound::Min,
                    RangeBound::Key(5461u16.to_be_bytes().to_vec()),
                ),
                (
                    RangeBound::Key(5461u16.to_be_bytes().to_vec()),
                    RangeBound::Key(10922u16.to_be_bytes().to_vec()),
                ),
                (
                    RangeBound::Key(10922u16.to_be_bytes().to_vec()),
                    RangeBound::Max,
                ),
            ];
            let owners = [
                ("n1", ["n2", "n3"]),
                ("n2", ["n3", "n1"]),
                ("n3", ["n1", "n2"]),
            ];
            (0..3)
                .map(|idx| {
                    let bounds = RangeBounds::new(slots[idx].0.clone(), slots[idx].1.clone())
                        .expect("range bounds");
                    let range = RangeOwnership::establish(
                        coll.clone(),
                        RangeId::new((idx + 1) as u64),
                        ShardKeyMode::Hash,
                        bounds,
                        node_identity_for_id(owners[idx].0),
                        [
                            node_identity_for_id(owners[idx].1[0]),
                            node_identity_for_id(owners[idx].1[1]),
                        ],
                        PlacementMetadata::with_replication_factor(3),
                    );
                    WireRangeOwnership::from_range(&range)
                })
                .collect::<Vec<_>>()
        };

        for (name, shard_col) in [("fastkv", "key"), ("fasttbl", "id")] {
            let event = ClusterCatalogEvent::EstablishCollection {
                collection: name.into(),
                shard_column: shard_col.into(),
                shard_key_mode: "hash".into(),
                ranges: make_ranges(name),
                time_bucket_ns: None,
            };
            for coord in &coords {
                coord.apply_catalog_event(event.clone());
            }
        }
        for rt in &runtimes {
            let _guard = LocalExecGuard::enter();
            rt.execute_query("CREATE KV fastkv").expect("create fastkv");
            rt.execute_query(
                "CREATE TABLE fasttbl (id INT PRIMARY KEY, body TEXT) WITH (durability = 'async_window(1000)')",
            )
            .expect("create fasttbl");
        }

        let exec = |node_idx: usize, sql: String| {
            let coord = Arc::clone(&coords[node_idx]);
            tokio::task::spawn_blocking(move || coord.intercept_query(&sql, &[], None, 0, false))
        };

        // 2. Per-collection `WITH (durability = 'async_window(1000)')` under
        //    `CommitPolicy::Quorum`: 24 inserts across all 3 owners must execute
        //    with zero per-op fsyncs on owners AND hot mirrors (`range_cursor`).
        let before_tbl: Vec<u64> = runtimes
            .iter()
            .map(|rt| rt.db().store().wal_fsync_count())
            .collect();
        for i in 1..=24 {
            exec(
                0,
                format!("INSERT INTO fasttbl (id, body) VALUES ({i}, 'row-{i}')"),
            )
            .await
            .unwrap()
            .expect("insert fasttbl");
        }
        for (idx, rt) in runtimes.iter().enumerate() {
            let delta = rt
                .db()
                .store()
                .wal_fsync_count()
                .saturating_sub(before_tbl[idx]);
            assert!(
                delta < 4,
                "node {} executed {delta} fsyncs for 24 per-collection async_window quorum inserts",
                node_ids[idx]
            );
        }

        // 3. `SET CONFIG durability.mode = 'async_window(1000)'` issued on n1 ONLY
        //    must broadcast across n1, n2, n3 and switch all 3 stores to `Async`.
        exec(
            0,
            "SET CONFIG durability.mode = 'async_window(1000)'".into(),
        )
        .await
        .unwrap()
        .expect("set config async_window");
        for (idx, rt) in runtimes.iter().enumerate() {
            assert_eq!(
                rt.db().store().effective_durability_mode(),
                DurabilityMode::Async,
                "node {} did not receive SET CONFIG durability.mode broadcast",
                node_ids[idx]
            );
        }

        // 4. Execute 30 `KV PUT` writes (including overwrites) via n1 across all 3
        //    range owners under `CommitPolicy::Quorum` — verify zero per-op fsyncs
        //    on all 3 nodes and exact key replication across all 3 nodes.
        let before_kv: Vec<u64> = runtimes
            .iter()
            .map(|rt| rt.db().store().wal_fsync_count())
            .collect();
        for i in 0..20 {
            exec(0, format!("KV PUT fastkv.k{i} = 'v1_{i}'"))
                .await
                .unwrap()
                .expect("kv put initial");
        }
        for i in 0..10 {
            exec(0, format!("KV PUT fastkv.k{i} = 'v2_{i}'"))
                .await
                .unwrap()
                .expect("kv put overwrite");
        }
        for (idx, rt) in runtimes.iter().enumerate() {
            let delta = rt
                .db()
                .store()
                .wal_fsync_count()
                .saturating_sub(before_kv[idx]);
            assert!(
                delta < 4,
                "node {} executed {delta} fsyncs for 30 async_window quorum KV PUTs",
                node_ids[idx]
            );
        }

        // 5. Tightening back to `sync` on n1 broadcasts back to all 3 nodes and
        //    flushes every buffered async record durably across the cluster.
        exec(0, "SET CONFIG durability.mode = 'sync'".into())
            .await
            .unwrap()
            .expect("set config sync");
        for (idx, rt) in runtimes.iter().enumerate() {
            assert_eq!(
                rt.db().store().effective_durability_mode(),
                DurabilityMode::WalDurableGrouped,
                "node {} did not tighten back to sync",
                node_ids[idx]
            );
            // Spot-check replicated KV values on every node (wait briefly for the
            // 3rd RF=3 mirror outside the 2-of-3 quorum to apply asynchronously).
            for i in 0..10 {
                let expected = Value::text(format!("v2_{i}"));
                let mut matched = false;
                for _ in 0..40 {
                    if rt
                        .get_kv("fastkv", &format!("k{i}"))
                        .expect("get_kv")
                        .map(|(v, _)| v)
                        == Some(expected.clone())
                    {
                        matched = true;
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert!(
                    matched,
                    "node {} missing replicated fastkv.k{i} = v2_{i}",
                    node_ids[idx]
                );
            }
        }

        for task in servers {
            task.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn b45b_execute_local_range_write_skips_vanished_cross_range_insert_and_fails_closed() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorPeer};
        use crate::replication::FailoverProfile;

        let dir = tempfile::tempdir().expect("tempdir");
        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port"))
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
        let node_ids = ["n1", "n2", "n3"];

        let all_cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
            .collect();
        let all_sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();

        let mut runtimes = Vec::new();
        let mut coords = Vec::new();
        let mut servers = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let db_path = dir.path().join(format!("{}.rdb", node_ids[i]));
            let rt = RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(db_path)
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect("cluster preset"),
            )
            .expect("persistent runtime");
            let sup_cfg = SupervisorConfig::from_failover_profile(
                node_ids[i],
                &urls[i],
                all_sup_peers.clone(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
            let mut cfg = ClusterConfig::new(
                "b45b-unit-cluster",
                node_ids[i],
                &urls[i],
                "",
                "",
                all_cluster_peers.clone(),
            );
            cfg.default_commit_policy = CommitPolicy::Quorum;
            let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach runtime");

            let server = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addrs[i].clone(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(sup);
            let task = tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            });
            runtimes.push(rt);
            coords.push(coord);
            servers.push(task);
        }

        let coll = CollectionId::new("kv_vanish").unwrap();
        let range = RangeOwnership::establish(
            coll.clone(),
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::full(),
            node_identity_for_id("n1"),
            [node_identity_for_id("n2"), node_identity_for_id("n3")],
            PlacementMetadata::with_replication_factor(3),
        );
        let event = ClusterCatalogEvent::EstablishCollection {
            collection: "kv_vanish".into(),
            shard_column: "key".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![WireRangeOwnership::from_range(&range)],
            time_bucket_ns: None,
        };
        for coord in &coords {
            coord.apply_catalog_event(event.clone());
        }
        for rt in &runtimes {
            let _guard = LocalExecGuard::enter();
            rt.execute_query("CREATE KV kv_vanish").expect("create kv");
        }

        // 1. A vanished cross-range `Insert(dead_id)` mixed with our live
        //    `Insert(live_id)` must be skipped cleanly without poisoning mirrors.
        let coord0 = Arc::clone(&coords[0]);
        let rt0 = runtimes[0].clone();
        let coll_clone = coll.clone();
        tokio::task::spawn_blocking(move || {
            coord0
                .execute_local_range_write(
                    &coll_clone,
                    b"live_key",
                    RangeId::new(1),
                    OwnershipEpoch::initial(),
                    Some(CommitPolicy::Quorum),
                    Duration::from_secs(5),
                    || {
                        rt0.execute_query("KV PUT kv_vanish.live_key = 'v1'")?;
                        let (_, live_id) = rt0
                            .get_kv("kv_vanish", "live_key")?
                            .expect("live_key inserted");
                        let dead_id = 999_999_999u64;
                        let changes = vec![
                            (ChangeOperation::Insert, dead_id, "kv".to_string()),
                            (ChangeOperation::Insert, live_id.raw(), "kv".to_string()),
                        ];
                        Ok(((), 1, changes.into_iter()))
                    },
                )
                .expect("vanished cross-range insert must be skipped without poisoning mirrors");
        })
        .await
        .unwrap();

        // 2. If ONLY a vanished `Insert` is returned with `expected == 1`,
        //    `check_replication_coverage` still fails closed with `CommitUncertain`
        //    WITHOUT shipping a payload-less record that wedges mirrors.
        let coord0 = Arc::clone(&coords[0]);
        let coll_clone = coll.clone();
        let err = tokio::task::spawn_blocking(move || {
            coord0.execute_local_range_write(
                &coll_clone,
                b"missing_key",
                RangeId::new(1),
                OwnershipEpoch::initial(),
                Some(CommitPolicy::Quorum),
                Duration::from_secs(5),
                || {
                    let changes = vec![(ChangeOperation::Insert, 888_888_888u64, "kv".to_string())];
                    Ok(((), 1, changes.into_iter()))
                },
            )
        })
        .await
        .unwrap()
        .expect_err("zero captured rows for expected=1 must fail closed");
        assert!(
            matches!(err, RedDBError::CommitUncertain { .. }),
            "expected CommitUncertain, got {err:?}"
        );

        // 3. Subsequent normal KV write on the same range MUST still succeed on
        //    mirrors (proving neither step 1 nor step 2 wedged the mirror stream).
        let coord1 = Arc::clone(&coords[1]);
        let res = tokio::task::spawn_blocking(move || {
            coord1.intercept_query("KV INCR kv_vanish.after BY 1", &[], None, 0, false)
        })
        .await
        .unwrap()
        .expect("follow-up KV INCR must succeed cleanly")
        .expect("intercepted");
        assert_eq!(res.result.records[0].get("value"), Some(&Value::Integer(1)));

        for task in servers {
            task.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn b45b_multi_range_concurrent_kv_incr_and_ttl_never_poison_mirrors() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorPeer};
        use crate::replication::FailoverProfile;

        let dir = tempfile::tempdir().expect("tempdir");
        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port"))
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
        let node_ids = ["n1", "n2", "n3"];

        let all_cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
            .collect();
        let all_sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();

        let mut runtimes = Vec::new();
        let mut coords = Vec::new();
        let mut servers = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let db_path = dir.path().join(format!("{}.rdb", node_ids[i]));
            let rt = RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(db_path)
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect("cluster preset"),
            )
            .expect("persistent runtime");
            let sup_cfg = SupervisorConfig::from_failover_profile(
                node_ids[i],
                &urls[i],
                all_sup_peers.clone(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
            let mut cfg = ClusterConfig::new(
                "b45b-multi-range-cluster",
                node_ids[i],
                &urls[i],
                "",
                "",
                all_cluster_peers.clone(),
            );
            cfg.default_commit_policy = CommitPolicy::Quorum;
            let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach runtime");

            let server = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addrs[i].clone(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(sup);
            let task = tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            });
            runtimes.push(rt);
            coords.push(coord);
            servers.push(task);
        }

        // Establish 6 RF=3 hash ranges (2 owned by each node — exact production
        // 3-node layout where concurrent writers on two ranges of `bench_kv` run
        // simultaneously on the same node under independent `range_write_lock`s).
        let coll = CollectionId::new("bench_kv").unwrap();
        let n_ranges: u16 = 6;
        let stride = PRODUCTION_HASH_SLOT_COUNT / n_ranges;
        let mut ranges = Vec::new();
        for idx in 0..n_ranges {
            let lo = if idx == 0 {
                RangeBound::Min
            } else {
                RangeBound::Key((idx * stride).to_be_bytes().to_vec())
            };
            let hi = if idx + 1 == n_ranges {
                RangeBound::Max
            } else {
                RangeBound::Key(((idx + 1) * stride).to_be_bytes().to_vec())
            };
            let owner_idx = (idx as usize) % 3;
            let r1 = (owner_idx + 1) % 3;
            let r2 = (owner_idx + 2) % 3;
            let range = RangeOwnership::establish(
                coll.clone(),
                RangeId::new(u64::from(idx) + 1),
                ShardKeyMode::Hash,
                RangeBounds::new(lo, hi).expect("valid range bounds"),
                node_identity_for_id(node_ids[owner_idx]),
                [
                    node_identity_for_id(node_ids[r1]),
                    node_identity_for_id(node_ids[r2]),
                ],
                PlacementMetadata::with_replication_factor(3),
            );
            ranges.push(WireRangeOwnership::from_range(&range));
        }
        let event = ClusterCatalogEvent::EstablishCollection {
            collection: "bench_kv".into(),
            shard_column: "key".into(),
            shard_key_mode: "hash".into(),
            ranges,
            time_bucket_ns: None,
        };
        for coord in &coords {
            coord.apply_catalog_event(event.clone());
        }
        for rt in &runtimes {
            let _guard = LocalExecGuard::enter();
            rt.execute_query("CREATE KV bench_kv").expect("create kv");
        }

        // Switch to async_window(1000) so the stress test hammers 8w concurrent
        // multi-range replacements at maximum contention speed without burning
        // seconds on local test fsyncs.
        {
            let coord0 = Arc::clone(&coords[0]);
            tokio::task::spawn_blocking(move || {
                coord0.intercept_query(
                    "SET CONFIG durability.mode = 'async_window(1000)'",
                    &[],
                    None,
                    0,
                    false,
                )
            })
            .await
            .unwrap()
            .expect("set async_window");
        }

        // Phase 1: 8 concurrent workers × 40 ops = 320 sharded KV INCRs across
        // 32 counter keys spanning all 6 ranges (2 ranges concurrently active per node).
        const N_WORKERS: usize = 8;
        const OPS_PER_WORKER: usize = 40;
        const N_CTRS: usize = 32;
        let mut handles = Vec::with_capacity(N_WORKERS);
        for tid in 0..N_WORKERS {
            let coord = Arc::clone(&coords[0]);
            handles.push(tokio::task::spawn_blocking(move || {
                for step in 0..OPS_PER_WORKER {
                    let cidx = (tid * 7 + step) % N_CTRS;
                    let sql = format!("KV INCR bench_kv.ctr_{cidx:02} BY 1");
                    coord
                        .intercept_query(&sql, &[], None, 0, false)
                        .unwrap_or_else(|e| panic!("worker {tid} step {step} `{sql}` failed: {e}"))
                        .expect("intercepted");
                }
            }));
        }
        for h in handles {
            h.await.expect("sharded worker completed without error");
        }

        // Phase 2: 8 concurrent workers × 15 ops = 120 hot-key KV INCRs on 1 key.
        let mut hot_handles = Vec::with_capacity(N_WORKERS);
        for tid in 0..N_WORKERS {
            let coord = Arc::clone(&coords[0]);
            hot_handles.push(tokio::task::spawn_blocking(move || {
                for step in 0..15 {
                    coord
                        .intercept_query("KV INCR bench_kv.hot_ctr BY 1", &[], None, 0, false)
                        .unwrap_or_else(|e| panic!("hot worker {tid} step {step} failed: {e}"))
                        .expect("intercepted");
                }
            }));
        }
        for h in hot_handles {
            h.await.expect("hot worker completed without error");
        }

        // Phase 3: 30 TTL KV PUTs across all 3 ingress nodes and all 6 ranges.
        for i in 1..=30usize {
            let coord = Arc::clone(&coords[i % 3]);
            let sql = format!("KV PUT bench_kv.ttl_{i:04} = 'val_{i:04}' EXPIRE 30 s");
            tokio::task::spawn_blocking(move || coord.intercept_query(&sql, &[], None, 0, false))
                .await
                .unwrap()
                .unwrap_or_else(|e| panic!("TTL put {i} failed: {e}"))
                .expect("intercepted");
        }

        // Verify exact counter sums and hot_ctr on EVERY node (wait briefly for
        // the 3rd RF=3 mirror outside the 2-of-3 quorum to apply asynchronously).
        let expected_sharded_sum = (N_WORKERS * OPS_PER_WORKER) as i64;
        let expected_hot = (N_WORKERS * 15) as i64;
        for (idx, rt) in runtimes.iter().enumerate() {
            let mut matched = false;
            for _ in 0..50 {
                let mut sum = 0i64;
                for cidx in 0..N_CTRS {
                    if let Some((Value::Integer(n), _)) = rt
                        .get_kv("bench_kv", &format!("ctr_{cidx:02}"))
                        .expect("get")
                    {
                        sum += n;
                    }
                }
                let hot = rt
                    .get_kv("bench_kv", "hot_ctr")
                    .expect("get hot")
                    .and_then(|(v, _)| match v {
                        Value::Integer(n) => Some(n),
                        _ => None,
                    });
                if sum == expected_sharded_sum && hot == Some(expected_hot) {
                    matched = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(
                matched,
                "node {} did not converge to sharded_sum={expected_sharded_sum} and hot={expected_hot}",
                node_ids[idx]
            );
        }

        for task in servers {
            task.abort();
        }
    }

    #[test]
    fn b66_local_hot_eligible_read_executes_directly_under_8_readers_and_beats_coalesced() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b66-local-direct.rdb");
        let opts = crate::api::RedDBOptions::persistent(&path);
        let rt = RedDBRuntime::with_options(opts).expect("open runtime");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query("CREATE TABLE b66_hot (id INT PRIMARY KEY, v INT)")
            .expect("create table");

        let handle = tokio::runtime::Runtime::new().expect("tokio rt");
        let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
            "n1",
            "http://127.0.0.1:19991",
            vec![crate::replication::supervisor::SupervisorPeer::data(
                "n1",
                "http://127.0.0.1:19991",
            )],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
        let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
        let coord = LiveClusterCoordinator::new(
            ClusterConfig::new("b66-test", "n1", "127.0.0.1:19991", "", "", vec![]),
            Arc::clone(&sup),
        );
        coord
            .attach_runtime(rt.clone(), handle.handle().clone())
            .expect("attach runtime");
        rt.attach_cluster_coordinator(Arc::clone(&coord));
        handle
            .block_on(coord.ensure_collection_placed("b66_hot", "id"))
            .expect("place collection");

        coord
            .intercept_query(
                "INSERT INTO b66_hot (id, v) VALUES (1, 777)",
                &[],
                None,
                0,
                false,
            )
            .expect("insert seed")
            .expect("intercepted");

        // Phase 1: Default B-66 direct local execution under 8 concurrent readers.
        const N_READERS: usize = 8;
        const READS_PER_READER: usize = 128;
        let start_barrier = Arc::new(std::sync::Barrier::new(N_READERS));
        let direct_t0 = Instant::now();
        let mut readers = Vec::with_capacity(N_READERS);
        for _ in 0..N_READERS {
            let c = Arc::clone(&coord);
            let b = Arc::clone(&start_barrier);
            readers.push(std::thread::spawn(move || {
                b.wait();
                for _ in 0..READS_PER_READER {
                    let res = c
                        .intercept_query("SELECT v FROM b66_hot WHERE id = 1", &[], None, 0, false)
                        .expect("direct local read ok")
                        .expect("intercepted");
                    assert_eq!(res.result.records.len(), 1);
                    assert_eq!(res.result.records[0].get("v"), Some(&Value::Integer(777)));
                }
            }));
        }
        for h in readers {
            h.join().expect("direct reader joined");
        }
        let _direct_elapsed = direct_t0.elapsed();

        let t_direct = coord.singleflight_read_telemetry();
        let expected_reads = (N_READERS * READS_PER_READER) as u64;
        assert!(!t_direct.local_coalescing_enabled);
        assert_eq!(t_direct.local_direct, expected_reads);
        assert_eq!(t_direct.local_waves_executed, 0);
        assert_eq!(t_direct.local_reads_coalesced, 0);
        assert_eq!(t_direct.forward_waves_executed, 0);
        assert_eq!(t_direct.forward_reads_coalesced, 0);
        assert_eq!(
            t_direct.local_service_lt_100us
                + t_direct.local_service_100us_to_1ms
                + t_direct.local_service_ge_1ms,
            expected_reads
        );

        // Phase 2: MVCC visibility after UPDATE is observed immediately on direct local reads,
        // and non-coalesceable SQL (`NOW()`) bypasses pilot counters cleanly.
        coord
            .intercept_query(
                "UPDATE b66_hot SET v = 888 WHERE id = 1",
                &[],
                None,
                0,
                false,
            )
            .expect("update ok")
            .expect("intercepted");
        let after_update = coord
            .intercept_query("SELECT v FROM b66_hot WHERE id = 1", &[], None, 0, false)
            .expect("post-update direct read")
            .expect("intercepted");
        assert_eq!(
            after_update.result.records[0].get("v"),
            Some(&Value::Integer(888))
        );
        let t_after_update = coord.singleflight_read_telemetry();
        assert_eq!(t_after_update.local_direct, expected_reads + 1);

        let now_res = coord
            .intercept_query(
                "SELECT NOW(), v FROM b66_hot WHERE id = 1",
                &[],
                None,
                0,
                false,
            )
            .expect("volatile sql ok")
            .expect("intercepted");
        assert_eq!(
            now_res.result.records[0].get("v"),
            Some(&Value::Integer(888))
        );
        let t_after_now = coord.singleflight_read_telemetry();
        assert_eq!(
            t_after_now.local_direct,
            expected_reads + 1,
            "non-coalesceable volatile SQL must not be counted as pilot-eligible local_direct"
        );

        // Phase 3: Rollback toggle (`set_local_read_coalescing_for_test(true)`) cleanly
        // restores local wave coalescing for A/B verification.
        coord.set_local_read_coalescing_for_test(true);
        let rb_barrier = Arc::new(std::sync::Barrier::new(N_READERS));
        let mut rb_readers = Vec::with_capacity(N_READERS);
        for _ in 0..N_READERS {
            let c = Arc::clone(&coord);
            let b = Arc::clone(&rb_barrier);
            rb_readers.push(std::thread::spawn(move || {
                b.wait();
                for _ in 0..64 {
                    let res = c
                        .intercept_query("SELECT v FROM b66_hot WHERE id = 1", &[], None, 0, false)
                        .expect("coalesced local read ok")
                        .expect("intercepted");
                    assert_eq!(res.result.records[0].get("v"), Some(&Value::Integer(888)));
                }
            }));
        }
        for h in rb_readers {
            h.join().expect("rollback reader joined");
        }
        let t_rb = coord.singleflight_read_telemetry();
        assert!(t_rb.local_coalescing_enabled);
        assert!(t_rb.local_waves_executed > 0);
        assert_eq!(
            t_rb.local_waves_executed + t_rb.local_reads_coalesced,
            (N_READERS * 64) as u64
        );
    }

    #[test]
    fn b66_owner_change_epoch_bump_and_incomplete_range_fence_direct_local_reads() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b66-fence.rdb");
        let opts = crate::api::RedDBOptions::persistent(&path);
        let rt = RedDBRuntime::with_options(opts).expect("open runtime");
        rt.execute_query("CREATE TABLE b66_fence (id INT PRIMARY KEY, v INT)")
            .expect("create table");

        let handle = tokio::runtime::Runtime::new().expect("tokio rt");
        let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
            "n1",
            "http://127.0.0.1:19991",
            vec![
                crate::replication::supervisor::SupervisorPeer::data(
                    "n1",
                    "http://127.0.0.1:19991",
                ),
                crate::replication::supervisor::SupervisorPeer::data(
                    "n2",
                    "http://127.0.0.1:19992",
                ),
            ],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
        let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
        let peers = vec![
            ClusterPeerInfo::data("n1", "http://127.0.0.1:19991", "", ""),
            ClusterPeerInfo::data("n2", "http://127.0.0.1:19992", "", ""),
        ];
        let coord = LiveClusterCoordinator::new(
            ClusterConfig::new("b66-fence", "n1", "http://127.0.0.1:19991", "", "", peers),
            Arc::clone(&sup),
        );
        coord
            .attach_runtime(rt.clone(), handle.handle().clone())
            .expect("attach runtime");
        rt.attach_cluster_coordinator(Arc::clone(&coord));

        let coll = CollectionId::new("b66_fence").expect("coll");
        let initial_range = RangeOwnership::establish(
            coll.clone(),
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::new(RangeBound::Min, RangeBound::Max).expect("bounds"),
            node_identity_for_id("n1"),
            [node_identity_for_id("n2")],
            PlacementMetadata::with_replication_factor(2),
        );
        coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
            collection: "b66_fence".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![WireRangeOwnership::from_range(&initial_range)],
            time_bucket_ns: None,
        });
        {
            let _guard = LocalExecGuard::enter();
            rt.execute_query("INSERT INTO b66_fence (id, v) VALUES (1, 101)")
                .expect("seed row");
        }

        // Baseline direct read succeeds.
        let baseline = coord
            .intercept_query("SELECT v FROM b66_fence WHERE id = 1", &[], None, 0, true)
            .expect("baseline ok")
            .expect("intercepted");
        assert_eq!(
            baseline.result.records[0].get("v"),
            Some(&Value::Integer(101))
        );
        assert_eq!(coord.singleflight_read_telemetry().local_direct, 1);

        // 1. Incomplete snapshot install fences direct local read fail-closed.
        coord
            .snapshot_installs
            .begin(None, "b66_fence", 1, 16_384)
            .expect("begin incomplete install");
        let inc_err = coord
            .intercept_query("SELECT v FROM b66_fence WHERE id = 1", &[], None, 0, true)
            .expect_err("incomplete range must fence direct local read");
        assert!(
            inc_err.to_string().contains(OWNER_UNAVAILABLE),
            "unexpected incomplete-range error: {inc_err}"
        );
        coord
            .snapshot_installs
            .finish(None, "b66_fence", 1, 16_384)
            .expect("finish install");
        let post_finish = coord
            .intercept_query("SELECT v FROM b66_fence WHERE id = 1", &[], None, 0, true)
            .expect("post-finish ok")
            .expect("intercepted");
        assert_eq!(
            post_finish.result.records[0].get("v"),
            Some(&Value::Integer(101))
        );

        // 2. Epoch bump fences any stale-epoch local execution immediately.
        let mut bumped = WireRangeOwnership::from_range(&initial_range);
        bumped.ownership_epoch += 1;
        coord.apply_catalog_event(ClusterCatalogEvent::UpdateRange { range: bumped });
        let stale_epoch_err = coord
            .execute_local_single_key(
                &coll,
                b"1",
                RangeId::new(1),
                initial_range.epoch(),
                "SELECT v FROM b66_fence WHERE id = 1",
                &[],
                None,
                false,
                None,
            )
            .expect_err("stale epoch must be fenced on direct local execution");
        assert!(stale_epoch_err.to_string().contains(SCATTER_UNAVAILABLE));

        // 3. Owner transfer to `n2` with `epoch + 2` redirects cleanly instead of reading locally.
        let direct_before_transfer = coord.singleflight_read_telemetry().local_direct;
        let mut transferred = WireRangeOwnership::from_range(&initial_range);
        transferred.owner_id = "n2".into();
        transferred.hot_mirror_replicas = vec!["n1".into()];
        transferred.ownership_epoch += 2;
        coord.apply_catalog_event(ClusterCatalogEvent::UpdateRange { range: transferred });
        let redirect = coord
            .intercept_query("SELECT v FROM b66_fence WHERE id = 1", &[], None, 0, true)
            .expect_err("transferred owner must redirect rather than serve locally");
        match redirect {
            RedDBError::MovedRedirect(r) => {
                assert_eq!(r.collection, "b66_fence");
                assert_eq!(r.range_id, 1);
                assert_eq!(r.owner_addr, "http://127.0.0.1:19992");
                assert_eq!(r.ownership_epoch, initial_range.epoch().value() + 2);
            }
            other => panic!("expected MovedRedirect after owner transfer, got: {other:?}"),
        }
        assert_eq!(
            coord.singleflight_read_telemetry().local_direct,
            direct_before_transfer,
            "transferred range must not execute direct local read"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn b66_remote_forward_path_still_coalesces_waves_under_burst_contention() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::{
            SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
        };
        use crate::replication::FailoverProfile;

        let dir = tempfile::tempdir().expect("tempdir");
        let listeners: Vec<std::net::TcpListener> = (0..2)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port"))
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().expect("local_addr").to_string())
            .collect();
        let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();

        let node_ids = ["n1", "n2"];
        let all_sup_peers: Vec<SupervisorPeer> = (0..2)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();
        let all_cluster_peers: Vec<ClusterPeerInfo> = (0..2)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
            .collect();

        let mut runtimes = Vec::new();
        let mut coords = Vec::new();
        let mut servers = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let opts = crate::api::RedDBOptions::persistent(dir.path().join(format!("n{i}.rdb")));
            let rt = RedDBRuntime::with_options(opts).expect("open rt");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            let sup_cfg = SupervisorConfig::from_failover_profile(
                node_ids[i],
                &urls[i],
                all_sup_peers.clone(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
            let cfg = ClusterConfig::new(
                "b66-fwd-cluster",
                node_ids[i],
                &urls[i],
                "",
                "",
                all_cluster_peers.clone(),
            );
            let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach runtime");
            rt.attach_cluster_coordinator(Arc::clone(&coord));

            let server = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addrs[i].clone(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(sup);
            let task = tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            });
            runtimes.push(rt);
            coords.push(coord);
            servers.push(task);
        }

        // Single range owned by `n1` (`coords[0]`); `n2` (`coords[1]`) forwards reads to `n1`.
        let coll = CollectionId::new("b66_fwd").unwrap();
        let range = RangeOwnership::establish(
            coll,
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::new(RangeBound::Min, RangeBound::Max).expect("bounds"),
            node_identity_for_id("n1"),
            [node_identity_for_id("n2")],
            PlacementMetadata::with_replication_factor(2),
        );
        let event = ClusterCatalogEvent::EstablishCollection {
            collection: "b66_fwd".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![WireRangeOwnership::from_range(&range)],
            time_bucket_ns: None,
        };
        for coord in &coords {
            coord.apply_catalog_event(event.clone());
        }
        for rt in &runtimes {
            let _guard = LocalExecGuard::enter();
            rt.execute_query("CREATE TABLE b66_fwd (id INT PRIMARY KEY, v INT)")
                .expect("create table");
        }
        {
            let _guard = LocalExecGuard::enter();
            runtimes[0]
                .execute_query("INSERT INTO b66_fwd (id, v) VALUES (1, 42)")
                .expect("seed owner");
        }

        // Warm peer gRPC channel once.
        let warm_coord = Arc::clone(&coords[1]);
        let warm = tokio::task::spawn_blocking(move || {
            warm_coord
                .intercept_query("SELECT v FROM b66_fwd WHERE id = 1", &[], None, 0, false)
                .expect("warm forward ok")
                .expect("intercepted")
        })
        .await
        .expect("warm join");
        assert_eq!(warm.result.records[0].get("v"), Some(&Value::Integer(42)));

        // Burst 16 concurrent readers on non-owner `n2` (8 iterations each = 128 reads).
        const N_FWD_READERS: usize = 16;
        const ITERS: usize = 8;
        let barrier = Arc::new(std::sync::Barrier::new(N_FWD_READERS));
        let mut handles = Vec::with_capacity(N_FWD_READERS);
        for _ in 0..N_FWD_READERS {
            let c = Arc::clone(&coords[1]);
            let b = Arc::clone(&barrier);
            handles.push(tokio::task::spawn_blocking(move || {
                b.wait();
                for _ in 0..ITERS {
                    let res = c
                        .intercept_query("SELECT v FROM b66_fwd WHERE id = 1", &[], None, 0, false)
                        .expect("forwarded read ok")
                        .expect("intercepted");
                    assert_eq!(res.result.records[0].get("v"), Some(&Value::Integer(42)));
                }
            }));
        }
        for h in handles {
            h.await.expect("fwd worker joined");
        }

        let fwd_tel = coords[1].singleflight_read_telemetry();
        let owner_tel = coords[0].singleflight_read_telemetry();
        let total_fwd_reads = 1u64 + (N_FWD_READERS * ITERS) as u64;
        assert_eq!(fwd_tel.local_direct, 0);
        assert_eq!(fwd_tel.local_waves_executed, 0);
        assert!(
            fwd_tel.forward_waves_executed > 0,
            "forward path must execute coalesced waves: {fwd_tel:?}"
        );
        assert!(
            fwd_tel.forward_reads_coalesced > 0,
            "16-reader burst on remote forward path must coalesce reads: {fwd_tel:?}"
        );
        assert_eq!(
            fwd_tel.forward_waves_executed + fwd_tel.forward_reads_coalesced,
            total_fwd_reads
        );
        assert!(fwd_tel.max_wave_size >= 2);
        assert_eq!(
            fwd_tel.forward_service_lt_100us
                + fwd_tel.forward_service_100us_to_1ms
                + fwd_tel.forward_service_ge_1ms,
            fwd_tel.forward_waves_executed
        );

        // Meanwhile owner `n1` executed every received forwarded wave DIRECTLY (0 local coalescing!).
        assert_eq!(owner_tel.local_waves_executed, 0);
        assert_eq!(owner_tel.local_reads_coalesced, 0);
        assert_eq!(owner_tel.local_direct, fwd_tel.forward_waves_executed);

        for task in servers {
            task.abort();
        }
    }

    #[test]
    fn b69_count_star_and_agg_spec_classification_invariants() {
        let parse_tq = |sql: &str| match parse_multi(sql).expect("parse sql") {
            QueryExpr::Table(tq) => tq,
            other => panic!("expected TableQuery for {sql}, got {other:?}"),
        };

        // Literal COUNT(*) (with or without alias/LIMIT/OFFSET) uses the COUNT(*) shortcut
        // and preserves explicit output aliases.
        let tq_star = parse_tq("SELECT COUNT(*) FROM orders");
        assert!(is_count_star_query(&tq_star));
        assert_eq!(count_star_output_name(Some(&tq_star)), "count");

        let tq_star_alias = parse_tq("SELECT COUNT(*) AS n FROM orders");
        assert!(is_count_star_query(&tq_star_alias));
        assert_eq!(count_star_output_name(Some(&tq_star_alias)), "n");

        let tq_star_lim = parse_tq("SELECT COUNT(*) AS n FROM orders LIMIT 1 OFFSET 1");
        assert!(is_count_star_query(&tq_star_lim));
        assert_eq!(count_star_output_name(Some(&tq_star_lim)), "n");

        // Non-`*` COUNT variants MUST NOT take the COUNT(*) shortcut and MUST NOT
        // be misclassified as `DistAggKind::CountStar`.
        let tq_col = parse_tq("SELECT COUNT(amount) FROM orders");
        assert!(!is_count_star_query(&tq_col));
        let spec_col = extract_distributed_agg_spec(&tq_col).expect("COUNT(amount) spec");
        assert!(matches!(
            spec_col.items.as_slice(),
            [DistAggItem::Agg {
                kind: DistAggKind::CountCol,
                arg_col: Some(col),
                ..
            }] if col == "amount"
        ));

        let tq_null = parse_tq("SELECT COUNT(NULL) FROM orders");
        assert!(!is_count_star_query(&tq_null));
        let spec_null = extract_distributed_agg_spec(&tq_null).expect("COUNT(NULL) spec");
        assert!(matches!(
            spec_null.items.as_slice(),
            [DistAggItem::Agg {
                kind: DistAggKind::CountNull,
                arg_col: None,
                ..
            }]
        ));

        let tq_lit = parse_tq("SELECT COUNT(1) FROM orders");
        assert!(!is_count_star_query(&tq_lit));
        let spec_lit = extract_distributed_agg_spec(&tq_lit).expect("COUNT(1) spec");
        assert!(matches!(
            spec_lit.items.as_slice(),
            [DistAggItem::Agg {
                kind: DistAggKind::CountNonNullLit,
                arg_col: None,
                ..
            }]
        ));

        let tq_mixed = parse_tq("SELECT COUNT(NULL), COUNT(amount), SUM(amount) FROM orders");
        assert!(!is_count_star_query(&tq_mixed));
        let spec_mixed = extract_distributed_agg_spec(&tq_mixed).expect("mixed spec");
        assert_eq!(spec_mixed.items.len(), 3);
        assert!(matches!(
            spec_mixed.items[0],
            DistAggItem::Agg {
                kind: DistAggKind::CountNull,
                ..
            }
        ));
        assert!(matches!(
            spec_mixed.items[1],
            DistAggItem::Agg {
                kind: DistAggKind::CountCol,
                ..
            }
        ));
        assert!(matches!(
            spec_mixed.items[2],
            DistAggItem::Agg {
                kind: DistAggKind::Sum,
                ..
            }
        ));

        // ORDER BY over aliased aggregate binds BEFORE display aliases are applied.
        let tq_ord_expr = parse_tq(
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY SUM(amount) DESC LIMIT 1",
        );
        let spec_ord_expr = extract_distributed_agg_spec(&tq_ord_expr).expect("ORDER BY expr spec");
        assert_eq!(
            spec_ord_expr.resolved_order_by,
            vec![ResolvedAggOrderBy {
                item_idx: 1,
                ascending: false,
                nulls_first: true,
            }]
        );

        let tq_ord_alias = parse_tq(
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY total DESC LIMIT 1",
        );
        let spec_ord_alias =
            extract_distributed_agg_spec(&tq_ord_alias).expect("ORDER BY alias spec");
        assert_eq!(spec_ord_alias.resolved_order_by[0].item_idx, 1);

        // Unresolved ORDER BY, COUNT(DISTINCT ...), and HAVING MUST fail closed with
        // explicit unsupported reasons (never silently sorting as NULL or falling through).
        for bad_sql in [
            "SELECT COUNT(DISTINCT amount) FROM orders",
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id HAVING SUM(amount) > 12",
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY missing_col DESC LIMIT 1",
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY AVG(amount) DESC LIMIT 1",
        ] {
            let tq = parse_tq(bad_sql);
            assert!(!is_count_star_query(&tq), "must not use count(*) for {bad_sql}");
            match plan_distributed_agg(&tq) {
                DistributedAggPlan::Unsupported(reason) => {
                    assert!(
                        reason.to_ascii_lowercase().contains("unsupported"),
                        "expected explicit unsupported reason for {bad_sql}, got: {reason}"
                    );
                }
                DistributedAggPlan::Supported(_) => {
                    panic!("expected Unsupported for {bad_sql}, got Supported")
                }
                DistributedAggPlan::NotAggregate => {
                    panic!("expected Unsupported for {bad_sql}, got NotAggregate")
                }
            }
        }

        // Plain non-aggregate row queries still classify as `NotAggregate`.
        let tq_plain = parse_tq("SELECT id, amount FROM orders WHERE tenant_id = 1 ORDER BY id");
        assert!(matches!(
            plan_distributed_agg(&tq_plain),
            DistributedAggPlan::NotAggregate
        ));
    }

    #[test]
    fn b69_malformed_partial_agg_legs_fail_closed() {
        let sql = "SELECT tenant_id, COUNT(*) AS n, COUNT(amount) AS nn, SUM(amount) AS total, \
                   AVG(amount) AS mean, MIN(amount) AS lo, MAX(amount) AS hi \
                   FROM orders GROUP BY tenant_id ORDER BY SUM(amount) DESC";
        let QueryExpr::Table(tq) = parse_multi(sql).expect("parse sql") else {
            panic!("expected TableQuery");
        };
        let spec = extract_distributed_agg_spec(&tq).expect("agg spec");

        let make_leg = |rows: &[(i64, Option<i64>)]| {
            let mut partials: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();
            for &(tenant, amount) in rows {
                let states = partials
                    .entry(vec![OrdGroupValue::Int(tenant)])
                    .or_insert_with(|| spec.init_states());
                let val = amount.map(Value::Integer).unwrap_or(Value::Null);
                for (ii, item) in spec.items.iter().enumerate() {
                    if let DistAggItem::Agg { kind, arg_col, .. } = item {
                        let input = arg_col.as_ref().map(|_| &val);
                        states[ii].accumulate(*kind, input);
                    }
                }
            }
            encode_partial_agg_result(sql, &spec, &partials)
        };

        // Baseline: two clean legs merge to exact total=120, mean=24.0, n=8, nn=5, lo=2, hi=100.
        let leg1 = make_leg(&[(7, Some(100)), (7, None), (7, Some(2)), (7, None)]);
        let leg2 = make_leg(&[(7, Some(8)), (7, Some(4)), (7, Some(6)), (7, None)]);
        let clean = merge_partial_agg_results(sql, &spec, vec![leg1.clone(), leg2.clone()])
            .expect("valid partial legs must merge");
        assert_eq!(clean.result.records.len(), 1);
        let row = &clean.result.records[0];
        assert_eq!(row.get("tenant_id"), Some(&Value::Integer(7)));
        assert_eq!(row.get("n"), Some(&Value::Integer(8)));
        assert_eq!(row.get("nn"), Some(&Value::Integer(5)));
        assert_eq!(row.get("total"), Some(&Value::Integer(120)));
        assert_eq!(row.get("mean"), Some(&Value::Float(24.0)));
        assert_eq!(row.get("lo"), Some(&Value::Integer(2)));
        assert_eq!(row.get("hi"), Some(&Value::Integer(100)));
        assert!(
            clean.bookmark.is_none(),
            "internal partial contract bookmark must not leak to finalized result"
        );

        // 1. Exact regression case: deleting `__si_3` on one leg while `__sint_3=true`
        //    previously yielded total=100, mean=24.0 instead of failing closed!
        let mut missing_si = leg2.clone();
        missing_si.result.records[0].remove_column("__si_3");
        let err = merge_partial_agg_results(sql, &spec, vec![leg1.clone(), missing_si])
            .expect_err("deleted __si_3 while __sint_3=true must fail closed");
        assert!(
            err.to_string()
                .contains("malformed distributed partial aggregate"),
            "unexpected error: {err}"
        );

        // 2. Wrong type in `__si_3` (Null / Text) while `__sint_3=true` fails closed.
        let mut null_si = leg2.clone();
        null_si.result.records[0].set("__si_3", Value::Null);
        assert!(merge_partial_agg_results(sql, &spec, vec![leg1.clone(), null_si]).is_err());

        let mut bad_sint = leg2.clone();
        bad_sint.result.records[0].set("__sint_3", Value::Integer(1));
        assert!(merge_partial_agg_results(sql, &spec, vec![leg1.clone(), bad_sint]).is_err());

        // 3. Missing group key `__g_0` or unexpected stray field fails closed.
        let mut missing_g = leg2.clone();
        missing_g.result.records[0].remove_column("__g_0");
        assert!(merge_partial_agg_results(sql, &spec, vec![leg1.clone(), missing_g]).is_err());

        let mut extra_field = leg2.clone();
        extra_field.result.records[0].set("__unexpected", Value::Integer(1));
        assert!(merge_partial_agg_results(sql, &spec, vec![leg1.clone(), extra_field]).is_err());

        // 4. Mismatched schema columns / swapped order fails closed.
        let mut swapped_cols = leg2.clone();
        swapped_cols.result.columns.swap(0, 1);
        assert!(merge_partial_agg_results(sql, &spec, vec![leg1.clone(), swapped_cols]).is_err());

        // 5. Missing contract bookmark or mismatched alias / ORDER BY / LIMIT contract fails closed.
        let mut no_bookmark = leg2.clone();
        no_bookmark.bookmark = None;
        assert!(merge_partial_agg_results(sql, &spec, vec![leg1.clone(), no_bookmark]).is_err());

        let other_alias_sql = "SELECT tenant_id, COUNT(*) AS n, COUNT(amount) AS nn, \
                               SUM(amount) AS renamed_total, AVG(amount) AS mean, \
                               MIN(amount) AS lo, MAX(amount) AS hi \
                               FROM orders GROUP BY tenant_id ORDER BY SUM(amount) DESC";
        let QueryExpr::Table(other_tq) = parse_multi(other_alias_sql).unwrap() else {
            panic!("expected TableQuery");
        };
        let other_spec = extract_distributed_agg_spec(&other_tq).unwrap();
        let mut wrong_alias_leg = leg2.clone();
        wrong_alias_leg.bookmark = Some(other_spec.partial_contract_tag());
        assert!(
            merge_partial_agg_results(sql, &spec, vec![leg1.clone(), wrong_alias_leg]).is_err(),
            "mismatched alias contract must fail closed"
        );

        let other_order_sql = "SELECT tenant_id, COUNT(*) AS n, COUNT(amount) AS nn, \
                               SUM(amount) AS total, AVG(amount) AS mean, \
                               MIN(amount) AS lo, MAX(amount) AS hi \
                               FROM orders GROUP BY tenant_id ORDER BY SUM(amount) ASC";
        let QueryExpr::Table(other_order_tq) = parse_multi(other_order_sql).unwrap() else {
            panic!("expected TableQuery");
        };
        let other_order_spec = extract_distributed_agg_spec(&other_order_tq).unwrap();
        let mut wrong_order_leg = leg2.clone();
        wrong_order_leg.bookmark = Some(other_order_spec.partial_contract_tag());
        assert!(
            merge_partial_agg_results(sql, &spec, vec![leg1.clone(), wrong_order_leg]).is_err(),
            "mismatched ORDER BY contract must fail closed"
        );

        // 6. Non-zero COUNT(NULL) partial state fails closed.
        let cnull_sql = "SELECT COUNT(NULL) AS cn FROM orders";
        let QueryExpr::Table(cnull_tq) = parse_multi(cnull_sql).unwrap() else {
            panic!("expected TableQuery");
        };
        let cnull_spec = extract_distributed_agg_spec(&cnull_tq).unwrap();
        let mut cnull_partials = BTreeMap::new();
        cnull_partials.insert(Vec::new(), cnull_spec.init_states());
        let mut bad_cnull = encode_partial_agg_result(cnull_sql, &cnull_spec, &cnull_partials);
        bad_cnull.result.records[0].set("__c_0", Value::Integer(4));
        assert!(
            merge_partial_agg_results(cnull_sql, &cnull_spec, vec![bad_cnull]).is_err(),
            "non-zero COUNT(NULL) partial leg must fail closed"
        );

        // 7. Corrupt HLL sketch state fails closed instead of silently dropping to None.
        let hll_sql = "SELECT APPROX_COUNT_DISTINCT(tenant_id) AS approx_t FROM orders";
        let QueryExpr::Table(hll_tq) = parse_multi(hll_sql).unwrap() else {
            panic!("expected TableQuery");
        };
        let hll_spec = extract_distributed_agg_spec(&hll_tq).unwrap();
        let mut hll_partials = BTreeMap::new();
        hll_partials.insert(Vec::new(), hll_spec.init_states());
        let mut bad_hll = encode_partial_agg_result(hll_sql, &hll_spec, &hll_partials);
        bad_hll.result.records[0].set("__hll_0", Value::text("not-valid-base64!!!"));
        assert!(
            merge_partial_agg_results(hll_sql, &hll_spec, vec![bad_hll]).is_err(),
            "corrupt sketch payload must fail closed"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn b69_standalone_vs_one_owner_and_3n_rf3_cluster_agg_parity() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::{
            SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
        };
        use crate::replication::FailoverProfile;

        let dir = tempfile::tempdir().expect("tempdir");
        let n_ranges: u16 = 3;
        let stride = PRODUCTION_HASH_SLOT_COUNT / n_ranges;

        // Pick 4 integer primary keys deterministically so rows span ALL 3 owners
        // (1 on n1, 1 on n2, 2 on n3), guaranteeing real 3-way multi-owner scatter-gather
        // while every node stores RF=3 copies of all 4 rows.
        let owner_for_id = |id: i64| -> usize {
            let key_bytes = value_to_shard_key_bytes_bucketed(&Value::Integer(id), None);
            let slot = hash_shard_key_to_slot(&key_bytes).value();
            if slot < stride {
                0
            } else if slot < stride * 2 {
                1
            } else {
                2
            }
        };
        let id_n1 = (1i64..500).find(|&id| owner_for_id(id) == 0).unwrap();
        let id_n2 = (1i64..500).find(|&id| owner_for_id(id) == 1).unwrap();
        let ids_n3: Vec<i64> = (1i64..500)
            .filter(|&id| owner_for_id(id) == 2)
            .take(2)
            .collect();
        let seed_rows: [(i64, i64, Option<i64>); 4] = [
            (id_n1, 1, Some(10)),
            (id_n2, 1, None),
            (ids_n3[0], 2, Some(15)),
            (ids_n3[1], 2, Some(25)),
        ];

        let seed_table = |rt: &RedDBRuntime| {
            let _guard = LocalExecGuard::enter();
            rt.execute_query("CREATE TABLE orders (id INT PRIMARY KEY, tenant_id INT, amount INT)")
                .expect("create orders");
            for &(id, tenant_id, amount) in &seed_rows {
                let sql = match amount {
                    Some(v) => format!(
                        "INSERT INTO orders (id, tenant_id, amount) VALUES ({id}, {tenant_id}, {v})"
                    ),
                    None => format!(
                        "INSERT INTO orders (id, tenant_id, amount) VALUES ({id}, {tenant_id}, NULL)"
                    ),
                };
                rt.execute_query(&sql).expect("seed row");
            }
        };

        // 1. Standalone runtime (ground truth).
        let standalone = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(
            dir.path().join("standalone.rdb"),
        ))
        .expect("open standalone");
        seed_table(&standalone);

        // 2. Single-owner cluster coordinator (`remote_owners.is_empty()`).
        let one_rt = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(
            dir.path().join("one-owner.rdb"),
        ))
        .expect("open one-owner");
        seed_table(&one_rt);
        let one_sup = SupervisorNode::new_data(
            one_rt.clone(),
            SupervisorConfig::from_failover_profile(
                "solo",
                "http://127.0.0.1:19801",
                vec![SupervisorPeer::data("solo", "http://127.0.0.1:19801")],
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster),
        );
        let one_coord = LiveClusterCoordinator::new(
            ClusterConfig::new(
                "b69-one",
                "solo",
                "http://127.0.0.1:19801",
                "",
                "",
                vec![ClusterPeerInfo::data(
                    "solo",
                    "http://127.0.0.1:19801",
                    "",
                    "",
                )],
            ),
            one_sup,
        );
        one_coord
            .attach_runtime(one_rt.clone(), tokio::runtime::Handle::current())
            .expect("attach one_rt");
        one_rt.attach_cluster_coordinator(Arc::clone(&one_coord));
        let coll = CollectionId::new("orders").unwrap();
        let solo_range = RangeOwnership::establish(
            coll.clone(),
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::new(RangeBound::Min, RangeBound::Max).expect("bounds"),
            node_identity_for_id("solo"),
            [],
            PlacementMetadata::with_replication_factor(1),
        );
        one_coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
            collection: "orders".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![WireRangeOwnership::from_range(&solo_range)],
            time_bucket_ns: None,
        });

        // 3. Live 3-node RF=3 cluster with 3 disjoint ranges owned by n1, n2, n3.
        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port"))
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().expect("local_addr").to_string())
            .collect();
        let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
        let node_ids = ["n1", "n2", "n3"];
        let sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();
        let cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
            .collect();

        let mut coords3 = Vec::new();
        let mut servers = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let rt = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(
                dir.path().join(format!("c3-n{i}.rdb")),
            ))
            .expect("open node rt");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            let sup = SupervisorNode::new_data(
                rt.clone(),
                SupervisorConfig::from_failover_profile(
                    node_ids[i],
                    &urls[i],
                    sup_peers.clone(),
                    FailoverProfile::AGGRESSIVE,
                )
                .with_mode(SupervisorMode::ShardedCluster),
            );
            let coord = LiveClusterCoordinator::new(
                ClusterConfig::new(
                    "b69-3n",
                    node_ids[i],
                    &urls[i],
                    "",
                    "",
                    cluster_peers.clone(),
                ),
                Arc::clone(&sup),
            );
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach rt");
            rt.attach_cluster_coordinator(Arc::clone(&coord));
            seed_table(&rt);

            let server = RedDBGrpcServer::with_options(
                rt,
                GrpcServerOptions {
                    bind_addr: addrs[i].clone(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(sup);
            let task = tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            });
            coords3.push(coord);
            servers.push(task);
        }

        let mut ranges3 = Vec::new();
        for idx in 0..n_ranges {
            let lo = if idx == 0 {
                RangeBound::Min
            } else {
                RangeBound::Key((idx * stride).to_be_bytes().to_vec())
            };
            let hi = if idx + 1 == n_ranges {
                RangeBound::Max
            } else {
                RangeBound::Key(((idx + 1) * stride).to_be_bytes().to_vec())
            };
            let owner_idx = idx as usize;
            let r1 = (owner_idx + 1) % 3;
            let r2 = (owner_idx + 2) % 3;
            let range = RangeOwnership::establish(
                coll.clone(),
                RangeId::new(u64::from(idx) + 1),
                ShardKeyMode::Hash,
                RangeBounds::new(lo, hi).expect("bounds"),
                node_identity_for_id(node_ids[owner_idx]),
                [
                    node_identity_for_id(node_ids[r1]),
                    node_identity_for_id(node_ids[r2]),
                ],
                PlacementMetadata::with_replication_factor(3),
            );
            ranges3.push(WireRangeOwnership::from_range(&range));
        }
        let establish3 = ClusterCatalogEvent::EstablishCollection {
            collection: "orders".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: ranges3,
            time_bucket_ns: None,
        };
        for coord in &coords3 {
            coord.apply_catalog_event(establish3.clone());
        }

        let run_coord = |coord: Arc<LiveClusterCoordinator>, sql: &str| {
            let sql_owned = sql.to_string();
            tokio::task::spawn_blocking(move || {
                coord
                    .intercept_query(&sql_owned, &[], None, 0, false)
                    .map(|opt| opt.expect("query intercepted by cluster coordinator"))
            })
        };

        let ordered_values = |res: &RuntimeQueryResult| -> Vec<Vec<Value>> {
            res.result
                .records
                .iter()
                .map(|rec| {
                    if !res.result.columns.is_empty() {
                        res.result
                            .columns
                            .iter()
                            .map(|c| record_get_ci(rec, c).cloned().unwrap_or(Value::Null))
                            .collect()
                    } else {
                        rec.iter_fields().map(|(_, v)| v.clone()).collect()
                    }
                })
                .collect()
        };

        // Parity matrix: exact same ordered row values across standalone, 1-owner cluster,
        // and 3N RF=3 cluster (queried from n1 spanning n1+n2+n3!).
        let parity_queries: &[(&str, Vec<Vec<Value>>, Option<&[&str]>)] = &[
            ("SELECT COUNT(*) FROM orders", vec![vec![Value::Integer(4)]], None),
            (
                "SELECT COUNT(*) AS n FROM orders",
                vec![vec![Value::Integer(4)]],
                Some(&["n"]),
            ),
            (
                "SELECT COUNT(amount) FROM orders",
                vec![vec![Value::Integer(3)]],
                None,
            ),
            (
                "SELECT COUNT(amount) FROM orders WHERE tenant_id = 1",
                vec![vec![Value::Integer(1)]],
                None,
            ),
            (
                "SELECT COUNT(amount) AS nn FROM orders WHERE tenant_id = 1",
                vec![vec![Value::Integer(1)]],
                Some(&["nn"]),
            ),
            (
                "SELECT COUNT(NULL) FROM orders",
                vec![vec![Value::Integer(0)]],
                None,
            ),
            (
                "SELECT COUNT(NULL), COUNT(amount), SUM(amount) FROM orders",
                vec![vec![
                    Value::Integer(0),
                    Value::Integer(3),
                    Value::Integer(50),
                ]],
                None,
            ),
            (
                "SELECT COUNT(NULL) AS cn, COUNT(amount) AS nn, SUM(amount) AS total FROM orders",
                vec![vec![
                    Value::Integer(0),
                    Value::Integer(3),
                    Value::Integer(50),
                ]],
                Some(&["cn", "nn", "total"]),
            ),
            (
                "SELECT SUM(amount) AS s, COUNT(amount) AS c, MIN(amount) AS lo, MAX(amount) AS hi, AVG(amount) AS a FROM orders WHERE tenant_id = 99",
                vec![vec![
                    Value::Null,
                    Value::Integer(0),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ]],
                Some(&["s", "c", "lo", "hi", "a"]),
            ),
            (
                "SELECT SUM(amount) AS s, COUNT(amount) AS c, MIN(amount) AS lo, MAX(amount) AS hi, AVG(amount) AS a FROM orders WHERE amount IS NULL",
                vec![vec![
                    Value::Null,
                    Value::Integer(0),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ]],
                Some(&["s", "c", "lo", "hi", "a"]),
            ),
            ("SELECT COUNT(*) FROM orders LIMIT 0", vec![], None),
            (
                "SELECT COUNT(*) FROM orders LIMIT 1",
                vec![vec![Value::Integer(4)]],
                None,
            ),
            ("SELECT COUNT(*) FROM orders LIMIT 1 OFFSET 1", vec![], None),
            ("SELECT COUNT(*) AS n FROM orders LIMIT 0", vec![], Some(&["n"])),
            (
                "SELECT COUNT(*) AS n FROM orders LIMIT 1",
                vec![vec![Value::Integer(4)]],
                Some(&["n"]),
            ),
            (
                "SELECT COUNT(*) AS n FROM orders LIMIT 1 OFFSET 1",
                vec![],
                Some(&["n"]),
            ),
            (
                "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY SUM(amount) DESC LIMIT 1",
                vec![vec![Value::Integer(2), Value::Integer(40)]],
                Some(&["tenant_id", "total"]),
            ),
            (
                "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY total DESC LIMIT 1",
                vec![vec![Value::Integer(2), Value::Integer(40)]],
                Some(&["tenant_id", "total"]),
            ),
            (
                "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY total DESC LIMIT 1 OFFSET 1",
                vec![vec![Value::Integer(1), Value::Integer(10)]],
                Some(&["tenant_id", "total"]),
            ),
            (
                "SELECT tenant_id AS tid, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC",
                vec![
                    vec![Value::Integer(1), Value::Integer(10)],
                    vec![Value::Integer(2), Value::Integer(40)],
                ],
                Some(&["tid", "total"]),
            ),
        ];

        for &(sql, ref expected_rows, expected_cols) in parity_queries {
            let st_res = standalone
                .execute_query(sql)
                .unwrap_or_else(|e| panic!("standalone failed for `{sql}`: {e}"));
            let one_res = run_coord(Arc::clone(&one_coord), sql)
                .await
                .expect("join one")
                .unwrap_or_else(|e| panic!("1-owner cluster failed for `{sql}`: {e}"));
            let c3_res = run_coord(Arc::clone(&coords3[0]), sql)
                .await
                .expect("join 3n")
                .unwrap_or_else(|e| panic!("3N RF=3 cluster failed for `{sql}`: {e}"));

            let st_vals = ordered_values(&st_res);
            let one_vals = ordered_values(&one_res);
            let c3_vals = ordered_values(&c3_res);
            assert_eq!(st_vals, *expected_rows, "standalone mismatch for `{sql}`");
            assert_eq!(one_vals, *expected_rows, "1-owner mismatch for `{sql}`");
            assert_eq!(c3_vals, *expected_rows, "3N RF=3 mismatch for `{sql}`");

            if let Some(cols) = expected_cols {
                let expected_vec: Vec<String> = cols.iter().map(|s| (*s).to_string()).collect();
                assert_eq!(
                    one_res.result.columns, expected_vec,
                    "1-owner columns for `{sql}`"
                );
                assert_eq!(
                    c3_res.result.columns, expected_vec,
                    "3N columns for `{sql}`"
                );
                if !c3_res.result.records.is_empty() {
                    for &col in cols {
                        assert!(
                            c3_res.result.records[0].get(col).is_some(),
                            "3N record missing alias `{col}` for `{sql}`: {:?}",
                            c3_res.result.records[0]
                        );
                    }
                }
            }
        }

        // Unsupported distributed shapes & unresolved ORDER BY MUST fail closed with explicit
        // unsupported errors (NEVER misleading `range ownership changed during distributed read`).
        for unsupported_sql in [
            "SELECT COUNT(DISTINCT amount) FROM orders",
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id HAVING SUM(amount) > 12",
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY unknown_col DESC LIMIT 1",
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY AVG(amount) DESC LIMIT 1",
        ] {
            for (label, coord) in [("1-owner", &one_coord), ("3N-RF3", &coords3[0])] {
                let err = run_coord(Arc::clone(coord), unsupported_sql)
                    .await
                    .expect("join unsupported")
                    .expect_err(&format!("{label} must reject `{unsupported_sql}`"));
                let msg = err.to_string();
                assert!(
                    !msg.contains(SCATTER_UNAVAILABLE),
                    "{label} returned misleading ownership error for `{unsupported_sql}`: {msg}"
                );
                assert!(
                    msg.to_ascii_lowercase().contains("unsupported"),
                    "{label} expected explicit unsupported error for `{unsupported_sql}`, got: {msg}"
                );
            }
        }

        for task in servers {
            task.abort();
        }
    }

    fn b63_make_fragments(
        seed: u64,
        count: usize,
        payload_size: usize,
        incompressible: bool,
        single_fragment: bool,
    ) -> (u32, Vec<Arc<Vec<u8>>>) {
        let mut state = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut next_u64 = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            state
        };
        let records: Vec<ChangeRecord> = (0..count)
            .map(|i| ChangeRecord {
                term: 3,
                lsn: 101 + i as u64,
                timestamp: 1_700_000_000 + i as u64,
                operation: ChangeOperation::Insert,
                collection: "accounts".to_string(),
                entity_id: 10_000 + i as u64,
                entity_kind: "kv".to_string(),
                entity_bytes: Some(
                    (0..payload_size)
                        .map(|j| {
                            if incompressible || j < 8 {
                                (next_u64() >> 24) as u8
                            } else {
                                b"customer-region-6-"[j % 18]
                            }
                        })
                        .collect(),
                ),
                metadata: None,
                old_key: None,
                publication: None,
                refresh_records: None,
                range_id: Some(24),
                ownership_epoch: Some(5),
            })
            .collect();
        let frags: Vec<Arc<Vec<u8>>> = records
            .chunks(if single_fragment { count.max(1) } else { 1 })
            .map(|chunk| Arc::new(encode_change_record_fragments(chunk)))
            .collect();
        (count as u32, frags)
    }

    fn b63_reference_frame(count: u32, frags: &[Arc<Vec<u8>>]) -> Vec<u8> {
        let slices: Vec<&[u8]> = frags.iter().map(|f| f.as_slice()).collect();
        frame_change_record_fragments(count, &slices, DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD)
    }

    #[test]
    fn b63_frame_mirror_batch_matches_reference_byte_for_byte_and_bypasses_tiny_and_oversize() {
        let cache = MirrorFrameShareCache::new();
        let mut enc = MirrorFrameEncoder::default();
        let peer_a = mirror_fnv1a_str("http://127.0.0.1:4101");

        // 1. Tiny single-fragment (< 4 KiB): bypasses Zstd & scratch cleanly.
        let (c_tiny, f_tiny) = b63_make_fragments(1, 1, 256, false, true);
        let tiny_raw: usize = f_tiny.iter().map(|v| v.len()).sum();
        assert!(tiny_raw < DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD);
        let key_tiny = MirrorFrameShareKey {
            collection: "accounts",
            range_id: 24,
            term: 3,
            ownership_epoch: 5,
            total_records: c_tiny,
            fragments: &f_tiny,
        };
        let out_tiny = frame_mirror_batch_parts(&key_tiny, 2, &mut enc, &cache, peer_a);
        assert_eq!(out_tiny, b63_reference_frame(c_tiny, &f_tiny));
        assert_eq!(out_tiny[5], CHANGE_BATCH_CODEC_RAW);
        assert_eq!(decode_change_batch_binary(&out_tiny).unwrap().len(), 1);
        assert!(decode_change_batch_binary(&out_tiny[..out_tiny.len() - 1]).is_err());
        let mut bad_magic = out_tiny.clone();
        bad_magic[0] = 0;
        assert!(decode_change_batch_binary(&bad_magic).is_err());
        assert!(!enc.has_retained_state());
        let snap = cache.metrics_snapshot();
        assert_eq!(snap.tiny_bypass_total, 1);
        assert_eq!(snap.zstd_ctx_creations_total, 0);
        assert_eq!(snap.share_candidates_total, 0);

        // 2. Tiny multi-fragment (< 4 KiB) + exact 4095-byte boundary bypass.
        let (c_short, f_short) = b63_make_fragments(2, 8, 256, true, false);
        let key_short = MirrorFrameShareKey {
            collection: "accounts",
            range_id: 24,
            term: 3,
            ownership_epoch: 5,
            total_records: c_short,
            fragments: &f_short,
        };
        let out_short = frame_mirror_batch_parts(&key_short, 2, &mut enc, &cache, peer_a);
        assert_eq!(out_short, b63_reference_frame(c_short, &f_short));
        assert!(!enc.has_retained_state());

        let exact_below = vec![Arc::new(vec![
            b'a';
            DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD - 1
        ])];
        let key_below = MirrorFrameShareKey {
            collection: "accounts",
            range_id: 24,
            term: 3,
            ownership_epoch: 5,
            total_records: 1,
            fragments: &exact_below,
        };
        assert_eq!(
            frame_mirror_batch_parts(&key_below, 2, &mut enc, &cache, peer_a),
            b63_reference_frame(1, &exact_below)
        );
        assert!(!enc.has_retained_state());

        // 3. Single-fragment and multi-fragment compressible & incompressible (>= 4 KiB).
        let mut saw_zstd = false;
        let mut saw_raw = false;
        for (seed, count, size, noise, single) in [
            (10, 1, 8192, false, true),
            (11, 1, 8192, true, true),
            (12, 32, 256, false, false),
            (13, 32, 256, true, false),
            (14, 64, 1024, false, false),
            (15, 64, 1024, true, false),
        ] {
            let (cnt, frags) = b63_make_fragments(seed, count, size, noise, single);
            let key = MirrorFrameShareKey {
                collection: "accounts",
                range_id: 24,
                term: 3,
                ownership_epoch: 5,
                total_records: cnt,
                fragments: &frags,
            };
            let got = frame_mirror_batch_parts(&key, 1, &mut enc, &cache, peer_a);
            let gold = b63_reference_frame(cnt, &frags);
            assert_eq!(
                got, gold,
                "mismatch for seed={seed} noise={noise} single={single}"
            );
            assert_eq!(got[5], gold[5], "codec decision mismatch for seed={seed}");
            if got[5] == CHANGE_BATCH_CODEC_ZSTD {
                saw_zstd = true;
            } else if got[5] == CHANGE_BATCH_CODEC_RAW {
                saw_raw = true;
            }
            assert_eq!(decode_change_batch_binary(&got).unwrap().len(), count);
            if single {
                assert_eq!(
                    enc.raw_scratch.capacity(),
                    0,
                    "single-fragment framing must borrow without growing raw_scratch"
                );
            }
        }
        assert!(
            saw_zstd && saw_raw,
            "expected test matrix to exercise both ZSTD and RAW codecs"
        );
        let snap = cache.metrics_snapshot();
        assert_eq!(snap.single_frag_borrowed_total, 2);
        assert_eq!(snap.zstd_ctx_creations_total, 1);
        assert_eq!(snap.zstd_ctx_reused_total, 5);

        // 4. Oversize (> 1 MiB) falls back directly to reference without bloating encoder state.
        let before_cap = enc.raw_scratch.capacity();
        let (c_over, f_over) =
            b63_make_fragments(99, 1, MAX_REUSED_ZSTD_BATCH_BYTES + 4096, false, true);
        let key_over = MirrorFrameShareKey {
            collection: "accounts",
            range_id: 24,
            term: 3,
            ownership_epoch: 5,
            total_records: c_over,
            fragments: &f_over,
        };
        let out_over = frame_mirror_batch_parts(&key_over, 2, &mut enc, &cache, peer_a);
        assert_eq!(out_over, b63_reference_frame(c_over, &f_over));
        assert_eq!(decode_change_batch_binary(&out_over).unwrap().len(), 1);
        assert_eq!(enc.raw_scratch.capacity(), before_cap);
        assert_eq!(cache.metrics_snapshot().oversize_fallback_total, 1);
    }

    #[test]
    fn b63_encoder_bounds_zstd_context_scratch_ram_and_releases_on_idle() {
        let metrics = MirrorFrameMetrics::default();
        let mut enc = MirrorFrameEncoder::default();

        // Steady-state 10.5 KiB multi-fragment batches reuse a single Zstd context
        // and stay well within retained scratch & context caps.
        for i in 0..20u64 {
            let (cnt, frags) = b63_make_fragments(100 + i, 32, 256, false, false);
            let raw_len: usize = frags.iter().map(|v| v.len()).sum();
            let got = enc.encode_batch(cnt, &frags, raw_len, &metrics);
            assert_eq!(got, b63_reference_frame(cnt, &frags));
            assert!(enc.raw_scratch.capacity() <= MAX_RETAINED_MIRROR_SCRATCH_BYTES);
            if let Some(c) = enc.zstd.as_mut() {
                assert!(c.context_mut().sizeof() <= MAX_RETAINED_ZSTD_CTX_BYTES);
            }
        }
        let snap = metrics.snapshot();
        assert_eq!(snap.zstd_ctx_creations_total, 1);
        assert_eq!(snap.zstd_ctx_reused_total, 19);
        assert_eq!(snap.scratch_evictions_total, 0);

        // One-off 560 KiB multi-fragment burst evicts oversized scratch immediately
        // and enforces the Zstd context memory cap.
        let (cnt_wide, frags_wide) = b63_make_fragments(500, 64, 8192, true, false);
        let wide_raw: usize = frags_wide.iter().map(|v| v.len()).sum();
        assert!(wide_raw > MAX_RETAINED_MIRROR_SCRATCH_BYTES);
        assert!(wide_raw <= MAX_REUSED_ZSTD_BATCH_BYTES);
        let got_wide = enc.encode_batch(cnt_wide, &frags_wide, wide_raw, &metrics);
        assert_eq!(got_wide, b63_reference_frame(cnt_wide, &frags_wide));
        assert_eq!(
            enc.raw_scratch.capacity(),
            0,
            "oversized multi-frag scratch must be released after framing"
        );
        if let Some(c) = enc.zstd.as_mut() {
            assert!(c.context_mut().sizeof() <= MAX_RETAINED_ZSTD_CTX_BYTES);
        }
        assert_eq!(metrics.snapshot().scratch_evictions_total, 1);

        // Next regular batch re-establishes compact context; idle release frees 100%.
        let (cnt_norm, frags_norm) = b63_make_fragments(600, 32, 256, false, false);
        let norm_raw: usize = frags_norm.iter().map(|v| v.len()).sum();
        let _ = enc.encode_batch(cnt_norm, &frags_norm, norm_raw, &metrics);
        assert!(enc.has_retained_state());
        enc.release_idle_buffers();
        assert!(!enc.has_retained_state());
        assert!(enc.zstd.is_none());
        assert_eq!(enc.raw_scratch.capacity(), 0);
    }

    #[test]
    fn b63_identical_ordered_arc_pin_sharing_and_divergent_peer_isolation() {
        let cache = MirrorFrameShareCache::new();
        let mut enc_a = MirrorFrameEncoder::default();
        let mut enc_b = MirrorFrameEncoder::default();
        let peer_a = mirror_fnv1a_str("http://127.0.0.1:5101");
        let peer_b = mirror_fnv1a_str("http://127.0.0.1:5102");

        // 1. Identical ordered pinned-Arc batch shares across RF=3 peers with zero Zstd on Peer B
        //    and immediately evicts + unpins Arcs when Peer B consumes it.
        let (cnt, frags) = b63_make_fragments(42, 32, 256, false, false);
        let frags_b: Vec<Arc<Vec<u8>>> = frags.iter().map(Arc::clone).collect();
        let key_a = MirrorFrameShareKey {
            collection: "orders",
            range_id: 7,
            term: 4,
            ownership_epoch: 9,
            total_records: cnt,
            fragments: &frags,
        };
        let key_b = MirrorFrameShareKey {
            collection: "orders",
            range_id: 7,
            term: 4,
            ownership_epoch: 9,
            total_records: cnt,
            fragments: &frags_b,
        };
        let gold = b63_reference_frame(cnt, &frags);
        let out_a = frame_mirror_batch_parts(&key_a, 2, &mut enc_a, &cache, peer_a);
        assert_eq!(out_a, gold);
        assert!(cache.inner.lock().total_accounted_bytes > 0);
        // Strong count pinned by caller `frags`, `frags_b`, AND cache entry (= 3).
        assert_eq!(Arc::strong_count(&frags[0]), 3);

        let out_b = frame_mirror_batch_parts(&key_b, 2, &mut enc_b, &cache, peer_b);
        assert_eq!(out_b, gold);
        assert!(
            enc_b.zstd.is_none(),
            "Peer B must reuse Peer A's framed output without initializing its own Zstd context"
        );
        assert_eq!(
            cache.inner.lock().total_accounted_bytes,
            0,
            "RF=3 slot must evict immediately after Peer B consumes it"
        );
        assert_eq!(Arc::strong_count(&frags[0]), 2);
        let snap = cache.metrics_snapshot();
        assert_eq!(snap.share_candidates_total, 2);
        assert_eq!(snap.share_misses_total, 1);
        assert_eq!(snap.share_exact_overlap_hits_total, 1);

        // 2. Every divergence dimension MUST miss and independently encode byte-identical output.
        let (_, extra_frag) = b63_make_fragments(43, 1, 256, false, true);
        let mut extended = frags.clone();
        extended.push(Arc::clone(&extra_frag[0]));
        let mut swapped = frags.clone();
        swapped.swap(0, 1);
        let cloned_arc: Vec<Arc<Vec<u8>>> = frags.iter().map(|f| Arc::new((**f).clone())).collect();

        let divergent_cases: Vec<(&str, &str, u64, u64, u64, u32, &[Arc<Vec<u8>>])> = vec![
            ("collection", "orders_other", 7, 4, 9, cnt, &frags),
            ("range_id", "orders", 8, 4, 9, cnt, &frags),
            ("term", "orders", 7, 5, 9, cnt, &frags),
            ("ownership_epoch", "orders", 7, 4, 10, cnt, &frags),
            ("total_records", "orders", 7, 4, 9, cnt + 1, &frags),
            ("fragment_len", "orders", 7, 4, 9, cnt + 1, &extended),
            ("fragment_order", "orders", 7, 4, 9, cnt, &swapped),
            ("distinct_arc_ptr", "orders", 7, 4, 9, cnt, &cloned_arc),
        ];
        for (label, coll, rid, term, epoch, rec_cnt, peer_frags) in divergent_cases {
            cache.clear();
            let hits_before = cache.metrics_snapshot().share_exact_overlap_hits_total;
            let _ = frame_mirror_batch_parts(&key_a, 2, &mut enc_a, &cache, peer_a);
            let div_key = MirrorFrameShareKey {
                collection: coll,
                range_id: rid,
                term,
                ownership_epoch: epoch,
                total_records: rec_cnt,
                fragments: peer_frags,
            };
            let out = frame_mirror_batch_parts(&div_key, 2, &mut enc_b, &cache, peer_b);
            assert_eq!(
                out,
                b63_reference_frame(rec_cnt, peer_frags),
                "divergent peer ({label}) must produce exact peer-specific output"
            );
            assert_eq!(
                cache.metrics_snapshot().share_exact_overlap_hits_total,
                hits_before,
                "divergent peer ({label}) must NEVER reuse Peer A's cached frame"
            );
        }
        assert!(
            cache.metrics_snapshot().share_divergent_mismatches_total >= 6,
            "same-range divergent probes must be counted"
        );

        // 3. In-flight claim cleanup on finish (all peers subscribed -> immediate eviction)
        //    and on publisher abort (Drop frees slot & wakes waiter cleanly).
        cache.clear();
        let key_hash = mirror_share_key_hash(&key_a);
        let raw_len: usize = frags.iter().map(|v| v.len()).sum();
        let claim = match cache.probe_or_claim(&key_a, key_hash, peer_a, raw_len, 2) {
            ShareProbe::Claimed(c) => c,
            _ => panic!("expected first peer to claim InFlight"),
        };
        assert_eq!(cache.inner.lock().total_accounted_bytes, raw_len);
        let rx = match cache.probe_or_claim(&key_b, key_hash, peer_b, raw_len, 2) {
            ShareProbe::WaitInFlight(rx) => rx,
            _ => panic!("expected co-arriving Peer B to subscribe to InFlight"),
        };
        claim.finish(&gold);
        assert_eq!(
            cache.inner.lock().total_accounted_bytes,
            0,
            "completing InFlight after all RF=3 peers subscribed must evict immediately"
        );
        assert_eq!(rx.borrow().as_deref(), Some(&gold));

        // Publisher abort (dropping claim without finish) releases slot and wakes Peer B with None.
        let aborted_claim = match cache.probe_or_claim(&key_a, key_hash, peer_a, raw_len, 2) {
            ShareProbe::Claimed(c) => c,
            _ => panic!("expected fresh InFlight claim"),
        };
        let aborted_rx = match cache.probe_or_claim(&key_b, key_hash, peer_b, raw_len, 2) {
            ShareProbe::WaitInFlight(rx) => rx,
            _ => panic!("expected Peer B subscription"),
        };
        drop(aborted_claim);
        assert_eq!(
            cache.inner.lock().total_accounted_bytes,
            0,
            "aborted claim must release accounted bytes and pinned Arcs immediately"
        );
        assert!(aborted_rx.borrow().is_none());

        // 4. Slow/dead Peer B never causes unbounded cache growth: strict <= 2 MiB budget enforced.
        cache.clear();
        let evictions_before = cache.metrics_snapshot().share_evictions_total;
        for i in 0..30u64 {
            let (c_big, f_big) = b63_make_fragments(900 + i, 16, 8192, true, false);
            let k_big = MirrorFrameShareKey {
                collection: "orders",
                range_id: i % 8,
                term: 1,
                ownership_epoch: 1,
                total_records: c_big,
                fragments: &f_big,
            };
            let _ = frame_mirror_batch_parts(&k_big, 2, &mut enc_a, &cache, peer_a);
            assert!(
                cache.inner.lock().total_accounted_bytes <= MIRROR_SHARE_CACHE_MAX_BYTES,
                "share cache exceeded 2 MiB hard memory bound"
            );
        }
        assert!(
            cache.metrics_snapshot().share_evictions_total > evictions_before,
            "unconsumed slow-peer entries must be bounded by eviction"
        );

        // 5. RF=2 (expected_peers == 1) completely skips share cache.
        cache.clear();
        let cand_before = cache.metrics_snapshot().share_candidates_total;
        let out_rf2 = frame_mirror_batch_parts(&key_a, 1, &mut enc_a, &cache, peer_a);
        assert_eq!(out_rf2, gold);
        assert_eq!(cache.metrics_snapshot().share_candidates_total, cand_before);
        assert_eq!(cache.inner.lock().total_accounted_bytes, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn b63_live_three_node_rf3_replication_converges_with_zstd_reuse_and_dead_peer_isolation()
    {
        use crate::api::DurabilityMode;
        use crate::auth::{AuthConfig, AuthStore};
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::SupervisorMode;
        use crate::replication::{FailoverProfile, SupervisorConfig, SupervisorPeer};
        use std::net::TcpListener;

        let dir = tempfile::tempdir().expect("tempdir");
        let node_ids = ["n1", "n2", "n3"];

        let mut listeners = Vec::new();
        let mut addrs = Vec::new();
        let mut urls = Vec::new();
        for _ in 0..3 {
            let l = TcpListener::bind("127.0.0.1:0").expect("bind");
            let a = l.local_addr().expect("addr").to_string();
            urls.push(format!("http://{a}"));
            addrs.push(a);
            listeners.push(l);
        }

        let all_cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
            .collect();
        let all_sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();

        let mut runtimes = Vec::new();
        let mut coords = Vec::new();
        let mut sups = Vec::new();
        let mut servers = Vec::new();

        for (i, listener) in listeners.into_iter().enumerate() {
            let db_path = dir.path().join(format!("{}.rdb", node_ids[i]));
            let rt = RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(db_path)
                    .with_durability_mode(DurabilityMode::WalDurableGrouped)
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect("cluster preset"),
            )
            .expect("persistent runtime");
            let sup_cfg = SupervisorConfig::from_failover_profile(
                node_ids[i],
                &urls[i],
                all_sup_peers.clone(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
            let mut cfg = ClusterConfig::new(
                "b63-cluster",
                node_ids[i],
                &urls[i],
                "",
                "",
                all_cluster_peers.clone(),
            );
            cfg.default_commit_policy = CommitPolicy::Quorum;
            let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach runtime");

            let server = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addrs[i].clone(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(Arc::clone(&sup));
            let task = tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            });
            runtimes.push(rt);
            coords.push(coord);
            sups.push(sup);
            servers.push(task);
        }

        // Establish 3 RF=3 ranges across n1/n2/n3 deterministically.
        let coll = CollectionId::new("b63_items").expect("collection id");
        let slots = [
            (
                RangeBound::Min,
                RangeBound::Key(5461u16.to_be_bytes().to_vec()),
            ),
            (
                RangeBound::Key(5461u16.to_be_bytes().to_vec()),
                RangeBound::Key(10922u16.to_be_bytes().to_vec()),
            ),
            (
                RangeBound::Key(10922u16.to_be_bytes().to_vec()),
                RangeBound::Max,
            ),
        ];
        let owners = [
            ("n1", ["n2", "n3"]),
            ("n2", ["n3", "n1"]),
            ("n3", ["n1", "n2"]),
        ];
        let ranges: Vec<WireRangeOwnership> = (0..3)
            .map(|idx| {
                let bounds = RangeBounds::new(slots[idx].0.clone(), slots[idx].1.clone())
                    .expect("range bounds");
                let range = RangeOwnership::establish(
                    coll.clone(),
                    RangeId::new((idx + 1) as u64),
                    ShardKeyMode::Hash,
                    bounds,
                    node_identity_for_id(owners[idx].0),
                    [
                        node_identity_for_id(owners[idx].1[0]),
                        node_identity_for_id(owners[idx].1[1]),
                    ],
                    PlacementMetadata::with_replication_factor(3),
                );
                WireRangeOwnership::from_range(&range)
            })
            .collect();
        let event = ClusterCatalogEvent::EstablishCollection {
            collection: "b63_items".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges,
            time_bucket_ns: None,
        };
        for coord in &coords {
            coord.apply_catalog_event(event.clone());
        }
        for rt in &runtimes {
            let _guard = LocalExecGuard::enter();
            rt.execute_query("CREATE TABLE b63_items (id INT PRIMARY KEY, body TEXT)")
                .expect("create b63_items");
        }

        let leader_idx = 0usize;
        let leader_coord = Arc::clone(&coords[leader_idx]);

        let exec = |coord: Arc<LiveClusterCoordinator>, sql: String| async move {
            tokio::task::spawn_blocking(move || coord.intercept_query(&sql, &[], None, 0, false))
                .await
                .expect("join")
        };

        // 1. Write tiny rows (< 4 KiB) to exercise tiny-frame bypass.
        for id in 1..=12i64 {
            let sql = format!("INSERT INTO b63_items (id, body) VALUES ({id}, 'tiny-{id}')");
            exec(Arc::clone(&leader_coord), sql)
                .await
                .expect("tiny insert")
                .expect("intercepted tiny");
        }

        // 2. Write 6 bulk multi-row INSERTs (36 rows each with varied ~550-byte
        //    semi-compressible payloads so every range receives multiple >= 4 KiB
        //    batches), exercising single-frag borrow, Zstd L1 context reuse, and
        //    RF=3 identical-batch sharing.
        let compressible_prefix = "reddb-replicated-zstd-block-".repeat(20);
        for wave in 0..6i64 {
            let mut bulk_values = Vec::with_capacity(36);
            for slot_i in 0..36i64 {
                let id = 200 + wave * 100 + slot_i;
                let body = format!(
                    "wave-{wave}-row-{id}-region-{}-{compressible_prefix}-tail-{id}",
                    id % 7
                );
                bulk_values.push(format!("({id}, '{body}')"));
            }
            let bulk_sql = format!(
                "INSERT INTO b63_items (id, body) VALUES {}",
                bulk_values.join(", ")
            );
            exec(Arc::clone(&leader_coord), bulk_sql)
                .await
                .expect("bulk insert")
                .expect("intercepted bulk");
        }

        // 3. Write 6 high-entropy incompressible payloads (~8 KiB) to exercise
        //    raw codec preservation alongside Zstd batches.
        let mut prng = 0x1234_5678_9abc_def0u64;
        for id in 900..=905i64 {
            let mut noise = String::with_capacity(8192);
            for _ in 0..512 {
                prng = prng
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                use std::fmt::Write;
                let _ = write!(&mut noise, "{prng:016x}");
            }
            let sql = format!("INSERT INTO b63_items (id, body) VALUES ({id}, '{noise}')");
            exec(Arc::clone(&leader_coord), sql)
                .await
                .expect("incompressible insert")
                .expect("intercepted noise");
        }

        let expected_total = 12 + 6 * 36 + 6; // 234 rows

        // Verify ALL 3 RF=3 replicas converge to the exact same 234 rows and matching bodies!
        for _ in 0..80 {
            let counts: Vec<usize> = runtimes
                .iter()
                .map(|rt| {
                    let _g = LocalExecGuard::enter();
                    rt.execute_query("SELECT COUNT(*) AS c FROM b63_items")
                        .ok()
                        .and_then(|r| {
                            r.result
                                .records
                                .first()
                                .and_then(|rec| rec.get("c"))
                                .cloned()
                        })
                        .and_then(|v| match v {
                            Value::Integer(n) => Some(n as usize),
                            _ => None,
                        })
                        .unwrap_or(0)
                })
                .collect();
            if counts.iter().all(|&c| c == expected_total) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let mut node_rows: Vec<Vec<(i64, String)>> = Vec::new();
        for (i, rt) in runtimes.iter().enumerate() {
            let _g = LocalExecGuard::enter();
            let res = rt
                .execute_query("SELECT id, body FROM b63_items ORDER BY id")
                .expect("local read on replica")
                .result;
            assert_eq!(
                res.records.len(),
                expected_total,
                "node {} did not converge to all {expected_total} rows",
                node_ids[i]
            );
            let rows: Vec<(i64, String)> = res
                .records
                .iter()
                .map(|rec| {
                    let id = match rec.get("id") {
                        Some(Value::Integer(n)) => *n,
                        other => panic!("unexpected id: {other:?}"),
                    };
                    let body = match rec.get("body") {
                        Some(Value::Text(s)) => s.to_string(),
                        other => panic!("unexpected body: {other:?}"),
                    };
                    (id, body)
                })
                .collect();
            node_rows.push(rows);
        }
        assert_eq!(node_rows[0], node_rows[1], "n1 and n2 diverged");
        assert_eq!(node_rows[0], node_rows[2], "n1 and n3 diverged");

        // Verify live framing telemetry across the cluster proves tiny bypass,
        // Zstd L1 reuse, single-fragment borrowing, and RF=3 share candidates.
        let agg = coords
            .iter()
            .fold(MirrorFrameMetricsSnapshot::default(), |mut acc, c| {
                let s = c.mirror_frame_metrics();
                acc.frames_total += s.frames_total;
                acc.tiny_bypass_total += s.tiny_bypass_total;
                acc.oversize_fallback_total += s.oversize_fallback_total;
                acc.single_frag_borrowed_total += s.single_frag_borrowed_total;
                acc.zstd_ctx_creations_total += s.zstd_ctx_creations_total;
                acc.zstd_ctx_reused_total += s.zstd_ctx_reused_total;
                acc.zstd_ctx_evictions_total += s.zstd_ctx_evictions_total;
                acc.scratch_evictions_total += s.scratch_evictions_total;
                acc.share_candidates_total += s.share_candidates_total;
                acc.share_exact_overlap_hits_total += s.share_exact_overlap_hits_total;
                acc.share_misses_total += s.share_misses_total;
                acc.share_divergent_mismatches_total += s.share_divergent_mismatches_total;
                acc.share_evictions_total += s.share_evictions_total;
                acc
            });
        eprintln!("b63 live 3N mirror frame telemetry: {agg:?}");
        assert!(agg.frames_total >= 48, "expected mirror frames: {agg:?}");
        assert!(agg.tiny_bypass_total > 0, "expected tiny bypasses: {agg:?}");
        assert!(
            agg.single_frag_borrowed_total > 0,
            "expected single-frag borrows: {agg:?}"
        );
        assert!(
            agg.zstd_ctx_creations_total > 0
                && (agg.zstd_ctx_reused_total > 0 || agg.share_exact_overlap_hits_total > 0),
            "expected reused Zstd L1 contexts or shared frames across live 3N batches: {agg:?}"
        );
        assert!(
            agg.share_candidates_total >= 24,
            "expected RF=3 share candidates: {agg:?}"
        );

        // 4. Dead/stalled peer isolation: abort one non-leader peer and prove Quorum writes
        //    (requiring 1 healthy mirror) still commit promptly with ZERO cross-peer wait!
        let victim_idx = 2usize;
        let survivor_idx = 1usize;
        servers[victim_idx].abort();
        sups[victim_idx].stop();
        coords[victim_idx].clear_mirror_shippers();

        // Find 4 keys that hash to n1's owned range 1 (slot < 5461) so writes execute
        // locally on n1 and ship to (n2 survivor + n3 dead victim) with Quorum = 1 remote ack.
        let mut leader_keys = Vec::new();
        for candidate in 10_000i64..20_000 {
            let slot =
                hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Integer(candidate)))
                    .value();
            if slot < 5461 {
                leader_keys.push(candidate);
                if leader_keys.len() == 4 {
                    break;
                }
            }
        }
        assert_eq!(leader_keys.len(), 4);

        let started = Instant::now();
        for id in &leader_keys {
            let sql = format!(
                "INSERT INTO b63_items (id, body) VALUES ({id}, '{compressible_prefix}-live-{id}')"
            );
            exec(Arc::clone(&leader_coord), sql)
                .await
                .expect("quorum insert with 1 dead peer must not stall")
                .expect("intercepted degraded insert");
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "healthy mirror stalled behind dead peer: {:?}",
            started.elapsed()
        );

        // Survivor mirror must have all 4 degraded-mode writes immediately.
        let _g = LocalExecGuard::enter();
        let surv_count = runtimes[survivor_idx]
            .execute_query("SELECT COUNT(*) AS c FROM b63_items WHERE id >= 10000")
            .expect("survivor query")
            .result
            .records[0]
            .get("c")
            .cloned();
        assert_eq!(surv_count, Some(Value::Integer(4)));

        for i in 0..3 {
            coords[i].clear_mirror_shippers();
            assert_eq!(
                coords[i]
                    .mirror_frame_share_cache
                    .inner
                    .lock()
                    .total_accounted_bytes,
                0,
                "clear_mirror_shippers must release all cached share entries"
            );
            sups[i].stop();
            servers[i].abort();
        }
    }
}
