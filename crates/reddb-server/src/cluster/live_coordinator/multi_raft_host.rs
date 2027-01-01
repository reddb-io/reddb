#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, Weak};
use std::time::Duration;

use reddb_grpc_proto::supervisor::{ClusterForwardReply, ClusterForwardRequest};
use reddb_topology::multi_raft::{JointVoterSet, RaftRole, RangeGroupId, RangeRaftReplica};
use serde::{Deserialize, Serialize};

use super::distributed_join_host::{extract_single_text_reply, single_text_reply_result};
use super::query_classify::{
    decode_forward_reply_to_runtime_result, encode_runtime_result_to_forward_reply,
};
use super::{node_id_from_identity, LiveClusterCoordinator, CLUSTER_RPC_TIMEOUT_MS};
use crate::cluster::multi_raft_runtime::{
    FsRangeRaftStore, GrpcMultiRaftTransport, InMemoryRangeRaftStore, MultiRaftEngine,
    MultiRaftMetricsSnapshot, MultiRaftRuntimeConfig, NoopRangeRaftApplySink, PeerAddrResolver,
    RangeRaftStateStore,
};
use crate::cluster::ownership::{CollectionId, RangeBound, RangeId};
use crate::runtime::RedDBRuntime;

pub(crate) const INTERNAL_BLOCK3_ADMIN_PREFIX: &str = "--__REDDB_INTERNAL_BLOCK3_ADMIN__:";
pub(crate) const BLOCK3_ADMIN_REPLY_COLUMN: &str = "block3_admin_reply";
const BLOCK3_ADMIN_RPC_TIMEOUT_FLOOR_MS: u64 = 15_000;

const _: () = assert!(BLOCK3_ADMIN_RPC_TIMEOUT_FLOOR_MS >= CLUSTER_RPC_TIMEOUT_MS);

/// Internal control-plane RPC envelope for forwarding Block 3 admin/ops requests
/// (protocol version status, Multi-Raft status/probe/transfer, range merge/split)
/// from stateless routers or non-leader data nodes with zero proto changes.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(crate) enum Block3AdminRpc {
    ProtocolStatus,
    MultiRaftStatus,
    MultiRaftProposeProbe {
        collection: String,
        range_id: u64,
        key: String,
        payload: String,
        #[serde(default)]
        forward_hop: u8,
    },
    MultiRaftTransferLeader {
        collection: String,
        range_id: u64,
        target_node_id: String,
    },
    MergeRanges {
        collection: String,
        left_range_id: u64,
        right_range_id: u64,
    },
    SplitRange {
        collection: String,
        range_id: u64,
        #[serde(default)]
        target_replica_id: Option<String>,
    },
}

/// Reply returned by a data node after handling [`Block3AdminRpc`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub(crate) enum Block3AdminRpcReply {
    Ok {
        status: u16,
        payload: serde_json::Value,
    },
    Err {
        status: u16,
        code: String,
        message: String,
    },
}

pub(crate) fn encode_block3_admin_rpc(req: &Block3AdminRpc) -> Result<String, String> {
    let json = serde_json::to_string(req)
        .map_err(|err| format!("failed to encode Block3AdminRpc: {err}"))?;
    Ok(format!("{INTERNAL_BLOCK3_ADMIN_PREFIX}{json}"))
}

pub(crate) fn decode_block3_admin_rpc(raw: &str) -> Result<Option<Block3AdminRpc>, String> {
    let Some(payload) = raw.strip_prefix(INTERNAL_BLOCK3_ADMIN_PREFIX) else {
        return Ok(None);
    };
    serde_json::from_str(payload)
        .map(Some)
        .map_err(|err| format!("failed to decode Block3AdminRpc: {err}"))
}

pub(crate) fn encode_block3_admin_reply(reply: &Block3AdminRpcReply) -> Result<String, String> {
    serde_json::to_string(reply)
        .map_err(|err| format!("failed to encode Block3AdminRpcReply: {err}"))
}

pub(crate) fn decode_block3_admin_reply(raw: &str) -> Result<Block3AdminRpcReply, String> {
    serde_json::from_str(raw).map_err(|err| format!("failed to decode Block3AdminRpcReply: {err}"))
}

fn bound_to_bytes(bound: &RangeBound) -> Option<Vec<u8>> {
    match bound {
        RangeBound::Min | RangeBound::Max => None,
        RangeBound::Key(bytes) => Some(bytes.clone()),
    }
}

fn staggered_election_timeout_ms(
    cfg: &MultiRaftRuntimeConfig,
    voters: &BTreeSet<String>,
    node_id: &str,
    range_id: u64,
) -> u64 {
    let voter_count = u64::try_from(voters.len()).unwrap_or(1).max(1);
    let rank = voters
        .iter()
        .position(|id| id == node_id)
        .and_then(|pos| u64::try_from(pos).ok())
        .unwrap_or(0);
    let slot = rank.saturating_add(range_id) % voter_count;
    let step = cfg.heartbeat_interval_ms.max(25);
    cfg.election_timeout_ms
        .saturating_add(slot.saturating_mul(step))
}

fn encode_probe_key_for_bounds(lower: Option<&[u8]>, upper: Option<&[u8]>, key: &str) -> Vec<u8> {
    let raw = key.as_bytes();
    let ge_lower = lower.is_none_or(|lo| raw >= lo);
    let lt_upper = upper.is_none_or(|hi| raw < hi);
    if ge_lower && lt_upper {
        return raw.to_vec();
    }
    if let Some(lo) = lower {
        let mut prefixed = Vec::with_capacity(lo.len().saturating_add(raw.len()));
        prefixed.extend_from_slice(lo);
        prefixed.extend_from_slice(raw);
        if upper.is_none_or(|hi| prefixed.as_slice() < hi) {
            return prefixed;
        }
        return lo.to_vec();
    }
    if let Some(hi) = upper {
        if hi.is_empty() {
            return Vec::new();
        }
        if hi.len() >= 2 && (hi[0] > 0 || hi[1] > 0) {
            let mut zero_prefixed = Vec::with_capacity(2usize.saturating_add(raw.len()));
            zero_prefixed.extend_from_slice(&[0u8, 0u8]);
            zero_prefixed.extend_from_slice(raw);
            if zero_prefixed.as_slice() < hi {
                return zero_prefixed;
            }
        }
        let zero = [0u8];
        if zero.as_slice() < hi {
            return zero.to_vec();
        }
        return Vec::new();
    }
    raw.to_vec()
}

fn multi_raft_store_for_runtime(runtime: &RedDBRuntime) -> Arc<dyn RangeRaftStateStore> {
    match runtime.db().options().data_path.as_deref() {
        Some(path) => {
            let dir = if path.is_dir() {
                path.join("multi_raft")
            } else {
                path.parent()
                    .unwrap_or_else(|| Path::new("."))
                    .join("multi_raft")
            };
            Arc::new(FsRangeRaftStore::new(dir))
        }
        None => Arc::new(InMemoryRangeRaftStore::new()),
    }
}

impl LiveClusterCoordinator {
    pub(super) fn init_multi_raft_runtime(
        self: &Arc<Self>,
        runtime: &RedDBRuntime,
        handle: &tokio::runtime::Handle,
    ) {
        let cfg = if self.config.multi_raft_config.enabled {
            self.config.multi_raft_config.clone().sanitized()
        } else {
            let env_cfg = MultiRaftRuntimeConfig::from_env();
            if !env_cfg.enabled {
                return;
            }
            env_cfg
        };
        if self.multi_raft.read().is_some() {
            self.sync_catalog_ranges_to_multi_raft();
            return;
        }
        let store = multi_raft_store_for_runtime(runtime);
        let transport = Arc::new(self.build_multi_raft_transport(handle.clone()));
        let engine = Arc::new(MultiRaftEngine::new(
            self.config.node_id.clone(),
            cfg.clone(),
            store,
            transport,
            Arc::new(NoopRangeRaftApplySink),
        ));
        if let Err(err) = engine.recover_from_store() {
            tracing::warn!(
                target: "reddb::cluster::multi_raft",
                node_id = %self.config.node_id,
                error = %err,
                "failed to recover persisted multi-raft groups; starting fresh"
            );
        }
        *self.multi_raft.write() = Some(engine);
        self.sync_catalog_ranges_to_multi_raft();
        let _ = spawn_multi_raft_loop_on(handle, Arc::downgrade(self), cfg.tick_interval_ms);
    }

    fn build_multi_raft_transport(
        self: &Arc<Self>,
        handle: tokio::runtime::Handle,
    ) -> GrpcMultiRaftTransport {
        let weak_coord = Arc::downgrade(self);
        let resolver: PeerAddrResolver = Arc::new(move |peer_id: &str| {
            let coord = weak_coord.upgrade()?;
            coord
                .peer_info(peer_id)
                .map(|peer| peer.grpc_addr)
                .filter(|addr| !addr.trim().is_empty())
        });
        GrpcMultiRaftTransport::from_supervisor(&self.supervisor, Some(resolver))
            .with_runtime_handle(handle)
    }

    fn build_ad_hoc_multi_raft_transport(&self) -> GrpcMultiRaftTransport {
        let peers_snapshot: Vec<(String, String)> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.grpc_addr.trim().is_empty())
            .map(|p| (p.node_id.clone(), p.grpc_addr.clone()))
            .collect();
        let mut transport = GrpcMultiRaftTransport::from_supervisor(&self.supervisor, None)
            .with_peer_addrs(peers_snapshot);
        if let Some(handle) = self.tokio_handle.get().cloned() {
            transport = transport.with_runtime_handle(handle);
        }
        transport
    }

    pub fn sync_catalog_ranges_to_multi_raft(&self) {
        let Some(engine) = self.multi_raft_engine() else {
            return;
        };
        let cfg = engine.config().clone();
        let witness_nodes: BTreeSet<String> = self
            .peers
            .read()
            .values()
            .filter(|peer| peer.is_witness)
            .map(|peer| peer.node_id.clone())
            .collect();
        let ranges: Vec<crate::cluster::ownership::RangeOwnership> =
            self.catalog.read().entries().cloned().collect();

        for range in ranges {
            let owner_id = node_id_from_identity(range.owner());
            let mut voters = BTreeSet::new();
            if !witness_nodes.contains(&owner_id) {
                voters.insert(owner_id);
            }
            for rep in range.replicas() {
                let rep_id = node_id_from_identity(rep);
                if !witness_nodes.contains(&rep_id) {
                    voters.insert(rep_id);
                }
            }
            if !voters.contains(&self.config.node_id) {
                continue;
            }
            let collection = range.collection().as_str().to_owned();
            let range_id = range.range_id().value();
            let key_lower = bound_to_bytes(range.bounds().lower());
            let key_upper = bound_to_bytes(range.bounds().upper());
            let election_timeout_ms =
                staggered_election_timeout_ms(&cfg, &voters, &self.config.node_id, range_id);
            let replica = RangeRaftReplica::new(
                RangeGroupId::new(collection, range_id),
                self.config.node_id.clone(),
                JointVoterSet::single(voters),
                key_lower,
                key_upper,
                range.epoch().value().max(1),
                election_timeout_ms,
                cfg.heartbeat_interval_ms,
            );
            if let Err(err) = engine.ensure_group(replica) {
                tracing::warn!(
                    target: "reddb::cluster::multi_raft",
                    node_id = %self.config.node_id,
                    error = %err,
                    "failed to ensure multi-raft group from ownership catalog"
                );
            }
        }
    }

    pub fn multi_raft_status_json(&self) -> serde_json::Value {
        self.sync_from_supervisor_log();
        match self.multi_raft_engine() {
            Some(engine) => {
                self.sync_catalog_ranges_to_multi_raft();
                serde_json::json!({
                    "ok": true,
                    "enabled": true,
                    "node_id": self.config.node_id,
                    "config": engine.config(),
                    "groups": engine.group_statuses(None),
                    "metrics": engine.metrics_snapshot(),
                })
            }
            None => serde_json::json!({
                "ok": true,
                "enabled": false,
                "node_id": self.config.node_id,
                "groups": [],
                "metrics": MultiRaftMetricsSnapshot::default(),
            }),
        }
    }

    pub fn multi_raft_propose_probe(
        &self,
        collection: &str,
        range_id: u64,
        key: &str,
        payload: &str,
    ) -> Result<serde_json::Value, String> {
        self.multi_raft_propose_probe_inner(collection, range_id, key, payload, true)
    }

    fn multi_raft_propose_probe_inner(
        &self,
        collection: &str,
        range_id: u64,
        key: &str,
        payload: &str,
        allow_forward: bool,
    ) -> Result<serde_json::Value, String> {
        let trimmed_coll = collection.trim();
        if trimmed_coll.is_empty() || range_id == 0 {
            return Err(
                "multi-raft probe requires non-empty collection and range_id > 0".to_owned(),
            );
        }
        let engine = self
            .multi_raft_engine()
            .ok_or_else(|| "multi-raft runtime is not enabled on this node".to_owned())?;
        self.sync_from_supervisor_log();
        self.sync_catalog_ranges_to_multi_raft();

        let group_id = RangeGroupId::new(trimmed_coll.to_owned(), range_id);
        let status = engine.group_status(&group_id);
        let is_local_leader = status
            .as_ref()
            .is_some_and(|snap| snap.role == RaftRole::Leader);
        if !is_local_leader {
            if !allow_forward {
                return Err(format!(
                    "node '{}' is not leader for multi-raft group {group_id}",
                    self.config.node_id
                ));
            }
            let leader_id = self
                .resolve_multi_raft_group_leader(trimmed_coll, range_id, status.as_ref())
                .ok_or_else(|| {
                    format!("no leader currently known for multi-raft group {group_id}")
                })?;
            if leader_id != self.config.node_id {
                return self.forward_block3_admin_to_peer(
                    &leader_id,
                    &Block3AdminRpc::MultiRaftProposeProbe {
                        collection: trimmed_coll.to_owned(),
                        range_id,
                        key: key.to_owned(),
                        payload: payload.to_owned(),
                        forward_hop: 1,
                    },
                );
            }
        }

        let encoded_key = self.encode_probe_key_for_catalog_range(trimmed_coll, range_id, key);
        let payload_hash = *blake3::hash(payload.as_bytes()).as_bytes();
        let timeout = Duration::from_millis(engine.config().proposal_timeout_ms);
        let committed_index = self
            .block_on_cluster(engine.propose_write_wait(
                &group_id,
                encoded_key,
                payload_hash,
                timeout,
            ))
            .map_err(|err| err.to_string())??;
        let post = engine.group_status(&group_id);
        Ok(serde_json::json!({
            "ok": true,
            "collection": trimmed_coll,
            "range_id": range_id,
            "group_id": group_id.to_string(),
            "leader_id": self.config.node_id,
            "log_index": committed_index,
            "term": post.as_ref().map_or(0, |s| s.term),
            "commit_index": post.as_ref().map_or(committed_index, |s| s.commit_index),
        }))
    }

    pub fn multi_raft_transfer_leader(
        &self,
        collection: &str,
        range_id: u64,
        target_node_id: &str,
    ) -> Result<serde_json::Value, String> {
        let trimmed_coll = collection.trim();
        let trimmed_target = target_node_id.trim();
        if trimmed_coll.is_empty() || range_id == 0 || trimmed_target.is_empty() {
            return Err(
                "multi-raft transfer requires non-empty collection, range_id > 0, and target_node_id"
                    .to_owned(),
            );
        }
        let engine = self
            .multi_raft_engine()
            .ok_or_else(|| "multi-raft runtime is not enabled on this node".to_owned())?;
        self.sync_from_supervisor_log();
        self.sync_catalog_ranges_to_multi_raft();

        let group_id = RangeGroupId::new(trimmed_coll.to_owned(), range_id);
        let status = engine.group_status(&group_id);
        if status
            .as_ref()
            .is_some_and(|snap| snap.role == RaftRole::Leader)
        {
            let term = engine
                .transfer_leadership(&group_id, trimmed_target)
                .map_err(|err| err.to_string())?;
            return Ok(serde_json::json!({
                "ok": true,
                "collection": trimmed_coll,
                "range_id": range_id,
                "group_id": group_id.to_string(),
                "from_node_id": self.config.node_id,
                "target_node_id": trimmed_target,
                "term": term,
            }));
        }

        let leader_id = self
            .resolve_multi_raft_group_leader(trimmed_coll, range_id, status.as_ref())
            .ok_or_else(|| format!("no leader currently known for multi-raft group {group_id}"))?;
        if leader_id == self.config.node_id {
            return Err(format!(
                "node '{}' is not leader for multi-raft group {group_id}",
                self.config.node_id
            ));
        }
        let transport = self.build_ad_hoc_multi_raft_transport();
        let reply = self
            .block_on_cluster(transport.transfer_leadership_async(
                &leader_id,
                trimmed_coll,
                range_id,
                trimmed_target,
            ))
            .map_err(|err| err.to_string())??;
        if !reply.ok {
            return Err(if reply.error.is_empty() {
                format!("peer '{leader_id}' rejected transfer_range_leadership")
            } else {
                reply.error
            });
        }
        Ok(serde_json::json!({
            "ok": true,
            "collection": trimmed_coll,
            "range_id": range_id,
            "group_id": group_id.to_string(),
            "from_node_id": leader_id,
            "target_node_id": trimmed_target,
            "term": reply.term,
        }))
    }

    fn encode_probe_key_for_catalog_range(
        &self,
        collection: &str,
        range_id: u64,
        key: &str,
    ) -> Vec<u8> {
        let bounds = CollectionId::new(collection).ok().and_then(|cid| {
            self.catalog
                .read()
                .range(&cid, RangeId::new(range_id))
                .map(|r| {
                    (
                        bound_to_bytes(r.bounds().lower()),
                        bound_to_bytes(r.bounds().upper()),
                    )
                })
        });
        match bounds {
            Some((lower, upper)) => {
                encode_probe_key_for_bounds(lower.as_deref(), upper.as_deref(), key)
            }
            None => key.as_bytes().to_vec(),
        }
    }

    fn resolve_multi_raft_group_leader(
        &self,
        collection: &str,
        range_id: u64,
        local_status: Option<&crate::cluster::multi_raft_runtime::RangeGroupStatusSnapshot>,
    ) -> Option<String> {
        if let Some(hint) = local_status
            .and_then(|snap| snap.leader_id.as_ref())
            .filter(|id| !id.trim().is_empty())
        {
            return Some(hint.clone());
        }
        let mut candidates: Vec<String> = local_status
            .map(|snap| snap.voters.clone())
            .unwrap_or_default();
        if candidates.is_empty() {
            candidates = self
                .peers
                .read()
                .values()
                .filter(|peer| !peer.is_witness)
                .map(|peer| peer.node_id.clone())
                .collect();
        }
        let transport = self.build_ad_hoc_multi_raft_transport();
        for peer_id in candidates {
            if peer_id == self.config.node_id {
                continue;
            }
            let Ok(Ok(reply)) = self.block_on_cluster(transport.query_group_status_async(
                &peer_id,
                Some(collection),
                range_id,
            )) else {
                continue;
            };
            if let Some(group) = reply.groups.first() {
                if group.role == "leader" {
                    return Some(peer_id);
                }
                if !group.leader_id.trim().is_empty() {
                    return Some(group.leader_id.clone());
                }
            }
        }
        None
    }

    fn forward_block3_admin_to_peer(
        &self,
        peer_id: &str,
        rpc: &Block3AdminRpc,
    ) -> Result<serde_json::Value, String> {
        let peer = self
            .peer_info(peer_id)
            .filter(|p| !p.grpc_addr.trim().is_empty())
            .ok_or_else(|| format!("unknown cluster peer '{peer_id}' for Block 3 RPC"))?;
        let encoded = encode_block3_admin_rpc(rpc)?;
        let req = ClusterForwardRequest {
            sql: encoded,
            params_json: Vec::new(),
            commit_policy: String::new(),
            hop: 1,
            collection: String::new(),
            expected_range_id: 0,
            expected_epoch: 0,
            local_only: true,
            ..Default::default()
        };
        let timeout =
            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS.max(BLOCK3_ADMIN_RPC_TIMEOUT_FLOOR_MS));
        let reply = self
            .block_on_cluster(
                self.supervisor
                    .send_forward_query_rpc(&peer.grpc_addr, req, timeout),
            )
            .map_err(|err| err.to_string())?
            .map_err(|err| format!("Block 3 admin RPC to '{peer_id}' failed: {err}"))?;
        if !reply.ok {
            return Err(if reply.error.is_empty() {
                format!("peer '{peer_id}' rejected Block 3 admin RPC")
            } else {
                reply.error
            });
        }
        let runtime_res = decode_forward_reply_to_runtime_result("block3_admin", reply)
            .map_err(|err| err.to_string())?;
        let raw = extract_single_text_reply(&runtime_res, BLOCK3_ADMIN_REPLY_COLUMN)
            .map_err(|err| err.to_string())?;
        match decode_block3_admin_reply(&raw)? {
            Block3AdminRpcReply::Ok { payload, .. } => Ok(payload),
            Block3AdminRpcReply::Err { message, .. } => Err(message),
        }
    }
}

pub(super) fn handle_inbound_block3_admin_rpc(
    coord: &Arc<LiveClusterCoordinator>,
    raw_sql: &str,
    peer_authenticated: bool,
) -> Option<ClusterForwardReply> {
    let admin_req = match decode_block3_admin_rpc(raw_sql) {
        Ok(Some(req)) => req,
        Ok(None) => return None,
        Err(err) => {
            return Some(ClusterForwardReply {
                error: err,
                ..Default::default()
            });
        }
    };
    let auth_enabled = coord
        .runtime_ref()
        .ok()
        .and_then(|rt| rt.auth_store())
        .is_some_and(|store| store.is_enabled());
    if auth_enabled && !peer_authenticated {
        return Some(ClusterForwardReply {
            error: "Block 3 admin RPC requires authenticated supervisor channel".to_owned(),
            ..Default::default()
        });
    }
    let reply_obj = execute_block3_admin_rpc(coord, admin_req);
    let encoded = match encode_block3_admin_reply(&reply_obj) {
        Ok(s) => s,
        Err(err) => {
            return Some(ClusterForwardReply {
                error: err,
                ..Default::default()
            });
        }
    };
    Some(
        match encode_runtime_result_to_forward_reply(single_text_reply_result(
            "block3_admin",
            BLOCK3_ADMIN_REPLY_COLUMN,
            encoded,
        )) {
            Ok(reply) => reply,
            Err(err) => ClusterForwardReply {
                error: err.to_string(),
                ..Default::default()
            },
        },
    )
}

fn execute_block3_admin_rpc(
    coord: &Arc<LiveClusterCoordinator>,
    rpc: Block3AdminRpc,
) -> Block3AdminRpcReply {
    match rpc {
        Block3AdminRpc::ProtocolStatus => Block3AdminRpcReply::Ok {
            status: 200,
            payload: coord.protocol_status_json(),
        },
        Block3AdminRpc::MultiRaftStatus => Block3AdminRpcReply::Ok {
            status: 200,
            payload: coord.multi_raft_status_json(),
        },
        Block3AdminRpc::MultiRaftProposeProbe {
            collection,
            range_id,
            key,
            payload,
            forward_hop,
        } => match coord.multi_raft_propose_probe_inner(
            &collection,
            range_id,
            &key,
            &payload,
            forward_hop == 0,
        ) {
            Ok(out) => Block3AdminRpcReply::Ok {
                status: 200,
                payload: out,
            },
            Err(message) => Block3AdminRpcReply::Err {
                status: classify_block3_error_status(&message),
                code: "multi_raft_propose_failed".to_owned(),
                message,
            },
        },
        Block3AdminRpc::MultiRaftTransferLeader {
            collection,
            range_id,
            target_node_id,
        } => match coord.multi_raft_transfer_leader(&collection, range_id, &target_node_id) {
            Ok(out) => Block3AdminRpcReply::Ok {
                status: 200,
                payload: out,
            },
            Err(message) => Block3AdminRpcReply::Err {
                status: classify_block3_error_status(&message),
                code: "multi_raft_transfer_failed".to_owned(),
                message,
            },
        },
        Block3AdminRpc::MergeRanges {
            collection,
            left_range_id,
            right_range_id,
        } => match coord.merge_ranges_online_blocking(&collection, left_range_id, right_range_id) {
            Ok(out) => Block3AdminRpcReply::Ok {
                status: 200,
                payload: out,
            },
            Err(err) => {
                let message = err.to_string();
                Block3AdminRpcReply::Err {
                    status: classify_block3_error_status(&message),
                    code: "range_merge_failed".to_owned(),
                    message,
                }
            }
        },
        Block3AdminRpc::SplitRange {
            collection,
            range_id,
            target_replica_id,
        } => match coord.split_range_online_blocking(
            &collection,
            range_id,
            target_replica_id.as_deref(),
        ) {
            Ok((retained, moved)) => Block3AdminRpcReply::Ok {
                status: 200,
                payload: serde_json::json!({
                    "ok": true,
                    "retained": retained,
                    "moved": moved,
                }),
            },
            Err(err) => {
                let message = err.to_string();
                Block3AdminRpcReply::Err {
                    status: classify_block3_error_status(&message),
                    code: "range_split_failed".to_owned(),
                    message,
                }
            }
        },
    }
}

pub(crate) fn classify_block3_error_status(message: &str) -> u16 {
    if message.contains("not enabled")
        || message.contains("unavailable")
        || message.contains("no leader")
        || message.contains("not control leader")
        || message.contains("lease")
    {
        503
    } else if message.contains("capability") && message.contains("requires") {
        409
    } else {
        400
    }
}

pub(super) fn spawn_multi_raft_loop_on(
    handle: &tokio::runtime::Handle,
    coord: Weak<LiveClusterCoordinator>,
    tick_interval_ms: u64,
) -> tokio::task::JoinHandle<()> {
    let tick_ms = tick_interval_ms.max(10);
    handle.spawn(run_multi_raft_tick_loop(coord, tick_ms))
}

async fn run_multi_raft_tick_loop(coord: Weak<LiveClusterCoordinator>, tick_ms: u64) {
    let interval = Duration::from_millis(tick_ms);
    loop {
        tokio::time::sleep(interval).await;
        let Some(live) = coord.upgrade() else {
            break;
        };
        if live.supervisor().is_stopped() {
            break;
        }
        let Some(engine) = live.multi_raft_engine() else {
            continue;
        };
        let _ = tokio::task::spawn_blocking(move || {
            engine.step_tick(tick_ms);
        })
        .await;
    }
}
