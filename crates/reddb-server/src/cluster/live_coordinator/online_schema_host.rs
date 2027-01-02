#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_file::DurableControlPlaneKind;
use reddb_grpc_proto::supervisor::{
    ClusterDdlSyncReply, ClusterDdlSyncRequest, ClusterForwardReply, ClusterForwardRequest,
};
use reddb_rql::ast::{AlterOperation, AlterTableQuery, CreateIndexQuery, QueryExpr};
use reddb_topology::online_schema::{
    SchemaChangeDirection, SchemaChangeJob, SchemaChangeJobStatus, SchemaChangeKind,
    SchemaElementState,
};
use reddb_types::Value;
use serde::{Deserialize, Serialize};

use super::distributed_join_host::{extract_single_text_reply, single_text_reply_result};
use super::query_classify::{
    decode_forward_reply_to_runtime_result, encode_runtime_result_to_forward_reply,
    extract_entity_shard_key_for_collection, is_system_collection,
};
use super::{
    node_id_from_identity, now_epoch_ms, ClusterCatalogEvent, LiveClusterCoordinator,
    LocalExecGuard, CATALOG_SYNC_WAIT_MS, CLUSTER_RPC_TIMEOUT_MS,
};
use crate::api::{RedDBError, RedDBResult};
use crate::cluster::online_schema_change::{
    decode_backfill_chunk_reply, decode_backfill_chunk_request, decode_phase_sync_request,
    encode_backfill_chunk_reply, encode_backfill_chunk_request, encode_phase_sync_request,
    CancelJobError, OnlineSchemaChangeHost, SchemaChangeBackfillChunkReply,
    SchemaChangeBackfillChunkRequest, SchemaChangeCatalogEvent, SchemaChangePhaseSyncRequest,
    StepOutcome,
};
use crate::cluster::ownership::{CollectionId, RangeId};
use crate::runtime::partial_index::{render_predicate_expr_sql, CompiledIndexPredicate};
use crate::runtime::schema_vocabulary::DdlEvent;
use crate::runtime::{
    IndexBackfillError, IndexLifecycleState, IndexMethodKind, RedDBRuntime, RegisteredIndex,
    RuntimeQueryResult,
};
use crate::storage::unified::store::RowPublication;
use crate::storage::{EntityData, UnifiedEntity};

pub(super) const SCHEMA_BACKFILL_REPLY_COLUMN: &str = "schema_backfill_reply";
pub(crate) const INTERNAL_SCHEMA_CHANGE_ADMIN_PREFIX: &str = "--__REDDB_INTERNAL_SCHEMA_ADMIN__:";
pub(crate) const SCHEMA_ADMIN_REPLY_COLUMN: &str = "schema_admin_reply";
pub const ENV_ONLINE_SCHEMA_LEASE_WINDOW_MS: &str = "REDDB_ONLINE_SCHEMA_LEASE_WINDOW_MS";

const DEFAULT_ONLINE_SCHEMA_LEASE_WINDOW_MS: u64 = 2_000;
const DEFAULT_ONLINE_SCHEMA_LEASE_MARGIN_MS: u64 = 200;
const ONLINE_SCHEMA_POLL_INTERVAL_MS: u64 = 100;
const SQL_ONLINE_SCHEMA_TIMEOUT_SECS: u64 = 30;
const SQL_ONLINE_SCHEMA_RETRY_SLEEP_MS: u64 = 20;
const ONLINE_SCHEMA_RPC_TIMEOUT_FLOOR_MS: u64 = 15_000;

const _: () = assert!(DEFAULT_ONLINE_SCHEMA_LEASE_WINDOW_MS >= 100);
const _: () = assert!(ONLINE_SCHEMA_POLL_INTERVAL_MS >= 10);
const _: () = assert!(SQL_ONLINE_SCHEMA_TIMEOUT_SECS >= 5);

/// Internal control-plane RPC envelope for forwarding online schema change admin HTTP operations
/// from stateless routers or follower data nodes to the control leader with zero proto changes.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(crate) enum SchemaChangeAdminRpc {
    List,
    StartAsync {
        collection: String,
        kind: SchemaChangeKind,
        direction: SchemaChangeDirection,
    },
    Cancel {
        job_id: String,
    },
}

/// Reply returned by a data node after handling [`SchemaChangeAdminRpc`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub(crate) enum SchemaChangeAdminRpcReply {
    Ok {
        status: u16,
        payload: serde_json::Value,
    },
    Err {
        status: u16,
        code: String,
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal_status: Option<SchemaChangeJobStatus>,
    },
}

pub(crate) fn encode_schema_change_admin_rpc(req: &SchemaChangeAdminRpc) -> Result<String, String> {
    let json = serde_json::to_string(req)
        .map_err(|err| format!("failed to encode SchemaChangeAdminRpc: {err}"))?;
    Ok(format!("{INTERNAL_SCHEMA_CHANGE_ADMIN_PREFIX}{json}"))
}

pub(crate) fn decode_schema_change_admin_rpc(
    raw: &str,
) -> Result<Option<SchemaChangeAdminRpc>, String> {
    let Some(payload) = raw.strip_prefix(INTERNAL_SCHEMA_CHANGE_ADMIN_PREFIX) else {
        return Ok(None);
    };
    serde_json::from_str(payload)
        .map(Some)
        .map_err(|err| format!("failed to decode SchemaChangeAdminRpc: {err}"))
}

pub(crate) fn encode_schema_change_admin_reply(
    reply: &SchemaChangeAdminRpcReply,
) -> Result<String, String> {
    serde_json::to_string(reply)
        .map_err(|err| format!("failed to encode SchemaChangeAdminRpcReply: {err}"))
}

pub(crate) fn decode_schema_change_admin_reply(
    raw: &str,
) -> Result<SchemaChangeAdminRpcReply, String> {
    serde_json::from_str(raw)
        .map_err(|err| format!("failed to decode SchemaChangeAdminRpcReply: {err}"))
}

impl OnlineSchemaChangeHost for LiveClusterCoordinator {
    fn is_control_leader(&self) -> bool {
        self.supervisor.is_control_leader()
    }

    fn has_valid_cluster_lease(&self) -> bool {
        self.supervisor.has_valid_cluster_lease()
    }

    fn now_ms(&self) -> u64 {
        now_epoch_ms()
    }

    fn lease_barrier_window_ms(&self) -> (u64, u64) {
        if let Ok(raw) = std::env::var(ENV_ONLINE_SCHEMA_LEASE_WINDOW_MS) {
            if let Ok(window_ms) = raw.trim().parse::<u64>() {
                let clamped = window_ms.clamp(10, 300_000);
                let margin = (clamped / 10).min(DEFAULT_ONLINE_SCHEMA_LEASE_MARGIN_MS);
                return (clamped, margin);
            }
        }
        (
            DEFAULT_ONLINE_SCHEMA_LEASE_WINDOW_MS,
            DEFAULT_ONLINE_SCHEMA_LEASE_MARGIN_MS,
        )
    }

    fn all_data_peers(&self) -> Vec<String> {
        let mut peers: Vec<String> = self
            .peers
            .read()
            .values()
            .filter(|peer| !peer.is_witness)
            .map(|peer| peer.node_id.clone())
            .collect();
        let local_is_witness = self
            .peers
            .read()
            .get(&self.config.node_id)
            .is_some_and(|peer| peer.is_witness);
        if !local_is_witness && !peers.iter().any(|id| id == &self.config.node_id) {
            peers.push(self.config.node_id.clone());
        }
        peers.sort();
        peers.dedup();
        peers
    }

    fn live_data_peers(&self) -> Vec<String> {
        let max_age = Duration::from_millis(self.config.failover_unreachable_ms.max(1_000));
        let seen = self.supervisor.recently_seen_peers(max_age);
        let mut peers: Vec<String> = Vec::new();
        let mut local_is_witness = false;
        let mut saw_local = false;
        {
            let map = self.peers.read();
            for peer in map.values() {
                if peer.node_id == self.config.node_id {
                    saw_local = true;
                    local_is_witness = peer.is_witness;
                }
                if peer.is_witness {
                    continue;
                }
                if peer.node_id == self.config.node_id || seen.contains(&peer.node_id) {
                    peers.push(peer.node_id.clone());
                }
            }
        }
        if !saw_local && !local_is_witness {
            peers.push(self.config.node_id.clone());
        }
        peers.sort();
        peers.dedup();
        peers
    }

    fn collection_ranges(&self, collection: &str) -> Vec<(u64, String, u64)> {
        let Ok(coll_id) = CollectionId::new(collection) else {
            return Vec::new();
        };
        let mut out: Vec<(u64, String, u64)> = self
            .catalog
            .read()
            .ranges_for(&coll_id)
            .map(|range| {
                (
                    range.range_id().value(),
                    node_id_from_identity(range.owner()),
                    range.epoch().value(),
                )
            })
            .collect();
        out.sort_by_key(|(range_id, _, _)| *range_id);
        out
    }

    fn persist_event(&self, event: SchemaChangeCatalogEvent) -> Result<(), String> {
        let catalog_event = ClusterCatalogEvent::OnlineSchemaChange { event };
        let payload = serde_json::to_vec(&catalog_event)
            .map_err(|err| format!("serialize online schema catalog event: {err}"))?;
        let reply = self
            .block_on_cluster(
                self.supervisor
                    .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload),
            )
            .map_err(|err| err.to_string())?
            .map_err(|err| format!("propose online schema catalog event: {err}"))?;
        if !reply.committed {
            return Err(format!(
                "online schema catalog event not committed by supervisor quorum: {}",
                reply.error
            ));
        }
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        while Instant::now() < deadline {
            self.sync_from_supervisor_log();
            if self.applied_cp_index.load(Ordering::Acquire) >= reply.index {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        self.sync_from_supervisor_log();
        Ok(())
    }

    fn sync_phase_to_peer(
        &self,
        peer_id: &str,
        req: &SchemaChangePhaseSyncRequest,
    ) -> Result<u64, String> {
        if peer_id == self.config.node_id {
            return self.apply_local_schema_change_phase(req);
        }
        let peer = self
            .peer_info(peer_id)
            .ok_or_else(|| format!("unknown data peer '{peer_id}' for schema phase sync"))?;
        if peer.grpc_addr.trim().is_empty() {
            return Err(format!(
                "data peer '{peer_id}' has no gRPC address for schema phase sync"
            ));
        }
        let encoded = encode_phase_sync_request(req)?;
        let rpc_req = ClusterDdlSyncRequest {
            collection: req.collection.clone(),
            sql: encoded,
            shard_column: String::new(),
            origin_node_id: self.config.node_id.clone(),
        };
        let timeout =
            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS.max(ONLINE_SCHEMA_RPC_TIMEOUT_FLOOR_MS));
        let reply = self
            .block_on_cluster(self.supervisor.send_replicate_range_ddl_rpc(
                &peer.grpc_addr,
                rpc_req,
                timeout,
            ))
            .map_err(|err| err.to_string())?
            .map_err(|err| format!("schema phase sync RPC to '{peer_id}' failed: {err}"))?;
        if !reply.ok {
            return Err(if reply.error.is_empty() {
                format!("peer '{peer_id}' rejected schema phase sync")
            } else {
                reply.error
            });
        }
        Ok(req.schema_version)
    }

    fn execute_backfill_chunk(
        &self,
        owner_id: &str,
        req: &SchemaChangeBackfillChunkRequest,
    ) -> Result<SchemaChangeBackfillChunkReply, String> {
        if owner_id == self.config.node_id {
            return self.execute_local_schema_backfill_chunk(req);
        }
        let peer = self
            .peer_info(owner_id)
            .ok_or_else(|| format!("unknown range owner '{owner_id}' for schema backfill"))?;
        if peer.grpc_addr.trim().is_empty() {
            return Err(format!(
                "range owner '{owner_id}' has no gRPC address for schema backfill"
            ));
        }
        let encoded = encode_backfill_chunk_request(req)?;
        let rpc_req = ClusterForwardRequest {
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
            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS.max(ONLINE_SCHEMA_RPC_TIMEOUT_FLOOR_MS));
        let reply = self
            .block_on_cluster(self.supervisor.send_forward_query_rpc(
                &peer.grpc_addr,
                rpc_req,
                timeout,
            ))
            .map_err(|err| err.to_string())?
            .map_err(|err| format!("schema backfill RPC to '{owner_id}' failed: {err}"))?;
        if !reply.ok {
            return Err(if reply.error.is_empty() {
                format!("range owner '{owner_id}' rejected schema backfill chunk")
            } else {
                reply.error
            });
        }
        let runtime_res = decode_forward_reply_to_runtime_result("schema_backfill", reply)
            .map_err(|err| err.to_string())?;
        let encoded_reply = extract_single_text_reply(&runtime_res, SCHEMA_BACKFILL_REPLY_COLUMN)
            .map_err(|err| err.to_string())?;
        decode_backfill_chunk_reply(&encoded_reply)
    }
}

impl LiveClusterCoordinator {
    pub fn list_online_schema_changes_json(&self) -> serde_json::Value {
        self.sync_from_supervisor_log();
        self.online_schema_changes.list_jobs_json()
    }

    pub fn start_online_schema_change_async(
        &self,
        collection: String,
        kind: SchemaChangeKind,
        direction: SchemaChangeDirection,
    ) -> Result<serde_json::Value, String> {
        self.sync_from_supervisor_log();
        if !self.supervisor.is_control_leader() {
            return match self.forward_schema_admin_to_leader(&SchemaChangeAdminRpc::StartAsync {
                collection,
                kind,
                direction,
            })? {
                SchemaChangeAdminRpcReply::Ok { payload, .. } => Ok(payload),
                SchemaChangeAdminRpcReply::Err { message, .. } => Err(message),
            };
        }
        let job = self
            .online_schema_changes
            .submit_job(self, collection, kind, direction)?;
        Ok(serde_json::json!({
            "ok": true,
            "job_id": job.job_id,
            "job": job,
        }))
    }

    pub fn cancel_online_schema_change(
        &self,
        job_id: &str,
    ) -> Result<serde_json::Value, CancelJobError> {
        self.sync_from_supervisor_log();
        if !self.supervisor.is_control_leader() {
            let reply = self
                .forward_schema_admin_to_leader(&SchemaChangeAdminRpc::Cancel {
                    job_id: job_id.to_owned(),
                })
                .map_err(CancelJobError::PersistenceFailed)?;
            return match reply {
                SchemaChangeAdminRpcReply::Ok { payload, .. } => Ok(payload),
                SchemaChangeAdminRpcReply::Err { status: 404, .. } => {
                    Err(CancelJobError::NotFound(job_id.to_owned()))
                }
                SchemaChangeAdminRpcReply::Err {
                    status: 409,
                    terminal_status: Some(status),
                    ..
                } => Err(CancelJobError::AlreadyTerminal {
                    job_id: job_id.to_owned(),
                    status,
                }),
                SchemaChangeAdminRpcReply::Err { message, .. } => {
                    Err(CancelJobError::PersistenceFailed(message))
                }
            };
        }
        let job = self.online_schema_changes.request_cancel(self, job_id)?;
        Ok(serde_json::json!({
            "ok": true,
            "job_id": job.job_id,
            "job": job,
        }))
    }

    pub(super) fn control_leader_grpc_addr(&self) -> Result<String, String> {
        if let Some(addr) = self
            .supervisor
            .leader_addr()
            .filter(|addr| !addr.trim().is_empty())
        {
            return Ok(addr);
        }
        if let Some(leader_id) = self.supervisor.leader_id() {
            if let Some(peer) = self
                .peer_info(&leader_id)
                .filter(|peer| !peer.grpc_addr.trim().is_empty())
            {
                return Ok(peer.grpc_addr);
            }
        }
        Err("cluster control leader is currently unavailable".to_owned())
    }

    fn forward_schema_admin_to_leader(
        &self,
        rpc: &SchemaChangeAdminRpc,
    ) -> Result<SchemaChangeAdminRpcReply, String> {
        let leader_addr = self.control_leader_grpc_addr()?;
        let encoded = encode_schema_change_admin_rpc(rpc)?;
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
            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS.max(ONLINE_SCHEMA_RPC_TIMEOUT_FLOOR_MS));
        let reply = self
            .block_on_cluster(
                self.supervisor
                    .send_forward_query_rpc(&leader_addr, req, timeout),
            )
            .map_err(|err| err.to_string())?
            .map_err(|err| format!("forward schema change admin RPC to leader failed: {err}"))?;
        if !reply.ok {
            return Err(if reply.error.is_empty() {
                "cluster leader rejected schema change admin RPC".to_owned()
            } else {
                reply.error
            });
        }
        let runtime_res = decode_forward_reply_to_runtime_result("schema_admin", reply)
            .map_err(|err| err.to_string())?;
        let encoded_reply = extract_single_text_reply(&runtime_res, SCHEMA_ADMIN_REPLY_COLUMN)
            .map_err(|err| err.to_string())?;
        decode_schema_change_admin_reply(&encoded_reply)
    }

    pub(super) fn apply_local_schema_change_phase(
        &self,
        req: &SchemaChangePhaseSyncRequest,
    ) -> Result<u64, String> {
        let runtime = self.runtime_ref().map_err(|err| err.to_string())?;
        match &req.kind {
            SchemaChangeKind::CreateIndex {
                index_name,
                columns,
                method,
                unique,
                predicate_sql,
                ..
            } => apply_local_create_index_phase(
                runtime,
                &req.collection,
                index_name,
                columns,
                method,
                *unique,
                predicate_sql.as_deref(),
                req.target_state,
            )?,
            SchemaChangeKind::DropIndex { index_name, .. } => apply_local_drop_index_phase(
                runtime,
                &req.collection,
                index_name,
                req.target_state,
            )?,
            SchemaChangeKind::AddColumn {
                column_name,
                data_type_sql,
                nullable,
                default_sql,
                ..
            } => apply_local_add_column_phase(
                runtime,
                &req.collection,
                column_name,
                data_type_sql,
                *nullable,
                default_sql.as_deref(),
                req.target_state,
            )?,
            SchemaChangeKind::DropColumn { column_name, .. } => apply_local_drop_column_phase(
                runtime,
                &req.collection,
                column_name,
                req.target_state,
            )?,
        }
        Ok(req.schema_version)
    }

    pub(super) fn execute_local_schema_backfill_chunk(
        &self,
        req: &SchemaChangeBackfillChunkRequest,
    ) -> Result<SchemaChangeBackfillChunkReply, String> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(&req.collection).map_err(|err| err.to_string())?;
        let local_epoch =
            self.verify_backfill_range_owner(&coll_id, req.range_id, req.owner_epoch)?;
        let runtime = self.runtime_ref().map_err(|err| err.to_string())?;
        let db = runtime.db();
        let store = db.store();
        let Some(manager) = store.get_collection(&req.collection) else {
            return Ok(SchemaChangeBackfillChunkReply {
                range_id: req.range_id,
                owner_epoch: local_epoch,
                last_entity_id: req.after_entity_id,
                rows_scanned: 0,
                rows_backfilled: 0,
                done: true,
                unique_violation: None,
            });
        };

        let (chunk, done) = self.collect_local_backfill_chunk(
            runtime,
            &coll_id,
            &manager,
            req.range_id,
            req.after_entity_id,
            req.max_rows.max(1),
        )?;
        let last_entity_id = chunk
            .last()
            .map_or(req.after_entity_id, |entity| entity.id.raw());
        let rows_scanned = u64::try_from(chunk.len()).unwrap_or(u64::MAX);

        match &req.kind {
            SchemaChangeKind::CreateIndex { index_name, .. } => backfill_index_chunk(
                runtime,
                &req.collection,
                index_name,
                req.range_id,
                local_epoch,
                last_entity_id,
                rows_scanned,
                done,
                &chunk,
            ),
            SchemaChangeKind::AddColumn {
                column_name,
                default_sql,
                ..
            } => {
                let rows_backfilled = if default_sql.is_some() {
                    backfill_column_default_chunk(runtime, &req.collection, column_name, chunk)?
                } else {
                    0
                };
                Ok(SchemaChangeBackfillChunkReply {
                    range_id: req.range_id,
                    owner_epoch: local_epoch,
                    last_entity_id,
                    rows_scanned,
                    rows_backfilled,
                    done,
                    unique_violation: None,
                })
            }
            SchemaChangeKind::DropIndex { .. } | SchemaChangeKind::DropColumn { .. } => {
                Ok(SchemaChangeBackfillChunkReply {
                    range_id: req.range_id,
                    owner_epoch: local_epoch,
                    last_entity_id,
                    rows_scanned,
                    rows_backfilled: 0,
                    done: true,
                    unique_violation: None,
                })
            }
        }
    }

    fn verify_backfill_range_owner(
        &self,
        coll_id: &CollectionId,
        range_id: u64,
        expected_epoch: u64,
    ) -> Result<u64, String> {
        let range = self
            .catalog
            .read()
            .range(coll_id, RangeId::new(range_id))
            .cloned()
            .ok_or_else(|| {
                format!(
                    "range {range_id} not found for collection '{}'",
                    coll_id.as_str()
                )
            })?;
        if range.owner() != &self.local_identity {
            return Err(format!(
                "node '{}' does not own {}/{range_id} (owner is '{}')",
                self.config.node_id,
                coll_id.as_str(),
                node_id_from_identity(range.owner())
            ));
        }
        let local_epoch = range.epoch().value();
        if local_epoch != expected_epoch {
            return Err(format!(
                "owner_epoch mismatch for {}/{range_id}: expected {expected_epoch}, local {local_epoch}",
                coll_id.as_str()
            ));
        }
        Ok(local_epoch)
    }

    fn collect_local_backfill_chunk(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        manager: &crate::storage::unified::SegmentManager,
        range_id: u64,
        after_entity_id: u64,
        max_rows: usize,
    ) -> Result<(Vec<UnifiedEntity>, bool), String> {
        let snapshots = runtime.snapshot_manager();
        let empty_own: HashSet<_> = HashSet::new();
        let mut candidates: Vec<UnifiedEntity> = Vec::new();
        manager
            .try_for_each_entity(usize::MAX, |entity| {
                if entity.id.raw() > after_entity_id
                    && snapshots.row_reserves_unique_key(entity.xmin, entity.xmax, &empty_own)
                {
                    candidates.push(entity.clone());
                }
                true
            })
            .map_err(|err| {
                format!(
                    "failed to scan '{}' for online backfill: {err}",
                    coll_id.as_str()
                )
            })?;
        manager.restore_owned_row_schemas(candidates.iter_mut());

        let ordered_spec = self.ordered_partition_spec_for(coll_id.as_str());
        let shard_col = self.shard_column_for(coll_id.as_str());
        let time_bucket_ns = self.time_bucket_ns_for(coll_id.as_str());
        let catalog = self.catalog.read();
        let mut in_range: Vec<UnifiedEntity> = candidates
            .into_iter()
            .filter(|entity| {
                let key_opt = if let Some(ref pspec) = ordered_spec {
                    Self::encode_entity_partition_routing_key(pspec, entity)
                } else {
                    extract_entity_shard_key_for_collection(entity, &shard_col, time_bucket_ns)
                };
                key_opt.is_some_and(|key_bytes| {
                    catalog
                        .route_shard_key(coll_id, &key_bytes)
                        .is_some_and(|range| range.range_id().value() == range_id)
                })
            })
            .collect();
        drop(catalog);

        in_range.sort_by_key(|entity| entity.id.raw());
        let done = in_range.len() <= max_rows;
        in_range.truncate(max_rows);
        Ok((in_range, done))
    }

    pub(super) fn try_execute_sql_online_schema_change(
        self: &Arc<Self>,
        sql: &str,
        collection: &str,
        parsed_expr: Option<&QueryExpr>,
        incoming_hops: u8,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        let Some(expr) = parsed_expr else {
            return Ok(None);
        };
        let Ok(coll_id) = CollectionId::new(collection) else {
            return Ok(None);
        };
        if self.catalog.read().ranges_for(&coll_id).next().is_none() {
            return Ok(None);
        }
        let Some((kind, direction)) = classify_sql_online_schema_change(sql, expr) else {
            return Ok(None);
        };

        let is_leader = self.supervisor.is_control_leader();
        if !is_leader {
            if self.supervisor.leader_id().is_none() && self.supervisor.leader_addr().is_none() {
                return Ok(None);
            }
            return self
                .forward_sql_online_ddl_to_leader(sql, incoming_hops)
                .map(Some);
        }
        if !self.supervisor.has_valid_cluster_lease() {
            return Ok(None);
        }

        let runtime = self.runtime_ref()?;
        if let Some(early) = prevalidate_sql_online_ddl(runtime, sql, expr)? {
            return Ok(Some(early));
        }

        let job = self
            .online_schema_changes
            .submit_job(self.as_ref(), collection.to_owned(), kind, direction)
            .map_err(RedDBError::Query)?;
        let final_job = self.drive_online_schema_job_to_terminal(&job.job_id)?;
        finalize_sql_online_schema_result(sql, &final_job).map(Some)
    }

    fn forward_sql_online_ddl_to_leader(
        &self,
        sql: &str,
        incoming_hops: u8,
    ) -> RedDBResult<RuntimeQueryResult> {
        if incoming_hops >= 2 {
            return Err(RedDBError::Query(
                "online schema change DDL forwarding hop limit exceeded".to_owned(),
            ));
        }
        let leader_addr = self
            .control_leader_grpc_addr()
            .map_err(RedDBError::ReadOnly)?;
        let fwd_snap = self.capture_forwarded_identity_snapshot();
        let mut req = ClusterForwardRequest {
            sql: sql.to_owned(),
            params_json: Vec::new(),
            commit_policy: String::new(),
            hop: u32::from(incoming_hops.saturating_add(1)),
            collection: String::new(),
            expected_range_id: 0,
            expected_epoch: 0,
            local_only: false,
            ..Default::default()
        };
        fwd_snap.apply_to(&mut req);
        self.forwarded_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let timeout = Duration::from_secs(SQL_ONLINE_SCHEMA_TIMEOUT_SECS.saturating_add(5));
        let reply = self
            .block_on_cluster(
                self.supervisor
                    .send_forward_query_rpc(&leader_addr, req, timeout),
            )?
            .map_err(|err| {
                RedDBError::Query(format!(
                    "forwarding online schema change DDL to leader failed: {err}"
                ))
            })?;
        if !reply.ok {
            return Err(RedDBError::Query(if reply.error.is_empty() {
                "cluster leader rejected online schema change DDL".to_owned()
            } else {
                reply.error
            }));
        }
        decode_forward_reply_to_runtime_result(sql, reply)
    }

    fn drive_online_schema_job_to_terminal(&self, job_id: &str) -> RedDBResult<SchemaChangeJob> {
        let deadline = Instant::now() + Duration::from_secs(SQL_ONLINE_SCHEMA_TIMEOUT_SECS);
        loop {
            let outcome = self.online_schema_changes.step_once(self);
            if let Some(current) = self.online_schema_changes.get_job(job_id) {
                if current.is_terminal() {
                    return Ok(current);
                }
            }
            if Instant::now() >= deadline {
                return Err(RedDBError::Query(format!(
                    "online schema change job '{job_id}' timed out after {SQL_ONLINE_SCHEMA_TIMEOUT_SECS}s"
                )));
            }
            match outcome {
                StepOutcome::WaitingForLeaseBarrier { .. }
                | StepOutcome::RetryLater { .. }
                | StepOutcome::Idle => {
                    std::thread::sleep(Duration::from_millis(SQL_ONLINE_SCHEMA_RETRY_SLEEP_MS));
                }
                StepOutcome::NotLeaderOrNoLease => {
                    return Err(RedDBError::ReadOnly(
                        "lost cluster control leadership or lease during online schema change"
                            .to_owned(),
                    ));
                }
                StepOutcome::PhaseAdvanced { .. }
                | StepOutcome::BackfillProgressed { .. }
                | StepOutcome::RollbackInitiated { .. }
                | StepOutcome::JobCompleted { .. } => {}
            }
        }
    }
}

pub fn parse_sql_to_online_schema_change(
    raw_sql: &str,
) -> Result<(String, SchemaChangeKind, SchemaChangeDirection), String> {
    let trimmed = raw_sql.trim();
    if trimmed.is_empty() {
        return Err("SQL statement must not be empty".to_owned());
    }
    let expr = reddb_rql::modes::parse_multi(trimmed)
        .map_err(|err| format!("invalid schema change SQL: {err}"))?;
    let collection = match &expr {
        QueryExpr::CreateIndex(ci) => ci.table.clone(),
        QueryExpr::DropIndex(di) => di.table.clone(),
        QueryExpr::AlterTable(alter) => alter.name.clone(),
        _ => {
            return Err(
                "online schema change SQL must be CREATE INDEX, DROP INDEX, or ALTER TABLE ADD/DROP COLUMN"
                    .to_owned(),
            );
        }
    };
    if collection.trim().is_empty() || is_system_collection(&collection) {
        return Err(format!(
            "collection '{collection}' is not eligible for cluster online schema changes"
        ));
    }
    let (kind, direction) = classify_sql_online_schema_change(trimmed, &expr).ok_or_else(|| {
        "unsupported online schema change SQL (expected CREATE/DROP INDEX or single ADD/DROP COLUMN)"
            .to_owned()
    })?;
    Ok((collection, kind, direction))
}

pub(super) fn handle_inbound_schema_phase_sync_ddl(
    coord: &LiveClusterCoordinator,
    raw_sql: &str,
) -> Option<ClusterDdlSyncReply> {
    let phase_req = match decode_phase_sync_request(raw_sql) {
        Ok(Some(req)) => req,
        Ok(None) => return None,
        Err(err) => {
            return Some(ClusterDdlSyncReply {
                ok: false,
                error: err,
            });
        }
    };
    Some(match coord.apply_local_schema_change_phase(&phase_req) {
        Ok(_) => ClusterDdlSyncReply {
            ok: true,
            error: String::new(),
        },
        Err(err) => ClusterDdlSyncReply {
            ok: false,
            error: err,
        },
    })
}

pub(super) fn handle_inbound_schema_backfill_rpc(
    coord: &LiveClusterCoordinator,
    raw_sql: &str,
) -> Option<ClusterForwardReply> {
    let backfill_req = match decode_backfill_chunk_request(raw_sql) {
        Ok(Some(req)) => req,
        Ok(None) => return None,
        Err(err) => {
            return Some(ClusterForwardReply {
                error: err,
                ..Default::default()
            });
        }
    };
    let encoded_res = coord
        .execute_local_schema_backfill_chunk(&backfill_req)
        .and_then(|reply| encode_backfill_chunk_reply(&reply));
    Some(match encoded_res {
        Ok(encoded) => match encode_runtime_result_to_forward_reply(single_text_reply_result(
            "schema_backfill",
            SCHEMA_BACKFILL_REPLY_COLUMN,
            encoded,
        )) {
            Ok(reply) => reply,
            Err(err) => ClusterForwardReply {
                error: err.to_string(),
                ..Default::default()
            },
        },
        Err(err) => ClusterForwardReply {
            error: err,
            ..Default::default()
        },
    })
}

pub(super) fn handle_inbound_schema_admin_rpc(
    coord: &LiveClusterCoordinator,
    raw_sql: &str,
    peer_authenticated: bool,
) -> Option<ClusterForwardReply> {
    let admin_req = match decode_schema_change_admin_rpc(raw_sql) {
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
            error: "schema change admin RPC requires authenticated supervisor channel".to_owned(),
            ..Default::default()
        });
    }
    let reply_obj = execute_schema_admin_rpc(coord, admin_req);
    let encoded = match encode_schema_change_admin_reply(&reply_obj) {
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
            "schema_admin",
            SCHEMA_ADMIN_REPLY_COLUMN,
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

fn execute_schema_admin_rpc(
    coord: &LiveClusterCoordinator,
    rpc: SchemaChangeAdminRpc,
) -> SchemaChangeAdminRpcReply {
    match rpc {
        SchemaChangeAdminRpc::List => SchemaChangeAdminRpcReply::Ok {
            status: 200,
            payload: coord.list_online_schema_changes_json(),
        },
        SchemaChangeAdminRpc::StartAsync {
            collection,
            kind,
            direction,
        } => match coord.start_online_schema_change_async(collection, kind, direction) {
            Ok(payload) => SchemaChangeAdminRpcReply::Ok {
                status: 202,
                payload,
            },
            Err(message) => {
                let status = classify_start_error_status(&message);
                SchemaChangeAdminRpcReply::Err {
                    status,
                    code: "schema_change_start_failed".to_owned(),
                    message,
                    terminal_status: None,
                }
            }
        },
        SchemaChangeAdminRpc::Cancel { job_id } => match coord.cancel_online_schema_change(&job_id)
        {
            Ok(payload) => SchemaChangeAdminRpcReply::Ok {
                status: 200,
                payload,
            },
            Err(CancelJobError::NotFound(id)) => SchemaChangeAdminRpcReply::Err {
                status: 404,
                code: "schema_change_not_found".to_owned(),
                message: format!("schema change job '{id}' was not found"),
                terminal_status: None,
            },
            Err(CancelJobError::AlreadyTerminal { job_id: id, status }) => {
                SchemaChangeAdminRpcReply::Err {
                    status: 409,
                    code: "schema_change_already_terminal".to_owned(),
                    message: format!(
                        "schema change job '{id}' is already in terminal state '{status}'"
                    ),
                    terminal_status: Some(status),
                }
            }
            Err(CancelJobError::PersistenceFailed(message)) => {
                let status = if message.contains("not control leader")
                    || message.contains("lease")
                    || message.contains("unavailable")
                {
                    503
                } else if message.contains("cannot cancel") {
                    409
                } else {
                    500
                };
                SchemaChangeAdminRpcReply::Err {
                    status,
                    code: "schema_change_cancel_failed".to_owned(),
                    message,
                    terminal_status: None,
                }
            }
        },
    }
}

pub(crate) fn classify_start_error_status(message: &str) -> u16 {
    if message.contains("already has active schema change job") {
        409
    } else if message.contains("not control leader")
        || message.contains("lease")
        || message.contains("unavailable")
    {
        503
    } else {
        400
    }
}

pub(super) fn spawn_online_schema_change_loop_on(
    handle: &tokio::runtime::Handle,
    coord: std::sync::Weak<LiveClusterCoordinator>,
) -> tokio::task::JoinHandle<()> {
    handle.spawn(run_online_schema_change_loop(coord))
}

async fn run_online_schema_change_loop(coord: std::sync::Weak<LiveClusterCoordinator>) {
    loop {
        tokio::time::sleep(Duration::from_millis(ONLINE_SCHEMA_POLL_INTERVAL_MS)).await;
        let Some(live) = coord.upgrade() else {
            break;
        };
        if live.supervisor().is_stopped() {
            break;
        }
        if !live.supervisor().is_control_leader() || !live.supervisor().has_valid_cluster_lease() {
            continue;
        }
        if live.online_schema_changes.metrics_snapshot().active_jobs == 0 {
            continue;
        }
        let step_coord = Arc::clone(&live);
        let _ = tokio::task::spawn_blocking(move || {
            step_coord
                .online_schema_changes
                .step_once(step_coord.as_ref())
        })
        .await;
    }
}

fn classify_sql_online_schema_change(
    sql: &str,
    expr: &QueryExpr,
) -> Option<(SchemaChangeKind, SchemaChangeDirection)> {
    match expr {
        QueryExpr::CreateIndex(ci) if !ci.columns.is_empty() => {
            let predicate_sql = ci.predicate_sql.clone().or_else(|| {
                ci.predicate
                    .as_deref()
                    .and_then(|pred| render_predicate_expr_sql(pred).ok())
            });
            Some((
                SchemaChangeKind::CreateIndex {
                    index_name: ci.name.clone(),
                    columns: ci.columns.clone(),
                    method: ci.method.to_string().to_ascii_lowercase(),
                    unique: ci.unique,
                    predicate_sql,
                    raw_sql: sql.to_owned(),
                },
                SchemaChangeDirection::Add,
            ))
        }
        QueryExpr::DropIndex(di) if !di.name.trim().is_empty() => Some((
            SchemaChangeKind::DropIndex {
                index_name: di.name.clone(),
                raw_sql: sql.to_owned(),
            },
            SchemaChangeDirection::Drop,
        )),
        QueryExpr::AlterTable(alter) if alter.operations.len() == 1 => match &alter.operations[0] {
            AlterOperation::AddColumn(col)
                if col.generated.is_none()
                    && col.check.is_none()
                    && col.identity.is_none()
                    && !col.unique
                    && !col.primary_key
                    && col.masking.is_none()
                    && col.enum_variants.is_empty()
                    && !col.default_current_timestamp =>
            {
                Some((
                    SchemaChangeKind::AddColumn {
                        column_name: col.name.clone(),
                        data_type_sql: col.data_type.clone(),
                        nullable: !col.not_null,
                        default_sql: col.default.clone(),
                        raw_sql: sql.to_owned(),
                    },
                    SchemaChangeDirection::Add,
                ))
            }
            AlterOperation::DropColumn(col_name) => Some((
                SchemaChangeKind::DropColumn {
                    column_name: col_name.clone(),
                    raw_sql: sql.to_owned(),
                },
                SchemaChangeDirection::Drop,
            )),
            _ => None,
        },
        _ => None,
    }
}

fn prevalidate_sql_online_ddl(
    runtime: &RedDBRuntime,
    sql: &str,
    expr: &QueryExpr,
) -> RedDBResult<Option<RuntimeQueryResult>> {
    match expr {
        QueryExpr::CreateIndex(ci) => prevalidate_create_index(runtime, sql, ci),
        QueryExpr::DropIndex(di) => {
            if runtime.db().store().get_collection(&di.table).is_none() {
                if di.if_exists {
                    return Ok(Some(RuntimeQueryResult::ok_message(
                        sql.to_owned(),
                        &format!("table '{}' not found; DROP INDEX skipped", di.table),
                        "drop",
                    )));
                }
                return Err(RedDBError::NotFound(format!(
                    "table '{}' not found",
                    di.table
                )));
            }
            let exists = runtime
                .index_store_ref()
                .list_indices(&di.table)
                .iter()
                .any(|idx| idx.name == di.name);
            if !exists && di.if_exists {
                return Ok(Some(RuntimeQueryResult::ok_message(
                    sql.to_owned(),
                    &format!(
                        "index '{}' does not exist on '{}'; skipped",
                        di.name, di.table
                    ),
                    "drop",
                )));
            }
            Ok(None)
        }
        QueryExpr::AlterTable(alter) => {
            let db = runtime.db();
            let Some(manager) = db.store().get_collection(&alter.name) else {
                return Err(RedDBError::NotFound(format!(
                    "table '{}' not found",
                    alter.name
                )));
            };
            if let Some(AlterOperation::AddColumn(col)) = alter.operations.first() {
                if col.not_null && col.default.is_none() && manager.count() > 0 {
                    return Err(RedDBError::Query(format!(
                        "cannot add NOT NULL column '{}' without DEFAULT to non-empty table '{}'",
                        col.name, alter.name
                    )));
                }
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

fn prevalidate_create_index(
    runtime: &RedDBRuntime,
    sql: &str,
    ci: &CreateIndexQuery,
) -> RedDBResult<Option<RuntimeQueryResult>> {
    let db = runtime.db();
    if db.store().get_collection(&ci.table).is_none() {
        return Err(RedDBError::NotFound(format!(
            "table '{}' not found",
            ci.table
        )));
    }
    if let Some(existing) = runtime
        .index_store_ref()
        .list_indices(&ci.table)
        .into_iter()
        .find(|idx| idx.name == ci.name)
    {
        if ci.if_not_exists {
            return Ok(Some(RuntimeQueryResult::ok_message(
                sql.to_owned(),
                &format!(
                    "index '{}' already exists on '{}'; skipped",
                    ci.name, ci.table
                ),
                "create",
            )));
        }
        let automatic = existing.name == "idx_id" && !existing.unique;
        if !(automatic && existing.columns == ["id"] && ci.columns == existing.columns) {
            return Err(RedDBError::Query(format!(
                "index '{}' already exists on '{}'",
                ci.name, ci.table
            )));
        }
    }
    Ok(None)
}

fn finalize_sql_online_schema_result(
    sql: &str,
    job: &SchemaChangeJob,
) -> RedDBResult<RuntimeQueryResult> {
    match job.status {
        SchemaChangeJobStatus::Completed => {
            let (stmt_type, message) = match &job.kind {
                SchemaChangeKind::CreateIndex {
                    index_name,
                    columns,
                    ..
                } => (
                    "create",
                    format!(
                        "index '{index_name}' created online on '{}' ({}) [job={}]",
                        job.collection,
                        columns.join(", "),
                        job.job_id
                    ),
                ),
                SchemaChangeKind::DropIndex { index_name, .. } => (
                    "drop",
                    format!(
                        "index '{index_name}' dropped online from '{}' [job={}]",
                        job.collection, job.job_id
                    ),
                ),
                SchemaChangeKind::AddColumn { column_name, .. } => (
                    "alter",
                    format!(
                        "table '{}' altered online: column '{column_name}' added [job={}]",
                        job.collection, job.job_id
                    ),
                ),
                SchemaChangeKind::DropColumn { column_name, .. } => (
                    "alter",
                    format!(
                        "table '{}' altered online: column '{column_name}' dropped [job={}]",
                        job.collection, job.job_id
                    ),
                ),
            };
            Ok(RuntimeQueryResult::ok_message(
                sql.to_owned(),
                &message,
                stmt_type,
            ))
        }
        SchemaChangeJobStatus::Failed => {
            Err(RedDBError::Query(job.error.clone().unwrap_or_else(|| {
                format!("online schema change job '{}' failed", job.job_id)
            })))
        }
        SchemaChangeJobStatus::Cancelled => Err(RedDBError::Query(format!(
            "online schema change job '{}' was cancelled",
            job.job_id
        ))),
        SchemaChangeJobStatus::Pending
        | SchemaChangeJobStatus::Running
        | SchemaChangeJobStatus::Cancelling => Err(RedDBError::Internal(format!(
            "online schema change job '{}' did not reach a terminal state",
            job.job_id
        ))),
    }
}

fn parse_index_method_kind(method: &str) -> IndexMethodKind {
    match method.trim().to_ascii_lowercase().as_str() {
        "hash" => IndexMethodKind::Hash,
        "bitmap" => IndexMethodKind::Bitmap,
        "cron" => IndexMethodKind::Cron,
        "spatial" | "h3" => IndexMethodKind::default_spatial(),
        _ => IndexMethodKind::BTree,
    }
}

fn compile_optional_index_predicate(
    runtime: &RedDBRuntime,
    collection: &str,
    predicate_sql: Option<&str>,
) -> Result<Option<Arc<CompiledIndexPredicate>>, String> {
    let Some(sql_text) = predicate_sql.filter(|text| !text.trim().is_empty()) else {
        return Ok(None);
    };
    let contract = runtime.db().collection_contract_arc(collection);
    CompiledIndexPredicate::compile_from_sql(sql_text, collection, contract.as_deref())
        .map(|compiled| Some(Arc::new(compiled)))
        .map_err(|err| err.to_string())
}

#[allow(clippy::too_many_arguments)]
fn apply_local_create_index_phase(
    runtime: &RedDBRuntime,
    collection: &str,
    index_name: &str,
    columns: &[String],
    method: &str,
    unique: bool,
    predicate_sql: Option<&str>,
    target_state: SchemaElementState,
) -> Result<(), String> {
    let idx = runtime.index_store_ref();
    let topology_lock = idx.collection_topology_lock(collection);
    let _topology_guard = topology_lock.write();
    let method_kind = parse_index_method_kind(method);

    if target_state == SchemaElementState::Absent {
        if idx.drop_index(index_name, collection) {
            let _ = runtime.persist_runtime_index_drop(collection, index_name);
            runtime.invalidate_plan_cache();
            runtime.invalidate_result_cache_for_table(collection);
            runtime.schema_vocabulary_apply(DdlEvent::DropIndex {
                collection: collection.to_owned(),
                index: index_name.to_owned(),
            });
        }
        return Ok(());
    }

    let lifecycle = crate::server_ports::index_lifecycle_state_from_schema_element(target_state)
        .unwrap_or(IndexLifecycleState::Public);
    let prev_lifecycle = idx.index_lifecycle(collection, index_name);
    if prev_lifecycle.is_none() {
        let compiled_pred = compile_optional_index_predicate(runtime, collection, predicate_sql)?;
        idx.bind_uuid_columns(collection, &runtime.db());
        idx.create_index_with_predicate(
            index_name,
            collection,
            columns,
            method_kind,
            unique,
            compiled_pred.as_deref(),
            &[],
        )?;
        idx.register_with_lifecycle(
            RegisteredIndex {
                name: index_name.to_owned(),
                collection: collection.to_owned(),
                columns: columns.to_vec(),
                method: method_kind,
                unique,
                predicate: compiled_pred,
            },
            lifecycle,
        );
    } else {
        let _ = idx.set_index_lifecycle(collection, index_name, lifecycle);
    }
    if target_state == SchemaElementState::Public
        && prev_lifecycle != Some(IndexLifecycleState::Public)
    {
        if let Some(registered) = idx
            .list_indices(collection)
            .into_iter()
            .find(|item| item.name == index_name)
        {
            let _ = runtime.persist_runtime_index_descriptor(registered);
        }
        runtime.schema_vocabulary_apply(DdlEvent::CreateIndex {
            collection: collection.to_owned(),
            index: index_name.to_owned(),
            columns: columns.to_vec(),
        });
    }
    runtime.invalidate_plan_cache();
    runtime.invalidate_result_cache_for_table(collection);
    Ok(())
}

fn apply_local_drop_index_phase(
    runtime: &RedDBRuntime,
    collection: &str,
    index_name: &str,
    target_state: SchemaElementState,
) -> Result<(), String> {
    let idx = runtime.index_store_ref();
    let topology_lock = idx.collection_topology_lock(collection);
    let _topology_guard = topology_lock.write();
    match target_state {
        SchemaElementState::Absent => {
            if idx.drop_index(index_name, collection) {
                let _ = runtime.persist_runtime_index_drop(collection, index_name);
                runtime.schema_vocabulary_apply(DdlEvent::DropIndex {
                    collection: collection.to_owned(),
                    index: index_name.to_owned(),
                });
            }
        }
        other => {
            if let Some(lifecycle) =
                crate::server_ports::index_lifecycle_state_from_schema_element(other)
            {
                let _ = idx.set_index_lifecycle(collection, index_name, lifecycle);
            }
        }
    }
    runtime.invalidate_plan_cache();
    runtime.invalidate_result_cache_for_table(collection);
    Ok(())
}

fn escape_sql_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn collection_has_column(runtime: &RedDBRuntime, collection: &str, column_name: &str) -> bool {
    runtime
        .db()
        .collection_contract(collection)
        .is_some_and(|contract| {
            contract
                .declared_columns
                .iter()
                .any(|col| col.name.eq_ignore_ascii_case(column_name))
        })
}

fn collection_column_is_not_null(
    runtime: &RedDBRuntime,
    collection: &str,
    column_name: &str,
) -> bool {
    runtime
        .db()
        .collection_contract(collection)
        .is_some_and(|contract| {
            contract
                .declared_columns
                .iter()
                .any(|col| col.name.eq_ignore_ascii_case(column_name) && col.not_null)
        })
}

fn normalize_column_default_value(raw: &str) -> (String, bool) {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("CURRENT_TIMESTAMP") || trimmed.eq_ignore_ascii_case("NOW()") {
        return ("CURRENT_TIMESTAMP".to_owned(), true);
    }
    if let Some(inner) = trimmed
        .strip_prefix('\'')
        .and_then(|rest| rest.strip_suffix('\''))
    {
        return (inner.replace("''", "'"), false);
    }
    (trimmed.to_owned(), false)
}

fn ensure_local_column_added(
    runtime: &RedDBRuntime,
    collection: &str,
    column_name: &str,
    data_type_sql: &str,
    default_sql: Option<&str>,
) -> Result<(), String> {
    if collection_has_column(runtime, collection, column_name) {
        return Ok(());
    }
    let coll_q = escape_sql_ident(collection);
    let col_q = escape_sql_ident(column_name);
    let add_sql = format!("ALTER TABLE {coll_q} ADD COLUMN {col_q} {data_type_sql}");
    runtime
        .execute_query_with_params(&add_sql, &[])
        .map_err(|err| err.to_string())?;
    if let Some(def) = default_sql.filter(|val| !val.trim().is_empty()) {
        let (default, default_current_timestamp) = normalize_column_default_value(def);
        let alter_default = AlterTableQuery {
            name: collection.to_owned(),
            operations: vec![AlterOperation::SetColumnDefault {
                column: column_name.to_owned(),
                default,
                default_current_timestamp,
            }],
        };
        runtime
            .execute_alter_table("", &alter_default)
            .map_err(|err| err.to_string())?;
    }
    Ok(())
}

fn apply_local_add_column_phase(
    runtime: &RedDBRuntime,
    collection: &str,
    column_name: &str,
    data_type_sql: &str,
    nullable: bool,
    default_sql: Option<&str>,
    target_state: SchemaElementState,
) -> Result<(), String> {
    if runtime.db().store().get_collection(collection).is_none() {
        return Ok(());
    }
    let _guard = LocalExecGuard::enter();
    match target_state {
        SchemaElementState::DeleteOnly => Ok(()),
        SchemaElementState::WriteOnly | SchemaElementState::Backfill => {
            ensure_local_column_added(runtime, collection, column_name, data_type_sql, default_sql)
        }
        SchemaElementState::Public => {
            ensure_local_column_added(
                runtime,
                collection,
                column_name,
                data_type_sql,
                default_sql,
            )?;
            if !nullable && !collection_column_is_not_null(runtime, collection, column_name) {
                let alter_nn = AlterTableQuery {
                    name: collection.to_owned(),
                    operations: vec![AlterOperation::SetColumnNotNull {
                        column: column_name.to_owned(),
                        not_null: true,
                    }],
                };
                runtime
                    .execute_alter_table("", &alter_nn)
                    .map_err(|err| err.to_string())?;
            }
            Ok(())
        }
        SchemaElementState::Absent => {
            if collection_has_column(runtime, collection, column_name) {
                let alter_drop = AlterTableQuery {
                    name: collection.to_owned(),
                    operations: vec![AlterOperation::DropColumn(column_name.to_owned())],
                };
                runtime
                    .execute_alter_table("", &alter_drop)
                    .map_err(|err| err.to_string())?;
            }
            Ok(())
        }
    }
}

fn apply_local_drop_column_phase(
    runtime: &RedDBRuntime,
    collection: &str,
    column_name: &str,
    target_state: SchemaElementState,
) -> Result<(), String> {
    if target_state != SchemaElementState::Absent {
        return Ok(());
    }
    if runtime.db().store().get_collection(collection).is_none() {
        return Ok(());
    }
    if collection_has_column(runtime, collection, column_name) {
        let alter_drop = AlterTableQuery {
            name: collection.to_owned(),
            operations: vec![AlterOperation::DropColumn(column_name.to_owned())],
        };
        let _guard = LocalExecGuard::enter();
        runtime
            .execute_alter_table("", &alter_drop)
            .map_err(|err| err.to_string())?;
    }
    Ok(())
}

fn extract_entity_fields_for_index(entity: &UnifiedEntity) -> Vec<(String, Value)> {
    match &entity.data {
        EntityData::Row(row) => row
            .iter_fields()
            .map(|(k, v)| (k.to_owned(), v.clone()))
            .collect(),
        EntityData::Node(node) => node
            .properties
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        EntityData::TimeSeries(ts) => ts
            .fields
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        _ => Vec::new(),
    }
}

#[allow(clippy::too_many_arguments)]
fn backfill_index_chunk(
    runtime: &RedDBRuntime,
    collection: &str,
    index_name: &str,
    range_id: u64,
    owner_epoch: u64,
    last_entity_id: u64,
    rows_scanned: u64,
    done: bool,
    chunk: &[UnifiedEntity],
) -> Result<SchemaChangeBackfillChunkReply, String> {
    let idx = runtime.index_store_ref();
    let mut rows_backfilled = 0u64;
    for entity in chunk {
        let fields = extract_entity_fields_for_index(entity);
        match idx.backfill_index_entity_values(collection, index_name, entity.id, &fields) {
            Ok(inserted) => {
                if inserted {
                    rows_backfilled = rows_backfilled.saturating_add(1);
                }
            }
            Err(err @ IndexBackfillError::DuplicateUniqueKey { .. }) => {
                return Ok(SchemaChangeBackfillChunkReply {
                    range_id,
                    owner_epoch,
                    last_entity_id: entity.id.raw(),
                    rows_scanned,
                    rows_backfilled,
                    done: false,
                    unique_violation: Some(err.to_string()),
                });
            }
            Err(err) => return Err(err.to_string()),
        }
    }
    Ok(SchemaChangeBackfillChunkReply {
        range_id,
        owner_epoch,
        last_entity_id,
        rows_scanned,
        rows_backfilled,
        done,
        unique_violation: None,
    })
}

fn backfill_column_default_chunk(
    runtime: &RedDBRuntime,
    collection: &str,
    column_name: &str,
    chunk: Vec<UnifiedEntity>,
) -> Result<u64, String> {
    if chunk.is_empty() {
        return Ok(0);
    }
    let db = runtime.db();
    let Some(contract) = db.collection_contract(collection) else {
        return Ok(0);
    };
    let now_i64 = i64::try_from(now_epoch_ms()).unwrap_or(i64::MAX);
    let defaults = reddb_engine::catalog::enforcement::sql_added_column_defaults(
        &contract,
        &[column_name],
        now_i64,
    )
    .map_err(|err| err.to_string())?;
    let Some((_, default_val)) = defaults.into_iter().next() else {
        return Ok(0);
    };

    let store = db.store();
    let mut publication = RowPublication::default();
    let mut backfilled = 0u64;
    for mut entity in chunk {
        let EntityData::Row(ref mut row) = entity.data else {
            continue;
        };
        let already_present = row
            .iter_fields()
            .any(|(k, _)| k.eq_ignore_ascii_case(column_name));
        if already_present {
            continue;
        }
        let mut fields: HashMap<String, Value> = row
            .iter_fields()
            .map(|(k, v)| (k.to_owned(), v.clone()))
            .collect();
        fields.insert(column_name.to_owned(), default_val.clone());
        row.columns.clear();
        row.schema = None;
        row.named = Some(Box::new(fields));
        entity.field_bloom =
            reddb_engine::storage::entity::compute_entity_field_bloom(&entity.data);
        let metadata = store
            .try_get_metadata(collection, entity.id, usize::MAX)
            .map_err(|err| err.to_string())?;
        publication
            .replacements
            .push((collection.to_owned(), entity, metadata));
        backfilled = backfilled.saturating_add(1);
    }
    if !publication.replacements.is_empty() {
        store
            .publish_rows(publication)
            .map_err(|err| err.to_string())?;
        runtime.invalidate_result_cache_for_table(collection);
    }
    Ok(backfilled)
}
