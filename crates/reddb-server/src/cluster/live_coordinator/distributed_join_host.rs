#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use reddb_grpc_proto::supervisor::{ClusterForwardReply, ClusterForwardRequest};
use reddb_rql::ast::JoinQuery;
use reddb_rql::modes::QueryMode;
use reddb_types::Value;

use super::distributed_agg::record_get_ci;
use super::query_classify::{
    decode_forward_reply_to_runtime_result, encode_runtime_result_to_forward_reply, forward_error,
    scatter_shard_field,
};
use super::{
    node_id_from_identity, LegRangeCut, LiveClusterCoordinator, LocalExecGuard,
    CLUSTER_RPC_TIMEOUT_MS, SCATTER_UNAVAILABLE,
};
use crate::api::{RedDBError, RedDBResult};
use crate::cluster::distributed_join::{
    decode_join_fragment_reply, decode_join_fragment_rpc, encode_join_fragment_reply,
    encode_join_fragment_rpc, execute_multiway_distributed_join, handle_local_join_fragment,
    plan_multiway_distributed_join, BoxJoinFuture, DistributedJoinConfig,
    DistributedJoinFragmentReply, DistributedJoinFragmentRequest, DistributedJoinHost,
    JoinRangeTarget, LocalRangeScanner, WireJoinValue, WireRow, WireRowBatch,
};
use crate::cluster::ownership::{CollectionId, RangeId, RangeOwnership};
use crate::runtime::RuntimeQueryResult;
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};

pub(super) const DIST_JOIN_REPLY_COLUMN: &str = "dist_join_reply";
const DEFAULT_ESTIMATED_BYTES_PER_ROW: u64 = 256;
const DIST_JOIN_RPC_TIMEOUT_FLOOR_MS: u64 = 30_000;

const _: () = assert!(DEFAULT_ESTIMATED_BYTES_PER_ROW > 0);
const _: () = assert!(DIST_JOIN_RPC_TIMEOUT_FLOOR_MS >= CLUSTER_RPC_TIMEOUT_MS);

impl DistributedJoinHost for LiveClusterCoordinator {
    fn table_ranges(&self, collection: &str) -> Vec<JoinRangeTarget> {
        let Ok(coll_id) = CollectionId::new(collection) else {
            return Vec::new();
        };
        let shard_column = self.shard_column_for(collection);
        let range_sizes = self.placement_telemetry.range_size_bytes_snapshot();
        let peers = self.peers.read().clone();
        let ranges: Vec<RangeOwnership> =
            self.catalog.read().ranges_for(&coll_id).cloned().collect();

        let mut targets = Vec::with_capacity(ranges.len());
        for range in ranges {
            let range_id = range.range_id().value();
            let owner_id = node_id_from_identity(range.owner());
            let owner_grpc_addr = peers
                .get(&owner_id)
                .map(|peer| peer.grpc_addr.clone())
                .unwrap_or_else(|| {
                    if owner_id == self.config.node_id {
                        self.config.grpc_advertise_addr.clone()
                    } else {
                        String::new()
                    }
                });
            let cut = LegRangeCut::from_range(&range);
            let logical_partition_id = range
                .logical_partition_id()
                .map(ToOwned::to_owned)
                .or_else(|| self.logical_partition_id_for_range(&coll_id, range_id));
            let estimated_bytes = range_sizes
                .get(&(collection.to_owned(), range_id.to_string()))
                .copied();
            let estimated_rows =
                estimated_bytes.map(|bytes| bytes / DEFAULT_ESTIMATED_BYTES_PER_ROW);
            targets.push(JoinRangeTarget {
                range_id,
                owner_id,
                owner_grpc_addr,
                ownership_epoch: range.epoch().value(),
                shard_column: Some(shard_column.clone()),
                shard_key_mode: range.shard_key_mode(),
                slot_start: cut.slot_start,
                slot_end: cut.slot_end,
                lower_bound: range.bounds().lower().clone(),
                upper_bound: range.bounds().upper().clone(),
                logical_partition_id,
                estimated_rows,
                estimated_bytes,
            });
        }
        targets.sort_by_key(|target| target.range_id);
        targets
    }

    fn live_data_nodes(&self) -> Vec<(String, String)> {
        let is_leader = self.supervisor.is_control_leader();
        let seen = if is_leader {
            let max_age = Duration::from_millis(self.config.failover_unreachable_ms.max(1_000));
            Some(self.supervisor.recently_seen_peers(max_age))
        } else {
            None
        };
        let mut nodes: Vec<(String, String)> = Vec::new();
        let mut local_is_witness = false;
        let mut saw_local = false;
        {
            let peers = self.peers.read();
            for peer in peers.values() {
                if peer.node_id == self.config.node_id {
                    saw_local = true;
                    local_is_witness = peer.is_witness;
                }
                if peer.is_witness {
                    continue;
                }
                let is_local = peer.node_id == self.config.node_id;
                let reachable =
                    is_local || seen.as_ref().is_none_or(|set| set.contains(&peer.node_id));
                if !reachable {
                    continue;
                }
                let addr = if peer.grpc_addr.is_empty() && is_local {
                    self.config.grpc_advertise_addr.clone()
                } else {
                    peer.grpc_addr.clone()
                };
                nodes.push((peer.node_id.clone(), addr));
            }
        }
        if !saw_local && !local_is_witness {
            nodes.push((
                self.config.node_id.clone(),
                self.config.grpc_advertise_addr.clone(),
            ));
        }
        nodes.sort_by(|left, right| left.0.cmp(&right.0));
        nodes.dedup_by(|left, right| left.0 == right.0);
        nodes
    }

    fn local_node_id(&self) -> &str {
        &self.config.node_id
    }

    fn execute_fragment<'a>(
        &'a self,
        target_node_id: &'a str,
        req: DistributedJoinFragmentRequest,
    ) -> BoxJoinFuture<'a, RedDBResult<DistributedJoinFragmentReply>> {
        Box::pin(async move {
            if target_node_id == self.config.node_id {
                return handle_local_join_fragment(self, req);
            }
            self.dispatch_remote_join_fragment(target_node_id, req)
                .await
        })
    }
}

impl LocalRangeScanner for LiveClusterCoordinator {
    fn scan_local_range(
        &self,
        table: &str,
        range_id: u64,
        ownership_epoch: u64,
        required_columns: Option<&[String]>,
    ) -> RedDBResult<WireRowBatch> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(table)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        self.verify_local_range_owner_epoch(&coll_id, range_id, ownership_epoch)?;
        self.require_complete_range(table, RangeId::new(range_id))?;

        let runtime = self.runtime_ref()?;
        let generation = self.collection_read_generation(table);
        let shard_col = self.shard_column_for(table);
        let time_bucket_ns = self.time_bucket_ns_for(table);
        let escaped = table.replace('"', "\"\"");
        let scan_sql = format!("SELECT * FROM \"{escaped}\"");
        let mut raw = {
            let _guard = LocalExecGuard::enter();
            runtime.execute_query_with_params(&scan_sql, &[])?
        };
        let allowed = BTreeSet::from([range_id]);
        self.filter_result_to_range_ids(
            &mut raw,
            &coll_id,
            &shard_col,
            scatter_shard_field(&shard_col),
            time_bucket_ns,
            &allowed,
        )?;
        self.check_read_generation(table, generation)?;
        self.verify_local_range_owner_epoch(&coll_id, range_id, ownership_epoch)?;

        let declared_columns: Vec<String> = runtime
            .db()
            .collection_contract_arc(table)
            .map(|contract| {
                contract
                    .declared_columns
                    .iter()
                    .map(|col| col.name.clone())
                    .collect()
            })
            .unwrap_or_default();
        Ok(build_wire_batch_from_result(
            &raw.result,
            &declared_columns,
            required_columns,
        ))
    }
}

impl LiveClusterCoordinator {
    fn verify_local_range_owner_epoch(
        &self,
        coll_id: &CollectionId,
        range_id: u64,
        ownership_epoch: u64,
    ) -> RedDBResult<()> {
        let range = self
            .catalog
            .read()
            .range(coll_id, RangeId::new(range_id))
            .cloned()
            .ok_or_else(|| {
                RedDBError::Query(format!(
                    "{SCATTER_UNAVAILABLE}: range {range_id} not found for '{}'",
                    coll_id.as_str()
                ))
            })?;
        if range.owner() != &self.local_identity {
            return Err(RedDBError::Query(format!(
                "{SCATTER_UNAVAILABLE}: node '{}' does not own {}/{range_id} (owner is '{}')",
                self.config.node_id,
                coll_id.as_str(),
                node_id_from_identity(range.owner())
            )));
        }
        if range.epoch().value() != ownership_epoch {
            return Err(RedDBError::Query(format!(
                "{SCATTER_UNAVAILABLE}: ownership epoch mismatch for {}/{range_id}: expected {ownership_epoch}, local {}",
                coll_id.as_str(),
                range.epoch().value()
            )));
        }
        Ok(())
    }

    async fn dispatch_remote_join_fragment(
        &self,
        target_node_id: &str,
        req: DistributedJoinFragmentRequest,
    ) -> RedDBResult<DistributedJoinFragmentReply> {
        let peer = self.peer_info(target_node_id).ok_or_else(|| {
            RedDBError::Query(format!(
                "distributed join target node '{target_node_id}' is unknown"
            ))
        })?;
        if peer.grpc_addr.trim().is_empty() {
            return Err(RedDBError::Query(format!(
                "distributed join target node '{target_node_id}' has no gRPC endpoint"
            )));
        }
        let encoded_sql = encode_join_fragment_rpc(&req)?;
        let fwd_snap = self.capture_forwarded_identity_snapshot();
        let mut rpc_req = ClusterForwardRequest {
            sql: encoded_sql,
            params_json: Vec::new(),
            commit_policy: String::new(),
            hop: 1,
            collection: String::new(),
            expected_range_id: 0,
            expected_epoch: 0,
            local_only: true,
            read_only: true,
            ..Default::default()
        };
        fwd_snap.apply_to(&mut rpc_req);
        rpc_req.read_only = true;
        rpc_req.read_preference.clear();
        rpc_req.max_lag_ms = 0;

        self.forwarded_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let timeout =
            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS.max(DIST_JOIN_RPC_TIMEOUT_FLOOR_MS));
        let reply = self
            .supervisor
            .send_forward_query_rpc(&peer.grpc_addr, rpc_req, timeout)
            .await
            .map_err(|err| {
                RedDBError::Query(format!(
                    "distributed join fragment RPC to '{target_node_id}' failed: {err}"
                ))
            })?;
        if !reply.ok {
            return Err(RedDBError::Query(if reply.error.is_empty() {
                format!("distributed join fragment rejected by '{target_node_id}'")
            } else {
                reply.error
            }));
        }
        let runtime_res = decode_forward_reply_to_runtime_result("dist_join_fragment", reply)?;
        let encoded_reply = extract_single_text_reply(&runtime_res, DIST_JOIN_REPLY_COLUMN)?;
        decode_join_fragment_reply(&encoded_reply)
    }

    pub(super) fn has_any_clustered_table(&self, tables: &[String]) -> bool {
        let catalog = self.catalog.read();
        tables.iter().any(|table| {
            CollectionId::new(table)
                .ok()
                .is_some_and(|coll_id| catalog.ranges_for(&coll_id).next().is_some())
        })
    }
}

struct LiveJoinHostAdapter {
    coord: Arc<LiveClusterCoordinator>,
    caller_context: crate::runtime::execution_context::SnapshotBundle,
}

impl DistributedJoinHost for LiveJoinHostAdapter {
    fn table_ranges(&self, collection: &str) -> Vec<JoinRangeTarget> {
        self.coord.table_ranges(collection)
    }

    fn live_data_nodes(&self) -> Vec<(String, String)> {
        self.coord.live_data_nodes()
    }

    fn local_node_id(&self) -> &str {
        self.coord.local_node_id()
    }

    fn execute_fragment<'a>(
        &'a self,
        target_node_id: &'a str,
        req: DistributedJoinFragmentRequest,
    ) -> BoxJoinFuture<'a, RedDBResult<DistributedJoinFragmentReply>> {
        Box::pin(async move {
            if target_node_id == self.coord.config.node_id {
                let coord = Arc::clone(&self.coord);
                let caller = self.caller_context.clone();
                return tokio::task::spawn_blocking(move || {
                    crate::runtime::execution_context::with_snapshot_bundle(&caller, || {
                        handle_local_join_fragment(coord.as_ref(), req)
                    })
                })
                .await
                .map_err(|err| {
                    RedDBError::Internal(format!(
                        "local distributed join fragment task panicked: {err}"
                    ))
                })?;
            }
            self.coord
                .dispatch_remote_join_fragment(target_node_id, req)
                .await
        })
    }
}

pub(super) fn execute_cluster_distributed_join(
    coord: &Arc<LiveClusterCoordinator>,
    sql: &str,
    query: &JoinQuery,
    tables: &[String],
) -> RedDBResult<Option<RuntimeQueryResult>> {
    if !coord.has_any_clustered_table(tables) {
        return Ok(None);
    }
    let config = DistributedJoinConfig::default();
    let host = LiveJoinHostAdapter {
        coord: Arc::clone(coord),
        caller_context: crate::runtime::execution_context::snapshot_bundle(),
    };
    let plan = match plan_multiway_distributed_join(&host, query, config) {
        Ok(plan) => plan,
        Err(plan_err) => {
            if matches!(plan_err, RedDBError::InvalidOperation(_))
                && coord.check_every_row_is_here(tables).is_ok()
            {
                return Ok(None);
            }
            coord
                .distributed_join_metrics
                .total
                .fetch_add(1, Ordering::Relaxed);
            coord
                .distributed_join_metrics
                .errors_total
                .fetch_add(1, Ordering::Relaxed);
            return Err(plan_err);
        }
    };
    let unified = coord.block_on_cluster(execute_multiway_distributed_join(
        &host,
        &plan,
        config,
        coord.distributed_join_metrics.as_ref(),
    ))??;
    Ok(Some(RuntimeQueryResult {
        query: sql.to_owned(),
        mode: QueryMode::Sql,
        statement: "join",
        engine: "cluster-distributed-join",
        result: unified,
        affected_rows: 0,
        statement_type: "select",
        bookmark: None,
        notice: None,
    }))
}

pub(super) fn handle_inbound_join_fragment_rpc(
    coord: &LiveClusterCoordinator,
    raw_sql: &str,
) -> Option<ClusterForwardReply> {
    let request = match decode_join_fragment_rpc(raw_sql) {
        Ok(Some(req)) => req,
        Ok(None) => return None,
        Err(err) => {
            return Some(ClusterForwardReply {
                error: forward_error(&err),
                ..Default::default()
            });
        }
    };
    let result = handle_local_join_fragment(coord, request)
        .and_then(|reply| encode_join_fragment_reply(&reply))
        .and_then(|encoded| {
            encode_runtime_result_to_forward_reply(single_text_reply_result(
                "dist_join_fragment",
                DIST_JOIN_REPLY_COLUMN,
                encoded,
            ))
        });
    Some(match result {
        Ok(reply) => reply,
        Err(err) => ClusterForwardReply {
            error: forward_error(&err),
            ..Default::default()
        },
    })
}

pub(super) fn single_text_reply_result(
    query_label: &str,
    column_name: &str,
    payload: String,
) -> RuntimeQueryResult {
    let mut unified = UnifiedResult::with_columns(vec![column_name.to_owned()]);
    let mut record = UnifiedRecord::new();
    record.set(column_name, Value::text(payload));
    unified.push(record);
    RuntimeQueryResult {
        query: query_label.to_owned(),
        mode: QueryMode::Sql,
        statement: "select",
        engine: "cluster-internal",
        result: unified,
        affected_rows: 0,
        statement_type: "select",
        bookmark: None,
        notice: None,
    }
}

pub(super) fn extract_single_text_reply(
    result: &RuntimeQueryResult,
    column_name: &str,
) -> RedDBResult<String> {
    let row = result.result.records.first().ok_or_else(|| {
        RedDBError::Query(format!(
            "missing '{column_name}' row in internal cluster RPC reply"
        ))
    })?;
    match row.get(column_name) {
        Some(Value::Text(text)) => Ok(text.to_string()),
        _ => Err(RedDBError::Query(format!(
            "malformed '{column_name}' text payload in internal cluster RPC reply"
        ))),
    }
}

fn build_wire_batch_from_result(
    result: &UnifiedResult,
    declared_columns: &[String],
    required_columns: Option<&[String]>,
) -> WireRowBatch {
    let available: Vec<String> = if !result.columns.is_empty() {
        result.columns.clone()
    } else if !declared_columns.is_empty() {
        declared_columns.to_vec()
    } else if let Some(first) = result.records.first() {
        first
            .iter_fields()
            .map(|(k, _)| k.as_ref().to_owned())
            .collect()
    } else {
        Vec::new()
    };

    match required_columns {
        Some(req) => {
            let mut out_cols = Vec::with_capacity(req.len());
            let mut lookup_cols = Vec::with_capacity(req.len());
            for req_col in req {
                let actual = available
                    .iter()
                    .find(|col| col.as_str() == req_col.as_str())
                    .or_else(|| {
                        available
                            .iter()
                            .find(|col| col.eq_ignore_ascii_case(req_col))
                    })
                    .map_or(req_col.as_str(), String::as_str);
                out_cols.push(req_col.clone());
                lookup_cols.push(actual.to_owned());
            }
            let mut wire_rows = Vec::with_capacity(result.records.len());
            for rec in &result.records {
                let values = lookup_cols
                    .iter()
                    .map(|col| {
                        rec.get(col)
                            .or_else(|| record_get_ci(rec, col))
                            .map_or(WireJoinValue::Null, WireJoinValue::from_value)
                    })
                    .collect();
                wire_rows.push(WireRow { values });
            }
            WireRowBatch::new(out_cols, wire_rows)
        }
        None => WireRowBatch::from_records(available, &result.records),
    }
}
