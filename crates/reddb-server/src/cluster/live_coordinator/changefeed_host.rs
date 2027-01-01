#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use reddb_engine::hlc::HlcTimestamp;
use reddb_file::DurableControlPlaneKind;
use reddb_grpc_proto::supervisor::{ClusterForwardReply, ClusterForwardRequest};
use reddb_types::Value;

use super::distributed_join_host::{extract_single_text_reply, single_text_reply_result};
use super::query_classify::{
    decode_forward_reply_to_runtime_result, encode_runtime_result_to_forward_reply,
    extract_entity_shard_key_for_collection,
};
use super::{
    node_id_from_identity, now_epoch_ms, ClusterCatalogEvent, LiveClusterCoordinator,
    CATALOG_SYNC_WAIT_MS, CLUSTER_RPC_TIMEOUT_MS,
};
use crate::cluster::changefeed::{
    changefeed_to_hlc, decode_changefeed_admin_reply, decode_changefeed_admin_rpc,
    decode_changefeed_scan_reply, decode_changefeed_scan_request, encode_changefeed_admin_reply,
    encode_changefeed_admin_rpc, encode_changefeed_scan_reply, encode_changefeed_scan_request,
    hlc_to_changefeed, ChangefeedAdminRpc, ChangefeedAdminRpcReply, ChangefeedCatalogEvent,
    ChangefeedControlError, ChangefeedEventKind, ChangefeedHlc, ChangefeedScanRangeReply,
    ChangefeedScanRangeRequest, ChangefeedScannedChange, ChangefeedSpec, ClusterChangefeedHost,
    CHANGEFEED_ADMIN_REPLY_COLUMN, CHANGEFEED_SCAN_REPLY_COLUMN, DEFAULT_POLL_EVENTS_LIMIT,
};
use crate::cluster::ownership::{CollectionId, RangeId};
use crate::cluster::protocol_version::ClusterCapability;
use crate::storage::{EntityData, UnifiedEntity};

const CHANGEFEED_POLL_INTERVAL_MS: u64 = 250;
const CHANGEFEED_RPC_TIMEOUT_FLOOR_MS: u64 = 15_000;

const _: () = assert!(CHANGEFEED_POLL_INTERVAL_MS >= 25);
const _: () = assert!(CHANGEFEED_RPC_TIMEOUT_FLOOR_MS >= CLUSTER_RPC_TIMEOUT_MS);

#[derive(Default)]
struct PairedMutation<'a> {
    deleted: Option<&'a UnifiedEntity>,
    created: Option<&'a UnifiedEntity>,
}

fn predecessor_hlc(hlc: ChangefeedHlc) -> ChangefeedHlc {
    if let Some(prev_logical) = hlc.logical.checked_sub(1) {
        ChangefeedHlc::from_parts(hlc.physical_ms, prev_logical)
    } else if let Some(prev_ms) = hlc.physical_ms.checked_sub(1) {
        ChangefeedHlc::from_parts(prev_ms, u32::MAX)
    } else {
        ChangefeedHlc::ZERO
    }
}

fn event_in_window(
    event_hlc: ChangefeedHlc,
    entity_id: u64,
    after_hlc: ChangefeedHlc,
    after_entity_id: u64,
    up_to_hlc: ChangefeedHlc,
) -> bool {
    if event_hlc.is_zero() || event_hlc > up_to_hlc {
        return false;
    }
    event_hlc > after_hlc || (event_hlc == after_hlc && entity_id > after_entity_id)
}

fn value_to_serde_json(val: &Value) -> serde_json::Value {
    match val {
        Value::Null => serde_json::Value::Null,
        Value::Boolean(b) => serde_json::Value::Bool(*b),
        Value::Integer(n) => serde_json::Value::Number((*n).into()),
        Value::UnsignedInteger(n) => serde_json::Value::Number((*n).into()),
        Value::Float(f) => serde_json::Number::from_f64(*f)
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        Value::Text(s) => serde_json::Value::String(s.to_string()),
        other => crate::json::to_string(&other.to_json())
            .ok()
            .and_then(|rendered| serde_json::from_str(&rendered).ok())
            .unwrap_or(serde_json::Value::Null),
    }
}

fn entity_to_changefeed_json(entity: &UnifiedEntity) -> serde_json::Value {
    match &entity.data {
        EntityData::Row(row) => {
            let mut map = serde_json::Map::new();
            for (name, val) in row.iter_fields() {
                map.insert(name.to_owned(), value_to_serde_json(val));
            }
            if map.is_empty() && !row.columns.is_empty() {
                for (idx, val) in row.columns.iter().enumerate() {
                    map.insert(format!("col_{idx}"), value_to_serde_json(val));
                }
            }
            serde_json::Value::Object(map)
        }
        EntityData::Node(node) => {
            let map = node
                .properties
                .iter()
                .map(|(k, v)| (k.clone(), value_to_serde_json(v)))
                .collect();
            serde_json::Value::Object(map)
        }
        EntityData::Edge(edge) => {
            let mut map: serde_json::Map<String, serde_json::Value> = edge
                .properties
                .iter()
                .map(|(k, v)| (k.clone(), value_to_serde_json(v)))
                .collect();
            if let Some(weight_num) = serde_json::Number::from_f64(f64::from(edge.weight)) {
                map.entry("_weight".to_owned())
                    .or_insert(serde_json::Value::Number(weight_num));
            }
            serde_json::Value::Object(map)
        }
        EntityData::Vector(vec) => serde_json::json!({
            "dimensions": vec.dense.len(),
            "content": vec.content,
        }),
        EntityData::TimeSeries(ts) => {
            let fields: serde_json::Map<String, serde_json::Value> = ts
                .fields
                .iter()
                .map(|(k, v)| (k.clone(), value_to_serde_json(v)))
                .collect();
            serde_json::json!({
                "metric": ts.metric,
                "timestamp_ns": ts.timestamp_ns,
                "value": ts.value,
                "tags": ts.tags,
                "fields": fields,
            })
        }
        EntityData::QueueMessage(msg) => serde_json::json!({
            "payload": value_to_serde_json(&msg.payload),
            "priority": msg.priority,
            "enqueued_at_ns": msg.enqueued_at_ns,
            "attempts": msg.attempts,
            "acked": msg.acked,
        }),
    }
}

fn extract_changefeed_key(entity: &UnifiedEntity, shard_col: &str) -> Option<String> {
    if let EntityData::Row(row) = &entity.data {
        if let Some(val) = row.get_field(shard_col) {
            return Some(val.display_string());
        }
    }
    Some(entity.logical_id().raw().to_string())
}

impl ClusterChangefeedHost for LiveClusterCoordinator {
    fn is_control_leader(&self) -> bool {
        self.supervisor.is_control_leader()
    }

    fn has_valid_cluster_lease(&self) -> bool {
        self.supervisor.has_valid_cluster_lease()
    }

    fn now_ms(&self) -> u64 {
        now_epoch_ms()
    }

    fn current_cluster_hlc(&self) -> ChangefeedHlc {
        let mut local_write = HlcTimestamp::MIN;
        if let Ok(rt) = self.runtime_ref() {
            local_write = rt.db().store().current_write_hlc();
            if !local_write.is_zero() {
                let _ = self.hlc.observe(local_write);
            }
        }
        let ts = self
            .hlc
            .now()
            .unwrap_or_else(|_| HlcTimestamp::new(now_epoch_ms(), 0).max(local_write));
        hlc_to_changefeed(ts)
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

    fn persist_event(&self, event: ChangefeedCatalogEvent) -> Result<(), String> {
        let catalog_event = ClusterCatalogEvent::Changefeed { event };
        let payload = serde_json::to_vec(&catalog_event)
            .map_err(|err| format!("serialize changefeed catalog event: {err}"))?;
        let reply = self
            .block_on_cluster(
                self.supervisor
                    .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload),
            )
            .map_err(|err| err.to_string())?
            .map_err(|err| format!("propose changefeed catalog event: {err}"))?;
        if !reply.committed {
            return Err(format!(
                "changefeed catalog event not committed by supervisor quorum: {}",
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

    fn scan_range_changes(
        &self,
        owner_id: &str,
        req: &ChangefeedScanRangeRequest,
    ) -> Result<ChangefeedScanRangeReply, String> {
        if owner_id == self.config.node_id {
            return self.execute_local_changefeed_scan(req);
        }
        let peer = self
            .peer_info(owner_id)
            .ok_or_else(|| format!("unknown range owner '{owner_id}' for changefeed scan"))?;
        if peer.grpc_addr.trim().is_empty() {
            return Err(format!(
                "range owner '{owner_id}' has no gRPC address for changefeed scan"
            ));
        }
        let encoded = encode_changefeed_scan_request(req)?;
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
            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS.max(CHANGEFEED_RPC_TIMEOUT_FLOOR_MS));
        let reply = self
            .block_on_cluster(self.supervisor.send_forward_query_rpc(
                &peer.grpc_addr,
                rpc_req,
                timeout,
            ))
            .map_err(|err| err.to_string())?
            .map_err(|err| format!("changefeed scan RPC to '{owner_id}' failed: {err}"))?;
        if !reply.ok {
            return Err(if reply.error.is_empty() {
                format!("range owner '{owner_id}' rejected changefeed scan")
            } else {
                reply.error
            });
        }
        let runtime_res = decode_forward_reply_to_runtime_result("changefeed_scan", reply)
            .map_err(|err| err.to_string())?;
        let encoded_reply = extract_single_text_reply(&runtime_res, CHANGEFEED_SCAN_REPLY_COLUMN)
            .map_err(|err| err.to_string())?;
        decode_changefeed_scan_reply(&encoded_reply)
    }
}

impl LiveClusterCoordinator {
    pub fn list_changefeeds_json(&self) -> serde_json::Value {
        self.sync_from_supervisor_log();
        self.changefeeds.list_jobs_json()
    }

    pub fn create_changefeed(&self, spec: ChangefeedSpec) -> Result<serde_json::Value, String> {
        self.create_changefeed_with_options(spec, false)
    }

    pub fn create_changefeed_with_options(
        &self,
        mut spec: ChangefeedSpec,
        start_from_now: bool,
    ) -> Result<serde_json::Value, String> {
        self.sync_from_supervisor_log();
        self.protocol_state
            .read()
            .require_capability(ClusterCapability::ClusterChangefeed)
            .map_err(|err| err.to_string())?;
        if start_from_now && spec.start_hlc.is_zero() {
            spec.start_hlc = self.current_cluster_hlc();
        }
        if !self.supervisor.is_control_leader() {
            return match self
                .forward_changefeed_admin_to_leader(&ChangefeedAdminRpc::Create { spec })?
            {
                ChangefeedAdminRpcReply::Ok { payload, .. } => Ok(payload),
                ChangefeedAdminRpcReply::Err { message, .. } => Err(message),
            };
        }
        let job = self.changefeeds.create_job(self, spec)?;
        Ok(serde_json::json!({
            "ok": true,
            "job_id": job.job_id,
            "job": job.redacted_for_display(),
        }))
    }

    pub fn poll_changefeed_events_json(
        &self,
        job_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<serde_json::Value, ChangefeedControlError> {
        self.sync_from_supervisor_log();
        let clamped_limit = if limit == 0 {
            DEFAULT_POLL_EVENTS_LIMIT
        } else {
            limit
        };
        if !self.supervisor.is_control_leader() {
            let reply = self
                .forward_changefeed_admin_to_leader(&ChangefeedAdminRpc::PollEvents {
                    job_id: job_id.to_owned(),
                    after_seq,
                    limit: clamped_limit,
                })
                .map_err(ChangefeedControlError::PersistenceFailed)?;
            return decode_control_rpc_reply(job_id, reply);
        }
        self.changefeeds
            .poll_events_json(job_id, after_seq, clamped_limit)
            .ok_or_else(|| ChangefeedControlError::NotFound(job_id.to_owned()))
    }

    pub fn pause_changefeed(
        &self,
        job_id: &str,
    ) -> Result<serde_json::Value, ChangefeedControlError> {
        self.sync_from_supervisor_log();
        if !self.supervisor.is_control_leader() {
            let reply = self
                .forward_changefeed_admin_to_leader(&ChangefeedAdminRpc::Pause {
                    job_id: job_id.to_owned(),
                })
                .map_err(ChangefeedControlError::PersistenceFailed)?;
            return decode_control_rpc_reply(job_id, reply);
        }
        let job = self.changefeeds.pause_job(self, job_id)?;
        Ok(serde_json::json!({
            "ok": true,
            "job_id": job.job_id,
            "job": job.redacted_for_display(),
        }))
    }

    pub fn resume_changefeed(
        &self,
        job_id: &str,
    ) -> Result<serde_json::Value, ChangefeedControlError> {
        self.sync_from_supervisor_log();
        if !self.supervisor.is_control_leader() {
            let reply = self
                .forward_changefeed_admin_to_leader(&ChangefeedAdminRpc::Resume {
                    job_id: job_id.to_owned(),
                })
                .map_err(ChangefeedControlError::PersistenceFailed)?;
            return decode_control_rpc_reply(job_id, reply);
        }
        let job = self.changefeeds.resume_job(self, job_id)?;
        Ok(serde_json::json!({
            "ok": true,
            "job_id": job.job_id,
            "job": job.redacted_for_display(),
        }))
    }

    pub fn cancel_changefeed(
        &self,
        job_id: &str,
    ) -> Result<serde_json::Value, ChangefeedControlError> {
        self.sync_from_supervisor_log();
        if !self.supervisor.is_control_leader() {
            let reply = self
                .forward_changefeed_admin_to_leader(&ChangefeedAdminRpc::Cancel {
                    job_id: job_id.to_owned(),
                })
                .map_err(ChangefeedControlError::PersistenceFailed)?;
            return decode_control_rpc_reply(job_id, reply);
        }
        let job = self.changefeeds.cancel_job(self, job_id)?;
        Ok(serde_json::json!({
            "ok": true,
            "job_id": job.job_id,
            "job": job.redacted_for_display(),
        }))
    }

    fn forward_changefeed_admin_to_leader(
        &self,
        rpc: &ChangefeedAdminRpc,
    ) -> Result<ChangefeedAdminRpcReply, String> {
        let leader_addr = self.control_leader_grpc_addr()?;
        let encoded = encode_changefeed_admin_rpc(rpc)?;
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
            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS.max(CHANGEFEED_RPC_TIMEOUT_FLOOR_MS));
        let reply = self
            .block_on_cluster(
                self.supervisor
                    .send_forward_query_rpc(&leader_addr, req, timeout),
            )
            .map_err(|err| err.to_string())?
            .map_err(|err| format!("forward changefeed admin RPC to leader failed: {err}"))?;
        if !reply.ok {
            return Err(if reply.error.is_empty() {
                "cluster leader rejected changefeed admin RPC".to_owned()
            } else {
                reply.error
            });
        }
        let runtime_res = decode_forward_reply_to_runtime_result("changefeed_admin", reply)
            .map_err(|err| err.to_string())?;
        let encoded_reply = extract_single_text_reply(&runtime_res, CHANGEFEED_ADMIN_REPLY_COLUMN)
            .map_err(|err| err.to_string())?;
        decode_changefeed_admin_reply(&encoded_reply)
    }

    pub(super) fn execute_local_changefeed_scan(
        &self,
        req: &ChangefeedScanRangeRequest,
    ) -> Result<ChangefeedScanRangeReply, String> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(&req.collection).map_err(|err| err.to_string())?;
        let local_epoch =
            self.verify_changefeed_range_owner(&coll_id, req.range_id, req.owner_epoch)?;
        let runtime = self.runtime_ref().map_err(|err| err.to_string())?;

        let safe_up_to_hlc = self.compute_safe_changefeed_upper_hlc(runtime, req);
        if !safe_up_to_hlc.is_zero() {
            let safe_ts = changefeed_to_hlc(safe_up_to_hlc);
            runtime.db().store().observe_write_hlc(safe_ts);
            self.hlc_safe_time
                .advance_range_hlc(&req.collection, req.range_id, safe_ts);
        }

        let db = runtime.db();
        let store = db.store();
        let Some(manager) = store.get_collection(&req.collection) else {
            return Ok(ChangefeedScanRangeReply {
                range_id: req.range_id,
                owner_epoch: local_epoch,
                changes: Vec::new(),
                range_closed_hlc: safe_up_to_hlc,
                last_entity_id: req.after_entity_id,
                has_more: false,
            });
        };

        let snapshots = runtime.snapshot_manager();
        let snapshot = snapshots.fresh_read_snapshot();
        let mut candidates: Vec<UnifiedEntity> = Vec::new();
        manager
            .try_for_each_entity(usize::MAX, |entity| {
                let xmin_committed = entity.xmin == 0
                    || (!snapshots.is_aborted(entity.xmin) && snapshot.sees(entity.xmin, 0));
                if xmin_committed {
                    candidates.push(entity.clone());
                }
                true
            })
            .map_err(|err| {
                format!(
                    "failed to scan '{}' for changefeed: {err}",
                    coll_id.as_str()
                )
            })?;
        manager.restore_owned_row_schemas(candidates.iter_mut());

        let ordered_spec = self.ordered_partition_spec_for(coll_id.as_str());
        let shard_col = self.shard_column_for(coll_id.as_str());
        let time_bucket_ns = self.time_bucket_ns_for(coll_id.as_str());
        let catalog = self.catalog.read();
        let in_range: Vec<UnifiedEntity> = candidates
            .into_iter()
            .filter(|entity| {
                let key_opt = if let Some(ref pspec) = ordered_spec {
                    Self::encode_entity_partition_routing_key(pspec, entity)
                } else {
                    extract_entity_shard_key_for_collection(entity, &shard_col, time_bucket_ns)
                };
                key_opt.is_some_and(|key_bytes| {
                    catalog
                        .route_shard_key(&coll_id, &key_bytes)
                        .is_some_and(|range| range.range_id().value() == req.range_id)
                })
            })
            .collect();
        drop(catalog);

        let (changes, has_more, last_entity_id) = collect_and_pair_changefeed_events(
            &in_range,
            &snapshots,
            &snapshot,
            &shard_col,
            req,
            safe_up_to_hlc,
        );
        Ok(ChangefeedScanRangeReply {
            range_id: req.range_id,
            owner_epoch: local_epoch,
            changes,
            range_closed_hlc: safe_up_to_hlc,
            last_entity_id,
            has_more,
        })
    }

    fn verify_changefeed_range_owner(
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

    fn compute_safe_changefeed_upper_hlc(
        &self,
        runtime: &crate::runtime::RedDBRuntime,
        req: &ChangefeedScanRangeRequest,
    ) -> ChangefeedHlc {
        let local_write = runtime.db().store().current_write_hlc();
        if !local_write.is_zero() {
            let _ = self.hlc.observe(local_write);
        }
        let current_ts = self
            .hlc
            .now()
            .unwrap_or_else(|_| HlcTimestamp::new(now_epoch_ms(), 0).max(local_write));
        let mut safe_up_to = req.up_to_hlc.min(hlc_to_changefeed(current_ts));
        for in_doubt in self.dist_txn_participant.list_in_doubt_txns() {
            if in_doubt.participant_collection == req.collection
                && in_doubt.participant_range_id == req.range_id
            {
                let clamp = predecessor_hlc(hlc_to_changefeed(in_doubt.prepare_hlc));
                safe_up_to = safe_up_to.min(clamp);
            }
        }
        safe_up_to
    }
}

fn collect_and_pair_changefeed_events(
    in_range: &[UnifiedEntity],
    snapshots: &crate::storage::transaction::SnapshotManager,
    snapshot: &crate::storage::transaction::Snapshot,
    shard_col: &str,
    req: &ChangefeedScanRangeRequest,
    safe_up_to_hlc: ChangefeedHlc,
) -> (Vec<ChangefeedScannedChange>, bool, u64) {
    let mut paired: BTreeMap<(u64, ChangefeedHlc), PairedMutation<'_>> = BTreeMap::new();
    for entity in in_range {
        let logical = entity.logical_id().raw();
        if let Some(commit_ts) = entity.commit_hlc() {
            let commit_hlc = hlc_to_changefeed(commit_ts);
            if !commit_hlc.is_zero() {
                paired.entry((logical, commit_hlc)).or_default().created = Some(entity);
            }
        }
        let xmax_committed =
            entity.xmax != 0 && !snapshots.is_aborted(entity.xmax) && snapshot.sees(entity.xmax, 0);
        if xmax_committed {
            if let Some(del_ts) = entity.delete_hlc() {
                let del_hlc = hlc_to_changefeed(del_ts);
                if !del_hlc.is_zero() {
                    paired.entry((logical, del_hlc)).or_default().deleted = Some(entity);
                }
            }
        }
    }

    let mut changes: Vec<ChangefeedScannedChange> = Vec::new();
    for ((logical, event_hlc), pair) in paired {
        let (kind, primary, before, after) = match (pair.deleted, pair.created) {
            (Some(old), Some(new)) => (
                ChangefeedEventKind::Update,
                new,
                req.include_before.then(|| entity_to_changefeed_json(old)),
                Some(entity_to_changefeed_json(new)),
            ),
            (None, Some(new)) => (
                ChangefeedEventKind::Insert,
                new,
                None,
                Some(entity_to_changefeed_json(new)),
            ),
            (Some(old), None) => (
                ChangefeedEventKind::Delete,
                old,
                req.include_before.then(|| entity_to_changefeed_json(old)),
                None,
            ),
            (None, None) => continue,
        };
        let entity_id = primary.id.raw();
        if !event_in_window(
            event_hlc,
            entity_id,
            req.after_hlc,
            req.after_entity_id,
            safe_up_to_hlc,
        ) {
            continue;
        }
        changes.push(ChangefeedScannedChange {
            hlc: event_hlc,
            entity_id,
            logical_id: Some(logical.to_string()),
            kind,
            key: extract_changefeed_key(primary, shard_col),
            before,
            after,
        });
    }

    changes.sort_by(|left, right| {
        left.hlc
            .cmp(&right.hlc)
            .then_with(|| left.entity_id.cmp(&right.entity_id))
            .then_with(|| left.logical_id.cmp(&right.logical_id))
    });
    let max_rows = req.max_rows.max(1);
    let has_more = changes.len() > max_rows;
    changes.truncate(max_rows);
    let last_entity_id = changes
        .last()
        .map_or(req.after_entity_id, |change| change.entity_id);
    (changes, has_more, last_entity_id)
}

fn decode_control_rpc_reply(
    job_id: &str,
    reply: ChangefeedAdminRpcReply,
) -> Result<serde_json::Value, ChangefeedControlError> {
    match reply {
        ChangefeedAdminRpcReply::Ok { payload, .. } => Ok(payload),
        ChangefeedAdminRpcReply::Err { status: 404, .. } => {
            Err(ChangefeedControlError::NotFound(job_id.to_owned()))
        }
        ChangefeedAdminRpcReply::Err {
            status: 409,
            message,
            ..
        } => {
            let terminal = if message.contains("failed") {
                crate::cluster::changefeed::ChangefeedJobStatus::Failed
            } else {
                crate::cluster::changefeed::ChangefeedJobStatus::Cancelled
            };
            Err(ChangefeedControlError::AlreadyTerminal {
                job_id: job_id.to_owned(),
                status: terminal,
            })
        }
        ChangefeedAdminRpcReply::Err { status: 503, .. } => {
            Err(ChangefeedControlError::NotLeaderOrNoLease)
        }
        ChangefeedAdminRpcReply::Err { message, .. } => {
            Err(ChangefeedControlError::PersistenceFailed(message))
        }
    }
}

pub(super) fn handle_inbound_changefeed_scan_rpc(
    coord: &LiveClusterCoordinator,
    raw_sql: &str,
    peer_authenticated: bool,
) -> Option<ClusterForwardReply> {
    let scan_req = match decode_changefeed_scan_request(raw_sql) {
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
            error: "changefeed scan RPC requires authenticated supervisor channel".to_owned(),
            ..Default::default()
        });
    }
    let encoded_res = coord
        .execute_local_changefeed_scan(&scan_req)
        .and_then(|reply| encode_changefeed_scan_reply(&reply));
    Some(match encoded_res {
        Ok(encoded) => match encode_runtime_result_to_forward_reply(single_text_reply_result(
            "changefeed_scan",
            CHANGEFEED_SCAN_REPLY_COLUMN,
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

pub(super) fn handle_inbound_changefeed_admin_rpc(
    coord: &LiveClusterCoordinator,
    raw_sql: &str,
    peer_authenticated: bool,
) -> Option<ClusterForwardReply> {
    let admin_req = match decode_changefeed_admin_rpc(raw_sql) {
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
            error: "changefeed admin RPC requires authenticated supervisor channel".to_owned(),
            ..Default::default()
        });
    }
    let reply_obj = execute_changefeed_admin_rpc(coord, admin_req);
    let encoded = match encode_changefeed_admin_reply(&reply_obj) {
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
            "changefeed_admin",
            CHANGEFEED_ADMIN_REPLY_COLUMN,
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

fn map_control_err_to_admin_reply(err: ChangefeedControlError) -> ChangefeedAdminRpcReply {
    match err {
        ChangefeedControlError::NotFound(id) => ChangefeedAdminRpcReply::Err {
            status: 404,
            code: "changefeed_not_found".to_owned(),
            message: format!("changefeed job '{id}' was not found"),
        },
        ChangefeedControlError::AlreadyTerminal { job_id, status } => {
            ChangefeedAdminRpcReply::Err {
                status: 409,
                code: "changefeed_already_terminal".to_owned(),
                message: format!(
                    "changefeed job '{job_id}' is already in terminal state '{status}'"
                ),
            }
        }
        ChangefeedControlError::NotLeaderOrNoLease => ChangefeedAdminRpcReply::Err {
            status: 503,
            code: "cluster_leader_unavailable".to_owned(),
            message: "node is not control leader with a valid cluster lease".to_owned(),
        },
        ChangefeedControlError::PersistenceFailed(message) => {
            let status = if message.contains("not control leader")
                || message.contains("lease")
                || message.contains("unavailable")
            {
                503
            } else {
                500
            };
            ChangefeedAdminRpcReply::Err {
                status,
                code: "changefeed_control_failed".to_owned(),
                message,
            }
        }
    }
}

fn execute_changefeed_admin_rpc(
    coord: &LiveClusterCoordinator,
    rpc: ChangefeedAdminRpc,
) -> ChangefeedAdminRpcReply {
    match rpc {
        ChangefeedAdminRpc::List => ChangefeedAdminRpcReply::Ok {
            status: 200,
            payload: coord.list_changefeeds_json(),
        },
        ChangefeedAdminRpc::Create { spec } => match coord.create_changefeed(spec) {
            Ok(payload) => ChangefeedAdminRpcReply::Ok {
                status: 201,
                payload,
            },
            Err(message) => {
                let status = classify_changefeed_create_error_status(&message);
                ChangefeedAdminRpcReply::Err {
                    status,
                    code: "changefeed_create_failed".to_owned(),
                    message,
                }
            }
        },
        ChangefeedAdminRpc::Pause { job_id } => match coord.pause_changefeed(&job_id) {
            Ok(payload) => ChangefeedAdminRpcReply::Ok {
                status: 200,
                payload,
            },
            Err(err) => map_control_err_to_admin_reply(err),
        },
        ChangefeedAdminRpc::Resume { job_id } => match coord.resume_changefeed(&job_id) {
            Ok(payload) => ChangefeedAdminRpcReply::Ok {
                status: 200,
                payload,
            },
            Err(err) => map_control_err_to_admin_reply(err),
        },
        ChangefeedAdminRpc::Cancel { job_id } => match coord.cancel_changefeed(&job_id) {
            Ok(payload) => ChangefeedAdminRpcReply::Ok {
                status: 200,
                payload,
            },
            Err(err) => map_control_err_to_admin_reply(err),
        },
        ChangefeedAdminRpc::PollEvents {
            job_id,
            after_seq,
            limit,
        } => match coord.poll_changefeed_events_json(&job_id, after_seq, limit) {
            Ok(payload) => ChangefeedAdminRpcReply::Ok {
                status: 200,
                payload,
            },
            Err(err) => map_control_err_to_admin_reply(err),
        },
    }
}

pub(crate) fn classify_changefeed_create_error_status(message: &str) -> u16 {
    if message.contains("not control leader")
        || message.contains("lease")
        || message.contains("unavailable")
    {
        503
    } else if message.contains("capability") && message.contains("requires") {
        409
    } else {
        400
    }
}

pub(super) fn spawn_changefeed_loop_on(
    handle: &tokio::runtime::Handle,
    coord: Weak<LiveClusterCoordinator>,
) -> tokio::task::JoinHandle<()> {
    handle.spawn(run_changefeed_loop(coord))
}

async fn run_changefeed_loop(coord: Weak<LiveClusterCoordinator>) {
    loop {
        tokio::time::sleep(Duration::from_millis(CHANGEFEED_POLL_INTERVAL_MS)).await;
        let Some(live) = coord.upgrade() else {
            break;
        };
        if live.supervisor().is_stopped() {
            break;
        }
        if !live.supervisor().is_control_leader() || !live.supervisor().has_valid_cluster_lease() {
            continue;
        }
        if live.changefeeds.metrics_snapshot().active_jobs == 0 {
            continue;
        }
        let step_coord = Arc::clone(&live);
        let _ = tokio::task::spawn_blocking(move || {
            step_coord.changefeeds.step_once(step_coord.as_ref())
        })
        .await;
    }
}
