#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::sync::Weak;
use std::time::Duration;

use reddb_engine::hlc::HlcTimestamp;
use reddb_grpc_proto::dist_txn::{
    AbortRangeRequest, CommitRangeRequest, QueryTxnStatusReply, QueryTxnStatusRequest,
};
use reddb_wire::replication::ChangeRecord;

use super::dist_txn_participant::{
    hlc_from_proto, hlc_to_proto, AnchorRecordError, DistTxnParticipantEngine,
    RangeReplicationStamp, STATUS_ABORTED, STATUS_COMMITTED, STATUS_PENDING,
};
use super::{node_id_from_identity, now_epoch_ms, LiveClusterCoordinator};
use crate::cluster::dist_txn::{DistTxnError, DistTxnId, DistTxnStatus};
use crate::cluster::ownership::{CollectionId, RangeId};

pub const DEFAULT_RECOVERY_POLL_INTERVAL_MS: u64 = 500;
pub const DEFAULT_RECOVERY_HEARTBEAT_TTL_MS: u64 = 10_000;
pub const DEFAULT_RECOVERY_MAX_TXNS_PER_SWEEP: usize = 64;

pub const ABORT_REASON_HEARTBEAT_EXPIRED: &str = "coordinator_heartbeat_expired";
pub const ABORT_REASON_ORPHAN_MISSING_ANCHOR: &str = "anchor_record_missing_after_ttl";

const _: () = assert!(DEFAULT_RECOVERY_POLL_INTERVAL_MS > 0);
const _: () = assert!(DEFAULT_RECOVERY_HEARTBEAT_TTL_MS > 0);
const _: () = assert!(DEFAULT_RECOVERY_MAX_TXNS_PER_SWEEP > 0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DistTxnRecoveryConfig {
    pub poll_interval_ms: u64,
    pub txn_heartbeat_ttl_ms: u64,
    pub max_txns_per_sweep: usize,
}

impl Default for DistTxnRecoveryConfig {
    fn default() -> Self {
        Self {
            poll_interval_ms: DEFAULT_RECOVERY_POLL_INTERVAL_MS,
            txn_heartbeat_ttl_ms: DEFAULT_RECOVERY_HEARTBEAT_TTL_MS,
            max_txns_per_sweep: DEFAULT_RECOVERY_MAX_TXNS_PER_SWEEP,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RehydrationSummary {
    pub anchor_records_restored: usize,
    pub write_intents_restored: usize,
    pub ignored_records: usize,
    pub decode_errors: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InDoubtResolution {
    Committed { commit_hlc: HlcTimestamp },
    Aborted { reason: String },
    AbortedExpired,
    AbortedOrphan,
    StillPending,
    Deferred { reason: String },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecoverySweepStats {
    pub inspected: usize,
    pub committed: usize,
    pub aborted: usize,
    pub aborted_expired: usize,
    pub aborted_orphan: usize,
    pub still_pending: usize,
    pub deferred: usize,
    pub expired_anchors_aborted: usize,
}

pub fn rehydrate_participant_from_change_records(
    participant: &DistTxnParticipantEngine,
    records: &[ChangeRecord],
) -> RehydrationSummary {
    let summary = participant.rehydrate_range_intents(records);
    RehydrationSummary {
        anchor_records_restored: summary.anchor_records_rehydrated,
        write_intents_restored: summary.write_intents_rehydrated,
        ignored_records: summary.ignored_records,
        decode_errors: summary.decode_errors,
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn resolve_single_in_doubt_txn(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    anchor_collection: &str,
    anchor_range_id: u64,
    participant_collection: &str,
    participant_range_id: u64,
    intent_expires_at_ms: u64,
    now_ms: u64,
) -> InDoubtResolution {
    let anchor_location = lookup_range_owner_and_epoch(coord, anchor_collection, anchor_range_id);
    let reply = match query_anchor_status(
        coord,
        txn_id,
        anchor_collection,
        anchor_range_id,
        anchor_location.as_ref().map(|(owner, _)| owner.as_str()),
    )
    .await
    {
        Ok(Some(reply)) => reply,
        Ok(None) => {
            return handle_missing_anchor_range(
                coord,
                txn_id,
                participant_collection,
                participant_range_id,
                intent_expires_at_ms,
                now_ms,
            )
            .await;
        }
        Err(reason) => return InDoubtResolution::Deferred { reason },
    };

    if !reply.found && !reply.status.is_empty() {
        return InDoubtResolution::Deferred {
            reason: format!(
                "anchor query on {anchor_collection}/{anchor_range_id} returned {}",
                reply.status
            ),
        };
    }

    if !reply.found {
        return handle_missing_anchor_record(
            coord,
            txn_id,
            participant_collection,
            participant_range_id,
            intent_expires_at_ms,
            now_ms,
        )
        .await;
    }

    match reply.status.as_str() {
        STATUS_COMMITTED => {
            resolve_committed_anchor(
                coord,
                txn_id,
                participant_collection,
                participant_range_id,
                reply,
            )
            .await
        }
        STATUS_ABORTED => {
            let reason = if reply.abort_reason.is_empty() {
                "anchor_aborted".to_string()
            } else {
                reply.abort_reason
            };
            match drive_abort_on_participant(
                coord,
                txn_id,
                participant_collection,
                participant_range_id,
                &reason,
            )
            .await
            {
                Ok(()) => InDoubtResolution::Aborted { reason },
                Err(err) => InDoubtResolution::Deferred { reason: err },
            }
        }
        STATUS_PENDING => {
            resolve_pending_anchor(
                coord,
                txn_id,
                anchor_collection,
                anchor_range_id,
                anchor_location,
                participant_collection,
                participant_range_id,
                reply.heartbeat_expires_at_ms,
                now_ms,
            )
            .await
        }
        other => InDoubtResolution::Deferred {
            reason: format!("unrecognized anchor txn status `{other}`"),
        },
    }
}

pub async fn sweep_in_doubt_intents(
    coord: &LiveClusterCoordinator,
    now_ms: u64,
) -> RecoverySweepStats {
    sweep_in_doubt_intents_with_limit(coord, now_ms, DEFAULT_RECOVERY_MAX_TXNS_PER_SWEEP).await
}

pub async fn sweep_in_doubt_intents_with_limit(
    coord: &LiveClusterCoordinator,
    now_ms: u64,
    max_txns_per_sweep: usize,
) -> RecoverySweepStats {
    let limit = max_txns_per_sweep.max(1);
    let mut stats = RecoverySweepStats::default();
    let in_doubt = coord.dist_txn_participant().list_in_doubt_txns();
    for item in in_doubt.into_iter().take(limit) {
        stats.inspected += 1;
        let resolution = resolve_single_in_doubt_txn(
            coord,
            item.txn_id,
            &item.anchor_collection,
            item.anchor_range_id,
            &item.participant_collection,
            item.participant_range_id,
            item.earliest_expires_at_ms,
            now_ms,
        )
        .await;
        match resolution {
            InDoubtResolution::Committed { .. } => stats.committed += 1,
            InDoubtResolution::Aborted { .. } => stats.aborted += 1,
            InDoubtResolution::AbortedExpired => stats.aborted_expired += 1,
            InDoubtResolution::AbortedOrphan => stats.aborted_orphan += 1,
            InDoubtResolution::StillPending => stats.still_pending += 1,
            InDoubtResolution::Deferred { .. } => stats.deferred += 1,
        }
    }

    let remaining_budget = limit.saturating_sub(stats.inspected);
    if remaining_budget > 0 {
        sweep_expired_pending_anchors(coord, now_ms, remaining_budget, &mut stats).await;
    }
    stats
}

pub fn spawn_dist_txn_recovery_loop(
    coord: Weak<LiveClusterCoordinator>,
    config: DistTxnRecoveryConfig,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(run_recovery_loop(coord, config))
}

pub fn spawn_dist_txn_recovery_loop_on(
    handle: &tokio::runtime::Handle,
    coord: Weak<LiveClusterCoordinator>,
    config: DistTxnRecoveryConfig,
) -> tokio::task::JoinHandle<()> {
    handle.spawn(run_recovery_loop(coord, config))
}

pub async fn resolve_blocking_intent_if_decided(
    coord: &LiveClusterCoordinator,
    collection: &str,
    range_id: u64,
    key: &[u8],
    now_ms: u64,
) -> Option<InDoubtResolution> {
    let blocking = coord
        .dist_txn_participant()
        .range_active_intent(collection, range_id, key)?;
    let resolution = resolve_single_in_doubt_txn(
        coord,
        blocking.txn_id,
        &blocking.anchor_collection,
        blocking.anchor_range_id,
        collection,
        range_id,
        blocking.expires_at_ms,
        now_ms,
    )
    .await;
    Some(resolution)
}

async fn run_recovery_loop(coord: Weak<LiveClusterCoordinator>, config: DistTxnRecoveryConfig) {
    let poll_interval = Duration::from_millis(config.poll_interval_ms.max(10));
    let max_txns = config.max_txns_per_sweep.max(1);
    let mut interval = tokio::time::interval(poll_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.tick().await;
    loop {
        interval.tick().await;
        let Some(live) = coord.upgrade() else {
            break;
        };
        if live.supervisor().is_stopped() {
            break;
        }
        let now_ms = now_epoch_ms();
        let stats = sweep_in_doubt_intents_with_limit(&live, now_ms, max_txns).await;
        if stats.inspected > 0 || stats.expired_anchors_aborted > 0 {
            tracing::debug!(
                target: "reddb::cluster::dist_txn",
                inspected = stats.inspected,
                committed = stats.committed,
                aborted = stats.aborted,
                aborted_expired = stats.aborted_expired,
                aborted_orphan = stats.aborted_orphan,
                still_pending = stats.still_pending,
                deferred = stats.deferred,
                expired_anchors_aborted = stats.expired_anchors_aborted,
                "distributed txn background recovery sweep completed"
            );
        }
    }
}

async fn sweep_expired_pending_anchors(
    coord: &LiveClusterCoordinator,
    now_ms: u64,
    budget: usize,
    stats: &mut RecoverySweepStats,
) {
    let expired_anchors = coord
        .dist_txn_participant()
        .list_expired_pending_anchors(now_ms);
    for anchor in expired_anchors.into_iter().take(budget) {
        let Some((owner_id, epoch)) =
            lookup_range_owner_and_epoch(coord, &anchor.anchor_collection, anchor.anchor_range_id)
        else {
            continue;
        };
        if owner_id != coord.node_id() || !coord.supervisor().has_valid_cluster_lease() {
            continue;
        }
        match abort_expired_anchor_locally(
            coord,
            &anchor.anchor_collection,
            anchor.anchor_range_id,
            epoch,
            anchor.txn_id,
            now_ms,
        )
        .await
        {
            Ok(DistTxnStatus::Aborted { reason }) => {
                stats.expired_anchors_aborted += 1;
                for participant in &anchor.participants {
                    let _ = drive_abort_on_participant(
                        coord,
                        anchor.txn_id,
                        &participant.collection,
                        participant.range_id,
                        &reason,
                    )
                    .await;
                }
            }
            Ok(DistTxnStatus::Committed { commit_hlc }) => {
                for participant in &anchor.participants {
                    let _ = drive_commit_on_participant(
                        coord,
                        anchor.txn_id,
                        &participant.collection,
                        participant.range_id,
                        commit_hlc,
                    )
                    .await;
                }
            }
            Ok(DistTxnStatus::Pending) | Err(_) => {}
        }
    }
}

fn lookup_range_owner_and_epoch(
    coord: &LiveClusterCoordinator,
    collection: &str,
    range_id: u64,
) -> Option<(String, u64)> {
    let coll_id = CollectionId::new(collection).ok()?;
    let catalog = coord.catalog.read();
    let range = catalog.range(&coll_id, RangeId::new(range_id))?;
    Some((node_id_from_identity(range.owner()), range.epoch().value()))
}

async fn query_anchor_status(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    anchor_collection: &str,
    anchor_range_id: u64,
    anchor_owner: Option<&str>,
) -> Result<Option<QueryTxnStatusReply>, String> {
    let Some(owner_id) = anchor_owner else {
        return Ok(None);
    };
    let sender_hlc = coord.hlc().now().ok().map(hlc_to_proto);
    let req = QueryTxnStatusRequest {
        txn_id: txn_id.as_bytes().to_vec(),
        anchor_collection: anchor_collection.to_string(),
        anchor_range_id,
        sender_hlc,
    };
    if owner_id == coord.node_id() {
        return Ok(Some(coord.dist_txn_query_txn_status(req)));
    }
    let peer = coord
        .peer_info(owner_id)
        .ok_or_else(|| format!("unknown anchor owner peer `{owner_id}`"))?;
    let reply = coord
        .dist_txn_client()
        .query_txn_status(&peer.grpc_addr, req)
        .await
        .map_err(|err| format!("query_txn_status to `{owner_id}` failed: {err}"))?;
    Ok(Some(reply))
}

async fn handle_missing_anchor_range(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    participant_collection: &str,
    participant_range_id: u64,
    intent_expires_at_ms: u64,
    now_ms: u64,
) -> InDoubtResolution {
    if now_ms >= intent_expires_at_ms {
        match drive_abort_on_participant(
            coord,
            txn_id,
            participant_collection,
            participant_range_id,
            ABORT_REASON_ORPHAN_MISSING_ANCHOR,
        )
        .await
        {
            Ok(()) => InDoubtResolution::AbortedOrphan,
            Err(reason) => InDoubtResolution::Deferred { reason },
        }
    } else {
        InDoubtResolution::Deferred {
            reason: "anchor range not present in local catalog".to_string(),
        }
    }
}

async fn handle_missing_anchor_record(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    participant_collection: &str,
    participant_range_id: u64,
    intent_expires_at_ms: u64,
    now_ms: u64,
) -> InDoubtResolution {
    if now_ms < intent_expires_at_ms {
        return InDoubtResolution::StillPending;
    }
    match drive_abort_on_participant(
        coord,
        txn_id,
        participant_collection,
        participant_range_id,
        ABORT_REASON_ORPHAN_MISSING_ANCHOR,
    )
    .await
    {
        Ok(()) => InDoubtResolution::AbortedOrphan,
        Err(reason) => InDoubtResolution::Deferred { reason },
    }
}

async fn resolve_committed_anchor(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    participant_collection: &str,
    participant_range_id: u64,
    reply: QueryTxnStatusReply,
) -> InDoubtResolution {
    let commit_hlc = hlc_from_proto(reply.commit_hlc.as_ref());
    if commit_hlc.is_zero() {
        return InDoubtResolution::Deferred {
            reason: "committed anchor record has zero commit_hlc".to_string(),
        };
    }
    if coord.hlc().current() < commit_hlc {
        let _ = coord.hlc().observe(commit_hlc);
    }
    match drive_commit_on_participant(
        coord,
        txn_id,
        participant_collection,
        participant_range_id,
        commit_hlc,
    )
    .await
    {
        Ok(()) => InDoubtResolution::Committed { commit_hlc },
        Err(reason) => InDoubtResolution::Deferred { reason },
    }
}

#[allow(clippy::too_many_arguments)]
async fn resolve_pending_anchor(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    anchor_collection: &str,
    anchor_range_id: u64,
    anchor_location: Option<(String, u64)>,
    participant_collection: &str,
    participant_range_id: u64,
    heartbeat_expires_at_ms: u64,
    now_ms: u64,
) -> InDoubtResolution {
    if now_ms < heartbeat_expires_at_ms {
        return InDoubtResolution::StillPending;
    }
    let Some((anchor_owner, anchor_epoch)) = anchor_location else {
        return InDoubtResolution::Deferred {
            reason: format!("anchor range {anchor_collection}/{anchor_range_id} missing"),
        };
    };
    if anchor_owner != coord.node_id() {
        return InDoubtResolution::Deferred {
            reason: format!(
                "expired pending txn {txn_id} awaits anchor owner `{anchor_owner}` abort"
            ),
        };
    }
    match abort_expired_anchor_locally(
        coord,
        anchor_collection,
        anchor_range_id,
        anchor_epoch,
        txn_id,
        now_ms,
    )
    .await
    {
        Ok(DistTxnStatus::Aborted { reason }) => {
            match drive_abort_on_participant(
                coord,
                txn_id,
                participant_collection,
                participant_range_id,
                &reason,
            )
            .await
            {
                Ok(()) => InDoubtResolution::AbortedExpired,
                Err(err) => InDoubtResolution::Deferred { reason: err },
            }
        }
        Ok(DistTxnStatus::Committed { commit_hlc }) => {
            match drive_commit_on_participant(
                coord,
                txn_id,
                participant_collection,
                participant_range_id,
                commit_hlc,
            )
            .await
            {
                Ok(()) => InDoubtResolution::Committed { commit_hlc },
                Err(err) => InDoubtResolution::Deferred { reason: err },
            }
        }
        Ok(DistTxnStatus::Pending) => InDoubtResolution::StillPending,
        Err(reason) => InDoubtResolution::Deferred { reason },
    }
}

async fn abort_expired_anchor_locally(
    coord: &LiveClusterCoordinator,
    anchor_collection: &str,
    anchor_range_id: u64,
    anchor_epoch: u64,
    txn_id: DistTxnId,
    now_ms: u64,
) -> Result<DistTxnStatus, String> {
    let stamp = RangeReplicationStamp {
        term: coord.supervisor().current_term().max(1),
        lsn: coord
            .local_range_applied_lsn(anchor_collection, anchor_range_id)
            .saturating_add(1),
        epoch: anchor_epoch,
    };
    let transition = coord.dist_txn_participant().transition_anchor_record(
        anchor_collection,
        anchor_range_id,
        txn_id,
        DistTxnStatus::Aborted {
            reason: ABORT_REASON_HEARTBEAT_EXPIRED.to_string(),
        },
        now_ms,
        stamp,
    );
    match transition {
        Ok((updated, change_record)) => {
            coord
                .replicate_dist_txn_change_records(
                    anchor_collection,
                    anchor_range_id,
                    anchor_epoch,
                    vec![change_record],
                )
                .await
                .map_err(|err| format!("failed to replicate expired anchor abort: {err}"))?;
            Ok(updated.status)
        }
        Err(AnchorRecordError::Txn(DistTxnError::ConflictingTransition { current, .. })) => {
            Ok(current)
        }
        Err(err) => Err(err.to_string()),
    }
}

async fn drive_commit_on_participant(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    collection: &str,
    range_id: u64,
    commit_hlc: HlcTimestamp,
) -> Result<(), String> {
    let sender_hlc = coord.hlc().now().ok().map(hlc_to_proto);
    let req = CommitRangeRequest {
        txn_id: txn_id.as_bytes().to_vec(),
        collection: collection.to_string(),
        range_id,
        commit_hlc: Some(hlc_to_proto(commit_hlc)),
        sender_hlc,
    };
    let owner = lookup_range_owner_and_epoch(coord, collection, range_id).map(|(o, _)| o);
    if owner.as_deref() == Some(coord.node_id()) {
        let reply = coord.dist_txn_commit_range(req);
        if reply.committed {
            return Ok(());
        }
        return Err(reply.error_message);
    }
    let owner_id = owner
        .ok_or_else(|| format!("participant range {collection}/{range_id} not found in catalog"))?;
    let peer = coord
        .peer_info(&owner_id)
        .ok_or_else(|| format!("unknown participant owner peer `{owner_id}`"))?;
    let reply = coord
        .dist_txn_client()
        .commit_range(&peer.grpc_addr, req)
        .await
        .map_err(|err| format!("commit_range to `{owner_id}` failed: {err}"))?;
    if reply.committed {
        Ok(())
    } else {
        Err(reply.error_message)
    }
}

async fn drive_abort_on_participant(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    collection: &str,
    range_id: u64,
    reason: &str,
) -> Result<(), String> {
    let sender_hlc = coord.hlc().now().ok().map(hlc_to_proto);
    let req = AbortRangeRequest {
        txn_id: txn_id.as_bytes().to_vec(),
        collection: collection.to_string(),
        range_id,
        reason: reason.to_string(),
        sender_hlc,
    };
    let owner = lookup_range_owner_and_epoch(coord, collection, range_id).map(|(o, _)| o);
    if owner.as_deref() == Some(coord.node_id()) {
        let reply = coord.dist_txn_abort_range(req);
        if reply.aborted {
            return Ok(());
        }
        return Err(reply.error_message);
    }
    let owner_id = owner
        .ok_or_else(|| format!("participant range {collection}/{range_id} not found in catalog"))?;
    let peer = coord
        .peer_info(&owner_id)
        .ok_or_else(|| format!("unknown participant owner peer `{owner_id}`"))?;
    let reply = coord
        .dist_txn_client()
        .abort_range(&peer.grpc_addr, req)
        .await
        .map_err(|err| format!("abort_range to `{owner_id}` failed: {err}"))?;
    if reply.aborted {
        Ok(())
    } else {
        Err(reply.error_message)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use reddb_grpc_proto::dist_txn::{PrepareRangeRequest, WriteIntentProto};

    use super::*;
    use crate::cluster::dist_txn::{DistTxnRecord, IntentOpKind, ParticipantRange};
    use crate::cluster::live_coordinator::dist_txn_participant::FinalizedRangeDecision;
    use crate::cluster::live_coordinator::{
        ClusterConfig, LiveClusterCoordinator, WireRangeOwnership,
    };
    use crate::cluster::slot::PRODUCTION_HASH_SLOT_COUNT;
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
    use crate::replication::{CommitPolicy, FailoverProfile};
    use crate::runtime::RedDBRuntime;

    fn test_coordinator(node_id: &str) -> Arc<LiveClusterCoordinator> {
        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let endpoint = format!("http://127.0.0.1:0/{node_id}");
        let mut sup_cfg = SupervisorConfig::from_failover_profile(
            node_id,
            &endpoint,
            Vec::new(),
            FailoverProfile::AGGRESSIVE,
        );
        sup_cfg.mode = SupervisorMode::ShardedCluster;
        sup_cfg.self_fence_on_quorum_loss = false;
        let supervisor = SupervisorNode::new_data(runtime, sup_cfg);
        let cluster_cfg = ClusterConfig::new(
            "dist-txn-recovery-test",
            node_id,
            &endpoint,
            "",
            "",
            Vec::new(),
        )
        .with_replication_factor(1)
        .with_default_commit_policy(CommitPolicy::Local)
        .with_distributed_txn(true);
        LiveClusterCoordinator::new(cluster_cfg, supervisor)
    }

    fn install_local_range(
        coord: &LiveClusterCoordinator,
        collection: &str,
        range_id: u64,
        slot_start: u16,
        slot_end: u16,
        epoch: u64,
    ) {
        let range = WireRangeOwnership {
            collection: collection.to_string(),
            range_id,
            shard_key_mode: "hash".to_string(),
            slot_start,
            slot_end,
            owner_id: coord.node_id().to_string(),
            hot_mirror_replicas: Vec::new(),
            replication_factor: 1,
            ownership_epoch: epoch,
            catalog_version: 1,
        }
        .to_range_ownership()
        .expect("build range ownership");
        coord
            .catalog
            .write()
            .apply_update(range)
            .expect("register range in catalog");
    }

    fn build_prepare_request(
        txn_id: DistTxnId,
        collection: &str,
        range_id: u64,
        epoch: u64,
        anchor_collection: &str,
        anchor_range_id: u64,
        start_hlc: HlcTimestamp,
        key: &[u8],
        expires_at_ms: u64,
    ) -> PrepareRangeRequest {
        PrepareRangeRequest {
            txn_id: txn_id.as_bytes().to_vec(),
            collection: collection.to_string(),
            range_id,
            expected_epoch: epoch,
            start_hlc: Some(hlc_to_proto(start_hlc)),
            txn_priority: 10,
            anchor_collection: anchor_collection.to_string(),
            anchor_range_id,
            expires_at_ms,
            intents: vec![WriteIntentProto {
                txn_id: txn_id.as_bytes().to_vec(),
                collection: collection.to_string(),
                range_id,
                key: key.to_vec(),
                op_kind: u32::from(IntentOpKind::Put.to_wire_byte()),
                payload: b"intent-payload".to_vec(),
                txn_start_hlc: Some(hlc_to_proto(start_hlc)),
                txn_priority: 10,
                anchor_collection: anchor_collection.to_string(),
                anchor_range_id,
                expected_epoch: epoch,
                expires_at_ms,
            }],
            sender_hlc: Some(hlc_to_proto(start_hlc)),
        }
    }

    #[tokio::test]
    async fn dist_txn_crash_coordinator_pre_commit_record_aborts_via_ttl() {
        let coord = test_coordinator("node-1");
        install_local_range(&coord, "accounts", 1, 0, 8192, 1);
        install_local_range(&coord, "ledger", 2, 0, PRODUCTION_HASH_SLOT_COUNT, 1);

        let txn_id = DistTxnId::from_u128(0xC001);
        let start_hlc = coord.hlc().now().expect("start hlc");
        let intent_ttl_ms = 50_000;

        // Coordinator crashed BEFORE writing the anchor record on accounts/1,
        // leaving an orphaned prepared intent on ledger/2.
        let prep_reply = coord.dist_txn_prepare_range(build_prepare_request(
            txn_id,
            "ledger",
            2,
            1,
            "accounts",
            1,
            start_hlc,
            b"orphan-key",
            intent_ttl_ms,
        ));
        assert!(prep_reply.prepared);
        assert_eq!(coord.dist_txn_participant().list_in_doubt_txns().len(), 1);

        // Before TTL expires, sweep leaves it StillPending.
        let early = sweep_in_doubt_intents(&coord, 40_000).await;
        assert_eq!(early.inspected, 1);
        assert_eq!(early.still_pending, 1);
        assert_eq!(early.aborted_orphan, 0);
        assert_eq!(
            coord
                .dist_txn_participant()
                .range_active_intent_count("ledger", 2),
            1
        );

        // Once TTL expires, sweep aborts the orphaned intent cleanly.
        let after_ttl = sweep_in_doubt_intents(&coord, 50_001).await;
        assert_eq!(after_ttl.inspected, 1);
        assert_eq!(after_ttl.aborted_orphan, 1);
        assert_eq!(
            coord
                .dist_txn_participant()
                .range_active_intent_count("ledger", 2),
            0
        );
        assert!(matches!(
            coord
                .dist_txn_participant()
                .range_finalized_decision("ledger", 2, txn_id),
            Some(FinalizedRangeDecision::Aborted { ref reason })
                if reason == ABORT_REASON_ORPHAN_MISSING_ANCHOR
        ));
    }

    #[tokio::test]
    async fn dist_txn_crash_coordinator_post_commit_record_auto_commits_participants() {
        let coord = test_coordinator("node-1");
        install_local_range(&coord, "accounts", 1, 0, 8192, 1);
        install_local_range(&coord, "ledger", 2, 0, PRODUCTION_HASH_SLOT_COUNT, 1);

        let txn_id = DistTxnId::from_u128(0xC002);
        let start_hlc = coord.hlc().now().expect("start hlc");

        // Participant prepares intent on ledger/2.
        let prep_reply = coord.dist_txn_prepare_range(build_prepare_request(
            txn_id,
            "ledger",
            2,
            1,
            "accounts",
            1,
            start_hlc,
            b"post-commit-key",
            90_000,
        ));
        assert!(prep_reply.prepared);
        let prepare_hlc = hlc_from_proto(prep_reply.prepare_hlc.as_ref());
        let commit_hlc = HlcTimestamp::new(prepare_hlc.physical_ms.saturating_add(5), 0);

        // Coordinator persists Committed anchor record on accounts/1 and then crashes
        // BEFORE sending Phase 2 CommitRange to ledger/2.
        let _ = coord
            .dist_txn_participant()
            .upsert_anchor_record(
                DistTxnRecord {
                    txn_id,
                    coordinator_node_id: "node-1".to_string(),
                    anchor_collection: "accounts".to_string(),
                    anchor_range_id: 1,
                    start_hlc,
                    priority: 10,
                    status: DistTxnStatus::Committed { commit_hlc },
                    participants: vec![ParticipantRange {
                        collection: "ledger".to_string(),
                        range_id: 2,
                        expected_epoch: 1,
                    }],
                    heartbeat_expires_at_ms: 90_000,
                    updated_at_ms: 10_000,
                },
                RangeReplicationStamp {
                    term: 1,
                    lsn: 1,
                    epoch: 1,
                },
            )
            .expect("upsert committed anchor");

        // Recovery sweep resolves ledger/2 at the exact anchor commit_hlc.
        let stats = coord.run_dist_txn_recovery_sweep_at(20_000).await;
        assert_eq!(stats.inspected, 1);
        assert_eq!(stats.committed, 1);
        assert_eq!(
            coord
                .dist_txn_participant()
                .range_active_intent_count("ledger", 2),
            0
        );
        assert!(matches!(
            coord
                .dist_txn_participant()
                .range_finalized_decision("ledger", 2, txn_id),
            Some(FinalizedRangeDecision::Committed { commit_hlc: actual, .. })
                if actual == commit_hlc
        ));
    }

    #[tokio::test]
    async fn dist_txn_kill_participant_owner_rehydrates_intents_from_change_records_and_commits() {
        let primary = test_coordinator("node-1");
        install_local_range(&primary, "accounts", 1, 0, 8192, 2);
        install_local_range(&primary, "ledger", 2, 0, PRODUCTION_HASH_SLOT_COUNT, 3);

        let txn_id = DistTxnId::from_u128(0xC003);
        let start_hlc = primary.hlc().now().expect("start hlc");

        // Stage intent on primary owner and capture replicated ChangeRecords.
        let authority = primary.dist_txn_range_authority("ledger", 2);
        let (prep_reply, staged) = primary.dist_txn_participant().prepare_range(
            build_prepare_request(
                txn_id,
                "ledger",
                2,
                3,
                "accounts",
                1,
                start_hlc,
                b"mirror-key",
                90_000,
            ),
            authority,
            primary.hlc(),
            1,
        );
        assert!(prep_reply.prepared);
        let (batch, _rollback) = staged.expect("staged batch");
        let prepare_hlc = batch.prepare_hlc;
        let commit_hlc = HlcTimestamp::new(prepare_hlc.physical_ms.saturating_add(10), 1);

        let anchor_change = primary
            .dist_txn_participant()
            .upsert_anchor_record(
                DistTxnRecord {
                    txn_id,
                    coordinator_node_id: "node-1".to_string(),
                    anchor_collection: "accounts".to_string(),
                    anchor_range_id: 1,
                    start_hlc,
                    priority: 10,
                    status: DistTxnStatus::Committed { commit_hlc },
                    participants: vec![ParticipantRange {
                        collection: "ledger".to_string(),
                        range_id: 2,
                        expected_epoch: 3,
                    }],
                    heartbeat_expires_at_ms: 90_000,
                    updated_at_ms: 10_000,
                },
                RangeReplicationStamp {
                    term: 1,
                    lsn: 2,
                    epoch: 2,
                },
            )
            .expect("anchor change record");

        // Simulate abrupt kill of primary; promoted hot mirror reconstructs state solely
        // from replicated binary ChangeRecords.
        let mut replicated = Vec::new();
        for rec in &batch.change_records {
            let wire = rec.encode_binary();
            replicated.push(ChangeRecord::decode_binary(&wire).expect("decode intent"));
        }
        replicated.push(
            ChangeRecord::decode_binary(&anchor_change.encode_binary()).expect("decode anchor"),
        );
        drop(primary);

        let promoted_mirror = test_coordinator("node-2");
        install_local_range(&promoted_mirror, "accounts", 1, 0, 8192, 3);
        install_local_range(
            &promoted_mirror,
            "ledger",
            2,
            0,
            PRODUCTION_HASH_SLOT_COUNT,
            4,
        );

        let summary = rehydrate_participant_from_change_records(
            promoted_mirror.dist_txn_participant(),
            &replicated,
        );
        assert_eq!(summary.write_intents_restored, 1);
        assert_eq!(summary.anchor_records_restored, 1);
        assert_eq!(summary.decode_errors, 0);
        assert_eq!(
            promoted_mirror
                .dist_txn_participant()
                .list_in_doubt_txns()
                .len(),
            1
        );

        let stats = sweep_in_doubt_intents(&promoted_mirror, 25_000).await;
        assert_eq!(stats.inspected, 1);
        assert_eq!(stats.committed, 1);
        assert_eq!(
            promoted_mirror
                .dist_txn_participant()
                .range_active_intent_count("ledger", 2),
            0
        );
        assert!(matches!(
            promoted_mirror
                .dist_txn_participant()
                .range_finalized_decision("ledger", 2, txn_id),
            Some(FinalizedRangeDecision::Committed { commit_hlc: actual, .. })
                if actual == commit_hlc
        ));
    }

    #[tokio::test]
    async fn dist_txn_expired_pending_coordinator_heartbeat_aborts_safely() {
        let coord = test_coordinator("node-1");
        install_local_range(&coord, "accounts", 1, 0, 8192, 1);
        install_local_range(&coord, "ledger", 2, 0, PRODUCTION_HASH_SLOT_COUNT, 1);

        let txn_id = DistTxnId::from_u128(0xC004);
        let start_hlc = coord.hlc().now().expect("start hlc");
        let heartbeat_expires_at_ms = 30_000;

        let _ = coord
            .dist_txn_participant()
            .upsert_anchor_record(
                DistTxnRecord {
                    txn_id,
                    coordinator_node_id: "node-1".to_string(),
                    anchor_collection: "accounts".to_string(),
                    anchor_range_id: 1,
                    start_hlc,
                    priority: 10,
                    status: DistTxnStatus::Pending,
                    participants: vec![ParticipantRange {
                        collection: "ledger".to_string(),
                        range_id: 2,
                        expected_epoch: 1,
                    }],
                    heartbeat_expires_at_ms,
                    updated_at_ms: 20_000,
                },
                RangeReplicationStamp {
                    term: 1,
                    lsn: 1,
                    epoch: 1,
                },
            )
            .expect("upsert pending anchor");

        let prep = coord.dist_txn_prepare_range(build_prepare_request(
            txn_id,
            "ledger",
            2,
            1,
            "accounts",
            1,
            start_hlc,
            b"stale-pending-key",
            heartbeat_expires_at_ms,
        ));
        assert!(prep.prepared);

        // Before heartbeat expiry, txn remains Pending.
        let before = sweep_in_doubt_intents(&coord, 25_000).await;
        assert_eq!(before.still_pending, 1);
        assert_eq!(before.aborted_expired, 0);

        // Past heartbeat_expires_at_ms, anchor transitions Pending -> Aborted and intent clears.
        let after = sweep_in_doubt_intents(&coord, 30_000).await;
        assert_eq!(after.inspected, 1);
        assert_eq!(after.aborted_expired, 1);
        let anchor = coord
            .dist_txn_participant()
            .get_anchor_record("accounts", 1, txn_id)
            .expect("anchor exists");
        assert_eq!(
            anchor.status,
            DistTxnStatus::Aborted {
                reason: ABORT_REASON_HEARTBEAT_EXPIRED.to_string()
            }
        );
        assert_eq!(
            coord
                .dist_txn_participant()
                .range_active_intent_count("ledger", 2),
            0
        );
    }

    #[tokio::test]
    async fn dist_txn_resolve_blocking_intent_if_decided_unblocks_committed_and_expired_intents() {
        let coord = test_coordinator("node-1");
        install_local_range(&coord, "accounts", 1, 0, 8192, 1);
        install_local_range(&coord, "ledger", 2, 0, PRODUCTION_HASH_SLOT_COUNT, 1);

        let txn_id = DistTxnId::from_u128(0xC005);
        let start_hlc = coord.hlc().now().expect("start hlc");
        let prep = coord.dist_txn_prepare_range(build_prepare_request(
            txn_id,
            "ledger",
            2,
            1,
            "accounts",
            1,
            start_hlc,
            b"blocked-key",
            60_000,
        ));
        assert!(prep.prepared);
        let prepare_hlc = hlc_from_proto(prep.prepare_hlc.as_ref());
        let commit_hlc = HlcTimestamp::new(prepare_hlc.physical_ms.saturating_add(3), 0);

        let _ = coord
            .dist_txn_participant()
            .upsert_anchor_record(
                DistTxnRecord {
                    txn_id,
                    coordinator_node_id: "node-1".to_string(),
                    anchor_collection: "accounts".to_string(),
                    anchor_range_id: 1,
                    start_hlc,
                    priority: 10,
                    status: DistTxnStatus::Committed { commit_hlc },
                    participants: vec![ParticipantRange {
                        collection: "ledger".to_string(),
                        range_id: 2,
                        expected_epoch: 1,
                    }],
                    heartbeat_expires_at_ms: 60_000,
                    updated_at_ms: 10_000,
                },
                RangeReplicationStamp {
                    term: 1,
                    lsn: 1,
                    epoch: 1,
                },
            )
            .expect("upsert committed anchor");

        let res =
            resolve_blocking_intent_if_decided(&coord, "ledger", 2, b"blocked-key", 15_000).await;
        assert_eq!(res, Some(InDoubtResolution::Committed { commit_hlc }));
        assert!(coord
            .dist_txn_participant()
            .range_active_intent("ledger", 2, b"blocked-key")
            .is_none());
        assert_eq!(
            resolve_blocking_intent_if_decided(&coord, "ledger", 2, b"blocked-key", 15_000).await,
            None
        );
    }

    #[tokio::test]
    async fn dist_txn_recovery_loop_exits_cleanly_on_coordinator_drop() {
        let coord = test_coordinator("node-1");
        let handle = spawn_dist_txn_recovery_loop(
            Arc::downgrade(&coord),
            DistTxnRecoveryConfig {
                poll_interval_ms: 15,
                txn_heartbeat_ttl_ms: DEFAULT_RECOVERY_HEARTBEAT_TTL_MS,
                max_txns_per_sweep: 8,
            },
        );
        drop(coord);
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("recovery loop exits once coordinator drops")
            .expect("recovery task finishes cleanly");
    }
}
