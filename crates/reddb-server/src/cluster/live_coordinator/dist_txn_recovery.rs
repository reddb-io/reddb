#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::HashSet;
use std::sync::Weak;
use std::time::Duration;

use reddb_engine::hlc::HlcTimestamp;
use reddb_grpc_proto::dist_txn::{
    AbortRangeRequest, CommitRangeRequest, QueryTxnStatusReply, QueryTxnStatusRequest,
};
use reddb_wire::replication::ChangeRecord;

use super::dist_txn_participant::{
    encode_participant_intent_probe_txn_id, hlc_from_proto, hlc_to_proto, AnchorRecordError,
    DistTxnParticipantEngine, FinalizedRangeDecision, RangeReplicationStamp, STATUS_ABORTED,
    STATUS_COMMITTED, STATUS_PENDING, STATUS_PREPARED, STATUS_STAGING,
};
use super::{node_id_from_identity, now_epoch_ms, LiveClusterCoordinator};
use crate::cluster::dist_txn::{DistTxnError, DistTxnId, DistTxnRecord, DistTxnStatus};
use crate::cluster::ownership::{CollectionId, RangeId};

pub const DEFAULT_RECOVERY_POLL_INTERVAL_MS: u64 = 500;
pub const DEFAULT_RECOVERY_HEARTBEAT_TTL_MS: u64 = 10_000;
pub const DEFAULT_RECOVERY_MAX_TXNS_PER_SWEEP: usize = 64;

pub const ABORT_REASON_HEARTBEAT_EXPIRED: &str = "coordinator_heartbeat_expired";
pub const ABORT_REASON_ORPHAN_MISSING_ANCHOR: &str = "anchor_record_missing_after_ttl";
pub const ABORT_REASON_STAGING_INCOMPLETE: &str = "staging_incomplete_on_recovery";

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

    dispatch_anchor_status_reply(
        coord,
        txn_id,
        anchor_collection,
        anchor_range_id,
        anchor_location,
        participant_collection,
        participant_range_id,
        reply,
        now_ms,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_anchor_status_reply(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    anchor_collection: &str,
    anchor_range_id: u64,
    anchor_location: Option<(String, u64)>,
    participant_collection: &str,
    participant_range_id: u64,
    reply: QueryTxnStatusReply,
    now_ms: u64,
) -> InDoubtResolution {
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
        STATUS_STAGING => {
            resolve_staging_anchor_from_in_doubt(
                coord,
                txn_id,
                anchor_collection,
                anchor_range_id,
                anchor_location,
                reply.heartbeat_expires_at_ms,
                now_ms,
            )
            .await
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

enum StagingParticipantsVerdict {
    AllPrepared { commit_hlc: HlcTimestamp },
    ExplicitAbort,
    MissingIntent,
    Unreachable { reason: String },
}

async fn inspect_staging_participants(
    coord: &LiveClusterCoordinator,
    record: &DistTxnRecord,
    staging_commit_hlc: HlcTimestamp,
) -> StagingParticipantsVerdict {
    if record.participants.is_empty() {
        return StagingParticipantsVerdict::ExplicitAbort;
    }
    let mut max_prepare_hlc = staging_commit_hlc;
    let mut any_missing = false;
    let mut explicit_abort = false;
    for participant in &record.participants {
        match check_participant_intent_state(
            coord,
            record.txn_id,
            &participant.collection,
            participant.range_id,
        )
        .await
        {
            ParticipantIntentState::Prepared { prepare_hlc } => {
                max_prepare_hlc = max_prepare_hlc.max(prepare_hlc);
            }
            ParticipantIntentState::Missing => any_missing = true,
            ParticipantIntentState::Aborted => explicit_abort = true,
            ParticipantIntentState::Unreachable { reason } => {
                return StagingParticipantsVerdict::Unreachable { reason };
            }
        }
    }
    if explicit_abort {
        StagingParticipantsVerdict::ExplicitAbort
    } else if any_missing {
        StagingParticipantsVerdict::MissingIntent
    } else {
        assert!(
            max_prepare_hlc >= staging_commit_hlc,
            "invariant: resolved staging commit_hlc must not precede staging_commit_hlc"
        );
        StagingParticipantsVerdict::AllPrepared {
            commit_hlc: max_prepare_hlc,
        }
    }
}

pub async fn resolve_staging_txn(
    coord: &LiveClusterCoordinator,
    record: &DistTxnRecord,
    now_ms: u64,
) -> InDoubtResolution {
    let staging_commit_hlc = match &record.status {
        DistTxnStatus::Staging { commit_hlc } => *commit_hlc,
        DistTxnStatus::Committed { commit_hlc } => {
            return drive_commit_all_participants(coord, record, *commit_hlc).await;
        }
        DistTxnStatus::Aborted { reason } => {
            return drive_abort_all_participants(coord, record, reason).await;
        }
        DistTxnStatus::Pending => return InDoubtResolution::StillPending,
    };

    let Some((anchor_owner, anchor_epoch)) =
        lookup_range_owner_and_epoch(coord, &record.anchor_collection, record.anchor_range_id)
    else {
        return InDoubtResolution::Deferred {
            reason: format!(
                "staging anchor range {}/{} not found in catalog",
                record.anchor_collection, record.anchor_range_id
            ),
        };
    };
    if anchor_owner != coord.node_id() {
        return InDoubtResolution::Deferred {
            reason: format!(
                "staging txn {} awaits anchor owner `{anchor_owner}` recovery",
                record.txn_id
            ),
        };
    }
    if !coord.supervisor().has_valid_cluster_lease() {
        return InDoubtResolution::Deferred {
            reason: format!(
                "local cluster lease invalid for staging anchor {}/{}",
                record.anchor_collection, record.anchor_range_id
            ),
        };
    }

    match inspect_staging_participants(coord, record, staging_commit_hlc).await {
        StagingParticipantsVerdict::Unreachable { reason } => {
            InDoubtResolution::Deferred { reason }
        }
        StagingParticipantsVerdict::MissingIntent if now_ms < record.heartbeat_expires_at_ms => {
            InDoubtResolution::StillPending
        }
        StagingParticipantsVerdict::ExplicitAbort | StagingParticipantsVerdict::MissingIntent => {
            finalize_staging_abort(
                coord,
                record,
                anchor_epoch,
                ABORT_REASON_STAGING_INCOMPLETE,
                now_ms,
            )
            .await
        }
        StagingParticipantsVerdict::AllPrepared { commit_hlc } => {
            finalize_staging_commit(coord, record, anchor_epoch, commit_hlc, now_ms).await
        }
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
    let mut visited_txns: HashSet<DistTxnId> = HashSet::new();
    let in_doubt = coord.dist_txn_participant().list_in_doubt_txns();
    for item in in_doubt.into_iter().take(limit) {
        stats.inspected += 1;
        visited_txns.insert(item.txn_id);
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
        record_in_doubt_resolution(&mut stats, &resolution);
    }

    let remaining_after_intents = limit.saturating_sub(stats.inspected);
    if remaining_after_intents > 0 {
        sweep_staging_anchors(
            coord,
            now_ms,
            remaining_after_intents,
            &visited_txns,
            &mut stats,
        )
        .await;
    }

    let remaining_budget = limit.saturating_sub(stats.inspected);
    if remaining_budget > 0 {
        sweep_expired_pending_anchors(coord, now_ms, remaining_budget, &mut stats).await;
    }
    stats
}

fn record_in_doubt_resolution(stats: &mut RecoverySweepStats, resolution: &InDoubtResolution) {
    match resolution {
        InDoubtResolution::Committed { .. } => stats.committed += 1,
        InDoubtResolution::Aborted { .. } => stats.aborted += 1,
        InDoubtResolution::AbortedExpired => stats.aborted_expired += 1,
        InDoubtResolution::AbortedOrphan => stats.aborted_orphan += 1,
        InDoubtResolution::StillPending => stats.still_pending += 1,
        InDoubtResolution::Deferred { .. } => stats.deferred += 1,
    }
}

async fn sweep_staging_anchors(
    coord: &LiveClusterCoordinator,
    now_ms: u64,
    budget: usize,
    visited_txns: &HashSet<DistTxnId>,
    stats: &mut RecoverySweepStats,
) {
    let staging_anchors = coord.dist_txn_participant().list_staging_anchors();
    let mut processed = 0usize;
    for record in staging_anchors {
        if processed >= budget {
            break;
        }
        if visited_txns.contains(&record.txn_id) || now_ms < record.heartbeat_expires_at_ms {
            continue;
        }
        let Some((owner_id, _epoch)) =
            lookup_range_owner_and_epoch(coord, &record.anchor_collection, record.anchor_range_id)
        else {
            continue;
        };
        if owner_id != coord.node_id() || !coord.supervisor().has_valid_cluster_lease() {
            continue;
        }
        processed += 1;
        stats.inspected += 1;
        let resolution = resolve_staging_txn(coord, &record, now_ms).await;
        record_in_doubt_resolution(stats, &resolution);
    }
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
            Ok(DistTxnStatus::Pending | DistTxnStatus::Staging { .. }) | Err(_) => {}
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
        Ok(DistTxnStatus::Staging { .. }) => InDoubtResolution::Deferred {
            reason: format!("txn {txn_id} transitioned to staging; deferring to staging recovery"),
        },
        Err(reason) => InDoubtResolution::Deferred { reason },
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ParticipantIntentState {
    Prepared { prepare_hlc: HlcTimestamp },
    Missing,
    Aborted,
    Unreachable { reason: String },
}

async fn resolve_staging_anchor_from_in_doubt(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    anchor_collection: &str,
    anchor_range_id: u64,
    anchor_location: Option<(String, u64)>,
    heartbeat_expires_at_ms: u64,
    now_ms: u64,
) -> InDoubtResolution {
    if now_ms < heartbeat_expires_at_ms {
        return InDoubtResolution::StillPending;
    }
    let Some((anchor_owner, _anchor_epoch)) = anchor_location else {
        return InDoubtResolution::Deferred {
            reason: format!("staging anchor range {anchor_collection}/{anchor_range_id} missing"),
        };
    };
    if anchor_owner != coord.node_id() {
        return InDoubtResolution::Deferred {
            reason: format!(
                "expired staging txn {txn_id} awaits anchor owner `{anchor_owner}` recovery"
            ),
        };
    }
    let Some(record) =
        coord
            .dist_txn_participant()
            .get_anchor_record(anchor_collection, anchor_range_id, txn_id)
    else {
        return InDoubtResolution::Deferred {
            reason: format!(
                "staging anchor record {txn_id} missing on {anchor_collection}/{anchor_range_id}"
            ),
        };
    };
    resolve_staging_txn(coord, &record, now_ms).await
}

async fn check_participant_intent_state(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    collection: &str,
    range_id: u64,
) -> ParticipantIntentState {
    let Some((owner_id, _epoch)) = lookup_range_owner_and_epoch(coord, collection, range_id) else {
        return ParticipantIntentState::Unreachable {
            reason: format!("participant range {collection}/{range_id} not found in catalog"),
        };
    };
    if owner_id == coord.node_id() {
        if !coord.supervisor().has_valid_cluster_lease() {
            return ParticipantIntentState::Unreachable {
                reason: format!("local cluster lease invalid for {collection}/{range_id}"),
            };
        }
        if let Some(decision) = coord
            .dist_txn_participant()
            .range_finalized_decision(collection, range_id, txn_id)
        {
            return match decision {
                FinalizedRangeDecision::Committed { commit_hlc, .. } => {
                    ParticipantIntentState::Prepared {
                        prepare_hlc: commit_hlc,
                    }
                }
                FinalizedRangeDecision::Aborted { .. } => ParticipantIntentState::Aborted,
            };
        }
        if let Some(prepare_hlc) = coord
            .dist_txn_participant()
            .range_prepare_hlc(collection, range_id, txn_id)
        {
            return ParticipantIntentState::Prepared { prepare_hlc };
        }
        return ParticipantIntentState::Missing;
    }

    let Some(peer) = coord.peer_info(&owner_id) else {
        return ParticipantIntentState::Unreachable {
            reason: format!("unknown participant owner peer `{owner_id}`"),
        };
    };
    let sender_hlc = coord.hlc().now().ok().map(hlc_to_proto);
    let req = QueryTxnStatusRequest {
        txn_id: encode_participant_intent_probe_txn_id(txn_id),
        anchor_collection: collection.to_string(),
        anchor_range_id: range_id,
        sender_hlc,
    };
    match coord
        .dist_txn_client()
        .query_txn_status(&peer.grpc_addr, req)
        .await
    {
        Ok(reply) => classify_remote_intent_probe_reply(collection, range_id, reply),
        Err(err) => ParticipantIntentState::Unreachable {
            reason: format!(
                "participant intent probe to `{owner_id}` for {collection}/{range_id} failed: \
                 {err}"
            ),
        },
    }
}

fn classify_remote_intent_probe_reply(
    collection: &str,
    range_id: u64,
    reply: QueryTxnStatusReply,
) -> ParticipantIntentState {
    if !reply.found {
        if reply.status.is_empty() {
            return ParticipantIntentState::Missing;
        }
        return ParticipantIntentState::Unreachable {
            reason: format!(
                "participant probe on {collection}/{range_id} returned {}",
                reply.status
            ),
        };
    }
    match reply.status.as_str() {
        STATUS_PREPARED | STATUS_COMMITTED => ParticipantIntentState::Prepared {
            prepare_hlc: hlc_from_proto(reply.commit_hlc.as_ref()),
        },
        STATUS_ABORTED => ParticipantIntentState::Aborted,
        other => ParticipantIntentState::Unreachable {
            reason: format!(
                "unrecognized participant probe status `{other}` on {collection}/{range_id}"
            ),
        },
    }
}

async fn finalize_staging_commit(
    coord: &LiveClusterCoordinator,
    record: &DistTxnRecord,
    anchor_epoch: u64,
    commit_hlc: HlcTimestamp,
    now_ms: u64,
) -> InDoubtResolution {
    if !commit_hlc.is_zero() && coord.hlc().current() < commit_hlc {
        let _ = coord.hlc().observe(commit_hlc);
    }
    let stamp = RangeReplicationStamp {
        term: coord.supervisor().current_term().max(1),
        lsn: coord
            .local_range_applied_lsn(&record.anchor_collection, record.anchor_range_id)
            .saturating_add(1),
        epoch: anchor_epoch,
    };
    let transition = coord.dist_txn_participant().transition_anchor_record(
        &record.anchor_collection,
        record.anchor_range_id,
        record.txn_id,
        DistTxnStatus::Committed { commit_hlc },
        now_ms,
        stamp,
    );
    match transition {
        Ok((_updated, change_record)) => {
            if let Err(err) = coord
                .replicate_dist_txn_change_records(
                    &record.anchor_collection,
                    record.anchor_range_id,
                    anchor_epoch,
                    vec![change_record],
                )
                .await
            {
                return InDoubtResolution::Deferred {
                    reason: format!("failed to replicate staging anchor commit: {err}"),
                };
            }
            drive_commit_all_participants(coord, record, commit_hlc).await
        }
        Err(AnchorRecordError::Txn(DistTxnError::ConflictingTransition { current, .. })) => {
            match current {
                DistTxnStatus::Committed { commit_hlc: actual } => {
                    drive_commit_all_participants(coord, record, actual).await
                }
                DistTxnStatus::Aborted { reason } => {
                    drive_abort_all_participants(coord, record, &reason).await
                }
                DistTxnStatus::Staging { .. } | DistTxnStatus::Pending => {
                    InDoubtResolution::Deferred {
                        reason: format!(
                            "staging commit transition conflict on txn {}",
                            record.txn_id
                        ),
                    }
                }
            }
        }
        Err(err) => InDoubtResolution::Deferred {
            reason: err.to_string(),
        },
    }
}

async fn finalize_staging_abort(
    coord: &LiveClusterCoordinator,
    record: &DistTxnRecord,
    anchor_epoch: u64,
    reason: &str,
    now_ms: u64,
) -> InDoubtResolution {
    let stamp = RangeReplicationStamp {
        term: coord.supervisor().current_term().max(1),
        lsn: coord
            .local_range_applied_lsn(&record.anchor_collection, record.anchor_range_id)
            .saturating_add(1),
        epoch: anchor_epoch,
    };
    let transition = coord.dist_txn_participant().transition_anchor_record(
        &record.anchor_collection,
        record.anchor_range_id,
        record.txn_id,
        DistTxnStatus::Aborted {
            reason: reason.to_string(),
        },
        now_ms,
        stamp,
    );
    match transition {
        Ok((_updated, change_record)) => {
            if let Err(err) = coord
                .replicate_dist_txn_change_records(
                    &record.anchor_collection,
                    record.anchor_range_id,
                    anchor_epoch,
                    vec![change_record],
                )
                .await
            {
                return InDoubtResolution::Deferred {
                    reason: format!("failed to replicate staging anchor abort: {err}"),
                };
            }
            drive_abort_all_participants(coord, record, reason).await
        }
        Err(AnchorRecordError::Txn(DistTxnError::ConflictingTransition { current, .. })) => {
            match current {
                DistTxnStatus::Committed { commit_hlc } => {
                    drive_commit_all_participants(coord, record, commit_hlc).await
                }
                DistTxnStatus::Aborted { reason: actual } => {
                    drive_abort_all_participants(coord, record, &actual).await
                }
                DistTxnStatus::Staging { .. } | DistTxnStatus::Pending => {
                    InDoubtResolution::Deferred {
                        reason: format!(
                            "staging abort transition conflict on txn {}",
                            record.txn_id
                        ),
                    }
                }
            }
        }
        Err(err) => InDoubtResolution::Deferred {
            reason: err.to_string(),
        },
    }
}

async fn drive_commit_all_participants(
    coord: &LiveClusterCoordinator,
    record: &DistTxnRecord,
    commit_hlc: HlcTimestamp,
) -> InDoubtResolution {
    let mut first_err: Option<String> = None;
    for participant in &record.participants {
        if let Err(err) = drive_commit_on_participant(
            coord,
            record.txn_id,
            &participant.collection,
            participant.range_id,
            commit_hlc,
        )
        .await
        {
            first_err.get_or_insert(err);
        }
    }
    match first_err {
        Some(reason) => InDoubtResolution::Deferred { reason },
        None => InDoubtResolution::Committed { commit_hlc },
    }
}

async fn drive_abort_all_participants(
    coord: &LiveClusterCoordinator,
    record: &DistTxnRecord,
    reason: &str,
) -> InDoubtResolution {
    let mut first_err: Option<String> = None;
    for participant in &record.participants {
        if let Err(err) = drive_abort_on_participant(
            coord,
            record.txn_id,
            &participant.collection,
            participant.range_id,
            reason,
        )
        .await
        {
            first_err.get_or_insert(err);
        }
    }
    match first_err {
        Some(err) => InDoubtResolution::Deferred { reason: err },
        None => InDoubtResolution::Aborted {
            reason: reason.to_string(),
        },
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
    let transition = coord
        .dist_txn_participant()
        .transition_anchor_record_if_pending(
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
    use crate::cluster::dist_txn::{IntentOpKind, ParticipantRange};
    use crate::cluster::live_coordinator::{
        ClusterConfig, ClusterPeerInfo, LiveClusterCoordinator, WireRangeOwnership,
    };
    use crate::cluster::slot::PRODUCTION_HASH_SLOT_COUNT;
    use crate::grpc::GrpcDistTxnService;
    use crate::replication::supervisor::{
        SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
    };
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

    fn install_owned_range(
        coord: &LiveClusterCoordinator,
        collection: &str,
        range_id: u64,
        slot_start: u16,
        slot_end: u16,
        owner_id: &str,
        epoch: u64,
    ) {
        let range = WireRangeOwnership {
            collection: collection.to_string(),
            range_id,
            shard_key_mode: "hash".to_string(),
            slot_start,
            slot_end,
            owner_id: owner_id.to_string(),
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

    fn upsert_staging_anchor_for_test(
        coord: &LiveClusterCoordinator,
        txn_id: DistTxnId,
        start_hlc: HlcTimestamp,
        staging_hlc: HlcTimestamp,
        heartbeat_expires_at_ms: u64,
    ) {
        let _ = coord
            .dist_txn_participant()
            .upsert_anchor_record(
                DistTxnRecord {
                    txn_id,
                    coordinator_node_id: coord.node_id().to_string(),
                    anchor_collection: "accounts".to_string(),
                    anchor_range_id: 1,
                    start_hlc,
                    priority: 10,
                    status: DistTxnStatus::Staging {
                        commit_hlc: staging_hlc,
                    },
                    participants: vec![
                        ParticipantRange {
                            collection: "accounts".to_string(),
                            range_id: 1,
                            expected_epoch: 1,
                        },
                        ParticipantRange {
                            collection: "ledger".to_string(),
                            range_id: 2,
                            expected_epoch: 1,
                        },
                    ],
                    heartbeat_expires_at_ms,
                    updated_at_ms: 20_000,
                },
                RangeReplicationStamp {
                    term: 1,
                    lsn: 1,
                    epoch: 1,
                },
            )
            .expect("upsert staging anchor");
    }

    fn make_two_node_recovery_pair(
        node2_initial_addr: &str,
        node2_live_addr: &str,
        secret: &str,
    ) -> (
        Arc<LiveClusterCoordinator>,
        Arc<LiveClusterCoordinator>,
        Arc<SupervisorNode>,
    ) {
        let rt1 = RedDBRuntime::in_memory().expect("rt1");
        let mut sup1_cfg = SupervisorConfig::from_failover_profile(
            "node-1",
            "http://127.0.0.1:1",
            vec![SupervisorPeer::data("node-2", node2_initial_addr)],
            FailoverProfile::AGGRESSIVE,
        );
        sup1_cfg.mode = SupervisorMode::ShardedCluster;
        sup1_cfg.shared_secret = Some(secret.to_string());
        sup1_cfg.self_fence_on_quorum_loss = false;
        let sup1 = SupervisorNode::new_data(rt1, sup1_cfg);
        let coord1 = LiveClusterCoordinator::new(
            ClusterConfig::new(
                "staging-unreachable-test",
                "node-1",
                "http://127.0.0.1:1",
                "",
                "",
                vec![
                    ClusterPeerInfo::data("node-1", "http://127.0.0.1:1", "", ""),
                    ClusterPeerInfo::data("node-2", node2_initial_addr, "", ""),
                ],
            )
            .with_replication_factor(1)
            .with_default_commit_policy(CommitPolicy::Local)
            .with_distributed_txn(true),
            Arc::clone(&sup1),
        );

        let rt2 = RedDBRuntime::in_memory().expect("rt2");
        let mut sup2_cfg = SupervisorConfig::from_failover_profile(
            "node-2",
            node2_live_addr,
            vec![SupervisorPeer::data("node-1", "http://127.0.0.1:1")],
            FailoverProfile::AGGRESSIVE,
        );
        sup2_cfg.mode = SupervisorMode::ShardedCluster;
        sup2_cfg.shared_secret = Some(secret.to_string());
        sup2_cfg.self_fence_on_quorum_loss = false;
        let sup2 = SupervisorNode::new_data(rt2, sup2_cfg);
        let coord2 = LiveClusterCoordinator::new(
            ClusterConfig::new(
                "staging-unreachable-test",
                "node-2",
                node2_live_addr,
                "",
                "",
                vec![
                    ClusterPeerInfo::data("node-1", "http://127.0.0.1:1", "", ""),
                    ClusterPeerInfo::data("node-2", node2_live_addr, "", ""),
                ],
            )
            .with_replication_factor(1)
            .with_default_commit_policy(CommitPolicy::Local)
            .with_distributed_txn(true),
            Arc::clone(&sup2),
        );

        for coord in [&coord1, &coord2] {
            install_owned_range(coord, "accounts", 1, 0, 8192, "node-1", 1);
            install_owned_range(
                coord,
                "ledger",
                2,
                0,
                PRODUCTION_HASH_SLOT_COUNT,
                "node-2",
                1,
            );
        }
        (coord1, coord2, sup2)
    }

    #[tokio::test]
    async fn dist_txn_crash_staging_all_participants_prepared_recovers_committed() {
        let coord = test_coordinator("node-1");
        install_local_range(&coord, "accounts", 1, 0, 8192, 1);
        install_local_range(&coord, "ledger", 2, 0, PRODUCTION_HASH_SLOT_COUNT, 1);

        let txn_id = DistTxnId::from_u128(0x57A1);
        let start_hlc = coord.hlc().now().expect("start hlc");
        let prep1 = coord.dist_txn_prepare_range(build_prepare_request(
            txn_id, "accounts", 1, 1, "accounts", 1, start_hlc, b"acct-1", 30_000,
        ));
        let prep2 = coord.dist_txn_prepare_range(build_prepare_request(
            txn_id, "ledger", 2, 1, "accounts", 1, start_hlc, b"led-2", 30_000,
        ));
        assert!(prep1.prepared && prep2.prepared);
        let max_prep = hlc_from_proto(prep1.prepare_hlc.as_ref())
            .max(hlc_from_proto(prep2.prepare_hlc.as_ref()));
        let staging_hlc = HlcTimestamp::new(max_prep.physical_ms.saturating_add(10), 0);
        upsert_staging_anchor_for_test(&coord, txn_id, start_hlc, staging_hlc, 30_000);

        let stats = sweep_in_doubt_intents(&coord, 30_001).await;
        assert_eq!(stats.committed, 2);
        assert_eq!(stats.aborted, 0);
        assert_eq!(
            coord
                .dist_txn_participant()
                .get_anchor_record("accounts", 1, txn_id)
                .expect("anchor exists")
                .status,
            DistTxnStatus::Committed {
                commit_hlc: staging_hlc,
            }
        );
        for (coll, rid) in [("accounts", 1u64), ("ledger", 2u64)] {
            assert_eq!(
                coord
                    .dist_txn_participant()
                    .range_active_intent_count(coll, rid),
                0
            );
            assert!(matches!(
                coord
                    .dist_txn_participant()
                    .range_finalized_decision(coll, rid, txn_id),
                Some(FinalizedRangeDecision::Committed { commit_hlc, .. })
                    if commit_hlc == staging_hlc
            ));
        }
    }

    #[tokio::test]
    async fn dist_txn_crash_staging_missing_participant_intent_recovers_aborted() {
        let coord = test_coordinator("node-1");
        install_local_range(&coord, "accounts", 1, 0, 8192, 1);
        install_local_range(&coord, "ledger", 2, 0, PRODUCTION_HASH_SLOT_COUNT, 1);

        let txn_id = DistTxnId::from_u128(0x57A2);
        let start_hlc = coord.hlc().now().expect("start hlc");
        let prep1 = coord.dist_txn_prepare_range(build_prepare_request(
            txn_id,
            "accounts",
            1,
            1,
            "accounts",
            1,
            start_hlc,
            b"acct-partial",
            30_000,
        ));
        assert!(prep1.prepared);
        let staging_hlc = HlcTimestamp::new(start_hlc.physical_ms.saturating_add(10), 0);
        upsert_staging_anchor_for_test(&coord, txn_id, start_hlc, staging_hlc, 30_000);

        // Before heartbeat expiry, stays Staging (does not race with live Phase 1).
        let before = sweep_in_doubt_intents(&coord, 25_000).await;
        assert_eq!(before.still_pending, 1);
        assert!(coord
            .dist_txn_participant()
            .get_anchor_record("accounts", 1, txn_id)
            .expect("anchor exists")
            .status
            .is_staging());

        // Past expiry, missing ledger/2 intent forces Staging -> Aborted and zero partial commit.
        let after = sweep_in_doubt_intents(&coord, 30_001).await;
        assert_eq!(after.aborted, 1);
        assert_eq!(after.committed, 0);
        assert_eq!(
            coord
                .dist_txn_participant()
                .get_anchor_record("accounts", 1, txn_id)
                .expect("anchor exists")
                .status,
            DistTxnStatus::Aborted {
                reason: ABORT_REASON_STAGING_INCOMPLETE.to_string(),
            }
        );
        assert_eq!(
            coord
                .dist_txn_participant()
                .range_active_intent_count("accounts", 1),
            0
        );
        assert!(matches!(
            coord
                .dist_txn_participant()
                .range_finalized_decision("accounts", 1, txn_id),
            Some(FinalizedRangeDecision::Aborted { ref reason })
                if reason == ABORT_REASON_STAGING_INCOMPLETE
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dist_txn_crash_staging_unreachable_participant_stays_staging_and_retries() {
        let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind live node-2");
        let live_addr2 = format!("http://{}", listener2.local_addr().expect("addr2"));
        let dead_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind dead port");
        let dead_addr2 = format!("http://{}", dead_listener.local_addr().expect("dead addr"));
        drop(dead_listener);

        let (coord1, coord2, sup2) =
            make_two_node_recovery_pair(&dead_addr2, &live_addr2, "staging-recovery-secret");

        let txn_id = DistTxnId::from_u128(0x57A3);
        let start_hlc = coord1.hlc().now().expect("start hlc");
        let prep1 = coord1.dist_txn_prepare_range(build_prepare_request(
            txn_id, "accounts", 1, 1, "accounts", 1, start_hlc, b"k1", 30_000,
        ));
        let prep2 = coord2.dist_txn_prepare_range(build_prepare_request(
            txn_id, "ledger", 2, 1, "accounts", 1, start_hlc, b"k2", 30_000,
        ));
        assert!(prep1.prepared && prep2.prepared);
        let max_prep = hlc_from_proto(prep1.prepare_hlc.as_ref())
            .max(hlc_from_proto(prep2.prepare_hlc.as_ref()));
        let staging_hlc = HlcTimestamp::new(max_prep.physical_ms.saturating_add(10), 0);
        upsert_staging_anchor_for_test(&coord1, txn_id, start_hlc, staging_hlc, 30_000);

        // While node-2 is unreachable, sweep MUST remain Staging (never commit or abort).
        let unreachable_stats = sweep_in_doubt_intents(&coord1, 50_000).await;
        assert_eq!(unreachable_stats.deferred, 1);
        assert_eq!(unreachable_stats.committed, 0);
        assert_eq!(unreachable_stats.aborted, 0);
        assert_eq!(
            coord1
                .dist_txn_participant()
                .get_anchor_record("accounts", 1, txn_id)
                .expect("anchor exists")
                .status,
            DistTxnStatus::Staging {
                commit_hlc: staging_hlc,
            }
        );
        assert_eq!(
            coord1
                .dist_txn_participant()
                .range_active_intent_count("accounts", 1),
            1
        );

        // Once node-2 becomes reachable over gRPC, retry confirms intent and commits both nodes.
        let server2_task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(GrpcDistTxnService::new(sup2).into_server())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener2))
                .await;
        });
        coord1.peers.write().insert(
            "node-2".to_string(),
            ClusterPeerInfo::data("node-2", &live_addr2, "", ""),
        );

        let recovered_stats = sweep_in_doubt_intents(&coord1, 55_000).await;
        assert_eq!(recovered_stats.committed, 1);
        assert_eq!(recovered_stats.deferred, 0);
        assert_eq!(
            coord1
                .dist_txn_participant()
                .get_anchor_record("accounts", 1, txn_id)
                .expect("anchor exists")
                .status,
            DistTxnStatus::Committed {
                commit_hlc: staging_hlc,
            }
        );
        assert!(matches!(
            coord2
                .dist_txn_participant()
                .range_finalized_decision("ledger", 2, txn_id),
            Some(FinalizedRangeDecision::Committed { commit_hlc, .. })
                if commit_hlc == staging_hlc
        ));
        server2_task.abort();
    }
}
