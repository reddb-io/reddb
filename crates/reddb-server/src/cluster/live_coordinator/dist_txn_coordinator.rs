#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use crate::server_ports::RedDBRuntimeServerExt;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;
use reddb_engine::hlc::HlcTimestamp;
use reddb_grpc_proto::dist_txn::{
    AbortRangeRequest, CommitRangeRequest, PrepareRangeReply, PrepareRangeRequest, WriteIntentProto,
};
use reddb_types::Value;
use reddb_wire::replication::range_bookmark::RangeCausalBookmark;
use tokio::task::JoinSet;

use super::dist_txn_participant::{
    hlc_from_proto, hlc_to_proto, RangeReplicationStamp, ERR_CODE_LOCK_CONTENTION,
    ERR_CODE_WAIT_DIE_CONFLICT,
};
use super::dist_txn_recovery::{resolve_blocking_intent_if_decided, InDoubtResolution};
use super::{
    encode_values_json, node_id_from_identity, now_epoch_ms, ForwardedIdentitySnapshot,
    LiveClusterCoordinator,
};
use crate::cluster::dist_txn::{
    DistTxnId, DistTxnRecord, DistTxnStatus, IntentOpKind, ParticipantRange,
    MAX_ABORT_REASON_BYTES, MAX_INTENT_KEY_BYTES, MAX_INTENT_PAYLOAD_BYTES,
    MAX_PARTICIPANTS_PER_TXN,
};
use crate::cluster::ownership::{CollectionId, RangeId};

pub const DEFAULT_TXN_HEARTBEAT_TTL_MS: u64 = 10_000;
pub const MAX_BUFFERED_LEGS_PER_TXN: usize = 4_096;
pub const DEFAULT_DIST_TXN_PRIORITY: u32 = 10;
pub const ENV_DIST_TXN_PARALLEL_COMMITS: &str = "REDDB_CLUSTER_DIST_TXN_PARALLEL_COMMITS";

const PARALLEL_COMMIT_STAGING_HEADROOM_MS: u64 = 25;
const PARALLEL_COMMIT_LOGICAL_HEADROOM: u32 = 1_024;
const PARALLEL_COMMIT_LOGICAL_SAFE_CEILING: u32 = u32::MAX - 4_096;

const _: () = assert!(DEFAULT_TXN_HEARTBEAT_TTL_MS > 0);
const _: () = assert!(MAX_BUFFERED_LEGS_PER_TXN >= MAX_PARTICIPANTS_PER_TXN);
const _: () = assert!(PARALLEL_COMMIT_STAGING_HEADROOM_MS > 0);
const _: () = assert!(PARALLEL_COMMIT_LOGICAL_HEADROOM > 0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistTxnState {
    Active,
    Preparing,
    Committed,
    Aborted,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BufferedDistWritePayload {
    Sql { sql: String, params: Vec<Value> },
    RawBytes(Vec<u8>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct BufferedDistWriteLeg {
    pub collection: String,
    pub range_id: u64,
    pub expected_epoch: u64,
    pub owner_id: String,
    pub key: Vec<u8>,
    pub op_kind: IntentOpKind,
    pub payload: BufferedDistWritePayload,
}

impl BufferedDistWriteLeg {
    #[allow(clippy::too_many_arguments)]
    pub fn sql(
        collection: impl Into<String>,
        range_id: u64,
        expected_epoch: u64,
        owner_id: impl Into<String>,
        key: Vec<u8>,
        op_kind: IntentOpKind,
        sql: impl Into<String>,
        params: Vec<Value>,
    ) -> Self {
        Self {
            collection: collection.into(),
            range_id,
            expected_epoch,
            owner_id: owner_id.into(),
            key,
            op_kind,
            payload: BufferedDistWritePayload::Sql {
                sql: sql.into(),
                params,
            },
        }
    }

    pub fn raw_bytes(
        collection: impl Into<String>,
        range_id: u64,
        expected_epoch: u64,
        owner_id: impl Into<String>,
        key: Vec<u8>,
        op_kind: IntentOpKind,
        bytes: Vec<u8>,
    ) -> Self {
        Self {
            collection: collection.into(),
            range_id,
            expected_epoch,
            owner_id: owner_id.into(),
            key,
            op_kind,
            payload: BufferedDistWritePayload::RawBytes(bytes),
        }
    }

    pub fn encode_intent_payload(&self) -> Result<Vec<u8>, String> {
        let encoded = match &self.payload {
            BufferedDistWritePayload::RawBytes(bytes) => bytes.clone(),
            BufferedDistWritePayload::Sql { sql, params } => {
                let params_json = encode_values_json(params).map_err(|err| err.to_string())?;
                let sql_len = u32::try_from(sql.len())
                    .map_err(|_| "distributed txn SQL payload length overflow".to_string())?;
                let mut buf = Vec::with_capacity(4 + sql.len() + params_json.len());
                buf.extend_from_slice(&sql_len.to_le_bytes());
                buf.extend_from_slice(sql.as_bytes());
                buf.extend_from_slice(&params_json);
                buf
            }
        };
        if encoded.len() > MAX_INTENT_PAYLOAD_BYTES {
            return Err(format!(
                "distributed txn intent payload length {} exceeds limit \
                 {MAX_INTENT_PAYLOAD_BYTES}",
                encoded.len()
            ));
        }
        Ok(encoded)
    }
}

#[derive(Debug, Clone)]
pub struct ActiveDistTxn {
    pub txn_id: DistTxnId,
    pub start_hlc: HlcTimestamp,
    pub priority: u32,
    pub buffered_legs: Vec<BufferedDistWriteLeg>,
    pub state: DistTxnState,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DistTxnCommitOutcome {
    pub txn_id: DistTxnId,
    pub anchor_collection: String,
    pub anchor_range_id: u64,
    pub commit_hlc: HlcTimestamp,
    pub participants_committed: usize,
    pub statements_applied: usize,
    pub bookmark: Option<RangeCausalBookmark>,
}

#[derive(Debug)]
pub struct DistTxnCoordinator {
    active: Mutex<HashMap<u64, ActiveDistTxn>>,
    shadow_single_range_legs: Mutex<HashMap<u64, Vec<BufferedDistWriteLeg>>>,
    next_txn_seq: AtomicU64,
    node_salt: u64,
    heartbeat_ttl_ms: u64,
    parallel_commits: AtomicBool,
    parallel_commits_total: AtomicU64,
}

impl DistTxnCoordinator {
    pub fn new(node_id: &str) -> Self {
        let digest = blake3::hash(node_id.as_bytes());
        let salt_bytes: [u8; 8] = digest.as_bytes()[..8]
            .try_into()
            .expect("invariant: blake3 digest has 32 bytes");
        let parallel_commits = parse_parallel_commits_flag(
            std::env::var(ENV_DIST_TXN_PARALLEL_COMMITS).ok().as_deref(),
        );
        Self {
            active: Mutex::new(HashMap::new()),
            shadow_single_range_legs: Mutex::new(HashMap::new()),
            next_txn_seq: AtomicU64::new(1),
            node_salt: u64::from_le_bytes(salt_bytes),
            heartbeat_ttl_ms: DEFAULT_TXN_HEARTBEAT_TTL_MS,
            parallel_commits: AtomicBool::new(parallel_commits),
            parallel_commits_total: AtomicU64::new(0),
        }
    }

    pub fn with_heartbeat_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.heartbeat_ttl_ms = ttl_ms.max(100);
        self
    }

    pub fn heartbeat_ttl_ms(&self) -> u64 {
        self.heartbeat_ttl_ms
    }

    pub fn set_parallel_commits(&self, enabled: bool) {
        self.parallel_commits.store(enabled, Ordering::Relaxed);
    }

    pub fn parallel_commits_enabled(&self) -> bool {
        self.parallel_commits.load(Ordering::Relaxed)
    }

    pub fn parallel_commits_count(&self) -> u64 {
        self.parallel_commits_total.load(Ordering::Relaxed)
    }

    pub fn allocate_txn_id(&self, now_ms: u64) -> DistTxnId {
        let seq = self.next_txn_seq.fetch_add(1, Ordering::Relaxed);
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"reddb.dist_txn_id.v1");
        hasher.update(&self.node_salt.to_le_bytes());
        hasher.update(&now_ms.to_le_bytes());
        hasher.update(&seq.to_le_bytes());
        let digest = hasher.finalize();
        let bytes: [u8; DistTxnId::BYTE_LEN] = digest.as_bytes()[..DistTxnId::BYTE_LEN]
            .try_into()
            .expect("invariant: blake3 digest has 32 bytes");
        DistTxnId::from_bytes(bytes)
    }

    pub fn has_active_txn(&self, conn_id: u64) -> bool {
        self.active.lock().contains_key(&conn_id)
    }

    pub fn active_txn_count(&self) -> usize {
        self.active.lock().len()
    }

    pub fn active_txn_snapshot(&self, conn_id: u64) -> Option<ActiveDistTxn> {
        self.active.lock().get(&conn_id).cloned()
    }

    pub fn record_single_range_shadow_leg(&self, conn_id: u64, leg: BufferedDistWriteLeg) {
        let mut shadows = self.shadow_single_range_legs.lock();
        let entry = shadows.entry(conn_id).or_default();
        if entry.len() < MAX_BUFFERED_LEGS_PER_TXN {
            entry.push(leg);
        }
    }

    pub fn clear_shadow_legs(&self, conn_id: u64) {
        self.shadow_single_range_legs.lock().remove(&conn_id);
    }

    pub fn begin_or_upgrade_txn(&self, conn_id: u64, start_hlc: HlcTimestamp) -> DistTxnId {
        let mut active = self.active.lock();
        if let Some(existing) = active.get(&conn_id) {
            return existing.txn_id;
        }
        let promoted_legs = self
            .shadow_single_range_legs
            .lock()
            .remove(&conn_id)
            .unwrap_or_default();
        let created_at_ms = now_epoch_ms().max(1);
        let txn_id = self.allocate_txn_id(created_at_ms);
        active.insert(
            conn_id,
            ActiveDistTxn {
                txn_id,
                start_hlc,
                priority: DEFAULT_DIST_TXN_PRIORITY,
                buffered_legs: promoted_legs,
                state: DistTxnState::Active,
                created_at_ms,
            },
        );
        txn_id
    }

    pub fn stage_write_leg(
        &self,
        conn_id: u64,
        leg: BufferedDistWriteLeg,
    ) -> Result<usize, String> {
        validate_buffered_leg(&leg)?;
        let mut active = self.active.lock();
        let txn = active
            .get_mut(&conn_id)
            .ok_or_else(|| format!("no active distributed transaction for connection {conn_id}"))?;
        if txn.state != DistTxnState::Active {
            return Err(format!(
                "distributed transaction {} is in state {:?} and cannot stage writes",
                txn.txn_id, txn.state
            ));
        }
        if txn.buffered_legs.len() >= MAX_BUFFERED_LEGS_PER_TXN {
            return Err(format!(
                "distributed transaction {} exceeded max buffered write legs \
                 ({MAX_BUFFERED_LEGS_PER_TXN})",
                txn.txn_id
            ));
        }
        let mut participants: BTreeSet<(&str, u64)> = txn
            .buffered_legs
            .iter()
            .map(|existing| (existing.collection.as_str(), existing.range_id))
            .collect();
        participants.insert((leg.collection.as_str(), leg.range_id));
        if participants.len() > MAX_PARTICIPANTS_PER_TXN {
            return Err(format!(
                "distributed transaction {} exceeds max participant ranges \
                 ({MAX_PARTICIPANTS_PER_TXN})",
                txn.txn_id
            ));
        }
        txn.buffered_legs.push(leg);
        Ok(txn.buffered_legs.len())
    }

    pub fn take_active_txn(&self, conn_id: u64) -> Option<ActiveDistTxn> {
        self.clear_shadow_legs(conn_id);
        self.active.lock().remove(&conn_id)
    }

    pub async fn abort_active_txn(
        &self,
        coord: &LiveClusterCoordinator,
        conn_id: u64,
        reason: &str,
    ) {
        self.clear_shadow_legs(conn_id);
        let Some(mut txn) = self.active.lock().remove(&conn_id) else {
            return;
        };
        let was_preparing = txn.state == DistTxnState::Preparing;
        txn.state = DistTxnState::Aborted;
        if !was_preparing || txn.buffered_legs.is_empty() {
            return;
        }
        if let Ok(participants) = group_buffered_legs(coord, &txn.buffered_legs) {
            let anchor = select_anchor_participant(&participants, coord.node_id());
            let prepared_list: Vec<(String, u64, String)> = participants
                .iter()
                .map(|p| (p.collection.clone(), p.range_id, p.owner_id.clone()))
                .collect();
            abort_after_prepare_failure(
                coord,
                txn.txn_id,
                anchor,
                &prepared_list,
                reason,
                now_epoch_ms().max(txn.created_at_ms),
            )
            .await;
        }
    }
}

#[derive(Debug, Clone)]
struct GroupedParticipant {
    collection: String,
    range_id: u64,
    expected_epoch: u64,
    owner_id: String,
    legs: Vec<BufferedDistWriteLeg>,
}

pub async fn execute_2pc_commit(
    coord: &LiveClusterCoordinator,
    mut txn: ActiveDistTxn,
) -> Result<DistTxnCommitOutcome, String> {
    if txn.buffered_legs.is_empty() {
        return Err("distributed transaction has no buffered write legs".to_string());
    }
    let participants = group_buffered_legs(coord, &txn.buffered_legs)?;
    let anchor = select_anchor_participant(&participants, coord.node_id()).clone();
    let now_ms = now_epoch_ms().max(txn.created_at_ms);
    let expires_at_ms = now_ms.saturating_add(coord.dist_txn_coordinator().heartbeat_ttl_ms());

    txn.state = DistTxnState::Preparing;
    let use_parallel_commits =
        coord.dist_txn_coordinator().parallel_commits_enabled() && participants.len() >= 2;
    if use_parallel_commits {
        execute_2pc_parallel_commit(coord, txn, anchor, participants, now_ms, expires_at_ms).await
    } else {
        execute_2pc_classic_commit(coord, txn, anchor, participants, now_ms, expires_at_ms).await
    }
}

async fn execute_2pc_classic_commit(
    coord: &LiveClusterCoordinator,
    mut txn: ActiveDistTxn,
    anchor: GroupedParticipant,
    participants: Vec<GroupedParticipant>,
    now_ms: u64,
    expires_at_ms: u64,
) -> Result<DistTxnCommitOutcome, String> {
    persist_anchor_record(
        coord,
        &txn,
        &anchor,
        &participants,
        DistTxnStatus::Pending,
        now_ms,
        expires_at_ms,
    )
    .await?;

    let phase1 =
        run_phase1_parallel_prepare(coord, &txn, &anchor, &participants, expires_at_ms).await;
    let max_prepare_hlc = match phase1 {
        Ok(hlc) => hlc,
        Err((reason, prepared)) => {
            txn.state = DistTxnState::Aborted;
            abort_after_prepare_failure(
                coord,
                txn.txn_id,
                &anchor,
                &prepared,
                &reason,
                now_epoch_ms().max(now_ms),
            )
            .await;
            return Err(format!("2PC prepare aborted txn {}: {reason}", txn.txn_id));
        }
    };

    if !max_prepare_hlc.is_zero() && coord.hlc().current() < max_prepare_hlc {
        coord
            .hlc()
            .observe(max_prepare_hlc)
            .map_err(|err| format!("coordinator HLC observe error at commit: {err}"))?;
    }
    let ticked = coord
        .hlc()
        .now()
        .map_err(|err| format!("coordinator HLC error at commit: {err}"))?;
    let commit_hlc = txn.start_hlc.max(max_prepare_hlc).max(ticked);
    assert!(
        commit_hlc >= txn.start_hlc && commit_hlc >= max_prepare_hlc,
        "invariant: commit_hlc must dominate start_hlc and all prepare_hlc values"
    );

    persist_committed_anchor(
        coord,
        txn.txn_id,
        &anchor,
        commit_hlc,
        now_epoch_ms().max(now_ms),
    )
    .await?;
    txn.state = DistTxnState::Committed;

    let phase2_res = run_phase2_parallel_commit(coord, txn.txn_id, commit_hlc, &participants).await;
    finalize_2pc_outcome(
        coord,
        txn.txn_id,
        anchor,
        &participants,
        commit_hlc,
        phase2_res,
    )
}

async fn execute_2pc_parallel_commit(
    coord: &LiveClusterCoordinator,
    mut txn: ActiveDistTxn,
    anchor: GroupedParticipant,
    participants: Vec<GroupedParticipant>,
    now_ms: u64,
    expires_at_ms: u64,
) -> Result<DistTxnCommitOutcome, String> {
    let staging_hlc = compute_provisional_staging_hlc(coord, txn.start_hlc)?;

    let (anchor_res, phase1_res) = tokio::join!(
        persist_anchor_record(
            coord,
            &txn,
            &anchor,
            &participants,
            DistTxnStatus::Staging {
                commit_hlc: staging_hlc,
            },
            now_ms,
            expires_at_ms,
        ),
        run_phase1_parallel_prepare(coord, &txn, &anchor, &participants, expires_at_ms),
    );

    let max_prepare_hlc = match resolve_parallel_phase1(
        coord,
        txn.txn_id,
        &anchor,
        &participants,
        now_ms,
        anchor_res,
        phase1_res,
    )
    .await
    {
        Ok(hlc) => hlc,
        Err(err) => {
            txn.state = DistTxnState::Aborted;
            return Err(err);
        }
    };

    let commit_hlc = staging_hlc.max(max_prepare_hlc);
    if !commit_hlc.is_zero() && coord.hlc().current() < commit_hlc {
        coord
            .hlc()
            .observe(commit_hlc)
            .map_err(|err| format!("coordinator HLC observe error at commit: {err}"))?;
    }
    assert!(
        commit_hlc >= txn.start_hlc && commit_hlc >= max_prepare_hlc && commit_hlc >= staging_hlc,
        "invariant: commit_hlc must dominate start_hlc, staging_hlc, and all prepare_hlc values"
    );

    let phase2_res = complete_parallel_commit_phase2(
        coord,
        &mut txn,
        &anchor,
        &participants,
        staging_hlc,
        commit_hlc,
        now_ms,
    )
    .await?;

    finalize_2pc_outcome(
        coord,
        txn.txn_id,
        anchor,
        &participants,
        commit_hlc,
        phase2_res,
    )
}

async fn resolve_parallel_phase1(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    anchor: &GroupedParticipant,
    participants: &[GroupedParticipant],
    now_ms: u64,
    anchor_res: Result<(), String>,
    phase1_res: Result<HlcTimestamp, (String, Vec<(String, u64, String)>)>,
) -> Result<HlcTimestamp, String> {
    match (anchor_res, phase1_res) {
        (Ok(()), Ok(max_prepare_hlc)) => Ok(max_prepare_hlc),
        (Ok(()), Err((reason, prepared))) => {
            abort_after_prepare_failure(
                coord,
                txn_id,
                anchor,
                &prepared,
                &reason,
                now_epoch_ms().max(now_ms),
            )
            .await;
            Err(format!("2PC prepare aborted txn {txn_id}: {reason}"))
        }
        (Err(anchor_err), Ok(_)) => {
            let all_prepared: Vec<(String, u64, String)> = participants
                .iter()
                .map(|p| (p.collection.clone(), p.range_id, p.owner_id.clone()))
                .collect();
            abort_after_prepare_failure(
                coord,
                txn_id,
                anchor,
                &all_prepared,
                &anchor_err,
                now_epoch_ms().max(now_ms),
            )
            .await;
            Err(format!(
                "2PC staging anchor failed for txn {txn_id}: {anchor_err}"
            ))
        }
        (Err(anchor_err), Err((reason, prepared))) => {
            let combined = format!("{reason}; staging anchor failed: {anchor_err}");
            abort_after_prepare_failure(
                coord,
                txn_id,
                anchor,
                &prepared,
                &combined,
                now_epoch_ms().max(now_ms),
            )
            .await;
            Err(format!("2PC prepare aborted txn {txn_id}: {combined}"))
        }
    }
}

async fn complete_parallel_commit_phase2(
    coord: &LiveClusterCoordinator,
    txn: &mut ActiveDistTxn,
    anchor: &GroupedParticipant,
    participants: &[GroupedParticipant],
    staging_hlc: HlcTimestamp,
    commit_hlc: HlcTimestamp,
    now_ms: u64,
) -> Result<(Vec<(String, u64)>, usize, Option<String>), String> {
    if commit_hlc == staging_hlc {
        coord
            .dist_txn_coordinator()
            .parallel_commits_total
            .fetch_add(1, Ordering::Relaxed);
        txn.state = DistTxnState::Committed;
        let (anchor_finalize_res, phase2_res) = tokio::join!(
            persist_committed_anchor(
                coord,
                txn.txn_id,
                anchor,
                commit_hlc,
                now_epoch_ms().max(now_ms),
            ),
            run_phase2_parallel_commit(coord, txn.txn_id, commit_hlc, participants),
        );
        if let Err(err) = anchor_finalize_res {
            tracing::warn!(
                target: "reddb::cluster::dist_txn",
                txn_id = %txn.txn_id,
                %commit_hlc,
                error = %err,
                "parallel commit Staging -> Committed anchor finalization deferred to recovery"
            );
        }
        return Ok(phase2_res);
    }

    persist_committed_anchor(
        coord,
        txn.txn_id,
        anchor,
        commit_hlc,
        now_epoch_ms().max(now_ms),
    )
    .await?;
    txn.state = DistTxnState::Committed;
    Ok(run_phase2_parallel_commit(coord, txn.txn_id, commit_hlc, participants).await)
}

fn finalize_2pc_outcome(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    anchor: GroupedParticipant,
    participants: &[GroupedParticipant],
    commit_hlc: HlcTimestamp,
    phase2_res: (Vec<(String, u64)>, usize, Option<String>),
) -> Result<DistTxnCommitOutcome, String> {
    let (committed_ranges, statements_applied, sql_err) = phase2_res;
    if let Some(err) = sql_err {
        return Err(format!(
            "2PC txn {txn_id} committed on anchor at {commit_hlc} but SQL apply failed: {err}"
        ));
    }

    let participant_coords: Vec<(&str, u64, u64)> = participants
        .iter()
        .map(|p| (p.collection.as_str(), p.range_id, p.expected_epoch))
        .collect();
    let bookmark = super::e2e_wiring::finalize_2pc_commit_hlc_and_bookmark(
        coord,
        &anchor.collection,
        anchor.range_id,
        &participant_coords,
        &committed_ranges,
        commit_hlc,
    );

    Ok(DistTxnCommitOutcome {
        txn_id,
        anchor_collection: anchor.collection,
        anchor_range_id: anchor.range_id,
        commit_hlc,
        participants_committed: committed_ranges.len(),
        statements_applied,
        bookmark,
    })
}

fn parse_parallel_commits_flag(raw: Option<&str>) -> bool {
    match raw.map(str::trim) {
        Some(value)
            if value.eq_ignore_ascii_case("false")
                || value == "0"
                || value.eq_ignore_ascii_case("no")
                || value.eq_ignore_ascii_case("off") =>
        {
            false
        }
        _ => true,
    }
}

fn compute_provisional_staging_hlc(
    coord: &LiveClusterCoordinator,
    start_hlc: HlcTimestamp,
) -> Result<HlcTimestamp, String> {
    let ticked = coord
        .hlc()
        .now()
        .map_err(|err| format!("coordinator HLC error before staging: {err}"))?;
    let base = start_hlc.max(ticked);
    let max_headroom_ms = coord.hlc().max_offset_ms() / 10;
    let headroom_ms = PARALLEL_COMMIT_STAGING_HEADROOM_MS.min(max_headroom_ms);
    let wall_target_ms = now_epoch_ms().saturating_add(headroom_ms);
    let staging_hlc = if wall_target_ms > base.physical_ms {
        HlcTimestamp::new(wall_target_ms, 0)
    } else if let Some(logical) = base
        .logical
        .checked_add(PARALLEL_COMMIT_LOGICAL_HEADROOM)
        .filter(|&l| l <= PARALLEL_COMMIT_LOGICAL_SAFE_CEILING)
    {
        HlcTimestamp::new(base.physical_ms, logical)
    } else {
        base
    };
    assert!(
        staging_hlc >= start_hlc && staging_hlc >= ticked,
        "invariant: provisional staging_hlc must dominate start_hlc and ticked HLC"
    );
    Ok(staging_hlc)
}

fn validate_buffered_leg(leg: &BufferedDistWriteLeg) -> Result<(), String> {
    if leg.collection.is_empty() {
        return Err("buffered distributed write leg collection must not be empty".to_string());
    }
    if leg.key.is_empty() {
        return Err("buffered distributed write leg key must not be empty".to_string());
    }
    if leg.key.len() > MAX_INTENT_KEY_BYTES {
        return Err(format!(
            "buffered distributed write leg key length {} exceeds limit {MAX_INTENT_KEY_BYTES}",
            leg.key.len()
        ));
    }
    let _ = leg.encode_intent_payload()?;
    Ok(())
}

fn group_buffered_legs(
    coord: &LiveClusterCoordinator,
    legs: &[BufferedDistWriteLeg],
) -> Result<Vec<GroupedParticipant>, String> {
    let mut grouped: BTreeMap<(String, u64), GroupedParticipant> = BTreeMap::new();
    let catalog = coord.catalog.read();
    for leg in legs {
        validate_buffered_leg(leg)?;
        let owner_id = CollectionId::new(&leg.collection)
            .ok()
            .and_then(|cid| catalog.range(&cid, RangeId::new(leg.range_id)))
            .map(|range| node_id_from_identity(range.owner()))
            .unwrap_or_else(|| leg.owner_id.clone());
        let key = (leg.collection.clone(), leg.range_id);
        match grouped.get_mut(&key) {
            Some(existing) => {
                if existing.expected_epoch != leg.expected_epoch {
                    return Err(format!(
                        "conflicting expected_epoch for {}/{}: {} vs {}",
                        leg.collection, leg.range_id, existing.expected_epoch, leg.expected_epoch
                    ));
                }
                existing.legs.push(leg.clone());
            }
            None => {
                grouped.insert(
                    key,
                    GroupedParticipant {
                        collection: leg.collection.clone(),
                        range_id: leg.range_id,
                        expected_epoch: leg.expected_epoch,
                        owner_id,
                        legs: vec![leg.clone()],
                    },
                );
            }
        }
    }
    if grouped.len() > MAX_PARTICIPANTS_PER_TXN {
        return Err(format!(
            "participant range count {} exceeds limit {MAX_PARTICIPANTS_PER_TXN}",
            grouped.len()
        ));
    }
    Ok(grouped.into_values().collect())
}

fn select_anchor_participant<'a>(
    participants: &'a [GroupedParticipant],
    local_node_id: &str,
) -> &'a GroupedParticipant {
    participants
        .iter()
        .find(|p| p.owner_id == local_node_id)
        .unwrap_or_else(|| {
            participants
                .first()
                .expect("invariant: non-empty participant list has an anchor")
        })
}

async fn persist_anchor_record(
    coord: &LiveClusterCoordinator,
    txn: &ActiveDistTxn,
    anchor: &GroupedParticipant,
    participants: &[GroupedParticipant],
    status: DistTxnStatus,
    now_ms: u64,
    heartbeat_expires_at_ms: u64,
) -> Result<(), String> {
    let record = DistTxnRecord {
        txn_id: txn.txn_id,
        coordinator_node_id: coord.node_id().to_string(),
        anchor_collection: anchor.collection.clone(),
        anchor_range_id: anchor.range_id,
        start_hlc: txn.start_hlc,
        priority: txn.priority,
        status,
        participants: participants
            .iter()
            .map(|p| ParticipantRange {
                collection: p.collection.clone(),
                range_id: p.range_id,
                expected_epoch: p.expected_epoch,
            })
            .collect(),
        heartbeat_expires_at_ms,
        updated_at_ms: now_ms,
    };
    let stamp = RangeReplicationStamp {
        term: coord.supervisor().current_term().max(1),
        lsn: coord
            .local_range_applied_lsn(&anchor.collection, anchor.range_id)
            .saturating_add(1),
        epoch: anchor.expected_epoch,
    };
    let change_record = coord
        .dist_txn_participant()
        .upsert_anchor_record(record, stamp)
        .map_err(|err| format!("failed to persist anchor record: {err}"))?;
    if anchor.owner_id == coord.node_id() {
        coord
            .replicate_dist_txn_change_records(
                &anchor.collection,
                anchor.range_id,
                anchor.expected_epoch,
                vec![change_record],
            )
            .await
            .map_err(|err| format!("failed to replicate anchor record: {err}"))?;
    }
    Ok(())
}

async fn persist_committed_anchor(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    anchor: &GroupedParticipant,
    commit_hlc: HlcTimestamp,
    now_ms: u64,
) -> Result<(), String> {
    let stamp = RangeReplicationStamp {
        term: coord.supervisor().current_term().max(1),
        lsn: coord
            .local_range_applied_lsn(&anchor.collection, anchor.range_id)
            .saturating_add(1),
        epoch: anchor.expected_epoch,
    };
    let (_updated, change_record) = coord
        .dist_txn_participant()
        .transition_anchor_record(
            &anchor.collection,
            anchor.range_id,
            txn_id,
            DistTxnStatus::Committed { commit_hlc },
            now_ms,
            stamp,
        )
        .map_err(|err| format!("failed to persist committed anchor record: {err}"))?;
    if anchor.owner_id == coord.node_id() {
        coord
            .replicate_dist_txn_change_records(
                &anchor.collection,
                anchor.range_id,
                anchor.expected_epoch,
                vec![change_record],
            )
            .await
            .map_err(|err| format!("failed to replicate committed anchor record: {err}"))?;
    }
    Ok(())
}

async fn run_phase1_parallel_prepare(
    coord: &LiveClusterCoordinator,
    txn: &ActiveDistTxn,
    anchor: &GroupedParticipant,
    participants: &[GroupedParticipant],
    expires_at_ms: u64,
) -> Result<HlcTimestamp, (String, Vec<(String, u64, String)>)> {
    let mut requests = Vec::with_capacity(participants.len());
    for participant in participants {
        match build_prepare_request(coord, txn, anchor, participant, expires_at_ms) {
            Ok(req) => requests.push((participant.clone(), req)),
            Err(err) => return Err((err, Vec::new())),
        }
    }

    let mut prepared: Vec<(String, u64, String)> = Vec::new();
    let mut max_prepare_hlc = txn.start_hlc;
    let mut first_failure: Option<String> = None;

    if let Some(coord_arc) = coord.supervisor().cluster_coordinator() {
        let mut set = JoinSet::new();
        for (participant, req) in requests {
            let live = Arc::clone(&coord_arc);
            set.spawn(async move {
                let res = prepare_single_participant(&live, &participant, req).await;
                (participant, res)
            });
        }
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok((participant, Ok(reply))) => {
                    record_prepare_outcome(
                        coord,
                        &participant,
                        reply,
                        &mut prepared,
                        &mut max_prepare_hlc,
                        &mut first_failure,
                    );
                }
                Ok((participant, Err(err))) => {
                    first_failure.get_or_insert_with(|| {
                        format!(
                            "prepare failed for {}/{}: {err}",
                            participant.collection, participant.range_id
                        )
                    });
                }
                Err(err) => {
                    first_failure.get_or_insert_with(|| format!("prepare task panicked: {err}"));
                }
            }
        }
    } else {
        for (participant, req) in requests {
            match prepare_single_participant(coord, &participant, req).await {
                Ok(reply) => {
                    record_prepare_outcome(
                        coord,
                        &participant,
                        reply,
                        &mut prepared,
                        &mut max_prepare_hlc,
                        &mut first_failure,
                    );
                }
                Err(err) => {
                    first_failure.get_or_insert_with(|| {
                        format!(
                            "prepare failed for {}/{}: {err}",
                            participant.collection, participant.range_id
                        )
                    });
                }
            }
        }
    }

    if let Some(reason) = first_failure {
        return Err((reason, prepared));
    }
    Ok(max_prepare_hlc)
}

fn build_prepare_request(
    coord: &LiveClusterCoordinator,
    txn: &ActiveDistTxn,
    anchor: &GroupedParticipant,
    participant: &GroupedParticipant,
    expires_at_ms: u64,
) -> Result<PrepareRangeRequest, String> {
    let mut intents = Vec::with_capacity(participant.legs.len());
    for leg in &participant.legs {
        let payload = leg.encode_intent_payload()?;
        intents.push(WriteIntentProto {
            txn_id: txn.txn_id.as_bytes().to_vec(),
            collection: participant.collection.clone(),
            range_id: participant.range_id,
            key: leg.key.clone(),
            op_kind: u32::from(leg.op_kind.to_wire_byte()),
            payload,
            txn_start_hlc: Some(hlc_to_proto(txn.start_hlc)),
            txn_priority: txn.priority,
            anchor_collection: anchor.collection.clone(),
            anchor_range_id: anchor.range_id,
            expected_epoch: participant.expected_epoch,
            expires_at_ms,
        });
    }
    let sender_hlc = coord
        .hlc()
        .now()
        .map_err(|err| format!("coordinator HLC error before prepare: {err}"))?;
    Ok(PrepareRangeRequest {
        txn_id: txn.txn_id.as_bytes().to_vec(),
        collection: participant.collection.clone(),
        range_id: participant.range_id,
        expected_epoch: participant.expected_epoch,
        start_hlc: Some(hlc_to_proto(txn.start_hlc)),
        txn_priority: txn.priority,
        anchor_collection: anchor.collection.clone(),
        anchor_range_id: anchor.range_id,
        expires_at_ms,
        intents,
        sender_hlc: Some(hlc_to_proto(sender_hlc)),
    })
}

async fn prepare_single_participant(
    coord: &LiveClusterCoordinator,
    participant: &GroupedParticipant,
    req: PrepareRangeRequest,
) -> Result<PrepareRangeReply, String> {
    if participant.owner_id == coord.node_id() {
        let reply = coord.dist_txn_prepare_range_async(req.clone()).await;
        if !reply.prepared
            && (reply.error_code == ERR_CODE_WAIT_DIE_CONFLICT
                || reply.error_code == ERR_CODE_LOCK_CONTENTION)
        {
            let mut cleared_any = false;
            let now_ms = now_epoch_ms();
            for leg in &participant.legs {
                if let Some(
                    InDoubtResolution::Committed { .. }
                    | InDoubtResolution::Aborted { .. }
                    | InDoubtResolution::AbortedExpired
                    | InDoubtResolution::AbortedOrphan,
                ) = resolve_blocking_intent_if_decided(
                    coord,
                    &participant.collection,
                    participant.range_id,
                    &leg.key,
                    now_ms,
                )
                .await
                {
                    cleared_any = true;
                }
            }
            if cleared_any {
                return Ok(coord.dist_txn_prepare_range_async(req).await);
            }
        }
        return Ok(reply);
    }
    let peer = coord.peer_info(&participant.owner_id).ok_or_else(|| {
        format!(
            "NOT_OWNER: unknown participant owner peer `{}`",
            participant.owner_id
        )
    })?;
    coord
        .dist_txn_client()
        .prepare_range(&peer.grpc_addr, req)
        .await
        .map_err(|err| err.to_string())
}

fn record_prepare_outcome(
    coord: &LiveClusterCoordinator,
    participant: &GroupedParticipant,
    reply: PrepareRangeReply,
    prepared: &mut Vec<(String, u64, String)>,
    max_prepare_hlc: &mut HlcTimestamp,
    first_failure: &mut Option<String>,
) {
    let responder_hlc = hlc_from_proto(reply.responder_hlc.as_ref());
    if !responder_hlc.is_zero() && coord.hlc().current() < responder_hlc {
        let _ = coord.hlc().observe(responder_hlc);
    }
    if reply.prepared {
        let prepare_hlc = hlc_from_proto(reply.prepare_hlc.as_ref());
        *max_prepare_hlc = (*max_prepare_hlc).max(prepare_hlc);
        prepared.push((
            participant.collection.clone(),
            participant.range_id,
            participant.owner_id.clone(),
        ));
    } else {
        first_failure.get_or_insert_with(|| {
            format!(
                "{}: {} ({}/{})",
                reply.error_code, reply.error_message, participant.collection, participant.range_id
            )
        });
    }
}

async fn abort_after_prepare_failure(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    anchor: &GroupedParticipant,
    prepared_participants: &[(String, u64, String)],
    reason: &str,
    now_ms: u64,
) {
    let bounded_reason = truncate_abort_reason(reason);
    let stamp = RangeReplicationStamp {
        term: coord.supervisor().current_term().max(1),
        lsn: coord
            .local_range_applied_lsn(&anchor.collection, anchor.range_id)
            .saturating_add(1),
        epoch: anchor.expected_epoch,
    };
    if let Ok((_updated, change_record)) = coord.dist_txn_participant().transition_anchor_record(
        &anchor.collection,
        anchor.range_id,
        txn_id,
        DistTxnStatus::Aborted {
            reason: bounded_reason.clone(),
        },
        now_ms,
        stamp,
    ) {
        if anchor.owner_id == coord.node_id() {
            let _ = coord
                .replicate_dist_txn_change_records(
                    &anchor.collection,
                    anchor.range_id,
                    anchor.expected_epoch,
                    vec![change_record],
                )
                .await;
        }
    }

    if let Some(coord_arc) = coord.supervisor().cluster_coordinator() {
        let mut set = JoinSet::new();
        for (collection, range_id, owner_id) in prepared_participants.iter().cloned() {
            let live = Arc::clone(&coord_arc);
            let reason_copy = bounded_reason.clone();
            set.spawn(async move {
                send_abort_to_participant(
                    &live,
                    txn_id,
                    &collection,
                    range_id,
                    &owner_id,
                    &reason_copy,
                )
                .await;
            });
        }
        while set.join_next().await.is_some() {}
    } else {
        for (collection, range_id, owner_id) in prepared_participants {
            send_abort_to_participant(
                coord,
                txn_id,
                collection,
                *range_id,
                owner_id,
                &bounded_reason,
            )
            .await;
        }
    }
}

async fn send_abort_to_participant(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    collection: &str,
    range_id: u64,
    owner_id: &str,
    reason: &str,
) {
    let sender_hlc = coord.hlc().now().ok().map(hlc_to_proto);
    let req = AbortRangeRequest {
        txn_id: txn_id.as_bytes().to_vec(),
        collection: collection.to_string(),
        range_id,
        reason: reason.to_string(),
        sender_hlc,
    };
    if owner_id == coord.node_id() {
        let _ = coord.dist_txn_abort_range(req);
    } else if let Some(peer) = coord.peer_info(owner_id) {
        let _ = coord
            .dist_txn_client()
            .abort_range(&peer.grpc_addr, req)
            .await;
    }
}

async fn run_phase2_parallel_commit(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    commit_hlc: HlcTimestamp,
    participants: &[GroupedParticipant],
) -> (Vec<(String, u64)>, usize, Option<String>) {
    let caller = crate::runtime::execution_context::snapshot_bundle();
    let forwarded_caller = coord.capture_forwarded_identity_snapshot();
    let mut committed_ranges: Vec<(String, u64)> = Vec::with_capacity(participants.len());
    let mut statements_applied = 0usize;
    let mut first_sql_err: Option<String> = None;

    if let Some(coord_arc) = coord.supervisor().cluster_coordinator() {
        let mut set = JoinSet::new();
        for participant in participants.iter().cloned() {
            let live = Arc::clone(&coord_arc);
            let caller_snap = caller.clone();
            let fwd_snap = forwarded_caller.clone();
            set.spawn(async move {
                let (committed, applied, sql_err) = commit_single_participant(
                    &live,
                    txn_id,
                    commit_hlc,
                    &participant,
                    &caller_snap,
                    &fwd_snap,
                )
                .await;
                (
                    participant.collection,
                    participant.range_id,
                    committed,
                    applied,
                    sql_err,
                )
            });
        }
        while let Some(joined) = set.join_next().await {
            if let Ok((collection, range_id, committed, applied, sql_err)) = joined {
                if committed {
                    committed_ranges.push((collection, range_id));
                }
                statements_applied += applied;
                if let Some(err) = sql_err {
                    first_sql_err.get_or_insert(err);
                }
            }
        }
    } else {
        for participant in participants {
            let (committed, applied, sql_err) = commit_single_participant_borrowed(
                coord,
                txn_id,
                commit_hlc,
                participant,
                &forwarded_caller,
            )
            .await;
            if committed {
                committed_ranges.push((participant.collection.clone(), participant.range_id));
            }
            statements_applied += applied;
            if let Some(err) = sql_err {
                first_sql_err.get_or_insert(err);
            }
        }
    }

    (committed_ranges, statements_applied, first_sql_err)
}

async fn commit_single_participant(
    coord: &Arc<LiveClusterCoordinator>,
    txn_id: DistTxnId,
    commit_hlc: HlcTimestamp,
    participant: &GroupedParticipant,
    caller: &crate::runtime::execution_context::SnapshotBundle,
    fwd_snap: &ForwardedIdentitySnapshot,
) -> (bool, usize, Option<String>) {
    let mut applied = 0usize;
    let mut first_sql_err: Option<String> = None;
    if coord.has_attached_runtime() {
        for leg in &participant.legs {
            let BufferedDistWritePayload::Sql { sql, params } = &leg.payload else {
                continue;
            };
            let res = if participant.owner_id == coord.node_id() {
                let live = Arc::clone(coord);
                let coll = participant.collection.clone();
                let rid = participant.range_id;
                let epoch = participant.expected_epoch;
                let key = leg.key.clone();
                let sql_owned = sql.clone();
                let params_owned = params.clone();
                let caller_snap = caller.clone();
                match tokio::task::spawn_blocking(move || {
                    crate::runtime::execution_context::with_snapshot_bundle(&caller_snap, || {
                        live.execute_dist_txn_local_sql_leg(
                            &coll,
                            rid,
                            epoch,
                            &key,
                            &sql_owned,
                            &params_owned,
                        )
                    })
                })
                .await
                {
                    Ok(inner) => inner.map(|_| ()).map_err(|err| err.to_string()),
                    Err(err) => Err(format!("local SQL leg task failed: {err}")),
                }
            } else {
                coord
                    .execute_dist_txn_remote_sql_leg(
                        &participant.owner_id,
                        &participant.collection,
                        participant.range_id,
                        participant.expected_epoch,
                        sql,
                        params,
                        fwd_snap,
                    )
                    .await
                    .map(|_| ())
                    .map_err(|err| err.to_string())
            };
            match res {
                Ok(()) => applied += 1,
                Err(err) => {
                    tracing::warn!(
                        target: "reddb::cluster::dist_txn",
                        %txn_id,
                        collection = %participant.collection,
                        range_id = participant.range_id,
                        error = %err,
                        "Phase 2 SQL leg execution failed"
                    );
                    first_sql_err.get_or_insert(err);
                    break;
                }
            }
        }
    }

    let committed = send_commit_range_rpc(coord, txn_id, commit_hlc, participant).await;
    (committed, applied, first_sql_err)
}

async fn commit_single_participant_borrowed(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    commit_hlc: HlcTimestamp,
    participant: &GroupedParticipant,
    fwd_snap: &ForwardedIdentitySnapshot,
) -> (bool, usize, Option<String>) {
    let mut applied = 0usize;
    let mut first_sql_err: Option<String> = None;
    if coord.has_attached_runtime() && participant.owner_id != coord.node_id() {
        for leg in &participant.legs {
            let BufferedDistWritePayload::Sql { sql, params } = &leg.payload else {
                continue;
            };
            match coord
                .execute_dist_txn_remote_sql_leg(
                    &participant.owner_id,
                    &participant.collection,
                    participant.range_id,
                    participant.expected_epoch,
                    sql,
                    params,
                    fwd_snap,
                )
                .await
            {
                Ok(_) => applied += 1,
                Err(err) => {
                    first_sql_err.get_or_insert_with(|| err.to_string());
                    break;
                }
            }
        }
    }
    let committed = send_commit_range_rpc(coord, txn_id, commit_hlc, participant).await;
    (committed, applied, first_sql_err)
}

async fn send_commit_range_rpc(
    coord: &LiveClusterCoordinator,
    txn_id: DistTxnId,
    commit_hlc: HlcTimestamp,
    participant: &GroupedParticipant,
) -> bool {
    let sender_hlc = coord.hlc().now().ok().map(hlc_to_proto);
    let req = CommitRangeRequest {
        txn_id: txn_id.as_bytes().to_vec(),
        collection: participant.collection.clone(),
        range_id: participant.range_id,
        commit_hlc: Some(hlc_to_proto(commit_hlc)),
        sender_hlc,
    };
    if participant.owner_id == coord.node_id() {
        let reply = coord.dist_txn_commit_range(req);
        return reply.committed;
    }
    let Some(peer) = coord.peer_info(&participant.owner_id) else {
        tracing::warn!(
            target: "reddb::cluster::dist_txn",
            %txn_id,
            owner = %participant.owner_id,
            "missing peer endpoint for Phase 2 CommitRange; recovery will finalize"
        );
        return false;
    };
    match coord
        .dist_txn_client()
        .commit_range(&peer.grpc_addr, req)
        .await
    {
        Ok(reply) => reply.committed,
        Err(err) => {
            tracing::warn!(
                target: "reddb::cluster::dist_txn",
                %txn_id,
                owner = %participant.owner_id,
                error = %err,
                "Phase 2 CommitRange RPC failed; background recovery will finalize"
            );
            false
        }
    }
}

fn truncate_abort_reason(reason: &str) -> String {
    if reason.len() <= MAX_ABORT_REASON_BYTES {
        return reason.to_string();
    }
    let mut end = MAX_ABORT_REASON_BYTES;
    while end > 0 && !reason.is_char_boundary(end) {
        end -= 1;
    }
    reason[..end].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::live_coordinator::dist_txn_participant::FinalizedRangeDecision;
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

    fn make_single_node_coord(
        node_id: &str,
        enable_distributed_txn: bool,
    ) -> (RedDBRuntime, Arc<LiveClusterCoordinator>) {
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
        let supervisor = SupervisorNode::new_data(runtime.clone(), sup_cfg);
        let cfg = ClusterConfig::new(
            "dist-txn-coord-test",
            node_id,
            &endpoint,
            "",
            "",
            Vec::new(),
        )
        .with_replication_factor(1)
        .with_default_commit_policy(CommitPolicy::Local)
        .with_distributed_txn(enable_distributed_txn);
        let coord = LiveClusterCoordinator::new(cfg, supervisor);
        (runtime, coord)
    }

    fn install_range(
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
        .expect("range ownership");
        coord
            .catalog
            .write()
            .apply_update(range)
            .expect("register range");
    }

    #[tokio::test]
    async fn dist_txn_2pc_commits_multi_range_atomically_at_max_prepare_hlc() {
        let (_rt, coord) = make_single_node_coord("node-1", true);
        install_range(&coord, "accounts", 1, 0, 8192, "node-1", 2);
        install_range(
            &coord,
            "accounts",
            2,
            8192,
            PRODUCTION_HASH_SLOT_COUNT,
            "node-1",
            3,
        );

        let start_hlc = coord.hlc().now().expect("start hlc");
        let txn_id = coord
            .dist_txn_coordinator()
            .begin_or_upgrade_txn(7, start_hlc);
        coord
            .dist_txn_coordinator()
            .stage_write_leg(
                7,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    1,
                    2,
                    "node-1",
                    b"acct:alice".to_vec(),
                    IntentOpKind::Put,
                    b"debit=50".to_vec(),
                ),
            )
            .expect("stage leg 1");
        coord
            .dist_txn_coordinator()
            .stage_write_leg(
                7,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    2,
                    3,
                    "node-1",
                    b"acct:bob".to_vec(),
                    IntentOpKind::Put,
                    b"credit=50".to_vec(),
                ),
            )
            .expect("stage leg 2");

        let active = coord
            .dist_txn_coordinator()
            .take_active_txn(7)
            .expect("active txn");
        let outcome = execute_2pc_commit(&coord, active)
            .await
            .expect("2PC commit succeeds");
        assert_eq!(outcome.txn_id, txn_id);
        assert_eq!(outcome.anchor_collection, "accounts");
        assert_eq!(outcome.anchor_range_id, 1);
        assert_eq!(outcome.participants_committed, 2);
        assert!(outcome.commit_hlc > start_hlc);

        // Anchor record is Committed at commit_hlc, and both participant ranges finalized
        // with zero active intent locks remaining.
        let anchor = coord
            .dist_txn_participant()
            .get_anchor_record("accounts", 1, txn_id)
            .expect("anchor record exists");
        assert_eq!(
            anchor.status,
            DistTxnStatus::Committed {
                commit_hlc: outcome.commit_hlc
            }
        );
        for range_id in [1u64, 2u64] {
            assert_eq!(
                coord
                    .dist_txn_participant()
                    .range_active_intent_count("accounts", range_id),
                0
            );
            assert!(matches!(
                coord
                    .dist_txn_participant()
                    .range_finalized_decision("accounts", range_id, txn_id),
                Some(FinalizedRangeDecision::Committed { commit_hlc, .. })
                    if commit_hlc == outcome.commit_hlc
            ));
        }
    }

    #[tokio::test]
    async fn dist_txn_2pc_aborts_anchor_and_prepared_participants_on_epoch_mismatch() {
        let (_rt, coord) = make_single_node_coord("node-1", true);
        install_range(&coord, "accounts", 1, 0, 8192, "node-1", 2);
        install_range(
            &coord,
            "accounts",
            2,
            8192,
            PRODUCTION_HASH_SLOT_COUNT,
            "node-1",
            5,
        );

        let start_hlc = coord.hlc().now().expect("start hlc");
        let txn_id = coord
            .dist_txn_coordinator()
            .begin_or_upgrade_txn(9, start_hlc);
        coord
            .dist_txn_coordinator()
            .stage_write_leg(
                9,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    1,
                    2,
                    "node-1",
                    b"k1".to_vec(),
                    IntentOpKind::Put,
                    b"v1".to_vec(),
                ),
            )
            .expect("stage valid epoch leg");
        // Stale epoch 4 (actual is 5) on range 2 forces EPOCH_MISMATCH during Phase 1.
        coord
            .dist_txn_coordinator()
            .stage_write_leg(
                9,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    2,
                    4,
                    "node-1",
                    b"k2".to_vec(),
                    IntentOpKind::Put,
                    b"v2".to_vec(),
                ),
            )
            .expect("stage stale epoch leg");

        let active = coord
            .dist_txn_coordinator()
            .take_active_txn(9)
            .expect("active txn");
        let err = execute_2pc_commit(&coord, active)
            .await
            .expect_err("stale epoch must abort 2PC");
        assert!(err.contains("EPOCH_MISMATCH"));

        // Anchor must be Aborted and range 1's prepared intent must be aborted with zero leaks.
        let anchor = coord
            .dist_txn_participant()
            .get_anchor_record("accounts", 1, txn_id)
            .expect("anchor exists");
        assert!(anchor.status.is_aborted());
        assert_eq!(
            coord
                .dist_txn_participant()
                .range_active_intent_count("accounts", 1),
            0
        );
        assert_eq!(
            coord
                .dist_txn_participant()
                .range_active_intent_count("accounts", 2),
            0
        );
        assert!(matches!(
            coord
                .dist_txn_participant()
                .range_finalized_decision("accounts", 1, txn_id),
            Some(FinalizedRangeDecision::Aborted { .. })
        ));
    }

    #[tokio::test]
    async fn dist_txn_2pc_aborts_anchor_and_prepared_participants_on_wait_die_conflict() {
        let (_rt, coord) = make_single_node_coord("node-1", true);
        install_range(&coord, "accounts", 1, 0, 8192, "node-1", 1);
        install_range(
            &coord,
            "accounts",
            2,
            8192,
            PRODUCTION_HASH_SLOT_COUNT,
            "node-1",
            1,
        );

        // Older live Pending transaction holds an unexpired intent on accounts/2 key "hot".
        let older_txn_id = DistTxnId::from_u128(1);
        let older_start = coord.hlc().now().expect("older start");
        let far_future = now_epoch_ms().saturating_add(600_000);
        let _ = coord
            .dist_txn_participant()
            .upsert_anchor_record(
                DistTxnRecord {
                    txn_id: older_txn_id,
                    coordinator_node_id: "node-1".to_string(),
                    anchor_collection: "accounts".to_string(),
                    anchor_range_id: 2,
                    start_hlc: older_start,
                    priority: DEFAULT_DIST_TXN_PRIORITY,
                    status: DistTxnStatus::Pending,
                    participants: vec![ParticipantRange {
                        collection: "accounts".to_string(),
                        range_id: 2,
                        expected_epoch: 1,
                    }],
                    heartbeat_expires_at_ms: far_future,
                    updated_at_ms: now_epoch_ms(),
                },
                RangeReplicationStamp {
                    term: 1,
                    lsn: 1,
                    epoch: 1,
                },
            )
            .expect("upsert older anchor");
        let older_prep = coord.dist_txn_prepare_range(PrepareRangeRequest {
            txn_id: older_txn_id.as_bytes().to_vec(),
            collection: "accounts".to_string(),
            range_id: 2,
            expected_epoch: 1,
            start_hlc: Some(hlc_to_proto(older_start)),
            txn_priority: DEFAULT_DIST_TXN_PRIORITY,
            anchor_collection: "accounts".to_string(),
            anchor_range_id: 2,
            expires_at_ms: far_future,
            intents: vec![WriteIntentProto {
                txn_id: older_txn_id.as_bytes().to_vec(),
                collection: "accounts".to_string(),
                range_id: 2,
                key: b"hot".to_vec(),
                op_kind: u32::from(IntentOpKind::Put.to_wire_byte()),
                payload: b"older".to_vec(),
                txn_start_hlc: Some(hlc_to_proto(older_start)),
                txn_priority: DEFAULT_DIST_TXN_PRIORITY,
                anchor_collection: "accounts".to_string(),
                anchor_range_id: 2,
                expected_epoch: 1,
                expires_at_ms: far_future,
            }],
            sender_hlc: Some(hlc_to_proto(older_start)),
        });
        assert!(older_prep.prepared);

        // Younger txn touches range 1 ("ok-key") and conflicts with older_txn on range 2 ("hot").
        let younger_start = coord.hlc().now().expect("younger start");
        assert!(younger_start > older_start);
        let younger_id = coord
            .dist_txn_coordinator()
            .begin_or_upgrade_txn(11, younger_start);
        coord
            .dist_txn_coordinator()
            .stage_write_leg(
                11,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    1,
                    1,
                    "node-1",
                    b"ok-key".to_vec(),
                    IntentOpKind::Put,
                    b"younger-1".to_vec(),
                ),
            )
            .expect("stage range 1");
        coord
            .dist_txn_coordinator()
            .stage_write_leg(
                11,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    2,
                    1,
                    "node-1",
                    b"hot".to_vec(),
                    IntentOpKind::Put,
                    b"younger-2".to_vec(),
                ),
            )
            .expect("stage conflicting range 2");

        let active = coord
            .dist_txn_coordinator()
            .take_active_txn(11)
            .expect("active younger txn");
        let err = execute_2pc_commit(&coord, active)
            .await
            .expect_err("wait-die conflict must abort younger txn");
        assert!(err.contains(ERR_CODE_WAIT_DIE_CONFLICT));

        let anchor = coord
            .dist_txn_participant()
            .get_anchor_record("accounts", 1, younger_id)
            .expect("younger anchor exists");
        assert!(anchor.status.is_aborted());
        assert_eq!(
            coord
                .dist_txn_participant()
                .range_active_intent_count("accounts", 1),
            0
        );
        // Older holder's intent on range 2 remains untouched.
        assert_eq!(
            coord
                .dist_txn_participant()
                .range_active_intent("accounts", 2, b"hot")
                .expect("older intent intact")
                .txn_id,
            older_txn_id
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dist_txn_2pc_loopback_grpc_commits_across_two_nodes() {
        let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind node-2");
        let endpoint2 = format!("http://{}", listener2.local_addr().expect("addr2"));
        let endpoint1 = "http://127.0.0.1:1".to_string();

        let secret = Some("w3a-2pc-secret".to_string());
        let rt1 = RedDBRuntime::in_memory().expect("rt1");
        let mut sup1_cfg = SupervisorConfig::from_failover_profile(
            "node-1",
            &endpoint1,
            vec![SupervisorPeer::data("node-2", &endpoint2)],
            FailoverProfile::AGGRESSIVE,
        );
        sup1_cfg.mode = SupervisorMode::ShardedCluster;
        sup1_cfg.shared_secret = secret.clone();
        sup1_cfg.self_fence_on_quorum_loss = false;
        let sup1 = SupervisorNode::new_data(rt1, sup1_cfg);
        let cfg1 = ClusterConfig::new(
            "dist-txn-2n",
            "node-1",
            &endpoint1,
            "",
            "",
            vec![
                ClusterPeerInfo::data("node-1", &endpoint1, "", ""),
                ClusterPeerInfo::data("node-2", &endpoint2, "", ""),
            ],
        )
        .with_replication_factor(1)
        .with_default_commit_policy(CommitPolicy::Local)
        .with_distributed_txn(true);
        let coord1 = LiveClusterCoordinator::new(cfg1, Arc::clone(&sup1));

        let rt2 = RedDBRuntime::in_memory().expect("rt2");
        let mut sup2_cfg = SupervisorConfig::from_failover_profile(
            "node-2",
            &endpoint2,
            vec![SupervisorPeer::data("node-1", &endpoint1)],
            FailoverProfile::AGGRESSIVE,
        );
        sup2_cfg.mode = SupervisorMode::ShardedCluster;
        sup2_cfg.shared_secret = secret;
        sup2_cfg.self_fence_on_quorum_loss = false;
        let sup2 = SupervisorNode::new_data(rt2, sup2_cfg);
        let cfg2 = ClusterConfig::new(
            "dist-txn-2n",
            "node-2",
            &endpoint2,
            "",
            "",
            vec![
                ClusterPeerInfo::data("node-1", &endpoint1, "", ""),
                ClusterPeerInfo::data("node-2", &endpoint2, "", ""),
            ],
        )
        .with_replication_factor(1)
        .with_default_commit_policy(CommitPolicy::Local)
        .with_distributed_txn(true);
        let coord2 = LiveClusterCoordinator::new(cfg2, Arc::clone(&sup2));

        // Node-1 owns accounts/1; Node-2 owns accounts/2.
        for coord in [&coord1, &coord2] {
            install_range(coord, "accounts", 1, 0, 8192, "node-1", 1);
            install_range(
                coord,
                "accounts",
                2,
                8192,
                PRODUCTION_HASH_SLOT_COUNT,
                "node-2",
                1,
            );
        }

        let server2_sup = Arc::clone(&sup2);
        let server2_task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(GrpcDistTxnService::new(server2_sup).into_server())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener2))
                .await;
        });

        let start_hlc = coord1.hlc().now().expect("start hlc");
        let txn_id = coord1
            .dist_txn_coordinator()
            .begin_or_upgrade_txn(55, start_hlc);
        coord1
            .dist_txn_coordinator()
            .stage_write_leg(
                55,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    1,
                    1,
                    "node-1",
                    b"from-1".to_vec(),
                    IntentOpKind::Put,
                    b"-100".to_vec(),
                ),
            )
            .expect("stage local leg");
        coord1
            .dist_txn_coordinator()
            .stage_write_leg(
                55,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    2,
                    1,
                    "node-2",
                    b"to-2".to_vec(),
                    IntentOpKind::Put,
                    b"+100".to_vec(),
                ),
            )
            .expect("stage remote leg");

        let active = coord1
            .dist_txn_coordinator()
            .take_active_txn(55)
            .expect("active txn");
        let outcome = execute_2pc_commit(&coord1, active)
            .await
            .expect("cross-node 2PC commits via gRPC");
        assert_eq!(outcome.txn_id, txn_id);
        assert_eq!(outcome.participants_committed, 2);
        assert!(matches!(
            coord1
                .dist_txn_participant()
                .range_finalized_decision("accounts", 1, txn_id),
            Some(FinalizedRangeDecision::Committed { commit_hlc, .. })
                if commit_hlc == outcome.commit_hlc
        ));
        assert!(matches!(
            coord2
                .dist_txn_participant()
                .range_finalized_decision("accounts", 2, txn_id),
            Some(FinalizedRangeDecision::Committed { commit_hlc, .. })
                if commit_hlc == outcome.commit_hlc
        ));

        server2_task.abort();
    }

    #[tokio::test]
    async fn dist_txn_2pc_enforces_participant_bounds_and_abort_cleanup() {
        let (_rt, coord) = make_single_node_coord("node-1", true);
        let coordinator = coord.dist_txn_coordinator();
        let start_hlc = coord.hlc().now().expect("start hlc");
        let _ = coordinator.begin_or_upgrade_txn(99, start_hlc);

        for idx in 0..MAX_PARTICIPANTS_PER_TXN {
            let range_id = u64::try_from(idx + 1).expect("fits u64");
            coordinator
                .stage_write_leg(
                    99,
                    BufferedDistWriteLeg::raw_bytes(
                        "items",
                        range_id,
                        1,
                        "node-1",
                        format!("k{idx}").into_bytes(),
                        IntentOpKind::Put,
                        b"v".to_vec(),
                    ),
                )
                .expect("within participant bound");
        }
        let overflow = coordinator.stage_write_leg(
            99,
            BufferedDistWriteLeg::raw_bytes(
                "items",
                u64::try_from(MAX_PARTICIPANTS_PER_TXN + 1).expect("fits u64"),
                1,
                "node-1",
                b"overflow".to_vec(),
                IntentOpKind::Put,
                b"v".to_vec(),
            ),
        );
        assert!(overflow.is_err());

        coordinator.abort_active_txn(&coord, 99, "test_abort").await;
        assert!(!coordinator.has_active_txn(99));
        assert_eq!(coordinator.active_txn_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dist_txn_sql_begin_commit_upgrades_cross_range_and_multi_row_when_enabled() {
        let (runtime, coord) = make_single_node_coord("node-1", true);
        runtime
            .execute_query_with_params(
                "CREATE TABLE ledger (id BIGINT PRIMARY KEY, delta BIGINT)",
                &[],
            )
            .expect("create table before attaching coordinator");
        coord
            .attach_runtime(runtime.clone(), tokio::runtime::Handle::current())
            .expect("attach runtime");
        coord
            .shard_columns
            .write()
            .insert("ledger".to_string(), "id".to_string());
        install_range(&coord, "ledger", 1, 0, 8192, "node-1", 1);
        install_range(
            &coord,
            "ledger",
            2,
            8192,
            PRODUCTION_HASH_SLOT_COUNT,
            "node-1",
            1,
        );

        let coll_id = CollectionId::new("ledger").expect("coll id");
        let (r1_keys, r2_keys) = {
            let catalog = coord.catalog.read();
            let mut r1 = Vec::new();
            let mut r2 = Vec::new();
            for candidate in 1i64..1000 {
                if let Some(range) =
                    catalog.route_shard_key(&coll_id, candidate.to_string().as_bytes())
                {
                    match range.range_id().value() {
                        1 if r1.len() < 3 => r1.push(candidate),
                        2 if r2.len() < 3 => r2.push(candidate),
                        _ => {}
                    }
                }
                if r1.len() == 3 && r2.len() == 3 {
                    break;
                }
            }
            assert_eq!(r1.len(), 3, "need 3 keys in range 1");
            assert_eq!(r2.len(), 3, "need 3 keys in range 2");
            (r1, r2)
        };

        let rt_for_sql = runtime.clone();
        tokio::task::spawn_blocking(move || {
            // Sequential cross-range BEGIN ... COMMIT upgrades cleanly from 1PC to 2PC.
            rt_for_sql
                .execute_query_with_params("BEGIN", &[])
                .expect("BEGIN 1");
            rt_for_sql
                .execute_query_with_params(
                    &format!("INSERT INTO ledger (id, delta) VALUES ({}, 10)", r1_keys[0]),
                    &[],
                )
                .expect("insert range 1");
            rt_for_sql
                .execute_query_with_params(
                    &format!(
                        "INSERT INTO ledger (id, delta) VALUES ({}, -10)",
                        r2_keys[0]
                    ),
                    &[],
                )
                .expect("insert range 2 upgrades to 2PC");
            let commit_res = rt_for_sql
                .execute_query_with_params("COMMIT", &[])
                .expect("2PC COMMIT succeeds");
            assert_eq!(commit_res.statement_type, "commit");

            // Multi-row cross-range INSERT inside BEGIN ... COMMIT commits atomically via 2PC.
            rt_for_sql
                .execute_query_with_params("BEGIN", &[])
                .expect("BEGIN 2");
            rt_for_sql
                .execute_query_with_params(
                    &format!(
                        "INSERT INTO ledger (id, delta) VALUES ({}, 25), ({}, -25)",
                        r1_keys[1], r2_keys[1]
                    ),
                    &[],
                )
                .expect("multi-row cross-range staged");
            let commit_multi = rt_for_sql
                .execute_query_with_params("COMMIT", &[])
                .expect("multi-row 2PC COMMIT succeeds");
            assert_eq!(commit_multi.statement_type, "commit");

            // Rolled-back multi-row cross-range transaction leaves zero uncommitted rows.
            rt_for_sql
                .execute_query_with_params("BEGIN", &[])
                .expect("BEGIN 3");
            rt_for_sql
                .execute_query_with_params(
                    &format!(
                        "INSERT INTO ledger (id, delta) VALUES ({}, 5), ({}, -5)",
                        r1_keys[2], r2_keys[2]
                    ),
                    &[],
                )
                .expect("multi-row cross-range staged for rollback");
            rt_for_sql
                .execute_query_with_params("ROLLBACK", &[])
                .expect("ROLLBACK succeeds");

            let rows = rt_for_sql
                .execute_query_with_params("SELECT id, delta FROM ledger", &[])
                .expect("select committed rows");
            assert_eq!(rows.result.records.len(), 4);
        })
        .await
        .expect("sql blocking task succeeds");
    }

    async fn spawn_two_node_dist_txn_cluster(
        secret: &str,
    ) -> (
        Arc<LiveClusterCoordinator>,
        Arc<LiveClusterCoordinator>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind node-2");
        let endpoint2 = format!("http://{}", listener2.local_addr().expect("addr2"));
        let endpoint1 = "http://127.0.0.1:1".to_string();

        let rt1 = RedDBRuntime::in_memory().expect("rt1");
        let mut sup1_cfg = SupervisorConfig::from_failover_profile(
            "node-1",
            &endpoint1,
            vec![SupervisorPeer::data("node-2", &endpoint2)],
            FailoverProfile::AGGRESSIVE,
        );
        sup1_cfg.mode = SupervisorMode::ShardedCluster;
        sup1_cfg.shared_secret = Some(secret.to_string());
        sup1_cfg.self_fence_on_quorum_loss = false;
        let sup1 = SupervisorNode::new_data(rt1, sup1_cfg);
        let cfg1 = ClusterConfig::new(
            "dist-txn-pc-2n",
            "node-1",
            &endpoint1,
            "",
            "",
            vec![
                ClusterPeerInfo::data("node-1", &endpoint1, "", ""),
                ClusterPeerInfo::data("node-2", &endpoint2, "", ""),
            ],
        )
        .with_replication_factor(1)
        .with_default_commit_policy(CommitPolicy::Local)
        .with_distributed_txn(true);
        let coord1 = LiveClusterCoordinator::new(cfg1, Arc::clone(&sup1));

        let rt2 = RedDBRuntime::in_memory().expect("rt2");
        let mut sup2_cfg = SupervisorConfig::from_failover_profile(
            "node-2",
            &endpoint2,
            vec![SupervisorPeer::data("node-1", &endpoint1)],
            FailoverProfile::AGGRESSIVE,
        );
        sup2_cfg.mode = SupervisorMode::ShardedCluster;
        sup2_cfg.shared_secret = Some(secret.to_string());
        sup2_cfg.self_fence_on_quorum_loss = false;
        let sup2 = SupervisorNode::new_data(rt2, sup2_cfg);
        let cfg2 = ClusterConfig::new(
            "dist-txn-pc-2n",
            "node-2",
            &endpoint2,
            "",
            "",
            vec![
                ClusterPeerInfo::data("node-1", &endpoint1, "", ""),
                ClusterPeerInfo::data("node-2", &endpoint2, "", ""),
            ],
        )
        .with_replication_factor(1)
        .with_default_commit_policy(CommitPolicy::Local)
        .with_distributed_txn(true);
        let coord2 = LiveClusterCoordinator::new(cfg2, Arc::clone(&sup2));

        for coord in [&coord1, &coord2] {
            install_range(coord, "accounts", 1, 0, 8192, "node-1", 1);
            install_range(
                coord,
                "accounts",
                2,
                8192,
                PRODUCTION_HASH_SLOT_COUNT,
                "node-2",
                1,
            );
        }

        let server2_sup = Arc::clone(&sup2);
        let server2_task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(GrpcDistTxnService::new(server2_sup).into_server())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener2))
                .await;
        });
        (coord1, coord2, server2_task)
    }

    #[test]
    fn dist_txn_parallel_commits_flag_defaults_true_and_parses_env_values() {
        assert!(parse_parallel_commits_flag(None));
        assert!(parse_parallel_commits_flag(Some("true")));
        assert!(parse_parallel_commits_flag(Some("1")));
        assert!(parse_parallel_commits_flag(Some("yes")));
        assert!(!parse_parallel_commits_flag(Some("false")));
        assert!(!parse_parallel_commits_flag(Some("FALSE")));
        assert!(!parse_parallel_commits_flag(Some("0")));
        assert!(!parse_parallel_commits_flag(Some("no")));
        assert!(!parse_parallel_commits_flag(Some(" off ")));

        let coordinator = DistTxnCoordinator::new("node-flag");
        coordinator.set_parallel_commits(false);
        assert!(!coordinator.parallel_commits_enabled());
        coordinator.set_parallel_commits(true);
        assert!(coordinator.parallel_commits_enabled());
        assert_eq!(coordinator.parallel_commits_count(), 0);
    }

    #[tokio::test]
    async fn dist_txn_2pc_parallel_commit_1rtt_fast_path_commits_and_increments_counter() {
        let (_rt, coord) = make_single_node_coord("node-1", true);
        coord.dist_txn_coordinator().set_parallel_commits(true);
        install_range(&coord, "accounts", 1, 0, 8192, "node-1", 1);
        install_range(
            &coord,
            "accounts",
            2,
            8192,
            PRODUCTION_HASH_SLOT_COUNT,
            "node-1",
            1,
        );

        for conn_id in [21u64, 22u64] {
            let start_hlc = coord.hlc().now().expect("start hlc");
            let txn_id = coord
                .dist_txn_coordinator()
                .begin_or_upgrade_txn(conn_id, start_hlc);
            coord
                .dist_txn_coordinator()
                .stage_write_leg(
                    conn_id,
                    BufferedDistWriteLeg::raw_bytes(
                        "accounts",
                        1,
                        1,
                        "node-1",
                        format!("k1-{conn_id}").into_bytes(),
                        IntentOpKind::Put,
                        b"v1".to_vec(),
                    ),
                )
                .expect("stage leg 1");
            coord
                .dist_txn_coordinator()
                .stage_write_leg(
                    conn_id,
                    BufferedDistWriteLeg::raw_bytes(
                        "accounts",
                        2,
                        1,
                        "node-1",
                        format!("k2-{conn_id}").into_bytes(),
                        IntentOpKind::Put,
                        b"v2".to_vec(),
                    ),
                )
                .expect("stage leg 2");

            let active = coord
                .dist_txn_coordinator()
                .take_active_txn(conn_id)
                .expect("active txn");
            let outcome = execute_2pc_commit(&coord, active)
                .await
                .expect("1-RTT parallel commit succeeds");
            assert_eq!(outcome.txn_id, txn_id);
            assert_eq!(outcome.participants_committed, 2);
            assert!(outcome.commit_hlc > start_hlc);
            assert!(outcome.bookmark.is_some());
            let anchor = coord
                .dist_txn_participant()
                .get_anchor_record("accounts", 1, txn_id)
                .expect("anchor exists");
            assert_eq!(
                anchor.status,
                DistTxnStatus::Committed {
                    commit_hlc: outcome.commit_hlc,
                }
            );
        }
        assert_eq!(coord.dist_txn_coordinator().parallel_commits_count(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dist_txn_2pc_parallel_commit_clock_skew_falls_back_to_sync_committed_anchor() {
        let (coord1, coord2, server2_task) =
            spawn_two_node_dist_txn_cluster("pc-clock-skew-secret").await;
        coord1.dist_txn_coordinator().set_parallel_commits(true);

        // Push node-2's HLC +150ms ahead (well above 25ms staging headroom and well within 500ms).
        let skewed_ts = HlcTimestamp::new(now_epoch_ms().saturating_add(150), 0);
        coord2
            .hlc()
            .observe(skewed_ts)
            .expect("skew node-2 HLC forward");

        let start_hlc = coord1.hlc().now().expect("start hlc");
        let txn_id = coord1
            .dist_txn_coordinator()
            .begin_or_upgrade_txn(61, start_hlc);
        coord1
            .dist_txn_coordinator()
            .stage_write_leg(
                61,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    1,
                    1,
                    "node-1",
                    b"skew-1".to_vec(),
                    IntentOpKind::Put,
                    b"-25".to_vec(),
                ),
            )
            .expect("stage local leg");
        coord1
            .dist_txn_coordinator()
            .stage_write_leg(
                61,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    2,
                    1,
                    "node-2",
                    b"skew-2".to_vec(),
                    IntentOpKind::Put,
                    b"+25".to_vec(),
                ),
            )
            .expect("stage remote leg");

        let active = coord1
            .dist_txn_coordinator()
            .take_active_txn(61)
            .expect("active txn");
        let outcome = execute_2pc_commit(&coord1, active)
            .await
            .expect("clock-skew fallback commits linearly");
        assert_eq!(outcome.txn_id, txn_id);
        assert_eq!(outcome.participants_committed, 2);
        assert!(outcome.commit_hlc > skewed_ts);
        assert_eq!(coord1.dist_txn_coordinator().parallel_commits_count(), 0);
        assert_eq!(
            coord1
                .dist_txn_participant()
                .get_anchor_record("accounts", 1, txn_id)
                .expect("anchor exists")
                .status,
            DistTxnStatus::Committed {
                commit_hlc: outcome.commit_hlc,
            }
        );
        assert!(matches!(
            coord2
                .dist_txn_participant()
                .range_finalized_decision("accounts", 2, txn_id),
            Some(FinalizedRangeDecision::Committed { commit_hlc, .. })
                if commit_hlc == outcome.commit_hlc
        ));

        server2_task.abort();
    }

    #[tokio::test]
    async fn dist_txn_2pc_parallel_commit_prepare_failure_aborts_staging_anchor_cleanly() {
        let (_rt, coord) = make_single_node_coord("node-1", true);
        coord.dist_txn_coordinator().set_parallel_commits(true);
        install_range(&coord, "accounts", 1, 0, 8192, "node-1", 2);
        install_range(
            &coord,
            "accounts",
            2,
            8192,
            PRODUCTION_HASH_SLOT_COUNT,
            "node-1",
            7,
        );

        let start_hlc = coord.hlc().now().expect("start hlc");
        let txn_id = coord
            .dist_txn_coordinator()
            .begin_or_upgrade_txn(71, start_hlc);
        coord
            .dist_txn_coordinator()
            .stage_write_leg(
                71,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    1,
                    2,
                    "node-1",
                    b"ok".to_vec(),
                    IntentOpKind::Put,
                    b"v1".to_vec(),
                ),
            )
            .expect("stage range 1");
        coord
            .dist_txn_coordinator()
            .stage_write_leg(
                71,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    2,
                    6,
                    "node-1",
                    b"bad-epoch".to_vec(),
                    IntentOpKind::Put,
                    b"v2".to_vec(),
                ),
            )
            .expect("stage stale range 2");

        let active = coord
            .dist_txn_coordinator()
            .take_active_txn(71)
            .expect("active txn");
        let err = execute_2pc_commit(&coord, active)
            .await
            .expect_err("stale epoch must abort parallel commit");
        assert!(err.contains("EPOCH_MISMATCH"));
        assert_eq!(coord.dist_txn_coordinator().parallel_commits_count(), 0);
        assert!(coord
            .dist_txn_participant()
            .get_anchor_record("accounts", 1, txn_id)
            .expect("anchor exists")
            .status
            .is_aborted());
        assert_eq!(
            coord
                .dist_txn_participant()
                .range_active_intent_count("accounts", 1),
            0
        );
        assert_eq!(
            coord
                .dist_txn_participant()
                .range_active_intent_count("accounts", 2),
            0
        );
    }

    #[tokio::test]
    async fn dist_txn_2pc_classic_mode_and_single_participant_preserve_2rtt_parity() {
        let (_rt, coord) = make_single_node_coord("node-1", true);
        install_range(&coord, "accounts", 1, 0, 8192, "node-1", 1);
        install_range(
            &coord,
            "accounts",
            2,
            8192,
            PRODUCTION_HASH_SLOT_COUNT,
            "node-1",
            1,
        );

        // Classic 2-RTT mode disabled via setter must not increment parallel_commits_count.
        coord.dist_txn_coordinator().set_parallel_commits(false);
        let start_classic = coord.hlc().now().expect("start classic");
        let classic_id = coord
            .dist_txn_coordinator()
            .begin_or_upgrade_txn(81, start_classic);
        for (rid, key) in [(1u64, b"c1".as_slice()), (2u64, b"c2".as_slice())] {
            coord
                .dist_txn_coordinator()
                .stage_write_leg(
                    81,
                    BufferedDistWriteLeg::raw_bytes(
                        "accounts",
                        rid,
                        1,
                        "node-1",
                        key.to_vec(),
                        IntentOpKind::Put,
                        b"classic".to_vec(),
                    ),
                )
                .expect("stage classic leg");
        }
        let classic_out = execute_2pc_commit(
            &coord,
            coord
                .dist_txn_coordinator()
                .take_active_txn(81)
                .expect("classic txn"),
        )
        .await
        .expect("classic 2PC commits");
        assert_eq!(classic_out.txn_id, classic_id);
        assert_eq!(classic_out.participants_committed, 2);
        assert_eq!(coord.dist_txn_coordinator().parallel_commits_count(), 0);

        // Single-participant transaction also takes classic path even when parallel commits enabled.
        coord.dist_txn_coordinator().set_parallel_commits(true);
        let start_single = coord.hlc().now().expect("start single");
        let single_id = coord
            .dist_txn_coordinator()
            .begin_or_upgrade_txn(82, start_single);
        coord
            .dist_txn_coordinator()
            .stage_write_leg(
                82,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    1,
                    1,
                    "node-1",
                    b"single".to_vec(),
                    IntentOpKind::Put,
                    b"one".to_vec(),
                ),
            )
            .expect("stage single leg");
        let single_out = execute_2pc_commit(
            &coord,
            coord
                .dist_txn_coordinator()
                .take_active_txn(82)
                .expect("single txn"),
        )
        .await
        .expect("single-participant 2PC commits");
        assert_eq!(single_out.txn_id, single_id);
        assert_eq!(single_out.participants_committed, 1);
        assert_eq!(coord.dist_txn_coordinator().parallel_commits_count(), 0);
    }
}
