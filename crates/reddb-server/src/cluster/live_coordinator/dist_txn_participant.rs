#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fmt;

use parking_lot::RwLock;
use reddb_engine::hlc::{HlcError, HlcTimestamp, HybridLogicalClock};
use reddb_grpc_proto::dist_txn::{
    AbortRangeReply, AbortRangeRequest, CommitRangeReply, CommitRangeRequest, HeartbeatTxnReply,
    HeartbeatTxnRequest, HlcTimestampProto, PrepareRangeReply, PrepareRangeRequest,
    QueryTxnStatusReply, QueryTxnStatusRequest, WriteIntentProto,
};
use reddb_wire::replication::ChangeRecord;

use crate::cluster::dist_txn::{
    evaluate_wait_die, DistTxnCodecError, DistTxnError, DistTxnId, DistTxnRecord, DistTxnStatus,
    IntentOpKind, WaitDieDecision, WriteIntent, MAX_ABORT_REASON_BYTES,
};

pub const ERR_CODE_NOT_OWNER: &str = "NOT_OWNER";
pub const ERR_CODE_EPOCH_MISMATCH: &str = "EPOCH_MISMATCH";
pub const ERR_CODE_LEASE_INVALID: &str = "LEASE_INVALID";
pub const ERR_CODE_WAIT_DIE_CONFLICT: &str = "WAIT_DIE_CONFLICT";
pub const ERR_CODE_LOCK_CONTENTION: &str = "LOCK_CONTENTION";
pub const ERR_CODE_INVALID_REQUEST: &str = "INVALID_REQUEST";
pub const ERR_CODE_ALREADY_ABORTED: &str = "ALREADY_ABORTED";
pub const ERR_CODE_ALREADY_COMMITTED: &str = "ALREADY_COMMITTED";
pub const ERR_CODE_CLOCK_ERROR: &str = "CLOCK_ERROR";
pub const ERR_CODE_INTENT_LIMIT_EXCEEDED: &str = "INTENT_LIMIT_EXCEEDED";

pub const STATUS_PENDING: &str = "PENDING";
pub const STATUS_STAGING: &str = "STAGING";
pub const STATUS_COMMITTED: &str = "COMMITTED";
pub const STATUS_ABORTED: &str = "ABORTED";
pub const STATUS_PREPARED: &str = "PREPARED";

pub const PARTICIPANT_INTENT_PROBE_MAGIC: [u8; 4] = *b"INT?";

pub const MAX_INTENTS_PER_PREPARE: usize = 4_096;
pub const MAX_FINALIZED_DECISIONS_PER_RANGE: usize = 8_192;
pub const MAX_ANCHOR_RECORDS_PER_RANGE: usize = 16_384;

const _: () = assert!(MAX_INTENTS_PER_PREPARE > 0);
const _: () = assert!(MAX_FINALIZED_DECISIONS_PER_RANGE > 0);
const _: () = assert!(MAX_ANCHOR_RECORDS_PER_RANGE > 0);
const _: () = assert!(PARTICIPANT_INTENT_PROBE_MAGIC.len() == 4);

type RangeKey = (String, u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeReplicationStamp {
    pub term: u64,
    pub lsn: u64,
    pub epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeAuthorityContext {
    pub is_owner: bool,
    pub current_epoch: u64,
    pub current_lsn: u64,
    pub lease_valid: bool,
}

impl RangeAuthorityContext {
    pub const fn owned(current_epoch: u64, current_lsn: u64, lease_valid: bool) -> Self {
        Self {
            is_owner: true,
            current_epoch,
            current_lsn,
            lease_valid,
        }
    }

    pub const fn not_owned(current_epoch: u64, current_lsn: u64, lease_valid: bool) -> Self {
        Self {
            is_owner: false,
            current_epoch,
            current_lsn,
            lease_valid,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FinalizedRangeDecision {
    Committed {
        commit_hlc: HlcTimestamp,
        committed_lsn: u64,
    },
    Aborted {
        reason: String,
    },
}

#[derive(Debug, Clone)]
pub struct PreparedIntentBatch {
    pub txn_id: DistTxnId,
    pub collection: String,
    pub range_id: u64,
    pub expected_epoch: u64,
    pub prepare_hlc: HlcTimestamp,
    pub intents: Vec<WriteIntent>,
    pub change_records: Vec<ChangeRecord>,
}

impl PreparedIntentBatch {
    pub fn build(
        txn_id: DistTxnId,
        collection: String,
        range_id: u64,
        prepare_hlc: HlcTimestamp,
        intents: Vec<WriteIntent>,
        stamp: RangeReplicationStamp,
    ) -> Result<Self, DistTxnCodecError> {
        let mut change_records = Vec::with_capacity(intents.len());
        for (idx, intent) in intents.iter().enumerate() {
            let offset = u64::try_from(idx).expect("invariant: intent index fits u64");
            let record_stamp = RangeReplicationStamp {
                term: stamp.term,
                lsn: stamp.lsn.saturating_add(offset),
                epoch: stamp.epoch,
            };
            change_records.push(encode_write_intent_change_record(intent, record_stamp)?);
        }
        Ok(Self {
            txn_id,
            collection,
            range_id,
            expected_epoch: stamp.epoch,
            prepare_hlc,
            intents,
            change_records,
        })
    }
}

#[derive(Debug, Clone)]
pub struct PrepareRollbackToken {
    pub txn_id: DistTxnId,
    pub collection: String,
    pub range_id: u64,
    previous_intents: Vec<(Vec<u8>, Option<WriteIntent>)>,
    previous_prepare_hlc: Option<HlcTimestamp>,
    had_txn_entry: bool,
}

#[derive(Debug, Clone)]
pub struct CommitRangeOutcome {
    pub reply: CommitRangeReply,
    pub promoted_intents: Vec<WriteIntent>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InDoubtTxnSummary {
    pub txn_id: DistTxnId,
    pub anchor_collection: String,
    pub anchor_range_id: u64,
    pub participant_collection: String,
    pub participant_range_id: u64,
    pub intent_count: usize,
    pub earliest_expires_at_ms: u64,
    pub prepare_hlc: HlcTimestamp,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RehydratedRangeSummary {
    pub write_intents_rehydrated: usize,
    pub anchor_records_rehydrated: usize,
    pub ignored_records: usize,
    pub decode_errors: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockingIntentOutcome {
    NoBlockingIntent,
    ResolvedCommitted {
        txn_id: DistTxnId,
        commit_hlc: HlcTimestamp,
        promoted_intents: usize,
    },
    ResolvedAborted {
        txn_id: DistTxnId,
        reason: String,
    },
    StillActive {
        txn_id: DistTxnId,
        anchor_collection: String,
        anchor_range_id: u64,
        expires_at_ms: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnchorRecordError {
    NotFound {
        anchor_collection: String,
        anchor_range_id: u64,
        txn_id: DistTxnId,
    },
    Txn(DistTxnError),
    Codec(DistTxnCodecError),
}

impl From<DistTxnError> for AnchorRecordError {
    fn from(err: DistTxnError) -> Self {
        Self::Txn(err)
    }
}

impl From<DistTxnCodecError> for AnchorRecordError {
    fn from(err: DistTxnCodecError) -> Self {
        Self::Codec(err)
    }
}

impl fmt::Display for AnchorRecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound {
                anchor_collection,
                anchor_range_id,
                txn_id,
            } => write!(
                f,
                "anchor transaction record {txn_id} not found on \
                 {anchor_collection}/{anchor_range_id}"
            ),
            Self::Txn(err) => write!(f, "{err}"),
            Self::Codec(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for AnchorRecordError {}

pub fn hlc_to_proto(ts: HlcTimestamp) -> HlcTimestampProto {
    HlcTimestampProto {
        physical_ms: ts.physical_ms,
        logical: ts.logical,
    }
}

pub fn hlc_from_proto(proto: Option<&HlcTimestampProto>) -> HlcTimestamp {
    proto.map_or(HlcTimestamp::MIN, |ts| {
        HlcTimestamp::new(ts.physical_ms, ts.logical)
    })
}

pub fn observe_remote_hlc(
    hlc: &HybridLogicalClock,
    remote: Option<&HlcTimestampProto>,
) -> Result<HlcTimestamp, HlcError> {
    let ts = hlc_from_proto(remote);
    if ts.is_zero() {
        hlc.now()
    } else {
        hlc.observe(ts)
    }
}

pub fn parse_txn_id_bytes(bytes: &[u8]) -> Result<DistTxnId, String> {
    let arr: [u8; DistTxnId::BYTE_LEN] = bytes.try_into().map_err(|_| {
        format!(
            "invalid txn_id length: expected {} bytes, got {}",
            DistTxnId::BYTE_LEN,
            bytes.len()
        )
    })?;
    Ok(DistTxnId::from_bytes(arr))
}

pub fn encode_participant_intent_probe_txn_id(txn_id: DistTxnId) -> Vec<u8> {
    let mut out = Vec::with_capacity(PARTICIPANT_INTENT_PROBE_MAGIC.len() + DistTxnId::BYTE_LEN);
    out.extend_from_slice(&PARTICIPANT_INTENT_PROBE_MAGIC);
    out.extend_from_slice(txn_id.as_bytes());
    out
}

fn decode_participant_intent_probe_txn_id(bytes: &[u8]) -> Option<DistTxnId> {
    let expected_len = PARTICIPANT_INTENT_PROBE_MAGIC.len() + DistTxnId::BYTE_LEN;
    if bytes.len() != expected_len || bytes[..4] != PARTICIPANT_INTENT_PROBE_MAGIC {
        return None;
    }
    let arr: [u8; DistTxnId::BYTE_LEN] = bytes[4..].try_into().ok()?;
    Some(DistTxnId::from_bytes(arr))
}

pub fn write_intent_to_proto(intent: &WriteIntent) -> WriteIntentProto {
    WriteIntentProto {
        txn_id: intent.txn_id.as_bytes().to_vec(),
        collection: intent.collection.clone(),
        range_id: intent.range_id,
        key: intent.key.clone(),
        op_kind: u32::from(intent.op_kind.to_wire_byte()),
        payload: intent.payload.clone(),
        txn_start_hlc: Some(hlc_to_proto(intent.txn_start_hlc)),
        txn_priority: intent.txn_priority,
        anchor_collection: intent.anchor_collection.clone(),
        anchor_range_id: intent.anchor_range_id,
        expected_epoch: intent.expected_epoch,
        expires_at_ms: intent.expires_at_ms,
    }
}

pub fn format_write_intent_record_key(
    collection: &str,
    range_id: u64,
    txn_id: DistTxnId,
    key: &[u8],
) -> String {
    let key_hex = reddb_types::encoding::hex::encode(key);
    format!(
        "{range_id}/{collection}/intent/{}/{key_hex}",
        txn_id.to_hex()
    )
}

pub fn format_dist_txn_record_key(
    anchor_collection: &str,
    anchor_range_id: u64,
    txn_id: DistTxnId,
) -> String {
    format!(
        "{anchor_range_id}/{anchor_collection}/txn/{}",
        txn_id.to_hex()
    )
}

pub fn encode_write_intent_change_record(
    intent: &WriteIntent,
    stamp: RangeReplicationStamp,
) -> Result<ChangeRecord, DistTxnCodecError> {
    let payload = intent.encode()?;
    let record_key = format_write_intent_record_key(
        &intent.collection,
        intent.range_id,
        intent.txn_id,
        &intent.key,
    );
    Ok(
        ChangeRecord::for_write_intent(record_key, payload, stamp.lsn)
            .with_range_authority(intent.range_id, stamp.epoch)
            .with_term(stamp.term),
    )
}

pub fn decode_write_intent_change_record(
    record: &ChangeRecord,
) -> Result<WriteIntent, DistTxnCodecError> {
    let (_key, bytes) =
        record
            .write_intent_payload()
            .ok_or(DistTxnCodecError::CorruptEncoding {
                reason: "change record is not a valid write intent payload",
            })?;
    WriteIntent::decode(bytes)
}

pub fn encode_dist_txn_record_change_record(
    record: &DistTxnRecord,
    stamp: RangeReplicationStamp,
) -> Result<ChangeRecord, DistTxnCodecError> {
    let payload = record.encode()?;
    let record_key = format_dist_txn_record_key(
        &record.anchor_collection,
        record.anchor_range_id,
        record.txn_id,
    );
    Ok(
        ChangeRecord::for_dist_txn_record(record_key, payload, stamp.lsn)
            .with_range_authority(record.anchor_range_id, stamp.epoch)
            .with_term(stamp.term),
    )
}

pub fn decode_dist_txn_record_change_record(
    record: &ChangeRecord,
) -> Result<DistTxnRecord, DistTxnCodecError> {
    let (_key, bytes) =
        record
            .dist_txn_record_payload()
            .ok_or(DistTxnCodecError::CorruptEncoding {
                reason: "change record is not a valid dist txn record payload",
            })?;
    DistTxnRecord::decode(bytes)
}

#[derive(Debug, Default)]
pub struct RangeIntentTable {
    active_by_key: HashMap<Vec<u8>, WriteIntent>,
    keys_by_txn: HashMap<DistTxnId, BTreeSet<Vec<u8>>>,
    prepare_hlc_by_txn: HashMap<DistTxnId, HlcTimestamp>,
    finalized: HashMap<DistTxnId, FinalizedRangeDecision>,
    finalized_order: VecDeque<DistTxnId>,
}

impl RangeIntentTable {
    pub fn active_intent_for_key(&self, key: &[u8]) -> Option<&WriteIntent> {
        self.active_by_key.get(key)
    }

    pub fn active_intent_count(&self) -> usize {
        self.active_by_key.len()
    }

    pub fn active_intents_for_txn(&self, txn_id: DistTxnId) -> Vec<WriteIntent> {
        let Some(keys) = self.keys_by_txn.get(&txn_id) else {
            return Vec::new();
        };
        keys.iter()
            .filter_map(|key| self.active_by_key.get(key).cloned())
            .collect()
    }

    pub fn prepare_hlc_for_txn(&self, txn_id: DistTxnId) -> Option<HlcTimestamp> {
        self.prepare_hlc_by_txn.get(&txn_id).copied()
    }

    pub fn finalized_decision(&self, txn_id: DistTxnId) -> Option<&FinalizedRangeDecision> {
        self.finalized.get(&txn_id)
    }

    fn record_finalized(&mut self, txn_id: DistTxnId, decision: FinalizedRangeDecision) {
        if let Some(existing) = self.finalized.get_mut(&txn_id) {
            *existing = decision;
            return;
        }
        while self.finalized_order.len() >= MAX_FINALIZED_DECISIONS_PER_RANGE {
            if let Some(evicted) = self.finalized_order.pop_front() {
                self.finalized.remove(&evicted);
            }
        }
        self.finalized_order.push_back(txn_id);
        self.finalized.insert(txn_id, decision);
        assert!(
            self.finalized.len() <= MAX_FINALIZED_DECISIONS_PER_RANGE,
            "invariant: finalized decisions per range remain bounded"
        );
    }

    fn remove_txn_intents(&mut self, txn_id: DistTxnId) -> Vec<WriteIntent> {
        let mut removed = Vec::new();
        if let Some(keys) = self.keys_by_txn.remove(&txn_id) {
            for key in keys {
                if self
                    .active_by_key
                    .get(&key)
                    .is_some_and(|intent| intent.txn_id == txn_id)
                {
                    let intent = self
                        .active_by_key
                        .remove(&key)
                        .expect("invariant: key present immediately after active_by_key lookup");
                    removed.push(intent);
                }
            }
        }
        self.prepare_hlc_by_txn.remove(&txn_id);
        removed
    }

    fn check_wait_die_conflicts(
        &self,
        intents: &[WriteIntent],
    ) -> Result<(), (&'static str, String)> {
        for intent in intents {
            let Some(holder) = self.active_by_key.get(&intent.key) else {
                continue;
            };
            match evaluate_wait_die(intent.wait_die_key(), holder.wait_die_key()) {
                WaitDieDecision::SameTxn => {}
                WaitDieDecision::DieConflict => {
                    return Err((
                        ERR_CODE_WAIT_DIE_CONFLICT,
                        format!(
                            "wait-die aborted younger txn {} conflicting with holder txn {} on \
                             {}/{}",
                            intent.txn_id, holder.txn_id, intent.collection, intent.range_id
                        ),
                    ));
                }
                WaitDieDecision::WaitForHolder => {
                    return Err((
                        ERR_CODE_LOCK_CONTENTION,
                        format!(
                            "retryable lock contention for txn {} waiting on holder txn {} on \
                             {}/{}",
                            intent.txn_id, holder.txn_id, intent.collection, intent.range_id
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    fn stage_intents(
        &mut self,
        txn_id: DistTxnId,
        collection: &str,
        range_id: u64,
        prepare_hlc: HlcTimestamp,
        intents: &[WriteIntent],
    ) -> PrepareRollbackToken {
        let had_txn_entry = self.keys_by_txn.contains_key(&txn_id);
        let previous_prepare_hlc = self.prepare_hlc_by_txn.get(&txn_id).copied();
        let mut previous_intents = Vec::with_capacity(intents.len());
        let txn_keys = self.keys_by_txn.entry(txn_id).or_default();
        for intent in intents {
            let prev = self
                .active_by_key
                .insert(intent.key.clone(), intent.clone());
            previous_intents.push((intent.key.clone(), prev));
            txn_keys.insert(intent.key.clone());
        }
        let prep_entry = self.prepare_hlc_by_txn.entry(txn_id).or_insert(prepare_hlc);
        *prep_entry = (*prep_entry).max(prepare_hlc);
        PrepareRollbackToken {
            txn_id,
            collection: collection.to_string(),
            range_id,
            previous_intents,
            previous_prepare_hlc,
            had_txn_entry,
        }
    }

    fn rollback_staged(&mut self, token: PrepareRollbackToken) {
        for (key, previous) in token.previous_intents.into_iter().rev() {
            match previous {
                Some(prev_intent) => {
                    self.active_by_key.insert(key, prev_intent);
                }
                None => {
                    if self
                        .active_by_key
                        .get(&key)
                        .is_some_and(|cur| cur.txn_id == token.txn_id)
                    {
                        self.active_by_key.remove(&key);
                    }
                    if let Some(keys) = self.keys_by_txn.get_mut(&token.txn_id) {
                        keys.remove(&key);
                    }
                }
            }
        }
        match token.previous_prepare_hlc {
            Some(prev_hlc) => {
                self.prepare_hlc_by_txn.insert(token.txn_id, prev_hlc);
            }
            None => {
                self.prepare_hlc_by_txn.remove(&token.txn_id);
            }
        }
        if !token.had_txn_entry
            && self
                .keys_by_txn
                .get(&token.txn_id)
                .is_some_and(BTreeSet::is_empty)
        {
            self.keys_by_txn.remove(&token.txn_id);
        }
    }
}

#[derive(Debug, Default)]
pub struct AnchorTxnRecordTable {
    records: HashMap<DistTxnId, DistTxnRecord>,
    terminal_order: VecDeque<DistTxnId>,
}

impl AnchorTxnRecordTable {
    pub fn get(&self, txn_id: DistTxnId) -> Option<&DistTxnRecord> {
        self.records.get(&txn_id)
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    fn note_terminal(&mut self, txn_id: DistTxnId) {
        if self
            .records
            .get(&txn_id)
            .is_some_and(|r| r.status.is_terminal())
        {
            self.terminal_order.push_back(txn_id);
        }
        while self.records.len() > MAX_ANCHOR_RECORDS_PER_RANGE {
            let Some(evict_id) = self.terminal_order.pop_front() else {
                break;
            };
            if self
                .records
                .get(&evict_id)
                .is_some_and(|rec| rec.status.is_terminal())
            {
                self.records.remove(&evict_id);
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct DistTxnParticipantEngine {
    ranges: RwLock<HashMap<RangeKey, RangeIntentTable>>,
    anchors: RwLock<HashMap<RangeKey, AnchorTxnRecordTable>>,
}

impl DistTxnParticipantEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn prepare_range(
        &self,
        req: PrepareRangeRequest,
        authority: RangeAuthorityContext,
        hlc: &HybridLogicalClock,
        term: u64,
    ) -> (
        PrepareRangeReply,
        Option<(PreparedIntentBatch, PrepareRollbackToken)>,
    ) {
        let observed_hlc = match observe_remote_hlc(hlc, req.sender_hlc.as_ref()) {
            Ok(ts) => ts,
            Err(err) => {
                return (
                    prepare_error_reply(
                        hlc.current(),
                        ERR_CODE_CLOCK_ERROR,
                        err.to_string(),
                        authority,
                    ),
                    None,
                );
            }
        };
        if let Some((code, msg)) = check_prepare_authority(&req, authority) {
            return (
                prepare_error_reply(observed_hlc, code, msg, authority),
                None,
            );
        }
        let validated = match decode_and_prepare_intents(&req, hlc, authority, term) {
            Ok(val) => val,
            Err((code, msg)) => {
                return (
                    prepare_error_reply(hlc.current(), code, msg, authority),
                    None,
                );
            }
        };
        let (txn_id, prepare_hlc, batch) = validated;
        let range_key = (req.collection.clone(), req.range_id);
        let rollback = {
            let mut ranges = self.ranges.write();
            let table = ranges.entry(range_key).or_default();
            if let Some(decision) = table.finalized.get(&txn_id) {
                let (code, msg) = finalized_prepare_rejection(txn_id, decision);
                return (prepare_error_reply(prepare_hlc, code, msg, authority), None);
            }
            if let Err((code, msg)) = table.check_wait_die_conflicts(&batch.intents) {
                return (prepare_error_reply(prepare_hlc, code, msg, authority), None);
            }
            table.stage_intents(
                txn_id,
                &req.collection,
                req.range_id,
                prepare_hlc,
                &batch.intents,
            )
        };
        let reply = PrepareRangeReply {
            prepared: true,
            prepare_hlc: Some(hlc_to_proto(prepare_hlc)),
            responder_hlc: Some(hlc_to_proto(prepare_hlc)),
            error_code: String::new(),
            error_message: String::new(),
            current_epoch: authority.current_epoch,
            current_lsn: authority.current_lsn,
        };
        (reply, Some((batch, rollback)))
    }

    pub fn rollback_staged_prepare(&self, token: PrepareRollbackToken) {
        let range_key = (token.collection.clone(), token.range_id);
        let mut ranges = self.ranges.write();
        if let Some(table) = ranges.get_mut(&range_key) {
            table.rollback_staged(token);
        }
    }

    pub fn commit_range(
        &self,
        req: CommitRangeRequest,
        authority: RangeAuthorityContext,
        hlc: &HybridLogicalClock,
    ) -> CommitRangeOutcome {
        let responder_hlc = match observe_commit_hlc(hlc, &req) {
            Ok(ts) => ts,
            Err(err) => {
                return commit_error_outcome(
                    hlc.current(),
                    format!("{ERR_CODE_CLOCK_ERROR}: {err}"),
                );
            }
        };
        if let Some(msg) = check_owner_and_lease_authority(&req.collection, req.range_id, authority)
        {
            return commit_error_outcome(responder_hlc, msg);
        }
        let txn_id = match parse_txn_id_bytes(&req.txn_id) {
            Ok(id) => id,
            Err(msg) => {
                return commit_error_outcome(
                    responder_hlc,
                    format!("{ERR_CODE_INVALID_REQUEST}: {msg}"),
                );
            }
        };
        if req.collection.is_empty() {
            return commit_error_outcome(
                responder_hlc,
                format!("{ERR_CODE_INVALID_REQUEST}: collection must not be empty"),
            );
        }
        let commit_hlc = hlc_from_proto(req.commit_hlc.as_ref());
        if commit_hlc.is_zero() {
            return commit_error_outcome(
                responder_hlc,
                format!("{ERR_CODE_INVALID_REQUEST}: commit_hlc must be non-zero"),
            );
        }
        let range_key = (req.collection, req.range_id);
        let mut ranges = self.ranges.write();
        let table = ranges.entry(range_key).or_default();
        if let Some(decision) = table.finalized.get(&txn_id) {
            return match decision {
                FinalizedRangeDecision::Committed { committed_lsn, .. } => CommitRangeOutcome {
                    reply: CommitRangeReply {
                        committed: true,
                        already_committed: true,
                        responder_hlc: Some(hlc_to_proto(responder_hlc)),
                        error_message: String::new(),
                        committed_lsn: *committed_lsn,
                    },
                    promoted_intents: Vec::new(),
                },
                FinalizedRangeDecision::Aborted { reason } => commit_error_outcome(
                    responder_hlc,
                    format!(
                        "{ERR_CODE_ALREADY_ABORTED}: txn {txn_id} was already aborted ({reason})"
                    ),
                ),
            };
        }
        if let Some(prepare_hlc) = table
            .prepare_hlc_by_txn
            .get(&txn_id)
            .copied()
            .filter(|&prep| commit_hlc < prep)
        {
            return commit_error_outcome(
                responder_hlc,
                format!(
                    "{ERR_CODE_INVALID_REQUEST}: commit_hlc {commit_hlc} precedes \
                     prepare_hlc {prepare_hlc}"
                ),
            );
        }
        let promoted_intents = table.remove_txn_intents(txn_id);
        let committed_lsn = authority.current_lsn;
        table.record_finalized(
            txn_id,
            FinalizedRangeDecision::Committed {
                commit_hlc,
                committed_lsn,
            },
        );
        CommitRangeOutcome {
            reply: CommitRangeReply {
                committed: true,
                already_committed: false,
                responder_hlc: Some(hlc_to_proto(responder_hlc)),
                error_message: String::new(),
                committed_lsn,
            },
            promoted_intents,
        }
    }

    pub fn abort_range(
        &self,
        req: AbortRangeRequest,
        authority: RangeAuthorityContext,
        hlc: &HybridLogicalClock,
    ) -> AbortRangeReply {
        let responder_hlc = match observe_remote_hlc(hlc, req.sender_hlc.as_ref()) {
            Ok(ts) => ts,
            Err(err) => {
                return abort_error_reply(hlc.current(), format!("{ERR_CODE_CLOCK_ERROR}: {err}"));
            }
        };
        if let Some(msg) = check_owner_and_lease_authority(&req.collection, req.range_id, authority)
        {
            return abort_error_reply(responder_hlc, msg);
        }
        let txn_id = match parse_txn_id_bytes(&req.txn_id) {
            Ok(id) => id,
            Err(msg) => {
                return abort_error_reply(
                    responder_hlc,
                    format!("{ERR_CODE_INVALID_REQUEST}: {msg}"),
                );
            }
        };
        if req.collection.is_empty() {
            return abort_error_reply(
                responder_hlc,
                format!("{ERR_CODE_INVALID_REQUEST}: collection must not be empty"),
            );
        }
        if req.reason.len() > MAX_ABORT_REASON_BYTES {
            return abort_error_reply(
                responder_hlc,
                format!(
                    "{ERR_CODE_INVALID_REQUEST}: abort reason length {} exceeds limit \
                     {MAX_ABORT_REASON_BYTES}",
                    req.reason.len()
                ),
            );
        }
        let range_key = (req.collection, req.range_id);
        let mut ranges = self.ranges.write();
        let table = ranges.entry(range_key).or_default();
        if let Some(decision) = table.finalized.get(&txn_id) {
            return match decision {
                FinalizedRangeDecision::Aborted { .. } => AbortRangeReply {
                    aborted: true,
                    responder_hlc: Some(hlc_to_proto(responder_hlc)),
                    error_message: String::new(),
                },
                FinalizedRangeDecision::Committed { commit_hlc, .. } => abort_error_reply(
                    responder_hlc,
                    format!(
                        "{ERR_CODE_ALREADY_COMMITTED}: txn {txn_id} already committed at \
                         {commit_hlc}"
                    ),
                ),
            };
        }
        let _ = table.remove_txn_intents(txn_id);
        table.record_finalized(
            txn_id,
            FinalizedRangeDecision::Aborted { reason: req.reason },
        );
        AbortRangeReply {
            aborted: true,
            responder_hlc: Some(hlc_to_proto(responder_hlc)),
            error_message: String::new(),
        }
    }

    pub fn upsert_anchor_record(
        &self,
        record: DistTxnRecord,
        stamp: RangeReplicationStamp,
    ) -> Result<ChangeRecord, AnchorRecordError> {
        record.validate()?;
        let anchor_key = (record.anchor_collection.clone(), record.anchor_range_id);
        let txn_id = record.txn_id;
        let mut anchors = self.anchors.write();
        let table = anchors.entry(anchor_key).or_default();
        let (was_terminal, stored) = if let Some(existing) = table.records.get(&txn_id) {
            let was_terminal = existing.status.is_terminal();
            let mut merged = existing.clone();
            merged.transition_to(record.status.clone(), record.updated_at_ms)?;
            if merged.status.is_pending() || merged.status.is_staging() {
                merged.heartbeat_expires_at_ms = merged
                    .heartbeat_expires_at_ms
                    .max(record.heartbeat_expires_at_ms);
                if !record.participants.is_empty() {
                    merged.participants = record.participants;
                }
            }
            (was_terminal, merged)
        } else {
            (false, record)
        };
        let change_record = encode_dist_txn_record_change_record(&stored, stamp)?;
        let entered_terminal = !was_terminal && stored.status.is_terminal();
        table.records.insert(txn_id, stored);
        if entered_terminal {
            table.note_terminal(txn_id);
        }
        Ok(change_record)
    }

    pub fn transition_anchor_record(
        &self,
        anchor_collection: &str,
        anchor_range_id: u64,
        txn_id: DistTxnId,
        next_status: DistTxnStatus,
        now_ms: u64,
        stamp: RangeReplicationStamp,
    ) -> Result<(DistTxnRecord, ChangeRecord), AnchorRecordError> {
        self.transition_anchor_record_inner(
            anchor_collection,
            anchor_range_id,
            txn_id,
            next_status,
            now_ms,
            stamp,
            false,
        )
    }

    pub fn transition_anchor_record_if_pending(
        &self,
        anchor_collection: &str,
        anchor_range_id: u64,
        txn_id: DistTxnId,
        next_status: DistTxnStatus,
        now_ms: u64,
        stamp: RangeReplicationStamp,
    ) -> Result<(DistTxnRecord, ChangeRecord), AnchorRecordError> {
        self.transition_anchor_record_inner(
            anchor_collection,
            anchor_range_id,
            txn_id,
            next_status,
            now_ms,
            stamp,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn transition_anchor_record_inner(
        &self,
        anchor_collection: &str,
        anchor_range_id: u64,
        txn_id: DistTxnId,
        next_status: DistTxnStatus,
        now_ms: u64,
        stamp: RangeReplicationStamp,
        require_pending: bool,
    ) -> Result<(DistTxnRecord, ChangeRecord), AnchorRecordError> {
        let anchor_key = (anchor_collection.to_string(), anchor_range_id);
        let mut anchors = self.anchors.write();
        let table = anchors
            .get_mut(&anchor_key)
            .ok_or_else(|| AnchorRecordError::NotFound {
                anchor_collection: anchor_collection.to_string(),
                anchor_range_id,
                txn_id,
            })?;
        let current = table
            .records
            .get(&txn_id)
            .ok_or_else(|| AnchorRecordError::NotFound {
                anchor_collection: anchor_collection.to_string(),
                anchor_range_id,
                txn_id,
            })?;
        if require_pending && !current.status.is_pending() {
            return Err(AnchorRecordError::Txn(
                DistTxnError::ConflictingTransition {
                    current: current.status.clone(),
                    attempted: next_status,
                },
            ));
        }
        let was_terminal = current.status.is_terminal();
        let mut updated = current.clone();
        updated.transition_to(next_status, now_ms)?;
        let change_record = encode_dist_txn_record_change_record(&updated, stamp)?;
        let is_now_terminal = updated.status.is_terminal();
        table.records.insert(txn_id, updated.clone());
        if !was_terminal && is_now_terminal {
            table.note_terminal(txn_id);
        }
        Ok((updated, change_record))
    }

    pub fn get_anchor_record(
        &self,
        anchor_collection: &str,
        anchor_range_id: u64,
        txn_id: DistTxnId,
    ) -> Option<DistTxnRecord> {
        let anchors = self.anchors.read();
        anchors
            .get(&(anchor_collection.to_string(), anchor_range_id))
            .and_then(|table| table.get(txn_id))
            .cloned()
    }

    pub fn query_txn_status(
        &self,
        req: QueryTxnStatusRequest,
        authority: RangeAuthorityContext,
        hlc: &HybridLogicalClock,
    ) -> QueryTxnStatusReply {
        let responder_hlc = match observe_remote_hlc(hlc, req.sender_hlc.as_ref()) {
            Ok(ts) => ts,
            Err(_) => return query_status_not_found(ERR_CODE_CLOCK_ERROR, hlc.current()),
        };
        if !authority.lease_valid {
            return query_status_not_found(ERR_CODE_LEASE_INVALID, responder_hlc);
        }
        if !authority.is_owner {
            return query_status_not_found(ERR_CODE_NOT_OWNER, responder_hlc);
        }
        if let Some(probe_txn_id) = decode_participant_intent_probe_txn_id(&req.txn_id) {
            return self.query_participant_intent_status(
                &req.anchor_collection,
                req.anchor_range_id,
                probe_txn_id,
                responder_hlc,
            );
        }
        let Ok(txn_id) = parse_txn_id_bytes(&req.txn_id) else {
            return query_status_not_found(ERR_CODE_INVALID_REQUEST, responder_hlc);
        };
        let anchors = self.anchors.read();
        let Some(rec) = anchors
            .get(&(req.anchor_collection, req.anchor_range_id))
            .and_then(|table| table.get(txn_id))
        else {
            return query_status_not_found("", responder_hlc);
        };
        let (status, commit_hlc, abort_reason) = match &rec.status {
            DistTxnStatus::Pending => (STATUS_PENDING.to_string(), None, String::new()),
            DistTxnStatus::Staging { commit_hlc } => (
                STATUS_STAGING.to_string(),
                Some(hlc_to_proto(*commit_hlc)),
                String::new(),
            ),
            DistTxnStatus::Committed { commit_hlc } => (
                STATUS_COMMITTED.to_string(),
                Some(hlc_to_proto(*commit_hlc)),
                String::new(),
            ),
            DistTxnStatus::Aborted { reason } => (STATUS_ABORTED.to_string(), None, reason.clone()),
        };
        QueryTxnStatusReply {
            found: true,
            status,
            commit_hlc,
            abort_reason,
            heartbeat_expires_at_ms: rec.heartbeat_expires_at_ms,
            responder_hlc: Some(hlc_to_proto(responder_hlc)),
        }
    }

    fn query_participant_intent_status(
        &self,
        collection: &str,
        range_id: u64,
        txn_id: DistTxnId,
        responder_hlc: HlcTimestamp,
    ) -> QueryTxnStatusReply {
        let ranges = self.ranges.read();
        let Some(table) = ranges.get(&(collection.to_string(), range_id)) else {
            return query_status_not_found("", responder_hlc);
        };
        if let Some(decision) = table.finalized.get(&txn_id) {
            return match decision {
                FinalizedRangeDecision::Committed { commit_hlc, .. } => QueryTxnStatusReply {
                    found: true,
                    status: STATUS_COMMITTED.to_string(),
                    commit_hlc: Some(hlc_to_proto(*commit_hlc)),
                    abort_reason: String::new(),
                    heartbeat_expires_at_ms: 0,
                    responder_hlc: Some(hlc_to_proto(responder_hlc)),
                },
                FinalizedRangeDecision::Aborted { reason } => QueryTxnStatusReply {
                    found: true,
                    status: STATUS_ABORTED.to_string(),
                    commit_hlc: None,
                    abort_reason: reason.clone(),
                    heartbeat_expires_at_ms: 0,
                    responder_hlc: Some(hlc_to_proto(responder_hlc)),
                },
            };
        }
        let has_intents = table
            .keys_by_txn
            .get(&txn_id)
            .is_some_and(|keys| !keys.is_empty());
        if has_intents {
            let prepare_hlc = table.prepare_hlc_for_txn(txn_id).or_else(|| {
                table
                    .active_intents_for_txn(txn_id)
                    .iter()
                    .map(|intent| intent.prepare_hlc)
                    .max()
            });
            return QueryTxnStatusReply {
                found: true,
                status: STATUS_PREPARED.to_string(),
                commit_hlc: prepare_hlc.map(hlc_to_proto),
                abort_reason: String::new(),
                heartbeat_expires_at_ms: 0,
                responder_hlc: Some(hlc_to_proto(responder_hlc)),
            };
        }
        query_status_not_found("", responder_hlc)
    }

    pub fn heartbeat_txn(
        &self,
        req: HeartbeatTxnRequest,
        authority: RangeAuthorityContext,
        hlc: &HybridLogicalClock,
        now_ms: u64,
    ) -> HeartbeatTxnReply {
        let responder_hlc = match observe_remote_hlc(hlc, req.sender_hlc.as_ref()) {
            Ok(ts) => ts,
            Err(err) => {
                return HeartbeatTxnReply {
                    extended: false,
                    status: String::new(),
                    responder_hlc: Some(hlc_to_proto(hlc.current())),
                    error_message: format!("{ERR_CODE_CLOCK_ERROR}: {err}"),
                };
            }
        };
        if let Some(msg) =
            check_owner_and_lease_authority(&req.anchor_collection, req.anchor_range_id, authority)
        {
            return HeartbeatTxnReply {
                extended: false,
                status: String::new(),
                responder_hlc: Some(hlc_to_proto(responder_hlc)),
                error_message: msg,
            };
        }
        let txn_id = match parse_txn_id_bytes(&req.txn_id) {
            Ok(id) => id,
            Err(msg) => {
                return HeartbeatTxnReply {
                    extended: false,
                    status: String::new(),
                    responder_hlc: Some(hlc_to_proto(responder_hlc)),
                    error_message: format!("{ERR_CODE_INVALID_REQUEST}: {msg}"),
                };
            }
        };
        let mut anchors = self.anchors.write();
        let Some(rec) = anchors
            .get_mut(&(req.anchor_collection, req.anchor_range_id))
            .and_then(|table| table.records.get_mut(&txn_id))
        else {
            return HeartbeatTxnReply {
                extended: false,
                status: String::new(),
                responder_hlc: Some(hlc_to_proto(responder_hlc)),
                error_message: format!("transaction record {txn_id} not found"),
            };
        };
        match &rec.status {
            DistTxnStatus::Pending | DistTxnStatus::Staging { .. } => {
                let status = if rec.status.is_staging() {
                    STATUS_STAGING
                } else {
                    STATUS_PENDING
                };
                rec.heartbeat_expires_at_ms =
                    rec.heartbeat_expires_at_ms.max(req.new_expires_at_ms);
                rec.updated_at_ms = rec.updated_at_ms.max(now_ms);
                HeartbeatTxnReply {
                    extended: true,
                    status: status.to_string(),
                    responder_hlc: Some(hlc_to_proto(responder_hlc)),
                    error_message: String::new(),
                }
            }
            DistTxnStatus::Committed { .. } => HeartbeatTxnReply {
                extended: false,
                status: STATUS_COMMITTED.to_string(),
                responder_hlc: Some(hlc_to_proto(responder_hlc)),
                error_message: format!(
                    "{ERR_CODE_ALREADY_COMMITTED}: cannot extend heartbeat for committed txn \
                     {txn_id}"
                ),
            },
            DistTxnStatus::Aborted { reason } => HeartbeatTxnReply {
                extended: false,
                status: STATUS_ABORTED.to_string(),
                responder_hlc: Some(hlc_to_proto(responder_hlc)),
                error_message: format!(
                    "{ERR_CODE_ALREADY_ABORTED}: cannot extend heartbeat for aborted txn \
                     {txn_id} ({reason})"
                ),
            },
        }
    }

    pub fn rehydrate_write_intent_change_record(
        &self,
        record: &ChangeRecord,
    ) -> Result<WriteIntent, DistTxnCodecError> {
        let intent = decode_write_intent_change_record(record)?;
        let range_key = (intent.collection.clone(), intent.range_id);
        let mut ranges = self.ranges.write();
        let table = ranges.entry(range_key).or_default();
        if table.finalized.contains_key(&intent.txn_id) {
            return Ok(intent);
        }
        table
            .active_by_key
            .insert(intent.key.clone(), intent.clone());
        table
            .keys_by_txn
            .entry(intent.txn_id)
            .or_default()
            .insert(intent.key.clone());
        let prep_entry = table
            .prepare_hlc_by_txn
            .entry(intent.txn_id)
            .or_insert(intent.prepare_hlc);
        *prep_entry = (*prep_entry).max(intent.prepare_hlc);
        Ok(intent)
    }

    pub fn rehydrate_dist_txn_change_record(
        &self,
        record: &ChangeRecord,
    ) -> Result<DistTxnRecord, DistTxnCodecError> {
        let txn_record = decode_dist_txn_record_change_record(record)?;
        let anchor_key = (
            txn_record.anchor_collection.clone(),
            txn_record.anchor_range_id,
        );
        let mut anchors = self.anchors.write();
        let table = anchors.entry(anchor_key).or_default();
        if let Some(existing) = table.records.get(&txn_record.txn_id).filter(|rec| {
            (rec.status.is_terminal() && !txn_record.status.is_terminal())
                || (rec.status.is_staging() && txn_record.status.is_pending())
        }) {
            return Ok(existing.clone());
        }
        let was_terminal = table
            .records
            .get(&txn_record.txn_id)
            .is_some_and(|rec| rec.status.is_terminal());
        let entered_terminal = !was_terminal && txn_record.status.is_terminal();
        let txn_id = txn_record.txn_id;
        table.records.insert(txn_id, txn_record.clone());
        if entered_terminal {
            table.note_terminal(txn_id);
        }
        Ok(txn_record)
    }

    pub fn range_active_intent(
        &self,
        collection: &str,
        range_id: u64,
        key: &[u8],
    ) -> Option<WriteIntent> {
        self.ranges
            .read()
            .get(&(collection.to_string(), range_id))
            .and_then(|table| table.active_intent_for_key(key))
            .cloned()
    }

    pub fn range_active_intent_count(&self, collection: &str, range_id: u64) -> usize {
        self.ranges
            .read()
            .get(&(collection.to_string(), range_id))
            .map_or(0, RangeIntentTable::active_intent_count)
    }

    pub fn range_finalized_decision(
        &self,
        collection: &str,
        range_id: u64,
        txn_id: DistTxnId,
    ) -> Option<FinalizedRangeDecision> {
        self.ranges
            .read()
            .get(&(collection.to_string(), range_id))
            .and_then(|table| table.finalized_decision(txn_id))
            .cloned()
    }

    pub fn range_prepare_hlc(
        &self,
        collection: &str,
        range_id: u64,
        txn_id: DistTxnId,
    ) -> Option<HlcTimestamp> {
        self.ranges
            .read()
            .get(&(collection.to_string(), range_id))
            .and_then(|table| {
                let has_intents = table
                    .keys_by_txn
                    .get(&txn_id)
                    .is_some_and(|keys| !keys.is_empty());
                if !has_intents {
                    return None;
                }
                table.prepare_hlc_for_txn(txn_id).or_else(|| {
                    table
                        .active_intents_for_txn(txn_id)
                        .iter()
                        .map(|intent| intent.prepare_hlc)
                        .max()
                })
            })
    }

    pub fn rehydrate_range_intents(&self, records: &[ChangeRecord]) -> RehydratedRangeSummary {
        let mut summary = RehydratedRangeSummary::default();
        for record in records {
            if record.is_write_intent() {
                match self.rehydrate_write_intent_change_record(record) {
                    Ok(_) => summary.write_intents_rehydrated += 1,
                    Err(_) => summary.decode_errors += 1,
                }
            } else if record.is_dist_txn_record() {
                match self.rehydrate_dist_txn_change_record(record) {
                    Ok(_) => summary.anchor_records_rehydrated += 1,
                    Err(_) => summary.decode_errors += 1,
                }
            } else {
                summary.ignored_records += 1;
            }
        }
        summary
    }

    pub fn list_in_doubt_txns(&self) -> Vec<InDoubtTxnSummary> {
        let ranges = self.ranges.read();
        let mut summaries = Vec::new();
        for ((collection, range_id), table) in ranges.iter() {
            for (&txn_id, keys) in &table.keys_by_txn {
                if keys.is_empty() || table.finalized.contains_key(&txn_id) {
                    continue;
                }
                let intents = table.active_intents_for_txn(txn_id);
                let Some(first) = intents.first() else {
                    continue;
                };
                let earliest_expires_at_ms = intents
                    .iter()
                    .map(|intent| intent.expires_at_ms)
                    .min()
                    .unwrap_or(0);
                let prepare_hlc = table
                    .prepare_hlc_for_txn(txn_id)
                    .unwrap_or(first.prepare_hlc);
                summaries.push(InDoubtTxnSummary {
                    txn_id,
                    anchor_collection: first.anchor_collection.clone(),
                    anchor_range_id: first.anchor_range_id,
                    participant_collection: collection.clone(),
                    participant_range_id: *range_id,
                    intent_count: intents.len(),
                    earliest_expires_at_ms,
                    prepare_hlc,
                });
            }
        }
        summaries.sort_by(|left, right| {
            left.earliest_expires_at_ms
                .cmp(&right.earliest_expires_at_ms)
                .then_with(|| {
                    left.participant_collection
                        .cmp(&right.participant_collection)
                })
                .then_with(|| left.participant_range_id.cmp(&right.participant_range_id))
                .then_with(|| left.txn_id.cmp(&right.txn_id))
        });
        summaries
    }

    pub fn list_expired_pending_anchors(&self, now_ms: u64) -> Vec<DistTxnRecord> {
        let anchors = self.anchors.read();
        let mut expired = Vec::new();
        for table in anchors.values() {
            for record in table.records.values() {
                if record.is_heartbeat_expired(now_ms) {
                    expired.push(record.clone());
                }
            }
        }
        expired.sort_by(|left, right| {
            left.heartbeat_expires_at_ms
                .cmp(&right.heartbeat_expires_at_ms)
                .then_with(|| left.anchor_collection.cmp(&right.anchor_collection))
                .then_with(|| left.anchor_range_id.cmp(&right.anchor_range_id))
                .then_with(|| left.txn_id.cmp(&right.txn_id))
        });
        expired
    }

    pub fn list_staging_anchors(&self) -> Vec<DistTxnRecord> {
        let anchors = self.anchors.read();
        let mut staging = Vec::new();
        for table in anchors.values() {
            for record in table.records.values() {
                if record.status.is_staging() {
                    staging.push(record.clone());
                }
            }
        }
        staging.sort_by(|left, right| {
            left.updated_at_ms
                .cmp(&right.updated_at_ms)
                .then_with(|| left.anchor_collection.cmp(&right.anchor_collection))
                .then_with(|| left.anchor_range_id.cmp(&right.anchor_range_id))
                .then_with(|| left.txn_id.cmp(&right.txn_id))
        });
        staging
    }

    #[allow(clippy::too_many_arguments)]
    pub fn resolve_blocking_intent(
        &self,
        collection: &str,
        range_id: u64,
        key: &[u8],
        decision: Option<DistTxnStatus>,
        authority: RangeAuthorityContext,
        hlc: &HybridLogicalClock,
        now_ms: u64,
    ) -> BlockingIntentOutcome {
        let Some(intent) = self.range_active_intent(collection, range_id, key) else {
            return BlockingIntentOutcome::NoBlockingIntent;
        };
        let txn_id = intent.txn_id;
        let sender_hlc = hlc.now().ok().map(hlc_to_proto);
        match decision {
            Some(DistTxnStatus::Committed { commit_hlc }) => {
                let outcome = self.commit_range(
                    CommitRangeRequest {
                        txn_id: txn_id.as_bytes().to_vec(),
                        collection: collection.to_string(),
                        range_id,
                        commit_hlc: Some(hlc_to_proto(commit_hlc)),
                        sender_hlc,
                    },
                    authority,
                    hlc,
                );
                if outcome.reply.committed {
                    BlockingIntentOutcome::ResolvedCommitted {
                        txn_id,
                        commit_hlc,
                        promoted_intents: outcome.promoted_intents.len(),
                    }
                } else {
                    BlockingIntentOutcome::StillActive {
                        txn_id,
                        anchor_collection: intent.anchor_collection,
                        anchor_range_id: intent.anchor_range_id,
                        expires_at_ms: intent.expires_at_ms,
                    }
                }
            }
            Some(DistTxnStatus::Aborted { reason }) => {
                let reply = self.abort_range(
                    AbortRangeRequest {
                        txn_id: txn_id.as_bytes().to_vec(),
                        collection: collection.to_string(),
                        range_id,
                        reason: reason.clone(),
                        sender_hlc,
                    },
                    authority,
                    hlc,
                );
                if reply.aborted {
                    BlockingIntentOutcome::ResolvedAborted { txn_id, reason }
                } else {
                    BlockingIntentOutcome::StillActive {
                        txn_id,
                        anchor_collection: intent.anchor_collection,
                        anchor_range_id: intent.anchor_range_id,
                        expires_at_ms: intent.expires_at_ms,
                    }
                }
            }
            None if intent.is_expired(now_ms) => {
                let reason = "intent_expired_without_anchor_record".to_string();
                let reply = self.abort_range(
                    AbortRangeRequest {
                        txn_id: txn_id.as_bytes().to_vec(),
                        collection: collection.to_string(),
                        range_id,
                        reason: reason.clone(),
                        sender_hlc,
                    },
                    authority,
                    hlc,
                );
                if reply.aborted {
                    BlockingIntentOutcome::ResolvedAborted { txn_id, reason }
                } else {
                    BlockingIntentOutcome::StillActive {
                        txn_id,
                        anchor_collection: intent.anchor_collection,
                        anchor_range_id: intent.anchor_range_id,
                        expires_at_ms: intent.expires_at_ms,
                    }
                }
            }
            Some(DistTxnStatus::Pending | DistTxnStatus::Staging { .. }) | None => {
                BlockingIntentOutcome::StillActive {
                    txn_id,
                    anchor_collection: intent.anchor_collection,
                    anchor_range_id: intent.anchor_range_id,
                    expires_at_ms: intent.expires_at_ms,
                }
            }
        }
    }
}

fn check_prepare_authority(
    req: &PrepareRangeRequest,
    authority: RangeAuthorityContext,
) -> Option<(&'static str, String)> {
    if !authority.lease_valid {
        return Some((
            ERR_CODE_LEASE_INVALID,
            format!(
                "cluster owner lease invalid for {}/{}",
                req.collection, req.range_id
            ),
        ));
    }
    if !authority.is_owner {
        return Some((
            ERR_CODE_NOT_OWNER,
            format!(
                "local node does not own {}/{}",
                req.collection, req.range_id
            ),
        ));
    }
    if authority.current_epoch != req.expected_epoch {
        return Some((
            ERR_CODE_EPOCH_MISMATCH,
            format!(
                "ownership epoch mismatch for {}/{}: expected {}, actual {}",
                req.collection, req.range_id, req.expected_epoch, authority.current_epoch
            ),
        ));
    }
    None
}

fn check_owner_and_lease_authority(
    collection: &str,
    range_id: u64,
    authority: RangeAuthorityContext,
) -> Option<String> {
    if !authority.lease_valid {
        return Some(format!(
            "{ERR_CODE_LEASE_INVALID}: cluster owner lease invalid for {collection}/{range_id}"
        ));
    }
    if !authority.is_owner {
        return Some(format!(
            "{ERR_CODE_NOT_OWNER}: local node does not own {collection}/{range_id}"
        ));
    }
    None
}

fn decode_and_prepare_intents(
    req: &PrepareRangeRequest,
    hlc: &HybridLogicalClock,
    authority: RangeAuthorityContext,
    term: u64,
) -> Result<(DistTxnId, HlcTimestamp, PreparedIntentBatch), (&'static str, String)> {
    let txn_id = parse_txn_id_bytes(&req.txn_id).map_err(|msg| (ERR_CODE_INVALID_REQUEST, msg))?;
    if req.collection.is_empty() {
        return Err((
            ERR_CODE_INVALID_REQUEST,
            "collection must not be empty".to_string(),
        ));
    }
    if req.anchor_collection.is_empty() {
        return Err((
            ERR_CODE_INVALID_REQUEST,
            "anchor_collection must not be empty".to_string(),
        ));
    }
    if req.intents.len() > MAX_INTENTS_PER_PREPARE {
        return Err((
            ERR_CODE_INTENT_LIMIT_EXCEEDED,
            format!(
                "prepare intent count {} exceeds limit {MAX_INTENTS_PER_PREPARE}",
                req.intents.len()
            ),
        ));
    }
    let req_start_hlc = hlc_from_proto(req.start_hlc.as_ref());
    let max_start_hlc = req.intents.iter().fold(req_start_hlc, |acc, item| {
        acc.max(hlc_from_proto(item.txn_start_hlc.as_ref()))
    });
    if !max_start_hlc.is_zero() && hlc.current() < max_start_hlc {
        hlc.observe(max_start_hlc)
            .map_err(|err| (ERR_CODE_CLOCK_ERROR, err.to_string()))?;
    }
    let prepare_hlc = hlc
        .now()
        .map_err(|err| (ERR_CODE_CLOCK_ERROR, err.to_string()))?;
    assert!(
        prepare_hlc >= max_start_hlc,
        "invariant: assigned prepare_hlc must not precede transaction start_hlc"
    );
    let mut intents = Vec::with_capacity(req.intents.len());
    for proto in &req.intents {
        intents.push(
            convert_intent_proto(proto, req, txn_id, req_start_hlc, prepare_hlc)
                .map_err(|msg| (ERR_CODE_INVALID_REQUEST, msg))?,
        );
    }
    let stamp = RangeReplicationStamp {
        term,
        lsn: authority.current_lsn.saturating_add(1),
        epoch: req.expected_epoch,
    };
    let batch = PreparedIntentBatch::build(
        txn_id,
        req.collection.clone(),
        req.range_id,
        prepare_hlc,
        intents,
        stamp,
    )
    .map_err(|err| (ERR_CODE_INVALID_REQUEST, err.to_string()))?;
    Ok((txn_id, prepare_hlc, batch))
}

fn convert_intent_proto(
    proto: &WriteIntentProto,
    req: &PrepareRangeRequest,
    txn_id: DistTxnId,
    req_start_hlc: HlcTimestamp,
    prepare_hlc: HlcTimestamp,
) -> Result<WriteIntent, String> {
    let intent_txn_id = parse_txn_id_bytes(&proto.txn_id)?;
    if intent_txn_id != txn_id {
        return Err(format!(
            "intent txn_id {intent_txn_id} does not match request txn_id {txn_id}"
        ));
    }
    if proto.collection != req.collection || proto.range_id != req.range_id {
        return Err(format!(
            "intent target {}/{} does not match request target {}/{}",
            proto.collection, proto.range_id, req.collection, req.range_id
        ));
    }
    if proto.expected_epoch != req.expected_epoch {
        return Err(format!(
            "intent expected_epoch {} does not match request expected_epoch {}",
            proto.expected_epoch, req.expected_epoch
        ));
    }
    let op_byte = u8::try_from(proto.op_kind)
        .map_err(|_| format!("invalid write intent op_kind {}", proto.op_kind))?;
    let op_kind = IntentOpKind::from_wire_byte(op_byte)
        .ok_or_else(|| format!("unknown write intent op_kind {}", proto.op_kind))?;
    let txn_start_hlc = match proto.txn_start_hlc.as_ref() {
        Some(ts_proto) => {
            let parsed = hlc_from_proto(Some(ts_proto));
            if !req_start_hlc.is_zero() && parsed != req_start_hlc {
                return Err(format!(
                    "intent txn_start_hlc {parsed} does not match request start_hlc \
                     {req_start_hlc}"
                ));
            }
            parsed
        }
        None => req_start_hlc,
    };
    let (anchor_collection, anchor_range_id) = if proto.anchor_collection.is_empty() {
        (req.anchor_collection.clone(), req.anchor_range_id)
    } else {
        if proto.anchor_collection != req.anchor_collection
            || proto.anchor_range_id != req.anchor_range_id
        {
            return Err(format!(
                "intent anchor {}/{} does not match request anchor {}/{}",
                proto.anchor_collection,
                proto.anchor_range_id,
                req.anchor_collection,
                req.anchor_range_id
            ));
        }
        (proto.anchor_collection.clone(), proto.anchor_range_id)
    };
    let txn_priority = if proto.txn_priority != 0 {
        proto.txn_priority
    } else {
        req.txn_priority
    };
    let expires_at_ms = if proto.expires_at_ms != 0 {
        proto.expires_at_ms
    } else {
        req.expires_at_ms
    };
    let intent = WriteIntent {
        txn_id,
        collection: proto.collection.clone(),
        range_id: proto.range_id,
        key: proto.key.clone(),
        op_kind,
        payload: proto.payload.clone(),
        prepare_hlc,
        txn_start_hlc,
        txn_priority,
        anchor_collection,
        anchor_range_id,
        expected_epoch: proto.expected_epoch,
        expires_at_ms,
    };
    intent.validate().map_err(|err| err.to_string())?;
    Ok(intent)
}

fn observe_commit_hlc(
    hlc: &HybridLogicalClock,
    req: &CommitRangeRequest,
) -> Result<HlcTimestamp, HlcError> {
    let observed = observe_remote_hlc(hlc, req.sender_hlc.as_ref())?;
    let commit_ts = hlc_from_proto(req.commit_hlc.as_ref());
    if !commit_ts.is_zero() && commit_ts > observed {
        hlc.observe(commit_ts)
    } else {
        Ok(observed)
    }
}

fn finalized_prepare_rejection(
    txn_id: DistTxnId,
    decision: &FinalizedRangeDecision,
) -> (&'static str, String) {
    match decision {
        FinalizedRangeDecision::Committed { commit_hlc, .. } => (
            ERR_CODE_ALREADY_COMMITTED,
            format!("txn {txn_id} already committed at {commit_hlc}"),
        ),
        FinalizedRangeDecision::Aborted { reason } => (
            ERR_CODE_ALREADY_ABORTED,
            format!("txn {txn_id} already aborted ({reason})"),
        ),
    }
}

fn prepare_error_reply(
    responder_hlc: HlcTimestamp,
    error_code: &str,
    error_message: String,
    authority: RangeAuthorityContext,
) -> PrepareRangeReply {
    PrepareRangeReply {
        prepared: false,
        prepare_hlc: None,
        responder_hlc: Some(hlc_to_proto(responder_hlc)),
        error_code: error_code.to_string(),
        error_message,
        current_epoch: authority.current_epoch,
        current_lsn: authority.current_lsn,
    }
}

fn commit_error_outcome(responder_hlc: HlcTimestamp, error_message: String) -> CommitRangeOutcome {
    CommitRangeOutcome {
        reply: CommitRangeReply {
            committed: false,
            already_committed: false,
            responder_hlc: Some(hlc_to_proto(responder_hlc)),
            error_message,
            committed_lsn: 0,
        },
        promoted_intents: Vec::new(),
    }
}

fn abort_error_reply(responder_hlc: HlcTimestamp, error_message: String) -> AbortRangeReply {
    AbortRangeReply {
        aborted: false,
        responder_hlc: Some(hlc_to_proto(responder_hlc)),
        error_message,
    }
}

fn query_status_not_found(status: &str, responder_hlc: HlcTimestamp) -> QueryTxnStatusReply {
    QueryTxnStatusReply {
        found: false,
        status: status.to_string(),
        commit_hlc: None,
        abort_reason: String::new(),
        heartbeat_expires_at_ms: 0,
        responder_hlc: Some(hlc_to_proto(responder_hlc)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parking_lot::Mutex;
    use reddb_engine::hlc::DEFAULT_MAX_CLOCK_OFFSET_MS;

    use super::*;
    use crate::cluster::dist_txn::ParticipantRange;

    fn controllable_hlc(initial_ms: u64) -> (HybridLogicalClock, Arc<Mutex<u64>>) {
        let wall = Arc::new(Mutex::new(initial_ms));
        let wall_ref = Arc::clone(&wall);
        let hlc = HybridLogicalClock::with_clock_source(DEFAULT_MAX_CLOCK_OFFSET_MS, move || {
            *wall_ref.lock()
        });
        (hlc, wall)
    }

    fn intent_proto(
        txn_id: DistTxnId,
        collection: &str,
        range_id: u64,
        key: &[u8],
        payload: &[u8],
        start_hlc: HlcTimestamp,
        priority: u32,
        epoch: u64,
    ) -> WriteIntentProto {
        WriteIntentProto {
            txn_id: txn_id.as_bytes().to_vec(),
            collection: collection.to_string(),
            range_id,
            key: key.to_vec(),
            op_kind: u32::from(IntentOpKind::Put.to_wire_byte()),
            payload: payload.to_vec(),
            txn_start_hlc: Some(hlc_to_proto(start_hlc)),
            txn_priority: priority,
            anchor_collection: "accounts".to_string(),
            anchor_range_id: 1,
            expected_epoch: epoch,
            expires_at_ms: 99_000,
        }
    }

    fn prepare_req(
        txn_id: DistTxnId,
        collection: &str,
        range_id: u64,
        epoch: u64,
        start_hlc: HlcTimestamp,
        priority: u32,
        intents: Vec<WriteIntentProto>,
    ) -> PrepareRangeRequest {
        PrepareRangeRequest {
            txn_id: txn_id.as_bytes().to_vec(),
            collection: collection.to_string(),
            range_id,
            expected_epoch: epoch,
            start_hlc: Some(hlc_to_proto(start_hlc)),
            txn_priority: priority,
            anchor_collection: "accounts".to_string(),
            anchor_range_id: 1,
            expires_at_ms: 99_000,
            intents,
            sender_hlc: Some(hlc_to_proto(start_hlc)),
        }
    }

    fn sample_anchor_record(txn_id: DistTxnId, start_hlc: HlcTimestamp) -> DistTxnRecord {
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
                range_id: 7,
                expected_epoch: 4,
            }],
            heartbeat_expires_at_ms: 20_000,
            updated_at_ms: 10_000,
        }
    }

    #[test]
    fn dist_txn_participant_kill_crash_idempotent_commit_and_epoch_fence() {
        let (hlc, _wall) = controllable_hlc(10_000);
        let engine = DistTxnParticipantEngine::new();
        let authority = RangeAuthorityContext::owned(4, 42, true);
        let txn_id = DistTxnId::from_u128(0xAA01);
        let start_hlc = HlcTimestamp::new(10_000, 1);

        // Stale epoch is fenced cleanly before any intent is staged.
        let stale_req = prepare_req(
            txn_id,
            "ledger",
            7,
            3,
            start_hlc,
            10,
            vec![intent_proto(
                txn_id, "ledger", 7, b"k1", b"v1", start_hlc, 10, 3,
            )],
        );
        let (stale_reply, stale_staged) = engine.prepare_range(stale_req, authority, &hlc, 2);
        assert!(!stale_reply.prepared);
        assert_eq!(stale_reply.error_code, ERR_CODE_EPOCH_MISMATCH);
        assert_eq!(stale_reply.current_epoch, 4);
        assert!(stale_staged.is_none());
        assert_eq!(engine.range_active_intent_count("ledger", 7), 0);

        // Matching epoch prepares and produces durable ChangeRecords.
        let ok_req = prepare_req(
            txn_id,
            "ledger",
            7,
            4,
            start_hlc,
            10,
            vec![intent_proto(
                txn_id, "ledger", 7, b"k1", b"v1", start_hlc, 10, 4,
            )],
        );
        let (prep_reply, staged) = engine.prepare_range(ok_req, authority, &hlc, 2);
        assert!(prep_reply.prepared);
        let prepare_hlc = hlc_from_proto(prep_reply.prepare_hlc.as_ref());
        assert!(prepare_hlc > start_hlc);
        let (batch, _rollback) = staged.expect("staged batch produced");
        assert_eq!(batch.change_records.len(), 1);

        // Persist anchor record as ChangeRecord as well.
        let anchor_change = engine
            .upsert_anchor_record(
                sample_anchor_record(txn_id, start_hlc),
                RangeReplicationStamp {
                    term: 2,
                    lsn: 10,
                    epoch: 4,
                },
            )
            .expect("upsert anchor record");

        // Simulate abrupt kill/crash by encoding ChangeRecords to binary wire bytes
        // and rehydrating them into a brand-new participant engine.
        let intent_wire = batch.change_records[0].encode_binary();
        let anchor_wire = anchor_change.encode_binary();
        let recovered = DistTxnParticipantEngine::new();
        let decoded_intent_rec =
            ChangeRecord::decode_binary(&intent_wire).expect("decode intent ChangeRecord");
        let decoded_anchor_rec =
            ChangeRecord::decode_binary(&anchor_wire).expect("decode anchor ChangeRecord");
        let rehydrated_intent = recovered
            .rehydrate_write_intent_change_record(&decoded_intent_rec)
            .expect("rehydrate write intent");
        assert_eq!(rehydrated_intent.txn_id, txn_id);
        assert_eq!(rehydrated_intent.key, b"k1");
        assert_eq!(rehydrated_intent.payload, b"v1");
        let rehydrated_anchor = recovered
            .rehydrate_dist_txn_change_record(&decoded_anchor_rec)
            .expect("rehydrate anchor record");
        assert_eq!(rehydrated_anchor.txn_id, txn_id);
        assert!(rehydrated_anchor.status.is_pending());

        // Commit on recovered engine promotes intent and is idempotent on retry.
        let commit_hlc = HlcTimestamp::new(10_050, 0);
        let commit_req = CommitRangeRequest {
            txn_id: txn_id.as_bytes().to_vec(),
            collection: "ledger".to_string(),
            range_id: 7,
            commit_hlc: Some(hlc_to_proto(commit_hlc)),
            sender_hlc: Some(hlc_to_proto(commit_hlc)),
        };
        let first_commit = recovered.commit_range(commit_req.clone(), authority, &hlc);
        assert!(first_commit.reply.committed);
        assert!(!first_commit.reply.already_committed);
        assert_eq!(first_commit.reply.committed_lsn, 42);
        assert_eq!(first_commit.promoted_intents.len(), 1);
        assert_eq!(recovered.range_active_intent_count("ledger", 7), 0);

        let dup_commit = recovered.commit_range(commit_req, authority, &hlc);
        assert!(dup_commit.reply.committed);
        assert!(dup_commit.reply.already_committed);
        assert_eq!(dup_commit.reply.committed_lsn, 42);
        assert!(dup_commit.promoted_intents.is_empty());

        // Late abort after commit is rejected.
        let late_abort = recovered.abort_range(
            AbortRangeRequest {
                txn_id: txn_id.as_bytes().to_vec(),
                collection: "ledger".to_string(),
                range_id: 7,
                reason: "late timeout".to_string(),
                sender_hlc: Some(hlc_to_proto(commit_hlc)),
            },
            authority,
            &hlc,
        );
        assert!(!late_abort.aborted);
        assert!(late_abort
            .error_message
            .contains(ERR_CODE_ALREADY_COMMITTED));
    }

    #[test]
    fn prepare_enforces_monotonic_hlc_ownership_lease_and_wait_die() {
        let (hlc, _wall) = controllable_hlc(10_000);
        let engine = DistTxnParticipantEngine::new();
        let authority = RangeAuthorityContext::owned(5, 100, true);

        let txn_old = DistTxnId::from_u128(1);
        let txn_young = DistTxnId::from_u128(2);
        let old_start = HlcTimestamp::new(10_000, 1);
        let young_start = HlcTimestamp::new(10_010, 0);

        // Non-owner and expired lease are fenced.
        let req_not_owner = prepare_req(
            txn_old,
            "orders",
            3,
            5,
            old_start,
            10,
            vec![intent_proto(
                txn_old, "orders", 3, b"k1", b"v1", old_start, 10, 5,
            )],
        );
        let (not_owner_reply, _) = engine.prepare_range(
            req_not_owner.clone(),
            RangeAuthorityContext::not_owned(5, 100, true),
            &hlc,
            1,
        );
        assert_eq!(not_owner_reply.error_code, ERR_CODE_NOT_OWNER);

        let (no_lease_reply, _) = engine.prepare_range(
            req_not_owner.clone(),
            RangeAuthorityContext::owned(5, 100, false),
            &hlc,
            1,
        );
        assert_eq!(no_lease_reply.error_code, ERR_CODE_LEASE_INVALID);

        // Older txn prepares k1.
        let (prep1, _) = engine.prepare_range(req_not_owner, authority, &hlc, 1);
        assert!(prep1.prepared);
        let prep1_hlc = hlc_from_proto(prep1.prepare_hlc.as_ref());

        // Same txn re-prepare succeeds idempotently with strictly monotonic prepare_hlc.
        let reprep = prepare_req(
            txn_old,
            "orders",
            3,
            5,
            old_start,
            10,
            vec![intent_proto(
                txn_old,
                "orders",
                3,
                b"k1",
                b"v1-updated",
                old_start,
                10,
                5,
            )],
        );
        let (prep2, _) = engine.prepare_range(reprep, authority, &hlc, 1);
        assert!(prep2.prepared);
        let prep2_hlc = hlc_from_proto(prep2.prepare_hlc.as_ref());
        assert!(prep2_hlc > prep1_hlc);
        assert_eq!(
            engine
                .range_active_intent("orders", 3, b"k1")
                .expect("updated intent present")
                .payload,
            b"v1-updated"
        );

        // Younger txn conflicts on k1 + also requests k_free -> DieConflict, atomically zero
        // partial intents staged for k_free!
        let young_conflict = prepare_req(
            txn_young,
            "orders",
            3,
            5,
            young_start,
            10,
            vec![
                intent_proto(txn_young, "orders", 3, b"k_free", b"v2", young_start, 10, 5),
                intent_proto(txn_young, "orders", 3, b"k1", b"v2", young_start, 10, 5),
            ],
        );
        let (die_reply, staged) = engine.prepare_range(young_conflict, authority, &hlc, 1);
        assert!(!die_reply.prepared);
        assert_eq!(die_reply.error_code, ERR_CODE_WAIT_DIE_CONFLICT);
        assert!(staged.is_none());
        assert!(engine.range_active_intent("orders", 3, b"k_free").is_none());

        // Younger txn prepares k2 cleanly, then older txn requests k2 -> retryable contention.
        let young_k2 = prepare_req(
            txn_young,
            "orders",
            3,
            5,
            young_start,
            10,
            vec![intent_proto(
                txn_young,
                "orders",
                3,
                b"k2",
                b"v2",
                young_start,
                10,
                5,
            )],
        );
        let (young_ok, _) = engine.prepare_range(young_k2, authority, &hlc, 1);
        assert!(young_ok.prepared);

        let old_wants_k2 = prepare_req(
            txn_old,
            "orders",
            3,
            5,
            old_start,
            10,
            vec![intent_proto(
                txn_old, "orders", 3, b"k2", b"v1", old_start, 10, 5,
            )],
        );
        let (wait_reply, _) = engine.prepare_range(old_wants_k2, authority, &hlc, 1);
        assert!(!wait_reply.prepared);
        assert_eq!(wait_reply.error_code, ERR_CODE_LOCK_CONTENTION);
    }

    #[test]
    fn abort_is_idempotent_clears_intents_and_blocks_subsequent_commit_or_prepare() {
        let (hlc, _wall) = controllable_hlc(20_000);
        let engine = DistTxnParticipantEngine::new();
        let authority = RangeAuthorityContext::owned(2, 15, true);
        let txn_id = DistTxnId::from_u128(0xBB02);
        let start_hlc = HlcTimestamp::new(20_000, 1);

        let req = prepare_req(
            txn_id,
            "ledger",
            9,
            2,
            start_hlc,
            5,
            vec![intent_proto(
                txn_id, "ledger", 9, b"k_abort", b"v", start_hlc, 5, 2,
            )],
        );
        let (prep_reply, _) = engine.prepare_range(req.clone(), authority, &hlc, 1);
        assert!(prep_reply.prepared);
        assert_eq!(engine.range_active_intent_count("ledger", 9), 1);

        let abort_req = AbortRangeRequest {
            txn_id: txn_id.as_bytes().to_vec(),
            collection: "ledger".to_string(),
            range_id: 9,
            reason: "conflict".to_string(),
            sender_hlc: Some(hlc_to_proto(HlcTimestamp::new(20_010, 0))),
        };
        let abort1 = engine.abort_range(abort_req.clone(), authority, &hlc);
        assert!(abort1.aborted);
        assert_eq!(engine.range_active_intent_count("ledger", 9), 0);

        let abort2 = engine.abort_range(abort_req, authority, &hlc);
        assert!(abort2.aborted);

        let commit_after_abort = engine.commit_range(
            CommitRangeRequest {
                txn_id: txn_id.as_bytes().to_vec(),
                collection: "ledger".to_string(),
                range_id: 9,
                commit_hlc: Some(hlc_to_proto(HlcTimestamp::new(20_020, 0))),
                sender_hlc: Some(hlc_to_proto(HlcTimestamp::new(20_020, 0))),
            },
            authority,
            &hlc,
        );
        assert!(!commit_after_abort.reply.committed);
        assert!(commit_after_abort
            .reply
            .error_message
            .contains(ERR_CODE_ALREADY_ABORTED));

        let (prep_after_abort, _) = engine.prepare_range(req, authority, &hlc, 1);
        assert!(!prep_after_abort.prepared);
        assert_eq!(prep_after_abort.error_code, ERR_CODE_ALREADY_ABORTED);
    }

    #[test]
    fn anchor_record_transitions_query_status_and_heartbeat_semantics() {
        let (hlc, _wall) = controllable_hlc(30_000);
        let engine = DistTxnParticipantEngine::new();
        let authority = RangeAuthorityContext::owned(1, 5, true);
        let txn_id = DistTxnId::from_u128(0xCC03);
        let start_hlc = HlcTimestamp::new(30_000, 1);
        let stamp = RangeReplicationStamp {
            term: 1,
            lsn: 6,
            epoch: 1,
        };

        let _ = engine
            .upsert_anchor_record(sample_anchor_record(txn_id, start_hlc), stamp)
            .expect("insert pending anchor");

        let status_pending = engine.query_txn_status(
            QueryTxnStatusRequest {
                txn_id: txn_id.as_bytes().to_vec(),
                anchor_collection: "accounts".to_string(),
                anchor_range_id: 1,
                sender_hlc: Some(hlc_to_proto(HlcTimestamp::new(30_001, 0))),
            },
            authority,
            &hlc,
        );
        assert!(status_pending.found);
        assert_eq!(status_pending.status, STATUS_PENDING);
        assert_eq!(status_pending.heartbeat_expires_at_ms, 20_000);

        let hb_ok = engine.heartbeat_txn(
            HeartbeatTxnRequest {
                txn_id: txn_id.as_bytes().to_vec(),
                anchor_collection: "accounts".to_string(),
                anchor_range_id: 1,
                new_expires_at_ms: 45_000,
                sender_hlc: Some(hlc_to_proto(HlcTimestamp::new(30_002, 0))),
            },
            authority,
            &hlc,
            30_002,
        );
        assert!(hb_ok.extended);
        assert_eq!(hb_ok.status, STATUS_PENDING);
        assert_eq!(
            engine
                .get_anchor_record("accounts", 1, txn_id)
                .expect("anchor exists")
                .heartbeat_expires_at_ms,
            45_000
        );

        let commit_hlc = HlcTimestamp::new(30_050, 2);
        let (committed, committed_change) = engine
            .transition_anchor_record(
                "accounts",
                1,
                txn_id,
                DistTxnStatus::Committed { commit_hlc },
                30_050,
                RangeReplicationStamp {
                    term: 1,
                    lsn: 7,
                    epoch: 1,
                },
            )
            .expect("transition to committed");
        assert!(committed.status.is_committed());
        let round_trip = decode_dist_txn_record_change_record(&committed_change)
            .expect("decode committed anchor ChangeRecord");
        assert_eq!(round_trip, committed);

        // Conflicting transition Committed -> Aborted is rejected.
        let conflict = engine.transition_anchor_record(
            "accounts",
            1,
            txn_id,
            DistTxnStatus::Aborted {
                reason: "too late".to_string(),
            },
            30_060,
            stamp,
        );
        assert!(matches!(
            conflict,
            Err(AnchorRecordError::Txn(
                DistTxnError::ConflictingTransition { .. }
            ))
        ));

        let status_committed = engine.query_txn_status(
            QueryTxnStatusRequest {
                txn_id: txn_id.as_bytes().to_vec(),
                anchor_collection: "accounts".to_string(),
                anchor_range_id: 1,
                sender_hlc: Some(hlc_to_proto(HlcTimestamp::new(30_060, 0))),
            },
            authority,
            &hlc,
        );
        assert!(status_committed.found);
        assert_eq!(status_committed.status, STATUS_COMMITTED);
        assert_eq!(
            hlc_from_proto(status_committed.commit_hlc.as_ref()),
            commit_hlc
        );

        // Heartbeat after commit is rejected cleanly.
        let hb_after_commit = engine.heartbeat_txn(
            HeartbeatTxnRequest {
                txn_id: txn_id.as_bytes().to_vec(),
                anchor_collection: "accounts".to_string(),
                anchor_range_id: 1,
                new_expires_at_ms: 99_000,
                sender_hlc: Some(hlc_to_proto(HlcTimestamp::new(30_070, 0))),
            },
            authority,
            &hlc,
            30_070,
        );
        assert!(!hb_after_commit.extended);
        assert_eq!(hb_after_commit.status, STATUS_COMMITTED);
    }

    #[test]
    fn rollback_staged_prepare_restores_previous_state_cleanly() {
        let (hlc, _wall) = controllable_hlc(40_000);
        let engine = DistTxnParticipantEngine::new();
        let authority = RangeAuthorityContext::owned(1, 0, true);
        let txn_id = DistTxnId::from_u128(0xDD04);
        let start_hlc = HlcTimestamp::new(40_000, 1);

        let req = prepare_req(
            txn_id,
            "ledger",
            2,
            1,
            start_hlc,
            10,
            vec![intent_proto(
                txn_id, "ledger", 2, b"k_rb", b"v1", start_hlc, 10, 1,
            )],
        );
        let (reply, staged) = engine.prepare_range(req, authority, &hlc, 1);
        assert!(reply.prepared);
        let (_batch, token) = staged.expect("staged batch");
        assert_eq!(engine.range_active_intent_count("ledger", 2), 1);

        engine.rollback_staged_prepare(token);
        assert_eq!(engine.range_active_intent_count("ledger", 2), 0);
        assert!(engine.range_active_intent("ledger", 2, b"k_rb").is_none());
    }

    #[test]
    fn rehydrate_range_intents_lists_in_doubt_and_resolves_blocking_intents() {
        let (hlc, _wall) = controllable_hlc(50_000);
        let source = DistTxnParticipantEngine::new();
        let authority = RangeAuthorityContext::owned(2, 10, true);
        let txn_a = DistTxnId::from_u128(0xEE01);
        let txn_b = DistTxnId::from_u128(0xEE02);
        let start_hlc = HlcTimestamp::new(50_000, 1);

        let (_reply_a, staged_a) = source.prepare_range(
            prepare_req(
                txn_a,
                "ledger",
                7,
                2,
                start_hlc,
                10,
                vec![intent_proto(
                    txn_a, "ledger", 7, b"k_a", b"v_a", start_hlc, 10, 2,
                )],
            ),
            authority,
            &hlc,
            1,
        );
        let (batch_a, _) = staged_a.expect("batch_a staged");

        let (_reply_b, staged_b) = source.prepare_range(
            prepare_req(
                txn_b,
                "ledger",
                7,
                2,
                start_hlc,
                10,
                vec![intent_proto(
                    txn_b, "ledger", 7, b"k_b", b"v_b", start_hlc, 10, 2,
                )],
            ),
            authority,
            &hlc,
            1,
        );
        let (batch_b, _) = staged_b.expect("batch_b staged");

        let anchor_change = source
            .upsert_anchor_record(
                sample_anchor_record(txn_a, start_hlc),
                RangeReplicationStamp {
                    term: 1,
                    lsn: 11,
                    epoch: 2,
                },
            )
            .expect("anchor change record");

        let unrelated = ChangeRecord::default();
        let mut replay_records = Vec::new();
        replay_records.extend(batch_a.change_records);
        replay_records.extend(batch_b.change_records);
        replay_records.push(anchor_change);
        replay_records.push(unrelated);

        let recovered = DistTxnParticipantEngine::new();
        let summary = recovered.rehydrate_range_intents(&replay_records);
        assert_eq!(summary.write_intents_rehydrated, 2);
        assert_eq!(summary.anchor_records_rehydrated, 1);
        assert_eq!(summary.ignored_records, 1);
        assert_eq!(summary.decode_errors, 0);

        let in_doubt = recovered.list_in_doubt_txns();
        assert_eq!(in_doubt.len(), 2);
        assert_eq!(in_doubt[0].txn_id, txn_a);
        assert_eq!(in_doubt[1].txn_id, txn_b);

        // Blocking intent with Pending status remains active before expiry.
        let still = recovered.resolve_blocking_intent(
            "ledger",
            7,
            b"k_a",
            Some(DistTxnStatus::Pending),
            authority,
            &hlc,
            50_500,
        );
        assert!(matches!(
            still,
            BlockingIntentOutcome::StillActive { txn_id, .. } if txn_id == txn_a
        ));

        // Blocking intent with Committed decision commits & clears intent immediately.
        let commit_hlc = HlcTimestamp::new(50_100, 0);
        let resolved_a = recovered.resolve_blocking_intent(
            "ledger",
            7,
            b"k_a",
            Some(DistTxnStatus::Committed { commit_hlc }),
            authority,
            &hlc,
            50_600,
        );
        assert_eq!(
            resolved_a,
            BlockingIntentOutcome::ResolvedCommitted {
                txn_id: txn_a,
                commit_hlc,
                promoted_intents: 1,
            }
        );
        assert!(recovered.range_active_intent("ledger", 7, b"k_a").is_none());

        // Blocking intent with None decision past TTL (99_000) aborts cleanly.
        let resolved_b =
            recovered.resolve_blocking_intent("ledger", 7, b"k_b", None, authority, &hlc, 100_000);
        assert!(matches!(
            resolved_b,
            BlockingIntentOutcome::ResolvedAborted { txn_id, .. } if txn_id == txn_b
        ));
        assert!(recovered.list_in_doubt_txns().is_empty());
    }

    #[test]
    fn staging_status_query_heartbeat_and_rehydration_semantics() {
        let (hlc, _wall) = controllable_hlc(60_000);
        let engine = DistTxnParticipantEngine::new();
        let authority = RangeAuthorityContext::owned(2, 10, true);
        let txn_id = DistTxnId::from_u128(0xFF01);
        let start_hlc = HlcTimestamp::new(60_000, 1);
        let staging_hlc = HlcTimestamp::new(60_025, 0);
        let stamp = RangeReplicationStamp {
            term: 1,
            lsn: 11,
            epoch: 2,
        };

        let mut rec = sample_anchor_record(txn_id, start_hlc);
        rec.status = DistTxnStatus::Staging {
            commit_hlc: staging_hlc,
        };
        let staging_change = engine
            .upsert_anchor_record(rec, stamp)
            .expect("upsert staging anchor");

        let status = engine.query_txn_status(
            QueryTxnStatusRequest {
                txn_id: txn_id.as_bytes().to_vec(),
                anchor_collection: "accounts".to_string(),
                anchor_range_id: 1,
                sender_hlc: Some(hlc_to_proto(HlcTimestamp::new(60_005, 0))),
            },
            authority,
            &hlc,
        );
        assert!(status.found);
        assert_eq!(status.status, STATUS_STAGING);
        assert_eq!(hlc_from_proto(status.commit_hlc.as_ref()), staging_hlc);

        // Pending-only transition refuses to mutate a Staging anchor.
        let pending_only_err = engine.transition_anchor_record_if_pending(
            "accounts",
            1,
            txn_id,
            DistTxnStatus::Aborted {
                reason: "expired".to_string(),
            },
            70_000,
            stamp,
        );
        assert!(matches!(
            pending_only_err,
            Err(AnchorRecordError::Txn(
                DistTxnError::ConflictingTransition {
                    current: DistTxnStatus::Staging { .. },
                    ..
                }
            ))
        ));

        let hb = engine.heartbeat_txn(
            HeartbeatTxnRequest {
                txn_id: txn_id.as_bytes().to_vec(),
                anchor_collection: "accounts".to_string(),
                anchor_range_id: 1,
                new_expires_at_ms: 80_000,
                sender_hlc: Some(hlc_to_proto(HlcTimestamp::new(60_006, 0))),
            },
            authority,
            &hlc,
            60_006,
        );
        assert!(hb.extended);
        assert_eq!(hb.status, STATUS_STAGING);
        assert_eq!(engine.list_staging_anchors().len(), 1);

        // Rehydrating older Pending record must not regress Staging.
        let pending_change =
            encode_dist_txn_record_change_record(&sample_anchor_record(txn_id, start_hlc), stamp)
                .expect("encode pending");
        let kept = engine
            .rehydrate_dist_txn_change_record(&pending_change)
            .expect("rehydrate older pending");
        assert!(kept.status.is_staging());
        let decoded_staging =
            decode_dist_txn_record_change_record(&staging_change).expect("decode staging change");
        assert!(decoded_staging.status.is_staging());
    }

    #[test]
    fn participant_intent_probe_reports_missing_prepared_and_committed() {
        let (hlc, _wall) = controllable_hlc(60_000);
        let engine = DistTxnParticipantEngine::new();
        let authority = RangeAuthorityContext::owned(2, 10, true);
        let txn_id = DistTxnId::from_u128(0xFF02);
        let start_hlc = HlcTimestamp::new(60_000, 1);

        let probe_req = QueryTxnStatusRequest {
            txn_id: encode_participant_intent_probe_txn_id(txn_id),
            anchor_collection: "ledger".to_string(),
            anchor_range_id: 7,
            sender_hlc: Some(hlc_to_proto(HlcTimestamp::new(60_007, 0))),
        };
        let missing = engine.query_txn_status(probe_req.clone(), authority, &hlc);
        assert!(!missing.found);
        assert!(missing.status.is_empty());

        let (prep_reply, _) = engine.prepare_range(
            prepare_req(
                txn_id,
                "ledger",
                7,
                2,
                start_hlc,
                10,
                vec![intent_proto(
                    txn_id, "ledger", 7, b"k_stage", b"v", start_hlc, 10, 2,
                )],
            ),
            authority,
            &hlc,
            1,
        );
        assert!(prep_reply.prepared);
        let prep_hlc = hlc_from_proto(prep_reply.prepare_hlc.as_ref());
        assert_eq!(
            engine.range_prepare_hlc("ledger", 7, txn_id),
            Some(prep_hlc)
        );

        let prepared = engine.query_txn_status(probe_req.clone(), authority, &hlc);
        assert!(prepared.found);
        assert_eq!(prepared.status, STATUS_PREPARED);
        assert_eq!(hlc_from_proto(prepared.commit_hlc.as_ref()), prep_hlc);

        let commit_hlc = HlcTimestamp::new(60_050, 0);
        let commit_out = engine.commit_range(
            CommitRangeRequest {
                txn_id: txn_id.as_bytes().to_vec(),
                collection: "ledger".to_string(),
                range_id: 7,
                commit_hlc: Some(hlc_to_proto(commit_hlc)),
                sender_hlc: Some(hlc_to_proto(commit_hlc)),
            },
            authority,
            &hlc,
        );
        assert!(commit_out.reply.committed);
        let committed = engine.query_txn_status(probe_req, authority, &hlc);
        assert!(committed.found);
        assert_eq!(committed.status, STATUS_COMMITTED);
        assert_eq!(hlc_from_proto(committed.commit_hlc.as_ref()), commit_hlc);
    }
}
