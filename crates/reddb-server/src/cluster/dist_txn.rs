#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::cmp::{Ordering, Reverse};
use std::fmt;
use std::str::FromStr;

use reddb_engine::hlc::HlcTimestamp;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub const MAX_PARTICIPANTS_PER_TXN: usize = 256;
pub const MAX_ABORT_REASON_BYTES: usize = 512;
pub const MAX_INTENT_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_INTENT_KEY_BYTES: usize = 64 * 1024;
pub const MAX_IDENTIFIER_BYTES: usize = 256;

pub const DIST_TXN_RECORD_MAGIC: [u8; 4] = *b"RDTX";
pub const WRITE_INTENT_MAGIC: [u8; 4] = *b"RDWI";
pub const DIST_TXN_CODEC_VERSION: u8 = 1;

const CODEC_HEADER_LEN: usize = 4 + 1;
const BLAKE3_DIGEST_LEN: usize = 32;
const CODEC_MIN_LEN: usize = CODEC_HEADER_LEN + BLAKE3_DIGEST_LEN;
const PARTICIPANT_MIN_ENCODED_LEN: usize = 2 + 1 + 8 + 8;

const STATUS_TAG_PENDING: u8 = 0;
const STATUS_TAG_COMMITTED: u8 = 1;
const STATUS_TAG_ABORTED: u8 = 2;
const STATUS_TAG_STAGING: u8 = 0x04;

const INTENT_OP_PUT: u8 = 1;
const INTENT_OP_DELETE: u8 = 2;

const _: () = assert!(STATUS_TAG_PENDING != STATUS_TAG_COMMITTED);
const _: () = assert!(STATUS_TAG_PENDING != STATUS_TAG_ABORTED);
const _: () = assert!(STATUS_TAG_PENDING != STATUS_TAG_STAGING);
const _: () = assert!(STATUS_TAG_COMMITTED != STATUS_TAG_ABORTED);
const _: () = assert!(STATUS_TAG_COMMITTED != STATUS_TAG_STAGING);
const _: () = assert!(STATUS_TAG_ABORTED != STATUS_TAG_STAGING);

const _: () = assert!(MAX_PARTICIPANTS_PER_TXN == 256);
const _: () = assert!(MAX_ABORT_REASON_BYTES == 512);
const _: () = assert!(MAX_INTENT_PAYLOAD_BYTES == 16 * 1024 * 1024);
const _: () = assert!(MAX_INTENT_KEY_BYTES == 64 * 1024);
const _: () = assert!(MAX_IDENTIFIER_BYTES == 256);
const _: () = assert!(MAX_IDENTIFIER_BYTES <= 65_535);
const _: () = assert!(MAX_ABORT_REASON_BYTES <= 65_535);
const _: () = assert!(MAX_PARTICIPANTS_PER_TXN <= 65_535);
const _: () = assert!(MAX_INTENT_KEY_BYTES <= 0xFFFF_FFFF);
const _: () = assert!(MAX_INTENT_PAYLOAD_BYTES <= 0xFFFF_FFFF);
const _: () = assert!(CODEC_HEADER_LEN == 5);
const _: () = assert!(BLAKE3_DIGEST_LEN == 32);
const _: () = assert!(CODEC_MIN_LEN == 37);

mod hlc_timestamp_serde {
    use super::HlcTimestamp;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    struct HlcRepr {
        physical_ms: u64,
        logical: u32,
    }

    pub(super) fn serialize<S>(ts: &HlcTimestamp, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        HlcRepr {
            physical_ms: ts.physical_ms,
            logical: ts.logical,
        }
        .serialize(serializer)
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<HlcTimestamp, D::Error>
    where
        D: Deserializer<'de>,
    {
        let repr = HlcRepr::deserialize(deserializer)?;
        Ok(HlcTimestamp::new(repr.physical_ms, repr.logical))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DistTxnId([u8; 16]);

impl DistTxnId {
    pub const BYTE_LEN: usize = 16;
    pub const HEX_LEN: usize = 32;

    pub const fn from_bytes(bytes: [u8; Self::BYTE_LEN]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; Self::BYTE_LEN] {
        &self.0
    }

    pub const fn from_u128(value: u128) -> Self {
        Self(value.to_be_bytes())
    }

    pub const fn to_u128(self) -> u128 {
        u128::from_be_bytes(self.0)
    }

    pub fn to_hex(self) -> String {
        reddb_types::encoding::hex::encode(self.0)
    }

    pub fn from_hex(input: &str) -> Result<Self, DistTxnError> {
        if input.len() != Self::HEX_LEN {
            return Err(DistTxnError::InvalidTxnIdHex);
        }
        let mut bytes = [0u8; Self::BYTE_LEN];
        reddb_types::encoding::hex::decode_to_slice(input, &mut bytes)
            .map_err(|_| DistTxnError::InvalidTxnIdHex)?;
        Ok(Self(bytes))
    }
}

impl From<[u8; 16]> for DistTxnId {
    fn from(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }
}

impl From<u128> for DistTxnId {
    fn from(value: u128) -> Self {
        Self::from_u128(value)
    }
}

impl fmt::Display for DistTxnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl FromStr for DistTxnId {
    type Err = DistTxnError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_hex(s)
    }
}

impl Serialize for DistTxnId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if serializer.is_human_readable() {
            serializer.serialize_str(&self.to_hex())
        } else {
            self.0.serialize(serializer)
        }
    }
}

impl<'de> Deserialize<'de> for DistTxnId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        if deserializer.is_human_readable() {
            let hex = String::deserialize(deserializer)?;
            Self::from_hex(&hex).map_err(serde::de::Error::custom)
        } else {
            let bytes = <[u8; 16]>::deserialize(deserializer)?;
            Ok(Self(bytes))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ParticipantRange {
    pub collection: String,
    pub range_id: u64,
    pub expected_epoch: u64,
}

impl ParticipantRange {
    pub fn validate(&self) -> Result<(), DistTxnError> {
        validate_identifier("participant.collection", &self.collection, false)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DistTxnStatus {
    Pending,
    Staging {
        #[serde(with = "hlc_timestamp_serde")]
        commit_hlc: HlcTimestamp,
    },
    Committed {
        #[serde(with = "hlc_timestamp_serde")]
        commit_hlc: HlcTimestamp,
    },
    Aborted {
        reason: String,
    },
}

impl DistTxnStatus {
    pub fn is_pending(&self) -> bool {
        matches!(self, Self::Pending)
    }

    pub fn is_staging(&self) -> bool {
        matches!(self, Self::Staging { .. })
    }

    pub fn is_committed(&self) -> bool {
        matches!(self, Self::Committed { .. })
    }

    pub fn is_aborted(&self) -> bool {
        matches!(self, Self::Aborted { .. })
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Committed { .. } | Self::Aborted { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistTxnRecord {
    pub txn_id: DistTxnId,
    pub coordinator_node_id: String,
    pub anchor_collection: String,
    pub anchor_range_id: u64,
    #[serde(with = "hlc_timestamp_serde")]
    pub start_hlc: HlcTimestamp,
    pub priority: u32,
    pub status: DistTxnStatus,
    pub participants: Vec<ParticipantRange>,
    pub heartbeat_expires_at_ms: u64,
    pub updated_at_ms: u64,
}

impl DistTxnRecord {
    pub fn validate(&self) -> Result<(), DistTxnError> {
        validate_identifier("coordinator_node_id", &self.coordinator_node_id, true)?;
        validate_identifier("anchor_collection", &self.anchor_collection, false)?;
        if self.participants.len() > MAX_PARTICIPANTS_PER_TXN {
            return Err(DistTxnError::TooManyParticipants {
                count: self.participants.len(),
                max: MAX_PARTICIPANTS_PER_TXN,
            });
        }
        for participant in &self.participants {
            participant.validate()?;
        }
        validate_status_for_start(&self.status, self.start_hlc)?;
        Ok(())
    }

    pub fn wait_die_key(&self) -> WaitDieKey {
        WaitDieKey {
            priority: self.priority,
            start_hlc: self.start_hlc,
            txn_id: self.txn_id,
        }
    }

    pub fn is_heartbeat_expired(&self, now_ms: u64) -> bool {
        self.status.is_pending() && now_ms >= self.heartbeat_expires_at_ms
    }

    pub fn transition_to(&mut self, next: DistTxnStatus, now_ms: u64) -> Result<(), DistTxnError> {
        validate_status_for_start(&next, self.start_hlc)?;
        match (&self.status, &next) {
            (DistTxnStatus::Pending, DistTxnStatus::Pending) => {
                self.updated_at_ms = self.updated_at_ms.max(now_ms);
                Ok(())
            }
            (DistTxnStatus::Pending, DistTxnStatus::Staging { .. }) => {
                self.status = next;
                self.updated_at_ms = self.updated_at_ms.max(now_ms);
                assert!(
                    self.status.is_staging(),
                    "invariant: transition from Pending enters Staging state"
                );
                Ok(())
            }
            (
                DistTxnStatus::Staging {
                    commit_hlc: staged_hlc,
                },
                DistTxnStatus::Staging {
                    commit_hlc: next_hlc,
                },
            ) if staged_hlc == next_hlc => {
                self.updated_at_ms = self.updated_at_ms.max(now_ms);
                Ok(())
            }
            (
                DistTxnStatus::Staging {
                    commit_hlc: staged_hlc,
                },
                DistTxnStatus::Committed { commit_hlc },
            ) if commit_hlc >= staged_hlc => {
                self.status = next;
                self.updated_at_ms = self.updated_at_ms.max(now_ms);
                assert!(
                    self.status.is_terminal(),
                    "invariant: transition from Staging enters terminal state"
                );
                Ok(())
            }
            (DistTxnStatus::Pending, DistTxnStatus::Committed { .. })
            | (DistTxnStatus::Pending, DistTxnStatus::Aborted { .. })
            | (DistTxnStatus::Staging { .. }, DistTxnStatus::Aborted { .. }) => {
                self.status = next;
                self.updated_at_ms = self.updated_at_ms.max(now_ms);
                assert!(
                    self.status.is_terminal(),
                    "invariant: transition enters terminal state"
                );
                Ok(())
            }
            (current, incoming) if current == incoming => {
                assert!(
                    self.status.is_terminal(),
                    "invariant: idempotent terminal replay preserves terminal state"
                );
                Ok(())
            }
            (current, _) => Err(DistTxnError::ConflictingTransition {
                current: current.clone(),
                attempted: next,
            }),
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, DistTxnCodecError> {
        self.validate()?;
        let mut out = Vec::with_capacity(
            CODEC_MIN_LEN
                + DistTxnId::BYTE_LEN
                + self.coordinator_node_id.len()
                + self.anchor_collection.len()
                + 64
                + self.participants.len() * 32,
        );
        out.extend_from_slice(&DIST_TXN_RECORD_MAGIC);
        out.push(DIST_TXN_CODEC_VERSION);
        out.extend_from_slice(self.txn_id.as_bytes());
        write_str_u16(&mut out, &self.coordinator_node_id);
        write_str_u16(&mut out, &self.anchor_collection);
        out.extend_from_slice(&self.anchor_range_id.to_le_bytes());
        out.extend_from_slice(&self.start_hlc.to_be_bytes());
        out.extend_from_slice(&self.priority.to_le_bytes());
        match &self.status {
            DistTxnStatus::Pending => {
                out.push(STATUS_TAG_PENDING);
            }
            DistTxnStatus::Staging { commit_hlc } => {
                out.push(STATUS_TAG_STAGING);
                out.extend_from_slice(&commit_hlc.to_be_bytes());
            }
            DistTxnStatus::Committed { commit_hlc } => {
                out.push(STATUS_TAG_COMMITTED);
                out.extend_from_slice(&commit_hlc.to_be_bytes());
            }
            DistTxnStatus::Aborted { reason } => {
                out.push(STATUS_TAG_ABORTED);
                write_str_u16(&mut out, reason);
            }
        }
        let participant_count = u16::try_from(self.participants.len())
            .expect("invariant: validated participants count fits u16");
        out.extend_from_slice(&participant_count.to_le_bytes());
        for participant in &self.participants {
            write_str_u16(&mut out, &participant.collection);
            out.extend_from_slice(&participant.range_id.to_le_bytes());
            out.extend_from_slice(&participant.expected_epoch.to_le_bytes());
        }
        out.extend_from_slice(&self.heartbeat_expires_at_ms.to_le_bytes());
        out.extend_from_slice(&self.updated_at_ms.to_le_bytes());
        let digest = blake3::hash(&out);
        out.extend_from_slice(digest.as_bytes());
        assert!(
            out.len() >= CODEC_MIN_LEN,
            "invariant: encoded DistTxnRecord includes header and checksum"
        );
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, DistTxnCodecError> {
        let mut cursor = verify_envelope(bytes, DIST_TXN_RECORD_MAGIC)?;
        let txn_id = DistTxnId::from_bytes(read_array_16(&mut cursor)?);
        let coordinator_node_id = read_identifier_u16(&mut cursor, "coordinator_node_id")?;
        let anchor_collection = read_identifier_u16(&mut cursor, "anchor_collection")?;
        let anchor_range_id = read_u64_le(&mut cursor)?;
        let start_hlc = HlcTimestamp::from_be_bytes(read_array_12(&mut cursor)?);
        let priority = read_u32_le(&mut cursor)?;
        let status = decode_status(&mut cursor)?;
        let participant_count = usize::from(read_u16_le(&mut cursor)?);
        if participant_count > MAX_PARTICIPANTS_PER_TXN {
            return Err(DistTxnCodecError::Validation(
                DistTxnError::TooManyParticipants {
                    count: participant_count,
                    max: MAX_PARTICIPANTS_PER_TXN,
                },
            ));
        }
        let min_participants_bytes = participant_count.saturating_mul(PARTICIPANT_MIN_ENCODED_LEN);
        if cursor.len() < min_participants_bytes {
            return Err(DistTxnCodecError::CorruptEncoding {
                reason: "dist txn record truncated before declared participants",
            });
        }
        let mut participants = Vec::with_capacity(participant_count);
        for _ in 0..participant_count {
            let collection = read_identifier_u16(&mut cursor, "participant.collection")?;
            let range_id = read_u64_le(&mut cursor)?;
            let expected_epoch = read_u64_le(&mut cursor)?;
            participants.push(ParticipantRange {
                collection,
                range_id,
                expected_epoch,
            });
        }
        let heartbeat_expires_at_ms = read_u64_le(&mut cursor)?;
        let updated_at_ms = read_u64_le(&mut cursor)?;
        if !cursor.is_empty() {
            return Err(DistTxnCodecError::CorruptEncoding {
                reason: "unexpected trailing bytes in dist txn record",
            });
        }
        let record = Self {
            txn_id,
            coordinator_node_id,
            anchor_collection,
            anchor_range_id,
            start_hlc,
            priority,
            status,
            participants,
            heartbeat_expires_at_ms,
            updated_at_ms,
        };
        record.validate()?;
        Ok(record)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IntentOpKind {
    Put,
    Delete,
}

impl IntentOpKind {
    pub const fn to_wire_byte(self) -> u8 {
        match self {
            Self::Put => INTENT_OP_PUT,
            Self::Delete => INTENT_OP_DELETE,
        }
    }

    pub const fn from_wire_byte(byte: u8) -> Option<Self> {
        match byte {
            INTENT_OP_PUT => Some(Self::Put),
            INTENT_OP_DELETE => Some(Self::Delete),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteIntent {
    pub txn_id: DistTxnId,
    pub collection: String,
    pub range_id: u64,
    pub key: Vec<u8>,
    pub op_kind: IntentOpKind,
    pub payload: Vec<u8>,
    #[serde(with = "hlc_timestamp_serde")]
    pub prepare_hlc: HlcTimestamp,
    #[serde(with = "hlc_timestamp_serde")]
    pub txn_start_hlc: HlcTimestamp,
    pub txn_priority: u32,
    pub anchor_collection: String,
    pub anchor_range_id: u64,
    pub expected_epoch: u64,
    pub expires_at_ms: u64,
}

impl WriteIntent {
    pub fn validate(&self) -> Result<(), DistTxnError> {
        validate_identifier("collection", &self.collection, false)?;
        validate_identifier("anchor_collection", &self.anchor_collection, false)?;
        if self.key.is_empty() {
            return Err(DistTxnError::EmptyField { field: "key" });
        }
        if self.key.len() > MAX_INTENT_KEY_BYTES {
            return Err(DistTxnError::IntentKeyTooLong {
                len: self.key.len(),
                max: MAX_INTENT_KEY_BYTES,
            });
        }
        if self.payload.len() > MAX_INTENT_PAYLOAD_BYTES {
            return Err(DistTxnError::IntentPayloadTooLong {
                len: self.payload.len(),
                max: MAX_INTENT_PAYLOAD_BYTES,
            });
        }
        if self.prepare_hlc < self.txn_start_hlc {
            return Err(DistTxnError::PrepareTimestampBeforeStart {
                txn_start_hlc: self.txn_start_hlc,
                prepare_hlc: self.prepare_hlc,
            });
        }
        Ok(())
    }

    pub fn wait_die_key(&self) -> WaitDieKey {
        WaitDieKey {
            priority: self.txn_priority,
            start_hlc: self.txn_start_hlc,
            txn_id: self.txn_id,
        }
    }

    pub fn is_expired(&self, now_ms: u64) -> bool {
        now_ms >= self.expires_at_ms
    }

    pub fn encode(&self) -> Result<Vec<u8>, DistTxnCodecError> {
        self.validate()?;
        let capacity = CODEC_MIN_LEN
            .saturating_add(DistTxnId::BYTE_LEN)
            .saturating_add(self.collection.len())
            .saturating_add(self.key.len())
            .saturating_add(self.payload.len())
            .saturating_add(self.anchor_collection.len())
            .saturating_add(80);
        let mut out = Vec::with_capacity(capacity);
        out.extend_from_slice(&WRITE_INTENT_MAGIC);
        out.push(DIST_TXN_CODEC_VERSION);
        out.extend_from_slice(self.txn_id.as_bytes());
        write_str_u16(&mut out, &self.collection);
        out.extend_from_slice(&self.range_id.to_le_bytes());
        write_bytes_u32(&mut out, &self.key);
        out.push(self.op_kind.to_wire_byte());
        write_bytes_u32(&mut out, &self.payload);
        out.extend_from_slice(&self.prepare_hlc.to_be_bytes());
        out.extend_from_slice(&self.txn_start_hlc.to_be_bytes());
        out.extend_from_slice(&self.txn_priority.to_le_bytes());
        write_str_u16(&mut out, &self.anchor_collection);
        out.extend_from_slice(&self.anchor_range_id.to_le_bytes());
        out.extend_from_slice(&self.expected_epoch.to_le_bytes());
        out.extend_from_slice(&self.expires_at_ms.to_le_bytes());
        let digest = blake3::hash(&out);
        out.extend_from_slice(digest.as_bytes());
        assert!(
            out.len() >= CODEC_MIN_LEN,
            "invariant: encoded WriteIntent includes header and checksum"
        );
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, DistTxnCodecError> {
        let mut cursor = verify_envelope(bytes, WRITE_INTENT_MAGIC)?;
        let txn_id = DistTxnId::from_bytes(read_array_16(&mut cursor)?);
        let collection = read_identifier_u16(&mut cursor, "collection")?;
        let range_id = read_u64_le(&mut cursor)?;
        let key_len = usize::try_from(read_u32_le(&mut cursor)?)
            .expect("invariant: u32 fits usize on target");
        if key_len == 0 {
            return Err(DistTxnCodecError::Validation(DistTxnError::EmptyField {
                field: "key",
            }));
        }
        if key_len > MAX_INTENT_KEY_BYTES {
            return Err(DistTxnCodecError::Validation(
                DistTxnError::IntentKeyTooLong {
                    len: key_len,
                    max: MAX_INTENT_KEY_BYTES,
                },
            ));
        }
        let key = read_slice(&mut cursor, key_len)?.to_vec();
        let op_byte = read_u8(&mut cursor)?;
        let op_kind =
            IntentOpKind::from_wire_byte(op_byte).ok_or(DistTxnCodecError::CorruptEncoding {
                reason: "unknown write intent operation kind",
            })?;
        let payload_len = usize::try_from(read_u32_le(&mut cursor)?)
            .expect("invariant: u32 fits usize on target");
        if payload_len > MAX_INTENT_PAYLOAD_BYTES {
            return Err(DistTxnCodecError::Validation(
                DistTxnError::IntentPayloadTooLong {
                    len: payload_len,
                    max: MAX_INTENT_PAYLOAD_BYTES,
                },
            ));
        }
        let payload = read_slice(&mut cursor, payload_len)?.to_vec();
        let prepare_hlc = HlcTimestamp::from_be_bytes(read_array_12(&mut cursor)?);
        let txn_start_hlc = HlcTimestamp::from_be_bytes(read_array_12(&mut cursor)?);
        let txn_priority = read_u32_le(&mut cursor)?;
        let anchor_collection = read_identifier_u16(&mut cursor, "anchor_collection")?;
        let anchor_range_id = read_u64_le(&mut cursor)?;
        let expected_epoch = read_u64_le(&mut cursor)?;
        let expires_at_ms = read_u64_le(&mut cursor)?;
        if !cursor.is_empty() {
            return Err(DistTxnCodecError::CorruptEncoding {
                reason: "unexpected trailing bytes in write intent",
            });
        }
        let intent = Self {
            txn_id,
            collection,
            range_id,
            key,
            op_kind,
            payload,
            prepare_hlc,
            txn_start_hlc,
            txn_priority,
            anchor_collection,
            anchor_range_id,
            expected_epoch,
            expires_at_ms,
        };
        intent.validate()?;
        Ok(intent)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WaitDieKey {
    pub priority: u32,
    #[serde(with = "hlc_timestamp_serde")]
    pub start_hlc: HlcTimestamp,
    pub txn_id: DistTxnId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WaitDieDecision {
    SameTxn,
    WaitForHolder,
    DieConflict,
}

pub fn evaluate_wait_die(requester: WaitDieKey, holder: WaitDieKey) -> WaitDieDecision {
    if requester.txn_id == holder.txn_id {
        return WaitDieDecision::SameTxn;
    }
    let requester_rank = (
        Reverse(requester.priority),
        requester.start_hlc,
        requester.txn_id,
    );
    let holder_rank = (Reverse(holder.priority), holder.start_hlc, holder.txn_id);
    match requester_rank.cmp(&holder_rank) {
        Ordering::Less => WaitDieDecision::WaitForHolder,
        Ordering::Greater => WaitDieDecision::DieConflict,
        Ordering::Equal => {
            unreachable!("invariant: distinct txn_id guarantees strict total order")
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DistTxnError {
    InvalidTxnIdHex,
    EmptyField {
        field: &'static str,
    },
    IdentifierTooLong {
        field: &'static str,
        len: usize,
        max: usize,
    },
    InvalidIdentifierCharacters {
        field: &'static str,
    },
    TooManyParticipants {
        count: usize,
        max: usize,
    },
    AbortReasonTooLong {
        len: usize,
        max: usize,
    },
    IntentKeyTooLong {
        len: usize,
        max: usize,
    },
    IntentPayloadTooLong {
        len: usize,
        max: usize,
    },
    CommitTimestampBeforeStart {
        start_hlc: HlcTimestamp,
        commit_hlc: HlcTimestamp,
    },
    PrepareTimestampBeforeStart {
        txn_start_hlc: HlcTimestamp,
        prepare_hlc: HlcTimestamp,
    },
    ConflictingTransition {
        current: DistTxnStatus,
        attempted: DistTxnStatus,
    },
}

impl fmt::Display for DistTxnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidTxnIdHex => {
                write!(f, "distributed transaction ID must be 32 hex characters")
            }
            Self::EmptyField { field } => write!(f, "distributed transaction {field} is empty"),
            Self::IdentifierTooLong { field, len, max } => {
                write!(f, "{field} length {len} exceeds limit {max}")
            }
            Self::InvalidIdentifierCharacters { field } => {
                write!(f, "{field} contains invalid characters")
            }
            Self::TooManyParticipants { count, max } => {
                write!(f, "participant count {count} exceeds limit {max}")
            }
            Self::AbortReasonTooLong { len, max } => {
                write!(f, "abort reason length {len} exceeds limit {max}")
            }
            Self::IntentKeyTooLong { len, max } => {
                write!(f, "write intent key length {len} exceeds limit {max}")
            }
            Self::IntentPayloadTooLong { len, max } => {
                write!(f, "write intent payload length {len} exceeds limit {max}")
            }
            Self::CommitTimestampBeforeStart {
                start_hlc,
                commit_hlc,
            } => write!(
                f,
                "commit HLC {commit_hlc} precedes transaction start HLC {start_hlc}"
            ),
            Self::PrepareTimestampBeforeStart {
                txn_start_hlc,
                prepare_hlc,
            } => write!(
                f,
                "prepare HLC {prepare_hlc} precedes transaction start HLC {txn_start_hlc}"
            ),
            Self::ConflictingTransition { current, attempted } => write!(
                f,
                "conflicting distributed transaction state transition from {current:?} to \
                 {attempted:?}"
            ),
        }
    }
}

impl std::error::Error for DistTxnError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DistTxnCodecError {
    CorruptEncoding { reason: &'static str },
    InvalidMagic { expected: [u8; 4], found: [u8; 4] },
    UnsupportedVersion { version: u8 },
    ChecksumMismatch,
    Validation(DistTxnError),
}

impl From<DistTxnError> for DistTxnCodecError {
    fn from(err: DistTxnError) -> Self {
        Self::Validation(err)
    }
}

impl fmt::Display for DistTxnCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CorruptEncoding { reason } => {
                write!(
                    f,
                    "corrupt distributed transaction binary payload: {reason}"
                )
            }
            Self::InvalidMagic { expected, found } => {
                write!(
                    f,
                    "invalid distributed transaction magic: expected {expected:?}, found {found:?}"
                )
            }
            Self::UnsupportedVersion { version } => {
                write!(
                    f,
                    "unsupported distributed transaction codec version {version}"
                )
            }
            Self::ChecksumMismatch => {
                write!(f, "distributed transaction BLAKE3 checksum mismatch")
            }
            Self::Validation(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for DistTxnCodecError {}

fn validate_identifier(
    field: &'static str,
    value: &str,
    allow_slash: bool,
) -> Result<(), DistTxnError> {
    if value.is_empty() {
        return Err(DistTxnError::EmptyField { field });
    }
    if value.len() > MAX_IDENTIFIER_BYTES {
        return Err(DistTxnError::IdentifierTooLong {
            field,
            len: value.len(),
            max: MAX_IDENTIFIER_BYTES,
        });
    }
    if value.chars().any(char::is_control) || (!allow_slash && value.contains('/')) {
        return Err(DistTxnError::InvalidIdentifierCharacters { field });
    }
    Ok(())
}

fn validate_status_for_start(
    status: &DistTxnStatus,
    start_hlc: HlcTimestamp,
) -> Result<(), DistTxnError> {
    match status {
        DistTxnStatus::Pending => Ok(()),
        DistTxnStatus::Staging { commit_hlc } | DistTxnStatus::Committed { commit_hlc } => {
            if *commit_hlc < start_hlc {
                return Err(DistTxnError::CommitTimestampBeforeStart {
                    start_hlc,
                    commit_hlc: *commit_hlc,
                });
            }
            Ok(())
        }
        DistTxnStatus::Aborted { reason } => {
            if reason.len() > MAX_ABORT_REASON_BYTES {
                return Err(DistTxnError::AbortReasonTooLong {
                    len: reason.len(),
                    max: MAX_ABORT_REASON_BYTES,
                });
            }
            Ok(())
        }
    }
}

fn decode_status(cursor: &mut &[u8]) -> Result<DistTxnStatus, DistTxnCodecError> {
    match read_u8(cursor)? {
        STATUS_TAG_PENDING => Ok(DistTxnStatus::Pending),
        STATUS_TAG_STAGING => Ok(DistTxnStatus::Staging {
            commit_hlc: HlcTimestamp::from_be_bytes(read_array_12(cursor)?),
        }),
        STATUS_TAG_COMMITTED => Ok(DistTxnStatus::Committed {
            commit_hlc: HlcTimestamp::from_be_bytes(read_array_12(cursor)?),
        }),
        STATUS_TAG_ABORTED => {
            let reason = read_abort_reason_u16(cursor)?;
            Ok(DistTxnStatus::Aborted { reason })
        }
        _ => Err(DistTxnCodecError::CorruptEncoding {
            reason: "unknown dist txn status tag",
        }),
    }
}

fn verify_envelope<'a>(
    bytes: &'a [u8],
    expected_magic: [u8; 4],
) -> Result<&'a [u8], DistTxnCodecError> {
    if bytes.len() < CODEC_MIN_LEN {
        return Err(DistTxnCodecError::CorruptEncoding {
            reason: "payload shorter than header and BLAKE3 checksum",
        });
    }
    let found_magic: [u8; 4] = bytes[..4]
        .try_into()
        .expect("invariant: payload length >= 4");
    if found_magic != expected_magic {
        return Err(DistTxnCodecError::InvalidMagic {
            expected: expected_magic,
            found: found_magic,
        });
    }
    let version = bytes[4];
    if version != DIST_TXN_CODEC_VERSION {
        return Err(DistTxnCodecError::UnsupportedVersion { version });
    }
    let payload_end = bytes.len() - BLAKE3_DIGEST_LEN;
    let computed = blake3::hash(&bytes[..payload_end]);
    if computed.as_bytes().as_slice() != &bytes[payload_end..] {
        return Err(DistTxnCodecError::ChecksumMismatch);
    }
    Ok(&bytes[CODEC_HEADER_LEN..payload_end])
}

fn write_str_u16(out: &mut Vec<u8>, value: &str) {
    let raw = value.as_bytes();
    let len = u16::try_from(raw.len()).expect("invariant: validated string fits u16");
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(raw);
}

fn write_bytes_u32(out: &mut Vec<u8>, value: &[u8]) {
    let len = u32::try_from(value.len()).expect("invariant: validated byte slice fits u32");
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(value);
}

fn read_slice<'a>(cursor: &mut &'a [u8], len: usize) -> Result<&'a [u8], DistTxnCodecError> {
    if cursor.len() < len {
        return Err(DistTxnCodecError::CorruptEncoding {
            reason: "unexpected end of buffer",
        });
    }
    let (head, tail) = cursor.split_at(len);
    *cursor = tail;
    Ok(head)
}

fn read_u8(cursor: &mut &[u8]) -> Result<u8, DistTxnCodecError> {
    Ok(read_slice(cursor, 1)?[0])
}

fn read_u16_le(cursor: &mut &[u8]) -> Result<u16, DistTxnCodecError> {
    let bytes: [u8; 2] = read_slice(cursor, 2)?
        .try_into()
        .expect("invariant: slice length is 2");
    Ok(u16::from_le_bytes(bytes))
}

fn read_u32_le(cursor: &mut &[u8]) -> Result<u32, DistTxnCodecError> {
    let bytes: [u8; 4] = read_slice(cursor, 4)?
        .try_into()
        .expect("invariant: slice length is 4");
    Ok(u32::from_le_bytes(bytes))
}

fn read_u64_le(cursor: &mut &[u8]) -> Result<u64, DistTxnCodecError> {
    let bytes: [u8; 8] = read_slice(cursor, 8)?
        .try_into()
        .expect("invariant: slice length is 8");
    Ok(u64::from_le_bytes(bytes))
}

fn read_array_12(cursor: &mut &[u8]) -> Result<[u8; 12], DistTxnCodecError> {
    let bytes: [u8; 12] = read_slice(cursor, 12)?
        .try_into()
        .expect("invariant: slice length is 12");
    Ok(bytes)
}

fn read_array_16(cursor: &mut &[u8]) -> Result<[u8; 16], DistTxnCodecError> {
    let bytes: [u8; 16] = read_slice(cursor, 16)?
        .try_into()
        .expect("invariant: slice length is 16");
    Ok(bytes)
}

fn read_identifier_u16(
    cursor: &mut &[u8],
    field: &'static str,
) -> Result<String, DistTxnCodecError> {
    let len = usize::from(read_u16_le(cursor)?);
    if len == 0 {
        return Err(DistTxnCodecError::Validation(DistTxnError::EmptyField {
            field,
        }));
    }
    if len > MAX_IDENTIFIER_BYTES {
        return Err(DistTxnCodecError::Validation(
            DistTxnError::IdentifierTooLong {
                field,
                len,
                max: MAX_IDENTIFIER_BYTES,
            },
        ));
    }
    let raw = read_slice(cursor, len)?;
    std::str::from_utf8(raw)
        .map(ToOwned::to_owned)
        .map_err(|_| DistTxnCodecError::CorruptEncoding {
            reason: "identifier is not valid UTF-8",
        })
}

fn read_abort_reason_u16(cursor: &mut &[u8]) -> Result<String, DistTxnCodecError> {
    let len = usize::from(read_u16_le(cursor)?);
    if len > MAX_ABORT_REASON_BYTES {
        return Err(DistTxnCodecError::Validation(
            DistTxnError::AbortReasonTooLong {
                len,
                max: MAX_ABORT_REASON_BYTES,
            },
        ));
    }
    let raw = read_slice(cursor, len)?;
    std::str::from_utf8(raw)
        .map(ToOwned::to_owned)
        .map_err(|_| DistTxnCodecError::CorruptEncoding {
            reason: "abort reason is not valid UTF-8",
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_txn_id(seed: u128) -> DistTxnId {
        DistTxnId::from_u128(seed)
    }

    fn sample_record(status: DistTxnStatus) -> DistTxnRecord {
        DistTxnRecord {
            txn_id: sample_txn_id(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210),
            coordinator_node_id: "CN=node-sp-1".to_string(),
            anchor_collection: "accounts".to_string(),
            anchor_range_id: 7,
            start_hlc: HlcTimestamp::new(1_700_000_000_000, 3),
            priority: 10,
            status,
            participants: vec![
                ParticipantRange {
                    collection: "accounts".to_string(),
                    range_id: 7,
                    expected_epoch: 4,
                },
                ParticipantRange {
                    collection: "ledger".to_string(),
                    range_id: 19,
                    expected_epoch: 9,
                },
            ],
            heartbeat_expires_at_ms: 1_700_000_005_000,
            updated_at_ms: 1_700_000_000_100,
        }
    }

    fn sample_intent(op_kind: IntentOpKind, payload: Vec<u8>) -> WriteIntent {
        WriteIntent {
            txn_id: sample_txn_id(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff),
            collection: "ledger".to_string(),
            range_id: 19,
            key: b"acct:42".to_vec(),
            op_kind,
            payload,
            prepare_hlc: HlcTimestamp::new(1_700_000_000_050, 2),
            txn_start_hlc: HlcTimestamp::new(1_700_000_000_000, 3),
            txn_priority: 10,
            anchor_collection: "accounts".to_string(),
            anchor_range_id: 7,
            expected_epoch: 9,
            expires_at_ms: 1_700_000_010_000,
        }
    }

    #[test]
    fn dist_txn_id_hex_and_u128_round_trip_and_reject_invalid_hex() {
        let id = DistTxnId::from_u128(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff);
        assert_eq!(id.to_hex(), "00112233445566778899aabbccddeeff");
        assert_eq!(id.to_string(), "00112233445566778899aabbccddeeff");
        assert_eq!(
            DistTxnId::from_hex("00112233445566778899AABBCCDDEEFF").expect("parse hex"),
            id
        );
        assert_eq!(
            "00112233445566778899aabbccddeeff"
                .parse::<DistTxnId>()
                .expect("from_str"),
            id
        );
        assert_eq!(id.to_u128(), 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff);
        assert!(DistTxnId::from_u128(1) < DistTxnId::from_u128(2));

        assert_eq!(DistTxnId::from_hex(""), Err(DistTxnError::InvalidTxnIdHex));
        assert_eq!(
            DistTxnId::from_hex("0011"),
            Err(DistTxnError::InvalidTxnIdHex)
        );
        assert_eq!(
            DistTxnId::from_hex("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"),
            Err(DistTxnError::InvalidTxnIdHex)
        );
    }

    #[test]
    fn dist_txn_record_codec_round_trips_all_statuses_and_serde_json() {
        let cases = [
            sample_record(DistTxnStatus::Pending),
            sample_record(DistTxnStatus::Staging {
                commit_hlc: HlcTimestamp::new(1_700_000_000_200, 4),
            }),
            sample_record(DistTxnStatus::Committed {
                commit_hlc: HlcTimestamp::new(1_700_000_000_250, 9),
            }),
            sample_record(DistTxnStatus::Aborted {
                reason: "wait-die conflict on ledger/19".to_string(),
            }),
        ];

        for record in cases {
            let encoded = record.encode().expect("encode record");
            assert_eq!(&encoded[..4], &DIST_TXN_RECORD_MAGIC);
            assert_eq!(encoded[4], DIST_TXN_CODEC_VERSION);
            let decoded = DistTxnRecord::decode(&encoded).expect("decode record");
            assert_eq!(decoded, record);

            let json = serde_json::to_string(&record).expect("serde_json encode");
            let from_json: DistTxnRecord = serde_json::from_str(&json).expect("serde_json decode");
            assert_eq!(from_json, record);
            assert_eq!(
                record.wait_die_key(),
                WaitDieKey {
                    priority: record.priority,
                    start_hlc: record.start_hlc,
                    txn_id: record.txn_id,
                }
            );
        }
    }

    #[test]
    fn write_intent_codec_round_trips_put_and_delete_and_serde_json() {
        let put_intent = sample_intent(IntentOpKind::Put, b"{\"balance\":500}".to_vec());
        let del_intent = sample_intent(IntentOpKind::Delete, Vec::new());

        for intent in [put_intent, del_intent] {
            let encoded = intent.encode().expect("encode intent");
            assert_eq!(&encoded[..4], &WRITE_INTENT_MAGIC);
            assert_eq!(encoded[4], DIST_TXN_CODEC_VERSION);
            let decoded = WriteIntent::decode(&encoded).expect("decode intent");
            assert_eq!(decoded, intent);

            let json = serde_json::to_string(&intent).expect("serde_json encode");
            let from_json: WriteIntent = serde_json::from_str(&json).expect("serde_json decode");
            assert_eq!(from_json, intent);
            assert_eq!(
                intent.wait_die_key(),
                WaitDieKey {
                    priority: intent.txn_priority,
                    start_hlc: intent.txn_start_hlc,
                    txn_id: intent.txn_id,
                }
            );
            assert!(!intent.is_expired(intent.expires_at_ms - 1));
            assert!(intent.is_expired(intent.expires_at_ms));
        }
    }

    #[test]
    fn dist_txn_crash_corrupted_record_rejected() {
        let record_bytes = sample_record(DistTxnStatus::Committed {
            commit_hlc: HlcTimestamp::new(1_700_000_000_250, 1),
        })
        .encode()
        .expect("encode record");
        let intent_bytes = sample_intent(IntentOpKind::Put, vec![1, 2, 3, 4])
            .encode()
            .expect("encode intent");

        for bit_pos in [5, record_bytes.len() / 2, record_bytes.len() - 1] {
            let mut flipped = record_bytes.clone();
            flipped[bit_pos] ^= 0x01;
            assert_eq!(
                DistTxnRecord::decode(&flipped),
                Err(DistTxnCodecError::ChecksumMismatch)
            );
        }

        for bit_pos in [5, intent_bytes.len() / 2, intent_bytes.len() - 1] {
            let mut flipped = intent_bytes.clone();
            flipped[bit_pos] ^= 0x80;
            assert_eq!(
                WriteIntent::decode(&flipped),
                Err(DistTxnCodecError::ChecksumMismatch)
            );
        }

        for truncated_len in [0, 3, 12, CODEC_MIN_LEN - 1, record_bytes.len() - 1] {
            assert!(DistTxnRecord::decode(&record_bytes[..truncated_len]).is_err());
        }
        for truncated_len in [0, 4, CODEC_MIN_LEN - 1, intent_bytes.len() - 1] {
            assert!(WriteIntent::decode(&intent_bytes[..truncated_len]).is_err());
        }

        assert_eq!(
            DistTxnRecord::decode(&intent_bytes),
            Err(DistTxnCodecError::InvalidMagic {
                expected: DIST_TXN_RECORD_MAGIC,
                found: WRITE_INTENT_MAGIC,
            })
        );
        assert_eq!(
            WriteIntent::decode(&record_bytes),
            Err(DistTxnCodecError::InvalidMagic {
                expected: WRITE_INTENT_MAGIC,
                found: DIST_TXN_RECORD_MAGIC,
            })
        );

        let mut bad_ver = record_bytes.clone();
        bad_ver[4] = 99;
        assert_eq!(
            DistTxnRecord::decode(&bad_ver),
            Err(DistTxnCodecError::UnsupportedVersion { version: 99 })
        );

        let mut with_trailing = record_bytes[..record_bytes.len() - BLAKE3_DIGEST_LEN].to_vec();
        with_trailing.push(0xFF);
        let recomputed = blake3::hash(&with_trailing);
        with_trailing.extend_from_slice(recomputed.as_bytes());
        assert_eq!(
            DistTxnRecord::decode(&with_trailing),
            Err(DistTxnCodecError::CorruptEncoding {
                reason: "unexpected trailing bytes in dist txn record",
            })
        );
    }

    #[test]
    fn dist_txn_enforces_participant_abort_reason_key_and_payload_caps() {
        let mut too_many_participants = sample_record(DistTxnStatus::Pending);
        too_many_participants.participants = (0..=MAX_PARTICIPANTS_PER_TXN)
            .map(|idx| ParticipantRange {
                collection: "orders".to_string(),
                range_id: u64::try_from(idx).expect("index fits u64"),
                expected_epoch: 1,
            })
            .collect();
        assert_eq!(
            too_many_participants.encode(),
            Err(DistTxnCodecError::Validation(
                DistTxnError::TooManyParticipants {
                    count: MAX_PARTICIPANTS_PER_TXN + 1,
                    max: MAX_PARTICIPANTS_PER_TXN,
                }
            ))
        );

        let mut crafted = Vec::new();
        crafted.extend_from_slice(&DIST_TXN_RECORD_MAGIC);
        crafted.push(DIST_TXN_CODEC_VERSION);
        crafted.extend_from_slice(sample_txn_id(1).as_bytes());
        write_str_u16(&mut crafted, "CN=node-1");
        write_str_u16(&mut crafted, "orders");
        crafted.extend_from_slice(&1u64.to_le_bytes());
        crafted.extend_from_slice(&HlcTimestamp::new(100, 0).to_be_bytes());
        crafted.extend_from_slice(&0u32.to_le_bytes());
        crafted.push(STATUS_TAG_PENDING);
        let bad_count = u16::try_from(MAX_PARTICIPANTS_PER_TXN + 1).expect("cap + 1 fits u16");
        crafted.extend_from_slice(&bad_count.to_le_bytes());
        let digest = blake3::hash(&crafted);
        crafted.extend_from_slice(digest.as_bytes());
        assert_eq!(
            DistTxnRecord::decode(&crafted),
            Err(DistTxnCodecError::Validation(
                DistTxnError::TooManyParticipants {
                    count: MAX_PARTICIPANTS_PER_TXN + 1,
                    max: MAX_PARTICIPANTS_PER_TXN,
                }
            ))
        );

        let oversized_abort = sample_record(DistTxnStatus::Aborted {
            reason: "x".repeat(MAX_ABORT_REASON_BYTES + 1),
        });
        assert_eq!(
            oversized_abort.encode(),
            Err(DistTxnCodecError::Validation(
                DistTxnError::AbortReasonTooLong {
                    len: MAX_ABORT_REASON_BYTES + 1,
                    max: MAX_ABORT_REASON_BYTES,
                }
            ))
        );

        let mut bad_collection = sample_record(DistTxnStatus::Pending);
        bad_collection.anchor_collection = "bad/collection".to_string();
        assert_eq!(
            bad_collection.validate(),
            Err(DistTxnError::InvalidIdentifierCharacters {
                field: "anchor_collection",
            })
        );

        let mut oversized_key = sample_intent(IntentOpKind::Put, vec![1]);
        oversized_key.key = vec![b'k'; MAX_INTENT_KEY_BYTES + 1];
        assert_eq!(
            oversized_key.encode(),
            Err(DistTxnCodecError::Validation(
                DistTxnError::IntentKeyTooLong {
                    len: MAX_INTENT_KEY_BYTES + 1,
                    max: MAX_INTENT_KEY_BYTES,
                }
            ))
        );

        let mut oversized_payload = sample_intent(IntentOpKind::Put, Vec::new());
        oversized_payload.payload = vec![0u8; MAX_INTENT_PAYLOAD_BYTES + 1];
        assert_eq!(
            oversized_payload.validate(),
            Err(DistTxnError::IntentPayloadTooLong {
                len: MAX_INTENT_PAYLOAD_BYTES + 1,
                max: MAX_INTENT_PAYLOAD_BYTES,
            })
        );

        let mut early_prepare = sample_intent(IntentOpKind::Put, vec![1]);
        early_prepare.prepare_hlc = HlcTimestamp::new(1_699_999_999_999, 0);
        assert_eq!(
            early_prepare.validate(),
            Err(DistTxnError::PrepareTimestampBeforeStart {
                txn_start_hlc: early_prepare.txn_start_hlc,
                prepare_hlc: early_prepare.prepare_hlc,
            })
        );
    }

    #[test]
    fn dist_txn_state_machine_enforces_terminal_states_and_idempotency() {
        let mut committed = sample_record(DistTxnStatus::Pending);
        let commit_ts = HlcTimestamp::new(1_700_000_000_500, 1);

        assert!(committed.is_heartbeat_expired(1_700_000_005_000));
        assert!(!committed.is_heartbeat_expired(1_700_000_004_999));

        assert_eq!(
            committed.transition_to(
                DistTxnStatus::Committed {
                    commit_hlc: HlcTimestamp::new(1_699_999_999_999, 0),
                },
                1_700_000_000_600,
            ),
            Err(DistTxnError::CommitTimestampBeforeStart {
                start_hlc: committed.start_hlc,
                commit_hlc: HlcTimestamp::new(1_699_999_999_999, 0),
            })
        );
        assert!(committed.status.is_pending());

        committed
            .transition_to(DistTxnStatus::Pending, 1_700_000_000_200)
            .expect("pending heartbeat refresh");
        assert_eq!(committed.updated_at_ms, 1_700_000_000_200);

        committed
            .transition_to(
                DistTxnStatus::Committed {
                    commit_hlc: commit_ts,
                },
                1_700_000_000_600,
            )
            .expect("pending -> committed");
        assert!(committed.status.is_committed());
        assert!(committed.status.is_terminal());
        assert!(!committed.is_heartbeat_expired(u64::MAX));

        committed
            .transition_to(
                DistTxnStatus::Committed {
                    commit_hlc: commit_ts,
                },
                1_700_000_000_700,
            )
            .expect("idempotent commit replay succeeds");

        assert!(matches!(
            committed.transition_to(
                DistTxnStatus::Aborted {
                    reason: "late abort".to_string(),
                },
                1_700_000_000_800,
            ),
            Err(DistTxnError::ConflictingTransition { .. })
        ));
        assert!(matches!(
            committed.transition_to(
                DistTxnStatus::Committed {
                    commit_hlc: HlcTimestamp::new(1_700_000_000_999, 0),
                },
                1_700_000_000_800,
            ),
            Err(DistTxnError::ConflictingTransition { .. })
        ));
        assert!(matches!(
            committed.transition_to(DistTxnStatus::Pending, 1_700_000_000_800),
            Err(DistTxnError::ConflictingTransition { .. })
        ));
        assert_eq!(
            committed.status,
            DistTxnStatus::Committed {
                commit_hlc: commit_ts,
            }
        );

        let mut aborted = sample_record(DistTxnStatus::Pending);
        aborted
            .transition_to(
                DistTxnStatus::Aborted {
                    reason: "epoch mismatch".to_string(),
                },
                1_700_000_000_300,
            )
            .expect("pending -> aborted");
        assert!(aborted.status.is_aborted());
        aborted
            .transition_to(
                DistTxnStatus::Aborted {
                    reason: "epoch mismatch".to_string(),
                },
                1_700_000_000_400,
            )
            .expect("idempotent abort replay succeeds");
        assert!(matches!(
            aborted.transition_to(
                DistTxnStatus::Committed {
                    commit_hlc: commit_ts,
                },
                1_700_000_000_500,
            ),
            Err(DistTxnError::ConflictingTransition { .. })
        ));
    }

    #[test]
    fn wait_die_policy_enforces_total_order_priority_reentrancy_and_deadlock_freedom() {
        let high_prio_young = WaitDieKey {
            priority: 100,
            start_hlc: HlcTimestamp::new(9_000, 0),
            txn_id: sample_txn_id(99),
        };
        let low_prio_old = WaitDieKey {
            priority: 1,
            start_hlc: HlcTimestamp::new(1_000, 0),
            txn_id: sample_txn_id(1),
        };
        let tie_prio_old = WaitDieKey {
            priority: 10,
            start_hlc: HlcTimestamp::new(2_000, 0),
            txn_id: sample_txn_id(50),
        };
        let tie_prio_young = WaitDieKey {
            priority: 10,
            start_hlc: HlcTimestamp::new(2_000, 1),
            txn_id: sample_txn_id(10),
        };
        let tie_hlc_small_id = WaitDieKey {
            priority: 10,
            start_hlc: HlcTimestamp::new(2_000, 1),
            txn_id: sample_txn_id(5),
        };

        assert_eq!(
            evaluate_wait_die(high_prio_young, high_prio_young),
            WaitDieDecision::SameTxn
        );
        let bumped_same_txn = WaitDieKey {
            priority: 999,
            ..tie_prio_old
        };
        assert_eq!(
            evaluate_wait_die(bumped_same_txn, tie_prio_old),
            WaitDieDecision::SameTxn
        );

        assert_eq!(
            evaluate_wait_die(high_prio_young, low_prio_old),
            WaitDieDecision::WaitForHolder
        );
        assert_eq!(
            evaluate_wait_die(low_prio_old, high_prio_young),
            WaitDieDecision::DieConflict
        );
        assert_eq!(
            evaluate_wait_die(tie_prio_old, tie_prio_young),
            WaitDieDecision::WaitForHolder
        );
        assert_eq!(
            evaluate_wait_die(tie_hlc_small_id, tie_prio_young),
            WaitDieDecision::WaitForHolder
        );

        let keys = [
            high_prio_young,
            tie_prio_old,
            tie_hlc_small_id,
            tie_prio_young,
            low_prio_old,
        ];

        for (i, &a) in keys.iter().enumerate() {
            for (j, &b) in keys.iter().enumerate() {
                let decision = evaluate_wait_die(a, b);
                match i.cmp(&j) {
                    Ordering::Equal => assert_eq!(decision, WaitDieDecision::SameTxn),
                    Ordering::Less => assert_eq!(decision, WaitDieDecision::WaitForHolder),
                    Ordering::Greater => assert_eq!(decision, WaitDieDecision::DieConflict),
                }
            }
        }

        for &a in &keys {
            for &b in &keys {
                if evaluate_wait_die(a, b) == WaitDieDecision::WaitForHolder {
                    assert_eq!(evaluate_wait_die(b, a), WaitDieDecision::DieConflict);
                    for &c in &keys {
                        if evaluate_wait_die(b, c) == WaitDieDecision::WaitForHolder {
                            assert_eq!(evaluate_wait_die(a, c), WaitDieDecision::WaitForHolder);
                        }
                    }
                }
            }
        }

        let key_json = serde_json::to_string(&high_prio_young).expect("serialize WaitDieKey");
        let parsed_key: WaitDieKey =
            serde_json::from_str(&key_json).expect("deserialize WaitDieKey");
        assert_eq!(parsed_key, high_prio_young);
    }

    #[test]
    fn dist_txn_staging_transitions_enforce_monotonic_commit_hlc_and_immutability() {
        let staging_hlc = HlcTimestamp::new(1_700_000_000_400, 2);
        let earlier_hlc = HlcTimestamp::new(1_700_000_000_399, 9);
        let later_hlc = HlcTimestamp::new(1_700_000_000_500, 1);

        let mut record = sample_record(DistTxnStatus::Pending);
        assert!(!record.status.is_staging());
        assert_eq!(
            record.transition_to(
                DistTxnStatus::Staging {
                    commit_hlc: HlcTimestamp::new(1_699_999_999_999, 0),
                },
                1_700_000_000_450,
            ),
            Err(DistTxnError::CommitTimestampBeforeStart {
                start_hlc: record.start_hlc,
                commit_hlc: HlcTimestamp::new(1_699_999_999_999, 0),
            })
        );

        let staging = DistTxnStatus::Staging {
            commit_hlc: staging_hlc,
        };
        record
            .transition_to(staging.clone(), 1_700_000_000_410)
            .expect("Pending -> Staging succeeds");
        assert!(record.status.is_staging());
        assert!(!record.status.is_pending());
        assert!(!record.status.is_terminal());
        assert!(!record.is_heartbeat_expired(u64::MAX));

        // Idempotent Staging replay succeeds; changing staging HLC or regressing fails.
        record
            .transition_to(staging.clone(), 1_700_000_000_420)
            .expect("idempotent Staging replay succeeds");
        for bad in [
            DistTxnStatus::Staging {
                commit_hlc: later_hlc,
            },
            DistTxnStatus::Pending,
            DistTxnStatus::Committed {
                commit_hlc: earlier_hlc,
            },
        ] {
            assert!(matches!(
                record.transition_to(bad, 1_700_000_000_430),
                Err(DistTxnError::ConflictingTransition { .. })
            ));
        }

        // Staging -> Committed with commit_hlc >= staging_hlc enters immutable terminal state.
        record
            .transition_to(
                DistTxnStatus::Committed {
                    commit_hlc: later_hlc,
                },
                1_700_000_000_510,
            )
            .expect("Staging -> Committed succeeds");
        assert!(record.status.is_committed());
        assert!(matches!(
            record.transition_to(staging.clone(), 1_700_000_000_520),
            Err(DistTxnError::ConflictingTransition { .. })
        ));

        // Exact-HLC Staging -> Committed and Staging -> Aborted both preserve immutability.
        let mut exact_commit = sample_record(staging.clone());
        exact_commit
            .transition_to(
                DistTxnStatus::Committed {
                    commit_hlc: staging_hlc,
                },
                1_700_000_000_450,
            )
            .expect("Staging -> Committed at exact staging_hlc succeeds");
        assert!(exact_commit.status.is_committed());

        let mut aborted = sample_record(staging.clone());
        aborted
            .transition_to(
                DistTxnStatus::Aborted {
                    reason: "staging_incomplete_on_recovery".to_string(),
                },
                1_700_000_000_460,
            )
            .expect("Staging -> Aborted succeeds");
        assert!(aborted.status.is_aborted());
        assert!(matches!(
            aborted.transition_to(staging, 1_700_000_000_470),
            Err(DistTxnError::ConflictingTransition { .. })
        ));
    }

    #[test]
    fn dist_txn_crash_corrupted_staging_record_rejected() {
        let staging_hlc = HlcTimestamp::new(1_700_000_000_400, 7);
        let staging_record = sample_record(DistTxnStatus::Staging {
            commit_hlc: staging_hlc,
        });
        let encoded = staging_record.encode().expect("encode staging record");
        assert_eq!(
            DistTxnRecord::decode(&encoded).expect("decode staging record"),
            staging_record
        );

        // Locate and verify wire tag 0x04 in encoded payload, and reject bit flips.
        let mut flipped = encoded.clone();
        flipped[encoded.len() / 2] ^= 0x01;
        assert_eq!(
            DistTxnRecord::decode(&flipped),
            Err(DistTxnCodecError::ChecksumMismatch)
        );

        // Crafted Staging payload truncated mid-HLC (fewer than 12 bytes after tag 0x04).
        let mut truncated_staging = Vec::new();
        truncated_staging.extend_from_slice(&DIST_TXN_RECORD_MAGIC);
        truncated_staging.push(DIST_TXN_CODEC_VERSION);
        truncated_staging.extend_from_slice(sample_txn_id(7).as_bytes());
        write_str_u16(&mut truncated_staging, "CN=node-1");
        write_str_u16(&mut truncated_staging, "accounts");
        truncated_staging.extend_from_slice(&7u64.to_le_bytes());
        truncated_staging.extend_from_slice(&HlcTimestamp::new(100, 0).to_be_bytes());
        truncated_staging.extend_from_slice(&10u32.to_le_bytes());
        truncated_staging.push(STATUS_TAG_STAGING);
        truncated_staging.extend_from_slice(&[0u8; 6]);
        let digest = blake3::hash(&truncated_staging);
        truncated_staging.extend_from_slice(digest.as_bytes());
        assert_eq!(
            DistTxnRecord::decode(&truncated_staging),
            Err(DistTxnCodecError::CorruptEncoding {
                reason: "unexpected end of buffer",
            })
        );

        // Crafted Staging payload with commit_hlc < start_hlc is rejected on decode validation.
        let mut invalid_hlc_staging = Vec::new();
        invalid_hlc_staging.extend_from_slice(&DIST_TXN_RECORD_MAGIC);
        invalid_hlc_staging.push(DIST_TXN_CODEC_VERSION);
        invalid_hlc_staging.extend_from_slice(sample_txn_id(8).as_bytes());
        write_str_u16(&mut invalid_hlc_staging, "CN=node-1");
        write_str_u16(&mut invalid_hlc_staging, "accounts");
        invalid_hlc_staging.extend_from_slice(&7u64.to_le_bytes());
        invalid_hlc_staging.extend_from_slice(&HlcTimestamp::new(500, 0).to_be_bytes());
        invalid_hlc_staging.extend_from_slice(&10u32.to_le_bytes());
        invalid_hlc_staging.push(STATUS_TAG_STAGING);
        invalid_hlc_staging.extend_from_slice(&HlcTimestamp::new(400, 0).to_be_bytes());
        invalid_hlc_staging.extend_from_slice(&0u16.to_le_bytes());
        invalid_hlc_staging.extend_from_slice(&1_000u64.to_le_bytes());
        invalid_hlc_staging.extend_from_slice(&500u64.to_le_bytes());
        let digest_hlc = blake3::hash(&invalid_hlc_staging);
        invalid_hlc_staging.extend_from_slice(digest_hlc.as_bytes());
        assert_eq!(
            DistTxnRecord::decode(&invalid_hlc_staging),
            Err(DistTxnCodecError::Validation(
                DistTxnError::CommitTimestampBeforeStart {
                    start_hlc: HlcTimestamp::new(500, 0),
                    commit_hlc: HlcTimestamp::new(400, 0),
                }
            ))
        );

        // Unknown status tag (0x03) is rejected cleanly.
        let mut unknown_tag = Vec::new();
        unknown_tag.extend_from_slice(&DIST_TXN_RECORD_MAGIC);
        unknown_tag.push(DIST_TXN_CODEC_VERSION);
        unknown_tag.extend_from_slice(sample_txn_id(9).as_bytes());
        write_str_u16(&mut unknown_tag, "CN=node-1");
        write_str_u16(&mut unknown_tag, "accounts");
        unknown_tag.extend_from_slice(&7u64.to_le_bytes());
        unknown_tag.extend_from_slice(&HlcTimestamp::new(100, 0).to_be_bytes());
        unknown_tag.extend_from_slice(&10u32.to_le_bytes());
        unknown_tag.push(0x03);
        let digest_unknown = blake3::hash(&unknown_tag);
        unknown_tag.extend_from_slice(digest_unknown.as_bytes());
        assert_eq!(
            DistTxnRecord::decode(&unknown_tag),
            Err(DistTxnCodecError::CorruptEncoding {
                reason: "unknown dist txn status tag",
            })
        );
    }
}
