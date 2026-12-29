//! Range-colocated operation-ID deduplication and monotonic bounded retention
//! floor (ADR 0089 Step 4 Increment 1).
//!
//! Each range maintains a [`RangeOpDedupTable`] persisted atomically alongside
//! user mutations so a lost client reply or owner failover can resolve retry
//! outcomes deterministically without double-applying effects.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

/// Maximum UTF-8 byte length of a client operation identifier.
pub const MAX_OPERATION_ID_BYTES: usize = 128;

/// Default minimum retention window before an op-ID entry may be evicted (24h).
pub const DEFAULT_OP_DEDUP_MIN_RETENTION_MS: u64 = 86_400_000;

/// Default soft cap on retained op-ID entries per range.
pub const DEFAULT_OP_DEDUP_MAX_ENTRIES_PER_RANGE: usize = 100_000;

/// Hard upper bound enforced when decoding untrusted snapshot bytes.
pub const MAX_SNAPSHOT_ENTRIES_HARD_CAP: usize = 1_000_000;

const RECORD_MAGIC: [u8; 4] = *b"RDOP";
const SNAPSHOT_MAGIC: [u8; 4] = *b"RDSN";
const CODEC_VERSION: u8 = 1;
const BLAKE3_DIGEST_LEN: usize = 32;
// Body fixed bytes: op_id_len(2) + created_at_ms(8) + fingerprint(32)
//   + applied_lsn(8) + ownership_epoch(8) + affected_rows(8) + result_digest(32) = 98
const RECORD_BODY_FIXED_LEN: usize = 2 + 8 + 32 + 8 + 8 + 8 + 32;
const RECORD_BODY_MIN_LEN: usize = RECORD_BODY_FIXED_LEN + 1;
const RECORD_MIN_LEN: usize = 4 + 1 + RECORD_BODY_MIN_LEN + BLAKE3_DIGEST_LEN;
const RECORD_MAX_LEN: usize =
    4 + 1 + RECORD_BODY_FIXED_LEN + MAX_OPERATION_ID_BYTES + BLAKE3_DIGEST_LEN;
const SNAPSHOT_HEADER_LEN: usize = 4 + 1 + 8 + 4;
const SNAPSHOT_MIN_LEN: usize = SNAPSHOT_HEADER_LEN + BLAKE3_DIGEST_LEN;
const REQUEST_FINGERPRINT_DOMAIN: &[u8] = b"reddb.op_dedup.request.v1";

const _: () = assert!(MAX_OPERATION_ID_BYTES == 128);
const _: () = assert!(DEFAULT_OP_DEDUP_MIN_RETENTION_MS == 86_400_000);
const _: () = assert!(DEFAULT_OP_DEDUP_MAX_ENTRIES_PER_RANGE == 100_000);
const _: () = assert!(RECORD_BODY_FIXED_LEN == 98);
const _: () = assert!(SNAPSHOT_HEADER_LEN == 17);

/// Client-assigned idempotency identity bound to a mutation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OperationId {
    pub client_op_id: String,
    pub created_at_ms: u64,
}

impl OperationId {
    pub fn new(client_op_id: impl Into<String>, created_at_ms: u64) -> Result<Self, OpDedupError> {
        let op = Self {
            client_op_id: client_op_id.into(),
            created_at_ms,
        };
        op.validate()?;
        Ok(op)
    }

    pub fn validate(&self) -> Result<(), OpDedupError> {
        if self.client_op_id.is_empty() {
            return Err(OpDedupError::EmptyOperationId);
        }
        if self.client_op_id.len() > MAX_OPERATION_ID_BYTES {
            return Err(OpDedupError::OperationIdTooLong {
                len: self.client_op_id.len(),
                max: MAX_OPERATION_ID_BYTES,
            });
        }
        if self.client_op_id.chars().any(char::is_control) {
            return Err(OpDedupError::InvalidOperationIdCharacters);
        }
        if self.created_at_ms == 0 {
            return Err(OpDedupError::ZeroCreatedAtTimestamp);
        }
        Ok(())
    }
}

/// Deterministic summary of an already-applied mutation returned to retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpOutcomeSummary {
    pub applied_lsn: u64,
    pub ownership_epoch: u64,
    pub affected_rows: u64,
    pub result_digest_blake3: [u8; 32],
}

/// Persisted range-colocated deduplication entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpDedupRecord {
    pub operation_id: OperationId,
    pub request_fingerprint_blake3: [u8; 32],
    pub outcome: OpOutcomeSummary,
}

impl OpDedupRecord {
    pub fn validate(&self) -> Result<(), OpDedupError> {
        self.operation_id.validate()?;
        if self.outcome.applied_lsn == 0 {
            return Err(OpDedupError::ZeroAppliedLsn);
        }
        Ok(())
    }
}

/// Hybrid time + entry-count retention policy for per-range op-ID garbage collection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpDedupRetentionPolicy {
    pub min_retention_ms: u64,
    pub max_entries_per_range: usize,
}

impl Default for OpDedupRetentionPolicy {
    fn default() -> Self {
        Self {
            min_retention_ms: DEFAULT_OP_DEDUP_MIN_RETENTION_MS,
            max_entries_per_range: DEFAULT_OP_DEDUP_MAX_ENTRIES_PER_RANGE,
        }
    }
}

/// Decision returned by [`RangeOpDedupTable::lookup`] before executing a mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpDedupLookup {
    /// Operation was not seen and is within the active retention window; safe to execute.
    Miss,
    /// Operation already committed at `<= known_committed_lsn`; return stored outcome.
    HitCompleted(OpOutcomeSummary),
    /// Operation already applied locally at `lsn > known_committed_lsn`; caller must
    /// await strict durability of `applied_lsn` before replying OK.
    HitInFlight { applied_lsn: u64 },
    /// Same operation ID was reused with a different mutation fingerprint; hard reject.
    PayloadMismatch {
        expected_fingerprint: [u8; 32],
        received_fingerprint: [u8; 32],
    },
    /// Operation missed the table and predates the monotonic eviction floor; fail
    /// closed as uncertain rather than risking double execution.
    WindowExpired {
        op_created_at_ms: u64,
        dedup_floor_ts_ms: u64,
    },
}

/// Summary of one [`RangeOpDedupTable::collect_garbage`] sweep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpDedupGcOutcome {
    pub evicted_count: usize,
    pub remaining_count: usize,
    pub previous_floor_ts_ms: u64,
    pub new_floor_ts_ms: u64,
}

/// Typed validation, conflict, and codec errors for range op-ID deduplication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpDedupError {
    EmptyOperationId,
    OperationIdTooLong {
        len: usize,
        max: usize,
    },
    InvalidOperationIdCharacters,
    ZeroCreatedAtTimestamp,
    ZeroAppliedLsn,
    ConflictingFingerprint {
        client_op_id: String,
        expected_fingerprint: [u8; 32],
        received_fingerprint: [u8; 32],
    },
    ConflictingOutcome {
        client_op_id: String,
        existing_lsn: u64,
        received_lsn: u64,
    },
    FloorRegression {
        expected_min_ts_ms: u64,
        observed_ts_ms: u64,
    },
    CorruptEncoding {
        reason: &'static str,
    },
    UnsupportedVersion {
        version: u8,
    },
    ChecksumMismatch,
    EntryCountExceedsHardCap {
        count: usize,
        max: usize,
    },
    DuplicateSnapshotEntry {
        client_op_id: String,
    },
}

impl fmt::Display for OpDedupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyOperationId => write!(f, "operation client_op_id must not be empty"),
            Self::OperationIdTooLong { len, max } => {
                write!(f, "operation client_op_id length {len} exceeds limit {max}")
            }
            Self::InvalidOperationIdCharacters => {
                write!(f, "operation client_op_id contains control characters")
            }
            Self::ZeroCreatedAtTimestamp => {
                write!(f, "operation created_at_ms must be greater than zero")
            }
            Self::ZeroAppliedLsn => {
                write!(f, "operation applied_lsn must be greater than zero")
            }
            Self::ConflictingFingerprint { client_op_id, .. } => write!(
                f,
                "operation {client_op_id:?} already recorded with a different request fingerprint"
            ),
            Self::ConflictingOutcome {
                client_op_id,
                existing_lsn,
                received_lsn,
            } => write!(
                f,
                "operation {client_op_id:?} already recorded at LSN {existing_lsn}, \
                 cannot overwrite with LSN {received_lsn}"
            ),
            Self::FloorRegression {
                expected_min_ts_ms,
                observed_ts_ms,
            } => write!(
                f,
                "dedup_floor_ts_ms regressed from {expected_min_ts_ms} to {observed_ts_ms}"
            ),
            Self::CorruptEncoding { reason } => {
                write!(f, "corrupt op-dedup binary payload: {reason}")
            }
            Self::UnsupportedVersion { version } => {
                write!(f, "unsupported op-dedup codec version {version}")
            }
            Self::ChecksumMismatch => write!(f, "op-dedup BLAKE3 checksum mismatch"),
            Self::EntryCountExceedsHardCap { count, max } => write!(
                f,
                "op-dedup snapshot entry count {count} exceeds hard cap {max}"
            ),
            Self::DuplicateSnapshotEntry { client_op_id } => {
                write!(
                    f,
                    "duplicate operation {client_op_id:?} in op-dedup snapshot"
                )
            }
        }
    }
}

impl std::error::Error for OpDedupError {}

/// Computes a canonical domain-separated BLAKE3 request fingerprint for a
/// range-scoped mutation payload.
pub fn compute_request_fingerprint(collection: &str, range_id: u64, payload: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(REQUEST_FINGERPRINT_DOMAIN);
    let collection_len = u64::try_from(collection.len()).expect("invariant: usize fits u64");
    hasher.update(&collection_len.to_le_bytes());
    hasher.update(collection.as_bytes());
    hasher.update(&range_id.to_le_bytes());
    let payload_len = u64::try_from(payload.len()).expect("invariant: usize fits u64");
    hasher.update(&payload_len.to_le_bytes());
    hasher.update(payload);
    *hasher.finalize().as_bytes()
}

/// Range-colocated operation deduplication table with a strictly monotonic
/// eviction floor timestamp.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RangeOpDedupTable {
    entries: BTreeMap<String, OpDedupRecord>,
    dedup_floor_ts_ms: u64,
}

impl RangeOpDedupTable {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_floor(dedup_floor_ts_ms: u64) -> Self {
        Self {
            entries: BTreeMap::new(),
            dedup_floor_ts_ms,
        }
    }

    pub fn dedup_floor_ts_ms(&self) -> u64 {
        self.dedup_floor_ts_ms
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn get(&self, client_op_id: &str) -> Option<&OpDedupRecord> {
        self.entries.get(client_op_id)
    }

    pub fn entries(&self) -> &BTreeMap<String, OpDedupRecord> {
        &self.entries
    }

    /// Monotonically advances `dedup_floor_ts_ms`; lower values are ignored so
    /// the floor never regresses across failovers or reloads.
    pub fn advance_floor(&mut self, floor_ts_ms: u64) {
        let previous = self.dedup_floor_ts_ms;
        if floor_ts_ms > self.dedup_floor_ts_ms {
            self.dedup_floor_ts_ms = floor_ts_ms;
        }
        assert!(
            self.dedup_floor_ts_ms >= previous,
            "invariant: dedup_floor_ts_ms is strictly monotonic"
        );
    }

    /// Resolves whether `op` is new, already committed, still in-flight awaiting
    /// strict durability, reusing an op-ID with a conflicting payload, or older
    /// than the retention floor.
    pub fn lookup(
        &self,
        op: &OperationId,
        request_fingerprint: [u8; 32],
        known_committed_lsn: u64,
    ) -> Result<OpDedupLookup, OpDedupError> {
        op.validate()?;
        if let Some(record) = self.entries.get(&op.client_op_id) {
            if record.request_fingerprint_blake3 != request_fingerprint {
                return Ok(OpDedupLookup::PayloadMismatch {
                    expected_fingerprint: record.request_fingerprint_blake3,
                    received_fingerprint: request_fingerprint,
                });
            }
            if record.outcome.applied_lsn <= known_committed_lsn {
                return Ok(OpDedupLookup::HitCompleted(record.outcome));
            }
            return Ok(OpDedupLookup::HitInFlight {
                applied_lsn: record.outcome.applied_lsn,
            });
        }
        if op.created_at_ms < self.dedup_floor_ts_ms {
            return Ok(OpDedupLookup::WindowExpired {
                op_created_at_ms: op.created_at_ms,
                dedup_floor_ts_ms: self.dedup_floor_ts_ms,
            });
        }
        Ok(OpDedupLookup::Miss)
    }

    /// Records an applied operation in the range table, rejecting conflicting
    /// fingerprints or divergent outcomes for the same `client_op_id`.
    pub fn record_applied(&mut self, record: OpDedupRecord) -> Result<(), OpDedupError> {
        record.validate()?;
        if let Some(existing) = self.entries.get(&record.operation_id.client_op_id) {
            if existing.request_fingerprint_blake3 != record.request_fingerprint_blake3 {
                return Err(OpDedupError::ConflictingFingerprint {
                    client_op_id: record.operation_id.client_op_id,
                    expected_fingerprint: existing.request_fingerprint_blake3,
                    received_fingerprint: record.request_fingerprint_blake3,
                });
            }
            if existing.outcome != record.outcome {
                return Err(OpDedupError::ConflictingOutcome {
                    client_op_id: record.operation_id.client_op_id,
                    existing_lsn: existing.outcome.applied_lsn,
                    received_lsn: record.outcome.applied_lsn,
                });
            }
            return Ok(());
        }
        self.entries
            .insert(record.operation_id.client_op_id.clone(), record);
        Ok(())
    }

    /// Evicts entries older than `now_ms.saturating_sub(policy.min_retention_ms)`
    /// (and oldest entries if count still exceeds `policy.max_entries_per_range`),
    /// monotonically advancing `dedup_floor_ts_ms` to
    /// `max(old_floor, max_evicted_created_at_ms + 1)`.
    pub fn collect_garbage(
        &mut self,
        now_ms: u64,
        policy: &OpDedupRetentionPolicy,
    ) -> OpDedupGcOutcome {
        let previous_floor_ts_ms = self.dedup_floor_ts_ms;
        let cutoff_ts_ms = now_ms.saturating_sub(policy.min_retention_ms);

        let expired_keys: Vec<String> = self
            .entries
            .iter()
            .filter(|(_, record)| record.operation_id.created_at_ms < cutoff_ts_ms)
            .map(|(key, _)| key.clone())
            .collect();

        let mut evicted_count = 0usize;
        let mut max_evicted_ts: Option<u64> = None;

        for key in expired_keys {
            if let Some(removed) = self.entries.remove(&key) {
                evicted_count += 1;
                max_evicted_ts = Some(
                    max_evicted_ts.map_or(removed.operation_id.created_at_ms, |prev| {
                        prev.max(removed.operation_id.created_at_ms)
                    }),
                );
            }
        }

        if self.entries.len() > policy.max_entries_per_range {
            let excess = self.entries.len() - policy.max_entries_per_range;
            let mut by_age: Vec<(u64, String)> = self
                .entries
                .iter()
                .map(|(key, record)| (record.operation_id.created_at_ms, key.clone()))
                .collect();
            by_age.sort();

            for (_, key) in by_age.into_iter().take(excess) {
                if let Some(removed) = self.entries.remove(&key) {
                    evicted_count += 1;
                    max_evicted_ts = Some(
                        max_evicted_ts.map_or(removed.operation_id.created_at_ms, |prev| {
                            prev.max(removed.operation_id.created_at_ms)
                        }),
                    );
                }
            }
        }

        if let Some(max_evicted) = max_evicted_ts {
            let candidate_floor = max_evicted.saturating_add(1);
            self.advance_floor(candidate_floor);
        }

        assert!(
            self.dedup_floor_ts_ms >= previous_floor_ts_ms,
            "invariant: dedup_floor_ts_ms must never regress"
        );
        assert!(
            self.entries.len() <= policy.max_entries_per_range,
            "invariant: remaining entries must respect max_entries_per_range"
        );

        OpDedupGcOutcome {
            evicted_count,
            remaining_count: self.entries.len(),
            previous_floor_ts_ms,
            new_floor_ts_ms: self.dedup_floor_ts_ms,
        }
    }

    /// Encodes the full table (including `dedup_floor_ts_ms`) into a
    /// deterministic, BLAKE3-verified binary snapshot.
    pub fn encode_snapshot(&self) -> Result<Vec<u8>, OpDedupError> {
        encode_snapshot(self)
    }

    /// Decodes a binary snapshot and enforces that `dedup_floor_ts_ms` did not
    /// regress below `min_floor_ts_ms`.
    pub fn decode_snapshot_with_min_floor(
        bytes: &[u8],
        min_floor_ts_ms: u64,
    ) -> Result<Self, OpDedupError> {
        let table = decode_snapshot(bytes)?;
        if table.dedup_floor_ts_ms < min_floor_ts_ms {
            return Err(OpDedupError::FloorRegression {
                expected_min_ts_ms: min_floor_ts_ms,
                observed_ts_ms: table.dedup_floor_ts_ms,
            });
        }
        Ok(table)
    }
}

/// Encodes one [`OpDedupRecord`] with magic, version, bounds, and BLAKE3 checksum.
pub fn encode_record(record: &OpDedupRecord) -> Result<Vec<u8>, OpDedupError> {
    record.validate()?;
    let capacity = 4 + 1 + RECORD_BODY_FIXED_LEN + record.operation_id.client_op_id.len() + 32;
    let mut out = Vec::with_capacity(capacity);
    out.extend_from_slice(&RECORD_MAGIC);
    out.push(CODEC_VERSION);
    encode_record_body(record, &mut out);
    let digest = blake3::hash(&out);
    out.extend_from_slice(digest.as_bytes());
    assert!(
        (RECORD_MIN_LEN..=RECORD_MAX_LEN).contains(&out.len()),
        "invariant: encoded op-dedup record length is bounded"
    );
    Ok(out)
}

/// Decodes and verifies one [`OpDedupRecord`] binary payload.
pub fn decode_record(bytes: &[u8]) -> Result<OpDedupRecord, OpDedupError> {
    if !(RECORD_MIN_LEN..=RECORD_MAX_LEN).contains(&bytes.len()) {
        return Err(OpDedupError::CorruptEncoding {
            reason: "record byte length out of bounds",
        });
    }
    if bytes[..4] != RECORD_MAGIC {
        return Err(OpDedupError::CorruptEncoding {
            reason: "invalid record magic",
        });
    }
    let version = bytes[4];
    if version != CODEC_VERSION {
        return Err(OpDedupError::UnsupportedVersion { version });
    }
    let payload_end = bytes.len() - BLAKE3_DIGEST_LEN;
    verify_trailing_blake3(&bytes[..payload_end], &bytes[payload_end..])?;

    let mut cursor = &bytes[5..payload_end];
    let record = decode_record_body(&mut cursor)?;
    if !cursor.is_empty() {
        return Err(OpDedupError::CorruptEncoding {
            reason: "unexpected trailing bytes in record",
        });
    }
    Ok(record)
}

/// Encodes a [`RangeOpDedupTable`] into a deterministic, BLAKE3-verified binary snapshot.
pub fn encode_snapshot(table: &RangeOpDedupTable) -> Result<Vec<u8>, OpDedupError> {
    let entry_count = table.entries.len();
    if entry_count > MAX_SNAPSHOT_ENTRIES_HARD_CAP {
        return Err(OpDedupError::EntryCountExceedsHardCap {
            count: entry_count,
            max: MAX_SNAPSHOT_ENTRIES_HARD_CAP,
        });
    }
    let entry_count_u32 = u32::try_from(entry_count).expect("invariant: capped count fits u32");
    let estimated_bytes =
        SNAPSHOT_MIN_LEN.saturating_add(entry_count.saturating_mul(RECORD_BODY_FIXED_LEN + 32));
    let mut out = Vec::with_capacity(estimated_bytes);
    out.extend_from_slice(&SNAPSHOT_MAGIC);
    out.push(CODEC_VERSION);
    out.extend_from_slice(&table.dedup_floor_ts_ms.to_le_bytes());
    out.extend_from_slice(&entry_count_u32.to_le_bytes());
    for record in table.entries.values() {
        record.validate()?;
        encode_record_body(record, &mut out);
    }
    let digest = blake3::hash(&out);
    out.extend_from_slice(digest.as_bytes());
    assert!(
        out.len() >= SNAPSHOT_MIN_LEN,
        "invariant: encoded snapshot contains header and checksum"
    );
    Ok(out)
}

/// Decodes and verifies a [`RangeOpDedupTable`] binary snapshot.
pub fn decode_snapshot(bytes: &[u8]) -> Result<RangeOpDedupTable, OpDedupError> {
    if bytes.len() < SNAPSHOT_MIN_LEN {
        return Err(OpDedupError::CorruptEncoding {
            reason: "snapshot shorter than minimum header and checksum",
        });
    }
    if bytes[..4] != SNAPSHOT_MAGIC {
        return Err(OpDedupError::CorruptEncoding {
            reason: "invalid snapshot magic",
        });
    }
    let version = bytes[4];
    if version != CODEC_VERSION {
        return Err(OpDedupError::UnsupportedVersion { version });
    }
    let payload_end = bytes.len() - BLAKE3_DIGEST_LEN;
    verify_trailing_blake3(&bytes[..payload_end], &bytes[payload_end..])?;

    let mut cursor = &bytes[5..payload_end];
    let dedup_floor_ts_ms = read_u64_le(&mut cursor)?;
    let entry_count_u32 = read_u32_le(&mut cursor)?;
    let entry_count =
        usize::try_from(entry_count_u32).expect("invariant: u32 fits usize on target");
    if entry_count > MAX_SNAPSHOT_ENTRIES_HARD_CAP {
        return Err(OpDedupError::EntryCountExceedsHardCap {
            count: entry_count,
            max: MAX_SNAPSHOT_ENTRIES_HARD_CAP,
        });
    }
    let min_entries_bytes = entry_count.saturating_mul(RECORD_BODY_MIN_LEN);
    if cursor.len() < min_entries_bytes {
        return Err(OpDedupError::CorruptEncoding {
            reason: "snapshot truncated before declared entry_count",
        });
    }

    let mut entries = BTreeMap::new();
    for _ in 0..entry_count {
        let record = decode_record_body(&mut cursor)?;
        let key = record.operation_id.client_op_id.clone();
        if entries.insert(key.clone(), record).is_some() {
            return Err(OpDedupError::DuplicateSnapshotEntry { client_op_id: key });
        }
    }
    if !cursor.is_empty() {
        return Err(OpDedupError::CorruptEncoding {
            reason: "unexpected trailing bytes in snapshot",
        });
    }

    Ok(RangeOpDedupTable {
        entries,
        dedup_floor_ts_ms,
    })
}

fn encode_record_body(record: &OpDedupRecord, out: &mut Vec<u8>) {
    let op_id_bytes = record.operation_id.client_op_id.as_bytes();
    let op_id_len =
        u16::try_from(op_id_bytes.len()).expect("invariant: validated op_id <= 128 fits u16");
    out.extend_from_slice(&op_id_len.to_le_bytes());
    out.extend_from_slice(op_id_bytes);
    out.extend_from_slice(&record.operation_id.created_at_ms.to_le_bytes());
    out.extend_from_slice(&record.request_fingerprint_blake3);
    out.extend_from_slice(&record.outcome.applied_lsn.to_le_bytes());
    out.extend_from_slice(&record.outcome.ownership_epoch.to_le_bytes());
    out.extend_from_slice(&record.outcome.affected_rows.to_le_bytes());
    out.extend_from_slice(&record.outcome.result_digest_blake3);
}

fn decode_record_body(cursor: &mut &[u8]) -> Result<OpDedupRecord, OpDedupError> {
    let op_id_len = usize::from(read_u16_le(cursor)?);
    if !(1..=MAX_OPERATION_ID_BYTES).contains(&op_id_len) {
        return Err(OpDedupError::CorruptEncoding {
            reason: "op_id length out of bounds",
        });
    }
    let op_id_bytes = read_slice(cursor, op_id_len)?;
    let client_op_id = std::str::from_utf8(op_id_bytes)
        .map_err(|_| OpDedupError::CorruptEncoding {
            reason: "op_id is not valid UTF-8",
        })?
        .to_owned();
    let created_at_ms = read_u64_le(cursor)?;
    let request_fingerprint_blake3 = read_array_32(cursor)?;
    let applied_lsn = read_u64_le(cursor)?;
    let ownership_epoch = read_u64_le(cursor)?;
    let affected_rows = read_u64_le(cursor)?;
    let result_digest_blake3 = read_array_32(cursor)?;

    let record = OpDedupRecord {
        operation_id: OperationId {
            client_op_id,
            created_at_ms,
        },
        request_fingerprint_blake3,
        outcome: OpOutcomeSummary {
            applied_lsn,
            ownership_epoch,
            affected_rows,
            result_digest_blake3,
        },
    };
    record.validate()?;
    Ok(record)
}

fn verify_trailing_blake3(payload: &[u8], expected_checksum: &[u8]) -> Result<(), OpDedupError> {
    let computed = blake3::hash(payload);
    if computed.as_bytes().as_slice() != expected_checksum {
        return Err(OpDedupError::ChecksumMismatch);
    }
    Ok(())
}

fn read_slice<'a>(cursor: &mut &'a [u8], len: usize) -> Result<&'a [u8], OpDedupError> {
    if cursor.len() < len {
        return Err(OpDedupError::CorruptEncoding {
            reason: "unexpected end of buffer",
        });
    }
    let (head, tail) = cursor.split_at(len);
    *cursor = tail;
    Ok(head)
}

fn read_u16_le(cursor: &mut &[u8]) -> Result<u16, OpDedupError> {
    let bytes: [u8; 2] = read_slice(cursor, 2)?
        .try_into()
        .expect("invariant: slice length is 2");
    Ok(u16::from_le_bytes(bytes))
}

fn read_u32_le(cursor: &mut &[u8]) -> Result<u32, OpDedupError> {
    let bytes: [u8; 4] = read_slice(cursor, 4)?
        .try_into()
        .expect("invariant: slice length is 4");
    Ok(u32::from_le_bytes(bytes))
}

fn read_u64_le(cursor: &mut &[u8]) -> Result<u64, OpDedupError> {
    let bytes: [u8; 8] = read_slice(cursor, 8)?
        .try_into()
        .expect("invariant: slice length is 8");
    Ok(u64::from_le_bytes(bytes))
}

fn read_array_32(cursor: &mut &[u8]) -> Result<[u8; 32], OpDedupError> {
    let bytes: [u8; 32] = read_slice(cursor, 32)?
        .try_into()
        .expect("invariant: slice length is 32");
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_record(
        id: &str,
        created_at_ms: u64,
        lsn: u64,
        epoch: u64,
        payload: &[u8],
    ) -> OpDedupRecord {
        OpDedupRecord {
            operation_id: OperationId::new(id, created_at_ms)
                .expect("invariant: valid test operation id"),
            request_fingerprint_blake3: compute_request_fingerprint("orders", 7, payload),
            outcome: OpOutcomeSummary {
                applied_lsn: lsn,
                ownership_epoch: epoch,
                affected_rows: 1,
                result_digest_blake3: *blake3::hash(&lsn.to_le_bytes()).as_bytes(),
            },
        }
    }

    #[test]
    fn lookup_distinguishes_miss_in_flight_completed_and_payload_mismatch() {
        let mut table = RangeOpDedupTable::new();
        let op = OperationId::new("op-001", 1_000_000).expect("invariant: valid op");
        let fp = compute_request_fingerprint("orders", 7, b"debit:100");
        let other_fp = compute_request_fingerprint("orders", 7, b"debit:999");

        // Fresh op misses.
        assert_eq!(
            table.lookup(&op, fp, 40).expect("invariant: lookup ok"),
            OpDedupLookup::Miss
        );

        // Record applied locally at LSN 42 (not yet committed: known_committed_lsn = 41).
        let rec = sample_record("op-001", 1_000_000, 42, 3, b"debit:100");
        table
            .record_applied(rec.clone())
            .expect("invariant: record applied");
        assert_eq!(
            table.lookup(&op, fp, 41).expect("invariant: lookup ok"),
            OpDedupLookup::HitInFlight { applied_lsn: 42 }
        );

        // Once known_committed_lsn advances to 42, retry resolves to HitCompleted.
        assert_eq!(
            table.lookup(&op, fp, 42).expect("invariant: lookup ok"),
            OpDedupLookup::HitCompleted(rec.outcome)
        );

        // Reusing the same op-ID with a different payload hard-rejects on both lookup and record.
        assert_eq!(
            table
                .lookup(&op, other_fp, 42)
                .expect("invariant: lookup ok"),
            OpDedupLookup::PayloadMismatch {
                expected_fingerprint: fp,
                received_fingerprint: other_fp,
            }
        );
        let conflicting = sample_record("op-001", 1_000_000, 43, 3, b"debit:999");
        assert!(matches!(
            table.record_applied(conflicting),
            Err(OpDedupError::ConflictingFingerprint { .. })
        ));

        // Validation rejects empty, oversized, control-char, and zero-timestamp operation IDs.
        assert_eq!(
            OperationId::new("", 10),
            Err(OpDedupError::EmptyOperationId)
        );
        assert!(matches!(
            OperationId::new("a".repeat(MAX_OPERATION_ID_BYTES + 1), 10),
            Err(OpDedupError::OperationIdTooLong { .. })
        ));
        assert_eq!(
            OperationId::new("bad\nop", 10),
            Err(OpDedupError::InvalidOperationIdCharacters)
        );
        assert_eq!(
            OperationId::new("op-zero", 0),
            Err(OpDedupError::ZeroCreatedAtTimestamp)
        );
    }

    #[test]
    fn gc_advances_floor_monotonically_and_fails_closed_window_expired() {
        let mut table = RangeOpDedupTable::new();
        let policy = OpDedupRetentionPolicy {
            min_retention_ms: 1_000,
            max_entries_per_range: 2,
        };

        table
            .record_applied(sample_record("op-1", 100, 1, 1, b"p1"))
            .expect("invariant: insert op-1");
        table
            .record_applied(sample_record("op-2", 200, 2, 1, b"p2"))
            .expect("invariant: insert op-2");
        table
            .record_applied(sample_record("op-3", 1_500, 3, 1, b"p3"))
            .expect("invariant: insert op-3");
        table
            .record_applied(sample_record("op-4", 1_600, 4, 1, b"p4"))
            .expect("invariant: insert op-4");
        table
            .record_applied(sample_record("op-5", 1_700, 5, 1, b"p5"))
            .expect("invariant: insert op-5");

        // At now_ms = 1_700 with min_retention_ms = 1_000, cutoff = 700:
        // op-1 (100) and op-2 (200) expire by time; then op-3 (1_500) is evicted by
        // max_entries_per_range = 2 -> floor advances monotonically to 1_501!
        let gc = table.collect_garbage(1_700, &policy);
        assert_eq!(gc.evicted_count, 3);
        assert_eq!(gc.remaining_count, 2);
        assert_eq!(gc.previous_floor_ts_ms, 0);
        assert_eq!(gc.new_floor_ts_ms, 1_501);
        assert_eq!(table.dedup_floor_ts_ms(), 1_501);

        // Retrying evicted op-3 fails closed as WindowExpired (never Miss!).
        let op3 = OperationId::new("op-3", 1_500).expect("invariant: valid op3");
        let fp3 = compute_request_fingerprint("orders", 7, b"p3");
        assert_eq!(
            table.lookup(&op3, fp3, 5).expect("invariant: lookup ok"),
            OpDedupLookup::WindowExpired {
                op_created_at_ms: 1_500,
                dedup_floor_ts_ms: 1_501,
            }
        );

        // Retained op-4 still resolves cleanly to HitCompleted.
        let op4 = OperationId::new("op-4", 1_600).expect("invariant: valid op4");
        let fp4 = compute_request_fingerprint("orders", 7, b"p4");
        assert!(matches!(
            table.lookup(&op4, fp4, 5).expect("invariant: lookup ok"),
            OpDedupLookup::HitCompleted(_)
        ));

        // Floor never regresses on subsequent GC or explicit advance_floor calls.
        table.advance_floor(500);
        assert_eq!(table.dedup_floor_ts_ms(), 1_501);
        let gc2 = table.collect_garbage(1_700, &policy);
        assert_eq!(gc2.evicted_count, 0);
        assert_eq!(gc2.new_floor_ts_ms, 1_501);
    }

    #[test]
    fn binary_codec_roundtrips_and_rejects_corrupt_records_and_snapshots() {
        let rec = sample_record("op-sao-paulo-42", 1_700_000_042, 42, 5, b"credit:50");
        let encoded_rec = encode_record(&rec).expect("invariant: encode record");
        assert_eq!(
            decode_record(&encoded_rec).expect("invariant: decode record"),
            rec
        );

        // Corrupt checksum bit flip must fail closed.
        let mut bad_rec = encoded_rec.clone();
        let last_idx = bad_rec.len() - 1;
        bad_rec[last_idx] ^= 0x01;
        assert_eq!(decode_record(&bad_rec), Err(OpDedupError::ChecksumMismatch));

        // Bad magic and unsupported version rejected.
        let mut bad_magic = encoded_rec.clone();
        bad_magic[0] = b'X';
        assert!(matches!(
            decode_record(&bad_magic),
            Err(OpDedupError::CorruptEncoding { .. })
        ));
        let mut bad_ver = encoded_rec;
        bad_ver[4] = 99;
        assert_eq!(
            decode_record(&bad_ver),
            Err(OpDedupError::UnsupportedVersion { version: 99 })
        );

        // Snapshot round-trip preserves entries and dedup_floor_ts_ms.
        let mut table = RangeOpDedupTable::with_floor(9_000);
        table
            .record_applied(sample_record("op-a", 9_100, 10, 2, b"a"))
            .expect("invariant: insert op-a");
        table
            .record_applied(sample_record("op-b", 9_200, 11, 2, b"b"))
            .expect("invariant: insert op-b");

        let snap = table.encode_snapshot().expect("invariant: encode snapshot");
        let decoded = decode_snapshot(&snap).expect("invariant: decode snapshot");
        assert_eq!(decoded, table);

        // Monotonic floor guard rejects stale snapshot reload.
        assert_eq!(
            RangeOpDedupTable::decode_snapshot_with_min_floor(&snap, 9_500),
            Err(OpDedupError::FloorRegression {
                expected_min_ts_ms: 9_500,
                observed_ts_ms: 9_000,
            })
        );

        // Truncated snapshot rejected.
        assert!(matches!(
            decode_snapshot(&snap[..snap.len() - 4]),
            Err(OpDedupError::ChecksumMismatch | OpDedupError::CorruptEncoding { .. })
        ));
    }

    #[test]
    fn op_dedup_survives_owner_crash_and_deduplicates_lost_reply_retry() {
        // Owner applies op-42 and persists both the snapshot and WAL record before crash,
        // while the network reply to the client is lost.
        let mut owner_table = RangeOpDedupTable::with_floor(1_000);
        let op41 = sample_record("op-41", 1_100, 41, 1, b"transfer:10");
        owner_table
            .record_applied(op41)
            .expect("invariant: owner records op-41");
        let checkpoint_bytes = owner_table
            .encode_snapshot()
            .expect("invariant: checkpoint snapshot");

        let op42 = sample_record("op-42", 1_200, 42, 1, b"transfer:25");
        let wal_op42_bytes = encode_record(&op42).expect("invariant: encode WAL op-42");

        // Owner crashes immediately after remote durability of LSN 42; reply to client lost!
        drop(owner_table);

        // Successor recovers from checkpoint snapshot + WAL replay through sealed LSN 42.
        let mut recovered =
            RangeOpDedupTable::decode_snapshot_with_min_floor(&checkpoint_bytes, 1_000)
                .expect("invariant: successor restores snapshot");
        let replayed_op42 = decode_record(&wal_op42_bytes).expect("invariant: replay WAL op-42");
        recovered
            .record_applied(replayed_op42)
            .expect("invariant: apply replayed op-42");

        // Before known_committed_lsn advances to 42, retry sees HitInFlight (waits for durability).
        let retry_id = OperationId::new("op-42", 1_200).expect("invariant: valid retry id");
        let retry_fp = compute_request_fingerprint("orders", 7, b"transfer:25");
        assert_eq!(
            recovered
                .lookup(&retry_id, retry_fp, 41)
                .expect("invariant: lookup ok"),
            OpDedupLookup::HitInFlight { applied_lsn: 42 }
        );

        // Once recovery seals LSN 42 as committed, client retry resolves to HitCompleted
        // without re-executing transfer:25.
        assert_eq!(
            recovered
                .lookup(&retry_id, retry_fp, 42)
                .expect("invariant: lookup ok"),
            OpDedupLookup::HitCompleted(op42.outcome)
        );
    }
}
