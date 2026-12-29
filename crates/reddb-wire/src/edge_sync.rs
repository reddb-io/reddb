//! ADR 0046 / ADR 0089 edge synchronization wire contracts.
//!
//! This module defines the transport-agnostic vocabulary shared across devices,
//! optional redundant gateways, forwarding mesh peers, and receiving cloud
//! services:
//! - [`StreamIdentity`] and [`SampleIdentity`] uniquely identify offline
//!   measurements by `(tenant, device, stream, generation, sequence)`.
//! - [`SampleRecord`] and [`SyncBatch`] carry bounded, strictly monotonic
//!   sample batches with per-payload BLAKE3 integrity digests so receivers can
//!   detect corruption and reject conflicting payloads for the same identity.
//! - [`CustodyTier`], [`CustodyReceiptPayload`], and [`CustodyReceipt`] carry
//!   signed durable custody proofs with deterministic canonical signing bytes
//!   for Ed25519 signing/verification.
//! - [`RelayStatus`] and [`RelayEnvelope`] represent peer forwarding without
//!   carrying a [`CustodyReceipt`], making forwarding peers structurally
//!   incapable of authorizing local journal eviction.
//! - [`StreamStatus`] exposes the cloud read-only view (last contiguous
//!   sequence, last contact timestamp, and known gaps).
//!
//! No `serde` derive dependency is pulled into `reddb-wire`, matching the
//! existing crate codec discipline (`topology.rs`, `moved.rs`, `replication/`).
//! Binary and JSON codecs validate all untrusted bounds before allocating.

use std::fmt;

use reddb_types::encoding::{base64::Base64, hex};
use serde_json::{Map, Value};

/// Wire protocol version for ADR 0089 edge synchronization messages.
pub const EDGE_SYNC_PROTOCOL_VERSION: u16 = 1;

/// Maximum UTF-8 byte length of any stream/authority/key/peer identifier.
pub const EDGE_ID_LEN_MAX: usize = 128;

/// Maximum byte length of one sample payload (1 MiB).
pub const EDGE_SAMPLE_PAYLOAD_BYTES_MAX: usize = 1024 * 1024;

/// Maximum number of sample records carried in one [`SyncBatch`].
pub const EDGE_BATCH_RECORDS_MAX: usize = 4096;

/// Maximum number of gap ranges reported in one [`StreamStatus`].
pub const EDGE_GAPS_MAX: usize = 1024;

/// Maximum byte length of a custody receipt signature.
pub const EDGE_SIGNATURE_BYTES_MAX: usize = 128;

/// Domain separation prefix prepended to [`CustodyReceiptPayload::canonical_signing_bytes`].
pub const EDGE_CUSTODY_RECEIPT_SIGNING_DOMAIN: &[u8] = b"REDDB-EDGE-CUSTODY-RECEIPT-V1\0";

const SYNC_BATCH_WIRE_MAGIC: [u8; 4] = *b"RDEB";
const CUSTODY_RECEIPT_WIRE_MAGIC: [u8; 4] = *b"RDER";
const SAMPLE_RECORD_WIRE_BYTES_MIN: usize = 8 + 8 + 32 + 4;
const CUSTODY_TIER_CLOUD_BYTE: u8 = 1;
const CUSTODY_TIER_REDUNDANT_GATEWAY_BYTE: u8 = 2;

const _: () = {
    assert!(EDGE_SYNC_PROTOCOL_VERSION == 1);
    assert!(EDGE_ID_LEN_MAX > 0);
    assert!(EDGE_SAMPLE_PAYLOAD_BYTES_MAX == 1024 * 1024);
    assert!(EDGE_BATCH_RECORDS_MAX > 0);
    assert!(EDGE_GAPS_MAX > 0);
    assert!(EDGE_SIGNATURE_BYTES_MAX >= 64);
};

/// Validation and codec errors for ADR 0089 edge synchronization contracts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeSyncError {
    UnsupportedProtocolVersion {
        expected: u16,
        actual: u16,
    },
    InvalidIdentifier {
        field: &'static str,
        reason: &'static str,
    },
    InvalidGeneration {
        generation: u64,
    },
    InvalidSequence {
        sequence: u64,
    },
    NonMonotonicSequence {
        previous_seq: u64,
        current_seq: u64,
    },
    EmptyBatch,
    BatchTooLarge {
        count: usize,
        max_records: usize,
    },
    PayloadTooLarge {
        size_bytes: usize,
        max_bytes: usize,
    },
    PayloadHashMismatch {
        sequence: u64,
    },
    InvalidGapRange {
        start_seq: u64,
        end_seq_inclusive: u64,
    },
    TooManyGaps {
        count: usize,
        max_gaps: usize,
    },
    InvalidReplicaCount {
        custody_tier: CustodyTier,
        durable_replica_count: u16,
        min_required: u16,
    },
    InvalidSignatureLength {
        size_bytes: usize,
        max_bytes: usize,
    },
    InvalidCustodyTier {
        raw: String,
    },
    InvalidRelayStatus {
        raw: String,
    },
    InvalidWireMagic {
        expected: [u8; 4],
        actual: [u8; 4],
    },
    TruncatedWireInput,
    TrailingWireBytes {
        remaining_bytes: usize,
    },
    InvalidUtf8 {
        field: &'static str,
    },
    InvalidJson {
        reason: &'static str,
    },
    MissingJsonField {
        field: &'static str,
    },
    InvalidJsonField {
        field: &'static str,
    },
    IntegerOverflow {
        field: &'static str,
    },
}

impl fmt::Display for EdgeSyncError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedProtocolVersion { expected, actual } => write!(
                f,
                "unsupported edge sync protocol version {actual} (expected {expected})"
            ),
            Self::InvalidIdentifier { field, reason } => {
                write!(f, "invalid edge sync identifier `{field}`: {reason}")
            }
            Self::InvalidGeneration { generation } => {
                write!(f, "invalid stream generation {generation} (must be >= 1)")
            }
            Self::InvalidSequence { sequence } => {
                write!(f, "invalid sample sequence {sequence} (must be >= 1)")
            }
            Self::NonMonotonicSequence {
                previous_seq,
                current_seq,
            } => write!(
                f,
                "batch sequences must strictly increase: {current_seq} followed {previous_seq}"
            ),
            Self::EmptyBatch => write!(f, "sync batch must contain at least one record"),
            Self::BatchTooLarge { count, max_records } => {
                write!(
                    f,
                    "sync batch record count {count} exceeds limit {max_records}"
                )
            }
            Self::PayloadTooLarge {
                size_bytes,
                max_bytes,
            } => write!(
                f,
                "sample payload size {size_bytes} bytes exceeds limit {max_bytes} bytes"
            ),
            Self::PayloadHashMismatch { sequence } => {
                write!(
                    f,
                    "sample payload BLAKE3 hash mismatch at sequence {sequence}"
                )
            }
            Self::InvalidGapRange {
                start_seq,
                end_seq_inclusive,
            } => write!(f, "invalid gap range [{start_seq}..={end_seq_inclusive}]"),
            Self::TooManyGaps { count, max_gaps } => {
                write!(f, "gap range count {count} exceeds limit {max_gaps}")
            }
            Self::InvalidReplicaCount {
                custody_tier,
                durable_replica_count,
                min_required,
            } => write!(
                f,
                "custody tier {custody_tier:?} requires at least {min_required} durable replicas, \
                 got {durable_replica_count}"
            ),
            Self::InvalidSignatureLength {
                size_bytes,
                max_bytes,
            } => write!(
                f,
                "custody receipt signature length {size_bytes} must be in 1..={max_bytes}"
            ),
            Self::InvalidCustodyTier { raw } => {
                write!(f, "unknown custody tier `{raw}`")
            }
            Self::InvalidRelayStatus { raw } => {
                write!(f, "unknown relay status `{raw}`")
            }
            Self::InvalidWireMagic { expected, actual } => write!(
                f,
                "invalid edge sync wire magic {actual:?} (expected {expected:?})"
            ),
            Self::TruncatedWireInput => write!(f, "edge sync wire message is truncated"),
            Self::TrailingWireBytes { remaining_bytes } => {
                write!(
                    f,
                    "edge sync wire message has {remaining_bytes} trailing bytes"
                )
            }
            Self::InvalidUtf8 { field } => {
                write!(f, "edge sync field `{field}` is not valid UTF-8")
            }
            Self::InvalidJson { reason } => write!(f, "invalid edge sync JSON: {reason}"),
            Self::MissingJsonField { field } => {
                write!(f, "missing edge sync JSON field `{field}`")
            }
            Self::InvalidJsonField { field } => {
                write!(f, "invalid edge sync JSON field `{field}`")
            }
            Self::IntegerOverflow { field } => {
                write!(
                    f,
                    "integer overflow while decoding edge sync field `{field}`"
                )
            }
        }
    }
}

impl std::error::Error for EdgeSyncError {}

/// Unique identity of one device stream incarnation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamIdentity {
    pub tenant: String,
    pub device: String,
    pub stream: String,
    pub generation: u64,
}

impl StreamIdentity {
    /// Construct and validate a [`StreamIdentity`].
    pub fn new(
        tenant: impl Into<String>,
        device: impl Into<String>,
        stream: impl Into<String>,
        generation: u64,
    ) -> Result<Self, EdgeSyncError> {
        let identity = Self {
            tenant: tenant.into(),
            device: device.into(),
            stream: stream.into(),
            generation,
        };
        identity.validate()?;
        Ok(identity)
    }

    /// Validate all identifier bounds and `generation >= 1`.
    pub fn validate(&self) -> Result<(), EdgeSyncError> {
        validate_identifier("tenant", &self.tenant)?;
        validate_identifier("device", &self.device)?;
        validate_identifier("stream", &self.stream)?;
        if self.generation == 0 {
            return Err(EdgeSyncError::InvalidGeneration {
                generation: self.generation,
            });
        }
        Ok(())
    }

    /// Encode this identity into a JSON object value.
    pub fn to_json_value(&self) -> Result<Value, EdgeSyncError> {
        self.validate()?;
        let mut obj = Map::new();
        obj.insert("tenant".to_string(), Value::String(self.tenant.clone()));
        obj.insert("device".to_string(), Value::String(self.device.clone()));
        obj.insert("stream".to_string(), Value::String(self.stream.clone()));
        obj.insert(
            "generation".to_string(),
            Value::Number(self.generation.into()),
        );
        Ok(Value::Object(obj))
    }

    /// Decode and validate a [`StreamIdentity`] from a JSON value.
    pub fn from_json_value(value: &Value) -> Result<Self, EdgeSyncError> {
        let obj = value.as_object().ok_or(EdgeSyncError::InvalidJson {
            reason: "stream identity must be a JSON object",
        })?;
        let identity = Self {
            tenant: json_str(obj, "tenant")?.to_string(),
            device: json_str(obj, "device")?.to_string(),
            stream: json_str(obj, "stream")?.to_string(),
            generation: json_u64(obj, "generation")?,
        };
        identity.validate()?;
        Ok(identity)
    }
}

/// Unique identity of one sample within a [`StreamIdentity`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SampleIdentity {
    pub stream: StreamIdentity,
    pub sequence: u64,
}

impl SampleIdentity {
    /// Construct and validate a [`SampleIdentity`].
    pub fn new(stream: StreamIdentity, sequence: u64) -> Result<Self, EdgeSyncError> {
        let identity = Self { stream, sequence };
        identity.validate()?;
        Ok(identity)
    }

    /// Validate stream identity and `sequence >= 1`.
    pub fn validate(&self) -> Result<(), EdgeSyncError> {
        self.stream.validate()?;
        if self.sequence == 0 {
            return Err(EdgeSyncError::InvalidSequence {
                sequence: self.sequence,
            });
        }
        Ok(())
    }
}

/// One measurement record with its BLAKE3 content digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SampleRecord {
    pub sequence: u64,
    pub event_time_ns: i64,
    pub payload: Vec<u8>,
    pub payload_blake3: [u8; 32],
}

impl SampleRecord {
    /// Construct a validated [`SampleRecord`] and compute its BLAKE3 digest.
    pub fn new(sequence: u64, event_time_ns: i64, payload: Vec<u8>) -> Result<Self, EdgeSyncError> {
        if sequence == 0 {
            return Err(EdgeSyncError::InvalidSequence { sequence });
        }
        if payload.len() > EDGE_SAMPLE_PAYLOAD_BYTES_MAX {
            return Err(EdgeSyncError::PayloadTooLarge {
                size_bytes: payload.len(),
                max_bytes: EDGE_SAMPLE_PAYLOAD_BYTES_MAX,
            });
        }
        let payload_blake3 = *blake3::hash(&payload).as_bytes();
        let record = Self {
            sequence,
            event_time_ns,
            payload,
            payload_blake3,
        };
        assert_eq!(
            record.payload_blake3,
            *blake3::hash(&record.payload).as_bytes(),
            "invariant: freshly constructed SampleRecord digest matches payload"
        );
        Ok(record)
    }

    /// Verify that `payload_blake3` matches the BLAKE3 digest of `payload`.
    pub fn verify_payload_hash(&self) -> Result<(), EdgeSyncError> {
        let actual = *blake3::hash(&self.payload).as_bytes();
        if actual != self.payload_blake3 {
            return Err(EdgeSyncError::PayloadHashMismatch {
                sequence: self.sequence,
            });
        }
        Ok(())
    }

    /// Validate sequence, payload size bound, and payload BLAKE3 digest.
    pub fn validate(&self) -> Result<(), EdgeSyncError> {
        if self.sequence == 0 {
            return Err(EdgeSyncError::InvalidSequence {
                sequence: self.sequence,
            });
        }
        if self.payload.len() > EDGE_SAMPLE_PAYLOAD_BYTES_MAX {
            return Err(EdgeSyncError::PayloadTooLarge {
                size_bytes: self.payload.len(),
                max_bytes: EDGE_SAMPLE_PAYLOAD_BYTES_MAX,
            });
        }
        self.verify_payload_hash()
    }

    /// Encode this record into a JSON object (`payload` as standard base64,
    /// `payload_blake3` as 64-char lowercase hex).
    pub fn to_json_value(&self) -> Result<Value, EdgeSyncError> {
        self.validate()?;
        let mut obj = Map::new();
        obj.insert("sequence".to_string(), Value::Number(self.sequence.into()));
        obj.insert(
            "event_time_ns".to_string(),
            Value::Number(self.event_time_ns.into()),
        );
        obj.insert(
            "payload".to_string(),
            Value::String(Base64::Standard.encode(&self.payload)),
        );
        obj.insert(
            "payload_blake3".to_string(),
            Value::String(hex::encode(self.payload_blake3)),
        );
        Ok(Value::Object(obj))
    }

    /// Decode and validate a [`SampleRecord`] from a JSON value.
    pub fn from_json_value(value: &Value) -> Result<Self, EdgeSyncError> {
        let obj = value.as_object().ok_or(EdgeSyncError::InvalidJson {
            reason: "sample record must be a JSON object",
        })?;
        let sequence = json_u64(obj, "sequence")?;
        let event_time_ns = json_i64(obj, "event_time_ns")?;
        let payload_b64 = json_str(obj, "payload")?;
        // Reject oversized base64 strings before decoding into memory.
        let encoded_len_max = EDGE_SAMPLE_PAYLOAD_BYTES_MAX.div_ceil(3) * 4;
        if payload_b64.len() > encoded_len_max {
            return Err(EdgeSyncError::PayloadTooLarge {
                size_bytes: payload_b64.len(),
                max_bytes: EDGE_SAMPLE_PAYLOAD_BYTES_MAX,
            });
        }
        let payload = Base64::Standard
            .decode(payload_b64)
            .ok_or(EdgeSyncError::InvalidJsonField { field: "payload" })?;
        let hash_hex = json_str(obj, "payload_blake3")?;
        let mut payload_blake3 = [0u8; 32];
        hex::decode_to_slice(hash_hex, &mut payload_blake3).map_err(|_| {
            EdgeSyncError::InvalidJsonField {
                field: "payload_blake3",
            }
        })?;
        let record = Self {
            sequence,
            event_time_ns,
            payload,
            payload_blake3,
        };
        record.validate()?;
        Ok(record)
    }
}

/// Bounded batch of strictly monotonic sample records for one stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncBatch {
    pub protocol_version: u16,
    pub stream: StreamIdentity,
    pub records: Vec<SampleRecord>,
}

impl SyncBatch {
    /// Construct and validate a v1 [`SyncBatch`].
    pub fn new(stream: StreamIdentity, records: Vec<SampleRecord>) -> Result<Self, EdgeSyncError> {
        let batch = Self {
            protocol_version: EDGE_SYNC_PROTOCOL_VERSION,
            stream,
            records,
        };
        batch.validate()?;
        Ok(batch)
    }

    /// Validate version, stream identity, non-empty bounded records, strictly
    /// increasing sequences, and every record's BLAKE3 digest.
    pub fn validate(&self) -> Result<(), EdgeSyncError> {
        validate_protocol_version(self.protocol_version)?;
        self.stream.validate()?;
        if self.records.is_empty() {
            return Err(EdgeSyncError::EmptyBatch);
        }
        if self.records.len() > EDGE_BATCH_RECORDS_MAX {
            return Err(EdgeSyncError::BatchTooLarge {
                count: self.records.len(),
                max_records: EDGE_BATCH_RECORDS_MAX,
            });
        }
        let mut previous_seq = 0u64;
        for record in &self.records {
            record.validate()?;
            if record.sequence <= previous_seq {
                return Err(EdgeSyncError::NonMonotonicSequence {
                    previous_seq,
                    current_seq: record.sequence,
                });
            }
            previous_seq = record.sequence;
        }
        Ok(())
    }

    /// Encode this batch into a JSON value.
    pub fn to_json_value(&self) -> Result<Value, EdgeSyncError> {
        self.validate()?;
        let mut obj = Map::new();
        obj.insert(
            "protocol_version".to_string(),
            Value::Number(self.protocol_version.into()),
        );
        obj.insert("stream".to_string(), self.stream.to_json_value()?);
        let mut records = Vec::with_capacity(self.records.len());
        for record in &self.records {
            records.push(record.to_json_value()?);
        }
        obj.insert("records".to_string(), Value::Array(records));
        Ok(Value::Object(obj))
    }

    /// Decode and validate a [`SyncBatch`] from a JSON value.
    pub fn from_json_value(value: &Value) -> Result<Self, EdgeSyncError> {
        let obj = value.as_object().ok_or(EdgeSyncError::InvalidJson {
            reason: "sync batch must be a JSON object",
        })?;
        let protocol_version = json_u16(obj, "protocol_version")?;
        validate_protocol_version(protocol_version)?;
        let stream_val = obj
            .get("stream")
            .ok_or(EdgeSyncError::MissingJsonField { field: "stream" })?;
        let stream = StreamIdentity::from_json_value(stream_val)?;
        let records_arr = obj
            .get("records")
            .ok_or(EdgeSyncError::MissingJsonField { field: "records" })?
            .as_array()
            .ok_or(EdgeSyncError::InvalidJsonField { field: "records" })?;
        if records_arr.is_empty() {
            return Err(EdgeSyncError::EmptyBatch);
        }
        if records_arr.len() > EDGE_BATCH_RECORDS_MAX {
            return Err(EdgeSyncError::BatchTooLarge {
                count: records_arr.len(),
                max_records: EDGE_BATCH_RECORDS_MAX,
            });
        }
        let mut records = Vec::with_capacity(records_arr.len());
        for item in records_arr {
            records.push(SampleRecord::from_json_value(item)?);
        }
        let batch = Self {
            protocol_version,
            stream,
            records,
        };
        batch.validate()?;
        Ok(batch)
    }
}

/// Inclusive range of missing sequence numbers reported in [`StreamStatus`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GapRange {
    pub start_seq: u64,
    pub end_seq_inclusive: u64,
}

impl GapRange {
    /// Construct and validate a [`GapRange`].
    pub fn new(start_seq: u64, end_seq_inclusive: u64) -> Result<Self, EdgeSyncError> {
        let range = Self {
            start_seq,
            end_seq_inclusive,
        };
        range.validate()?;
        Ok(range)
    }

    /// Validate `start_seq >= 1 && start_seq <= end_seq_inclusive`.
    pub fn validate(&self) -> Result<(), EdgeSyncError> {
        if self.start_seq == 0 || self.start_seq > self.end_seq_inclusive {
            return Err(EdgeSyncError::InvalidGapRange {
                start_seq: self.start_seq,
                end_seq_inclusive: self.end_seq_inclusive,
            });
        }
        Ok(())
    }

    /// Encode this gap range into a JSON value.
    pub fn to_json_value(&self) -> Result<Value, EdgeSyncError> {
        self.validate()?;
        let mut obj = Map::new();
        obj.insert(
            "start_seq".to_string(),
            Value::Number(self.start_seq.into()),
        );
        obj.insert(
            "end_seq_inclusive".to_string(),
            Value::Number(self.end_seq_inclusive.into()),
        );
        Ok(Value::Object(obj))
    }

    /// Decode and validate a [`GapRange`] from a JSON value.
    pub fn from_json_value(value: &Value) -> Result<Self, EdgeSyncError> {
        let obj = value.as_object().ok_or(EdgeSyncError::InvalidJson {
            reason: "gap range must be a JSON object",
        })?;
        Self::new(
            json_u64(obj, "start_seq")?,
            json_u64(obj, "end_seq_inclusive")?,
        )
    }
}

/// Authority class that issued a [`CustodyReceipt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CustodyTier {
    Cloud,
    RedundantGateway,
}

impl CustodyTier {
    /// Whether this custody tier authorizes local device journal eviction under
    /// the stream's configured gateway-custody policy.
    pub fn authorizes_eviction(&self, allow_gateway_custody: bool) -> bool {
        match self {
            Self::Cloud => true,
            Self::RedundantGateway => allow_gateway_custody,
        }
    }

    /// Minimum durable replica count required for a valid receipt at this tier.
    pub fn min_durable_replica_count(&self) -> u16 {
        match self {
            Self::Cloud => 1,
            Self::RedundantGateway => 2,
        }
    }

    /// Canonical wire string for JSON representation.
    pub fn as_wire_str(&self) -> &'static str {
        match self {
            Self::Cloud => "cloud",
            Self::RedundantGateway => "redundant_gateway",
        }
    }

    /// Parse a custody tier from its canonical JSON wire string.
    pub fn from_wire_str(value: &str) -> Result<Self, EdgeSyncError> {
        match value {
            "cloud" => Ok(Self::Cloud),
            "redundant_gateway" => Ok(Self::RedundantGateway),
            other => Err(EdgeSyncError::InvalidCustodyTier {
                raw: other.to_string(),
            }),
        }
    }

    fn to_wire_byte(self) -> u8 {
        match self {
            Self::Cloud => CUSTODY_TIER_CLOUD_BYTE,
            Self::RedundantGateway => CUSTODY_TIER_REDUNDANT_GATEWAY_BYTE,
        }
    }

    fn from_wire_byte(byte: u8) -> Result<Self, EdgeSyncError> {
        match byte {
            CUSTODY_TIER_CLOUD_BYTE => Ok(Self::Cloud),
            CUSTODY_TIER_REDUNDANT_GATEWAY_BYTE => Ok(Self::RedundantGateway),
            other => Err(EdgeSyncError::InvalidCustodyTier {
                raw: format!("0x{other:02x}"),
            }),
        }
    }
}

/// Unsigned payload of a durable custody receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustodyReceiptPayload {
    pub protocol_version: u16,
    pub custody_tier: CustodyTier,
    pub authority_id: String,
    pub key_id: String,
    pub stream: StreamIdentity,
    pub contiguous_seq: u64,
    pub durable_replica_count: u16,
    pub issued_at_ms: u64,
}

impl CustodyReceiptPayload {
    /// Validate all fields, including `durable_replica_count >= 2` for
    /// [`CustodyTier::RedundantGateway`].
    pub fn validate(&self) -> Result<(), EdgeSyncError> {
        validate_protocol_version(self.protocol_version)?;
        validate_identifier("authority_id", &self.authority_id)?;
        validate_identifier("key_id", &self.key_id)?;
        self.stream.validate()?;
        let min_required = self.custody_tier.min_durable_replica_count();
        if self.durable_replica_count < min_required {
            return Err(EdgeSyncError::InvalidReplicaCount {
                custody_tier: self.custody_tier,
                durable_replica_count: self.durable_replica_count,
                min_required,
            });
        }
        Ok(())
    }

    /// Produce the deterministic domain-separated little-endian binary encoding
    /// used as the exact input to Ed25519 signing and verification across Rust
    /// and language SDKs.
    pub fn canonical_signing_bytes(&self) -> Result<Vec<u8>, EdgeSyncError> {
        self.validate()?;
        let mut out = Vec::with_capacity(
            EDGE_CUSTODY_RECEIPT_SIGNING_DOMAIN.len()
                + 2
                + 1
                + 4
                + self.authority_id.len()
                + 4
                + self.key_id.len()
                + 4
                + self.stream.tenant.len()
                + 4
                + self.stream.device.len()
                + 4
                + self.stream.stream.len()
                + 8
                + 8
                + 2
                + 8,
        );
        out.extend_from_slice(EDGE_CUSTODY_RECEIPT_SIGNING_DOMAIN);
        write_receipt_payload_fields(&mut out, self)?;
        Ok(out)
    }

    /// Encode this payload into a JSON value.
    pub fn to_json_value(&self) -> Result<Value, EdgeSyncError> {
        self.validate()?;
        let mut obj = Map::new();
        obj.insert(
            "protocol_version".to_string(),
            Value::Number(self.protocol_version.into()),
        );
        obj.insert(
            "custody_tier".to_string(),
            Value::String(self.custody_tier.as_wire_str().to_string()),
        );
        obj.insert(
            "authority_id".to_string(),
            Value::String(self.authority_id.clone()),
        );
        obj.insert("key_id".to_string(), Value::String(self.key_id.clone()));
        obj.insert("stream".to_string(), self.stream.to_json_value()?);
        obj.insert(
            "contiguous_seq".to_string(),
            Value::Number(self.contiguous_seq.into()),
        );
        obj.insert(
            "durable_replica_count".to_string(),
            Value::Number(self.durable_replica_count.into()),
        );
        obj.insert(
            "issued_at_ms".to_string(),
            Value::Number(self.issued_at_ms.into()),
        );
        Ok(Value::Object(obj))
    }

    /// Decode and validate a [`CustodyReceiptPayload`] from a JSON value.
    pub fn from_json_value(value: &Value) -> Result<Self, EdgeSyncError> {
        let obj = value.as_object().ok_or(EdgeSyncError::InvalidJson {
            reason: "custody receipt payload must be a JSON object",
        })?;
        let protocol_version = json_u16(obj, "protocol_version")?;
        validate_protocol_version(protocol_version)?;
        let custody_tier = CustodyTier::from_wire_str(json_str(obj, "custody_tier")?)?;
        let authority_id = json_str(obj, "authority_id")?.to_string();
        let key_id = json_str(obj, "key_id")?.to_string();
        let stream_val = obj
            .get("stream")
            .ok_or(EdgeSyncError::MissingJsonField { field: "stream" })?;
        let stream = StreamIdentity::from_json_value(stream_val)?;
        let contiguous_seq = json_u64(obj, "contiguous_seq")?;
        let durable_replica_count = json_u16(obj, "durable_replica_count")?;
        let issued_at_ms = json_u64(obj, "issued_at_ms")?;
        let payload = Self {
            protocol_version,
            custody_tier,
            authority_id,
            key_id,
            stream,
            contiguous_seq,
            durable_replica_count,
            issued_at_ms,
        };
        payload.validate()?;
        Ok(payload)
    }
}

/// Signed durable custody receipt returned by cloud or an authorized redundant
/// gateway.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustodyReceipt {
    pub payload: CustodyReceiptPayload,
    pub signature: Vec<u8>,
}

impl CustodyReceipt {
    /// Construct and validate a [`CustodyReceipt`].
    pub fn new(payload: CustodyReceiptPayload, signature: Vec<u8>) -> Result<Self, EdgeSyncError> {
        let receipt = Self { payload, signature };
        receipt.validate()?;
        Ok(receipt)
    }

    /// Validate receipt payload and signature bounds.
    pub fn validate(&self) -> Result<(), EdgeSyncError> {
        self.payload.validate()?;
        if self.signature.is_empty() || self.signature.len() > EDGE_SIGNATURE_BYTES_MAX {
            return Err(EdgeSyncError::InvalidSignatureLength {
                size_bytes: self.signature.len(),
                max_bytes: EDGE_SIGNATURE_BYTES_MAX,
            });
        }
        Ok(())
    }

    /// Whether this receipt's custody tier authorizes local journal eviction
    /// under `allow_gateway_custody`.
    pub fn authorizes_eviction(&self, allow_gateway_custody: bool) -> bool {
        self.payload
            .custody_tier
            .authorizes_eviction(allow_gateway_custody)
    }

    /// Encode this receipt into a JSON value (`signature` as lowercase hex).
    pub fn to_json_value(&self) -> Result<Value, EdgeSyncError> {
        self.validate()?;
        let mut obj = Map::new();
        obj.insert("payload".to_string(), self.payload.to_json_value()?);
        obj.insert(
            "signature".to_string(),
            Value::String(hex::encode(&self.signature)),
        );
        Ok(Value::Object(obj))
    }

    /// Decode and validate a [`CustodyReceipt`] from a JSON value.
    pub fn from_json_value(value: &Value) -> Result<Self, EdgeSyncError> {
        let obj = value.as_object().ok_or(EdgeSyncError::InvalidJson {
            reason: "custody receipt must be a JSON object",
        })?;
        let payload_val = obj
            .get("payload")
            .ok_or(EdgeSyncError::MissingJsonField { field: "payload" })?;
        let payload = CustodyReceiptPayload::from_json_value(payload_val)?;
        let sig_hex = json_str(obj, "signature")?;
        if sig_hex.len() > EDGE_SIGNATURE_BYTES_MAX * 2 {
            return Err(EdgeSyncError::InvalidSignatureLength {
                size_bytes: sig_hex.len().div_ceil(2),
                max_bytes: EDGE_SIGNATURE_BYTES_MAX,
            });
        }
        let signature = hex::decode(sig_hex)
            .map_err(|_| EdgeSyncError::InvalidJsonField { field: "signature" })?;
        Self::new(payload, signature)
    }
}

/// Forwarding status of a mesh peer relay envelope.
///
/// Ordinary mesh peers may only forward batches; they never issue custody
/// receipts or authorize local eviction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RelayStatus {
    ForwardedOnly,
}

impl RelayStatus {
    /// Forwarding peers never authorize local eviction.
    pub const fn authorizes_eviction(&self) -> bool {
        false
    }

    /// Canonical wire string for JSON representation.
    pub const fn as_wire_str(&self) -> &'static str {
        match self {
            Self::ForwardedOnly => "forwarded_only",
        }
    }

    /// Parse a relay status from its canonical JSON wire string.
    pub fn from_wire_str(value: &str) -> Result<Self, EdgeSyncError> {
        match value {
            "forwarded_only" => Ok(Self::ForwardedOnly),
            other => Err(EdgeSyncError::InvalidRelayStatus {
                raw: other.to_string(),
            }),
        }
    }
}

/// Envelope used by an ordinary mesh peer to forward a [`SyncBatch`].
///
/// Structurally incapable of carrying a [`CustodyReceipt`] or authorizing
/// eviction on the originating device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayEnvelope {
    pub relay_peer_id: String,
    pub hop_count: u8,
    pub batch: SyncBatch,
    pub status: RelayStatus,
}

impl RelayEnvelope {
    /// Construct and validate a [`RelayEnvelope`].
    pub fn new(
        relay_peer_id: impl Into<String>,
        hop_count: u8,
        batch: SyncBatch,
    ) -> Result<Self, EdgeSyncError> {
        let envelope = Self {
            relay_peer_id: relay_peer_id.into(),
            hop_count,
            batch,
            status: RelayStatus::ForwardedOnly,
        };
        envelope.validate()?;
        Ok(envelope)
    }

    /// Relay envelopes never authorize local eviction.
    pub const fn authorizes_eviction(&self) -> bool {
        self.status.authorizes_eviction()
    }

    /// Validate peer identity and inner [`SyncBatch`].
    pub fn validate(&self) -> Result<(), EdgeSyncError> {
        validate_identifier("relay_peer_id", &self.relay_peer_id)?;
        self.batch.validate()
    }

    /// Encode this relay envelope into a JSON value.
    pub fn to_json_value(&self) -> Result<Value, EdgeSyncError> {
        self.validate()?;
        let mut obj = Map::new();
        obj.insert(
            "relay_peer_id".to_string(),
            Value::String(self.relay_peer_id.clone()),
        );
        obj.insert(
            "hop_count".to_string(),
            Value::Number(self.hop_count.into()),
        );
        obj.insert("batch".to_string(), self.batch.to_json_value()?);
        obj.insert(
            "status".to_string(),
            Value::String(self.status.as_wire_str().to_string()),
        );
        Ok(Value::Object(obj))
    }

    /// Decode and validate a [`RelayEnvelope`] from a JSON value.
    pub fn from_json_value(value: &Value) -> Result<Self, EdgeSyncError> {
        let obj = value.as_object().ok_or(EdgeSyncError::InvalidJson {
            reason: "relay envelope must be a JSON object",
        })?;
        let relay_peer_id = json_str(obj, "relay_peer_id")?.to_string();
        let hop_count = json_u8(obj, "hop_count")?;
        let batch_val = obj
            .get("batch")
            .ok_or(EdgeSyncError::MissingJsonField { field: "batch" })?;
        let batch = SyncBatch::from_json_value(batch_val)?;
        let status = RelayStatus::from_wire_str(json_str(obj, "status")?)?;
        let envelope = Self {
            relay_peer_id,
            hop_count,
            batch,
            status,
        };
        envelope.validate()?;
        Ok(envelope)
    }
}

/// Cloud-side read-only view of one device stream's synchronization progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamStatus {
    pub stream: StreamIdentity,
    pub last_contiguous_seq: u64,
    pub last_contact_ms: u64,
    pub known_gaps: Vec<GapRange>,
    pub read_only: bool,
}

impl StreamStatus {
    /// Validate stream identity and bounded gap ranges.
    pub fn validate(&self) -> Result<(), EdgeSyncError> {
        self.stream.validate()?;
        if self.known_gaps.len() > EDGE_GAPS_MAX {
            return Err(EdgeSyncError::TooManyGaps {
                count: self.known_gaps.len(),
                max_gaps: EDGE_GAPS_MAX,
            });
        }
        for gap in &self.known_gaps {
            gap.validate()?;
        }
        Ok(())
    }

    /// Encode this stream status into a JSON value.
    pub fn to_json_value(&self) -> Result<Value, EdgeSyncError> {
        self.validate()?;
        let mut obj = Map::new();
        obj.insert("stream".to_string(), self.stream.to_json_value()?);
        obj.insert(
            "last_contiguous_seq".to_string(),
            Value::Number(self.last_contiguous_seq.into()),
        );
        obj.insert(
            "last_contact_ms".to_string(),
            Value::Number(self.last_contact_ms.into()),
        );
        let mut gaps = Vec::with_capacity(self.known_gaps.len());
        for gap in &self.known_gaps {
            gaps.push(gap.to_json_value()?);
        }
        obj.insert("known_gaps".to_string(), Value::Array(gaps));
        obj.insert("read_only".to_string(), Value::Bool(self.read_only));
        Ok(Value::Object(obj))
    }

    /// Decode and validate a [`StreamStatus`] from a JSON value.
    pub fn from_json_value(value: &Value) -> Result<Self, EdgeSyncError> {
        let obj = value.as_object().ok_or(EdgeSyncError::InvalidJson {
            reason: "stream status must be a JSON object",
        })?;
        let stream_val = obj
            .get("stream")
            .ok_or(EdgeSyncError::MissingJsonField { field: "stream" })?;
        let stream = StreamIdentity::from_json_value(stream_val)?;
        let last_contiguous_seq = json_u64(obj, "last_contiguous_seq")?;
        let last_contact_ms = json_u64(obj, "last_contact_ms")?;
        let gaps_arr = obj
            .get("known_gaps")
            .ok_or(EdgeSyncError::MissingJsonField {
                field: "known_gaps",
            })?
            .as_array()
            .ok_or(EdgeSyncError::InvalidJsonField {
                field: "known_gaps",
            })?;
        if gaps_arr.len() > EDGE_GAPS_MAX {
            return Err(EdgeSyncError::TooManyGaps {
                count: gaps_arr.len(),
                max_gaps: EDGE_GAPS_MAX,
            });
        }
        let mut known_gaps = Vec::with_capacity(gaps_arr.len());
        for item in gaps_arr {
            known_gaps.push(GapRange::from_json_value(item)?);
        }
        let read_only = json_bool(obj, "read_only")?;
        let status = Self {
            stream,
            last_contiguous_seq,
            last_contact_ms,
            known_gaps,
            read_only,
        };
        status.validate()?;
        Ok(status)
    }
}

/// Encode a [`SyncBatch`] to the compact deterministic binary wire format.
pub fn encode_sync_batch(batch: &SyncBatch) -> Result<Vec<u8>, EdgeSyncError> {
    batch.validate()?;
    let payload_bytes_total: usize = batch
        .records
        .iter()
        .try_fold(0usize, |acc, record| acc.checked_add(record.payload.len()))
        .ok_or(EdgeSyncError::IntegerOverflow { field: "records" })?;
    let records_overhead = batch
        .records
        .len()
        .checked_mul(SAMPLE_RECORD_WIRE_BYTES_MIN)
        .ok_or(EdgeSyncError::IntegerOverflow { field: "records" })?;
    let capacity =
        4 + 2 + stream_wire_len(&batch.stream) + 4 + records_overhead + payload_bytes_total;
    let mut out = Vec::with_capacity(capacity);
    out.extend_from_slice(&SYNC_BATCH_WIRE_MAGIC);
    out.extend_from_slice(&batch.protocol_version.to_le_bytes());
    write_stream_identity(&mut out, &batch.stream)?;
    write_len_u32(&mut out, batch.records.len(), "records")?;
    for record in &batch.records {
        out.extend_from_slice(&record.sequence.to_le_bytes());
        out.extend_from_slice(&record.event_time_ns.to_le_bytes());
        out.extend_from_slice(&record.payload_blake3);
        write_len_u32(&mut out, record.payload.len(), "payload")?;
        out.extend_from_slice(&record.payload);
    }
    Ok(out)
}

/// Decode and validate a [`SyncBatch`] from the compact binary wire format.
///
/// Rejects invalid magic, unsupported protocol versions, oversized lengths,
/// truncated inputs, trailing bytes, non-monotonic sequences, and BLAKE3
/// payload mismatches.
pub fn decode_sync_batch(bytes: &[u8]) -> Result<SyncBatch, EdgeSyncError> {
    let mut cursor = WireCursor::new(bytes);
    cursor.expect_magic(SYNC_BATCH_WIRE_MAGIC)?;
    let protocol_version = cursor.read_u16()?;
    validate_protocol_version(protocol_version)?;
    let stream = cursor.read_stream_identity()?;
    let record_count = cursor.read_len_usize("records")?;
    if record_count == 0 {
        return Err(EdgeSyncError::EmptyBatch);
    }
    if record_count > EDGE_BATCH_RECORDS_MAX {
        return Err(EdgeSyncError::BatchTooLarge {
            count: record_count,
            max_records: EDGE_BATCH_RECORDS_MAX,
        });
    }
    let min_bytes = record_count
        .checked_mul(SAMPLE_RECORD_WIRE_BYTES_MIN)
        .ok_or(EdgeSyncError::TruncatedWireInput)?;
    if min_bytes > cursor.remaining() {
        return Err(EdgeSyncError::TruncatedWireInput);
    }
    let mut records = Vec::with_capacity(record_count);
    for _ in 0..record_count {
        let sequence = cursor.read_u64()?;
        let event_time_ns = cursor.read_i64()?;
        let payload_blake3 = cursor.read_exact::<32>()?;
        let payload = cursor.read_payload_bytes()?;
        records.push(SampleRecord {
            sequence,
            event_time_ns,
            payload,
            payload_blake3,
        });
    }
    cursor.expect_eof()?;
    let batch = SyncBatch {
        protocol_version,
        stream,
        records,
    };
    batch.validate()?;
    Ok(batch)
}

/// Encode a [`CustodyReceipt`] to the compact deterministic binary wire format.
pub fn encode_custody_receipt(receipt: &CustodyReceipt) -> Result<Vec<u8>, EdgeSyncError> {
    receipt.validate()?;
    let mut out = Vec::with_capacity(
        4 + 2
            + 1
            + 4
            + receipt.payload.authority_id.len()
            + 4
            + receipt.payload.key_id.len()
            + stream_wire_len(&receipt.payload.stream)
            + 8
            + 2
            + 8
            + 4
            + receipt.signature.len(),
    );
    out.extend_from_slice(&CUSTODY_RECEIPT_WIRE_MAGIC);
    write_receipt_payload_fields(&mut out, &receipt.payload)?;
    write_len_u32(&mut out, receipt.signature.len(), "signature")?;
    out.extend_from_slice(&receipt.signature);
    Ok(out)
}

/// Decode and validate a [`CustodyReceipt`] from the compact binary wire format.
pub fn decode_custody_receipt(bytes: &[u8]) -> Result<CustodyReceipt, EdgeSyncError> {
    let mut cursor = WireCursor::new(bytes);
    cursor.expect_magic(CUSTODY_RECEIPT_WIRE_MAGIC)?;
    let protocol_version = cursor.read_u16()?;
    validate_protocol_version(protocol_version)?;
    let custody_tier = CustodyTier::from_wire_byte(cursor.read_u8()?)?;
    let authority_id = cursor.read_identifier("authority_id")?;
    let key_id = cursor.read_identifier("key_id")?;
    let stream = cursor.read_stream_identity()?;
    let contiguous_seq = cursor.read_u64()?;
    let durable_replica_count = cursor.read_u16()?;
    let issued_at_ms = cursor.read_u64()?;
    let signature = cursor.read_signature_bytes()?;
    cursor.expect_eof()?;
    let payload = CustodyReceiptPayload {
        protocol_version,
        custody_tier,
        authority_id,
        key_id,
        stream,
        contiguous_seq,
        durable_replica_count,
        issued_at_ms,
    };
    CustodyReceipt::new(payload, signature)
}

/// Encode a [`SyncBatch`] as JSON bytes.
pub fn encode_sync_batch_json(batch: &SyncBatch) -> Result<Vec<u8>, EdgeSyncError> {
    encode_json_value(&batch.to_json_value()?)
}

/// Decode and validate a [`SyncBatch`] from JSON bytes.
pub fn decode_sync_batch_json(bytes: &[u8]) -> Result<SyncBatch, EdgeSyncError> {
    let value = parse_json_slice(bytes)?;
    SyncBatch::from_json_value(&value)
}

/// Encode a [`CustodyReceipt`] as JSON bytes.
pub fn encode_custody_receipt_json(receipt: &CustodyReceipt) -> Result<Vec<u8>, EdgeSyncError> {
    encode_json_value(&receipt.to_json_value()?)
}

/// Decode and validate a [`CustodyReceipt`] from JSON bytes.
pub fn decode_custody_receipt_json(bytes: &[u8]) -> Result<CustodyReceipt, EdgeSyncError> {
    let value = parse_json_slice(bytes)?;
    CustodyReceipt::from_json_value(&value)
}

/// Encode a [`RelayEnvelope`] as JSON bytes.
pub fn encode_relay_envelope_json(envelope: &RelayEnvelope) -> Result<Vec<u8>, EdgeSyncError> {
    encode_json_value(&envelope.to_json_value()?)
}

/// Decode and validate a [`RelayEnvelope`] from JSON bytes.
pub fn decode_relay_envelope_json(bytes: &[u8]) -> Result<RelayEnvelope, EdgeSyncError> {
    let value = parse_json_slice(bytes)?;
    RelayEnvelope::from_json_value(&value)
}

/// Encode a [`StreamStatus`] as JSON bytes.
pub fn encode_stream_status_json(status: &StreamStatus) -> Result<Vec<u8>, EdgeSyncError> {
    encode_json_value(&status.to_json_value()?)
}

/// Decode and validate a [`StreamStatus`] from JSON bytes.
pub fn decode_stream_status_json(bytes: &[u8]) -> Result<StreamStatus, EdgeSyncError> {
    let value = parse_json_slice(bytes)?;
    StreamStatus::from_json_value(&value)
}

fn validate_protocol_version(version: u16) -> Result<(), EdgeSyncError> {
    if version != EDGE_SYNC_PROTOCOL_VERSION {
        return Err(EdgeSyncError::UnsupportedProtocolVersion {
            expected: EDGE_SYNC_PROTOCOL_VERSION,
            actual: version,
        });
    }
    Ok(())
}

fn validate_identifier(field: &'static str, value: &str) -> Result<(), EdgeSyncError> {
    if value.is_empty() {
        return Err(EdgeSyncError::InvalidIdentifier {
            field,
            reason: "must not be empty",
        });
    }
    if value.len() > EDGE_ID_LEN_MAX {
        return Err(EdgeSyncError::InvalidIdentifier {
            field,
            reason: "exceeds max length",
        });
    }
    if value.chars().any(char::is_control) {
        return Err(EdgeSyncError::InvalidIdentifier {
            field,
            reason: "must not contain control characters",
        });
    }
    Ok(())
}

fn stream_wire_len(stream: &StreamIdentity) -> usize {
    4 + stream.tenant.len() + 4 + stream.device.len() + 4 + stream.stream.len() + 8
}

fn write_len_u32(out: &mut Vec<u8>, len: usize, field: &'static str) -> Result<(), EdgeSyncError> {
    let len_u32 = u32::try_from(len).map_err(|_| EdgeSyncError::IntegerOverflow { field })?;
    out.extend_from_slice(&len_u32.to_le_bytes());
    Ok(())
}

fn write_str(out: &mut Vec<u8>, value: &str, field: &'static str) -> Result<(), EdgeSyncError> {
    write_len_u32(out, value.len(), field)?;
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

fn write_stream_identity(out: &mut Vec<u8>, stream: &StreamIdentity) -> Result<(), EdgeSyncError> {
    write_str(out, &stream.tenant, "tenant")?;
    write_str(out, &stream.device, "device")?;
    write_str(out, &stream.stream, "stream")?;
    out.extend_from_slice(&stream.generation.to_le_bytes());
    Ok(())
}

fn write_receipt_payload_fields(
    out: &mut Vec<u8>,
    payload: &CustodyReceiptPayload,
) -> Result<(), EdgeSyncError> {
    out.extend_from_slice(&payload.protocol_version.to_le_bytes());
    out.push(payload.custody_tier.to_wire_byte());
    write_str(out, &payload.authority_id, "authority_id")?;
    write_str(out, &payload.key_id, "key_id")?;
    write_stream_identity(out, &payload.stream)?;
    out.extend_from_slice(&payload.contiguous_seq.to_le_bytes());
    out.extend_from_slice(&payload.durable_replica_count.to_le_bytes());
    out.extend_from_slice(&payload.issued_at_ms.to_le_bytes());
    Ok(())
}

struct WireCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> WireCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.offset
    }

    fn expect_eof(&self) -> Result<(), EdgeSyncError> {
        let remaining_bytes = self.remaining();
        if remaining_bytes != 0 {
            return Err(EdgeSyncError::TrailingWireBytes { remaining_bytes });
        }
        Ok(())
    }

    fn read_exact<const N: usize>(&mut self) -> Result<[u8; N], EdgeSyncError> {
        if self.remaining() < N {
            return Err(EdgeSyncError::TruncatedWireInput);
        }
        let slice = &self.bytes[self.offset..self.offset + N];
        self.offset += N;
        Ok(slice
            .try_into()
            .expect("invariant: checked remaining >= N before slicing"))
    }

    fn expect_magic(&mut self, expected: [u8; 4]) -> Result<(), EdgeSyncError> {
        let actual = self.read_exact::<4>()?;
        if actual != expected {
            return Err(EdgeSyncError::InvalidWireMagic { expected, actual });
        }
        Ok(())
    }

    fn read_u8(&mut self) -> Result<u8, EdgeSyncError> {
        Ok(self.read_exact::<1>()?[0])
    }

    fn read_u16(&mut self) -> Result<u16, EdgeSyncError> {
        Ok(u16::from_le_bytes(self.read_exact::<2>()?))
    }

    fn read_u32(&mut self) -> Result<u32, EdgeSyncError> {
        Ok(u32::from_le_bytes(self.read_exact::<4>()?))
    }

    fn read_u64(&mut self) -> Result<u64, EdgeSyncError> {
        Ok(u64::from_le_bytes(self.read_exact::<8>()?))
    }

    fn read_i64(&mut self) -> Result<i64, EdgeSyncError> {
        Ok(i64::from_le_bytes(self.read_exact::<8>()?))
    }

    fn read_len_usize(&mut self, field: &'static str) -> Result<usize, EdgeSyncError> {
        let len_u32 = self.read_u32()?;
        usize::try_from(len_u32).map_err(|_| EdgeSyncError::IntegerOverflow { field })
    }

    fn read_identifier(&mut self, field: &'static str) -> Result<String, EdgeSyncError> {
        let len = self.read_len_usize(field)?;
        if len == 0 {
            return Err(EdgeSyncError::InvalidIdentifier {
                field,
                reason: "must not be empty",
            });
        }
        if len > EDGE_ID_LEN_MAX {
            return Err(EdgeSyncError::InvalidIdentifier {
                field,
                reason: "exceeds max length",
            });
        }
        if len > self.remaining() {
            return Err(EdgeSyncError::TruncatedWireInput);
        }
        let slice = &self.bytes[self.offset..self.offset + len];
        self.offset += len;
        let text = std::str::from_utf8(slice).map_err(|_| EdgeSyncError::InvalidUtf8 { field })?;
        validate_identifier(field, text)?;
        Ok(text.to_string())
    }

    fn read_stream_identity(&mut self) -> Result<StreamIdentity, EdgeSyncError> {
        let tenant = self.read_identifier("tenant")?;
        let device = self.read_identifier("device")?;
        let stream = self.read_identifier("stream")?;
        let generation = self.read_u64()?;
        StreamIdentity::new(tenant, device, stream, generation)
    }

    fn read_payload_bytes(&mut self) -> Result<Vec<u8>, EdgeSyncError> {
        let len = self.read_len_usize("payload")?;
        if len > EDGE_SAMPLE_PAYLOAD_BYTES_MAX {
            return Err(EdgeSyncError::PayloadTooLarge {
                size_bytes: len,
                max_bytes: EDGE_SAMPLE_PAYLOAD_BYTES_MAX,
            });
        }
        if len > self.remaining() {
            return Err(EdgeSyncError::TruncatedWireInput);
        }
        let slice = &self.bytes[self.offset..self.offset + len];
        self.offset += len;
        Ok(slice.to_vec())
    }

    fn read_signature_bytes(&mut self) -> Result<Vec<u8>, EdgeSyncError> {
        let len = self.read_len_usize("signature")?;
        if len == 0 || len > EDGE_SIGNATURE_BYTES_MAX {
            return Err(EdgeSyncError::InvalidSignatureLength {
                size_bytes: len,
                max_bytes: EDGE_SIGNATURE_BYTES_MAX,
            });
        }
        if len > self.remaining() {
            return Err(EdgeSyncError::TruncatedWireInput);
        }
        let slice = &self.bytes[self.offset..self.offset + len];
        self.offset += len;
        Ok(slice.to_vec())
    }
}

fn encode_json_value(value: &Value) -> Result<Vec<u8>, EdgeSyncError> {
    serde_json::to_vec(value).map_err(|_| EdgeSyncError::InvalidJson {
        reason: "failed to serialize edge sync JSON",
    })
}

fn parse_json_slice(bytes: &[u8]) -> Result<Value, EdgeSyncError> {
    serde_json::from_slice(bytes).map_err(|_| EdgeSyncError::InvalidJson {
        reason: "input is not valid JSON",
    })
}

fn json_str<'a>(
    obj: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a str, EdgeSyncError> {
    obj.get(field)
        .ok_or(EdgeSyncError::MissingJsonField { field })?
        .as_str()
        .ok_or(EdgeSyncError::InvalidJsonField { field })
}

fn json_u64(obj: &Map<String, Value>, field: &'static str) -> Result<u64, EdgeSyncError> {
    let value = obj
        .get(field)
        .ok_or(EdgeSyncError::MissingJsonField { field })?;
    value
        .as_u64()
        .or_else(|| value.as_str().and_then(|raw| raw.parse::<u64>().ok()))
        .ok_or(EdgeSyncError::InvalidJsonField { field })
}

fn json_i64(obj: &Map<String, Value>, field: &'static str) -> Result<i64, EdgeSyncError> {
    let value = obj
        .get(field)
        .ok_or(EdgeSyncError::MissingJsonField { field })?;
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(|raw| raw.parse::<i64>().ok()))
        .ok_or(EdgeSyncError::InvalidJsonField { field })
}

fn json_u16(obj: &Map<String, Value>, field: &'static str) -> Result<u16, EdgeSyncError> {
    let raw = json_u64(obj, field)?;
    u16::try_from(raw).map_err(|_| EdgeSyncError::InvalidJsonField { field })
}

fn json_u8(obj: &Map<String, Value>, field: &'static str) -> Result<u8, EdgeSyncError> {
    let raw = json_u64(obj, field)?;
    u8::try_from(raw).map_err(|_| EdgeSyncError::InvalidJsonField { field })
}

fn json_bool(obj: &Map<String, Value>, field: &'static str) -> Result<bool, EdgeSyncError> {
    obj.get(field)
        .ok_or(EdgeSyncError::MissingJsonField { field })?
        .as_bool()
        .ok_or(EdgeSyncError::InvalidJsonField { field })
}

#[cfg(test)]
mod tests;
