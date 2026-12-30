//! RedWire Express Binary Durable Stream frames (ADR 0090 / issue #2344).
//!
//! Compact little-endian V1 binary codecs for zero-SQL-parser durable stream
//! data-plane operations and continuous credit-based push/prefetch streaming
//! supporting arbitrary typed payloads (raw binary blobs, IEEE-754 f32 vectors,
//! JSON table rows, UTF-8 strings, integers, floats, booleans, null):
//!
//! - [`StreamAppendRequest`] (`MessageKind::StreamAppend`, `0x37`): append
//!   1..=1024 typed records in one WAL group commit without RQL lexing/parsing.
//! - [`StreamFetchRequest`] (`MessageKind::StreamFetch`, `0x38`): fetch a range
//!   of committed records (with optional `WAIT` and `AUTO_COMMIT`) returning
//!   packed binary events + per-partition high-watermarks (LSO).
//! - [`StreamCommitOffsetRequest`] (`MessageKind::StreamCommitOffset`, `0x39`):
//!   monotonic durable consumer-group offset commit with optional atomic credit
//!   refill on `frame.stream_id`.
//! - [`StreamSubscribeRequest`] (`MessageKind::StreamSubscribe`, `0x3A`): open
//!   a persistent continuous push/prefetch subscription over `stream_id` that
//!   delivers compact binary [`StreamEventPushBatch`] batches on
//!   `MessageKind::StreamEventPush` (`0x3B`).

use std::fmt;

/// Negotiated RedWire feature bit advertising Express Binary Durable Streams.
pub const FEATURE_DURABLE_STREAM: u32 = 0x0000_0040;
pub const STREAM_BINARY_VERSION: u8 = 1;
pub const STREAM_BINARY_MAX_BATCH: usize = 1024;
pub const STREAM_BINARY_MAX_FETCH_LIMIT: u32 = 10_000;
pub const STREAM_SUBSCRIBE_MAX_PREFETCH: u32 = 8192;
pub const STREAM_BINARY_MAX_VECTOR_DIMS: usize = 65_536;
pub const STREAM_BINARY_MAX_BLOB_BYTES: usize = 16 * 1024 * 1024;

// Entry presence bitmask for `StreamAppendEntryWire`.
const ENTRY_FLAG_HAS_PARTITION: u8 = 0x01;
const ENTRY_FLAG_HAS_KEY: u8 = 0x02;
const ENTRY_FLAG_HAS_HEADERS: u8 = 0x04;
const ENTRY_FLAG_HAS_DEDUP: u8 = 0x08;
const ENTRY_FLAG_HAS_TIMESTAMP: u8 = 0x10;

// Request option bitmasks for `StreamFetchRequest` / `StreamSubscribeRequest`.
const READ_FLAG_HAS_PARTITION: u8 = 0x01;
const READ_FLAG_HAS_GROUP: u8 = 0x02;
const READ_FLAG_HAS_CONSUMER: u8 = 0x04;
const READ_FLAG_HAS_MAX_BYTES: u8 = 0x08;
const READ_FLAG_HAS_WAIT_MS: u8 = 0x10;
const READ_FLAG_AUTO_COMMIT: u8 = 0x20;

/// Lossless binary wire representation of any durable stream payload.
#[derive(Debug, Clone, PartialEq)]
pub enum BinaryStreamPayload {
    Null,
    Text(String),
    Bytes(Vec<u8>),
    Json(Vec<u8>),
    Vector(Vec<f32>),
    Integer(i64),
    Float(f64),
    Bool(bool),
}

/// Start position selector for binary stream fetch and subscribe requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamStartPosition {
    /// Resume from the consumer group's durable committed offset + 1 (or offset 1 if new).
    GroupCommitted,
    /// Start from offset 1 (oldest retained event).
    Earliest,
    /// Start after the current Last Stable Offset (tail new events only).
    Latest,
    /// Start at an explicit inclusive 1-based offset.
    Offset(u64),
    /// Start at the first event with `timestamp_ms >= ts`.
    TimestampMs(u64),
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamAppendEntryWire {
    pub partition: Option<u32>,
    pub key: Option<String>,
    pub headers: Option<Vec<u8>>,
    pub dedup_key: Option<String>,
    pub timestamp_ms: Option<u64>,
    pub payload: BinaryStreamPayload,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamAppendRequest {
    pub stream: String,
    pub entries: Vec<StreamAppendEntryWire>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamAppendReceiptWire {
    pub partition: u32,
    pub offset: u64,
    pub timestamp_ms: u64,
    pub deduplicated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamFetchRequest {
    pub stream: String,
    pub partition: Option<u32>,
    pub start: StreamStartPosition,
    pub group: Option<String>,
    pub consumer: Option<String>,
    pub limit: u32,
    pub max_bytes: Option<u64>,
    pub wait_ms: Option<u64>,
    pub auto_commit: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BinaryStreamEvent {
    pub partition: u32,
    pub offset: u64,
    pub timestamp_ms: u64,
    pub key: Option<String>,
    pub headers: Option<Vec<u8>>,
    pub payload: BinaryStreamPayload,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamFetchResponse {
    pub events: Vec<BinaryStreamEvent>,
    /// `(partition, last_stable_offset)` high-watermarks observed for the read.
    pub high_watermarks: Vec<(u32, u64)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamCommitOffsetRequest {
    pub stream: String,
    pub group: String,
    pub partition: u32,
    pub offset: u64,
    /// When non-zero and paired with a non-zero `frame.stream_id`, atomically
    /// replenishes this many prefetch credits on the active `StreamSubscribe`.
    pub refill_credits: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamCommitOffsetResponse {
    pub committed_offset: u64,
    pub advanced: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSubscribeRequest {
    pub stream: String,
    pub partition: Option<u32>,
    pub start: StreamStartPosition,
    pub group: Option<String>,
    pub consumer: Option<String>,
    /// `0` = continuous firehose (TCP backpressure only); `1..=8192` = strict
    /// credit-paced push/prefetch replenished via `StreamCommitOffset`.
    pub prefetch_credits: u32,
    pub max_batch: u16,
    pub max_bytes: Option<u64>,
    pub auto_commit: bool,
}

/// Server-pushed batch carried inside `MessageKind::StreamEventPush` (`0x3B`).
#[derive(Debug, Clone, PartialEq)]
pub struct StreamEventPushBatch {
    pub events: Vec<BinaryStreamEvent>,
    pub high_watermarks: Vec<(u32, u64)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamBinaryError {
    UnsupportedVersion(u8),
    InvalidPayloadKind(u8),
    InvalidStartMode(u8),
    EmptyField(&'static str),
    InvalidBatchCount(usize),
    InvalidLimit(u32),
    LengthOverflow(&'static str),
    Truncated(&'static str),
    InvalidUtf8(&'static str),
    TrailingBytes(usize),
}

impl fmt::Display for StreamBinaryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersion(v) => write!(f, "unsupported binary stream version {v}"),
            Self::InvalidPayloadKind(k) => write!(f, "invalid binary stream payload kind {k}"),
            Self::InvalidStartMode(m) => write!(f, "invalid binary stream start mode {m}"),
            Self::EmptyField(field) => write!(f, "{field} cannot be empty"),
            Self::InvalidBatchCount(n) => {
                write!(
                    f,
                    "batch count {n} must be in 1..={STREAM_BINARY_MAX_BATCH}"
                )
            }
            Self::InvalidLimit(n) => {
                write!(
                    f,
                    "fetch limit {n} must be in 1..={STREAM_BINARY_MAX_FETCH_LIMIT}"
                )
            }
            Self::LengthOverflow(field) => write!(f, "{field} exceeds wire length limit"),
            Self::Truncated(field) => write!(f, "truncated {field}"),
            Self::InvalidUtf8(field) => write!(f, "{field} must be valid UTF-8"),
            Self::TrailingBytes(n) => write!(f, "{n} trailing bytes in binary stream payload"),
        }
    }
}

impl std::error::Error for StreamBinaryError {}

pub fn encode_stream_append(req: &StreamAppendRequest) -> Result<Vec<u8>, StreamBinaryError> {
    if req.stream.trim().is_empty() {
        return Err(StreamBinaryError::EmptyField("stream"));
    }
    if req.entries.is_empty() || req.entries.len() > STREAM_BINARY_MAX_BATCH {
        return Err(StreamBinaryError::InvalidBatchCount(req.entries.len()));
    }
    let slen =
        u16::try_from(req.stream.len()).map_err(|_| StreamBinaryError::LengthOverflow("stream"))?;
    let count = req.entries.len() as u16;
    let mut out = Vec::with_capacity(8 + req.stream.len() + req.entries.len() * 32);
    out.push(STREAM_BINARY_VERSION);
    out.push(0); // reserved flags
    out.extend_from_slice(&slen.to_le_bytes());
    out.extend_from_slice(req.stream.as_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    for entry in &req.entries {
        let mut flags = 0u8;
        if entry.partition.is_some() {
            flags |= ENTRY_FLAG_HAS_PARTITION;
        }
        if entry.key.is_some() {
            flags |= ENTRY_FLAG_HAS_KEY;
        }
        if entry.headers.is_some() {
            flags |= ENTRY_FLAG_HAS_HEADERS;
        }
        if entry.dedup_key.is_some() {
            flags |= ENTRY_FLAG_HAS_DEDUP;
        }
        if entry.timestamp_ms.is_some() {
            flags |= ENTRY_FLAG_HAS_TIMESTAMP;
        }
        out.push(flags);
        if let Some(p) = entry.partition {
            out.extend_from_slice(&p.to_le_bytes());
        }
        if let Some(key) = &entry.key {
            write_str_u16(key, "key", &mut out)?;
        }
        if let Some(headers) = &entry.headers {
            write_bytes_u32(headers, "headers", &mut out)?;
        }
        if let Some(dedup) = &entry.dedup_key {
            write_str_u16(dedup, "dedup_key", &mut out)?;
        }
        if let Some(ts) = entry.timestamp_ms {
            out.extend_from_slice(&ts.to_le_bytes());
        }
        encode_payload(&entry.payload, &mut out)?;
    }
    Ok(out)
}

pub fn decode_stream_append(bytes: &[u8]) -> Result<StreamAppendRequest, StreamBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != STREAM_BINARY_VERSION {
        return Err(StreamBinaryError::UnsupportedVersion(version));
    }
    let _flags = read_u8(bytes, &mut pos, "flags")?;
    let stream = read_nonempty_str_u16(bytes, &mut pos, "stream")?;
    let count = read_u16(bytes, &mut pos, "count")? as usize;
    if count == 0 || count > STREAM_BINARY_MAX_BATCH {
        return Err(StreamBinaryError::InvalidBatchCount(count));
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let eflags = read_u8(bytes, &mut pos, "entry_flags")?;
        let partition = if (eflags & ENTRY_FLAG_HAS_PARTITION) != 0 {
            Some(read_u32(bytes, &mut pos, "partition")?)
        } else {
            None
        };
        let key = if (eflags & ENTRY_FLAG_HAS_KEY) != 0 {
            Some(read_str_u16(bytes, &mut pos, "key")?)
        } else {
            None
        };
        let headers = if (eflags & ENTRY_FLAG_HAS_HEADERS) != 0 {
            Some(read_bytes_u32(bytes, &mut pos, "headers")?)
        } else {
            None
        };
        let dedup_key = if (eflags & ENTRY_FLAG_HAS_DEDUP) != 0 {
            Some(read_str_u16(bytes, &mut pos, "dedup_key")?)
        } else {
            None
        };
        let timestamp_ms = if (eflags & ENTRY_FLAG_HAS_TIMESTAMP) != 0 {
            Some(read_u64(bytes, &mut pos, "timestamp_ms")?)
        } else {
            None
        };
        let payload = decode_payload(bytes, &mut pos)?;
        entries.push(StreamAppendEntryWire {
            partition,
            key,
            headers,
            dedup_key,
            timestamp_ms,
            payload,
        });
    }
    ensure_eof(bytes, pos)?;
    Ok(StreamAppendRequest { stream, entries })
}

pub fn encode_stream_append_ok(
    receipts: &[StreamAppendReceiptWire],
) -> Result<Vec<u8>, StreamBinaryError> {
    let count =
        u16::try_from(receipts.len()).map_err(|_| StreamBinaryError::LengthOverflow("receipts"))?;
    let mut out = Vec::with_capacity(3 + receipts.len() * 21);
    out.push(STREAM_BINARY_VERSION);
    out.extend_from_slice(&count.to_le_bytes());
    for r in receipts {
        out.extend_from_slice(&r.partition.to_le_bytes());
        out.extend_from_slice(&r.offset.to_le_bytes());
        out.extend_from_slice(&r.timestamp_ms.to_le_bytes());
        out.push(u8::from(r.deduplicated));
    }
    Ok(out)
}

pub fn decode_stream_append_ok(
    bytes: &[u8],
) -> Result<Vec<StreamAppendReceiptWire>, StreamBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != STREAM_BINARY_VERSION {
        return Err(StreamBinaryError::UnsupportedVersion(version));
    }
    let count = read_u16(bytes, &mut pos, "count")? as usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let partition = read_u32(bytes, &mut pos, "partition")?;
        let offset = read_u64(bytes, &mut pos, "offset")?;
        let timestamp_ms = read_u64(bytes, &mut pos, "timestamp_ms")?;
        let deduplicated = read_u8(bytes, &mut pos, "deduplicated")? != 0;
        out.push(StreamAppendReceiptWire {
            partition,
            offset,
            timestamp_ms,
            deduplicated,
        });
    }
    ensure_eof(bytes, pos)?;
    Ok(out)
}

pub fn encode_stream_fetch(req: &StreamFetchRequest) -> Result<Vec<u8>, StreamBinaryError> {
    if req.stream.trim().is_empty() {
        return Err(StreamBinaryError::EmptyField("stream"));
    }
    if req.limit == 0 || req.limit > STREAM_BINARY_MAX_FETCH_LIMIT {
        return Err(StreamBinaryError::InvalidLimit(req.limit));
    }
    let mut flags = 0u8;
    if req.partition.is_some() {
        flags |= READ_FLAG_HAS_PARTITION;
    }
    if req.group.is_some() {
        flags |= READ_FLAG_HAS_GROUP;
    }
    if req.consumer.is_some() {
        flags |= READ_FLAG_HAS_CONSUMER;
    }
    if req.max_bytes.is_some() {
        flags |= READ_FLAG_HAS_MAX_BYTES;
    }
    if req.wait_ms.is_some() {
        flags |= READ_FLAG_HAS_WAIT_MS;
    }
    if req.auto_commit {
        flags |= READ_FLAG_AUTO_COMMIT;
    }

    let mut out = Vec::with_capacity(32 + req.stream.len());
    out.push(STREAM_BINARY_VERSION);
    out.push(flags);
    write_str_u16(&req.stream, "stream", &mut out)?;
    encode_start_position(req.start, &mut out);
    out.extend_from_slice(&req.limit.to_le_bytes());
    if let Some(p) = req.partition {
        out.extend_from_slice(&p.to_le_bytes());
    }
    if let Some(group) = &req.group {
        write_str_u16(group, "group", &mut out)?;
    }
    if let Some(consumer) = &req.consumer {
        write_str_u16(consumer, "consumer", &mut out)?;
    }
    if let Some(max_bytes) = req.max_bytes {
        out.extend_from_slice(&max_bytes.to_le_bytes());
    }
    if let Some(wait_ms) = req.wait_ms {
        out.extend_from_slice(&wait_ms.to_le_bytes());
    }
    Ok(out)
}

pub fn decode_stream_fetch(bytes: &[u8]) -> Result<StreamFetchRequest, StreamBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != STREAM_BINARY_VERSION {
        return Err(StreamBinaryError::UnsupportedVersion(version));
    }
    let flags = read_u8(bytes, &mut pos, "flags")?;
    let stream = read_nonempty_str_u16(bytes, &mut pos, "stream")?;
    let start = decode_start_position(bytes, &mut pos)?;
    let limit = read_u32(bytes, &mut pos, "limit")?;
    if limit == 0 || limit > STREAM_BINARY_MAX_FETCH_LIMIT {
        return Err(StreamBinaryError::InvalidLimit(limit));
    }
    let partition = if (flags & READ_FLAG_HAS_PARTITION) != 0 {
        Some(read_u32(bytes, &mut pos, "partition")?)
    } else {
        None
    };
    let group = if (flags & READ_FLAG_HAS_GROUP) != 0 {
        Some(read_nonempty_str_u16(bytes, &mut pos, "group")?)
    } else {
        None
    };
    let consumer = if (flags & READ_FLAG_HAS_CONSUMER) != 0 {
        Some(read_nonempty_str_u16(bytes, &mut pos, "consumer")?)
    } else {
        None
    };
    let max_bytes = if (flags & READ_FLAG_HAS_MAX_BYTES) != 0 {
        Some(read_u64(bytes, &mut pos, "max_bytes")?)
    } else {
        None
    };
    let wait_ms = if (flags & READ_FLAG_HAS_WAIT_MS) != 0 {
        Some(read_u64(bytes, &mut pos, "wait_ms")?)
    } else {
        None
    };
    ensure_eof(bytes, pos)?;
    Ok(StreamFetchRequest {
        stream,
        partition,
        start,
        group,
        consumer,
        limit,
        max_bytes,
        wait_ms,
        auto_commit: (flags & READ_FLAG_AUTO_COMMIT) != 0,
    })
}

pub fn encode_stream_fetch_response(
    resp: &StreamFetchResponse,
) -> Result<Vec<u8>, StreamBinaryError> {
    encode_events_and_watermarks(&resp.events, &resp.high_watermarks)
}

pub fn decode_stream_fetch_response(
    bytes: &[u8],
) -> Result<StreamFetchResponse, StreamBinaryError> {
    let (events, high_watermarks) = decode_events_and_watermarks(bytes)?;
    Ok(StreamFetchResponse {
        events,
        high_watermarks,
    })
}

pub fn encode_stream_event_push_batch(
    batch: &StreamEventPushBatch,
) -> Result<Vec<u8>, StreamBinaryError> {
    encode_events_and_watermarks(&batch.events, &batch.high_watermarks)
}

pub fn decode_stream_event_push_batch(
    bytes: &[u8],
) -> Result<StreamEventPushBatch, StreamBinaryError> {
    let (events, high_watermarks) = decode_events_and_watermarks(bytes)?;
    Ok(StreamEventPushBatch {
        events,
        high_watermarks,
    })
}

pub fn encode_stream_commit_offset(
    req: &StreamCommitOffsetRequest,
) -> Result<Vec<u8>, StreamBinaryError> {
    if req.stream.trim().is_empty() {
        return Err(StreamBinaryError::EmptyField("stream"));
    }
    if req.group.trim().is_empty() {
        return Err(StreamBinaryError::EmptyField("group"));
    }
    let mut out = Vec::with_capacity(22 + req.stream.len() + req.group.len());
    out.push(STREAM_BINARY_VERSION);
    out.push(0); // reserved flags
    write_str_u16(&req.stream, "stream", &mut out)?;
    write_str_u16(&req.group, "group", &mut out)?;
    out.extend_from_slice(&req.partition.to_le_bytes());
    out.extend_from_slice(&req.offset.to_le_bytes());
    out.extend_from_slice(&req.refill_credits.to_le_bytes());
    Ok(out)
}

pub fn decode_stream_commit_offset(
    bytes: &[u8],
) -> Result<StreamCommitOffsetRequest, StreamBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != STREAM_BINARY_VERSION {
        return Err(StreamBinaryError::UnsupportedVersion(version));
    }
    let _flags = read_u8(bytes, &mut pos, "flags")?;
    let stream = read_nonempty_str_u16(bytes, &mut pos, "stream")?;
    let group = read_nonempty_str_u16(bytes, &mut pos, "group")?;
    let partition = read_u32(bytes, &mut pos, "partition")?;
    let offset = read_u64(bytes, &mut pos, "offset")?;
    let refill_credits = read_u32(bytes, &mut pos, "refill_credits")?;
    ensure_eof(bytes, pos)?;
    Ok(StreamCommitOffsetRequest {
        stream,
        group,
        partition,
        offset,
        refill_credits,
    })
}

pub fn encode_stream_commit_offset_ok(resp: StreamCommitOffsetResponse) -> Vec<u8> {
    let mut out = Vec::with_capacity(10);
    out.push(STREAM_BINARY_VERSION);
    out.extend_from_slice(&resp.committed_offset.to_le_bytes());
    out.push(u8::from(resp.advanced));
    out
}

pub fn decode_stream_commit_offset_ok(
    bytes: &[u8],
) -> Result<StreamCommitOffsetResponse, StreamBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != STREAM_BINARY_VERSION {
        return Err(StreamBinaryError::UnsupportedVersion(version));
    }
    let committed_offset = read_u64(bytes, &mut pos, "committed_offset")?;
    let advanced = read_u8(bytes, &mut pos, "advanced")? != 0;
    ensure_eof(bytes, pos)?;
    Ok(StreamCommitOffsetResponse {
        committed_offset,
        advanced,
    })
}

pub fn encode_stream_subscribe(req: &StreamSubscribeRequest) -> Result<Vec<u8>, StreamBinaryError> {
    if req.stream.trim().is_empty() {
        return Err(StreamBinaryError::EmptyField("stream"));
    }
    let mut flags = 0u8;
    if req.partition.is_some() {
        flags |= READ_FLAG_HAS_PARTITION;
    }
    if req.group.is_some() {
        flags |= READ_FLAG_HAS_GROUP;
    }
    if req.consumer.is_some() {
        flags |= READ_FLAG_HAS_CONSUMER;
    }
    if req.max_bytes.is_some() {
        flags |= READ_FLAG_HAS_MAX_BYTES;
    }
    if req.auto_commit {
        flags |= READ_FLAG_AUTO_COMMIT;
    }
    let prefetch = req.prefetch_credits.min(STREAM_SUBSCRIBE_MAX_PREFETCH);
    let max_batch = req.max_batch.clamp(1, STREAM_BINARY_MAX_BATCH as u16);

    let mut out = Vec::with_capacity(32 + req.stream.len());
    out.push(STREAM_BINARY_VERSION);
    out.push(flags);
    write_str_u16(&req.stream, "stream", &mut out)?;
    encode_start_position(req.start, &mut out);
    out.extend_from_slice(&prefetch.to_le_bytes());
    out.extend_from_slice(&max_batch.to_le_bytes());
    if let Some(p) = req.partition {
        out.extend_from_slice(&p.to_le_bytes());
    }
    if let Some(group) = &req.group {
        write_str_u16(group, "group", &mut out)?;
    }
    if let Some(consumer) = &req.consumer {
        write_str_u16(consumer, "consumer", &mut out)?;
    }
    if let Some(max_bytes) = req.max_bytes {
        out.extend_from_slice(&max_bytes.to_le_bytes());
    }
    Ok(out)
}

pub fn decode_stream_subscribe(bytes: &[u8]) -> Result<StreamSubscribeRequest, StreamBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != STREAM_BINARY_VERSION {
        return Err(StreamBinaryError::UnsupportedVersion(version));
    }
    let flags = read_u8(bytes, &mut pos, "flags")?;
    let stream = read_nonempty_str_u16(bytes, &mut pos, "stream")?;
    let start = decode_start_position(bytes, &mut pos)?;
    let prefetch_credits =
        read_u32(bytes, &mut pos, "prefetch_credits")?.min(STREAM_SUBSCRIBE_MAX_PREFETCH);
    let max_batch =
        read_u16(bytes, &mut pos, "max_batch")?.clamp(1, STREAM_BINARY_MAX_BATCH as u16);
    let partition = if (flags & READ_FLAG_HAS_PARTITION) != 0 {
        Some(read_u32(bytes, &mut pos, "partition")?)
    } else {
        None
    };
    let group = if (flags & READ_FLAG_HAS_GROUP) != 0 {
        Some(read_nonempty_str_u16(bytes, &mut pos, "group")?)
    } else {
        None
    };
    let consumer = if (flags & READ_FLAG_HAS_CONSUMER) != 0 {
        Some(read_nonempty_str_u16(bytes, &mut pos, "consumer")?)
    } else {
        None
    };
    let max_bytes = if (flags & READ_FLAG_HAS_MAX_BYTES) != 0 {
        Some(read_u64(bytes, &mut pos, "max_bytes")?)
    } else {
        None
    };
    ensure_eof(bytes, pos)?;
    Ok(StreamSubscribeRequest {
        stream,
        partition,
        start,
        group,
        consumer,
        prefetch_credits,
        max_batch,
        max_bytes,
        auto_commit: (flags & READ_FLAG_AUTO_COMMIT) != 0,
    })
}

fn encode_events_and_watermarks(
    events: &[BinaryStreamEvent],
    high_watermarks: &[(u32, u64)],
) -> Result<Vec<u8>, StreamBinaryError> {
    let ev_count =
        u32::try_from(events.len()).map_err(|_| StreamBinaryError::LengthOverflow("events"))?;
    let hw_count = u16::try_from(high_watermarks.len())
        .map_err(|_| StreamBinaryError::LengthOverflow("high_watermarks"))?;
    let mut out = Vec::with_capacity(7 + events.len() * 32 + high_watermarks.len() * 12);
    out.push(STREAM_BINARY_VERSION);
    out.extend_from_slice(&ev_count.to_le_bytes());
    for ev in events {
        let mut eflags = 0u8;
        if ev.key.is_some() {
            eflags |= ENTRY_FLAG_HAS_KEY;
        }
        if ev.headers.is_some() {
            eflags |= ENTRY_FLAG_HAS_HEADERS;
        }
        out.push(eflags);
        out.extend_from_slice(&ev.partition.to_le_bytes());
        out.extend_from_slice(&ev.offset.to_le_bytes());
        out.extend_from_slice(&ev.timestamp_ms.to_le_bytes());
        if let Some(key) = &ev.key {
            write_str_u16(key, "key", &mut out)?;
        }
        if let Some(headers) = &ev.headers {
            write_bytes_u32(headers, "headers", &mut out)?;
        }
        encode_payload(&ev.payload, &mut out)?;
    }
    out.extend_from_slice(&hw_count.to_le_bytes());
    for &(partition, lso) in high_watermarks {
        out.extend_from_slice(&partition.to_le_bytes());
        out.extend_from_slice(&lso.to_le_bytes());
    }
    Ok(out)
}

fn decode_events_and_watermarks(
    bytes: &[u8],
) -> Result<(Vec<BinaryStreamEvent>, Vec<(u32, u64)>), StreamBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != STREAM_BINARY_VERSION {
        return Err(StreamBinaryError::UnsupportedVersion(version));
    }
    let ev_count = read_u32(bytes, &mut pos, "event_count")? as usize;
    if ev_count > STREAM_BINARY_MAX_FETCH_LIMIT as usize {
        return Err(StreamBinaryError::InvalidLimit(ev_count as u32));
    }
    let mut events = Vec::with_capacity(ev_count);
    for _ in 0..ev_count {
        let eflags = read_u8(bytes, &mut pos, "event_flags")?;
        let partition = read_u32(bytes, &mut pos, "partition")?;
        let offset = read_u64(bytes, &mut pos, "offset")?;
        let timestamp_ms = read_u64(bytes, &mut pos, "timestamp_ms")?;
        let key = if (eflags & ENTRY_FLAG_HAS_KEY) != 0 {
            Some(read_str_u16(bytes, &mut pos, "key")?)
        } else {
            None
        };
        let headers = if (eflags & ENTRY_FLAG_HAS_HEADERS) != 0 {
            Some(read_bytes_u32(bytes, &mut pos, "headers")?)
        } else {
            None
        };
        let payload = decode_payload(bytes, &mut pos)?;
        events.push(BinaryStreamEvent {
            partition,
            offset,
            timestamp_ms,
            key,
            headers,
            payload,
        });
    }
    let hw_count = read_u16(bytes, &mut pos, "high_watermark_count")? as usize;
    let mut high_watermarks = Vec::with_capacity(hw_count);
    for _ in 0..hw_count {
        let partition = read_u32(bytes, &mut pos, "hw_partition")?;
        let lso = read_u64(bytes, &mut pos, "hw_lso")?;
        high_watermarks.push((partition, lso));
    }
    ensure_eof(bytes, pos)?;
    Ok((events, high_watermarks))
}

fn encode_start_position(start: StreamStartPosition, out: &mut Vec<u8>) {
    match start {
        StreamStartPosition::GroupCommitted => out.push(0),
        StreamStartPosition::Earliest => out.push(1),
        StreamStartPosition::Latest => out.push(2),
        StreamStartPosition::Offset(off) => {
            out.push(3);
            out.extend_from_slice(&off.to_le_bytes());
        }
        StreamStartPosition::TimestampMs(ts) => {
            out.push(4);
            out.extend_from_slice(&ts.to_le_bytes());
        }
    }
}

fn decode_start_position(
    bytes: &[u8],
    pos: &mut usize,
) -> Result<StreamStartPosition, StreamBinaryError> {
    match read_u8(bytes, pos, "start_mode")? {
        0 => Ok(StreamStartPosition::GroupCommitted),
        1 => Ok(StreamStartPosition::Earliest),
        2 => Ok(StreamStartPosition::Latest),
        3 => Ok(StreamStartPosition::Offset(read_u64(
            bytes,
            pos,
            "start_offset",
        )?)),
        4 => Ok(StreamStartPosition::TimestampMs(read_u64(
            bytes,
            pos,
            "start_timestamp_ms",
        )?)),
        other => Err(StreamBinaryError::InvalidStartMode(other)),
    }
}

fn encode_payload(
    payload: &BinaryStreamPayload,
    out: &mut Vec<u8>,
) -> Result<(), StreamBinaryError> {
    match payload {
        BinaryStreamPayload::Null => out.push(0),
        BinaryStreamPayload::Text(s) => {
            out.push(1);
            write_bytes_u32(s.as_bytes(), "text_payload", out)?;
        }
        BinaryStreamPayload::Bytes(b) => {
            out.push(2);
            write_bytes_u32(b, "bytes_payload", out)?;
        }
        BinaryStreamPayload::Json(b) => {
            out.push(3);
            write_bytes_u32(b, "json_payload", out)?;
        }
        BinaryStreamPayload::Vector(vec) => {
            if vec.len() > STREAM_BINARY_MAX_VECTOR_DIMS {
                return Err(StreamBinaryError::LengthOverflow("vector_payload"));
            }
            out.push(4);
            let dims = vec.len() as u32;
            out.extend_from_slice(&dims.to_le_bytes());
            for &v in vec {
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
        BinaryStreamPayload::Integer(i) => {
            out.push(5);
            out.extend_from_slice(&i.to_le_bytes());
        }
        BinaryStreamPayload::Float(f) => {
            out.push(6);
            out.extend_from_slice(&f.to_bits().to_le_bytes());
        }
        BinaryStreamPayload::Bool(b) => {
            out.push(7);
            out.push(u8::from(*b));
        }
    }
    Ok(())
}

fn decode_payload(bytes: &[u8], pos: &mut usize) -> Result<BinaryStreamPayload, StreamBinaryError> {
    match read_u8(bytes, pos, "payload_kind")? {
        0 => Ok(BinaryStreamPayload::Null),
        1 => {
            let raw = read_bytes_u32(bytes, pos, "text_payload")?;
            let text = String::from_utf8(raw)
                .map_err(|_| StreamBinaryError::InvalidUtf8("text_payload"))?;
            Ok(BinaryStreamPayload::Text(text))
        }
        2 => Ok(BinaryStreamPayload::Bytes(read_bytes_u32(
            bytes,
            pos,
            "bytes_payload",
        )?)),
        3 => Ok(BinaryStreamPayload::Json(read_bytes_u32(
            bytes,
            pos,
            "json_payload",
        )?)),
        4 => {
            let dims = read_u32(bytes, pos, "vector_dims")? as usize;
            if dims > STREAM_BINARY_MAX_VECTOR_DIMS {
                return Err(StreamBinaryError::LengthOverflow("vector_dims"));
            }
            let byte_len = dims
                .checked_mul(4)
                .ok_or(StreamBinaryError::LengthOverflow("vector_dims"))?;
            let slice = read_slice(bytes, pos, byte_len, "vector_payload")?;
            let mut vec = Vec::with_capacity(dims);
            for chunk in slice.chunks_exact(4) {
                vec.push(f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]));
            }
            Ok(BinaryStreamPayload::Vector(vec))
        }
        5 => {
            let raw = read_slice(bytes, pos, 8, "int_payload")?;
            Ok(BinaryStreamPayload::Integer(i64::from_le_bytes([
                raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
            ])))
        }
        6 => {
            let bits = read_u64(bytes, pos, "float_payload")?;
            Ok(BinaryStreamPayload::Float(f64::from_bits(bits)))
        }
        7 => Ok(BinaryStreamPayload::Bool(
            read_u8(bytes, pos, "bool_payload")? != 0,
        )),
        other => Err(StreamBinaryError::InvalidPayloadKind(other)),
    }
}

fn write_str_u16(s: &str, field: &'static str, out: &mut Vec<u8>) -> Result<(), StreamBinaryError> {
    let len = u16::try_from(s.len()).map_err(|_| StreamBinaryError::LengthOverflow(field))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn write_bytes_u32(
    data: &[u8],
    field: &'static str,
    out: &mut Vec<u8>,
) -> Result<(), StreamBinaryError> {
    if data.len() > STREAM_BINARY_MAX_BLOB_BYTES {
        return Err(StreamBinaryError::LengthOverflow(field));
    }
    let len = u32::try_from(data.len()).map_err(|_| StreamBinaryError::LengthOverflow(field))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(data);
    Ok(())
}

fn read_slice<'a>(
    bytes: &'a [u8],
    pos: &mut usize,
    len: usize,
    field: &'static str,
) -> Result<&'a [u8], StreamBinaryError> {
    let end = pos
        .checked_add(len)
        .ok_or(StreamBinaryError::LengthOverflow(field))?;
    let slice = bytes
        .get(*pos..end)
        .ok_or(StreamBinaryError::Truncated(field))?;
    *pos = end;
    Ok(slice)
}

fn read_u8(bytes: &[u8], pos: &mut usize, field: &'static str) -> Result<u8, StreamBinaryError> {
    Ok(read_slice(bytes, pos, 1, field)?[0])
}

fn read_u16(bytes: &[u8], pos: &mut usize, field: &'static str) -> Result<u16, StreamBinaryError> {
    let s = read_slice(bytes, pos, 2, field)?;
    Ok(u16::from_le_bytes([s[0], s[1]]))
}

fn read_u32(bytes: &[u8], pos: &mut usize, field: &'static str) -> Result<u32, StreamBinaryError> {
    let s = read_slice(bytes, pos, 4, field)?;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_u64(bytes: &[u8], pos: &mut usize, field: &'static str) -> Result<u64, StreamBinaryError> {
    let s = read_slice(bytes, pos, 8, field)?;
    Ok(u64::from_le_bytes([
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ]))
}

fn read_str_u16(
    bytes: &[u8],
    pos: &mut usize,
    field: &'static str,
) -> Result<String, StreamBinaryError> {
    let len = read_u16(bytes, pos, field)? as usize;
    let slice = read_slice(bytes, pos, len, field)?;
    std::str::from_utf8(slice)
        .map(str::to_owned)
        .map_err(|_| StreamBinaryError::InvalidUtf8(field))
}

fn read_nonempty_str_u16(
    bytes: &[u8],
    pos: &mut usize,
    field: &'static str,
) -> Result<String, StreamBinaryError> {
    let s = read_str_u16(bytes, pos, field)?;
    if s.trim().is_empty() {
        return Err(StreamBinaryError::EmptyField(field));
    }
    Ok(s)
}

fn read_bytes_u32(
    bytes: &[u8],
    pos: &mut usize,
    field: &'static str,
) -> Result<Vec<u8>, StreamBinaryError> {
    let len = read_u32(bytes, pos, field)? as usize;
    if len > STREAM_BINARY_MAX_BLOB_BYTES {
        return Err(StreamBinaryError::LengthOverflow(field));
    }
    Ok(read_slice(bytes, pos, len, field)?.to_vec())
}

fn ensure_eof(bytes: &[u8], pos: usize) -> Result<(), StreamBinaryError> {
    if pos != bytes.len() {
        return Err(StreamBinaryError::TrailingBytes(bytes.len() - pos));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_append_all_payload_kinds() {
        let req = StreamAppendRequest {
            stream: "multi_modal_stream".to_string(),
            entries: vec![
                StreamAppendEntryWire {
                    partition: Some(0),
                    key: Some("vec-1".to_string()),
                    headers: Some(br#"{"model":"bge"}"#.to_vec()),
                    dedup_key: Some("dedup-1".to_string()),
                    timestamp_ms: Some(1_700_000_000_000),
                    payload: BinaryStreamPayload::Vector(vec![0.1, -0.25, 3.5]),
                },
                StreamAppendEntryWire {
                    partition: None,
                    key: Some("blob-1".to_string()),
                    headers: None,
                    dedup_key: None,
                    timestamp_ms: None,
                    payload: BinaryStreamPayload::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]),
                },
                StreamAppendEntryWire {
                    partition: Some(2),
                    key: None,
                    headers: None,
                    dedup_key: None,
                    timestamp_ms: None,
                    payload: BinaryStreamPayload::Json(br#"{"order_id":42}"#.to_vec()),
                },
                StreamAppendEntryWire {
                    partition: None,
                    key: None,
                    headers: None,
                    dedup_key: None,
                    timestamp_ms: None,
                    payload: BinaryStreamPayload::Text("hello".to_string()),
                },
                StreamAppendEntryWire {
                    partition: None,
                    key: None,
                    headers: None,
                    dedup_key: None,
                    timestamp_ms: None,
                    payload: BinaryStreamPayload::Integer(-99),
                },
                StreamAppendEntryWire {
                    partition: None,
                    key: None,
                    headers: None,
                    dedup_key: None,
                    timestamp_ms: None,
                    payload: BinaryStreamPayload::Float(2.5),
                },
                StreamAppendEntryWire {
                    partition: None,
                    key: None,
                    headers: None,
                    dedup_key: None,
                    timestamp_ms: None,
                    payload: BinaryStreamPayload::Bool(true),
                },
                StreamAppendEntryWire {
                    partition: None,
                    key: None,
                    headers: None,
                    dedup_key: None,
                    timestamp_ms: None,
                    payload: BinaryStreamPayload::Null,
                },
            ],
        };
        let encoded = encode_stream_append(&req).expect("encode append");
        let decoded = decode_stream_append(&encoded).expect("decode append");
        assert_eq!(decoded, req);

        let receipts = vec![
            StreamAppendReceiptWire {
                partition: 0,
                offset: 1,
                timestamp_ms: 1_700_000_000_000,
                deduplicated: false,
            },
            StreamAppendReceiptWire {
                partition: 1,
                offset: 1,
                timestamp_ms: 1_700_000_000_001,
                deduplicated: true,
            },
        ];
        let enc_ok = encode_stream_append_ok(&receipts).expect("encode ok");
        assert_eq!(
            decode_stream_append_ok(&enc_ok).expect("decode ok"),
            receipts
        );
    }

    #[test]
    fn round_trips_fetch_commit_and_subscribe() {
        let fetch = StreamFetchRequest {
            stream: "orders".to_string(),
            partition: Some(1),
            start: StreamStartPosition::Offset(42),
            group: Some("billing".to_string()),
            consumer: Some("worker-1".to_string()),
            limit: 128,
            max_bytes: Some(65_536),
            wait_ms: Some(5_000),
            auto_commit: true,
        };
        let enc_fetch = encode_stream_fetch(&fetch).expect("encode fetch");
        assert_eq!(
            decode_stream_fetch(&enc_fetch).expect("decode fetch"),
            fetch
        );

        let resp = StreamFetchResponse {
            events: vec![BinaryStreamEvent {
                partition: 1,
                offset: 42,
                timestamp_ms: 1_700_000_000_042,
                key: Some("k1".to_string()),
                headers: Some(br#"{"op":"insert"}"#.to_vec()),
                payload: BinaryStreamPayload::Vector(vec![1.0, 2.0]),
            }],
            high_watermarks: vec![(0, 10), (1, 42)],
        };
        let enc_resp = encode_stream_fetch_response(&resp).expect("encode fetch resp");
        assert_eq!(
            decode_stream_fetch_response(&enc_resp).expect("decode fetch resp"),
            resp
        );

        let commit = StreamCommitOffsetRequest {
            stream: "orders".to_string(),
            group: "billing".to_string(),
            partition: 1,
            offset: 42,
            refill_credits: 32,
        };
        let enc_commit = encode_stream_commit_offset(&commit).expect("encode commit");
        assert_eq!(
            decode_stream_commit_offset(&enc_commit).expect("decode commit"),
            commit
        );

        let sub = StreamSubscribeRequest {
            stream: "orders".to_string(),
            partition: None,
            start: StreamStartPosition::GroupCommitted,
            group: Some("billing".to_string()),
            consumer: Some("worker-1".to_string()),
            prefetch_credits: 256,
            max_batch: 64,
            max_bytes: Some(1024 * 1024),
            auto_commit: false,
        };
        let enc_sub = encode_stream_subscribe(&sub).expect("encode sub");
        assert_eq!(decode_stream_subscribe(&enc_sub).expect("decode sub"), sub);
    }
}
