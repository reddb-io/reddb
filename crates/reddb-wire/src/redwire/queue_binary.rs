//! RedWire Express Binary Queue frames (`M-11` Wave 3).
//!
//! Compact little-endian V1 binary codecs for zero-SQL-parser queue data-plane
//! operations and credit-based server-push prefetch streaming:
//!
//! - [`QueuePushRequest`] (`MessageKind::QueuePush`, `0x36`): push 1..=256 messages
//!   in one WAL group commit without RQL lexing/parsing or JSON escaping.
//! - [`QueueAckRequest`] (`MessageKind::QueueAck`, `0x35`): batch-ACK 1..=256
//!   message IDs in one WAL group commit, optionally auto-replenishing prefetch
//!   credits on the matching `stream_id` subscription.
//! - [`QueueSubscribeRequest`] (`MessageKind::QueueSubscribe`, `0x34`): open a
//!   persistent credit-based push/prefetch subscription over `stream_id` that
//!   delivers compact binary [`QueuePushBatchEvent`] batches on `QueueEventPush`.

use std::fmt;

pub const FEATURE_QUEUE_STREAM: u32 = 0x0000_0010;
pub const QUEUE_BINARY_VERSION: u8 = 1;
pub const QUEUE_BINARY_MAX_BATCH: usize = 256;
pub const QUEUE_SUBSCRIBE_MAX_PREFETCH: u32 = 4096;

/// `QueueAck` flag bit 0: replenish `message_ids.len()` credits on `frame.stream_id`.
pub const QUEUE_ACK_FLAG_AUTO_REFILL_CREDITS: u8 = 0x01;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum BinaryQueueSide {
    Right = 0,
    Left = 1,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BinaryQueuePayload {
    Text(String),
    Bytes(Vec<u8>),
    /// Non-text/non-bytes RedDB `Value` serialized as compact JSON.
    Json(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuePushRequest {
    pub queue: String,
    pub side: BinaryQueueSide,
    pub payloads: Vec<BinaryQueuePayload>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueAckRequest {
    pub queue: String,
    pub group: String,
    pub message_ids: Vec<u64>,
    pub auto_refill_credits: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueSubscribeRequest {
    pub queue: String,
    pub group: String,
    pub consumer: String,
    pub prefetch_credits: u32,
    pub max_batch: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinaryDeliveredMessage {
    pub message_id: u64,
    pub delivery_count: u32,
    pub delivery_id: String,
    pub payload: BinaryQueuePayload,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueBinaryError {
    UnsupportedVersion(u8),
    InvalidSide(u8),
    InvalidPayloadKind(u8),
    EmptyField(&'static str),
    InvalidBatchCount(usize),
    LengthOverflow(&'static str),
    Truncated(&'static str),
    InvalidUtf8(&'static str),
    TrailingBytes(usize),
}

impl fmt::Display for QueueBinaryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersion(v) => write!(f, "unsupported binary queue version {v}"),
            Self::InvalidSide(s) => write!(f, "invalid binary queue side {s}"),
            Self::InvalidPayloadKind(k) => write!(f, "invalid binary queue payload kind {k}"),
            Self::EmptyField(field) => write!(f, "{field} cannot be empty"),
            Self::InvalidBatchCount(n) => {
                write!(f, "batch count {n} must be in 1..={QUEUE_BINARY_MAX_BATCH}")
            }
            Self::LengthOverflow(field) => write!(f, "{field} exceeds wire length limit"),
            Self::Truncated(field) => write!(f, "truncated {field}"),
            Self::InvalidUtf8(field) => write!(f, "{field} must be valid UTF-8"),
            Self::TrailingBytes(n) => write!(f, "{n} trailing bytes in binary queue payload"),
        }
    }
}

impl std::error::Error for QueueBinaryError {}

pub fn encode_queue_push(req: &QueuePushRequest) -> Result<Vec<u8>, QueueBinaryError> {
    if req.queue.trim().is_empty() {
        return Err(QueueBinaryError::EmptyField("queue"));
    }
    if req.payloads.is_empty() || req.payloads.len() > QUEUE_BINARY_MAX_BATCH {
        return Err(QueueBinaryError::InvalidBatchCount(req.payloads.len()));
    }
    let qlen =
        u16::try_from(req.queue.len()).map_err(|_| QueueBinaryError::LengthOverflow("queue"))?;
    let count = req.payloads.len() as u16;
    let mut out = Vec::with_capacity(6 + req.queue.len() + req.payloads.len() * 16);
    out.push(QUEUE_BINARY_VERSION);
    out.push(req.side as u8);
    out.extend_from_slice(&qlen.to_le_bytes());
    out.extend_from_slice(req.queue.as_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    for payload in &req.payloads {
        encode_payload_value(payload, &mut out)?;
    }
    Ok(out)
}

pub fn decode_queue_push(bytes: &[u8]) -> Result<QueuePushRequest, QueueBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != QUEUE_BINARY_VERSION {
        return Err(QueueBinaryError::UnsupportedVersion(version));
    }
    let side = match read_u8(bytes, &mut pos, "side")? {
        0 => BinaryQueueSide::Right,
        1 => BinaryQueueSide::Left,
        other => return Err(QueueBinaryError::InvalidSide(other)),
    };
    let queue = read_nonempty_str_u16(bytes, &mut pos, "queue")?;
    let count = read_u16(bytes, &mut pos, "count")? as usize;
    if count == 0 || count > QUEUE_BINARY_MAX_BATCH {
        return Err(QueueBinaryError::InvalidBatchCount(count));
    }
    let mut payloads = Vec::with_capacity(count);
    for _ in 0..count {
        payloads.push(decode_payload_value(bytes, &mut pos)?);
    }
    ensure_eof(bytes, pos)?;
    Ok(QueuePushRequest {
        queue,
        side,
        payloads,
    })
}

pub fn encode_queue_push_ok(message_ids: &[u64]) -> Result<Vec<u8>, QueueBinaryError> {
    let count = u16::try_from(message_ids.len())
        .map_err(|_| QueueBinaryError::LengthOverflow("message_ids"))?;
    let mut out = Vec::with_capacity(3 + message_ids.len() * 8);
    out.push(QUEUE_BINARY_VERSION);
    out.extend_from_slice(&count.to_le_bytes());
    for &id in message_ids {
        out.extend_from_slice(&id.to_le_bytes());
    }
    Ok(out)
}

pub fn decode_queue_push_ok(bytes: &[u8]) -> Result<Vec<u64>, QueueBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != QUEUE_BINARY_VERSION {
        return Err(QueueBinaryError::UnsupportedVersion(version));
    }
    let count = read_u16(bytes, &mut pos, "count")? as usize;
    let mut ids = Vec::with_capacity(count);
    for _ in 0..count {
        ids.push(read_u64(bytes, &mut pos, "message_id")?);
    }
    ensure_eof(bytes, pos)?;
    Ok(ids)
}

pub fn encode_queue_ack(req: &QueueAckRequest) -> Result<Vec<u8>, QueueBinaryError> {
    if req.queue.trim().is_empty() {
        return Err(QueueBinaryError::EmptyField("queue"));
    }
    if req.group.trim().is_empty() {
        return Err(QueueBinaryError::EmptyField("group"));
    }
    if req.message_ids.is_empty() || req.message_ids.len() > QUEUE_BINARY_MAX_BATCH {
        return Err(QueueBinaryError::InvalidBatchCount(req.message_ids.len()));
    }
    let qlen =
        u16::try_from(req.queue.len()).map_err(|_| QueueBinaryError::LengthOverflow("queue"))?;
    let glen =
        u16::try_from(req.group.len()).map_err(|_| QueueBinaryError::LengthOverflow("group"))?;
    let count = req.message_ids.len() as u16;
    let mut out =
        Vec::with_capacity(8 + req.queue.len() + req.group.len() + req.message_ids.len() * 8);
    out.push(QUEUE_BINARY_VERSION);
    out.push(if req.auto_refill_credits {
        QUEUE_ACK_FLAG_AUTO_REFILL_CREDITS
    } else {
        0
    });
    out.extend_from_slice(&qlen.to_le_bytes());
    out.extend_from_slice(req.queue.as_bytes());
    out.extend_from_slice(&glen.to_le_bytes());
    out.extend_from_slice(req.group.as_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    for &id in &req.message_ids {
        out.extend_from_slice(&id.to_le_bytes());
    }
    Ok(out)
}

pub fn decode_queue_ack(bytes: &[u8]) -> Result<QueueAckRequest, QueueBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != QUEUE_BINARY_VERSION {
        return Err(QueueBinaryError::UnsupportedVersion(version));
    }
    let flags = read_u8(bytes, &mut pos, "flags")?;
    let queue = read_nonempty_str_u16(bytes, &mut pos, "queue")?;
    let group = read_nonempty_str_u16(bytes, &mut pos, "group")?;
    let count = read_u16(bytes, &mut pos, "count")? as usize;
    if count == 0 || count > QUEUE_BINARY_MAX_BATCH {
        return Err(QueueBinaryError::InvalidBatchCount(count));
    }
    let mut message_ids = Vec::with_capacity(count);
    for _ in 0..count {
        message_ids.push(read_u64(bytes, &mut pos, "message_id")?);
    }
    ensure_eof(bytes, pos)?;
    Ok(QueueAckRequest {
        queue,
        group,
        message_ids,
        auto_refill_credits: (flags & QUEUE_ACK_FLAG_AUTO_REFILL_CREDITS) != 0,
    })
}

pub fn encode_queue_ack_ok(acked_count: u16) -> Vec<u8> {
    let mut out = Vec::with_capacity(3);
    out.push(QUEUE_BINARY_VERSION);
    out.extend_from_slice(&acked_count.to_le_bytes());
    out
}

pub fn decode_queue_ack_ok(bytes: &[u8]) -> Result<u16, QueueBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != QUEUE_BINARY_VERSION {
        return Err(QueueBinaryError::UnsupportedVersion(version));
    }
    let count = read_u16(bytes, &mut pos, "acked_count")?;
    ensure_eof(bytes, pos)?;
    Ok(count)
}

pub fn encode_queue_subscribe(req: &QueueSubscribeRequest) -> Result<Vec<u8>, QueueBinaryError> {
    if req.queue.trim().is_empty() {
        return Err(QueueBinaryError::EmptyField("queue"));
    }
    if req.group.trim().is_empty() {
        return Err(QueueBinaryError::EmptyField("group"));
    }
    if req.consumer.trim().is_empty() {
        return Err(QueueBinaryError::EmptyField("consumer"));
    }
    let qlen =
        u16::try_from(req.queue.len()).map_err(|_| QueueBinaryError::LengthOverflow("queue"))?;
    let glen =
        u16::try_from(req.group.len()).map_err(|_| QueueBinaryError::LengthOverflow("group"))?;
    let clen = u16::try_from(req.consumer.len())
        .map_err(|_| QueueBinaryError::LengthOverflow("consumer"))?;
    let prefetch = req.prefetch_credits.clamp(1, QUEUE_SUBSCRIBE_MAX_PREFETCH);
    let max_batch = req.max_batch.clamp(1, QUEUE_BINARY_MAX_BATCH as u16);

    let mut out = Vec::with_capacity(14 + req.queue.len() + req.group.len() + req.consumer.len());
    out.push(QUEUE_BINARY_VERSION);
    out.push(0); // reserved flags
    out.extend_from_slice(&qlen.to_le_bytes());
    out.extend_from_slice(req.queue.as_bytes());
    out.extend_from_slice(&glen.to_le_bytes());
    out.extend_from_slice(req.group.as_bytes());
    out.extend_from_slice(&clen.to_le_bytes());
    out.extend_from_slice(req.consumer.as_bytes());
    out.extend_from_slice(&prefetch.to_le_bytes());
    out.extend_from_slice(&max_batch.to_le_bytes());
    Ok(out)
}

pub fn decode_queue_subscribe(bytes: &[u8]) -> Result<QueueSubscribeRequest, QueueBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != QUEUE_BINARY_VERSION {
        return Err(QueueBinaryError::UnsupportedVersion(version));
    }
    let _flags = read_u8(bytes, &mut pos, "flags")?;
    let queue = read_nonempty_str_u16(bytes, &mut pos, "queue")?;
    let group = read_nonempty_str_u16(bytes, &mut pos, "group")?;
    let consumer = read_nonempty_str_u16(bytes, &mut pos, "consumer")?;
    let prefetch_credits =
        read_u32(bytes, &mut pos, "prefetch_credits")?.clamp(1, QUEUE_SUBSCRIBE_MAX_PREFETCH);
    let max_batch = read_u16(bytes, &mut pos, "max_batch")?.clamp(1, QUEUE_BINARY_MAX_BATCH as u16);
    ensure_eof(bytes, pos)?;
    Ok(QueueSubscribeRequest {
        queue,
        group,
        consumer,
        prefetch_credits,
        max_batch,
    })
}

pub fn encode_queue_push_batch_event(
    messages: &[BinaryDeliveredMessage],
) -> Result<Vec<u8>, QueueBinaryError> {
    let count =
        u16::try_from(messages.len()).map_err(|_| QueueBinaryError::LengthOverflow("messages"))?;
    let mut out = Vec::with_capacity(3 + messages.len() * 64);
    out.push(QUEUE_BINARY_VERSION);
    out.extend_from_slice(&count.to_le_bytes());
    for msg in messages {
        let did_len = u16::try_from(msg.delivery_id.len())
            .map_err(|_| QueueBinaryError::LengthOverflow("delivery_id"))?;
        out.extend_from_slice(&msg.message_id.to_le_bytes());
        out.extend_from_slice(&msg.delivery_count.to_le_bytes());
        out.extend_from_slice(&did_len.to_le_bytes());
        out.extend_from_slice(msg.delivery_id.as_bytes());
        encode_payload_value(&msg.payload, &mut out)?;
    }
    Ok(out)
}

pub fn decode_queue_push_batch_event(
    bytes: &[u8],
) -> Result<Vec<BinaryDeliveredMessage>, QueueBinaryError> {
    let mut pos = 0;
    let version = read_u8(bytes, &mut pos, "version")?;
    if version != QUEUE_BINARY_VERSION {
        return Err(QueueBinaryError::UnsupportedVersion(version));
    }
    let count = read_u16(bytes, &mut pos, "count")? as usize;
    let mut messages = Vec::with_capacity(count);
    for _ in 0..count {
        let message_id = read_u64(bytes, &mut pos, "message_id")?;
        let delivery_count = read_u32(bytes, &mut pos, "delivery_count")?;
        let delivery_id = read_nonempty_str_u16(bytes, &mut pos, "delivery_id")?;
        let payload = decode_payload_value(bytes, &mut pos)?;
        messages.push(BinaryDeliveredMessage {
            message_id,
            delivery_count,
            delivery_id,
            payload,
        });
    }
    ensure_eof(bytes, pos)?;
    Ok(messages)
}

fn encode_payload_value(
    payload: &BinaryQueuePayload,
    out: &mut Vec<u8>,
) -> Result<(), QueueBinaryError> {
    let (kind, raw): (u8, &[u8]) = match payload {
        BinaryQueuePayload::Text(s) => (0, s.as_bytes()),
        BinaryQueuePayload::Bytes(b) => (1, b.as_slice()),
        BinaryQueuePayload::Json(s) => (2, s.as_bytes()),
    };
    let len = u32::try_from(raw.len()).map_err(|_| QueueBinaryError::LengthOverflow("payload"))?;
    out.push(kind);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(raw);
    Ok(())
}

fn decode_payload_value(
    bytes: &[u8],
    pos: &mut usize,
) -> Result<BinaryQueuePayload, QueueBinaryError> {
    let kind = read_u8(bytes, pos, "payload_kind")?;
    let len = read_u32(bytes, pos, "payload_len")? as usize;
    let slice = read_bytes(bytes, pos, len, "payload")?;
    match kind {
        0 => std::str::from_utf8(slice)
            .map(|s| BinaryQueuePayload::Text(s.to_owned()))
            .map_err(|_| QueueBinaryError::InvalidUtf8("payload")),
        1 => Ok(BinaryQueuePayload::Bytes(slice.to_vec())),
        2 => std::str::from_utf8(slice)
            .map(|s| BinaryQueuePayload::Json(s.to_owned()))
            .map_err(|_| QueueBinaryError::InvalidUtf8("payload")),
        other => Err(QueueBinaryError::InvalidPayloadKind(other)),
    }
}

fn read_bytes<'a>(
    bytes: &'a [u8],
    pos: &mut usize,
    len: usize,
    field: &'static str,
) -> Result<&'a [u8], QueueBinaryError> {
    let end = pos
        .checked_add(len)
        .ok_or(QueueBinaryError::Truncated(field))?;
    if end > bytes.len() {
        return Err(QueueBinaryError::Truncated(field));
    }
    let slice = &bytes[*pos..end];
    *pos = end;
    Ok(slice)
}

fn read_u8(bytes: &[u8], pos: &mut usize, field: &'static str) -> Result<u8, QueueBinaryError> {
    Ok(read_bytes(bytes, pos, 1, field)?[0])
}

fn read_u16(bytes: &[u8], pos: &mut usize, field: &'static str) -> Result<u16, QueueBinaryError> {
    let b = read_bytes(bytes, pos, 2, field)?;
    Ok(u16::from_le_bytes([b[0], b[1]]))
}

fn read_u32(bytes: &[u8], pos: &mut usize, field: &'static str) -> Result<u32, QueueBinaryError> {
    let b = read_bytes(bytes, pos, 4, field)?;
    Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
}

fn read_u64(bytes: &[u8], pos: &mut usize, field: &'static str) -> Result<u64, QueueBinaryError> {
    let b = read_bytes(bytes, pos, 8, field)?;
    Ok(u64::from_le_bytes([
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
    ]))
}

fn read_nonempty_str_u16(
    bytes: &[u8],
    pos: &mut usize,
    field: &'static str,
) -> Result<String, QueueBinaryError> {
    let len = read_u16(bytes, pos, field)? as usize;
    let slice = read_bytes(bytes, pos, len, field)?;
    let s = std::str::from_utf8(slice).map_err(|_| QueueBinaryError::InvalidUtf8(field))?;
    if s.trim().is_empty() {
        return Err(QueueBinaryError::EmptyField(field));
    }
    Ok(s.to_owned())
}

fn ensure_eof(bytes: &[u8], pos: usize) -> Result<(), QueueBinaryError> {
    if pos != bytes.len() {
        return Err(QueueBinaryError::TrailingBytes(bytes.len() - pos));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_push_round_trips_text_and_bytes() {
        let req = QueuePushRequest {
            queue: "jobs".into(),
            side: BinaryQueueSide::Right,
            payloads: vec![
                BinaryQueuePayload::Text("hello".into()),
                BinaryQueuePayload::Bytes(vec![1, 2, 3, 255]),
            ],
        };
        let encoded = encode_queue_push(&req).unwrap();
        assert_eq!(decode_queue_push(&encoded).unwrap(), req);

        let ids = vec![101u64, 102u64];
        let ok = encode_queue_push_ok(&ids).unwrap();
        assert_eq!(decode_queue_push_ok(&ok).unwrap(), ids);
    }

    #[test]
    fn queue_ack_and_subscribe_round_trip() {
        let ack = QueueAckRequest {
            queue: "jobs".into(),
            group: "workers".into(),
            message_ids: vec![10, 11, 12],
            auto_refill_credits: true,
        };
        let enc = encode_queue_ack(&ack).unwrap();
        assert_eq!(decode_queue_ack(&enc).unwrap(), ack);
        assert_eq!(decode_queue_ack_ok(&encode_queue_ack_ok(3)).unwrap(), 3);

        let sub = QueueSubscribeRequest {
            queue: "jobs".into(),
            group: "workers".into(),
            consumer: "c0".into(),
            prefetch_credits: 128,
            max_batch: 32,
        };
        let senc = encode_queue_subscribe(&sub).unwrap();
        assert_eq!(decode_queue_subscribe(&senc).unwrap(), sub);
    }

    #[test]
    fn queue_push_batch_event_round_trips() {
        let batch = vec![
            BinaryDeliveredMessage {
                message_id: 42,
                delivery_count: 1,
                delivery_id: "vl_0_2a_1".into(),
                payload: BinaryQueuePayload::Text("payload-42".into()),
            },
            BinaryDeliveredMessage {
                message_id: 43,
                delivery_count: 2,
                delivery_id: "vl_1_2b_2".into(),
                payload: BinaryQueuePayload::Json("{\"k\":1}".into()),
            },
        ];
        let enc = encode_queue_push_batch_event(&batch).unwrap();
        assert_eq!(decode_queue_push_batch_event(&enc).unwrap(), batch);
    }

    #[test]
    fn rejects_empty_and_over_limit_batches() {
        assert_eq!(
            encode_queue_push(&QueuePushRequest {
                queue: "jobs".into(),
                side: BinaryQueueSide::Right,
                payloads: vec![],
            }),
            Err(QueueBinaryError::InvalidBatchCount(0))
        );
        assert_eq!(
            encode_queue_ack(&QueueAckRequest {
                queue: "jobs".into(),
                group: "workers".into(),
                message_ids: (0..257).collect(),
                auto_refill_credits: false,
            }),
            Err(QueueBinaryError::InvalidBatchCount(257))
        );
    }
}
