//! RedWire Express Binary Durable Streams & Continuous Push Streaming (ADR 0090).
//!
//! Handles:
//! - `MessageKind::StreamAppend` (`0x37`): zero-RQL-parser binary single/batch
//!   append for arbitrary typed payloads (vectors, raw binary blobs, JSON rows,
//!   strings, numbers, booleans, null).
//! - `MessageKind::StreamFetch` (`0x38`): zero-RQL-parser binary range fetch
//!   with optional `WAIT` live tailing and `AUTO_COMMIT`.
//! - `MessageKind::StreamCommitOffset` (`0x39`): monotonic consumer-group offset
//!   commit with optional atomic credit replenishment on `frame.stream_id`.
//! - `MessageKind::StreamSubscribe` (`0x3A`): persistent continuous push/prefetch
//!   subscription delivering compact binary `MessageKind::StreamEventPush` (`0x3B`)
//!   batches over `stream_id` with zero client polling round trips.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;

use reddb_rql::ast::{StreamAppendEntry, StreamOffsetSpec};
use reddb_types::Value;
use reddb_wire::redwire::{
    build_dispatch_reply_frame, build_error_frame_lossy, build_stream_frame, decode_stream_append,
    decode_stream_commit_offset, decode_stream_fetch, decode_stream_subscribe,
    encode_stream_append_ok, encode_stream_commit_offset_ok, encode_stream_event_push_batch,
    encode_stream_fetch_response, BinaryStreamEvent, BinaryStreamPayload, Frame, MessageKind,
    StreamAppendReceiptWire, StreamCommitOffsetResponse, StreamEventPushBatch, StreamFetchResponse,
    StreamStartPosition, STREAM_BINARY_MAX_BATCH, STREAM_SUBSCRIBE_MAX_PREFETCH,
};

use super::output_stream::FrameTx;
use super::queue_wait as qw;
use crate::application::OperationContext;
use crate::auth::Role;
use crate::runtime::queue_wait_registry::WaitOutcome;
use crate::runtime::RedDBRuntime;

/// Idle wake-recheck horizon for an active `StreamSubscribe` task.
const IDLE_RECHECK: Duration = Duration::from_secs(5);

/// Per-subscription shared credit & cancellation control block.
pub(crate) struct StreamSubscriptionState {
    credit_paced: bool,
    credits: AtomicU32,
    credit_notify: Notify,
    cancelled: AtomicBool,
    cancel_notify: Notify,
}

impl StreamSubscriptionState {
    fn new(initial_credits: u32) -> Self {
        let credit_paced = initial_credits > 0;
        Self {
            credit_paced,
            credits: AtomicU32::new(initial_credits.min(STREAM_SUBSCRIBE_MAX_PREFETCH)),
            credit_notify: Notify::new(),
            cancelled: AtomicBool::new(false),
            cancel_notify: Notify::new(),
        }
    }

    fn credit_paced(&self) -> bool {
        self.credit_paced
    }

    fn available_credits(&self) -> u32 {
        self.credits.load(Ordering::Acquire)
    }

    fn consume_credits(&self, n: u32) {
        if !self.credit_paced || n == 0 {
            return;
        }
        let mut cur = self.credits.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(n);
            match self
                .credits
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    fn refill_credits(&self, add: u32) {
        if !self.credit_paced || add == 0 {
            return;
        }
        let mut cur = self.credits.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_add(add).min(STREAM_SUBSCRIBE_MAX_PREFETCH);
            match self
                .credits
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        self.credit_notify.notify_one();
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.cancel_notify.notify_waiters();
    }
}

/// Connection-scoped registry of active `StreamSubscribe` push streams.
#[derive(Default)]
pub(crate) struct StreamSubscriptionRegistry {
    active: Mutex<HashMap<u16, Arc<StreamSubscriptionState>>>,
}

impl StreamSubscriptionRegistry {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn register(
        &self,
        stream_id: u16,
        initial_credits: u32,
    ) -> Option<Arc<StreamSubscriptionState>> {
        let mut map = self.active.lock();
        if map.contains_key(&stream_id) {
            return None;
        }
        let state = Arc::new(StreamSubscriptionState::new(initial_credits));
        map.insert(stream_id, Arc::clone(&state));
        Some(state)
    }

    pub(crate) fn refill_credits(&self, stream_id: u16, count: u32) {
        if stream_id == 0 || count == 0 {
            return;
        }
        if let Some(state) = self.active.lock().get(&stream_id).cloned() {
            state.refill_credits(count);
        }
    }

    pub(crate) fn cancel(&self, stream_id: u16) -> bool {
        if let Some(state) = self.active.lock().remove(&stream_id) {
            state.cancel();
            true
        } else {
            false
        }
    }

    pub(crate) fn remove(&self, stream_id: u16) {
        self.active.lock().remove(&stream_id);
    }
}

pub(crate) fn stream_fetch_is_mutating(payload: &[u8]) -> bool {
    decode_stream_fetch(payload).is_ok_and(|req| req.auto_commit)
}

pub(crate) fn stream_subscribe_is_mutating(payload: &[u8]) -> bool {
    decode_stream_subscribe(payload).is_ok_and(|req| req.auto_commit)
}

fn wire_payload_to_value(payload: BinaryStreamPayload) -> Value {
    match payload {
        BinaryStreamPayload::Null => Value::Null,
        BinaryStreamPayload::Text(s) => Value::text(s),
        BinaryStreamPayload::Bytes(b) => Value::Blob(b),
        BinaryStreamPayload::Json(b) => Value::Json(b),
        BinaryStreamPayload::Vector(v) => Value::Vector(v),
        BinaryStreamPayload::Integer(i) => Value::Integer(i),
        BinaryStreamPayload::Float(f) => Value::Float(f),
        BinaryStreamPayload::Bool(b) => Value::Boolean(b),
    }
}

fn value_to_wire_payload(value: Value) -> BinaryStreamPayload {
    match value {
        Value::Null => BinaryStreamPayload::Null,
        Value::Text(s) => BinaryStreamPayload::Text(s.to_string()),
        Value::Blob(b) => BinaryStreamPayload::Bytes(b),
        Value::Json(b) => BinaryStreamPayload::Json(b),
        Value::Vector(v) => BinaryStreamPayload::Vector(v),
        Value::Integer(i) | Value::BigInt(i) => BinaryStreamPayload::Integer(i),
        Value::UnsignedInteger(u) => match i64::try_from(u) {
            Ok(i) => BinaryStreamPayload::Integer(i),
            Err(_) => BinaryStreamPayload::Text(u.to_string()),
        },
        Value::Float(f) => BinaryStreamPayload::Float(f),
        Value::Boolean(b) => BinaryStreamPayload::Bool(b),
        other => {
            let encoded = crate::json::to_vec(&other.to_json()).unwrap_or_default();
            BinaryStreamPayload::Json(encoded)
        }
    }
}

fn headers_to_wire(headers: Value) -> Option<Vec<u8>> {
    match headers {
        Value::Null => None,
        Value::Json(bytes) => Some(bytes),
        Value::Blob(bytes) => Some(bytes),
        Value::Text(text) => Some(text.as_bytes().to_vec()),
        other => crate::json::to_vec(&other.to_json()).ok(),
    }
}

fn start_position_to_spec(start: StreamStartPosition) -> Option<StreamOffsetSpec> {
    match start {
        StreamStartPosition::GroupCommitted => None,
        StreamStartPosition::Earliest => Some(StreamOffsetSpec::Earliest),
        StreamStartPosition::Latest => Some(StreamOffsetSpec::Latest),
        StreamStartPosition::Offset(off) => Some(StreamOffsetSpec::Offset(off)),
        StreamStartPosition::TimestampMs(ts) => Some(StreamOffsetSpec::TimestampMs(ts)),
    }
}

fn row_to_wire_event(
    ev: crate::runtime::stream_storage_index::StreamEventRow,
) -> BinaryStreamEvent {
    BinaryStreamEvent {
        partition: ev.partition,
        offset: ev.offset,
        timestamp_ms: ev.timestamp_ms,
        key: ev.key,
        headers: headers_to_wire(ev.headers),
        payload: value_to_wire_payload(ev.payload),
    }
}

/// Execute `MessageKind::StreamAppend` (`0x37`) directly without RQL lexing/parsing.
pub(crate) fn run_stream_append(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    super::session::reply_after_commit_policy(runtime, frame, || stream_append(runtime, frame))
}

fn stream_append(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    if let Err(err) = runtime.check_write(crate::runtime::write_gate::WriteKind::Dml) {
        return build_error_frame_lossy(
            frame.correlation_id,
            &crate::api::client_facing_message(&err),
        );
    }
    let req = match decode_stream_append(&frame.payload) {
        Ok(req) => req,
        Err(err) => return build_error_frame_lossy(frame.correlation_id, &err.to_string()),
    };
    let entries: Vec<StreamAppendEntry> = req
        .entries
        .into_iter()
        .map(|entry| StreamAppendEntry {
            partition: entry.partition,
            key: entry.key,
            headers: entry.headers.map(Value::Json),
            dedup_key: entry.dedup_key,
            timestamp_ms: entry.timestamp_ms,
            payload: wire_payload_to_value(entry.payload),
        })
        .collect();
    let receipts = match runtime.stream_append_direct(&req.stream, &entries) {
        Ok(receipts) => receipts,
        Err(err) => {
            return build_error_frame_lossy(
                frame.correlation_id,
                &crate::api::client_facing_message(&err),
            );
        }
    };
    let wire_receipts: Vec<StreamAppendReceiptWire> = receipts
        .into_iter()
        .map(|r| StreamAppendReceiptWire {
            partition: r.partition,
            offset: r.offset,
            timestamp_ms: r.timestamp_ms,
            deduplicated: r.deduplicated,
        })
        .collect();
    let payload = match encode_stream_append_ok(&wire_receipts) {
        Ok(p) => p,
        Err(err) => return build_error_frame_lossy(frame.correlation_id, &err.to_string()),
    };
    build_dispatch_reply_frame(frame.correlation_id, MessageKind::BulkOk, payload)
}

/// Execute `MessageKind::StreamFetch` (`0x38`) directly without RQL lexing/parsing.
pub(crate) fn run_stream_fetch(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    let req = match decode_stream_fetch(&frame.payload) {
        Ok(req) => req,
        Err(err) => return build_error_frame_lossy(frame.correlation_id, &err.to_string()),
    };
    if req.auto_commit {
        if let Err(err) = runtime.check_write(crate::runtime::write_gate::WriteKind::Dml) {
            return build_error_frame_lossy(
                frame.correlation_id,
                &crate::api::client_facing_message(&err),
            );
        }
    }
    let output = match runtime.stream_read_sync(
        &req.stream,
        req.partition,
        start_position_to_spec(req.start),
        req.group.as_deref(),
        req.consumer.as_deref(),
        req.limit as usize,
        req.max_bytes,
        req.wait_ms,
        req.auto_commit,
    ) {
        Ok(out) => out,
        Err(err) => {
            return build_error_frame_lossy(
                frame.correlation_id,
                &crate::api::client_facing_message(&err),
            );
        }
    };
    let resp = StreamFetchResponse {
        events: output.events.into_iter().map(row_to_wire_event).collect(),
        high_watermarks: output.high_watermarks.into_iter().collect(),
    };
    let payload = match encode_stream_fetch_response(&resp) {
        Ok(p) => p,
        Err(err) => return build_error_frame_lossy(frame.correlation_id, &err.to_string()),
    };
    build_dispatch_reply_frame(frame.correlation_id, MessageKind::Result, payload)
}

/// Execute `MessageKind::StreamCommitOffset` (`0x39`) directly without RQL
/// lexing/parsing, atomically refilling prefetch credits on `frame.stream_id`.
pub(crate) fn run_stream_commit_offset(
    runtime: &RedDBRuntime,
    frame: &Frame,
    subs: &StreamSubscriptionRegistry,
) -> Frame {
    super::session::reply_after_commit_policy(runtime, frame, || {
        stream_commit_offset(runtime, frame, subs)
    })
}

fn stream_commit_offset(
    runtime: &RedDBRuntime,
    frame: &Frame,
    subs: &StreamSubscriptionRegistry,
) -> Frame {
    if let Err(err) = runtime.check_write(crate::runtime::write_gate::WriteKind::Dml) {
        return build_error_frame_lossy(
            frame.correlation_id,
            &crate::api::client_facing_message(&err),
        );
    }
    let req = match decode_stream_commit_offset(&frame.payload) {
        Ok(req) => req,
        Err(err) => return build_error_frame_lossy(frame.correlation_id, &err.to_string()),
    };
    let (committed_offset, advanced) = match runtime.stream_commit_offset_direct(
        &req.stream,
        &req.group,
        req.partition,
        req.offset,
    ) {
        Ok(res) => res,
        Err(err) => {
            return build_error_frame_lossy(
                frame.correlation_id,
                &crate::api::client_facing_message(&err),
            );
        }
    };
    if req.refill_credits > 0 && frame.stream_id != 0 {
        subs.refill_credits(frame.stream_id, req.refill_credits);
    }
    let mut reply = build_dispatch_reply_frame(
        frame.correlation_id,
        MessageKind::BulkOk,
        encode_stream_commit_offset_ok(StreamCommitOffsetResponse {
            committed_offset,
            advanced,
        }),
    );
    reply.stream_id = frame.stream_id;
    reply
}

/// Spawn a persistent continuous push/prefetch durable stream subscription task.
pub(crate) async fn run_stream_subscribe_task(
    runtime: Arc<RedDBRuntime>,
    out_tx: FrameTx,
    subs: Arc<StreamSubscriptionRegistry>,
    frame: Frame,
    operation_context: OperationContext,
    role: Role,
) {
    let corr_id = frame.correlation_id;
    let sid = frame.stream_id;
    if sid == 0 {
        if let Ok(ef) = qw::build_queue_wait_error_frame(
            corr_id,
            sid,
            "stream_subscribe_invalid_stream_id",
            "StreamSubscribe requires a non-zero stream_id",
        ) {
            let _ = out_tx.send_frame(ef).await;
        }
        return;
    }

    let req = match decode_stream_subscribe(&frame.payload) {
        Ok(req) => req,
        Err(err) => {
            if let Ok(ef) = qw::build_queue_wait_error_frame(
                corr_id,
                sid,
                "stream_subscribe_invalid_payload",
                &err.to_string(),
            ) {
                let _ = out_tx.send_frame(ef).await;
            }
            return;
        }
    };

    if req.auto_commit && req.group.is_none() {
        if let Ok(ef) = qw::build_queue_wait_error_frame(
            corr_id,
            sid,
            "stream_subscribe_invalid_options",
            "StreamSubscribe AUTO_COMMIT requires a consumer group",
        ) {
            let _ = out_tx.send_frame(ef).await;
        }
        return;
    }

    // Validate the stream exists and resolve initial per-partition cursors
    // inside the caller's auth/tenant context.
    let init_runtime = Arc::clone(&runtime);
    let init_ctx = operation_context.clone();
    let init_req = req.clone();
    let init_res = tokio::task::spawn_blocking(move || {
        super::session::execute_with_redwire_context(&init_ctx, role, || {
            init_runtime.stream_subscribe_initial_cursors(
                &init_req.stream,
                init_req.partition,
                start_position_to_spec(init_req.start),
                init_req.group.as_deref(),
                init_req.consumer.as_deref(),
            )
        })
    })
    .await;

    let (wait_scope, mut cursors): (String, BTreeMap<u32, u64>) = match init_res {
        Ok(Ok(pair)) => pair,
        Ok(Err(err)) => {
            if let Ok(ef) = qw::build_queue_wait_error_frame(
                corr_id,
                sid,
                qw::WAIT_FAILED_CODE,
                &crate::api::client_facing_message(&err),
            ) {
                let _ = out_tx.send_frame(ef).await;
            }
            return;
        }
        Err(err) => {
            if let Ok(ef) = qw::build_queue_wait_error_frame(
                corr_id,
                sid,
                qw::WAIT_FAILED_CODE,
                &format!("stream subscribe init failed: {err}"),
            ) {
                let _ = out_tx.send_frame(ef).await;
            }
            return;
        }
    };

    let Some(state) = subs.register(sid, req.prefetch_credits) else {
        if let Ok(ef) = qw::build_queue_wait_error_frame(
            corr_id,
            sid,
            "duplicate_stream_id",
            "stream_id is already active for a durable stream subscription",
        ) {
            let _ = out_tx.send_frame(ef).await;
        }
        return;
    };

    if let Ok(ack) = build_stream_frame(
        corr_id,
        sid,
        MessageKind::OpenAck,
        b"{\"ok\":true}".to_vec(),
    ) {
        if out_tx.send_frame(ack).await.is_err() {
            subs.remove(sid);
            return;
        }
    }

    let coordinator = runtime.stream_coordinator();
    let max_batch = usize::from(req.max_batch).clamp(1, STREAM_BINARY_MAX_BATCH);

    loop {
        if state.is_cancelled() || coordinator.wait_registry.is_cancelled() {
            break;
        }

        if state.credit_paced() && state.available_credits() == 0 {
            let credit_fut = state.credit_notify.notified();
            let cancel_fut = state.cancel_notify.notified();
            tokio::pin!(credit_fut);
            tokio::pin!(cancel_fut);
            if state.is_cancelled() || state.available_credits() > 0 {
                continue;
            }
            tokio::select! {
                _ = &mut credit_fut => {}
                _ = &mut cancel_fut => break,
            }
            continue;
        }

        // Snapshot wake generation BEFORE probing so concurrent commits never miss a wake.
        let (wait_slot, observed_generation) = coordinator
            .wait_registry
            .snapshot_generation(&wait_scope, &req.stream);
        let batch_limit = if state.credit_paced() {
            (state.available_credits() as usize).min(max_batch)
        } else {
            max_batch
        };

        let poll_runtime = Arc::clone(&runtime);
        let poll_ctx = operation_context.clone();
        let poll_stream = req.stream.clone();
        let poll_partition = req.partition;
        let poll_group = req.group.clone();
        let poll_consumer = req.consumer.clone();
        let poll_max_bytes = req.max_bytes;
        let poll_auto_commit = req.auto_commit;
        let poll_cursors = cursors.clone();

        let poll_res = tokio::task::spawn_blocking(move || {
            super::session::execute_with_redwire_context(&poll_ctx, role, || {
                poll_runtime.stream_subscribe_poll_batch(
                    &poll_stream,
                    poll_partition,
                    poll_group.as_deref(),
                    poll_consumer.as_deref(),
                    poll_cursors,
                    batch_limit,
                    poll_max_bytes,
                    poll_auto_commit,
                )
            })
        })
        .await;

        let (fetch_out, next_cursors) = match poll_res {
            Ok(Ok(pair)) => pair,
            Ok(Err(err)) => {
                if let Ok(ef) = qw::build_queue_wait_error_frame(
                    corr_id,
                    sid,
                    qw::WAIT_FAILED_CODE,
                    &crate::api::client_facing_message(&err),
                ) {
                    let _ = out_tx.send_frame(ef).await;
                }
                subs.remove(sid);
                return;
            }
            Err(_) => {
                subs.remove(sid);
                return;
            }
        };
        cursors = next_cursors;

        if !fetch_out.events.is_empty() {
            let delivered = fetch_out.events.len() as u32;
            state.consume_credits(delivered);
            let batch = StreamEventPushBatch {
                events: fetch_out
                    .events
                    .into_iter()
                    .map(row_to_wire_event)
                    .collect(),
                high_watermarks: fetch_out.high_watermarks.into_iter().collect(),
            };
            let Ok(payload) = encode_stream_event_push_batch(&batch) else {
                subs.remove(sid);
                return;
            };
            let Ok(push_frame) =
                build_stream_frame(corr_id, sid, MessageKind::StreamEventPush, payload)
            else {
                subs.remove(sid);
                return;
            };
            if out_tx.send_frame(push_frame).await.is_err() {
                subs.remove(sid);
                return;
            }
            continue;
        }

        let cancel_fut = state.cancel_notify.notified();
        tokio::pin!(cancel_fut);
        if state.is_cancelled() {
            break;
        }
        tokio::select! {
            outcome = coordinator.wait_registry.wait_async(&wait_slot, observed_generation, IDLE_RECHECK) => {
                if matches!(outcome, WaitOutcome::Cancelled) {
                    break;
                }
            }
            _ = &mut cancel_fut => break,
        }
    }

    subs.remove(sid);
    if let Ok(end) = build_stream_frame(
        corr_id,
        sid,
        MessageKind::StreamEnd,
        b"{\"cancelled\":true}".to_vec(),
    ) {
        let _ = out_tx.send_frame(end).await;
    }
}
