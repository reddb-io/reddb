//! RedWire Express Binary Queue & Credit-Based Push/Prefetch Streaming (`M-11` Wave 3).
//!
//! Handles:
//! - `MessageKind::QueuePush` (`0x36`): zero-RQL-parser binary single/batch push.
//! - `MessageKind::QueueAck` (`0x35`): zero-RQL-parser binary batch ACK with
//!   optional atomic credit replenishment on the matching `stream_id`.
//! - `MessageKind::QueueSubscribe` (`0x34`): persistent credit-based server-push
//!   prefetch stream delivering compact binary `QueueEventPush` batches over
//!   `stream_id` with zero client polling round trips.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::Notify;

use reddb_rql::ast::{QueryExpr, QueueCommand, QueueSide};
use reddb_types::Value;
use reddb_wire::redwire::{
    build_dispatch_reply_frame, build_error_frame_lossy, build_stream_frame, decode_queue_ack,
    decode_queue_push, decode_queue_subscribe, encode_queue_ack_ok, encode_queue_push_batch_event,
    encode_queue_push_ok, BinaryDeliveredMessage, BinaryQueuePayload, BinaryQueueSide, Frame,
    MessageKind, QUEUE_SUBSCRIBE_MAX_PREFETCH,
};

use super::output_stream::FrameTx;
use super::queue_wait as qw;
use crate::runtime::queue_wait_registry::WaitOutcome;
use crate::runtime::{QueueCaller, RedDBRuntime};

/// How long an idle subscription waits before it checks again what it may read.
/// Every delivery checks that first, however short the wait was.
const IDLE_RECHECK: Duration = Duration::from_secs(5);

/// Per-subscription shared credit & cancellation control block.
pub(crate) struct QueueSubscriptionState {
    credits: AtomicU32,
    credit_notify: Notify,
    cancelled: AtomicBool,
    cancel_notify: Notify,
}

impl QueueSubscriptionState {
    fn new(initial_credits: u32) -> Self {
        Self {
            credits: AtomicU32::new(initial_credits.clamp(1, QUEUE_SUBSCRIBE_MAX_PREFETCH)),
            credit_notify: Notify::new(),
            cancelled: AtomicBool::new(false),
            cancel_notify: Notify::new(),
        }
    }

    fn available_credits(&self) -> u32 {
        self.credits.load(Ordering::Acquire)
    }

    fn consume_credits(&self, n: u32) {
        let _ = self
            .credits
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_sub(n))
            });
    }

    fn refill_credits(&self, add: u32) {
        if add == 0 {
            return;
        }
        let _ = self
            .credits
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_add(add).min(QUEUE_SUBSCRIBE_MAX_PREFETCH))
            });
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

/// Connection-scoped registry of active credit-based `QueueSubscribe` streams.
#[derive(Default)]
pub(crate) struct QueueSubscriptionRegistry {
    active: Mutex<HashMap<u16, Arc<QueueSubscriptionState>>>,
}

impl QueueSubscriptionRegistry {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn register(
        &self,
        stream_id: u16,
        initial_credits: u32,
    ) -> Option<Arc<QueueSubscriptionState>> {
        let mut map = self.active.lock();
        if map.contains_key(&stream_id) {
            return None;
        }
        let state = Arc::new(QueueSubscriptionState::new(initial_credits));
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

fn binary_payload_to_value(payload: BinaryQueuePayload) -> Value {
    match payload {
        BinaryQueuePayload::Text(s) => Value::text(s),
        BinaryQueuePayload::Bytes(b) => Value::Blob(b),
        BinaryQueuePayload::Json(s) => Value::text(s),
    }
}

fn value_to_binary_payload(value: Value) -> BinaryQueuePayload {
    match value {
        Value::Text(s) => BinaryQueuePayload::Text(s.to_string()),
        Value::Blob(b) => BinaryQueuePayload::Bytes(b),
        other => BinaryQueuePayload::Json(other.to_json().to_string_compact()),
    }
}

fn parse_numeric_message_id(val: Option<&Value>) -> Option<u64> {
    match val {
        Some(Value::UnsignedInteger(u)) => Some(*u),
        Some(Value::Integer(i)) if *i >= 0 => Some(*i as u64),
        Some(Value::Text(s)) => s.strip_prefix("msg_").unwrap_or(s).parse::<u64>().ok(),
        _ => None,
    }
}

fn escape_sql_literal(s: &str) -> String {
    s.replace('\'', "''")
}

/// Execute `MessageKind::QueuePush` (`0x36`) directly without RQL lexing/parsing.
pub(crate) fn run_queue_push(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    let req = match decode_queue_push(&frame.payload) {
        Ok(req) => req,
        Err(err) => return build_error_frame_lossy(frame.correlation_id, &err.to_string()),
    };
    let side = match req.side {
        BinaryQueueSide::Right => QueueSide::Right,
        BinaryQueueSide::Left => QueueSide::Left,
    };

    #[cfg(not(target_family = "wasm"))]
    let is_clustered = runtime.cluster_coordinator().is_some();
    #[cfg(target_family = "wasm")]
    let is_clustered = false;
    let notify_queue = is_clustered.then(|| req.queue.clone());

    let sql_owned;
    let raw_sql: &str = if !is_clustered {
        if req.payloads.len() == 1 {
            "QUEUE PUSH BINARY"
        } else {
            "QUEUE PUSH BATCH BINARY"
        }
    } else {
        let cmd = match side {
            QueueSide::Right => "QUEUE PUSH",
            QueueSide::Left => "QUEUE LPUSH",
        };
        if req.payloads.len() == 1 {
            let lit = match &req.payloads[0] {
                BinaryQueuePayload::Text(s) | BinaryQueuePayload::Json(s) => escape_sql_literal(s),
                BinaryQueuePayload::Bytes(b) => escape_sql_literal(&String::from_utf8_lossy(b)),
            };
            sql_owned = format!("{cmd} {} '{lit}'", req.queue);
        } else {
            let vals = req
                .payloads
                .iter()
                .map(|p| match p {
                    BinaryQueuePayload::Text(s) | BinaryQueuePayload::Json(s) => {
                        format!("'{}'", escape_sql_literal(s))
                    }
                    BinaryQueuePayload::Bytes(b) => {
                        format!("'{}'", escape_sql_literal(&String::from_utf8_lossy(b)))
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            sql_owned = format!("{cmd} {} BATCH ({vals})", req.queue);
        }
        &sql_owned
    };

    let mut values: Vec<Value> = req
        .payloads
        .into_iter()
        .map(binary_payload_to_value)
        .collect();
    let expr = if values.len() == 1 {
        QueryExpr::QueueCommand(QueueCommand::Push {
            queue: req.queue,
            value: values.pop().expect("len == 1"),
            side,
            priority: None,
            key: None,
            available: None,
            dedup_key: None,
        })
    } else {
        QueryExpr::QueueCommand(QueueCommand::PushBatch {
            queue: req.queue,
            values,
            side,
            priority: None,
            key: None,
            available: None,
        })
    };

    let result = match runtime.execute_prepared_query_clustered(raw_sql, expr) {
        Ok(res) => res,
        Err(err) => {
            return build_error_frame_lossy(
                frame.correlation_id,
                &crate::api::client_facing_message(&err),
            );
        }
    };
    if let Some(queue_name) = notify_queue {
        let scope = crate::runtime::impl_core::current_tenant().unwrap_or_default();
        runtime.queue_wait_registry().notify(&scope, &queue_name);
    }
    let mut ids = Vec::with_capacity(result.result.records.len());
    for rec in &result.result.records {
        if let Some(id) = parse_numeric_message_id(rec.get("message_id")) {
            ids.push(id);
        }
    }
    let payload = match encode_queue_push_ok(&ids) {
        Ok(p) => p,
        Err(err) => return build_error_frame_lossy(frame.correlation_id, &err.to_string()),
    };
    build_dispatch_reply_frame(frame.correlation_id, MessageKind::BulkOk, payload)
}

/// Execute `MessageKind::QueueAck` (`0x35`) directly without RQL lexing/parsing,
/// atomically refilling prefetch credits on `frame.stream_id` when requested.
pub(crate) fn run_queue_ack(
    runtime: &RedDBRuntime,
    frame: &Frame,
    subs: &QueueSubscriptionRegistry,
) -> Frame {
    let req = match decode_queue_ack(&frame.payload) {
        Ok(req) => req,
        Err(err) => return build_error_frame_lossy(frame.correlation_id, &err.to_string()),
    };
    let count = req.message_ids.len() as u16;

    #[cfg(not(target_family = "wasm"))]
    let is_clustered = runtime.cluster_coordinator().is_some();
    #[cfg(target_family = "wasm")]
    let is_clustered = false;

    let id_strings: Vec<String> = req.message_ids.iter().map(|id| id.to_string()).collect();
    let sql_owned;
    let raw_sql: &str = if !is_clustered {
        "QUEUE ACK BATCH BINARY"
    } else {
        let joined = id_strings
            .iter()
            .map(|id| format!("'{id}'"))
            .collect::<Vec<_>>()
            .join(", ");
        sql_owned = format!(
            "QUEUE ACK {} BATCH GROUP {} ({joined})",
            req.queue, req.group
        );
        &sql_owned
    };

    let expr = QueryExpr::QueueCommand(QueueCommand::AckBatch {
        queue: req.queue,
        group: req.group,
        message_ids: id_strings,
    });

    let result = match runtime.execute_prepared_query_clustered(raw_sql, expr) {
        Ok(result) => result,
        Err(err) => {
            return build_error_frame_lossy(
                frame.correlation_id,
                &crate::api::client_facing_message(&err),
            );
        }
    };

    // The messages are acknowledged here, so their credits are free even when
    // the replicas have not confirmed it.
    if req.auto_refill_credits && frame.stream_id != 0 {
        subs.refill_credits(frame.stream_id, u32::from(count));
    }
    // The cluster applies its own policy, and inside a transaction the later
    // COMMIT does it.
    let lsn = result
        .bookmark
        .as_deref()
        .and_then(|bookmark| crate::replication::CausalBookmark::decode(bookmark).ok())
        .map_or(0, |bookmark| bookmark.commit_lsn());
    if lsn != 0 && !is_clustered && runtime.current_xid().is_none() {
        if let Err(err) = runtime.enforce_commit_policy(lsn) {
            return build_error_frame_lossy(
                frame.correlation_id,
                &crate::api::client_facing_message(&err),
            );
        }
    }

    let mut reply = build_dispatch_reply_frame(
        frame.correlation_id,
        MessageKind::BulkOk,
        encode_queue_ack_ok(count),
    );
    reply.stream_id = frame.stream_id;
    reply
}

/// Spawn a persistent credit-based push/prefetch consumer task on `queue_wait_tasks`.
pub(crate) async fn run_queue_subscribe_task(
    runtime: Arc<RedDBRuntime>,
    out_tx: FrameTx,
    subs: Arc<QueueSubscriptionRegistry>,
    frame: Frame,
    caller: QueueCaller,
) {
    let corr_id = frame.correlation_id;
    let sid = frame.stream_id;
    if sid == 0 {
        if let Ok(ef) = qw::build_queue_wait_error_frame(
            corr_id,
            sid,
            "queue_subscribe_invalid_stream_id",
            "QueueSubscribe requires a non-zero stream_id",
        ) {
            let _ = out_tx.send_frame(ef).await;
        }
        return;
    }

    let req = match decode_queue_subscribe(&frame.payload) {
        Ok(req) => req,
        Err(err) => {
            if let Ok(ef) = qw::build_queue_wait_error_frame(
                corr_id,
                sid,
                "queue_subscribe_invalid_payload",
                &err.to_string(),
            ) {
                let _ = out_tx.send_frame(ef).await;
            }
            return;
        }
    };

    let (resolved_group, wait_scope) = match runtime
        .redwire_queue_subscribe_resolve(
            &req.queue,
            &req.group,
            &req.consumer,
            usize::from(req.max_batch),
            caller.clone(),
        )
        .await
    {
        Ok(pair) => pair,
        Err(err) => {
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
    };

    let Some(state) = subs.register(sid, req.prefetch_credits) else {
        if let Ok(ef) = qw::build_queue_wait_error_frame(
            corr_id,
            sid,
            "duplicate_stream_id",
            "stream_id is already active for a queue subscription",
        ) {
            let _ = out_tx.send_frame(ef).await;
        }
        return;
    };

    // Confirm subscription live via OpenAck before pushing any messages.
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

    let registry = runtime.queue_wait_registry();
    let max_batch = usize::from(req.max_batch).clamp(1, 256);
    #[cfg(not(target_family = "wasm"))]
    let is_clustered = runtime.cluster_coordinator().is_some();
    #[cfg(target_family = "wasm")]
    let is_clustered = false;
    let mut consecutive_empty: u32 = 0;
    // The error ends the subscription, and the client sees why.
    let fail = |err: crate::RedDBError| {
        qw::build_queue_wait_error_frame(
            corr_id,
            sid,
            qw::WAIT_FAILED_CODE,
            &crate::api::client_facing_message(&err),
        )
    };

    loop {
        if state.is_cancelled() || registry.is_cancelled() {
            break;
        }

        let credits = state.available_credits();
        if credits == 0 {
            let credit_fut = state.credit_notify.notified();
            let cancel_fut = state.cancel_notify.notified();
            tokio::pin!(credit_fut);
            tokio::pin!(cancel_fut);
            // Re-check after arming notifications to prevent lost wakes.
            if state.is_cancelled() || state.available_credits() > 0 {
                continue;
            }
            tokio::select! {
                _ = &mut credit_fut => {}
                _ = &mut cancel_fut => break,
                // In a cluster the owner of the queue checks each delivery.
                _ = tokio::time::sleep(IDLE_RECHECK), if !is_clustered => {
                    let allowed = runtime
                        .redwire_queue_subscribe_check(
                            &req.queue,
                            &resolved_group,
                            &req.consumer,
                            caller.clone(),
                        )
                        .await;
                    if let Err(err) = allowed {
                        if let Ok(ef) = fail(err) {
                            let _ = out_tx.send_frame(ef).await;
                        }
                        subs.remove(sid);
                        return;
                    }
                }
            }
            continue;
        }

        // Snapshot wake generation BEFORE probing so concurrent pushes never miss a wake.
        let waiter = registry.async_waiter(&wait_scope, &req.queue);
        let claim_limit = (credits as usize).min(max_batch);
        let (delivered, next_available_at_ns) = match runtime
            .redwire_queue_subscribe_claim(
                &req.queue,
                &resolved_group,
                &req.consumer,
                claim_limit,
                caller.clone(),
            )
            .await
        {
            Ok(pair) => pair,
            Err(err) => {
                if let Ok(ef) = fail(err) {
                    let _ = out_tx.send_frame(ef).await;
                }
                subs.remove(sid);
                return;
            }
        };

        if !delivered.is_empty() {
            consecutive_empty = 0;
            let count = delivered.len() as u32;
            state.consume_credits(count);
            let wire_msgs: Vec<BinaryDeliveredMessage> = delivered
                .into_iter()
                .map(|m| BinaryDeliveredMessage {
                    message_id: m.message_id,
                    delivery_count: m.delivery_count,
                    delivery_id: m.delivery_id,
                    payload: value_to_binary_payload(m.payload),
                })
                .collect();
            let Ok(payload) = encode_queue_push_batch_event(&wire_msgs) else {
                subs.remove(sid);
                return;
            };
            let Ok(push_frame) =
                build_stream_frame(corr_id, sid, MessageKind::QueueEventPush, payload)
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

        // Queue currently empty: park asynchronously until a push wakes us,
        // a delayed message matures, or the client cancels the stream.
        // In clustered mode, another cluster node may push to the queue owner
        // without triggering this node's local `QueueWaitRegistry`, so bound
        // the park horizon with a smooth adaptive remote-wake interval.
        let max_park = if is_clustered {
            crate::runtime::impl_queue::clustered_wait_poll_interval(consecutive_empty)
        } else {
            IDLE_RECHECK
        };
        consecutive_empty = consecutive_empty.saturating_add(1);
        let park_horizon = match next_available_at_ns {
            Some(at_ns) => {
                let now_ns = crate::utils::now_unix_nanos().min(u128::from(u64::MAX)) as u64;
                if at_ns <= now_ns {
                    Instant::now()
                } else {
                    Instant::now() + Duration::from_nanos(at_ns - now_ns).min(max_park)
                }
            }
            None => Instant::now() + max_park,
        };

        let cancel_fut = state.cancel_notify.notified();
        tokio::pin!(cancel_fut);
        if state.is_cancelled() {
            break;
        }
        tokio::select! {
            outcome = registry.wait_until_async(&waiter, park_horizon) => {
                match outcome {
                    WaitOutcome::Cancelled => break,
                    WaitOutcome::Woken => consecutive_empty = 0,
                    WaitOutcome::Timeout => {}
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::wire::redwire::start_redwire_listener_on;
    use reddb_wire::redwire::{
        build_auth_response_anonymous_payload, build_client_hello_frame, build_query_frame,
        build_request_frame, decode_queue_ack_ok, decode_queue_push_batch_event,
        decode_queue_push_ok, encode_frame, encode_queue_ack, encode_queue_push,
        encode_queue_subscribe, read_frame_async, BinaryQueuePayload, BinaryQueueSide,
        QueueAckRequest, QueuePushRequest, QueueSubscribeRequest, REDWIRE_MAGIC,
    };
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};

    async fn connect_anonymous(addr: std::net::SocketAddr) -> TcpStream {
        let mut s = TcpStream::connect(addr).await.expect("connect");
        s.write_all(&[REDWIRE_MAGIC, 0x01]).await.expect("magic");
        let hello = build_client_hello_frame(1, ["anonymous"], 0, None).expect("hello");
        s.write_all(&encode_frame(&hello))
            .await
            .expect("send hello");
        let ack = read_frame_async(&mut s).await.expect("hello ack");
        assert_eq!(ack.kind, MessageKind::HelloAck);
        let auth = build_request_frame(
            2,
            MessageKind::AuthResponse,
            build_auth_response_anonymous_payload(),
        )
        .expect("auth");
        s.write_all(&encode_frame(&auth)).await.expect("send auth");
        let auth_ok = read_frame_async(&mut s).await.expect("auth ok");
        assert_eq!(auth_ok.kind, MessageKind::AuthOk);
        s
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn redwire_binary_queue_push_credit_subscribe_ack_refill_and_cancel() {
        let rt = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt"));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let rt_srv = Arc::clone(&rt);
        let server = tokio::spawn(async move {
            let _ = start_redwire_listener_on(listener, rt_srv).await;
        });

        let mut client = connect_anonymous(addr).await;

        // Create a VOLATILE-lease queue + consumer group via standard Query frame.
        for (cid, sql) in [
            (10, "CREATE QUEUE qstream LEASE_DURABILITY VOLATILE"),
            (11, "QUEUE GROUP CREATE qstream workers"),
        ] {
            let f = build_query_frame(cid, sql).expect("query");
            client.write_all(&encode_frame(&f)).await.expect("write");
            let r = read_frame_async(&mut client).await.expect("reply");
            assert_eq!(r.kind, MessageKind::Result, "sql failed: {sql}");
        }

        // Push 6 messages using Express Binary QueuePush (zero RQL parsing).
        let push_payload = encode_queue_push(&QueuePushRequest {
            queue: "qstream".into(),
            side: BinaryQueueSide::Right,
            payloads: (0..6)
                .map(|i| BinaryQueuePayload::Text(format!("job-{i}")))
                .collect(),
        })
        .expect("encode push");
        let push_frame =
            build_request_frame(12, MessageKind::QueuePush, push_payload).expect("push frame");
        client
            .write_all(&encode_frame(&push_frame))
            .await
            .expect("send push");
        let push_ok = read_frame_async(&mut client).await.expect("push ok");
        assert_eq!(push_ok.kind, MessageKind::BulkOk);
        let pushed_ids = decode_queue_push_ok(&push_ok.payload).expect("decode ids");
        assert_eq!(pushed_ids.len(), 6);

        // Open credit-based push subscription: prefetch=4, max_batch=2 on stream_id=7.
        let sub_payload = encode_queue_subscribe(&QueueSubscribeRequest {
            queue: "qstream".into(),
            group: "workers".into(),
            consumer: "c0".into(),
            prefetch_credits: 4,
            max_batch: 2,
        })
        .expect("encode sub");
        let sub_frame =
            build_stream_frame(13, 7, MessageKind::QueueSubscribe, sub_payload).expect("sub frame");
        client
            .write_all(&encode_frame(&sub_frame))
            .await
            .expect("send sub");

        let open_ack = read_frame_async(&mut client).await.expect("open ack");
        assert_eq!(open_ack.kind, MessageKind::OpenAck);
        assert_eq!(open_ack.stream_id, 7);

        // Server pushes 2 batches of 2 (4 messages = prefetch budget) immediately without polling.
        let b1 = read_frame_async(&mut client).await.expect("batch 1");
        assert_eq!(b1.kind, MessageKind::QueueEventPush);
        assert_eq!(b1.stream_id, 7);
        let msgs1 = decode_queue_push_batch_event(&b1.payload).expect("decode b1");
        assert_eq!(msgs1.len(), 2);

        let b2 = read_frame_async(&mut client).await.expect("batch 2");
        assert_eq!(b2.kind, MessageKind::QueueEventPush);
        let msgs2 = decode_queue_push_batch_event(&b2.payload).expect("decode b2");
        assert_eq!(msgs2.len(), 2);

        // At 0 credits, server must NOT push batch 3 yet!
        assert!(
            tokio::time::timeout(Duration::from_millis(80), read_frame_async(&mut client))
                .await
                .is_err(),
            "subscription must respect zero prefetch credits"
        );

        // ACK batch 1 + batch 2 with auto_refill_credits=true on stream_id=7 ->
        // server immediately pushes remaining 2 messages (batch 3) with zero poll RTT!
        let ack_ids: Vec<u64> = msgs1
            .iter()
            .chain(msgs2.iter())
            .map(|m| m.message_id)
            .collect();
        let ack_payload = encode_queue_ack(&QueueAckRequest {
            queue: "qstream".into(),
            group: "workers".into(),
            message_ids: ack_ids,
            auto_refill_credits: true,
        })
        .expect("encode ack");
        let ack_frame =
            build_stream_frame(14, 7, MessageKind::QueueAck, ack_payload).expect("ack frame");
        client
            .write_all(&encode_frame(&ack_frame))
            .await
            .expect("send ack");

        // Receive BulkOk + pushed batch 3 (order between ack reply and async push can interleave).
        let mut got_ack_ok = false;
        let mut msgs3 = Vec::new();
        for _ in 0..2 {
            let f = tokio::time::timeout(Duration::from_secs(3), read_frame_async(&mut client))
                .await
                .expect("timely reply/push")
                .expect("frame");
            match f.kind {
                MessageKind::BulkOk => {
                    assert_eq!(decode_queue_ack_ok(&f.payload).expect("ack ok"), 4);
                    got_ack_ok = true;
                }
                MessageKind::QueueEventPush => {
                    msgs3 = decode_queue_push_batch_event(&f.payload).expect("decode b3");
                }
                other => panic!("unexpected frame: {other:?}"),
            }
        }
        assert!(got_ack_ok);
        assert_eq!(msgs3.len(), 2);

        let all_payloads: Vec<String> = msgs1
            .iter()
            .chain(msgs2.iter())
            .chain(msgs3.iter())
            .map(|m| match &m.payload {
                BinaryQueuePayload::Text(s) => s.clone(),
                other => panic!("unexpected payload: {other:?}"),
            })
            .collect();
        assert_eq!(
            all_payloads,
            vec!["job-0", "job-1", "job-2", "job-3", "job-4", "job-5"]
        );

        // ACK final 2 messages and cancel subscription cleanly.
        let ack2 = build_stream_frame(
            15,
            7,
            MessageKind::QueueAck,
            encode_queue_ack(&QueueAckRequest {
                queue: "qstream".into(),
                group: "workers".into(),
                message_ids: msgs3.iter().map(|m| m.message_id).collect(),
                auto_refill_credits: false,
            })
            .expect("ack2"),
        )
        .expect("ack2 frame");
        client
            .write_all(&encode_frame(&ack2))
            .await
            .expect("send ack2");
        let ack2_ok = read_frame_async(&mut client).await.expect("ack2 ok");
        assert_eq!(ack2_ok.kind, MessageKind::BulkOk);

        let cancel =
            build_stream_frame(16, 7, MessageKind::StreamCancel, Vec::new()).expect("cancel");
        client
            .write_all(&encode_frame(&cancel))
            .await
            .expect("send cancel");
        let end = tokio::time::timeout(Duration::from_secs(3), read_frame_async(&mut client))
            .await
            .expect("stream end")
            .expect("frame");
        assert_eq!(end.kind, MessageKind::StreamEnd);
        assert_eq!(end.stream_id, 7);

        let len_res = rt.execute_query("QUEUE LEN qstream").expect("len");
        assert_eq!(
            len_res.result.records[0].get("len"),
            Some(&Value::UnsignedInteger(0))
        );
        server.abort();
    }

    #[test]
    fn clustered_wait_poll_interval_scales_smoothly_and_caps_at_50ms() {
        use crate::runtime::impl_queue::clustered_wait_poll_interval;
        assert_eq!(clustered_wait_poll_interval(0), Duration::from_millis(2));
        assert_eq!(clustered_wait_poll_interval(4), Duration::from_millis(2));
        assert_eq!(clustered_wait_poll_interval(5), Duration::from_millis(5));
        assert_eq!(clustered_wait_poll_interval(19), Duration::from_millis(5));
        assert_eq!(clustered_wait_poll_interval(20), Duration::from_millis(15));
        assert_eq!(clustered_wait_poll_interval(59), Duration::from_millis(15));
        assert_eq!(clustered_wait_poll_interval(60), Duration::from_millis(50));
        assert_eq!(
            clustered_wait_poll_interval(u32::MAX),
            Duration::from_millis(50)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queue_read_count_zero_validates_group_without_claiming_messages() {
        let rt = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt"));
        rt.execute_query("CREATE QUEUE qzero LEASE_DURABILITY VOLATILE")
            .expect("create queue");
        rt.execute_query("QUEUE GROUP CREATE qzero workers")
            .expect("create group");
        rt.execute_query("QUEUE PUSH qzero 'stay-ready'")
            .expect("push");

        // COUNT 0 validates queue + group with zero claims.
        let probe = rt
            .execute_query("QUEUE READ qzero GROUP workers CONSUMER c0 COUNT 0")
            .expect("count 0 probe");
        assert!(probe.result.records.is_empty());

        // Missing group still fails cleanly.
        let err = rt
            .execute_query("QUEUE READ qzero GROUP missing_grp CONSUMER c0 COUNT 0")
            .expect_err("missing group must fail");
        assert!(
            err.to_string().contains("missing_grp"),
            "unexpected error: {err}"
        );

        // Message must remain unclaimed and deliverable to the next real read.
        let real = rt
            .execute_query("QUEUE READ qzero GROUP workers CONSUMER c0 COUNT 1")
            .expect("real read");
        assert_eq!(real.result.records.len(), 1);
    }
}
