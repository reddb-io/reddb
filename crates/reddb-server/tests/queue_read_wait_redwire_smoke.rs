//! Issue #917 / PRD #915 — RedWire live queue-wait end-to-end tests.

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream as StdTcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use reddb_server::auth::enforcement_mode::PolicyEnforcementMode;
use reddb_server::auth::store::PrincipalRef;
use reddb_server::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
};
use reddb_server::server::RedDBServer;
use reddb_server::storage::query::unified::UnifiedRecord;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use reddb_wire::redwire::{
    build_auth_response_anonymous_payload, build_auth_response_bearer_payload,
    build_auth_response_frame, build_client_hello_frame, build_ping_frame, build_query_frame,
    build_queue_wait_open_frame, read_frame_async, write_frame_async, Frame, MessageKind,
    QueueWaitOpenRequest, MAX_KNOWN_MINOR_VERSION, REDWIRE_MAGIC,
};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::time::timeout;

const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(20);

struct ServerHandle {
    addr: SocketAddr,
    runtime: Arc<RedDBRuntime>,
    auth_store: Option<Arc<AuthStore>>,
    _join: tokio::task::JoinHandle<()>,
}

async fn start_server_opts(with_auth: bool) -> ServerHandle {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
    let auth_store = with_auth.then(|| {
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            ..Default::default()
        }));
        store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        store.create_user("admin", "p", Role::Admin).unwrap();
        store.create_user("alice", "p", Role::Write).unwrap();
        runtime.set_auth_store(Arc::clone(&store));
        store
    });
    let rt = runtime.clone();
    let join = tokio::spawn(async move {
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(listener, rt).await;
    });
    ServerHandle {
        addr,
        runtime,
        auth_store,
        _join: join,
    }
}

async fn start_jobs_server() -> ServerHandle {
    let server = start_server_opts(false).await;
    server
        .runtime
        .execute_query("CREATE QUEUE jobs")
        .expect("create queue");
    server
        .runtime
        .execute_query("QUEUE GROUP CREATE jobs workers")
        .expect("create group");
    server
}

fn attach_policy(store: &AuthStore, principal: UserId, id: &str, statements: &str) {
    let policy = format!(r#"{{"id":"{id}","version":1,"statements":{statements}}}"#);
    store
        .put_policy(reddb_server::auth::policies::Policy::from_json_str(&policy).unwrap())
        .unwrap();
    store
        .attach_policy(PrincipalRef::User(principal), id)
        .unwrap();
}

async fn read_frame(stream: &mut TcpStream) -> Frame {
    timeout(EXCHANGE_TIMEOUT, read_frame_async(stream))
        .await
        .expect("frame within budget")
        .expect("read frame")
}

async fn write_frame(stream: &mut TcpStream, frame: &Frame) {
    write_frame_async(stream, frame).await.expect("write frame");
}

fn scrape_metrics(runtime: &RedDBRuntime) -> String {
    let server = RedDBServer::new(runtime.clone());
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind metrics listener");
    let addr = listener.local_addr().expect("metrics addr");
    let handle = thread::spawn(move || server.serve_one_on(listener));
    let mut stream = StdTcpStream::connect(addr).expect("connect metrics");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set metrics read timeout");
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .expect("write metrics request");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("read metrics response");
    handle
        .join()
        .expect("metrics server joined")
        .expect("metrics served");
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "metrics scrape got {response:?}"
    );
    response
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default()
}

fn assert_wait_metrics(runtime: &RedDBRuntime, lines: &[&str]) {
    let body = scrape_metrics(runtime);
    for line in lines {
        assert!(
            body.lines().any(|c| c == *line),
            "missing metric line {line:?}. body:\n{body}"
        );
    }
}

async fn connect_and_handshake(addr: SocketAddr, bearer: Option<&str>) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream
        .write_all(&[REDWIRE_MAGIC, MAX_KNOWN_MINOR_VERSION])
        .await
        .unwrap();
    let method = if bearer.is_some() {
        "bearer"
    } else {
        "anonymous"
    };
    write_frame(
        &mut stream,
        &build_client_hello_frame(1, [method], 0, Some("redwire-smoke")).expect("hello frame"),
    )
    .await;
    assert_eq!(read_frame(&mut stream).await.kind, MessageKind::HelloAck);
    let payload = match bearer {
        Some(tok) => build_auth_response_bearer_payload(tok),
        None => build_auth_response_anonymous_payload(),
    };
    write_frame(
        &mut stream,
        &build_auth_response_frame(2, payload).expect("auth frame"),
    )
    .await;
    assert_eq!(read_frame(&mut stream).await.kind, MessageKind::AuthOk);
    stream
}

fn queue_wait_open(
    correlation_id: u64,
    stream_id: u16,
    queue: &str,
    consumer: &str,
    wait_ms: u64,
) -> Frame {
    build_queue_wait_open_frame(
        correlation_id,
        stream_id,
        &QueueWaitOpenRequest {
            queue: queue.to_string(),
            group: Some("workers".to_string()),
            consumer: consumer.to_string(),
            count: 1,
            wait_ms,
        },
    )
    .expect("queue wait open frame")
}

fn text(row: &UnifiedRecord, key: &str) -> String {
    match row.get(key) {
        Some(Value::Text(s)) => s.to_string(),
        other => panic!("expected text field {key}, got {other:?}"),
    }
}

fn uint(row: &UnifiedRecord, key: &str) -> u64 {
    match row.get(key) {
        Some(Value::UnsignedInteger(u)) => *u,
        Some(Value::Integer(i)) => *i as u64,
        other => panic!("expected uint field {key}, got {other:?}"),
    }
}

fn wait_count(rows: &[((String, String), u64)], scope: &str, queue: &str) -> u64 {
    rows.iter()
        .find(|((s, q), _)| s == scope && q == queue)
        .map(|(_, n)| *n)
        .unwrap_or(0)
}

async fn wait_for_waiters(runtime: &RedDBRuntime, scope: &str, queue: &str, target: u64) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if wait_count(
            &runtime.queue_telemetry_snapshot().wait_started,
            scope,
            queue,
        ) >= target
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let got = wait_count(
        &runtime.queue_telemetry_snapshot().wait_started,
        scope,
        queue,
    );
    panic!("waiters never registered for ({scope}, {queue}); got {got}");
}

#[tokio::test(flavor = "current_thread")]
async fn wait_opened_then_post_open_push_is_delivered() {
    let server = start_jobs_server().await;
    let mut client = connect_and_handshake(server.addr, None).await;
    write_frame(&mut client, &queue_wait_open(77, 3, "jobs", "c1", 5000)).await;

    tokio::time::sleep(Duration::from_millis(150)).await;
    server
        .runtime
        .execute_query("QUEUE PUSH jobs 'hello-live'")
        .expect("push");

    let push = read_frame(&mut client).await;
    assert_eq!(push.kind, MessageKind::QueueEventPush);
    assert_eq!((push.stream_id, push.correlation_id), (3, 77));
    let body = String::from_utf8(push.payload).expect("utf8 payload");
    assert!(
        body.contains("hello-live") && body.contains("\"message_id\""),
        "got {body}"
    );
    assert_wait_metrics(
        &server.runtime,
        &[
            "queue_wait_started_total{queue=\"jobs\",scope=\"\"} 1",
            "queue_wait_woken_total{queue=\"jobs\",scope=\"\"} 1",
            "queue_wait_duration_ms_count{queue=\"jobs\",scope=\"\"} 1",
        ],
    );
}

#[tokio::test(flavor = "current_thread")]
async fn native_waiters_do_not_consume_execution_workers() {
    let server = start_jobs_server().await;
    let execution_limits =
        RedDBServer::new(server.runtime.as_ref().clone()).with_http_execution_workers(2);
    let mut waiter_one = connect_and_handshake(server.addr, None).await;
    let mut waiter_two = connect_and_handshake(server.addr, None).await;
    write_frame(
        &mut waiter_one,
        &queue_wait_open(101, 1, "jobs", "worker1", 5_000),
    )
    .await;
    write_frame(
        &mut waiter_two,
        &queue_wait_open(102, 2, "jobs", "worker2", 5_000),
    )
    .await;
    wait_for_waiters(&server.runtime, "", "jobs", 2).await;

    assert_eq!(execution_limits.http_execution_workers(), 2);
    assert_eq!(execution_limits.http_execution_active(), 0);

    let mut query_client = connect_and_handshake(server.addr, None).await;
    write_frame(
        &mut query_client,
        &build_query_frame(103, "QUEUE LEN jobs").unwrap(),
    )
    .await;
    let response = timeout(Duration::from_secs(1), read_frame_async(&mut query_client))
        .await
        .expect("normal query must not wait behind live queue waiters")
        .expect("read query response");
    assert_eq!(
        (response.kind, response.correlation_id),
        (MessageKind::Result, 103)
    );

    server.runtime.queue_wait_registry().cancel_all();
    let _ = read_frame(&mut waiter_one).await;
    let _ = read_frame(&mut waiter_two).await;
    server.runtime.queue_wait_registry().reset_cancelled();
}

#[test]
fn redwire_wait_outcomes_do_not_emit_audit_or_operator_events() {
    let path = std::path::Path::new(&std::env::var("CARGO_MANIFEST_DIR").unwrap())
        .join("src/runtime/impl_queue.rs");
    let source = std::fs::read_to_string(&path).unwrap();
    let after_sig = &source[source.find("async fn redwire_queue_wait_json").unwrap()..];
    let open = after_sig.find('{').unwrap();
    let (mut depth, mut end) = (0i32, open);
    for (i, ch) in after_sig[open..].char_indices() {
        match ch {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    end = open + i + 1;
                    break;
                }
            }
            _ => {}
        }
    }
    let body = &after_sig[..end];
    for forbidden in ["OperatorEvent", "emit_global", "AuditValue"] {
        assert!(
            !body.contains(forbidden),
            "redwire_queue_wait_json must not reference {forbidden}"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn multiple_waiters_single_delivery_uses_normal_arbitration() {
    let server = start_jobs_server().await;
    let mut client = connect_and_handshake(server.addr, None).await;
    for i in 0..5u16 {
        write_frame(
            &mut client,
            &queue_wait_open(100 + u64::from(i), i + 1, "jobs", &format!("c{i}"), 700),
        )
        .await;
    }
    wait_for_waiters(&server.runtime, "", "jobs", 5).await;
    server
        .runtime
        .execute_query("QUEUE PUSH jobs 'one'")
        .expect("push");

    let (mut pushed, mut timed_out) = (0usize, 0usize);
    for _ in 0..5 {
        let frame = read_frame(&mut client).await;
        match frame.kind {
            MessageKind::QueueEventPush => {
                pushed += 1;
                let body = String::from_utf8(frame.payload).expect("utf8 payload");
                assert!(body.contains("one"), "delivery body was {body}");
            }
            MessageKind::QueueWaitTimeout => timed_out += 1,
            other => panic!("unexpected wait outcome frame: {other:?}"),
        }
    }
    assert_eq!((pushed, timed_out), (1, 4));
    let snap = server.runtime.queue_telemetry_snapshot();
    assert_eq!(wait_count(&snap.wait_started, "", "jobs"), 5);
    assert_eq!(wait_count(&snap.wait_woken, "", "jobs"), 1);
    assert_eq!(wait_count(&snap.wait_timed_out, "", "jobs"), 4);
}

#[tokio::test(flavor = "current_thread")]
async fn redwire_delivery_preserves_ack_nack_and_dlq_lifecycle() {
    let server = start_server_opts(false).await;
    server
        .runtime
        .execute_query("CREATE QUEUE jobs WITH DLQ failed_jobs MAX_ATTEMPTS 1")
        .expect("create queue");
    server
        .runtime
        .execute_query("QUEUE GROUP CREATE jobs workers")
        .expect("create group");
    let mut client = connect_and_handshake(server.addr, None).await;

    write_frame(
        &mut client,
        &queue_wait_open(200, 20, "jobs", "ack_worker", 700),
    )
    .await;
    wait_for_waiters(&server.runtime, "", "jobs", 1).await;
    server
        .runtime
        .execute_query("QUEUE PUSH jobs 'ack-me'")
        .expect("push ack");
    let ack_delivery = read_frame(&mut client).await;
    assert_eq!(ack_delivery.kind, MessageKind::QueueEventPush);
    let ack_body: serde_json::Value = serde_json::from_slice(&ack_delivery.payload).unwrap();
    let ack_id = ack_body["message_id"].as_str().expect("message_id");
    server
        .runtime
        .execute_query(&format!("QUEUE ACK jobs GROUP workers '{ack_id}'"))
        .expect("ack");
    let empty = server
        .runtime
        .execute_query("QUEUE READ jobs GROUP workers CONSUMER verifier COUNT 1")
        .expect("read after ack");
    assert!(
        empty.result.records.is_empty(),
        "ACK must retire the RedWire-delivered message"
    );

    write_frame(
        &mut client,
        &queue_wait_open(201, 21, "jobs", "nack_worker", 700),
    )
    .await;
    wait_for_waiters(&server.runtime, "", "jobs", 2).await;
    server
        .runtime
        .execute_query("QUEUE PUSH jobs 'retry-me'")
        .expect("push retry");
    let first = read_frame(&mut client).await;
    assert_eq!(first.kind, MessageKind::QueueEventPush);
    let first_body: serde_json::Value = serde_json::from_slice(&first.payload).unwrap();
    let retry_id = first_body["message_id"].as_str().expect("message_id");
    server
        .runtime
        .execute_query(&format!("QUEUE NACK jobs GROUP workers '{retry_id}'"))
        .expect("nack moves to dlq");

    assert_eq!(
        uint(
            &server
                .runtime
                .execute_query("QUEUE LEN jobs")
                .unwrap()
                .result
                .records[0],
            "len"
        ),
        0
    );
    assert_eq!(
        uint(
            &server
                .runtime
                .execute_query("QUEUE LEN failed_jobs")
                .unwrap()
                .result
                .records[0],
            "len"
        ),
        1
    );
    let dlq_peek = server
        .runtime
        .execute_query("QUEUE PEEK failed_jobs")
        .unwrap();
    assert_eq!(dlq_peek.result.records.len(), 1);
    assert_eq!(text(&dlq_peek.result.records[0], "payload"), "retry-me");
}

#[tokio::test(flavor = "current_thread")]
async fn authz_denial_and_tenant_scope_apply_to_redwire_wait() {
    let server = start_server_opts(true).await;
    let store = server.auth_store.as_ref().expect("auth store");
    set_current_auth_identity("admin".to_string(), Role::Admin);
    server.runtime.execute_query("CREATE QUEUE jobs").unwrap();
    server
        .runtime
        .execute_query("QUEUE GROUP CREATE jobs workers")
        .unwrap();
    clear_current_auth_identity();

    let session = store.authenticate("alice", "p").expect("login");
    attach_policy(
        store,
        UserId::platform("alice"),
        "alice-peek-only",
        r#"[{"effect":"allow","actions":["queue:peek"],"resources":["queue:jobs"]}]"#,
    );
    let mut denied = connect_and_handshake(server.addr, Some(&session.token)).await;
    write_frame(&mut denied, &queue_wait_open(300, 30, "jobs", "alice", 700)).await;
    let err = read_frame(&mut denied).await;
    assert_eq!(err.kind, MessageKind::StreamError);
    let body = String::from_utf8(err.payload).expect("utf8 payload");
    for needle in [
        "queue_wait_failed",
        "action=`queue:read`",
        "denied by IAM policy",
    ] {
        assert!(body.contains(needle), "missing {needle} in {body}");
    }

    store
        .create_user_in_tenant(Some("acme"), "tenant_alice", "p", Role::Write)
        .unwrap();
    attach_policy(
        store,
        UserId::scoped("acme", "tenant_alice"),
        "tenant-queue-read",
        r#"[{"effect":"allow","actions":["queue:read"],"resources":["queue:jobs"]}]"#,
    );
    let tenant_session = store
        .authenticate_in_tenant(Some("acme"), "tenant_alice", "p")
        .unwrap();
    let mut scoped = connect_and_handshake(server.addr, Some(&tenant_session.token)).await;
    write_frame(
        &mut scoped,
        &queue_wait_open(301, 31, "jobs", "tenant_alice", 700),
    )
    .await;
    assert_eq!(
        read_frame(&mut scoped).await.kind,
        MessageKind::QueueWaitTimeout
    );

    let snap = server.runtime.queue_telemetry_snapshot();
    assert_eq!(wait_count(&snap.wait_started, "acme", "jobs"), 1);
    assert_eq!(wait_count(&snap.wait_started, "", "jobs"), 0);
    clear_current_tenant();
}

#[tokio::test(flavor = "current_thread")]
async fn wait_times_out_with_distinct_frame() {
    let server = start_jobs_server().await;
    let mut client = connect_and_handshake(server.addr, None).await;
    let started = Instant::now();
    write_frame(&mut client, &queue_wait_open(42, 9, "jobs", "c1", 300)).await;

    let frame = read_frame(&mut client).await;
    let elapsed = started.elapsed();
    assert_eq!(frame.kind, MessageKind::QueueWaitTimeout);
    assert_eq!((frame.stream_id, frame.correlation_id), (9, 42));
    let body = String::from_utf8(frame.payload).expect("utf8 payload");
    assert!(body.contains("\"outcome\":\"timeout\""), "got {body}");
    assert!(elapsed >= Duration::from_millis(250), "elapsed={elapsed:?}");

    write_frame(&mut client, &build_ping_frame(43).expect("ping frame")).await;
    assert_eq!(read_frame(&mut client).await.kind, MessageKind::Pong);
    assert_eq!(
        server
            .runtime
            .queue_wait_registry()
            .live_waiters("", "jobs"),
        0
    );
    assert_wait_metrics(
        &server.runtime,
        &[
            "queue_wait_started_total{queue=\"jobs\",scope=\"\"} 1",
            "queue_wait_timed_out_total{queue=\"jobs\",scope=\"\"} 1",
            "queue_wait_duration_ms_count{queue=\"jobs\",scope=\"\"} 1",
        ],
    );
}

#[tokio::test(flavor = "current_thread")]
async fn wait_cancelled_records_prometheus_counter() {
    let server = start_jobs_server().await;
    let mut client = connect_and_handshake(server.addr, None).await;
    write_frame(&mut client, &queue_wait_open(66, 13, "jobs", "c1", 5000)).await;

    tokio::time::sleep(Duration::from_millis(100)).await;
    server.runtime.queue_wait_registry().cancel_all();

    let err = read_frame(&mut client).await;
    assert_eq!(err.kind, MessageKind::StreamError);
    assert_eq!((err.stream_id, err.correlation_id), (13, 66));
    let body = String::from_utf8(err.payload).expect("utf8 payload");
    assert!(body.contains("queue_wait_cancelled"), "got {body}");
    assert_wait_metrics(
        &server.runtime,
        &[
            "queue_wait_started_total{queue=\"jobs\",scope=\"\"} 1",
            "queue_wait_cancelled_total{queue=\"jobs\",scope=\"\"} 1",
            "queue_wait_duration_ms_count{queue=\"jobs\",scope=\"\"} 1",
        ],
    );
    server.runtime.queue_wait_registry().reset_cancelled();
}

#[tokio::test(flavor = "current_thread")]
async fn wake_all_waiters_record_prometheus_counters() {
    let server = start_jobs_server().await;
    let mut c1 = connect_and_handshake(server.addr, None).await;
    let mut c2 = connect_and_handshake(server.addr, None).await;
    write_frame(&mut c1, &queue_wait_open(81, 21, "jobs", "c1", 5000)).await;
    write_frame(&mut c2, &queue_wait_open(82, 22, "jobs", "c2", 5000)).await;

    tokio::time::sleep(Duration::from_millis(100)).await;
    server
        .runtime
        .execute_query("QUEUE PUSH jobs 'first-live'")
        .expect("push first");
    server
        .runtime
        .execute_query("QUEUE PUSH jobs 'second-live'")
        .expect("push second");

    let (first, second) = tokio::join!(read_frame(&mut c1), read_frame(&mut c2));
    assert_eq!(
        (first.kind, second.kind),
        (MessageKind::QueueEventPush, MessageKind::QueueEventPush)
    );
    assert_wait_metrics(
        &server.runtime,
        &[
            "queue_wait_started_total{queue=\"jobs\",scope=\"\"} 2",
            "queue_wait_woken_total{queue=\"jobs\",scope=\"\"} 2",
            "queue_wait_duration_ms_count{queue=\"jobs\",scope=\"\"} 2",
        ],
    );
}

#[tokio::test(flavor = "current_thread")]
async fn wait_above_server_cap_is_rejected() {
    let server = start_jobs_server().await;
    let mut client = connect_and_handshake(server.addr, None).await;
    let started = Instant::now();
    write_frame(
        &mut client,
        &queue_wait_open(55, 11, "jobs", "c1", 3_600_000),
    )
    .await;

    let err = read_frame(&mut client).await;
    let elapsed = started.elapsed();
    assert_eq!(err.kind, MessageKind::StreamError);
    assert_eq!((err.stream_id, err.correlation_id), (11, 55));
    let body = String::from_utf8(err.payload).expect("utf8 payload");
    for needle in ["queue_wait_exceeds_cap", "queue.max_wait_ms", "60000"] {
        assert!(body.contains(needle), "missing {needle} in {body}");
    }
    assert!(elapsed < Duration::from_secs(2), "elapsed={elapsed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_shutdown_mid_wait_emits_distinct_cancellation_error() {
    let server = start_jobs_server().await;
    let mut client = connect_and_handshake(server.addr, None).await;
    write_frame(&mut client, &queue_wait_open(91, 4, "jobs", "c1", 5000)).await;

    tokio::time::sleep(Duration::from_millis(150)).await;
    server.runtime.queue_wait_registry().cancel_all();

    let frame = read_frame(&mut client).await;
    assert_eq!(frame.kind, MessageKind::StreamError);
    assert_eq!((frame.stream_id, frame.correlation_id), (4, 91));
    let body = String::from_utf8(frame.payload).expect("utf8 payload");
    assert!(body.contains("queue_wait_cancelled"), "got {body}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connection_close_mid_wait_releases_registry_slot() {
    let server = start_jobs_server().await;
    let mut client = connect_and_handshake(server.addr, None).await;
    write_frame(&mut client, &queue_wait_open(55, 6, "jobs", "c1", 30_000)).await;

    let registry = server.runtime.queue_wait_registry();
    let mut parked = false;
    for _ in 0..200 {
        if registry.live_waiters("", "jobs") == 1 {
            parked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(parked, "waiter should be parked before we close the socket");
    drop(client);

    let mut released = false;
    for _ in 0..300 {
        if registry.live_waiters("", "jobs") == 0 {
            released = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        released,
        "closing the connection must abort the parked wait"
    );
}
