#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use runtime_ext::RuntimeTestExt;
use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream as StdTcpStream};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use reddb_server::auth::enforcement_mode::PolicyEnforcementMode;
use reddb_server::auth::store::PrincipalRef;
use reddb_server::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
};
use reddb_server::server::RedDBServer;
use reddb_server::storage::query::unified::UnifiedRecord;
use reddb_server::RedDBRuntime;
use reddb_types::Value;
use reddb_wire::redwire::{
    build_auth_response_anonymous_payload, build_auth_response_bearer_payload,
    build_auth_response_frame, build_client_hello_frame, build_ping_frame, build_query_frame,
    build_queue_wait_open_frame, build_stream_frame, decode_queue_push_batch_event,
    encode_queue_subscribe, read_frame_async, write_frame_async, BinaryQueuePayload, Frame,
    MessageKind, QueueSubscribeRequest, QueueWaitOpenRequest, MAX_KNOWN_MINOR_VERSION,
    REDWIRE_MAGIC,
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

async fn start_server() -> ServerHandle {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Arc::new(RedDBRuntime::in_memory().unwrap());
    let rt = runtime.clone();
    let join = tokio::spawn(async move {
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(listener, rt).await;
    });
    ServerHandle {
        addr,
        runtime,
        auth_store: None,
        _join: join,
    }
}

async fn start_auth_server() -> ServerHandle {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = Arc::new(RedDBRuntime::in_memory().unwrap());
    let auth = AuthConfig {
        enabled: true,
        ..Default::default()
    };
    let store = Arc::new(AuthStore::new(auth));
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    store.create_user("admin", "p", Role::Admin).unwrap();
    store.create_user("alice", "p", Role::Write).unwrap();
    runtime.set_auth_store(Arc::clone(&store));
    let rt = runtime.clone();
    let join = tokio::spawn(async move {
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(listener, rt).await;
    });
    ServerHandle {
        addr,
        runtime,
        auth_store: Some(store),
        _join: join,
    }
}

fn as_user<T>(name: &str, role: Role, f: impl FnOnce() -> T) -> T {
    set_current_auth_identity(name.to_string(), role);
    let out = f();
    clear_current_auth_identity();
    out
}

fn attach_policy(store: &AuthStore, principal: UserId, id: &str, statements: &str) {
    let policy = format!(
        r#"{{
        "id":"{id}",
        "version":1,
        "statements":{statements}
    }}"#
    );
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
        .expect("")
        .expect("")
}

async fn write_frame(stream: &mut TcpStream, frame: &Frame) {
    write_frame_async(stream, frame).await.expect("");
}

fn scrape_metrics(runtime: &RedDBRuntime) -> String {
    let server = RedDBServer::new(runtime.clone());
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().expect("");
    let handle = thread::spawn(move || server.serve_one_on(listener));

    let mut stream = StdTcpStream::connect(addr).expect("");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("");
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .expect("");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("");
    handle.join().expect("").expect("");
    assert!(response.starts_with("HTTP/1.1 200"));
    response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default()
}

fn assert_metric_line(body: &str, line: &str) {
    assert!(body.lines().any(|candidate| candidate == line));
}

fn read_redwire_wait_function_source() -> String {
    let manifest = std::env::var("CARGO_MANIFEST_DIR").expect("");
    let path = std::path::Path::new(&manifest).join("src/runtime/impl_queue.rs");
    let source =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {}", path.display(), e));

    let needle = "async fn redwire_queue_wait_json";
    let start = source.find(needle).unwrap_or_else(|| panic!("{needle}"));
    let after_sig = &source[start..];
    let open = after_sig.find('{').expect("");
    let mut depth = 0i32;
    let mut end = open;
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
    after_sig[..=end].to_string()
}

async fn connect_and_handshake(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("");
    stream.write_all(&[REDWIRE_MAGIC]).await.unwrap();
    stream.write_all(&[MAX_KNOWN_MINOR_VERSION]).await.unwrap();
    write_frame(
        &mut stream,
        &build_client_hello_frame(1, ["anonymous"], 0, Some("redwire-smoke")).expect(""),
    )
    .await;
    let ack = read_frame(&mut stream).await;
    assert_eq!(ack.kind, MessageKind::HelloAck);
    write_frame(
        &mut stream,
        &build_auth_response_frame(2, build_auth_response_anonymous_payload()).expect(""),
    )
    .await;
    let ok = read_frame(&mut stream).await;
    assert_eq!(ok.kind, MessageKind::AuthOk);
    stream
}

async fn connect_and_handshake_bearer(addr: SocketAddr, token: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("");
    stream.write_all(&[REDWIRE_MAGIC]).await.unwrap();
    stream.write_all(&[MAX_KNOWN_MINOR_VERSION]).await.unwrap();
    write_frame(
        &mut stream,
        &build_client_hello_frame(1, ["bearer"], 0, Some("redwire-smoke")).expect(""),
    )
    .await;
    let ack = read_frame(&mut stream).await;
    assert_eq!(ack.kind, MessageKind::HelloAck);
    write_frame(
        &mut stream,
        &build_auth_response_frame(2, build_auth_response_bearer_payload(token)).expect(""),
    )
    .await;
    let ok = read_frame(&mut stream).await;
    assert_eq!(ok.kind, MessageKind::AuthOk);
    stream
}

fn queue_wait_open(correlation_id: u64, stream_id: u16, queue: &str, consumer: &str) -> Frame {
    queue_wait_open_with(correlation_id, stream_id, queue, consumer, 1, 700)
}

fn queue_wait_open_with(
    correlation_id: u64,
    stream_id: u16,
    queue: &str,
    consumer: &str,
    count: usize,
    wait_ms: u64,
) -> Frame {
    build_queue_wait_open_frame(
        correlation_id,
        stream_id,
        &QueueWaitOpenRequest {
            queue: queue.to_string(),
            group: Some("workers".to_string()),
            consumer: consumer.to_string(),
            count,
            wait_ms,
        },
    )
    .expect("")
}

fn text(row: &UnifiedRecord, key: &str) -> String {
    match row.get(key) {
        Some(Value::Text(s)) => s.to_string(),
        other => panic!("{key} {other:?}"),
    }
}

fn uint(row: &UnifiedRecord, key: &str) -> u64 {
    match row.get(key) {
        Some(Value::UnsignedInteger(u)) => *u,
        Some(Value::Integer(i)) => *i as u64,
        other => panic!("{key} {other:?}"),
    }
}

fn wait_count(rows: &[((String, String), u64)], scope: &str, queue: &str) -> u64 {
    rows.iter()
        .find(|((s, q), _)| s == scope && q == queue)
        .map(|(_, n)| *n)
        .unwrap_or(0)
}

async fn wait_for_waiters(runtime: &RedDBRuntime, scope: &str, queue: &str, target: u64) {
    wait_for_waiters_within(runtime, scope, queue, target, Duration::from_secs(3)).await;
}

async fn wait_for_waiters_within(
    runtime: &RedDBRuntime,
    scope: &str,
    queue: &str,
    target: u64,
    budget: Duration,
) {
    let deadline = std::time::Instant::now() + budget;
    while std::time::Instant::now() < deadline {
        let snap = runtime.queue_telemetry_snapshot();
        if wait_count(&snap.wait_started, scope, queue) >= target {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let snap = runtime.queue_telemetry_snapshot();
    panic!(
        "{scope} {queue} {}",
        wait_count(&snap.wait_started, scope, queue)
    );
}

#[tokio::test(flavor = "current_thread")]
async fn wait_opened_then_post_open_push_is_delivered() {
    let server = start_server().await;
    server.runtime.exec("CREATE QUEUE jobs");
    server.runtime.exec("QUEUE GROUP CREATE jobs workers");

    let mut client = connect_and_handshake(server.addr).await;
    let open = queue_wait_open_with(77, 3, "jobs", "c1", 1, 5000);
    write_frame(&mut client, &open).await;
    wait_for_waiters(&server.runtime, "", "jobs", 1).await;
    server.runtime.exec("QUEUE PUSH jobs 'hello-live'");
    let push = read_frame(&mut client).await;
    assert_eq!(push.kind, MessageKind::QueueEventPush);
    assert_eq!(push.stream_id, 3);
    assert_eq!(push.correlation_id, 77);

    let body = String::from_utf8(push.payload.clone()).expect("");
    assert!(body.contains("hello-live"));
    assert!(body.contains("\"message_id\""));

    let metrics = scrape_metrics(&server.runtime);
    assert_metric_line(
        &metrics,
        "queue_wait_started_total{queue=\"jobs\",scope=\"\"} 1",
    );
    assert_metric_line(
        &metrics,
        "queue_wait_woken_total{queue=\"jobs\",scope=\"\"} 1",
    );
    assert_metric_line(
        &metrics,
        "queue_wait_duration_ms_count{queue=\"jobs\",scope=\"\"} 1",
    );
}

#[tokio::test(flavor = "current_thread")]
async fn native_waiters_do_not_consume_execution_workers() {
    let server = start_server().await;
    let execution_limits =
        RedDBServer::new(server.runtime.as_ref().clone()).with_http_execution_workers(2);
    server.runtime.exec("CREATE QUEUE jobs");
    server.runtime.exec("QUEUE GROUP CREATE jobs workers");

    let mut waiter_one = connect_and_handshake(server.addr).await;
    let mut waiter_two = connect_and_handshake(server.addr).await;
    write_frame(
        &mut waiter_one,
        &queue_wait_open_with(101, 1, "jobs", "worker1", 1, 5_000),
    )
    .await;
    write_frame(
        &mut waiter_two,
        &queue_wait_open_with(102, 2, "jobs", "worker2", 1, 5_000),
    )
    .await;
    wait_for_waiters(&server.runtime, "", "jobs", 2).await;

    assert_eq!(execution_limits.http_execution_workers(), 2);
    timeout(Duration::from_secs(1), async {
        while execution_limits.http_execution_active() != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("");

    let mut query_client = connect_and_handshake(server.addr).await;
    write_frame(
        &mut query_client,
        &build_query_frame(103, "QUEUE LEN jobs").expect(""),
    )
    .await;
    let response = timeout(Duration::from_secs(1), read_frame_async(&mut query_client))
        .await
        .expect("")
        .expect("");
    assert_eq!(response.kind, MessageKind::Result);
    assert_eq!(response.correlation_id, 103);

    server.runtime.queue_wait_registry().cancel_all();
    let _ = read_frame(&mut waiter_one).await;
    let _ = read_frame(&mut waiter_two).await;
    server.runtime.queue_wait_registry().reset_cancelled();
}

#[test]
fn redwire_wait_outcomes_do_not_emit_audit_or_operator_events() {
    let wait_fn_source = read_redwire_wait_function_source();
    assert!(!wait_fn_source.contains("OperatorEvent"));
    assert!(!wait_fn_source.contains("emit_global"));
    assert!(!wait_fn_source.contains("AuditValue"));
}

#[tokio::test(flavor = "current_thread")]
async fn multiple_waiters_single_delivery_uses_normal_arbitration() {
    let server = start_server().await;
    server.runtime.exec("CREATE QUEUE jobs");
    server.runtime.exec("QUEUE GROUP CREATE jobs workers");

    let mut client = connect_and_handshake(server.addr).await;
    let (wait_ms, registration) = if std::env::var_os("REDDB_TEST_WALL_BUDGETS").is_some() {
        (700, Duration::from_secs(3))
    } else {
        (15_000, EXCHANGE_TIMEOUT)
    };
    let mut pending = std::collections::BTreeSet::new();
    for i in 0..5u16 {
        let correlation = 100 + u64::from(i);
        pending.insert((correlation, i + 1));
        write_frame(
            &mut client,
            &queue_wait_open_with(correlation, i + 1, "jobs", &format!("c{i}"), 1, wait_ms),
        )
        .await;
    }
    wait_for_waiters_within(&server.runtime, "", "jobs", 5, registration).await;

    server.runtime.exec("QUEUE PUSH jobs 'one'");

    let mut pushed = 0usize;
    let mut timed_out = 0usize;
    for _ in 0..5 {
        let frame = read_frame(&mut client).await;
        assert!(pending.remove(&(frame.correlation_id, frame.stream_id)));
        match frame.kind {
            MessageKind::QueueEventPush => {
                pushed += 1;
                let body = String::from_utf8(frame.payload.clone()).expect("");
                assert!(body.contains("one"));
            }
            MessageKind::QueueWaitTimeout => timed_out += 1,
            other => panic!("{other:?}"),
        }
    }

    assert_eq!(pushed, 1);
    assert_eq!(timed_out, 4);
    let snap = server.runtime.queue_telemetry_snapshot();
    assert_eq!(wait_count(&snap.wait_started, "", "jobs"), 5);
    assert_eq!(wait_count(&snap.wait_woken, "", "jobs"), 1);
    assert_eq!(wait_count(&snap.wait_timed_out, "", "jobs"), 4);
}

#[tokio::test(flavor = "current_thread")]
async fn redwire_delivery_preserves_ack_nack_and_dlq_lifecycle() {
    let server = start_server().await;
    server
        .runtime
        .exec("CREATE QUEUE jobs WITH DLQ failed_jobs MAX_ATTEMPTS 1");
    server.runtime.exec("QUEUE GROUP CREATE jobs workers");

    let mut client = connect_and_handshake(server.addr).await;

    write_frame(&mut client, &queue_wait_open(200, 20, "jobs", "ack_worker")).await;
    wait_for_waiters(&server.runtime, "", "jobs", 1).await;
    server.runtime.exec("QUEUE PUSH jobs 'ack-me'");
    let ack_delivery = read_frame(&mut client).await;
    assert_eq!(ack_delivery.kind, MessageKind::QueueEventPush);
    let ack_body: serde_json::Value = serde_json::from_slice(&ack_delivery.payload).unwrap();
    let ack_id = ack_body["message_id"].as_str().expect("");
    server
        .runtime
        .exec(&format!("QUEUE ACK jobs GROUP workers '{ack_id}'"));
    let empty = server
        .runtime
        .exec("QUEUE READ jobs GROUP workers CONSUMER verifier COUNT 1");
    assert!(empty.result.records.is_empty());

    write_frame(
        &mut client,
        &queue_wait_open(201, 21, "jobs", "nack_worker"),
    )
    .await;
    wait_for_waiters(&server.runtime, "", "jobs", 2).await;
    server.runtime.exec("QUEUE PUSH jobs 'retry-me'");
    let first = read_frame(&mut client).await;
    assert_eq!(first.kind, MessageKind::QueueEventPush);
    let first_body: serde_json::Value = serde_json::from_slice(&first.payload).unwrap();
    let retry_id = first_body["message_id"].as_str().expect("");
    server
        .runtime
        .exec(&format!("QUEUE NACK jobs GROUP workers '{retry_id}'"));

    let main_len = server.runtime.exec("QUEUE LEN jobs");
    assert_eq!(uint(&main_len.result.records[0], "len"), 0);
    let dlq_len = server.runtime.exec("QUEUE LEN failed_jobs");
    assert_eq!(uint(&dlq_len.result.records[0], "len"), 1);
    let dlq_peek = server.runtime.exec("QUEUE PEEK failed_jobs");
    assert_eq!(dlq_peek.result.records.len(), 1);
    assert_eq!(text(&dlq_peek.result.records[0], "payload"), "retry-me");
}

#[tokio::test(flavor = "current_thread")]
async fn authz_denial_and_tenant_scope_apply_to_redwire_wait() {
    let server = start_auth_server().await;
    let store = server.auth_store.as_ref().expect("");
    as_user("admin", Role::Admin, || {
        server.runtime.exec("CREATE QUEUE jobs");
        server.runtime.exec("QUEUE GROUP CREATE jobs workers");
    });

    let session = store.authenticate("alice", "p").expect("");
    attach_policy(
        store,
        UserId::platform("alice"),
        "alice-peek-only",
        r#"[{"effect":"allow","actions":["queue:peek"],"resources":["queue:jobs"]}]"#,
    );
    let mut denied = connect_and_handshake_bearer(server.addr, &session.token).await;
    write_frame(&mut denied, &queue_wait_open(300, 30, "jobs", "alice")).await;
    let err = read_frame(&mut denied).await;
    assert_eq!(err.kind, MessageKind::StreamError);
    let body = String::from_utf8(err.payload.clone()).expect("");
    assert!(body.contains("queue_wait_failed"));
    assert!(body.contains("action=`queue:read`"));
    assert!(body.contains("denied by IAM policy"));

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
        .expect("");
    let mut scoped = connect_and_handshake_bearer(server.addr, &tenant_session.token).await;
    write_frame(
        &mut scoped,
        &queue_wait_open(301, 31, "jobs", "tenant_alice"),
    )
    .await;
    let timeout = read_frame(&mut scoped).await;
    assert_eq!(timeout.kind, MessageKind::QueueWaitTimeout);

    let snap = server.runtime.queue_telemetry_snapshot();
    assert_eq!(wait_count(&snap.wait_started, "acme", "jobs"), 1);
    assert_eq!(wait_count(&snap.wait_started, "", "jobs"), 0);
    clear_current_tenant();
}

#[tokio::test(flavor = "current_thread")]
async fn wait_times_out_with_distinct_frame() {
    let server = start_server().await;
    server.runtime.exec("CREATE QUEUE jobs");
    server.runtime.exec("QUEUE GROUP CREATE jobs workers");

    let mut client = connect_and_handshake(server.addr).await;
    let open = queue_wait_open_with(42, 9, "jobs", "c1", 1, 300);
    let started = std::time::Instant::now();
    write_frame(&mut client, &open).await;

    let timeout_frame = read_frame(&mut client).await;
    let elapsed = started.elapsed();
    assert_eq!(timeout_frame.kind, MessageKind::QueueWaitTimeout);
    assert_ne!(timeout_frame.kind, MessageKind::QueueEventPush);
    assert_ne!(timeout_frame.kind, MessageKind::StreamError);
    assert_eq!(timeout_frame.stream_id, 9);
    assert_eq!(timeout_frame.correlation_id, 42);
    let body = String::from_utf8(timeout_frame.payload.clone()).expect("");
    assert!(body.contains("\"outcome\":\"timeout\""));
    assert!(elapsed >= Duration::from_millis(250));
    write_frame(&mut client, &build_ping_frame(43).expect("")).await;
    let pong = read_frame(&mut client).await;
    assert_eq!(pong.kind, MessageKind::Pong);
    assert_eq!(
        server
            .runtime
            .queue_wait_registry()
            .live_waiters("", "jobs"),
        0
    );

    let metrics = scrape_metrics(&server.runtime);
    assert_metric_line(
        &metrics,
        "queue_wait_started_total{queue=\"jobs\",scope=\"\"} 1",
    );
    assert_metric_line(
        &metrics,
        "queue_wait_timed_out_total{queue=\"jobs\",scope=\"\"} 1",
    );
    assert_metric_line(
        &metrics,
        "queue_wait_duration_ms_count{queue=\"jobs\",scope=\"\"} 1",
    );
}

#[tokio::test(flavor = "current_thread")]
async fn wait_cancelled_records_prometheus_counter() {
    let server = start_server().await;
    server.runtime.exec("CREATE QUEUE jobs");
    server.runtime.exec("QUEUE GROUP CREATE jobs workers");

    let mut client = connect_and_handshake(server.addr).await;
    let open = queue_wait_open_with(66, 13, "jobs", "c1", 1, 5000);
    write_frame(&mut client, &open).await;
    wait_for_waiters(&server.runtime, "", "jobs", 1).await;
    server.runtime.queue_wait_registry().cancel_all();

    let err = read_frame(&mut client).await;
    assert_eq!(err.kind, MessageKind::StreamError);
    assert_eq!(err.stream_id, 13);
    assert_eq!(err.correlation_id, 66);
    let body = String::from_utf8(err.payload.clone()).expect("");
    assert!(body.contains("queue_wait_cancelled"));

    let metrics = scrape_metrics(&server.runtime);
    assert_metric_line(
        &metrics,
        "queue_wait_started_total{queue=\"jobs\",scope=\"\"} 1",
    );
    assert_metric_line(
        &metrics,
        "queue_wait_cancelled_total{queue=\"jobs\",scope=\"\"} 1",
    );
    assert_metric_line(
        &metrics,
        "queue_wait_duration_ms_count{queue=\"jobs\",scope=\"\"} 1",
    );

    server.runtime.queue_wait_registry().reset_cancelled();
}

#[tokio::test(flavor = "current_thread")]
async fn wake_all_waiters_record_prometheus_counters() {
    let server = start_server().await;
    server.runtime.exec("CREATE QUEUE jobs");
    server.runtime.exec("QUEUE GROUP CREATE jobs workers");

    let mut c1 = connect_and_handshake(server.addr).await;
    let mut c2 = connect_and_handshake(server.addr).await;

    write_frame(
        &mut c1,
        &queue_wait_open_with(81, 21, "jobs", "c1", 1, 5000),
    )
    .await;
    write_frame(
        &mut c2,
        &queue_wait_open_with(82, 22, "jobs", "c2", 1, 5000),
    )
    .await;

    wait_for_waiters(&server.runtime, "", "jobs", 2).await;
    server.runtime.exec("QUEUE PUSH jobs 'first-live'");
    server.runtime.exec("QUEUE PUSH jobs 'second-live'");

    let f1 = read_frame(&mut c1);
    let f2 = read_frame(&mut c2);
    let (first, second) = tokio::join!(f1, f2);
    for frame in [&first, &second] {
        assert_eq!(frame.kind, MessageKind::QueueEventPush);
    }

    let metrics = scrape_metrics(&server.runtime);
    assert_metric_line(
        &metrics,
        "queue_wait_started_total{queue=\"jobs\",scope=\"\"} 2",
    );
    assert_metric_line(
        &metrics,
        "queue_wait_woken_total{queue=\"jobs\",scope=\"\"} 2",
    );
    assert_metric_line(
        &metrics,
        "queue_wait_duration_ms_count{queue=\"jobs\",scope=\"\"} 2",
    );
}

#[tokio::test(flavor = "current_thread")]
async fn wait_above_server_cap_is_rejected() {
    let server = start_server().await;
    server.runtime.exec("CREATE QUEUE jobs");
    server.runtime.exec("QUEUE GROUP CREATE jobs workers");

    let mut client = connect_and_handshake(server.addr).await;
    let open = queue_wait_open_with(55, 11, "jobs", "c1", 1, 3_600_000);
    let started = std::time::Instant::now();
    write_frame(&mut client, &open).await;

    let err = read_frame(&mut client).await;
    let elapsed = started.elapsed();
    assert_eq!(err.kind, MessageKind::StreamError);
    assert_eq!(err.stream_id, 11);
    assert_eq!(err.correlation_id, 55);
    let body = String::from_utf8(err.payload.clone()).expect("");
    assert!(body.contains("queue_wait_exceeds_cap"));
    assert!(body.contains("queue.max_wait_ms"));
    assert!(body.contains("60000"));
    assert!(elapsed < Duration::from_secs(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_shutdown_mid_wait_emits_distinct_cancellation_error() {
    let server = start_server().await;
    server.runtime.exec("CREATE QUEUE jobs");
    server.runtime.exec("QUEUE GROUP CREATE jobs workers");

    let mut client = connect_and_handshake(server.addr).await;
    let open = queue_wait_open_with(91, 4, "jobs", "c1", 1, 5000);
    write_frame(&mut client, &open).await;
    wait_for_waiters(&server.runtime, "", "jobs", 1).await;
    server.runtime.queue_wait_registry().cancel_all();

    let frame = read_frame(&mut client).await;
    assert_eq!(frame.kind, MessageKind::StreamError);
    assert_ne!(frame.kind, MessageKind::QueueEventPush);
    assert_eq!(frame.stream_id, 4);
    assert_eq!(frame.correlation_id, 91);
    let body = String::from_utf8(frame.payload.clone()).expect("");
    assert!(body.contains("queue_wait_cancelled"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connection_close_mid_wait_releases_registry_slot() {
    let server = start_server().await;
    server.runtime.exec("CREATE QUEUE jobs");
    server.runtime.exec("QUEUE GROUP CREATE jobs workers");

    let mut client = connect_and_handshake(server.addr).await;
    let open = queue_wait_open_with(55, 6, "jobs", "c1", 1, 30_000);
    write_frame(&mut client, &open).await;

    let registry = server.runtime.queue_wait_registry();
    let mut parked = false;
    for _ in 0..200 {
        if registry.live_waiters("", "jobs") == 1 {
            parked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(parked);
    drop(client);
    let mut released = false;
    for _ in 0..300 {
        if registry.live_waiters("", "jobs") == 0 {
            released = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(released);
}

async fn subscribe(stream: &mut TcpStream, consumer: &str, credits: u16) {
    write_frame(stream, &queue_subscribe(consumer, credits)).await;
    let ack = read_frame(stream).await;
    assert_eq!(ack.kind, MessageKind::OpenAck);
}

fn queue_subscribe(consumer: &str, credits: u16) -> Frame {
    let request = QueueSubscribeRequest {
        queue: "jobs".to_string(),
        group: "workers".to_string(),
        consumer: consumer.to_string(),
        prefetch_credits: credits.into(),
        max_batch: 8,
    };
    build_stream_frame(
        900,
        90,
        MessageKind::QueueSubscribe,
        encode_queue_subscribe(&request).expect(""),
    )
    .expect("")
}

async fn assert_ends_with(stream: &mut TcpStream, kind: MessageKind, reason: &str) {
    let frame = read_frame(stream).await;
    let body = String::from_utf8_lossy(&frame.payload).into_owned();
    assert_eq!(frame.kind, kind);
    assert!(body.contains(reason));
}

fn assert_left_for_others(runtime: &RedDBRuntime, expected: &[&str]) {
    let left = runtime
        .exec("QUEUE READ jobs GROUP workers CONSUMER other COUNT 10")
        .result
        .records;
    let payloads: Vec<String> = left.iter().map(|row| text(row, "payload")).collect();
    assert_eq!(payloads, expected);
    for row in &left {
        assert_eq!(uint(row, "delivery_count"), 1);
    }
}

async fn start_server_with_reader() -> (ServerHandle, String) {
    let server = start_auth_server().await;
    for sql in [
        "CREATE QUEUE jobs MAX_ATTEMPTS 50",
        "QUEUE GROUP CREATE jobs workers",
    ] {
        server.runtime.execute_query(sql).expect(sql);
    }
    let store = server.auth_store.as_ref().expect("");
    attach_policy(
        store,
        UserId::platform("alice"),
        "read-jobs",
        r#"[{"effect":"allow","actions":["queue:read"],"resources":["queue:jobs"]}]"#,
    );
    let token = store.authenticate("alice", "p").expect("").token;
    (server, token)
}

async fn sql_wait_of_alice(server: &ServerHandle) -> thread::JoinHandle<Result<usize, String>> {
    let started = wait_count(
        &server.runtime.queue_telemetry_snapshot().wait_started,
        "",
        "jobs",
    );
    let runtime = Arc::clone(&server.runtime);
    let waiting = thread::spawn(move || {
        as_user("alice", Role::Write, || {
            runtime
                .execute_query("QUEUE READ jobs GROUP workers CONSUMER sql COUNT 1 WAIT 15000ms")
                .map(|read| read.result.records.len())
                .map_err(|error| error.to_string())
        })
    });
    wait_for_waiters(&server.runtime, "", "jobs", started + 1).await;
    waiting
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_waits_end_when_the_right_to_read_is_revoked() {
    let (server, token) = start_server_with_reader().await;
    let store = server.auth_store.as_ref().expect("");
    let push = |text: &str| {
        let sql = format!("QUEUE PUSH jobs '{text}'");
        server.runtime.exec(&sql);
    };
    let mut without_credit = connect_and_handshake_bearer(server.addr, &token).await;
    subscribe(&mut without_credit, "busy", 1).await;
    push("before");
    let delivery = read_frame(&mut without_credit).await;
    assert_eq!(delivery.kind, MessageKind::QueueEventPush);

    let mut subscribed = connect_and_handshake_bearer(server.addr, &token).await;
    subscribe(&mut subscribed, "idle", 8).await;
    let mut waiting = connect_and_handshake_bearer(server.addr, &token).await;
    let open = queue_wait_open_with(1, 1, "jobs", "once", 1, 15_000);
    write_frame(&mut waiting, &open).await;
    wait_for_waiters(&server.runtime, "", "jobs", 1).await;
    let sql = sql_wait_of_alice(&server).await;

    store
        .detach_policy(PrincipalRef::User(UserId::platform("alice")), "read-jobs")
        .expect("");
    push("after");

    let denied = "denied by IAM policy";
    for stream in [&mut subscribed, &mut waiting, &mut without_credit] {
        assert_ends_with(stream, MessageKind::StreamError, denied).await;
    }
    let error = sql.join().expect("").expect_err("no message");
    assert!(error.contains(denied));
    assert_left_for_others(&server.runtime, &["after"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_waits_end_when_the_user_is_deleted() {
    let (server, token) = start_server_with_reader().await;
    let store = server.auth_store.as_ref().expect("");
    let mut subscribed = connect_and_handshake_bearer(server.addr, &token).await;
    subscribe(&mut subscribed, "idle", 8).await;
    let sql = sql_wait_of_alice(&server).await;
    store.delete_user("alice").expect("");
    store.create_user("alice", "new", Role::Write).unwrap();
    store
        .attach_policy(PrincipalRef::User(UserId::platform("alice")), "read-jobs")
        .unwrap();
    server.runtime.exec("QUEUE PUSH jobs 'after'");

    let changed = "the user was removed or changed";
    assert_ends_with(&mut subscribed, MessageKind::Error, changed).await;
    let error = sql.join().expect("").expect_err("no message");
    assert!(error.contains(changed));
    assert_left_for_others(&server.runtime, &["after"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_row_policy_hides_messages_from_an_open_subscription() {
    let (server, token) = start_server_with_reader().await;
    let mut subscribed = connect_and_handshake_bearer(server.addr, &token).await;
    subscribe(&mut subscribed, "idle", 8).await;
    for sql in [
        "CREATE POLICY own ON MESSAGES OF jobs USING (payload.org = 'acme')",
        "ALTER TABLE jobs ENABLE ROW LEVEL SECURITY",
        "QUEUE PUSH jobs {org: 'globex'}",
        "QUEUE PUSH jobs {org: 'acme'}",
    ] {
        server.runtime.execute_query(sql).expect(sql);
    }

    let delivery = read_frame(&mut subscribed).await;
    assert_eq!(delivery.kind, MessageKind::QueueEventPush);
    let messages = decode_queue_push_batch_event(&delivery.payload).expect("");
    let payloads: Vec<String> = messages
        .iter()
        .map(|message| format!("{:?}", message.payload))
        .collect();
    assert_eq!(payloads.len(), 1);
    let BinaryQueuePayload::Json(json) = &messages[0].payload else {
        panic!("{payloads:?}");
    };
    assert!(json.contains("acme"));

    let left = server
        .runtime
        .exec("QUEUE READ jobs GROUP workers CONSUMER other COUNT 10");
    assert_eq!(left.result.records.len(), 1);
    assert_eq!(uint(&left.result.records[0], "delivery_count"), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_only_server_delivers_nothing_to_waits() {
    let server = start_server().await;
    for sql in ["CREATE QUEUE jobs", "QUEUE GROUP CREATE jobs workers"] {
        server.runtime.execute_query(sql).expect(sql);
    }
    let mut subscribed = connect_and_handshake(server.addr).await;
    subscribe(&mut subscribed, "idle", 8).await;
    let mut waiting = connect_and_handshake(server.addr).await;
    let open = queue_wait_open_with(1, 1, "jobs", "once", 1, 15_000);
    write_frame(&mut waiting, &open).await;
    wait_for_waiters(&server.runtime, "", "jobs", 1).await;

    let gate = server.runtime.write_gate();
    gate.set_read_only(true);
    server.runtime.queue_wait_registry().notify("", "jobs");
    for stream in [&mut subscribed, &mut waiting] {
        assert_ends_with(stream, MessageKind::StreamError, "read_only").await;
    }
    gate.set_read_only(false);
    server.runtime.exec("QUEUE PUSH jobs 'kept'");
    gate.set_read_only(true);
    write_frame(&mut waiting, &open).await;
    assert_ends_with(&mut waiting, MessageKind::StreamError, "read_only").await;
    write_frame(&mut subscribed, &queue_subscribe("idle", 8)).await;
    assert_ends_with(&mut subscribed, MessageKind::StreamError, "read_only").await;
    gate.set_read_only(false);
    assert_left_for_others(&server.runtime, &["kept"]);
}
