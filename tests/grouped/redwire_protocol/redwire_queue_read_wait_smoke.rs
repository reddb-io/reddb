//! Issue #731 / slice F of PRD #718 — RedWire transport smoke for `QUEUE READ … WAIT <duration>`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb::health::HealthProvider;
use reddb::wire::redwire::start_redwire_listener_on;
use reddb::RedDBRuntime;
use reddb_client::redwire::{Auth, ConnectOptions, RedWireClient};
use reddb_client::ErrorCode;
use reddb_wire::redwire::{
    encode_execute_prepared_payload, encode_frame, encode_prepare_payload, read_frame_async, Frame,
    MessageKind, REDWIRE_MAGIC,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::support::{exec_ok as exec, in_memory_runtime};

async fn start_server() -> (SocketAddr, Arc<RedDBRuntime>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let addr = listener.local_addr().expect("addr");
    let runtime = Arc::new(in_memory_runtime());
    let rt_listener = Arc::clone(&runtime);
    let handle = tokio::spawn(async move {
        start_redwire_listener_on(listener, rt_listener)
            .await
            .expect("RedWire listener");
    });
    (addr, runtime, handle)
}

async fn connect(addr: SocketAddr) -> RedWireClient {
    RedWireClient::connect(
        ConnectOptions::new(addr.ip().to_string(), addr.port()).with_auth(Auth::Anonymous),
    )
    .await
    .expect("connect")
}

async fn setup_queue(addr: SocketAddr, queue: &str) {
    let mut c = connect(addr).await;
    c.query(&format!("CREATE QUEUE {queue}"))
        .await
        .expect("create queue");
    c.query(&format!("QUEUE GROUP CREATE {queue} workers"))
        .await
        .expect("create group");
    c.close().await.ok();
}

fn wait_counts(runtime: &RedDBRuntime, queue: &str) -> (u64, u64, u64, u64) {
    let snap = runtime.queue_telemetry_snapshot();
    let pick = |rows: &Vec<((String, String), u64)>| -> u64 {
        let m: BTreeMap<_, _> = rows
            .iter()
            .map(|((s, q), n)| ((s.clone(), q.clone()), *n))
            .collect();
        m.get(&(String::new(), queue.to_string()))
            .copied()
            .unwrap_or(0)
    };
    (
        pick(&snap.wait_started),
        pick(&snap.wait_woken),
        pick(&snap.wait_timed_out),
        pick(&snap.wait_cancelled),
    )
}

async fn wait_for_started(
    runtime: &RedDBRuntime,
    queue: &str,
    target: u64,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if wait_counts(runtime, queue).0 >= target {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    wait_counts(runtime, queue).0 >= target
}

async fn connect_raw(addr: SocketAddr) -> TcpStream {
    let mut sock = TcpStream::connect(addr).await.expect("raw connect");
    sock.write_all(&[REDWIRE_MAGIC, 1]).await.expect("startup");
    let hello = Frame::new(
        MessageKind::Hello,
        1,
        br#"{"versions":[1],"auth_methods":["anonymous"],"features":0,"client_name":"wait-regression"}"#.to_vec(),
    );
    sock.write_all(&encode_frame(&hello)).await.expect("hello");
    assert_eq!(
        read_frame_async(&mut sock).await.expect("hello ack").kind,
        MessageKind::HelloAck
    );
    sock.write_all(&encode_frame(&Frame::new(
        MessageKind::AuthResponse,
        2,
        b"{}".to_vec(),
    )))
    .await
    .expect("auth");
    assert_eq!(
        read_frame_async(&mut sock).await.expect("auth ack").kind,
        MessageKind::AuthOk
    );
    sock
}

#[tokio::test]
async fn wait_returns_empty_after_budget_over_redwire() {
    let (addr, runtime, _srv) = start_server().await;
    setup_queue(addr, "qrw_empty").await;
    let mut client = connect(addr).await;

    let started = Instant::now();
    let res = client
        .query("QUEUE READ qrw_empty GROUP workers CONSUMER c1 COUNT 1 WAIT 1s")
        .await
        .expect("WAIT timeout");
    let elapsed = started.elapsed();
    assert_eq!(res.affected, 0);
    assert!(
        elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(3),
        "elapsed={elapsed:?}"
    );
    assert_eq!(wait_counts(&runtime, "qrw_empty"), (1, 0, 1, 0));
    client.close().await.ok();
}

#[tokio::test]
async fn enqueue_from_second_client_wakes_waiter_over_redwire() {
    assert_enqueue_wakes_waiter(false).await;
}

#[tokio::test]
async fn enqueue_wakes_legacy_query_waiter_over_redwire() {
    assert_enqueue_wakes_waiter(true).await;
}

async fn assert_enqueue_wakes_waiter(legacy_query: bool) {
    let (addr, runtime, _srv) = start_server().await;
    setup_queue(addr, "qrw_wake").await;
    let (mut waiter, mut producer) = (connect(addr).await, connect(addr).await);
    let rt_prod = Arc::clone(&runtime);
    let prod = tokio::spawn(async move {
        assert!(wait_for_started(&rt_prod, "qrw_wake", 1, Duration::from_secs(3)).await);
        producer
            .query("QUEUE PUSH qrw_wake 'live'")
            .await
            .expect("push");
    });

    let started = Instant::now();
    let sql = "QUEUE READ qrw_wake GROUP workers CONSUMER c1 COUNT 1 WAIT 5s";
    if legacy_query {
        waiter.query_raw(sql).await.expect("legacy WAIT wakes");
    } else {
        assert_eq!(waiter.query(sql).await.expect("WAIT wakes").rows.len(), 1);
    }
    let elapsed = started.elapsed();
    prod.await.expect("producer joined");
    assert!(elapsed < Duration::from_secs(4), "elapsed={elapsed:?}");
    let (started_n, woken, timed_out, _) = wait_counts(&runtime, "qrw_wake");
    assert_eq!((started_n, woken, timed_out), (1, 1, 0));
    waiter.close().await.ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_above_server_cap_is_rejected_over_redwire() {
    let (addr, runtime, _srv) = start_server().await;
    setup_queue(addr, "qrw_cap").await;
    let mut client = connect(addr).await;

    let started = Instant::now();
    let err = client
        .query("QUEUE READ qrw_cap GROUP workers CONSUMER c1 COUNT 1 WAIT 999h")
        .await
        .expect_err("WAIT above cap must fail");
    assert_eq!(err.code, ErrorCode::Engine);
    let msg = format!("{err}");
    assert!(
        msg.contains("queue.max_wait_ms") && msg.contains("60000"),
        "{msg:?}"
    );
    assert!(started.elapsed() < Duration::from_millis(500));
    assert_eq!(wait_counts(&runtime, "qrw_cap").0, 0);
    client.close().await.ok();
}

#[tokio::test]
async fn server_cancellation_surfaces_explicit_outcome_over_redwire() {
    assert_server_cancellation(false).await;
}

#[tokio::test]
async fn server_cancellation_reaches_legacy_query_waiter_over_redwire() {
    assert_server_cancellation(true).await;
}

async fn assert_server_cancellation(legacy_query: bool) {
    let (addr, runtime, _srv) = start_server().await;
    setup_queue(addr, "qrw_cancel").await;
    let mut waiter = connect(addr).await;
    let cancel_rt = Arc::clone(&runtime);
    let cancel_task = tokio::spawn(async move {
        assert!(wait_for_started(&cancel_rt, "qrw_cancel", 1, Duration::from_secs(3)).await);
        cancel_rt.queue_wait_registry().cancel_all();
    });

    let started = Instant::now();
    let sql = "QUEUE READ qrw_cancel GROUP workers CONSUMER c1 COUNT 1 WAIT 5s";
    let err = if legacy_query {
        waiter.query_raw(sql).await.expect_err("legacy cancelled")
    } else {
        waiter.query(sql).await.expect_err("cancelled")
    };
    assert_eq!(err.code, ErrorCode::Engine);
    assert!(err.message.contains("QUEUE READ WAIT cancelled"), "{err}");
    cancel_task.await.expect("cancel joined");
    assert!(started.elapsed() < Duration::from_secs(4));
    assert_eq!(wait_counts(&runtime, "qrw_cancel"), (1, 0, 0, 1));
    runtime.queue_wait_registry().reset_cancelled();
}

#[tokio::test]
async fn enqueue_wakes_binary_query_waiter_over_redwire() {
    assert_binary_enqueue_wakes_waiter(false).await;
}

#[tokio::test]
async fn enqueue_wakes_prepared_query_waiter_over_redwire() {
    assert_binary_enqueue_wakes_waiter(true).await;
}

async fn assert_binary_enqueue_wakes_waiter(prepared: bool) {
    let (addr, runtime, _srv) = start_server().await;
    setup_queue(addr, "qrw_binary").await;
    let mut producer = connect(addr).await;
    let mut waiter = connect_raw(addr).await;
    let sql = "QUEUE READ qrw_binary GROUP workers CONSUMER c1 COUNT 1 WAIT 5s";

    let frame = if prepared {
        let prep = Frame::new(
            MessageKind::Prepare,
            3,
            encode_prepare_payload(41, sql).expect("prep"),
        );
        waiter
            .write_all(&encode_frame(&prep))
            .await
            .expect("write prep");
        let reply = read_frame_async(&mut waiter).await.expect("prep ack");
        assert_eq!(reply.kind, MessageKind::PreparedOk, "{reply:?}");
        assert_eq!(u16::from_le_bytes([reply.payload[4], reply.payload[5]]), 0);
        // Run an intervening query so the prepared registry must survive worker handoff.
        waiter
            .write_all(&encode_frame(&Frame::new(
                MessageKind::Query,
                4,
                b"SELECT 1".to_vec(),
            )))
            .await
            .expect("q");
        assert_eq!(
            read_frame_async(&mut waiter).await.expect("q reply").kind,
            MessageKind::Result
        );
        Frame::new(
            MessageKind::ExecutePrepared,
            5,
            encode_execute_prepared_payload(41, &[]).expect("exec"),
        )
    } else {
        Frame::new(MessageKind::QueryBinary, 5, sql.as_bytes().to_vec())
    };

    let rt_prod = Arc::clone(&runtime);
    let prod = tokio::spawn(async move {
        assert!(wait_for_started(&rt_prod, "qrw_binary", 1, Duration::from_secs(3)).await);
        producer
            .query("QUEUE PUSH qrw_binary 'live'")
            .await
            .expect("push");
        producer.close().await.expect("close");
    });

    let started = Instant::now();
    waiter
        .write_all(&encode_frame(&frame))
        .await
        .expect("wait query");
    let reply = read_frame_async(&mut waiter).await.expect("wait reply");
    assert_eq!((reply.kind, reply.correlation_id), (MessageKind::Result, 5));
    assert!(started.elapsed() < Duration::from_secs(4));
    prod.await.expect("producer joined");
    assert_eq!(wait_counts(&runtime, "qrw_binary"), (1, 1, 0, 0));
}

#[tokio::test]
async fn cancelled_session_retains_lease_until_blocking_query_finishes() {
    tokio::time::timeout(Duration::from_secs(8), async {
        let runtime = Arc::new(in_memory_runtime());
        exec(&runtime, "CREATE QUEUE qrw_lease");
        exec(&runtime, "QUEUE GROUP CREATE qrw_lease workers");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let addr = listener.local_addr().expect("addr");
        let rt_sess = Arc::clone(&runtime);
        let session = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            assert_eq!(sock.read_u8().await.expect("magic"), REDWIRE_MAGIC);
            reddb::wire::redwire::session::handle_session(sock, rt_sess, None, None)
                .await
                .expect("session");
        });
        let mut sock = connect_raw(addr).await;
        let frame = Frame::new(
            MessageKind::Query,
            3,
            b"QUEUE READ qrw_lease GROUP workers CONSUMER c1 COUNT 1 WAIT 5s".to_vec(),
        );
        sock.write_all(&encode_frame(&frame)).await.expect("WAIT");
        assert!(wait_for_started(&runtime, "qrw_lease", 1, Duration::from_secs(3)).await);
        session.abort();
        assert!(session.await.expect_err("aborted").is_cancelled());
        assert_eq!(
            runtime
                .health()
                .diagnostics
                .get("runtime.active_connections"),
            Some(&"1".to_string())
        );
        runtime.queue_wait_registry().cancel_all();
        while runtime
            .health()
            .diagnostics
            .get("runtime.active_connections")
            != Some(&"0".to_string())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(wait_counts(&runtime, "qrw_lease"), (1, 0, 0, 1));
    })
    .await
    .expect("query releases lease after cancellation");
}
