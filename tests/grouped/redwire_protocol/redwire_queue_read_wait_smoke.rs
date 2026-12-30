use crate::runtime_ext::RuntimeTestExt;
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

async fn start_server() -> (SocketAddr, Arc<RedDBRuntime>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("");
    let addr = listener.local_addr().expect("");

    let runtime = Arc::new(RedDBRuntime::in_memory().expect(""));
    let rt_for_listener = runtime.clone();
    let handle = tokio::spawn(async move {
        start_redwire_listener_on(listener, rt_for_listener)
            .await
            .expect("");
    });
    (addr, runtime, handle)
}

async fn connect(addr: SocketAddr) -> RedWireClient {
    RedWireClient::connect(
        ConnectOptions::new(addr.ip().to_string(), addr.port()).with_auth(Auth::Anonymous),
    )
    .await
    .expect("")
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
        let (started, _, _, _) = wait_counts(runtime, queue);
        if started >= target {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let (started, _, _, _) = wait_counts(runtime, queue);
    started >= target
}

#[tokio::test]
async fn wait_returns_empty_after_budget_over_redwire() {
    let (addr, runtime, _server) = start_server().await;
    let mut client = connect(addr).await;

    client.query("CREATE QUEUE qrw_empty").await.expect("");
    client
        .query("QUEUE GROUP CREATE qrw_empty workers")
        .await
        .expect("");
    let started = Instant::now();
    let result = client
        .query("QUEUE READ qrw_empty GROUP workers CONSUMER c1 COUNT 1 WAIT 1s")
        .await
        .expect("");
    let elapsed = started.elapsed();

    assert!(result.affected == 0);
    assert!(elapsed >= Duration::from_millis(900));
    assert!(elapsed < Duration::from_secs(3));

    let (started_n, woken, timed_out, cancelled) = wait_counts(&runtime, "qrw_empty");
    assert_eq!(started_n, 1);
    assert_eq!(timed_out, 1);
    assert_eq!(woken, 0);
    assert_eq!(cancelled, 0);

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
    let (addr, runtime, _server) = start_server().await;
    let mut setup = connect(addr).await;
    setup.query("CREATE QUEUE qrw_wake").await.expect("");
    setup
        .query("QUEUE GROUP CREATE qrw_wake workers")
        .await
        .expect("");
    setup.close().await.ok();

    let mut waiter = connect(addr).await;
    let mut producer = connect(addr).await;
    let rt_for_producer = runtime.clone();
    let producer_task = tokio::spawn(async move {
        let parked =
            wait_for_started(&rt_for_producer, "qrw_wake", 1, Duration::from_secs(3)).await;
        assert!(parked);
        producer
            .query("QUEUE PUSH qrw_wake 'live'")
            .await
            .expect("");
    });

    let started = Instant::now();
    let sql = "QUEUE READ qrw_wake GROUP workers CONSUMER c1 COUNT 1 WAIT 5s";
    if legacy_query {
        waiter.query_raw(sql).await.expect("");
    } else {
        let result = waiter.query(sql).await.expect("");
        assert_eq!(result.rows.len(), 1);
    }
    let elapsed = started.elapsed();
    producer_task.await.expect("");

    assert!(elapsed < Duration::from_secs(4));
    let (started_n, woken, timed_out, _cancelled) = wait_counts(&runtime, "qrw_wake");
    assert_eq!(started_n, 1);
    assert_eq!(woken, 1);
    assert_eq!(timed_out, 0);

    waiter.close().await.ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_above_server_cap_is_rejected_over_redwire() {
    let (addr, runtime, _server) = start_server().await;
    let mut client = connect(addr).await;

    client.query("CREATE QUEUE qrw_cap").await.expect("");
    client
        .query("QUEUE GROUP CREATE qrw_cap workers")
        .await
        .expect("");
    let started = Instant::now();
    let err = client
        .query("QUEUE READ qrw_cap GROUP workers CONSUMER c1 COUNT 1 WAIT 999h")
        .await
        .expect_err("WAIT above the cap must surface as an Error frame");
    let elapsed = started.elapsed();

    assert_eq!(err.code, ErrorCode::Engine);
    let msg = format!("{err}");
    assert!(msg.contains("queue.max_wait_ms"));
    assert!(msg.contains("60000"));
    assert!(elapsed < Duration::from_millis(500));
    let (started_n, _, _, _) = wait_counts(&runtime, "qrw_cap");
    assert_eq!(started_n, 0);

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
    let (addr, runtime, _server) = start_server().await;
    let mut setup = connect(addr).await;
    setup.query("CREATE QUEUE qrw_cancel").await.expect("");
    setup
        .query("QUEUE GROUP CREATE qrw_cancel workers")
        .await
        .expect("");
    setup.close().await.ok();

    let mut waiter = connect(addr).await;
    let cancel_rt = runtime.clone();
    let cancel_task = tokio::spawn(async move {
        let parked = wait_for_started(&cancel_rt, "qrw_cancel", 1, Duration::from_secs(3)).await;
        assert!(parked);
        cancel_rt.queue_wait_registry().cancel_all();
    });

    let started = Instant::now();
    let sql = "QUEUE READ qrw_cancel GROUP workers CONSUMER c1 COUNT 1 WAIT 5s";
    let error = if legacy_query {
        waiter
            .query_raw(sql)
            .await
            .expect_err("legacy WAIT cancelled")
    } else {
        waiter.query(sql).await.expect_err("WAIT cancelled")
    };
    assert_eq!(error.code, ErrorCode::Engine);
    assert!(error.message.contains("QUEUE READ WAIT cancelled"));
    let elapsed = started.elapsed();
    cancel_task.await.expect("");

    assert!(elapsed < Duration::from_secs(4));
    let (started_n, woken, timed_out, cancelled) = wait_counts(&runtime, "qrw_cancel");
    assert_eq!(started_n, 1);
    assert_eq!(cancelled, 1);
    assert_eq!(timed_out, 0);
    assert_eq!(woken, 0);
    runtime.queue_wait_registry().reset_cancelled();
}

async fn connect_raw(addr: SocketAddr) -> TcpStream {
    let mut socket = TcpStream::connect(addr).await.expect("");
    socket.write_all(&[REDWIRE_MAGIC, 1]).await.expect("");
    let hello = Frame::new(
        MessageKind::Hello,
        1,
        br#"{"versions":[1],"auth_methods":["anonymous"],"features":0,"client_name":"wait-regression"}"#.to_vec(),
    );
    socket.write_all(&encode_frame(&hello)).await.expect("");
    assert_eq!(
        read_frame_async(&mut socket).await.expect("").kind,
        MessageKind::HelloAck
    );
    let auth = Frame::new(MessageKind::AuthResponse, 2, b"{}".to_vec());
    socket.write_all(&encode_frame(&auth)).await.expect("");
    assert_eq!(
        read_frame_async(&mut socket).await.expect("").kind,
        MessageKind::AuthOk
    );
    socket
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
    let (addr, runtime, _server) = start_server().await;
    let mut producer = connect(addr).await;
    producer.query("CREATE QUEUE qrw_binary").await.expect("");
    producer
        .query("QUEUE GROUP CREATE qrw_binary workers")
        .await
        .expect("");
    let mut waiter = connect_raw(addr).await;
    let sql = "QUEUE READ qrw_binary GROUP workers CONSUMER c1 COUNT 1 WAIT 5s";
    let frame = if prepared {
        let prepare = Frame::new(
            MessageKind::Prepare,
            3,
            encode_prepare_payload(41, sql).expect(""),
        );
        waiter.write_all(&encode_frame(&prepare)).await.expect("");
        let reply = read_frame_async(&mut waiter).await.expect("");
        assert_eq!(reply.kind, MessageKind::PreparedOk);
        assert_eq!(u16::from_le_bytes([reply.payload[4], reply.payload[5]]), 0);
        let query = Frame::new(MessageKind::Query, 4, b"SELECT 1".to_vec());
        waiter.write_all(&encode_frame(&query)).await.expect("");
        assert_eq!(
            read_frame_async(&mut waiter).await.expect("").kind,
            MessageKind::Result
        );
        Frame::new(
            MessageKind::ExecutePrepared,
            5,
            encode_execute_prepared_payload(41, &[]).expect(""),
        )
    } else {
        Frame::new(MessageKind::QueryBinary, 5, sql.as_bytes().to_vec())
    };
    let rt_for_producer = Arc::clone(&runtime);
    let producer_task = tokio::spawn(async move {
        assert!(wait_for_started(&rt_for_producer, "qrw_binary", 1, Duration::from_secs(3)).await);
        producer
            .query("QUEUE PUSH qrw_binary 'live'")
            .await
            .expect("");
        producer.close().await.expect("");
    });
    let started = Instant::now();
    waiter.write_all(&encode_frame(&frame)).await.expect("");
    let reply = read_frame_async(&mut waiter).await.expect("");
    assert_eq!(reply.kind, MessageKind::Result);
    assert_eq!(reply.correlation_id, 5);
    assert!(started.elapsed() < Duration::from_secs(4));
    producer_task.await.expect("");
    assert_eq!(wait_counts(&runtime, "qrw_binary"), (1, 1, 0, 0));
}

#[tokio::test]
async fn cancelled_session_retains_lease_until_blocking_query_finishes() {
    tokio::time::timeout(Duration::from_secs(8), async {
        let runtime = Arc::new(RedDBRuntime::in_memory().expect(""));
        runtime.exec("CREATE QUEUE qrw_lease");
        runtime.exec("QUEUE GROUP CREATE qrw_lease workers");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("");
        let addr = listener.local_addr().expect("");
        let rt_for_session = Arc::clone(&runtime);
        let session = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("");
            assert_eq!(socket.read_u8().await.expect(""), REDWIRE_MAGIC);
            reddb::wire::redwire::session::handle_session(socket, rt_for_session, None, None)
                .await
                .expect("");
        });
        let mut socket = connect_raw(addr).await;
        let frame = Frame::new(
            MessageKind::Query,
            3,
            b"QUEUE READ qrw_lease GROUP workers CONSUMER c1 COUNT 1 WAIT 5s".to_vec(),
        );
        socket.write_all(&encode_frame(&frame)).await.expect("");
        assert!(wait_for_started(&runtime, "qrw_lease", 1, Duration::from_secs(3)).await);
        session.abort();
        assert!(session.await.expect_err("session aborted").is_cancelled());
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
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(wait_counts(&runtime, "qrw_lease"), (1, 0, 0, 1));
    })
    .await
    .expect("");
}
