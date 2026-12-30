use reddb_server::grpc::{proto, GrpcServerOptions, RedDBGrpcServer};
use reddb_server::RedDBRuntime;
use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tonic::transport::Channel;
use tonic::Request;

use proto::red_db_client::RedDbClient;
use proto::QueryRequest;

struct ServerHandle {
    addr: std::net::SocketAddr,
    runtime: RedDBRuntime,
    _server_task: JoinHandle<()>,
}

async fn start_grpc_server() -> ServerHandle {
    let runtime = RedDBRuntime::in_memory().expect("");
    let server = RedDBGrpcServer::with_options(
        runtime.clone(),
        GrpcServerOptions::default(),
        Arc::new(reddb_server::auth::store::AuthStore::new(
            reddb_server::auth::AuthConfig::default(),
        )),
    );

    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().expect("");
    let server_for_task = server.clone();
    let task = tokio::spawn(async move {
        server_for_task.serve_on(listener).await.expect("");
    });

    ServerHandle {
        addr,
        runtime,
        _server_task: task,
    }
}

async fn connect_client(addr: std::net::SocketAddr) -> RedDbClient<Channel> {
    let endpoint = format!("http://{addr}");
    RedDbClient::connect(endpoint).await.expect("")
}

fn query(sql: &str) -> QueryRequest {
    QueryRequest {
        query: sql.to_string(),
        entity_types: Vec::new(),
        capabilities: Vec::new(),
        params: Vec::new(),
    }
}

async fn exec_ok(client: &mut RedDbClient<Channel>, sql: &str) -> proto::QueryReply {
    client
        .query(Request::new(query(sql)))
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
        .into_inner()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_wait_returns_empty_after_budget_when_queue_stays_empty() {
    let h = start_grpc_server().await;
    let mut client = connect_client(h.addr).await;

    exec_ok(&mut client, "CREATE QUEUE qgrpc_empty").await;
    exec_ok(&mut client, "QUEUE GROUP CREATE qgrpc_empty workers").await;

    let started = Instant::now();
    let reply = exec_ok(
        &mut client,
        "QUEUE READ qgrpc_empty GROUP workers CONSUMER c1 COUNT 1 WAIT 800ms",
    )
    .await;
    let elapsed = started.elapsed();

    assert_eq!(reply.record_count, 0);
    assert!(elapsed >= Duration::from_millis(750));
    assert!(elapsed < Duration::from_secs(3));
}

#[tokio::test(flavor = "current_thread")]
async fn grpc_enqueue_during_wait_delivers_message_to_waiter() {
    let h = start_grpc_server().await;
    let mut waiter = connect_client(h.addr).await;
    let mut producer = connect_client(h.addr).await;

    exec_ok(&mut waiter, "CREATE QUEUE qgrpc_wake").await;
    exec_ok(&mut waiter, "QUEUE GROUP CREATE qgrpc_wake workers").await;
    let registry = h.runtime.queue_wait_registry();
    let producer_task = tokio::spawn(async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while registry.live_waiters("", "qgrpc_wake") == 0 && tokio::time::Instant::now() < deadline
        {
            sleep(Duration::from_millis(5)).await;
        }
        exec_ok(&mut producer, "QUEUE PUSH qgrpc_wake 'wakeup'").await
    });

    let started = Instant::now();
    let reply = exec_ok(
        &mut waiter,
        "QUEUE READ qgrpc_wake GROUP workers CONSUMER c1 COUNT 1 WAIT 5s",
    )
    .await;
    let elapsed = started.elapsed();
    producer_task.await.expect("");

    assert_eq!(reply.record_count, 1);
    assert!(reply.result_json.contains("wakeup"));
    assert!(elapsed < Duration::from_secs(3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_wait_above_cap_is_rejected_with_explicit_error() {
    let h = start_grpc_server().await;
    let mut client = connect_client(h.addr).await;

    exec_ok(&mut client, "CREATE QUEUE qgrpc_cap").await;
    exec_ok(&mut client, "QUEUE GROUP CREATE qgrpc_cap workers").await;

    let started = Instant::now();
    let err = client
        .query(Request::new(query(
            "QUEUE READ qgrpc_cap GROUP workers CONSUMER c1 COUNT 1 WAIT 999h",
        )))
        .await
        .expect_err("WAIT > cap should surface as a tonic error");
    let elapsed = started.elapsed();

    let msg = err.message();
    assert!(msg.contains("queue.max_wait_ms"));
    assert!(msg.contains("60000"));
    assert!(elapsed < Duration::from_secs(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_wait_cancellation_returns_explicit_error_not_empty_timeout() {
    let h = start_grpc_server().await;
    let mut client = connect_client(h.addr).await;

    exec_ok(&mut client, "CREATE QUEUE qgrpc_cancel").await;
    exec_ok(&mut client, "QUEUE GROUP CREATE qgrpc_cancel workers").await;
    let registry = h.runtime.queue_wait_registry();
    let canceler = tokio::spawn(async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while registry.live_waiters("", "qgrpc_cancel") == 0
            && tokio::time::Instant::now() < deadline
        {
            sleep(Duration::from_millis(5)).await;
        }
        registry.cancel_all();
    });

    let err = client
        .query(Request::new(query(
            "QUEUE READ qgrpc_cancel GROUP workers CONSUMER c1 COUNT 1 WAIT 5s",
        )))
        .await
        .expect_err("cancellation should surface as a tonic error, not a 0-record reply");
    canceler.await.expect("");

    let msg = err.message();
    assert!(msg.contains("WAIT cancelled") || msg.contains("shutting down"));
    h.runtime.queue_wait_registry().reset_cancelled();
}
