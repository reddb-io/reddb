//! Issue #733 / slice H of PRD #718 — PostgreSQL-wire smoke for `QUEUE READ … WAIT`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::wire::postgres::{start_pg_wire_listener, PgWireConfig};
use reddb_server::{RedDBOptions, RedDBRuntime};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(20);

struct ServerHandle {
    addr: SocketAddr,
    runtime: Arc<RedDBRuntime>,
    _join: tokio::task::JoinHandle<()>,
}

async fn start_server() -> ServerHandle {
    let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
    let cfg = PgWireConfig {
        bind_addr: addr.to_string(),
        ..PgWireConfig::default()
    };
    let rt = Arc::clone(&runtime);
    let join = tokio::spawn(async move {
        let _ = start_pg_wire_listener(cfg, rt).await;
    });
    sleep(Duration::from_millis(50)).await;
    ServerHandle {
        addr,
        runtime,
        _join: join,
    }
}

async fn connect(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("connect pg wire");
    write_startup(&mut stream).await;
    read_until_ready(&mut stream).await;
    stream
}

async fn simple_query(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    write_frontend_frame(stream, b'Q', body).await;
    timeout(EXCHANGE_TIMEOUT, read_until_ready(stream))
        .await
        .unwrap_or_else(|_| panic!("pg-wire exchange timed out for: {sql}"))
}

async fn exec_ok(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
    let frames = simple_query(stream, sql).await;
    if let Some((_, body)) = frames.iter().find(|(tag, _)| *tag == b'E') {
        panic!(
            "{sql}: unexpected error frame: {:?}",
            decode_error_message(body)
        );
    }
    frames
}

async fn setup_queue(stream: &mut TcpStream, name: &str) {
    exec_ok(stream, &format!("CREATE QUEUE {name}")).await;
    exec_ok(stream, &format!("QUEUE GROUP CREATE {name} workers")).await;
}

fn data_row_count(frames: &[(u8, Vec<u8>)]) -> usize {
    frames.iter().filter(|(tag, _)| *tag == b'D').count()
}

fn error_message(frames: &[(u8, Vec<u8>)]) -> Option<String> {
    frames
        .iter()
        .find(|(tag, _)| *tag == b'E')
        .and_then(|(_, body)| decode_error_message(body))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_wire_wait_returns_empty_after_budget_when_queue_stays_empty() {
    let h = start_server().await;
    let mut stream = connect(h.addr).await;
    setup_queue(&mut stream, "qpg_empty").await;

    let started = Instant::now();
    let frames = exec_ok(
        &mut stream,
        "QUEUE READ qpg_empty GROUP workers CONSUMER c1 COUNT 1 WAIT 1s",
    )
    .await;
    let elapsed = started.elapsed();

    assert_eq!(data_row_count(&frames), 0);
    assert!(frames
        .iter()
        .any(|(tag, body)| { *tag == b'C' && decode_cstr(body) == "SELECT 0" }));
    assert!(elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(4));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_wire_enqueue_during_wait_delivers_message_to_waiter() {
    let h = start_server().await;
    let mut waiter = connect(h.addr).await;
    setup_queue(&mut waiter, "qpg_wake").await;

    let producer_addr = h.addr;
    let producer = tokio::spawn(async move {
        let mut p = connect(producer_addr).await;
        sleep(Duration::from_millis(150)).await;
        exec_ok(&mut p, "QUEUE PUSH qpg_wake 'wakeup'").await;
    });

    let started = Instant::now();
    let frames = exec_ok(
        &mut waiter,
        "QUEUE READ qpg_wake GROUP workers CONSUMER c1 COUNT 1 WAIT 5s",
    )
    .await;
    let elapsed = started.elapsed();
    producer.await.expect("producer joined");

    assert_eq!(data_row_count(&frames), 1);
    let delivered = frames
        .iter()
        .find(|(tag, _)| *tag == b'D')
        .map(|(_, body)| body.as_slice())
        .expect("a DataRow frame");
    assert!(delivered.windows(b"wakeup".len()).any(|w| w == b"wakeup"));
    assert!(elapsed < Duration::from_secs(3), "elapsed={elapsed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_wire_wait_above_cap_is_rejected_with_explicit_error() {
    let h = start_server().await;
    let mut stream = connect(h.addr).await;
    setup_queue(&mut stream, "qpg_cap").await;

    let started = Instant::now();
    let frames = simple_query(
        &mut stream,
        "QUEUE READ qpg_cap GROUP workers CONSUMER c1 COUNT 1 WAIT 999h",
    )
    .await;
    let elapsed = started.elapsed();
    let msg = error_message(&frames).expect("ErrorResponse");
    assert!(
        msg.contains("queue.max_wait_ms") && msg.contains("60000"),
        "msg={msg}"
    );
    assert!(elapsed < Duration::from_secs(1), "elapsed={elapsed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_wire_wait_cancellation_returns_explicit_error_not_empty_timeout() {
    let h = start_server().await;
    let mut stream = connect(h.addr).await;
    setup_queue(&mut stream, "qpg_cancel").await;

    let registry = Arc::clone(&h.runtime.queue_wait_registry());
    let canceler = tokio::spawn(async move {
        sleep(Duration::from_millis(150)).await;
        registry.cancel_all();
    });

    let frames = simple_query(
        &mut stream,
        "QUEUE READ qpg_cancel GROUP workers CONSUMER c1 COUNT 1 WAIT 5s",
    )
    .await;
    canceler.await.expect("canceler joined");

    let msg = error_message(&frames).expect("ErrorResponse");
    assert!(
        msg.contains("WAIT cancelled") || msg.contains("shutting down"),
        "msg={msg}"
    );
    assert_eq!(data_row_count(&frames), 0);
    h.runtime.queue_wait_registry().reset_cancelled();
}

async fn write_startup<W: AsyncWrite + Unpin>(stream: &mut W) {
    let mut payload = ((3u32) << 16).to_be_bytes().to_vec();
    payload.extend_from_slice(b"user\0reddb\0\0");
    stream
        .write_all(&((payload.len() + 4) as u32).to_be_bytes())
        .await
        .unwrap();
    stream.write_all(&payload).await.unwrap();
}

async fn write_frontend_frame<W: AsyncWrite + Unpin>(stream: &mut W, tag: u8, payload: Vec<u8>) {
    stream.write_all(&[tag]).await.unwrap();
    stream
        .write_all(&((payload.len() + 4) as u32).to_be_bytes())
        .await
        .unwrap();
    stream.write_all(&payload).await.unwrap();
}

async fn read_until_ready<R: AsyncRead + Unpin>(stream: &mut R) -> Vec<(u8, Vec<u8>)> {
    let mut frames = Vec::new();
    loop {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body).await.unwrap();
        let done = hdr[0] == b'Z';
        frames.push((hdr[0], body));
        if done {
            return frames;
        }
    }
}

fn decode_cstr(body: &[u8]) -> &str {
    let nul = body.iter().position(|&b| b == 0).unwrap_or(body.len());
    std::str::from_utf8(&body[..nul]).unwrap()
}

fn decode_error_message(body: &[u8]) -> Option<String> {
    let mut pos = 0;
    while pos < body.len() {
        let field = body[pos];
        pos += 1;
        if field == 0 {
            break;
        }
        let end = body[pos..].iter().position(|&b| b == 0)? + pos;
        let value = std::str::from_utf8(&body[pos..end]).ok()?.to_string();
        pos = end + 1;
        if field == b'M' {
            return Some(value);
        }
    }
    None
}
