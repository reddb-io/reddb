//! Issue #730 / slice E of PRD #718 — HTTP smoke for `QUEUE READ … WAIT`.

use reddb_server::{RedDBOptions, RedDBRuntime, RedDBServer};
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

struct ServerHandle {
    addr: SocketAddr,
    server: RedDBServer,
    _join: thread::JoinHandle<std::io::Result<()>>,
}

fn start_server(queue: &str) -> ServerHandle {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let server = RedDBServer::new(runtime);
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("server addr");
    let join = server.serve_in_background_on(listener);
    let h = ServerHandle {
        addr,
        server,
        _join: join,
    };
    assert_eq!(post_query(h.addr, &format!("CREATE QUEUE {queue}")).0, 200);
    assert_eq!(
        post_query(h.addr, &format!("QUEUE GROUP CREATE {queue} workers")).0,
        200
    );
    h
}

fn post_query(addr: SocketAddr, sql: &str) -> (u16, String) {
    let escaped = serde_json::to_string(sql).expect("json escape");
    let body = format!("{{\"query\": {escaped}}}");
    let request = format!(
        "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    );
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    stream.write_all(request.as_bytes()).expect("write request");
    stream.shutdown(Shutdown::Write).expect("shutdown write");
    let mut raw = String::new();
    stream.read_to_string(&mut raw).expect("read response");
    let (head, body) = raw.split_once("\r\n\r\n").expect("http framing");
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .expect("parse status");
    (status, body.to_string())
}

fn records_count(body: &str) -> usize {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|v| v.pointer("/result/records")?.as_array().map(Vec::len))
        .unwrap_or(0)
}

#[test]
fn http_wait_returns_empty_after_budget_when_queue_stays_empty() {
    let h = start_server("qhttp_empty");
    let started = Instant::now();
    let (status, body) = post_query(
        h.addr,
        "QUEUE READ qhttp_empty GROUP workers CONSUMER c1 COUNT 1 WAIT 800ms",
    );
    let elapsed = started.elapsed();
    assert_eq!(status, 200, "{body}");
    assert_eq!(records_count(&body), 0, "body={body}");
    assert!(elapsed >= Duration::from_millis(750) && elapsed < Duration::from_secs(3));
}

#[test]
fn http_enqueue_during_wait_delivers_message_to_waiter() {
    let h = start_server("qhttp_wake");
    let producer_addr = h.addr;
    let producer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(120));
        post_query(producer_addr, "QUEUE PUSH qhttp_wake 'wakeup'")
    });
    let started = Instant::now();
    let (status, body) = post_query(
        h.addr,
        "QUEUE READ qhttp_wake GROUP workers CONSUMER c1 COUNT 1 WAIT 5s",
    );
    let elapsed = started.elapsed();
    assert_eq!(producer.join().expect("producer join").0, 200);
    assert_eq!(status, 200, "{body}");
    assert_eq!(records_count(&body), 1, "body={body}");
    assert!(body.contains("wakeup"), "body={body}");
    assert!(elapsed < Duration::from_secs(3), "elapsed={elapsed:?}");
}

#[test]
fn http_wait_above_cap_is_rejected_with_explicit_error() {
    let h = start_server("qhttp_cap");
    let started = Instant::now();
    let (status, body) = post_query(
        h.addr,
        "QUEUE READ qhttp_cap GROUP workers CONSUMER c1 COUNT 1 WAIT 999h",
    );
    let elapsed = started.elapsed();
    assert_eq!(status, 400, "body={body}");
    assert!(
        body.contains("queue.max_wait_ms") && body.contains("60000"),
        "body={body}"
    );
    assert!(elapsed < Duration::from_secs(1), "elapsed={elapsed:?}");
}

#[test]
fn http_wait_cancellation_returns_explicit_error_not_empty_timeout() {
    let h = start_server("qhttp_cancel");
    let registry = Arc::clone(&h.server.runtime().queue_wait_registry());
    let canceler = thread::spawn(move || {
        thread::sleep(Duration::from_millis(120));
        registry.cancel_all();
    });
    let (status, body) = post_query(
        h.addr,
        "QUEUE READ qhttp_cancel GROUP workers CONSUMER c1 COUNT 1 WAIT 5s",
    );
    canceler.join().expect("canceler join");
    assert_eq!(status, 400, "body={body}");
    assert!(
        body.contains("WAIT cancelled") || body.contains("shutting down"),
        "body={body}"
    );
    h.server.runtime().queue_wait_registry().reset_cancelled();
}
