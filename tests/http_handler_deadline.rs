#[allow(dead_code)]
mod support;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use reddb::server::RedDBServer;

fn boot(handler_timeout: Duration) -> (support::TempDbFile, String, RedDBServer) {
    boot_with_workers(handler_timeout, None)
}

fn boot_with_workers(
    handler_timeout: Duration,
    workers: Option<usize>,
) -> (support::TempDbFile, String, RedDBServer) {
    let (db, runtime) = support::persistent_runtime("http-handler-deadline");
    let mut server = RedDBServer::new(runtime).with_handler_timeout(handler_timeout);
    if let Some(workers) = workers {
        server = server.with_http_execution_workers(workers);
    }
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().unwrap().to_string();
    let server_clone = server.clone();
    thread::spawn(move || {
        let _ = server_clone.serve_on(listener);
    });
    thread::sleep(Duration::from_millis(80));
    (db, addr, server)
}

fn send_get(addr: &str, path: &str, read_timeout: Duration) -> (String, Instant) {
    let mut tcp = TcpStream::connect(addr).expect("connect");
    tcp.set_read_timeout(Some(read_timeout)).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(2))).unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    tcp.write_all(request.as_bytes()).unwrap();
    tcp.flush().unwrap();
    let mut buf = Vec::new();
    let _ = tcp.read_to_end(&mut buf);
    let done = Instant::now();
    (String::from_utf8_lossy(&buf).into_owned(), done)
}

fn send_health(addr: &str, read_timeout: Duration) -> (String, Instant) {
    send_get(addr, "/health/live", read_timeout)
}

fn send_health_ready(addr: &str, read_timeout: Duration) -> (String, Instant) {
    send_get(addr, "/health/ready", read_timeout)
}

fn send_query(addr: &str, read_timeout: Duration) -> (String, Instant) {
    let body = br#"{"query":"SELECT 1"}"#;
    let request = format!(
        "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut tcp = TcpStream::connect(addr).expect("connect");
    tcp.set_read_timeout(Some(read_timeout)).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(2))).unwrap();
    tcp.write_all(request.as_bytes()).unwrap();
    tcp.write_all(body).unwrap();
    tcp.flush().unwrap();
    let mut buf = Vec::new();
    let _ = tcp.read_to_end(&mut buf);
    let done = Instant::now();
    (String::from_utf8_lossy(&buf).into_owned(), done)
}

#[test]
fn handler_deadline_emits_503_then_recovers() {
    let handler_timeout = Duration::from_millis(200);
    let inject_ms: u64 = 500;
    let slack = Duration::from_millis(1_500);

    let (_db, addr, server) = boot(handler_timeout);

    server.set_test_slow_inject_ms(inject_ms);

    let start = Instant::now();
    let (resp, done) = send_health(&addr, Duration::from_secs(5));
    let elapsed = done.duration_since(start);

    assert!(
        resp.starts_with("HTTP/1.1 503"),
        "expected 503 status line, got: {resp:?}"
    );
    let resp_lower = resp.to_ascii_lowercase();
    assert!(
        resp_lower.contains("connection: close"),
        "expected Connection: close, got: {resp:?}"
    );
    assert!(
        !resp_lower.contains("retry-after:"),
        "deadline-503 should not carry Retry-After, got: {resp:?}"
    );

    assert!(
        elapsed <= Duration::from_millis(inject_ms) + slack,
        "handler exit too slow: {elapsed:?}"
    );

    for _ in 0..100 {
        if server.http_limiter().current() == 0 {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        server.http_limiter().current(),
        0,
        "permit should drop when handler exits"
    );

    server.set_test_slow_inject_ms(0);
    let (resp2, _) = send_health(&addr, Duration::from_secs(5));
    assert!(
        resp2.starts_with("HTTP/1.1 2"),
        "subsequent request should succeed, got: {resp2:?}"
    );
}

#[test]
fn fast_request_unaffected_by_deadline() {
    let (_db, addr, _server) = boot(Duration::from_secs(30));
    let (resp, _) = send_health(&addr, Duration::from_secs(5));
    assert!(
        resp.starts_with("HTTP/1.1 2"),
        "fast request should succeed, got: {resp:?}"
    );
}

#[test]
fn one_late_statement_leaves_the_server_ready() {
    let (_db, addr, server) = boot_with_workers(Duration::from_millis(200), Some(2));
    server.set_test_slow_inject_ms(u64::MAX);
    let (timed_out, _) = send_query(&addr, Duration::from_secs(5));
    assert!(timed_out.contains("handler_deadline_exceeded"));

    for path in ["/health/ready", "/health/startup"] {
        let (ready, _) = send_get(&addr, path, Duration::from_secs(5));
        assert!(ready.starts_with("HTTP/1.1 200"), "{path}: {ready:?}");
        assert!(
            ready.contains("overdue_executions") && ready.contains("HTTP POST /query"),
            "{path}: {ready:?}"
        );
    }
    server.set_test_slow_inject_ms(0);
}

#[test]
fn late_statements_in_every_place_make_readiness_fail_until_one_finishes() {
    let (_db, addr, server) = boot_with_workers(Duration::from_millis(200), Some(1));

    server.set_test_slow_inject_ms(u64::MAX);
    let (timed_out, _) = send_query(&addr, Duration::from_secs(5));
    assert!(
        timed_out.starts_with("HTTP/1.1 503"),
        "query should exceed the handler deadline: {timed_out:?}"
    );
    assert!(timed_out.contains("handler_deadline_exceeded"));

    let unready = (0..20)
        .map(|_| send_health_ready(&addr, Duration::from_secs(5)).0)
        .find(|answer| !answer.contains("deadline expired during engine execution"))
        .expect("every readiness probe passed the deadline itself");
    assert!(
        unready.starts_with("HTTP/1.1 503"),
        "readiness must fail after query execution stops making progress: {unready:?}"
    );
    assert!(unready.contains("handler_deadline_exceeded"));
    assert!(unready.contains(r#""status":"unready""#), "{unready:?}");

    server.set_test_slow_inject_ms(0);
    for _ in 0..100 {
        let (ready, _) = send_health_ready(&addr, Duration::from_secs(5));
        if ready.starts_with("HTTP/1.1 200") {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("readiness did not recover after query progress resumed");
}
