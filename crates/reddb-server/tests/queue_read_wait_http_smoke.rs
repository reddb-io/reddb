use reddb_server::{RedDBRuntime, RedDBServer};
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

struct ServerHandle {
    addr: std::net::SocketAddr,
    server: RedDBServer,
    _join: thread::JoinHandle<std::io::Result<()>>,
}

fn start_server() -> ServerHandle {
    let runtime = RedDBRuntime::in_memory().expect("");
    let server = RedDBServer::new(runtime);
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().expect("");
    let join = server.serve_in_background_on(listener);
    ServerHandle {
        addr,
        server,
        _join: join,
    }
}

fn post_query(addr: std::net::SocketAddr, sql: &str) -> (u16, String) {
    let body = format!("{{\"query\": {}}}", json_string(sql));
    let request = format!(
        "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    let mut stream = TcpStream::connect(addr).expect("");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("");
    stream.write_all(request.as_bytes()).expect("");
    stream.shutdown(Shutdown::Write).expect("");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("");
    parse_http_response(&response)
}

fn parse_http_response(raw: &str) -> (u16, String) {
    let (head, body) = raw.split_once("\r\n\r\n").expect("");
    let status_line = head.lines().next().expect("");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .expect("");
    (status, body.to_string())
}

fn json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn records_count(body: &str) -> usize {
    let start = match body.find("\"records\":[") {
        Some(i) => i + "\"records\":[".len(),
        None => return 0,
    };
    let bytes = body.as_bytes();
    let mut depth = 1usize;
    let mut end = bytes.len();
    for (idx, &b) in bytes[start..].iter().enumerate() {
        match b {
            b'[' | b'{' => depth += 1,
            b']' | b'}' => {
                depth -= 1;
                if depth == 0 {
                    end = start + idx;
                    break;
                }
            }
            _ => {}
        }
    }
    let slice = &body[start..end];
    slice.matches("\"message_id\"").count()
}

#[test]
fn http_wait_returns_empty_after_budget_when_queue_stays_empty() {
    let h = start_server();
    let (s, _) = post_query(h.addr, "CREATE QUEUE qhttp_empty");
    assert_eq!(s, 200);
    let (s, _) = post_query(h.addr, "QUEUE GROUP CREATE qhttp_empty workers");
    assert_eq!(s, 200);

    let started = Instant::now();
    let (status, body) = post_query(
        h.addr,
        "QUEUE READ qhttp_empty GROUP workers CONSUMER c1 COUNT 1 WAIT 800ms",
    );
    let elapsed = started.elapsed();
    assert_eq!(status, 200);
    assert_eq!(records_count(&body), 0);
    assert!(elapsed >= Duration::from_millis(750));
    assert!(elapsed < Duration::from_secs(3));
}

#[test]
fn http_enqueue_during_wait_delivers_message_to_waiter() {
    let h = start_server();
    let (s, _) = post_query(h.addr, "CREATE QUEUE qhttp_wake");
    assert_eq!(s, 200);
    let (s, _) = post_query(h.addr, "QUEUE GROUP CREATE qhttp_wake workers");
    assert_eq!(s, 200);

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
    let (push_status, _) = producer.join().expect("");

    assert_eq!(push_status, 200);
    assert_eq!(status, 200);
    assert_eq!(records_count(&body), 1);
    assert!(body.contains("wakeup"));
    assert!(elapsed < Duration::from_secs(3));
}

#[test]
fn http_wait_above_cap_is_rejected_with_explicit_error() {
    let h = start_server();
    let (s, _) = post_query(h.addr, "CREATE QUEUE qhttp_cap");
    assert_eq!(s, 200);
    let (s, _) = post_query(h.addr, "QUEUE GROUP CREATE qhttp_cap workers");
    assert_eq!(s, 200);

    let started = Instant::now();
    let (status, body) = post_query(
        h.addr,
        "QUEUE READ qhttp_cap GROUP workers CONSUMER c1 COUNT 1 WAIT 999h",
    );
    let elapsed = started.elapsed();

    assert_eq!(status, 400);
    assert!(body.contains("queue.max_wait_ms"));
    assert!(body.contains("60000"));
    assert!(elapsed < Duration::from_secs(1));
}

#[test]
fn http_wait_cancellation_returns_explicit_error_not_empty_timeout() {
    let h = start_server();
    let (s, _) = post_query(h.addr, "CREATE QUEUE qhttp_cancel");
    assert_eq!(s, 200);
    let (s, _) = post_query(h.addr, "QUEUE GROUP CREATE qhttp_cancel workers");
    assert_eq!(s, 200);
    let registry = Arc::clone(&h.server.runtime().queue_wait_registry());
    let canceler = thread::spawn(move || {
        thread::sleep(Duration::from_millis(120));
        registry.cancel_all();
    });

    let (status, body) = post_query(
        h.addr,
        "QUEUE READ qhttp_cancel GROUP workers CONSUMER c1 COUNT 1 WAIT 5s",
    );
    canceler.join().expect("");

    assert_eq!(status, 400);
    assert!(body.contains("WAIT cancelled") || body.contains("shutting down"));
    h.server.runtime().queue_wait_registry().reset_cancelled();
}
