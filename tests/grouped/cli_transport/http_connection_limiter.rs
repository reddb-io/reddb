#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use reddb::server::RedDBServer;

fn send_request(addr: &str, path: &str) -> String {
    send_method(addr, "GET", path)
}

fn send_method(addr: &str, method: &str, path: &str) -> String {
    let mut tcp = TcpStream::connect(addr).expect("");
    tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
    let req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    tcp.write_all(req.as_bytes()).unwrap();
    tcp.flush().unwrap();
    let mut buf = Vec::new();
    let _ = tcp.read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
}

fn spawn_slow_request(addr: String) -> thread::JoinHandle<String> {
    thread::spawn(move || send_request(&addr, "/__test/slow-query"))
}

fn boot(cap: usize) -> (support::TempDbFile, String, RedDBServer) {
    boot_with_health_cap(cap, 4)
}

fn boot_with_execution_workers(
    cap: usize,
    execution_workers: usize,
    handler_timeout: Duration,
) -> (support::TempDbFile, String, RedDBServer) {
    let (db, runtime) = support::persistent_runtime("http-execution-admission");
    let server = RedDBServer::new(runtime)
        .with_http_limiter_cap(cap)
        .with_http_execution_workers(execution_workers)
        .with_handler_timeout(handler_timeout);
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().unwrap().to_string();
    let server_clone = server.clone();
    thread::spawn(move || {
        let _ = server_clone.serve_on(listener);
    });
    thread::sleep(Duration::from_millis(80));
    (db, addr, server)
}

fn boot_with_health_cap(
    cap: usize,
    health_cap: usize,
) -> (support::TempDbFile, String, RedDBServer) {
    let (db, runtime) = support::persistent_runtime("http-connection-limiter");
    let server = RedDBServer::new(runtime)
        .with_http_limiter_cap(cap)
        .with_health_limiter_cap(health_cap);
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().unwrap().to_string();
    let server_clone = server.clone();
    thread::spawn(move || {
        let _ = server_clone.serve_on(listener);
    });
    thread::sleep(Duration::from_millis(80));
    (db, addr, server)
}

#[test]
fn health_reserve_is_exact_bounded_and_independent() {
    let (_db, addr, server) = boot_with_health_cap(1, 1);
    server.set_test_slow_inject_ms(2_000);
    let held_health_addr = addr.clone();
    let held_health = thread::spawn(move || send_request(&held_health_addr, "/health/live"));
    for _ in 0..50 {
        if server.health_limiter().current() == 1 {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(server.health_limiter().current(), 1);
    assert_eq!(server.http_limiter().current(), 0);
    let rejected_health = send_request(&addr, "/health/startup");
    assert!(rejected_health.starts_with("HTTP/1.1 503"));
    assert!(rejected_health.contains("health_reserve_exhausted"));
    let held_query_addr = addr.clone();
    let held_query = thread::spawn(move || send_request(&held_query_addr, "/__test/normal-query"));
    for _ in 0..50 {
        if server.http_limiter().current() == 1 {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(server.http_limiter().current(), 1);
    assert_eq!(server.health_limiter().current(), 1);
    for (method, path) in [("GET", "/health/live/extra"), ("POST", "/health/live")] {
        let rejected = send_method(&addr, method, path);
        assert!(rejected.starts_with("HTTP/1.1 503"));
    }
    server.set_test_slow_inject_ms(0);
    let health = held_health.join().expect("");
    assert!(health.starts_with("HTTP/1.1 2"));
    let query = held_query.join().expect("");
    assert!(query.starts_with("HTTP/1.1 404"));
}

#[test]
fn rejects_with_503_when_cap_saturated_then_recovers() {
    let cap = 1;
    let (_db, addr, server) = boot(cap);
    server.set_test_slow_inject_ms(u64::MAX);
    let mut held = Vec::new();
    for _ in 0..cap {
        held.push(spawn_slow_request(addr.clone()));
    }
    for _ in 0..500 {
        if server.http_limiter().current() == cap {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(server.http_limiter().current(), cap);
    let text = send_request(&addr, "/__test/rejected-query");
    assert!(text.starts_with("HTTP/1.1 503"));
    let text_lower = text.to_ascii_lowercase();
    assert!(text_lower.contains("retry-after: 5"));
    assert!(text.contains("global_inflight_exhausted"));
    assert!(text.contains("\"resource\":\"http_inflight_requests\""));
    assert!(text.contains("\"incident_id\":\"overload-"));
    let health = send_request(&addr, "/health/ready");
    assert_eq!(server.http_limiter().current(), cap);
    assert!(health.starts_with("HTTP/1.1 2"));
    server.set_test_slow_inject_ms(0);
    for handle in held {
        let body = handle.join().expect("");
        assert!(body.starts_with("HTTP/1.1 404"));
    }
    for _ in 0..100 {
        if server.http_limiter().current() == 0 {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(server.http_limiter().current(), 0);
    thread::sleep(Duration::from_millis(100));
    let mut tcp = TcpStream::connect(&addr).expect("");
    tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
    tcp.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    tcp.flush().unwrap();
    let mut buf = Vec::new();
    let _ = tcp.read_to_end(&mut buf);
    let resp = String::from_utf8_lossy(&buf);
    let resp_lower = resp.to_ascii_lowercase();
    let is_limiter_reject = resp.starts_with("HTTP/1.1 503")
        && resp_lower.contains("retry-after: 5")
        && resp_lower.contains("server at capacity");
    assert!(!is_limiter_reject);
}

#[test]
fn queues_admitted_requests_without_exceeding_execution_workers() {
    let cap = 3;
    let (_db, addr, server) = boot_with_execution_workers(cap, 1, Duration::from_secs(30));
    server.set_test_slow_inject_ms(2_000);
    let mut held = Vec::new();
    for _ in 0..cap {
        held.push(spawn_slow_request(addr.clone()));
    }
    for _ in 0..100 {
        if server.http_limiter().current() == cap
            && server.http_execution_active() == 1
            && server.http_execution_queued() == 2
        {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(server.http_limiter().current(), cap);
    assert_eq!(server.http_execution_workers(), 1);
    assert_eq!(server.http_execution_active(), 1);
    assert_eq!(server.http_execution_queued(), 2);
    let rejected = send_request(&addr, "/__test/envelope-full");
    assert!(rejected.starts_with("HTTP/1.1 503"));
    server.set_test_slow_inject_ms(0);
    for handle in held {
        let response = handle.join().expect("");
        assert!(response.starts_with("HTTP/1.1 404"));
    }
    for _ in 0..100 {
        if server.http_limiter().current() == 0
            && server.http_execution_active() == 0
            && server.http_execution_queued() == 0
        {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(server.http_limiter().current(), 0);
    assert_eq!(server.http_execution_active(), 0);
    assert_eq!(server.http_execution_queued(), 0);
}

#[test]
fn queue_wait_consumes_the_total_handler_deadline() {
    let (_db, addr, server) = boot_with_execution_workers(2, 1, Duration::from_millis(100));
    server.set_test_slow_inject_ms(500);
    let active = spawn_slow_request(addr.clone());
    for _ in 0..100 {
        if server.http_execution_active() == 1 {
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(server.http_execution_active(), 1);
    let queued = send_request(&addr, "/__test/queued-timeout");
    assert!(queued.starts_with("HTTP/1.1 503"));
    assert!(queued.contains("execution_queue_timeout"));
    assert!(queued.contains("request deadline expired while waiting to execute"));
    assert_eq!(server.http_execution_queued(), 0);
    let active_response = active.join().expect("");
    assert!(active_response.starts_with("HTTP/1.1 503"));
    assert!(active_response.contains("handler_deadline_exceeded"));
    server.set_test_slow_inject_ms(0);
    for _ in 0..100 {
        if server.http_limiter().current() == 0 && server.http_execution_active() == 0 {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(server.http_limiter().current(), 0);
    assert_eq!(server.http_execution_active(), 0);
}
