#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use reddb::server::RedDBServer;

fn boot(cap: usize, handler_timeout: Duration) -> (support::TempDbFile, String, RedDBServer) {
    let (db, runtime) = support::persistent_runtime("http-handler-metrics");
    let server = RedDBServer::new(runtime)
        .with_http_limiter_cap(cap)
        .with_http_execution_workers(1)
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

fn send_request(addr: &str, path: &str) -> String {
    let mut tcp = TcpStream::connect(addr).expect("");
    tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    tcp.write_all(req.as_bytes()).unwrap();
    tcp.flush().unwrap();
    let mut buf = Vec::new();
    let _ = tcp.read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
}

fn spawn_slow_request(addr: String) -> thread::JoinHandle<String> {
    thread::spawn(move || send_request(&addr, "/__test/slow-query"))
}

fn metric_value(body: &str, line_prefix: &str) -> u64 {
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix(line_prefix) {
            let value = rest.trim();
            return value
                .parse::<u64>()
                .unwrap_or_else(|_| panic!("{line_prefix:?} {rest:?}"));
        }
    }
    panic!("{line_prefix:?} {body}")
}

fn metric_value_f64(body: &str, line_prefix: &str) -> f64 {
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix(line_prefix) {
            let value = rest.trim();
            return value
                .parse::<f64>()
                .unwrap_or_else(|_| panic!("{line_prefix:?} {rest:?}"));
        }
    }
    panic!("{line_prefix:?} {body}")
}

#[test]
fn metrics_emit_admission_and_execution_series_with_expected_label_sets() {
    let cap = 2;
    let handler_timeout = Duration::from_millis(3_000);
    let (_db, addr, server) = boot(cap, handler_timeout);
    let happy = send_request(&addr, "/");
    assert!(happy.starts_with("HTTP/1.1 2"));
    server.set_test_slow_inject_ms(2_000);
    let mut held = Vec::new();
    for _ in 0..cap {
        held.push(spawn_slow_request(addr.clone()));
    }
    for _ in 0..50 {
        if server.http_limiter().current() == cap {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(server.http_limiter().current(), cap);
    let rejected = send_request(&addr, "/__test/rejected-query");
    assert!(rejected.starts_with("HTTP/1.1 503"));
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
    thread::sleep(Duration::from_millis(100));
    server.set_test_slow_inject_ms(4_000);
    let timed_out = send_request(&addr, "/__test/timed-out-query");
    assert!(timed_out.starts_with("HTTP/1.1 503"));
    server.set_test_slow_inject_ms(0);
    for _ in 0..100 {
        if server.http_limiter().current() == 0 {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let metrics = send_request(&addr, "/metrics");
    assert!(metrics.starts_with("HTTP/1.1 200"));
    let body = metrics.split("\r\n\r\n").nth(1).unwrap_or("");
    assert_eq!(
        metric_value(body, "http_handler_cap{transport=\"http\"} "),
        cap as u64
    );
    assert_eq!(
        metric_value(body, "http_handler_cap{transport=\"https\"} "),
        cap as u64
    );
    assert_eq!(metric_value(body, "http_execution_workers "), 1);
    assert_eq!(metric_value(body, "http_execution_active "), 1);
    assert_eq!(metric_value(body, "http_execution_queued "), 0);
    assert_eq!(metric_value(body, "http_execution_queue_capacity "), 1);
    assert_eq!(
        metric_value(body, "http_active_handler_threads{transport=\"http\"} "),
        1
    );
    assert_eq!(
        metric_value(body, "http_active_handler_threads{transport=\"https\"} "),
        1
    );
    let http_cap_rejected = metric_value(
        body,
        "http_handler_rejected_total{transport=\"http\",reason=\"cap_exhausted\"} ",
    );
    assert!(http_cap_rejected >= 1);
    let http_timeout_rejected = metric_value(
        body,
        "http_handler_rejected_total{transport=\"http\",reason=\"handler_timeout\"} ",
    );
    assert!(http_timeout_rejected >= 1);
    assert_eq!(
        metric_value(
            body,
            "http_handler_rejected_total{transport=\"https\",reason=\"cap_exhausted\"} "
        ),
        0
    );
    assert_eq!(
        metric_value(
            body,
            "http_handler_rejected_total{transport=\"https\",reason=\"handler_timeout\"} "
        ),
        0
    );
    let http_count = metric_value(
        body,
        "http_handler_duration_seconds_count{transport=\"http\"} ",
    );
    assert!(http_count >= 1);
    assert_eq!(
        metric_value(
            body,
            "http_handler_duration_seconds_count{transport=\"https\"} "
        ),
        0
    );
    assert_eq!(
        metric_value(
            body,
            "http_handler_duration_seconds_bucket{transport=\"http\",le=\"+Inf\"} "
        ),
        http_count
    );
    let sum = metric_value_f64(
        body,
        "http_handler_duration_seconds_sum{transport=\"http\"} ",
    );
    assert!(sum >= 0.0);
    let queue_wait_count = metric_value(
        body,
        "http_execution_queue_wait_seconds_count{transport=\"http\"} ",
    );
    assert!(queue_wait_count >= 1);
    assert_eq!(
        metric_value(
            body,
            "http_execution_queue_wait_seconds_count{transport=\"https\"} "
        ),
        0
    );
    let metrics2 = send_request(&addr, "/metrics");
    let body2 = metrics2.split("\r\n\r\n").nth(1).unwrap_or("");
    let http_cap_rejected_2 = metric_value(
        body2,
        "http_handler_rejected_total{transport=\"http\",reason=\"cap_exhausted\"} ",
    );
    let http_timeout_rejected_2 = metric_value(
        body2,
        "http_handler_rejected_total{transport=\"http\",reason=\"handler_timeout\"} ",
    );
    let http_count_2 = metric_value(
        body2,
        "http_handler_duration_seconds_count{transport=\"http\"} ",
    );
    assert!(http_cap_rejected_2 >= http_cap_rejected);
    assert!(http_timeout_rejected_2 >= http_timeout_rejected);
    assert!(http_count_2 >= http_count);
}
