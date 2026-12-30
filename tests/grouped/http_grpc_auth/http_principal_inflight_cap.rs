#[path = "../../support/mod.rs"]
mod support;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use reddb::server::RedDBServer;

fn post_query(addr: &str, token: &str) -> String {
    let mut tcp = TcpStream::connect(addr).expect("");
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let body = br#"{"query":"SELECT 1"}"#;
    let request = format!(
        "POST /query HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    tcp.write_all(request.as_bytes()).unwrap();
    tcp.write_all(body).unwrap();
    tcp.flush().unwrap();
    let mut buf = Vec::new();
    let _ = tcp.read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).to_string()
}

fn boot(cap: usize, slow_ms: u64) -> (support::TempDbFile, String, RedDBServer) {
    let (db, runtime) = support::persistent_runtime("principal-inflight-http");
    let server = RedDBServer::new(runtime).with_principal_inflight_cap(cap);
    server.set_test_slow_inject_ms(slow_ms);
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().unwrap().to_string();
    let bg = server.clone();
    bg.serve_in_background_on(listener);
    thread::sleep(Duration::from_millis(80));
    (db, addr, server)
}

#[test]
fn over_cap_principal_gets_structured_429_others_unaffected_then_recovers() {
    let (_db, addr, server) = boot(1, 700);
    let addr_a = addr.clone();
    let a = thread::spawn(move || post_query(&addr_a, "alice-token"));
    let mut in_flight = false;
    for _ in 0..200 {
        if server.principal_limiter().tracked_principals() >= 1 {
            in_flight = true;
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert!(in_flight);
    let b = post_query(&addr, "alice-token");
    assert!(b.starts_with("HTTP/1.1 429"));
    assert!(b.to_ascii_lowercase().contains("retry-after:"));
    assert!(b.contains("principal_inflight_exhausted"));
    assert!(b.contains("\"limit\":1"));
    let c = post_query(&addr, "bob-token");
    assert!(!c.starts_with("HTTP/1.1 429"));
    let _ = a.join().unwrap();
    assert_eq!(server.principal_limiter().rejected_total(), 1);
    let d = post_query(&addr, "alice-token");
    assert!(!d.starts_with("HTTP/1.1 429"));
}

#[test]
fn disabled_cap_admits_unlimited_concurrency_per_principal() {
    let (_db, addr, _server) = boot(0, 300);

    let mut handles = Vec::new();
    for _ in 0..6 {
        let addr = addr.clone();
        handles.push(thread::spawn(move || post_query(&addr, "same-token")));
    }
    for h in handles {
        let resp = h.join().unwrap();
        assert!(!resp.starts_with("HTTP/1.1 429"));
    }
}
