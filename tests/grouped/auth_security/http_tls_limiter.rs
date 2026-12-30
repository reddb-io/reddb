#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use reddb::server::tls::{build_server_config, HttpTlsConfig};
use reddb::server::RedDBServer;
use rustls::pki_types::{CertificateDer, ServerName};

fn write_self_signed(dir: &std::path::Path) -> (PathBuf, PathBuf, Vec<u8>) {
    use rcgen::{CertificateParams, KeyPair};
    let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    params
        .subject_alt_names
        .push(rcgen::SanType::IpAddress(std::net::IpAddr::V4(
            std::net::Ipv4Addr::LOCALHOST,
        )));
    let key_pair = KeyPair::generate().unwrap();
    let cert = params.self_signed(&key_pair).unwrap();
    let cert_pem = cert.pem();
    let key_pem = key_pair.serialize_pem();
    let cert_der = cert.der().to_vec();
    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    std::fs::write(&cert_path, &cert_pem).unwrap();
    std::fs::write(&key_path, &key_pem).unwrap();
    (cert_path, key_path, cert_der)
}

fn build_tls_config(label: &str) -> (support::TempDataDir, Arc<rustls::ServerConfig>, Vec<u8>) {
    let dir = support::temp_data_dir(&format!("http-tls-limiter-{label}"));
    let (cert_path, key_path, der) = write_self_signed(&dir);
    let cfg = HttpTlsConfig {
        cert_path,
        key_path,
        client_ca_path: None,
    };
    let server_config = build_server_config(&cfg).expect("");
    (dir, server_config, der)
}

fn client_config_trusting(cert_der: &[u8]) -> Arc<rustls::ClientConfig> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(CertificateDer::from(cert_der.to_vec())).unwrap();
    let client_config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Arc::new(client_config)
}

fn http_get(addr: &str, path: &str) -> String {
    let mut tcp = match TcpStream::connect(addr) {
        Ok(s) => s,
        Err(e) => return format!("<connect-err {e:?}>"),
    };
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    let write_res = tcp.write_all(req.as_bytes()).and_then(|_| tcp.flush());
    let mut buf = Vec::new();
    let read_res = tcp.read_to_end(&mut buf);
    let body = String::from_utf8_lossy(&buf).to_string();
    if body.is_empty() {
        format!(
            "<no-body write={:?} read={:?}>",
            write_res.is_err(),
            read_res.is_err()
        )
    } else {
        body
    }
}

fn spawn_http_get(addr: String, path: &'static str) -> thread::JoinHandle<String> {
    thread::spawn(move || http_get(&addr, path))
}

fn wait_for_limiter(server: &RedDBServer, target: usize) -> bool {
    for _ in 0..500 {
        if server.http_limiter().current() == target {
            return true;
        }
        thread::sleep(Duration::from_millis(20));
    }
    server.http_limiter().current() == target
}

fn tls_get(addr: &str, client_cfg: Arc<rustls::ClientConfig>, path: &str) -> String {
    timed_tls_get(addr, client_cfg, path).0
}

fn timed_tls_get(
    addr: &str,
    client_cfg: Arc<rustls::ClientConfig>,
    path: &str,
) -> (String, Duration) {
    let server_name: ServerName<'static> = ServerName::try_from("localhost").unwrap();
    let mut conn = rustls::ClientConnection::new(client_cfg, server_name).unwrap();
    let mut tcp = TcpStream::connect(addr).expect("");
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut stream = rustls::Stream::new(&mut conn, &mut tcp);
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    let write_res = stream
        .write_all(req.as_bytes())
        .and_then(|_| stream.flush());
    let sent = Instant::now();
    let mut buf = Vec::new();
    let read_res = stream.read_to_end(&mut buf);
    let body = String::from_utf8_lossy(&buf).to_string();
    let response = if body.is_empty() {
        format!(
            "<no-body write={:?} read={:?}>",
            write_res.is_err(),
            read_res.is_err()
        )
    } else {
        body
    };
    (response, sent.elapsed())
}

fn spawn_tls_get(
    addr: String,
    client_cfg: Arc<rustls::ClientConfig>,
    path: &'static str,
) -> thread::JoinHandle<String> {
    thread::spawn(move || tls_get(&addr, client_cfg, path))
}

#[test]
fn tls_rejection_when_clear_text_saturates_then_recovers() {
    let cap = 1;
    let (_dir, tls_cfg, cert_der) = build_tls_config("cross");
    let (_db, runtime) = support::persistent_runtime("http-tls-limiter-cross");
    let server = RedDBServer::new(runtime).with_http_limiter_cap(cap);
    let clear_listener = TcpListener::bind("127.0.0.1:0").expect("");
    let clear_addr = clear_listener.local_addr().unwrap().to_string();
    let tls_listener = TcpListener::bind("127.0.0.1:0").expect("");
    let tls_addr = tls_listener.local_addr().unwrap().to_string();
    let s1 = server.clone();
    thread::spawn(move || {
        let _ = s1.serve_on(clear_listener);
    });
    let s2 = server.clone();
    let cfg_arc = Arc::clone(&tls_cfg);
    thread::spawn(move || {
        let _ = s2.serve_tls_on(tls_listener, cfg_arc);
    });
    thread::sleep(Duration::from_millis(120));
    server.set_test_slow_inject_ms(u64::MAX);
    let mut held = Vec::new();
    for _ in 0..cap {
        held.push(spawn_http_get(clear_addr.clone(), "/__test/slow-query"));
    }
    assert!(
        wait_for_limiter(&server, cap),
        "{}",
        server.http_limiter().current()
    );
    let client_cfg = client_config_trusting(&cert_der);
    let body = tls_get(&tls_addr, Arc::clone(&client_cfg), "/__test/rejected-query");
    assert!(body.starts_with("HTTP/1.1 503"));
    assert!(body.to_ascii_lowercase().contains("retry-after: 5"));
    server.set_test_slow_inject_ms(0);
    for handle in held {
        let body = handle.join().expect("");
        assert!(body.starts_with("HTTP/1.1 404"));
    }
    assert!(
        wait_for_limiter(&server, 0),
        "{}",
        server.http_limiter().current()
    );
    thread::sleep(Duration::from_millis(100));
    let body2 = tls_get(&tls_addr, client_cfg, "/health/live");
    assert!(body2.starts_with("HTTP/1.1 2"));
}

#[test]
fn tls_handler_deadline_emits_503_then_recovers() {
    let handler_timeout = Duration::from_secs(2);
    let inject_ms: u64 = 6_000;
    let drain_guard = Duration::from_secs(30);
    let (_dir, tls_cfg, cert_der) = build_tls_config("deadline");
    let (_db, runtime) = support::persistent_runtime("http-tls-limiter-deadline");
    let server = RedDBServer::new(runtime).with_handler_timeout(handler_timeout);
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().unwrap().to_string();
    let server_clone = server.clone();
    let cfg_arc = Arc::clone(&tls_cfg);
    thread::spawn(move || {
        let _ = server_clone.serve_tls_on(listener, cfg_arc);
    });
    thread::sleep(Duration::from_millis(100));
    server.set_test_slow_inject_ms(inject_ms);
    let client_cfg = client_config_trusting(&cert_der);
    let (body, elapsed) = timed_tls_get(&addr, Arc::clone(&client_cfg), "/__test/timed-out-query");
    assert!(body.starts_with("HTTP/1.1 503"));
    let body_lower = body.to_ascii_lowercase();
    assert!(body_lower.contains("connection: close"));
    assert!(!body_lower.contains("retry-after:"));
    assert!(elapsed < Duration::from_millis(inject_ms));
    let drain_started = Instant::now();
    while server.http_limiter().current() != 0 && drain_started.elapsed() < drain_guard {
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(server.http_limiter().current(), 0);
    server.set_test_slow_inject_ms(0);
    let body2 = tls_get(&addr, client_cfg, "/health/live");
    assert!(body2.starts_with("HTTP/1.1 2"));
}

#[test]
fn tls_saturation_rejects_both_transports_then_recovers() {
    let cap = 1;
    let (_dir, tls_cfg, cert_der) = build_tls_config("mixed");
    let (_db, runtime) = support::persistent_runtime("http-tls-limiter-mixed");
    let server = RedDBServer::new(runtime).with_http_limiter_cap(cap);
    let clear_listener = TcpListener::bind("127.0.0.1:0").expect("");
    let clear_addr = clear_listener.local_addr().unwrap().to_string();
    let tls_listener = TcpListener::bind("127.0.0.1:0").expect("");
    let tls_addr = tls_listener.local_addr().unwrap().to_string();
    let s1 = server.clone();
    thread::spawn(move || {
        let _ = s1.serve_on(clear_listener);
    });
    let s2 = server.clone();
    let cfg_arc = Arc::clone(&tls_cfg);
    thread::spawn(move || {
        let _ = s2.serve_tls_on(tls_listener, cfg_arc);
    });
    thread::sleep(Duration::from_millis(120));
    let client_cfg = client_config_trusting(&cert_der);
    server.set_test_slow_inject_ms(u64::MAX);
    let hold_https = spawn_tls_get(
        tls_addr.clone(),
        Arc::clone(&client_cfg),
        "/__test/slow-query",
    );
    assert!(
        wait_for_limiter(&server, cap),
        "{}",
        server.http_limiter().current()
    );
    let http_body = http_get(&clear_addr, "/__test/rejected-query");
    assert!(http_body.starts_with("HTTP/1.1 503"));
    assert!(http_body.to_ascii_lowercase().contains("retry-after: 5"));
    let https_body = tls_get(&tls_addr, Arc::clone(&client_cfg), "/__test/rejected-query");
    assert!(https_body.starts_with("HTTP/1.1 503"));
    assert!(https_body.to_ascii_lowercase().contains("retry-after: 5"));
    server.set_test_slow_inject_ms(0);
    let https_done = hold_https.join().expect("");
    assert!(https_done.starts_with("HTTP/1.1 404"));
    assert!(
        wait_for_limiter(&server, 0),
        "{}",
        server.http_limiter().current()
    );
    thread::sleep(Duration::from_millis(100));
    let http_ok = http_get(&clear_addr, "/health/live");
    assert!(http_ok.starts_with("HTTP/1.1 2"));
    let https_ok = tls_get(&tls_addr, client_cfg, "/health/live");
    assert!(https_ok.starts_with("HTTP/1.1 2"));
}
