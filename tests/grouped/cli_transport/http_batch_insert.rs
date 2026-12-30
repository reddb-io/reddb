#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use reddb::server::RedDBServer;
use reddb::storage::wal::{WalReader, WalRecord};
use reddb::{RedDBOptions, RedDBRuntime};

fn isolated_runtime(tag: &str) -> (support::TempDataDir, RedDBRuntime) {
    let dir = support::temp_data_dir(&format!("batch-http-{tag}"));
    let opts = RedDBOptions::in_memory().with_data_path(dir.join("data.rdb"));
    let rt = RedDBRuntime::with_options(opts).expect("");
    (dir, rt)
}

fn spawn_server(tag: &str) -> (support::TempDataDir, String) {
    std::env::remove_var("RED_ADMIN_TOKEN");
    let (dir, rt) = isolated_runtime(tag);
    let server = RedDBServer::new(rt);
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        let _ = server.serve_on(listener);
    });
    thread::sleep(Duration::from_millis(80));
    let addr = addr.to_string();
    let ddl = r#"{"query": "CREATE TABLE events (id INTEGER, name TEXT)"}"#;
    let (status, body) = http_post(&addr, "/query", ddl, None);
    assert_eq!(status, 200);
    (dir, addr)
}

struct ServerProcess(Child);

impl ServerProcess {
    fn stop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        self.stop();
    }
}

fn spawn_server_process(path: &Path, port: u16) -> ServerProcess {
    let child = Command::new(env!("CARGO_BIN_EXE_red"))
        .args([
            "server",
            "--path",
            path.to_str().expect(""),
            "--http",
            "--http-bind",
            &format!("127.0.0.1:{port}"),
            "--storage-preset",
            "primary-replica-dev",
            "--no-auth",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("");
    ServerProcess(child)
}

#[path = "../../support/free_port.rs"]
mod free_port;
use free_port::free_port;

fn wait_until_listening(process: &mut ServerProcess, addr: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert!(process.0.try_wait().expect("").is_none());
        if TcpStream::connect(addr).is_ok() {
            let (status, _) = http_get(addr, "/health/ready");
            if status == 200 {
                return;
            }
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(25));
    }
}

fn http_post(addr: &str, path: &str, body: &str, idempotency_key: Option<&str>) -> (u16, String) {
    let mut tcp = TcpStream::connect(addr).expect("");
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\n"
    );
    if let Some(key) = idempotency_key {
        req.push_str(&format!("Idempotency-Key: {key}\r\n"));
    }
    req.push_str(&format!("Content-Length: {}\r\n\r\n{}", body.len(), body));
    tcp.write_all(req.as_bytes()).unwrap();
    tcp.flush().unwrap();
    let mut buf = Vec::new();
    let _ = tcp.read_to_end(&mut buf);
    let resp = String::from_utf8_lossy(&buf).to_string();
    let status = resp
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body_idx = resp.find("\r\n\r\n").map(|i| i + 4).unwrap_or(resp.len());
    let body_text = resp[body_idx..].to_string();
    (status, body_text)
}

fn http_get(addr: &str, path: &str) -> (u16, String) {
    let mut tcp = TcpStream::connect(addr).expect("");
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    tcp.write_all(req.as_bytes()).unwrap();
    tcp.flush().unwrap();
    let mut buf = Vec::new();
    let _ = tcp.read_to_end(&mut buf);
    let resp = String::from_utf8_lossy(&buf).to_string();
    let status = resp
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body_idx = resp.find("\r\n\r\n").map(|i| i + 4).unwrap_or(resp.len());
    let body_text = resp[body_idx..].to_string();
    (status, body_text)
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

#[test]
fn batch_happy_path_commits_every_row() {
    let (_dir, addr) = spawn_server("happy");
    let body = r#"[
        {"fields": {"id": 1, "name": "alpha"}},
        {"fields": {"id": 2, "name": "beta"}},
        {"fields": {"id": 3, "name": "gamma"}}
    ]"#;
    let (status, response) = http_post(&addr, "/collections/events/batch", body, None);
    assert_eq!(status, 200);
    assert!(response.contains("\"count\":3"));

    let (scan_status, scan_body) = http_get(&addr, "/collections/events/scan");
    assert_eq!(scan_status, 200);
    assert!(scan_body.contains("alpha"));
    assert!(scan_body.contains("beta"));
    assert!(scan_body.contains("gamma"));
}

#[test]
fn batch_idempotency_key_replay_does_not_re_execute() {
    let (_dir, addr) = spawn_server("idem");
    let body1 = r#"[{"fields": {"id": 10, "name": "only-once"}}]"#;
    let (s1, r1) = http_post(&addr, "/collections/events/batch", body1, Some("k-abc"));
    assert_eq!(s1, 200);
    let body2 = r#"[{"fields": {"id": 99, "name": "should-not-land"}}]"#;
    let (s2, r2) = http_post(&addr, "/collections/events/batch", body2, Some("k-abc"));
    assert_eq!(s2, 200);
    assert_eq!(r1, r2);

    let (_, scan_body) = http_get(&addr, "/collections/events/scan");
    assert!(scan_body.contains("only-once"));
    assert!(!scan_body.contains("should-not-land"));
}

#[test]
fn concurrent_retries_with_one_key_commit_once() {
    let (_dir, addr) = spawn_server("concurrent-idem");
    let workers = 8;
    let barrier = Arc::new(Barrier::new(workers));
    let mut handles = Vec::new();
    for id in 0..workers {
        let addr = addr.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let body = format!(r#"[{{"fields": {{"id": {id}, "name": "writer-{id}"}}}}]"#);
            barrier.wait();
            http_post(
                &addr,
                "/collections/events/batch",
                &body,
                Some("concurrent-retry-token"),
            )
        }));
    }

    let responses: Vec<_> = handles
        .into_iter()
        .map(|handle| handle.join().expect(""))
        .collect();
    assert!(responses.iter().all(|(status, _)| *status == 200));
    assert!(responses.iter().all(|(_, body)| body == &responses[0].1));

    let (scan_status, scan_body) = http_get(&addr, "/collections/events/scan");
    assert_eq!(scan_status, 200);
    assert!(scan_body.contains("\"total\":1"));
}

#[test]
fn same_key_in_two_databases_does_not_cross_contaminate() {
    let (_first_dir, first_addr) = spawn_server("idem-db-one");
    let (_second_dir, second_addr) = spawn_server("idem-db-two");
    let key = Some("same-token-different-databases");

    let (first_status, _) = http_post(
        &first_addr,
        "/collections/events/batch",
        r#"[{"fields": {"id": 1, "name": "database-one"}}]"#,
        key,
    );
    let (second_status, _) = http_post(
        &second_addr,
        "/collections/events/batch",
        r#"[{"fields": {"id": 2, "name": "database-two"}}]"#,
        key,
    );
    assert_eq!(first_status, 200);
    assert_eq!(second_status, 200);

    let (_, first_scan) = http_get(&first_addr, "/collections/events/scan");
    let (_, second_scan) = http_get(&second_addr, "/collections/events/scan");
    assert!(first_scan.contains("database-one"));
    assert!(!first_scan.contains("database-two"));
    assert!(second_scan.contains("database-two"));
    assert!(!second_scan.contains("database-one"));
}

#[test]
fn committed_batch_retry_on_restarted_process_replays_without_duplicate() {
    let dir = support::temp_data_dir("batch-http-durable-idempotency");
    let path = dir.join("data.rdb");
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");

    let mut first = spawn_server_process(&path, port);
    wait_until_listening(&mut first, &addr);
    let (ddl_status, ddl_body) = http_post(
        &addr,
        "/query",
        r#"{"query": "CREATE TABLE events (id INTEGER, name TEXT)"}"#,
        None,
    );
    assert_eq!(ddl_status, 200);

    let first_body = r#"[{"fields": {"id": 10, "name": "committed-before-response-loss"}}]"#;
    let (first_status, first_response) = http_post(
        &addr,
        "/collections/events/batch",
        first_body,
        Some("lost-response-token"),
    );
    assert_eq!(first_status, 200);

    let wal_path = reddb_file::unified_wal_path(&path);
    let atomic_batch = WalReader::open(&wal_path)
        .expect("")
        .iter()
        .collect::<Result<Vec<_>, _>>()
        .expect("")
        .into_iter()
        .find_map(|(_, record)| match record {
            WalRecord::TxCommitBatch { actions, .. }
                if actions
                    .iter()
                    .any(|action| contains_bytes(action, b"committed-before-response-loss")) =>
            {
                Some(actions)
            }
            _ => None,
        })
        .expect("");
    assert!(atomic_batch
        .iter()
        .any(|action| contains_bytes(action, b"red.batch.idempotency")));
    first.stop();

    let mut second = spawn_server_process(&path, port);
    wait_until_listening(&mut second, &addr);
    let retry_body = r#"[{"fields": {"id": 99, "name": "must-not-be-inserted"}}]"#;
    let (retry_status, retry_response) = http_post(
        &addr,
        "/collections/events/batch",
        retry_body,
        Some("lost-response-token"),
    );
    assert_eq!(retry_status, 200);
    assert_eq!(retry_response, first_response);

    let (scan_status, scan_body) = http_get(&addr, "/collections/events/scan");
    assert_eq!(scan_status, 200);
    assert!(scan_body.contains("committed-before-response-loss"));
    assert!(!scan_body.contains("must-not-be-inserted"));
}

#[test]
fn batch_row_failure_rolls_back_whole_batch() {
    let (_dir, addr) = spawn_server("rollback");
    let body = r#"[
        {"fields": {"id": 1, "name": "first"}},
        {"not_fields": {}},
        {"fields": {"id": 3, "name": "third"}}
    ]"#;
    let (status, response) = http_post(&addr, "/collections/events/batch", body, None);
    assert_eq!(status, 400);
    assert!(response.contains("\"row_index\":1"));
    assert!(response.contains("RowParseFailure"));

    let (_, scan_body) = http_get(&addr, "/collections/events/scan");
    assert!(!scan_body.contains("\"name\":\"first\""));
}
