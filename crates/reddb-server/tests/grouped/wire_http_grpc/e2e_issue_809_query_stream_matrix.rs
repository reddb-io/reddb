#[path = "../../support/stream_helpers.rs"]
mod stream_helpers;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::thread;
use std::time::{Duration, Instant};
use stream_helpers::{
    cursor_token, json_string, post_cancel, post_query, put_config, request_collect, request_raw,
    seed_users, split_head_body, start_server, stream_lines_with_count as stream_lines,
};

fn post_stream(
    addr: std::net::SocketAddr,
    body: &str,
    extra_headers: &[(&str, &str)],
    read_chunk_size: Option<usize>,
    inter_read_delay: Option<Duration>,
) -> Vec<u8> {
    request_raw(
        addr,
        "POST",
        "/query/stream",
        extra_headers,
        body,
        read_chunk_size,
        inter_read_delay,
    )
}

fn token_after_needle(text: &str) -> Option<String> {
    let needle = "\"token\":\"";
    let start = text.find(needle)? + needle.len();
    let rest = &text[start..];
    let end = rest.find('"')?;
    Some(rest[..end].to_string())
}

const TENANT_ACME: (&str, &str) = ("x-reddb-tenant", "acme");
const TENANT_EVIL: (&str, &str) = ("x-reddb-tenant", "evil-corp");
const PRINCIPAL_ALICE: (&str, &str) = ("Authorization", "Bearer alice-token");
const PRINCIPAL_MALLORY: (&str, &str) = ("Authorization", "Bearer mallory-token");

fn seed_big(addr: std::net::SocketAddr, n: usize) {
    let (s, b) = post_query(addr, "CREATE TABLE big (id INT)");
    assert_eq!(s, 200);
    let mut i = 0usize;
    while i < n {
        let end = (i + 1000).min(n);
        let mut values = String::new();
        for j in i..end {
            if j > i {
                values.push_str(", ");
            }
            values.push_str(&format!("({j})"));
        }
        let (s, b) = post_query(addr, &format!("INSERT INTO big (id) VALUES {values}"));
        assert_eq!(s, 200);
        i = end;
    }
}

fn open_cursor(addr: std::net::SocketAddr) -> String {
    let raw = post_stream(
        addr,
        &format!(
            "{{\"query\": {}}}",
            json_string("SELECT id, name FROM users")
        ),
        &[TENANT_ACME, PRINCIPAL_ALICE],
        None,
        None,
    );
    let (head, lines, _chunks) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"));
    cursor_token(&lines)
}

#[test]
fn chunk_order_is_descriptor_then_cursor_then_rows_then_end() {
    let h = start_server();
    seed_users(h.addr);
    let raw = post_stream(
        h.addr,
        &format!(
            "{{\"query\": {}}}",
            json_string("SELECT id, name FROM users")
        ),
        &[TENANT_ACME, PRINCIPAL_ALICE],
        None,
        None,
    );
    let (head, lines, _chunks) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"));
    assert!(head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked"));
    assert!(head.to_ascii_lowercase().contains("application/x-ndjson"));
    assert!(lines[0].starts_with("{\"descriptor\":"));
    assert!(
        lines[0].contains("\"schema_fingerprint\"")
            && lines[0].contains("\"id\"")
            && lines[0].contains("\"name\"")
    );
    assert!(lines[1].starts_with("{\"cursor\":"));
    assert!(
        lines[1].contains("\"token\":\"")
            && lines[1].contains("\"snapshot_lsn\":")
            && lines[1].contains("\"ttl_ms\":")
            && lines[1].contains("\"expires_at_ms\":")
    );
    let rows = lines.iter().filter(|l| l.starts_with("{\"row\":")).count();
    assert_eq!(rows, 2);
    let end = lines.last().unwrap();
    assert!(end.starts_with("{\"end\":") && end.contains("\"row_count\":2"));
}

#[test]
fn paging_streams_every_row_once_across_multiple_chunks() {
    let h = start_server();
    const N: usize = 1500;
    seed_big(h.addr, N);
    let raw = post_stream(
        h.addr,
        &format!("{{\"query\": {}}}", json_string("SELECT id FROM big")),
        &[TENANT_ACME, PRINCIPAL_ALICE],
        None,
        None,
    );
    let (head, lines, chunks) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"));
    assert!(chunks >= 2);
    let rows = lines.iter().filter(|l| l.starts_with("{\"row\":")).count();
    assert_eq!(rows, N);
    assert!(
        lines
            .last()
            .unwrap()
            .contains(&format!("\"row_count\":{N}")),
        "{}",
        lines.last().unwrap()
    );
}

#[test]
fn representative_long_running_read_drains_complete_under_a_slow_reader() {
    let h = start_server();
    const N: usize = 2000;
    seed_big(h.addr, N);
    let raw = post_stream(
        h.addr,
        &format!("{{\"query\": {}}}", json_string("SELECT id FROM big")),
        &[TENANT_ACME, PRINCIPAL_ALICE],
        Some(256),
        Some(Duration::from_millis(1)),
    );
    let (head, lines, chunks) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"));
    assert!(lines[0].starts_with("{\"descriptor\":"));
    assert!(chunks >= 2);
    let ids: Vec<usize> = lines
        .iter()
        .filter(|l| l.starts_with("{\"row\":"))
        .map(|l| {
            let needle = "\"id\":";
            let start = l.find(needle).expect("") + needle.len();
            let rest = &l[start..];
            let end = rest
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len());
            rest[..end].parse::<usize>().expect("")
        })
        .collect();
    assert_eq!(ids.len(), N);
    assert_eq!(ids, (0..N).collect::<Vec<_>>());
}

#[test]
fn read_only_gate_refuses_mutation_without_streaming() {
    let h = start_server();
    seed_users(h.addr);
    let raw = post_stream(
        h.addr,
        &format!(
            "{{\"query\": {}}}",
            json_string("INSERT INTO users (id, name) VALUES (3, 'carol')")
        ),
        &[TENANT_ACME, PRINCIPAL_ALICE],
        None,
        None,
    );
    let (head, body) = split_head_body(&raw);
    assert!(head.starts_with("HTTP/1.1 400"));
    assert!(!head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked"));
    let body = String::from_utf8_lossy(&body);
    assert!(
        body.contains("\"code\":\"stream_unsupported_statement\"")
            && body.contains("\"statement_kind\":\"mutation\"")
    );
    let (_s, after) = post_query(h.addr, "SELECT id FROM users");
    assert!(!after.contains("carol") && !after.contains("\"id\":3"));
}

#[test]
fn cursor_resume_restreams_the_pinned_view() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr);
    let raw = post_stream(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string(&token)),
        &[TENANT_ACME, PRINCIPAL_ALICE],
        None,
        None,
    );
    let (head, lines, _chunks) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"));
    assert!(lines[0].starts_with("{\"descriptor\":"));
    let rows = lines.iter().filter(|l| l.starts_with("{\"row\":")).count();
    assert_eq!(rows, 2);
}

#[test]
fn authorization_scope_masks_foreign_tenant_and_principal_as_404() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr);
    let (status, body) = request_collect(
        h.addr,
        "POST",
        "/query/stream",
        &[TENANT_EVIL, PRINCIPAL_ALICE],
        &format!("{{\"cursor\": {}}}", json_string(&token)),
    );
    assert_eq!(status, 404);
    assert!(body.contains("cursor_not_found"));
    assert!(!body.contains(&token) && !body.to_ascii_lowercase().contains("forbidden"));
    let (status, body) = request_collect(
        h.addr,
        "POST",
        "/query/stream",
        &[TENANT_ACME, PRINCIPAL_MALLORY],
        &format!("{{\"cursor\": {}}}", json_string(&token)),
    );
    assert_eq!(status, 404);
    assert!(body.contains("cursor_not_found"));
    let raw = post_stream(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string(&token)),
        &[TENANT_ACME, PRINCIPAL_ALICE],
        None,
        None,
    );
    let (head, _lines, _chunks) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"));
}

#[test]
fn cursor_expiry_after_ttl_is_refused_410_to_owner() {
    let h = start_server();
    seed_users(h.addr);
    let (s, b) = put_config(h.addr, "stream.snapshot.ttl_ms", "1");
    assert_eq!(s, 200);
    let token = open_cursor(h.addr);
    thread::sleep(Duration::from_millis(20));
    let (status, body) = request_collect(
        h.addr,
        "POST",
        "/query/stream",
        &[TENANT_ACME, PRINCIPAL_ALICE],
        &format!("{{\"cursor\": {}}}", json_string(&token)),
    );
    assert_eq!(status, 410);
    assert!(body.contains("cursor_expired"));
}

#[test]
fn explicit_cancel_tombstones_and_resume_is_refused_409() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr);
    let (status, body) = post_cancel(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string(&token)),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    assert_eq!(status, 200);
    assert!(body.contains("\"status\":\"cancelled\""));
    let (status, body) = post_cancel(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string(&token)),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    assert_eq!(status, 200);
    let (status, body) = request_collect(
        h.addr,
        "POST",
        "/query/stream",
        &[TENANT_ACME, PRINCIPAL_ALICE],
        &format!("{{\"cursor\": {}}}", json_string(&token)),
    );
    assert_eq!(status, 409);
    assert!(body.contains("cursor_cancelled"));
}

#[test]
fn client_disconnect_midstream_tombstones_the_cursor() {
    let h = start_server();
    seed_big(h.addr, 20_000);
    let body = format!("{{\"query\": {}}}", json_string("SELECT id FROM big"));
    let request = format!(
        "POST /query/stream HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n{}: {}\r\n{}: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        TENANT_ACME.0,
        TENANT_ACME.1,
        PRINCIPAL_ALICE.0,
        PRINCIPAL_ALICE.1,
        body.len(),
        body
    );
    let mut stream = TcpStream::connect(h.addr).expect("");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("");
    stream.write_all(request.as_bytes()).expect("");
    stream.shutdown(Shutdown::Write).expect("");
    let mut prefix = Vec::new();
    let mut buf = [0u8; 512];
    let token = loop {
        let n = stream.read(&mut buf).expect("");
        if n == 0 {
            panic!();
        }
        prefix.extend_from_slice(&buf[..n]);
        let text = String::from_utf8_lossy(&prefix);
        if let Some(tok) = token_after_needle(&text) {
            break tok;
        }
        assert!(prefix.len() < 64 * 1024);
    };
    stream.shutdown(Shutdown::Both).ok();
    drop(stream);
    let deadline = Instant::now() + Duration::from_secs(10);
    let (status, resume_body) = loop {
        let result = request_collect(
            h.addr,
            "POST",
            "/query/stream",
            &[TENANT_ACME, PRINCIPAL_ALICE],
            &format!("{{\"cursor\": {}}}", json_string(&token)),
        );
        if result.0 == 409 || Instant::now() >= deadline {
            break result;
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(status, 409);
    assert!(resume_body.contains("cursor_cancelled"));
}
