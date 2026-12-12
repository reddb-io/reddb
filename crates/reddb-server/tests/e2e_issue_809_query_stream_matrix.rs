//! Issue #809 / PRD #750 (750e) — streaming-read full contract matrix.

#[path = "support/query_stream_cursor.rs"]
mod query_stream_cursor;
#[path = "support/query_stream_http.rs"]
mod query_stream_http;

use query_stream_cursor::{
    open_cursor, token_after_needle, PRINCIPAL_ALICE, TENANT_ACME, TENANT_EVIL,
};
use query_stream_http::{
    json_string, post_query, post_stream, request_collect, seed_users, split_head_body,
    start_server, stream_lines,
};
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

const PRINCIPAL_MALLORY: (&str, &str) = ("Authorization", "Bearer mallory-token");

fn seed_big(addr: SocketAddr, n: usize) {
    let (s, b) = post_query(addr, "CREATE TABLE big (id INT)");
    assert_eq!(s, 200, "create big: {b}");
    for start in (0..n).step_by(1000) {
        let end = (start + 1000).min(n);
        let values = (start..end)
            .map(|j| format!("({j})"))
            .collect::<Vec<_>>()
            .join(", ");
        let (s, b) = post_query(addr, &format!("INSERT INTO big (id) VALUES {values}"));
        assert_eq!(s, 200, "bulk insert [{start}..{end}): {b}");
    }
}

fn post_cancel(addr: SocketAddr, token: &str) -> (u16, String) {
    request_collect(
        addr,
        "POST",
        "/query/stream/cancel",
        &[TENANT_ACME, PRINCIPAL_ALICE],
        &format!("{{\"cursor\": {}}}", json_string(token)),
    )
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
    );
    let (head, lines, _) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"), "head=\n{head}");
    let head_lower = head.to_ascii_lowercase();
    assert!(
        head_lower.contains("transfer-encoding: chunked"),
        "head=\n{head}"
    );
    assert!(head_lower.contains("application/x-ndjson"), "head=\n{head}");
    assert!(
        lines[0].starts_with("{\"descriptor\":"),
        "descriptor first: {}",
        lines[0]
    );
    assert!(
        lines[0].contains("\"schema_fingerprint\"")
            && lines[0].contains("\"id\"")
            && lines[0].contains("\"name\""),
        "descriptor carries fingerprint + columns: {}",
        lines[0]
    );
    assert!(
        lines[1].starts_with("{\"cursor\":"),
        "cursor follows descriptor: {}",
        lines[1]
    );
    assert!(
        lines[1].contains("\"token\":\"")
            && lines[1].contains("\"snapshot_lsn\":")
            && lines[1].contains("\"ttl_ms\":")
            && lines[1].contains("\"expires_at_ms\":"),
        "cursor frame: {}",
        lines[1]
    );
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("{\"row\":")).count(),
        2
    );
    let end = lines.last().unwrap();
    assert!(
        end.starts_with("{\"end\":") && end.contains("\"row_count\":2"),
        "end: {end}"
    );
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
    );
    let (head, lines, chunks) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"), "head=\n{head}");
    assert!(
        chunks >= 2,
        "must flush incrementally, saw {chunks} chunk(s)"
    );
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("{\"row\":")).count(),
        N
    );
    assert!(lines
        .last()
        .unwrap()
        .contains(&format!("\"row_count\":{N}")));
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
        Some((256, Duration::from_millis(1))),
    );
    let (head, lines, chunks) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"), "head=\n{head}");
    assert!(
        lines[0].starts_with("{\"descriptor\":"),
        "descriptor first: {}",
        lines[0]
    );
    assert!(
        chunks >= 2,
        "slow read still flushes incrementally: {chunks}"
    );

    let ids: Vec<usize> = lines
        .iter()
        .filter(|l| l.starts_with("{\"row\":"))
        .map(|l| {
            let rest = &l[l.find("\"id\":").expect("row id") + 5..];
            let end = rest
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len());
            rest[..end].parse().expect("numeric id")
        })
        .collect();
    assert_eq!(
        ids,
        (0..N).collect::<Vec<_>>(),
        "rows arrive in scan order without loss"
    );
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
    );
    let (head, body) = split_head_body(&raw);
    assert!(
        head.starts_with("HTTP/1.1 400"),
        "mutation refused with 400, head=\n{head}"
    );
    assert!(!head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked"));
    let body = String::from_utf8_lossy(&body);
    assert!(
        body.contains("\"code\":\"stream_unsupported_statement\"")
            && body.contains("\"statement_kind\":\"mutation\""),
        "structured refusal: {body}"
    );
    let (_, after) = post_query(h.addr, "SELECT id FROM users");
    assert!(
        !after.contains("carol") && !after.contains("\"id\":3"),
        "after={after}"
    );
}

#[test]
fn cursor_resume_restreams_the_pinned_view() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr, "SELECT id, name FROM users");

    let raw = post_stream(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string(&token)),
        &[TENANT_ACME, PRINCIPAL_ALICE],
        None,
    );
    let (head, lines, _) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"), "resume head=\n{head}");
    assert!(
        lines[0].starts_with("{\"descriptor\":"),
        "descriptor first: {}",
        lines[0]
    );
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("{\"row\":")).count(),
        2
    );
}

#[test]
fn authorization_scope_masks_foreign_tenant_and_principal_as_404() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr, "SELECT id, name FROM users");
    let body = format!("{{\"cursor\": {}}}", json_string(&token));

    let (status, resp) = request_collect(
        h.addr,
        "POST",
        "/query/stream",
        &[TENANT_EVIL, PRINCIPAL_ALICE],
        &body,
    );
    assert_eq!(status, 404, "cross-tenant resume masked: {resp}");
    assert!(
        resp.contains("cursor_not_found")
            && !resp.contains(&token)
            && !resp.to_ascii_lowercase().contains("forbidden")
    );

    let (status, resp) = request_collect(
        h.addr,
        "POST",
        "/query/stream",
        &[TENANT_ACME, PRINCIPAL_MALLORY],
        &body,
    );
    assert_eq!(status, 404, "cross-principal resume masked: {resp}");
    assert!(resp.contains("cursor_not_found"));

    let raw = post_stream(h.addr, &body, &[TENANT_ACME, PRINCIPAL_ALICE], None);
    let (head, _, _) = stream_lines(&raw);
    assert!(
        head.starts_with("HTTP/1.1 200"),
        "owner still resumes: {head}"
    );
}

#[test]
fn cursor_expiry_after_ttl_is_refused_410_to_owner() {
    let h = start_server();
    seed_users(h.addr);
    let (s, b) = request_collect(
        h.addr,
        "PUT",
        "/config/stream.snapshot.ttl_ms",
        &[],
        r#"{"value": 1}"#,
    );
    assert_eq!(s, 200, "set ttl config: {b}");

    let token = open_cursor(h.addr, "SELECT id, name FROM users");
    thread::sleep(Duration::from_millis(20));

    let (status, body) = request_collect(
        h.addr,
        "POST",
        "/query/stream",
        &[TENANT_ACME, PRINCIPAL_ALICE],
        &format!("{{\"cursor\": {}}}", json_string(&token)),
    );
    assert_eq!(status, 410, "expired resume refused 410: {body}");
    assert!(
        body.contains("cursor_expired"),
        "owner learns expiry: {body}"
    );
}

#[test]
fn explicit_cancel_tombstones_and_resume_is_refused_409() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr, "SELECT id, name FROM users");

    let (status, body) = post_cancel(h.addr, &token);
    assert_eq!(status, 200, "owner cancel succeeds: {body}");
    assert!(body.contains("\"status\":\"cancelled\""));

    let (status, body) = post_cancel(h.addr, &token);
    assert_eq!(status, 200, "second cancel still 200: {body}");

    let (status, body) = request_collect(
        h.addr,
        "POST",
        "/query/stream",
        &[TENANT_ACME, PRINCIPAL_ALICE],
        &format!("{{\"cursor\": {}}}", json_string(&token)),
    );
    assert_eq!(status, 409, "cancelled cursor refuses resume: {body}");
    assert!(body.contains("cursor_cancelled"));
}

#[test]
fn client_disconnect_midstream_tombstones_the_cursor() {
    let h = start_server();
    seed_big(h.addr, 20_000);

    let body = format!("{{\"query\": {}}}", json_string("SELECT id FROM big"));
    let request = format!(
        "POST /query/stream HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n{}: {}\r\n{}: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        TENANT_ACME.0, TENANT_ACME.1, PRINCIPAL_ALICE.0, PRINCIPAL_ALICE.1, body.len()
    );
    let mut stream = TcpStream::connect(h.addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("timeout");
    stream.write_all(request.as_bytes()).expect("write request");
    stream.shutdown(Shutdown::Write).expect("shutdown write");

    let (mut prefix, mut buf) = (Vec::new(), [0u8; 512]);
    let token = loop {
        let n = stream.read(&mut buf).expect("read prelude");
        assert!(n > 0, "stream closed before cursor frame");
        prefix.extend_from_slice(&buf[..n]);
        if let Some(tok) = token_after_needle(&String::from_utf8_lossy(&prefix)) {
            break tok;
        }
        assert!(prefix.len() < 64 * 1024, "cursor frame not seen in prelude");
    };

    stream.shutdown(Shutdown::Both).ok();
    drop(stream);

    let deadline = Instant::now() + Duration::from_secs(10);
    let resume_payload = format!("{{\"cursor\": {}}}", json_string(&token));
    let (status, resume_body) = loop {
        let result = request_collect(
            h.addr,
            "POST",
            "/query/stream",
            &[TENANT_ACME, PRINCIPAL_ALICE],
            &resume_payload,
        );
        if result.0 == 409 || Instant::now() >= deadline {
            break result;
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(
        status, 409,
        "disconnect must tombstone cursor: {resume_body}"
    );
    assert!(
        resume_body.contains("cursor_cancelled"),
        "disconnect tombstone: {resume_body}"
    );
}
