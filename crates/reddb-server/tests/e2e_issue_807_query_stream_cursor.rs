//! Issue #807 / PRD #750 (750c) — `/query/stream` cursor registry.

#[path = "support/query_stream_cursor.rs"]
mod query_stream_cursor;
#[path = "support/query_stream_http.rs"]
mod query_stream_http;

use query_stream_cursor::{cursor_token, open_cursor, PRINCIPAL_ALICE, TENANT_ACME, TENANT_EVIL};
use query_stream_http::{
    json_string, post_stream, request_collect, seed_users, split_head_body, start_server,
    stream_lines,
};
use std::thread;
use std::time::Duration;

const PRINCIPAL_MALLORY: (&str, &str) = ("Authorization", "Bearer mallory-token");

fn resume_raw(addr: std::net::SocketAddr, token: &str, headers: &[(&str, &str)]) -> Vec<u8> {
    post_stream(
        addr,
        &format!("{{\"cursor\": {}}}", json_string(token)),
        headers,
        None,
    )
}

#[test]
fn stream_prelude_carries_an_opaque_cursor_after_the_descriptor() {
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
    assert!(
        lines[0].starts_with("{\"descriptor\":"),
        "descriptor must be first: {}",
        lines[0]
    );
    assert!(
        lines[1].starts_with("{\"cursor\":"),
        "cursor must follow descriptor: {}",
        lines[1]
    );
    let cursor_frame = &lines[1];
    assert!(
        cursor_frame.contains("\"token\":\"")
            && cursor_frame.contains("\"snapshot_lsn\":")
            && cursor_frame.contains("\"ttl_ms\":")
            && cursor_frame.contains("\"expires_at_ms\":"),
        "cursor frame must carry token + snapshot pin + TTL: {cursor_frame}"
    );
    let token = cursor_token(&lines);
    assert_eq!(token.len(), 48, "opaque 192-bit hex token: {token}");
    assert!(token.chars().all(|c| c.is_ascii_hexdigit()), "hex: {token}");

    assert_eq!(
        lines.iter().filter(|l| l.starts_with("{\"row\":")).count(),
        2
    );
    assert!(lines.last().unwrap().contains("\"row_count\":2"));
}

#[test]
fn resume_against_unexpired_cursor_restreams_the_pinned_view() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr, "SELECT id, name FROM users");

    let raw = resume_raw(h.addr, &token, &[TENANT_ACME, PRINCIPAL_ALICE]);
    let (head, lines, _) = stream_lines(&raw);
    assert!(
        head.starts_with("HTTP/1.1 200"),
        "resume must succeed, head=\n{head}"
    );
    assert!(
        lines[0].starts_with("{\"descriptor\":"),
        "descriptor first: {}",
        lines[0]
    );
    let rows: Vec<&String> = lines
        .iter()
        .filter(|l| l.starts_with("{\"row\":"))
        .collect();
    assert_eq!(rows.len(), 2, "resume re-streams pinned rows: {rows:?}");
    let joined: String = rows.iter().map(|s| s.as_str()).collect();
    assert!(
        joined.contains("alice") && joined.contains("bob"),
        "resumed rows: {rows:?}"
    );
    assert!(lines.last().unwrap().contains("\"row_count\":2"));
}

#[test]
fn resume_from_a_different_tenant_is_masked_as_not_found() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr, "SELECT id FROM users");

    let raw = resume_raw(h.addr, &token, &[TENANT_EVIL, PRINCIPAL_ALICE]);
    let (head, body) = split_head_body(&raw);
    assert!(
        head.starts_with("HTTP/1.1 404"),
        "cross-tenant resume 404, head=\n{head}"
    );
    assert!(!head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked"));
    let body = String::from_utf8_lossy(&body);
    assert!(
        body.contains("\"code\":\"cursor_not_found\""),
        "body={body}"
    );
    assert!(
        !body.contains(&token) && !body.to_ascii_lowercase().contains("forbidden"),
        "no leak, body={body}"
    );

    let raw = resume_raw(h.addr, &token, &[TENANT_ACME, PRINCIPAL_ALICE]);
    let (head, _, _) = stream_lines(&raw);
    assert!(
        head.starts_with("HTTP/1.1 200"),
        "owner can still resume, head=\n{head}"
    );
}

#[test]
fn resume_from_a_different_principal_is_masked_as_not_found() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr, "SELECT id FROM users");

    let raw = resume_raw(h.addr, &token, &[TENANT_ACME, PRINCIPAL_MALLORY]);
    let (head, body) = split_head_body(&raw);
    assert!(
        head.starts_with("HTTP/1.1 404"),
        "cross-principal resume 404, head=\n{head}"
    );
    assert!(String::from_utf8_lossy(&body).contains("\"code\":\"cursor_not_found\""));
}

#[test]
fn resume_after_ttl_is_refused_with_cursor_expired() {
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

    let token = open_cursor(h.addr, "SELECT id FROM users");
    thread::sleep(Duration::from_millis(20));

    let raw = resume_raw(h.addr, &token, &[TENANT_ACME, PRINCIPAL_ALICE]);
    let (head, body) = split_head_body(&raw);
    assert!(
        head.starts_with("HTTP/1.1 410"),
        "expired resume 410, head=\n{head}"
    );
    assert!(String::from_utf8_lossy(&body).contains("\"code\":\"cursor_expired\""));
}
