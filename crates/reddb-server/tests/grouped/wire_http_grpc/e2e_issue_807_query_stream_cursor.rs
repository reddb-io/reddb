#[path = "../../support/stream_helpers.rs"]
mod stream_helpers;
use std::thread;
use std::time::Duration;
use stream_helpers::{
    cursor_token, json_string, put_config, request_raw, seed_users, split_head_body, start_server,
    stream_lines,
};

fn post_stream(addr: std::net::SocketAddr, body: &str, extra_headers: &[(&str, &str)]) -> Vec<u8> {
    request_raw(
        addr,
        "POST",
        "/query/stream",
        extra_headers,
        body,
        None,
        None,
    )
}

const TENANT_ACME: (&str, &str) = ("x-reddb-tenant", "acme");
const TENANT_EVIL: (&str, &str) = ("x-reddb-tenant", "evil-corp");
const PRINCIPAL_ALICE: (&str, &str) = ("Authorization", "Bearer alice-token");
const PRINCIPAL_MALLORY: (&str, &str) = ("Authorization", "Bearer mallory-token");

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
    );
    let (head, lines) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"));
    assert!(lines[0].starts_with("{\"descriptor\":"));
    assert!(lines[1].starts_with("{\"cursor\":"));
    let cursor_frame = &lines[1];
    assert!(
        cursor_frame.contains("\"token\":\"")
            && cursor_frame.contains("\"snapshot_lsn\":")
            && cursor_frame.contains("\"ttl_ms\":")
            && cursor_frame.contains("\"expires_at_ms\":")
    );
    let token = cursor_token(&lines);
    assert_eq!(token.len(), 48);
    assert!(token.chars().all(|c| c.is_ascii_hexdigit()));
    let rows = lines.iter().filter(|l| l.starts_with("{\"row\":")).count();
    assert_eq!(rows, 2);
    assert!(
        lines.last().unwrap().contains("\"row_count\":2"),
        "{}",
        lines.last().unwrap()
    );
}

#[test]
fn resume_against_unexpired_cursor_restreams_the_pinned_view() {
    let h = start_server();
    seed_users(h.addr);
    let raw = post_stream(
        h.addr,
        &format!(
            "{{\"query\": {}}}",
            json_string("SELECT id, name FROM users")
        ),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    let (_head, lines) = stream_lines(&raw);
    let token = cursor_token(&lines);
    let raw = post_stream(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string(&token)),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    let (head, lines) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"));
    assert!(lines[0].starts_with("{\"descriptor\":"));
    let rows: Vec<&String> = lines
        .iter()
        .filter(|l| l.starts_with("{\"row\":"))
        .collect();
    assert_eq!(rows.len(), 2);
    let joined = rows.iter().map(|s| s.as_str()).collect::<String>();
    assert!(joined.contains("alice") && joined.contains("bob"));
    assert!(
        lines.last().unwrap().contains("\"row_count\":2"),
        "{}",
        lines.last().unwrap()
    );
}

#[test]
fn resume_from_a_different_tenant_is_masked_as_not_found() {
    let h = start_server();
    seed_users(h.addr);
    let raw = post_stream(
        h.addr,
        &format!("{{\"query\": {}}}", json_string("SELECT id FROM users")),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    let (_head, lines) = stream_lines(&raw);
    let token = cursor_token(&lines);
    let raw = post_stream(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string(&token)),
        &[TENANT_EVIL, PRINCIPAL_ALICE],
    );
    let (head, body) = split_head_body(&raw);
    assert!(head.starts_with("HTTP/1.1 404"));
    assert!(!head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked"));
    let body = String::from_utf8_lossy(&body);
    assert!(body.contains("\"code\":\"cursor_not_found\""));
    assert!(!body.contains(&token) && !body.to_ascii_lowercase().contains("forbidden"));
    let raw = post_stream(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string(&token)),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    let (head, _lines) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"));
}

#[test]
fn resume_from_a_different_principal_is_masked_as_not_found() {
    let h = start_server();
    seed_users(h.addr);
    let raw = post_stream(
        h.addr,
        &format!("{{\"query\": {}}}", json_string("SELECT id FROM users")),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    let (_head, lines) = stream_lines(&raw);
    let token = cursor_token(&lines);
    let raw = post_stream(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string(&token)),
        &[TENANT_ACME, PRINCIPAL_MALLORY],
    );
    let (head, body) = split_head_body(&raw);
    assert!(head.starts_with("HTTP/1.1 404"));
    let body = String::from_utf8_lossy(&body);
    assert!(body.contains("\"code\":\"cursor_not_found\""));
}

#[test]
fn resume_after_ttl_is_refused_with_cursor_expired() {
    let h = start_server();
    seed_users(h.addr);
    let (s, b) = put_config(h.addr, "stream.snapshot.ttl_ms", "1");
    assert_eq!(s, 200);
    let raw = post_stream(
        h.addr,
        &format!("{{\"query\": {}}}", json_string("SELECT id FROM users")),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    let (_head, lines) = stream_lines(&raw);
    let token = cursor_token(&lines);
    thread::sleep(Duration::from_millis(20));
    let raw = post_stream(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string(&token)),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    let (head, body) = split_head_body(&raw);
    assert!(head.starts_with("HTTP/1.1 410"));
    let body = String::from_utf8_lossy(&body);
    assert!(body.contains("\"code\":\"cursor_expired\""));
}
