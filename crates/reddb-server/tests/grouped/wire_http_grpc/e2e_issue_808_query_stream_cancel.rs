#[path = "../../support/stream_helpers.rs"]
mod stream_helpers;
use stream_helpers::{
    cursor_token, json_string, post_cancel, request_collect, request_raw, seed_users, start_server,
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

fn open_cursor(addr: std::net::SocketAddr) -> String {
    let raw = post_stream(
        addr,
        &format!(
            "{{\"query\": {}}}",
            json_string("SELECT id, name FROM users")
        ),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    let (head, lines) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"));
    cursor_token(&lines)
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
fn cancel_unknown_token_is_masked_as_not_found() {
    let h = start_server();
    seed_users(h.addr);
    let (status, body) = post_cancel(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string("deadbeefdeadbeef")),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    assert_eq!(status, 404);
    assert!(body.contains("cursor_not_found"));
}

#[test]
fn cancel_from_a_different_tenant_is_masked_and_owner_unaffected() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr);
    let (status, body) = post_cancel(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string(&token)),
        &[TENANT_EVIL, PRINCIPAL_ALICE],
    );
    assert_eq!(status, 404);
    assert!(body.contains("cursor_not_found"));
    let raw = post_stream(
        h.addr,
        &format!("{{\"cursor\": {}}}", json_string(&token)),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    let (head, lines) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"));
    let rows = lines.iter().filter(|l| l.starts_with("{\"row\":")).count();
    assert_eq!(rows, 2);
}

#[test]
fn cancel_without_a_cursor_is_400() {
    let h = start_server();
    seed_users(h.addr);
    let (status, body) = post_cancel(
        h.addr,
        &format!("{{\"query\": {}}}", json_string("SELECT id FROM users")),
        &[TENANT_ACME, PRINCIPAL_ALICE],
    );
    assert_eq!(status, 400);
    assert!(body.contains("cursor_required"));
}

#[test]
fn cancel_is_idempotent() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr);
    for attempt in 1..=2 {
        let (status, body) = post_cancel(
            h.addr,
            &format!("{{\"cursor\": {}}}", json_string(&token)),
            &[TENANT_ACME, PRINCIPAL_ALICE],
        );
        assert_eq!(status, 200);
        assert!(body.contains("\"status\":\"cancelled\""));
    }
}
