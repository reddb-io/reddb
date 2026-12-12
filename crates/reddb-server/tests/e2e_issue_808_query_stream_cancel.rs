//! Issue #808 / PRD #750 (750d) — `/query/stream` cancellation + tombstone.

#[path = "support/query_stream_cursor.rs"]
mod query_stream_cursor;
#[path = "support/query_stream_http.rs"]
mod query_stream_http;

use query_stream_cursor::{open_cursor, PRINCIPAL_ALICE, TENANT_ACME, TENANT_EVIL};
use query_stream_http::{
    json_string, post_stream, request_collect, seed_users, start_server, stream_lines,
};

fn post_cancel(addr: std::net::SocketAddr, body: &str, headers: &[(&str, &str)]) -> (u16, String) {
    request_collect(addr, "POST", "/query/stream/cancel", headers, body)
}

#[test]
fn explicit_cancel_tombstones_and_resume_is_refused_409() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr, "SELECT id, name FROM users");
    let body = format!("{{\"cursor\": {}}}", json_string(&token));

    let (status, resp) = post_cancel(h.addr, &body, &[TENANT_ACME, PRINCIPAL_ALICE]);
    assert_eq!(status, 200, "owner cancel succeeds: {resp}");
    assert!(
        resp.contains("\"status\":\"cancelled\""),
        "cancel envelope: {resp}"
    );

    let (status, resp) = request_collect(
        h.addr,
        "POST",
        "/query/stream",
        &[TENANT_ACME, PRINCIPAL_ALICE],
        &body,
    );
    assert_eq!(status, 409, "cancelled cursor refuses resume: {resp}");
    assert!(
        resp.contains("cursor_cancelled"),
        "resume of cancelled cursor: {resp}"
    );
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
    assert_eq!(status, 404, "unknown token cancels to 404: {body}");
    assert!(body.contains("cursor_not_found"), "masked: {body}");
}

#[test]
fn cancel_from_a_different_tenant_is_masked_and_owner_unaffected() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr, "SELECT id, name FROM users");
    let body = format!("{{\"cursor\": {}}}", json_string(&token));

    let (status, resp) = post_cancel(h.addr, &body, &[TENANT_EVIL, PRINCIPAL_ALICE]);
    assert_eq!(status, 404, "cross-tenant cancel masked: {resp}");
    assert!(
        resp.contains("cursor_not_found"),
        "no existence leak: {resp}"
    );

    let raw = post_stream(h.addr, &body, &[TENANT_ACME, PRINCIPAL_ALICE], None);
    let (head, lines, _) = stream_lines(&raw);
    assert!(
        head.starts_with("HTTP/1.1 200"),
        "owner resume after foreign cancel: {head}"
    );
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("{\"row\":")).count(),
        2
    );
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
    assert_eq!(status, 400, "missing cursor is 400: {body}");
    assert!(
        body.contains("cursor_required"),
        "structured reason: {body}"
    );
}

#[test]
fn cancel_is_idempotent() {
    let h = start_server();
    seed_users(h.addr);
    let token = open_cursor(h.addr, "SELECT id, name FROM users");
    let body = format!("{{\"cursor\": {}}}", json_string(&token));

    for attempt in 1..=2 {
        let (status, resp) = post_cancel(h.addr, &body, &[TENANT_ACME, PRINCIPAL_ALICE]);
        assert_eq!(status, 200, "cancel attempt {attempt} returns 200: {resp}");
        assert!(
            resp.contains("\"status\":\"cancelled\""),
            "envelope: {resp}"
        );
    }
}
