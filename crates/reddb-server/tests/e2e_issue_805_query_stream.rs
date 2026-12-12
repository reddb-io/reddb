//! Issue #805 / PRD #750 — `/query/stream` NDJSON streaming transport.

#[path = "support/query_stream_http.rs"]
mod query_stream_http;

use query_stream_http::{
    json_string, post_query, post_stream, seed_users, split_head_body, start_server, stream_lines,
};
use std::time::Duration;

fn stream_query(
    addr: std::net::SocketAddr,
    sql: &str,
    throttle: Option<(usize, Duration)>,
) -> Vec<u8> {
    let body = format!("{{\"query\": {}}}", json_string(sql));
    post_stream(addr, &body, &[], throttle)
}

#[test]
fn query_stream_emits_descriptor_first_then_rows_then_end() {
    let h = start_server();
    seed_users(h.addr);

    let raw = stream_query(h.addr, "SELECT id, name FROM users", None);
    let (head, lines, _chunks) = stream_lines(&raw);

    assert!(
        head.starts_with("HTTP/1.1 200"),
        "expected 200 streaming response, head=\n{head}"
    );
    let head_lower = head.to_ascii_lowercase();
    assert!(
        head_lower.contains("transfer-encoding: chunked"),
        "stream must use chunked encoding, head=\n{head}"
    );
    assert!(
        head_lower.contains("application/x-ndjson"),
        "stream must be NDJSON, head=\n{head}"
    );
    assert!(
        lines.len() >= 4,
        "expected descriptor + 2 rows + end, got {} lines: {lines:?}",
        lines.len()
    );

    let descriptor = &lines[0];
    assert!(
        descriptor.starts_with("{\"descriptor\":"),
        "first frame must be descriptor, got: {descriptor}"
    );
    assert!(
        descriptor.contains("\"schema_fingerprint\""),
        "descriptor must carry schema_fingerprint, got: {descriptor}"
    );
    assert!(
        descriptor.contains("\"columns\"")
            && descriptor.contains("\"id\"")
            && descriptor.contains("\"name\""),
        "descriptor must name columns for UI init, got: {descriptor}"
    );

    let rows: Vec<&String> = lines
        .iter()
        .filter(|l| l.starts_with("{\"row\":"))
        .collect();
    assert_eq!(rows.len(), 2, "expected 2 row frames, got: {rows:?}");
    let joined: String = rows.iter().map(|s| s.as_str()).collect();
    assert!(
        joined.contains("alice") && joined.contains("bob"),
        "row payloads should round-trip, rows={rows:?}"
    );

    let end = lines.last().unwrap();
    assert!(
        end.starts_with("{\"end\":") && end.contains("\"row_count\":2"),
        "last frame must be terminal end envelope with row_count=2, got: {end}"
    );
}

#[test]
fn query_stream_refuses_non_read_only_with_named_kind() {
    let h = start_server();
    seed_users(h.addr);

    let raw = stream_query(
        h.addr,
        "INSERT INTO users (id, name) VALUES (3, 'carol')",
        None,
    );
    let (head, body) = split_head_body(&raw);

    assert!(
        head.starts_with("HTTP/1.1 400"),
        "mutation must be refused with 400, head=\n{head}"
    );
    assert!(
        !head
            .to_ascii_lowercase()
            .contains("transfer-encoding: chunked"),
        "refusal must be non-streaming, head=\n{head}"
    );
    let body = String::from_utf8_lossy(&body);
    assert!(
        body.contains("\"code\":\"stream_unsupported_statement\""),
        "refusal code missing, body={body}"
    );
    assert!(
        body.contains("\"statement_kind\":\"mutation\""),
        "refusal kind missing, body={body}"
    );

    let (_s, after) = post_query(h.addr, "SELECT id FROM users");
    assert!(
        !after.contains("carol") && !after.contains("\"id\":3"),
        "refused mutation must not execute, after={after}"
    );
}

#[test]
fn query_stream_backpressure_slow_reader_gets_full_stream_in_multiple_chunks() {
    let h = start_server();
    let (s, b) = post_query(h.addr, "CREATE TABLE big (id INT)");
    assert_eq!(s, 200, "create: {b}");
    let values = (0..1500)
        .map(|i| format!("({i})"))
        .collect::<Vec<_>>()
        .join(", ");
    let (s, b) = post_query(h.addr, &format!("INSERT INTO big (id) VALUES {values}"));
    assert_eq!(s, 200, "bulk insert: {b}");

    let raw = stream_query(
        h.addr,
        "SELECT id FROM big",
        Some((256, Duration::from_millis(1))),
    );
    let (head, lines, chunks) = stream_lines(&raw);

    assert!(head.starts_with("HTTP/1.1 200"), "head=\n{head}");
    assert!(
        chunks >= 2,
        "writer must flush incrementally, saw {chunks} chunk(s)"
    );
    assert!(
        lines[0].starts_with("{\"descriptor\":"),
        "descriptor first under slow reader: {}",
        lines[0]
    );
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("{\"row\":")).count(),
        1500
    );
    assert!(
        lines.last().unwrap().contains("\"row_count\":1500"),
        "terminal frame: {}",
        lines.last().unwrap()
    );
}

#[test]
fn legacy_query_endpoint_is_untouched() {
    let h = start_server();
    seed_users(h.addr);

    let (status, body) = post_query(h.addr, "SELECT id, name FROM users");
    assert_eq!(status, 200, "body={body}");
    assert!(
        !body.contains("{\"descriptor\":") && !body.contains("{\"row\":"),
        "legacy /query must not emit streaming frames, body={body}"
    );
    assert!(
        body.contains("\"records\"") || body.contains("\"result\""),
        "legacy /query must keep its buffered envelope shape, body={body}"
    );
}
