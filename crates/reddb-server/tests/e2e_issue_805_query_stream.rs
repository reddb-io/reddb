#[path = "support/stream_helpers.rs"]
mod stream_helpers;
use std::time::Duration;
use stream_helpers::{
    json_string, post_query, request_raw, seed_users, split_head_body, start_server,
    stream_lines_with_count as stream_lines,
};

fn post_stream_raw(
    addr: std::net::SocketAddr,
    sql: &str,
    read_chunk_size: Option<usize>,
    inter_read_delay: Option<Duration>,
) -> Vec<u8> {
    let body = format!("{{\"query\": {}}}", json_string(sql));
    request_raw(
        addr,
        "POST",
        "/query/stream",
        &[],
        &body,
        read_chunk_size,
        inter_read_delay,
    )
}

#[test]
fn query_stream_emits_descriptor_first_then_rows_then_end() {
    let h = start_server();
    seed_users(h.addr);

    let raw = post_stream_raw(h.addr, "SELECT id, name FROM users", None, None);
    let (head, lines, _chunks) = stream_lines(&raw);

    assert!(
        head.starts_with("HTTP/1.1 200"),
        "expected 200 streaming response, head=\n{head}"
    );
    assert!(
        head.to_ascii_lowercase()
            .contains("transfer-encoding: chunked"),
        "stream must use chunked encoding, head=\n{head}"
    );
    assert!(
        head.to_ascii_lowercase().contains("application/x-ndjson"),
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
        "first frame must be the descriptor, got: {descriptor}"
    );
    assert!(
        descriptor.contains("\"schema_fingerprint\""),
        "descriptor must carry a schema_fingerprint, got: {descriptor}"
    );
    assert!(
        descriptor.contains("\"columns\"")
            && descriptor.contains("\"id\"")
            && descriptor.contains("\"name\""),
        "descriptor must name the columns for UI init, got: {descriptor}"
    );
    let rows: Vec<&String> = lines
        .iter()
        .filter(|l| l.starts_with("{\"row\":"))
        .collect();
    assert_eq!(rows.len(), 2, "expected 2 row frames, got: {rows:?}");
    let joined = rows.iter().map(|s| s.as_str()).collect::<String>();
    assert!(
        joined.contains("alice") && joined.contains("bob"),
        "row payloads should round-trip, rows={rows:?}"
    );
    let end = lines.last().unwrap();
    assert!(
        end.starts_with("{\"end\":") && end.contains("\"row_count\":2"),
        "last frame must be the terminal end envelope with row_count=2, got: {end}"
    );
}

#[test]
fn query_stream_refuses_non_read_only_with_named_kind() {
    let h = start_server();
    seed_users(h.addr);
    let raw = post_stream_raw(
        h.addr,
        "INSERT INTO users (id, name) VALUES (3, 'carol')",
        None,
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
        "refusal must be a non-streaming response, head=\n{head}"
    );
    let body = String::from_utf8_lossy(&body);
    assert!(
        body.contains("\"code\":\"stream_unsupported_statement\""),
        "refusal must carry the structured code, body={body}"
    );
    assert!(
        body.contains("\"statement_kind\":\"mutation\""),
        "refusal must name the rejected statement kind, body={body}"
    );
    let (_s, after) = post_query(h.addr, "SELECT id FROM users");
    assert!(
        !after.contains("carol") && !after.contains("\"id\":3"),
        "refused mutation must not have been executed, after={after}"
    );
}

#[test]
fn query_stream_backpressure_slow_reader_gets_full_stream_in_multiple_chunks() {
    let h = start_server();
    let (s, b) = post_query(h.addr, "CREATE TABLE big (id INT)");
    assert_eq!(s, 200, "create: {b}");
    let mut values = String::new();
    for i in 0..1500 {
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!("({i})"));
    }
    let (s, b) = post_query(h.addr, &format!("INSERT INTO big (id) VALUES {values}"));
    assert_eq!(s, 200, "bulk insert: {b}");
    let raw = post_stream_raw(
        h.addr,
        "SELECT id FROM big",
        Some(256),
        Some(Duration::from_millis(1)),
    );
    let (head, lines, chunks) = stream_lines(&raw);

    assert!(head.starts_with("HTTP/1.1 200"), "head=\n{head}");
    assert!(
        chunks >= 2,
        "writer must flush incrementally (bounded buffer), saw {chunks} chunk(s)"
    );

    assert!(
        lines[0].starts_with("{\"descriptor\":"),
        "descriptor must still arrive first under a slow reader: {}",
        lines[0]
    );
    let rows = lines.iter().filter(|l| l.starts_with("{\"row\":")).count();
    assert_eq!(
        rows, 1500,
        "slow reader must receive every row without loss"
    );
    let end = lines.last().unwrap();
    assert!(
        end.contains("\"row_count\":1500"),
        "terminal frame must report the full row count, got: {end}"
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
