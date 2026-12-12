use std::net::SocketAddr;

use crate::query_stream_http::{json_string, post_stream, stream_lines};

pub const TENANT_ACME: (&str, &str) = ("x-reddb-tenant", "acme");
pub const TENANT_EVIL: (&str, &str) = ("x-reddb-tenant", "evil-corp");
pub const PRINCIPAL_ALICE: (&str, &str) = ("Authorization", "Bearer alice-token");

pub fn token_after_needle(text: &str) -> Option<String> {
    let needle = "\"token\":\"";
    let rest = &text[text.find(needle)? + needle.len()..];
    Some(rest[..rest.find('"')?].to_string())
}

pub fn cursor_token(lines: &[String]) -> String {
    let frame = lines
        .iter()
        .find(|l| l.starts_with("{\"cursor\":"))
        .expect("a cursor control frame must be present");
    token_after_needle(frame).expect("cursor frame carries a token")
}

pub fn open_cursor(addr: SocketAddr, sql: &str) -> String {
    let body = format!("{{\"query\": {}}}", json_string(sql));
    let raw = post_stream(addr, &body, &[TENANT_ACME, PRINCIPAL_ALICE], None);
    let (head, lines, _) = stream_lines(&raw);
    assert!(head.starts_with("HTTP/1.1 200"), "open head=\n{head}");
    cursor_token(&lines)
}
