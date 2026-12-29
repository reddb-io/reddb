#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::time::Duration;

use reddb::application::{Author, CreateCommitInput, VcsUseCases};
use reddb::auth::policies::Policy;
use reddb::auth::store::PrincipalRef;
use reddb::auth::{AuthStore, Role, UserId};
use reddb::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb::runtime::RuntimeQueryResult;
use reddb::storage::query::UnifiedRecord;
use reddb::storage::EntityKind;
use reddb::{RedDBError, RedDBRuntime};
use reddb_types::Value;
use reddb_wire::redwire::{decode_frame, Frame};
use serde_json::{json, Value as JsonValue};
use tokio::io::AsyncReadExt;

pub trait RuntimeTestExt {
    fn exec(&self, query: &str) -> RuntimeQueryResult;
    fn exec_params(&self, query: &str, params: &[Value]) -> RuntimeQueryResult;
    fn exec_err(&self, query: &str) -> RedDBError;
}

impl RuntimeTestExt for RedDBRuntime {
    #[track_caller]
    fn exec(&self, query: &str) -> RuntimeQueryResult {
        self.execute_query(query)
            .unwrap_or_else(|err| panic!("query failed: {query}\nerror: {err:?}"))
    }

    #[track_caller]
    fn exec_params(&self, query: &str, params: &[Value]) -> RuntimeQueryResult {
        self.execute_query_with_params(query, params)
            .unwrap_or_else(|err| panic!("query failed: {query}\nerror: {err:?}"))
    }

    #[track_caller]
    fn exec_err(&self, query: &str) -> RedDBError {
        match self.execute_query(query) {
            Err(err) => err,
            Ok(res) => panic!("expected query to fail: {query}\ngot: {res:?}"),
        }
    }
}

#[track_caller]
pub fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.exec(sql)
}

#[track_caller]
pub fn exec_ok(rt: &RedDBRuntime, sql: &str) {
    rt.exec(sql);
}

#[track_caller]
pub fn rt() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("in-memory runtime")
}

pub fn red_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_red"))
}

pub fn bind_port() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind port");
    let port = listener.local_addr().expect("local address").port();
    (listener, port)
}

pub fn only_record(result: &RuntimeQueryResult) -> &UnifiedRecord {
    assert_eq!(
        result.result.records.len(),
        1,
        "expected one row for query `{}`",
        result.query
    );
    &result.result.records[0]
}

pub fn text<'a>(row: &'a UnifiedRecord, field: &str) -> &'a str {
    match row.get(field) {
        Some(Value::Text(value)) => value.as_ref(),
        other => panic!("expected {field} text, got {other:?} in {row:?}"),
    }
}

pub fn uint_value(row: &UnifiedRecord, column: &str) -> u64 {
    match row.get(column) {
        Some(Value::UnsignedInteger(value)) => *value,
        Some(Value::Integer(value)) if *value >= 0 => *value as u64,
        other => panic!("expected unsigned integer column {column}, got {other:?}"),
    }
}

pub fn as_user<T>(name: &str, role: Role, f: impl FnOnce() -> T) -> T {
    set_current_auth_identity(name.to_string(), role);
    let out = f();
    clear_current_auth_identity();
    out
}

pub fn attach_alice_policy(store: &AuthStore, id: &str, statements: &str) {
    let policy = format!(
        r#"{{
        "id":"{id}",
        "version":1,
        "statements":{statements}
    }}"#
    );
    store
        .put_policy(Policy::from_json_str(&policy).expect("valid policy JSON"))
        .expect("put policy");
    store
        .attach_policy(PrincipalRef::User(UserId::platform("alice")), id)
        .expect("attach policy");
}

pub fn author() -> Author {
    Author {
        name: "test".to_string(),
        email: "test@reddb.io".to_string(),
    }
}

pub fn commit(rt: &RedDBRuntime, conn: u64, msg: &str) -> String {
    VcsUseCases::new(rt)
        .commit(CreateCommitInput {
            connection_id: conn,
            message: msg.to_string(),
            author: author(),
            allow_empty: true,
            ..Default::default()
        })
        .expect("commit")
        .hash
}

pub fn graph_node_id(rt: &RedDBRuntime, collection: &str, label: &str) -> String {
    rt.db()
        .store()
        .get_collection(collection)
        .unwrap_or_else(|| panic!("collection '{collection}' should exist"))
        .query_all(|_| true)
        .into_iter()
        .find_map(|entity| match &entity.kind {
            EntityKind::GraphNode(node) if node.label == label => Some(entity.id.raw().to_string()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("graph node '{label}' not found in '{collection}'"))
}

pub fn make_node(rt: &RedDBRuntime, collection: &str, label: &str) -> String {
    rt.exec(&format!(
        "INSERT INTO {collection} NODE (label, node_type) VALUES ('{label}', 'Host')"
    ));
    graph_node_id(rt, collection, label)
}

pub fn make_edge(rt: &RedDBRuntime, collection: &str, from: &str, to: &str) {
    rt.exec(&format!(
        "INSERT INTO {collection} EDGE (label, from, to, weight) VALUES ('connects', {from}, {to}, 1.0)"
    ));
}

pub fn read_event_payload(rt: &RedDBRuntime, queue: &str) -> JsonValue {
    let result = rt.exec(&format!(
        "QUEUE READ {queue} GROUP evt_readers CONSUMER c1 COUNT 1"
    ));
    let record = result
        .result
        .records
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("no event in queue {queue}"));
    match record.get("payload") {
        Some(Value::Json(bytes)) => {
            serde_json::from_slice(bytes).expect("event payload should be valid JSON")
        }
        other => panic!("expected Json payload, got {other:?}"),
    }
}

pub fn http_request(
    addr: &str,
    method: &str,
    path: &str,
    body: Option<JsonValue>,
) -> (u16, JsonValue) {
    let body_text = body.map(|body| body.to_string());
    let mut request =
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(body_text) = &body_text {
        request.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body_text.len(),
            body_text
        ));
    } else {
        request.push_str("\r\n");
    }

    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .expect("set write timeout");
    stream.write_all(request.as_bytes()).expect("write request");
    stream.flush().expect("flush request");

    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read response");
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|part| part.parse::<u16>().ok())
        .unwrap_or(0);
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .unwrap_or_default();
    let parsed = serde_json::from_str(body).unwrap_or_else(|_| json!({ "raw": body }));
    (status, parsed)
}

pub async fn read_frame(sock: &mut tokio::net::TcpStream) -> Frame {
    let mut header = [0u8; 16];
    sock.read_exact(&mut header).await.expect("read header");
    let len = u32::from_le_bytes([header[0], header[1], header[2], header[3]]) as usize;
    let mut buf = vec![0u8; len];
    buf[..16].copy_from_slice(&header);
    if len > 16 {
        sock.read_exact(&mut buf[16..]).await.expect("read body");
    }
    decode_frame(&buf).expect("decode").0
}

pub async fn wait_for_port(port: u16, max_ms: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(max_ms);
    while tokio::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server never came up on port {port}");
}
