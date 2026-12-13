//! gh-464 — ASK + SEARCH CONTEXT multi-model grounding conformance.

use super::support::{env_lock, PersistentRuntime};
use crate::support::{exec_ok as exec, text};
use reddb::application::SearchContextInput;
use reddb::storage::query::UnifiedRecord;
use reddb::RedDBRuntime;
use reddb_types::Value;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

fn open_rt() -> PersistentRuntime {
    super::support::persistent_test_runtime("ask-search-conformance")
}

fn seed_multi_model(rt: &RedDBRuntime) {
    for sql in [
        "CREATE TABLE incidents (id TEXT PRIMARY KEY, title TEXT, status TEXT) WITH CONTEXT INDEX ON (id, title, status)",
        "INSERT INTO incidents (id, title, status) VALUES ('INC-001', 'gateway latency spike', 'open'), ('INC-002', 'database failover drill', 'closed')",
        "INSERT INTO runbooks DOCUMENT VALUES ({\"title\":\"gateway recovery\",\"summary\":\"restart gateway nodes\"})",
        "INSERT INTO runbooks DOCUMENT VALUES ({\"title\":\"db rotation\",\"summary\":\"rotate database credentials\"})",
        "INSERT INTO settings KV (key, value) VALUES ('gateway timeout', '5000ms')",
        "INSERT INTO settings KV (key, value) VALUES ('cache ttl', '60s')",
        "INSERT INTO topology NODE (label, node_type, role) VALUES ('gateway', 'Host', 'edge')",
        "INSERT INTO topology NODE (label, node_type, role) VALUES ('database', 'Host', 'storage')",
        "INSERT INTO notes VECTOR (dense, content) VALUES ([1.0, 0.0], 'gateway healthcheck guide')",
        "INSERT INTO notes VECTOR (dense, content) VALUES ([0.0, 1.0], 'unrelated marshmallow note')",
    ] {
        exec(rt, sql);
    }
}

fn search(rt: &RedDBRuntime, query: &str) -> reddb::runtime::ContextSearchResult {
    rt.search_context_input(SearchContextInput {
        query: query.into(),
        field: None,
        vector: None,
        collections: None,
        limit: Some(20),
        graph_depth: Some(2),
        graph_max_edges: None,
        max_cross_refs: None,
        follow_cross_refs: Some(true),
        expand_graph: Some(true),
        global_scan: Some(true),
        reindex: Some(true),
        min_score: Some(0.0),
    })
    .expect("search_context")
}

fn column_as_i64(record: &UnifiedRecord, columns: &[String], name: &str) -> Option<i64> {
    let val = record.get(name).or_else(|| {
        let idx = columns.iter().position(|c| c == name)?;
        record.schema_values().get(idx)
    })?;
    match val {
        Value::Integer(n) => Some(*n),
        Value::UnsignedInteger(n) => i64::try_from(*n).ok(),
        Value::Float(f) => Some(*f as i64),
        _ => None,
    }
}

fn with_mock_openai(answer: &'static str) -> (MockOpenAiStub, [EnvVarGuard; 4]) {
    let stub = MockOpenAiStub::start(answer);
    let guards = [
        EnvVarGuard::set("REDDB_AI_PROVIDER", "openai"),
        EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr())),
        EnvVarGuard::set("REDDB_OPENAI_API_KEY", "sk-test-mock"),
        EnvVarGuard::set("REDDB_OPENAI_PROMPT_MODEL", "mock-chat"),
    ];
    (stub, guards)
}

#[test]
fn search_context_returns_each_model_bucket() {
    let rt = open_rt();
    seed_multi_model(&rt);
    let result = search(&rt, "gateway");
    assert!(!result.tables.is_empty(), "table bucket empty: {result:#?}");
    assert!(
        !result.documents.is_empty(),
        "document bucket empty: {result:#?}"
    );
    assert!(
        !result.key_values.is_empty(),
        "kv bucket empty: {result:#?}"
    );
    assert!(
        !result.graph.nodes.is_empty(),
        "graph bucket empty: {result:#?}"
    );
    assert!(
        !result.vectors.is_empty(),
        "vector bucket empty: {result:#?}"
    );
}

#[test]
fn search_context_no_match_yields_empty_grounded_response() {
    let rt = open_rt();
    seed_multi_model(&rt);
    let result = search(&rt, "supercalifragilistic-nonesuch-term-z9");
    let total = result.tables.len()
        + result.documents.len()
        + result.key_values.len()
        + result.graph.nodes.len()
        + result.graph.edges.len()
        + result.vectors.len();
    assert_eq!(
        total, 0,
        "missing query should produce zero matches: {result:#?}"
    );
    assert_eq!(result.summary.total_entities, 0);
}

#[test]
fn deterministic_sql_aggregate_skips_ai_provider() {
    let rt = open_rt();
    seed_multi_model(&rt);
    let result = rt
        .execute_query("SELECT COUNT(*) AS n FROM incidents")
        .expect("count(*)");
    let record = result.result.records.first().expect("count row");
    assert_eq!(column_as_i64(record, &result.result.columns, "n"), Some(2));
}

#[test]
fn ask_with_mock_provider_cites_grounded_sources() {
    let _env = env_lock().lock().expect("env lock");
    let (stub, _guards) = with_mock_openai("the incident is mocked [^1]");

    let rt = open_rt();
    exec(&rt, "SET CONFIG ai.ask.planner = false");
    seed_multi_model(&rt);
    exec(
        &rt,
        "SET CONFIG runtime.ai.transport_retry_max_attempts = 1",
    );

    let result = rt
        .execute_query("ASK 'show incidents matching INC-001 with status' STRICT OFF LIMIT 5")
        .expect("ASK should succeed against the mock provider");
    let record = result
        .result
        .records
        .first()
        .expect("ASK returns one canonical row");

    let answer = text(record, "answer");
    assert!(answer.contains("the incident is mocked"), "got: {answer:?}");
    assert_eq!(text(record, "provider"), "openai");

    let sources_count = match record.get("sources_count") {
        Some(Value::Integer(n)) => *n,
        other => panic!("expected Integer sources_count, got {other:?}"),
    };
    assert!(
        sources_count > 0,
        "ASK must ship at least one grounded source, got {sources_count}"
    );

    let sources_flat = match record.get("sources_flat") {
        Some(Value::Json(bytes)) => String::from_utf8_lossy(bytes).into_owned(),
        Some(Value::Text(s)) => s.to_string(),
        other => panic!("expected JSON/Text sources_flat, got {other:?}"),
    };
    assert!(
        sources_flat.contains("incidents") || sources_flat.contains("INC-001"),
        "sources_flat must reference grounded incident: {sources_flat}"
    );
    assert!(
        stub.request_count() >= 1,
        "mock provider should have received a request"
    );
}

#[test]
fn ask_without_grounding_yields_clear_limitation() {
    let _env = env_lock().lock().expect("env lock");
    let (stub, _guards) = with_mock_openai("UNEXPECTED — should never be invoked");

    let rt = open_rt();
    seed_multi_model(&rt);
    exec(
        &rt,
        "SET CONFIG runtime.ai.transport_retry_max_attempts = 1",
    );

    let err = rt
        .execute_query("ASK '??? ...' STRICT OFF LIMIT 5")
        .expect_err("ASK with no usable tokens must surface a clear limitation");
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("token") || msg.contains("ground") || msg.contains("usable"),
        "got: {msg}"
    );
    assert_eq!(
        stub.request_count(),
        0,
        "LLM must not be invoked when grounding fails"
    );
}

#[test]
fn unsupported_sql_function_resolves_deterministically() {
    let rt = open_rt();
    seed_multi_model(&rt);
    let result = rt
        .execute_query("SELECT BOGUS_NONEXISTENT_FN(id) AS x FROM incidents")
        .expect("engine must produce a deterministic result without AI");
    for record in &result.result.records {
        if let Some(overflow) = record.overflow().as_ref() {
            assert!(
                overflow.get("x").is_some_and(|v| v.is_null()),
                "got {overflow:?}"
            );
        }
    }
    assert_eq!(result.engine, "runtime-table");
}

struct MockOpenAiStub {
    addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    requests: Arc<AtomicUsize>,
    handle: Option<JoinHandle<()>>,
}

impl MockOpenAiStub {
    fn start(answer: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("stub bind");
        listener
            .set_nonblocking(true)
            .expect("nonblocking listener");
        let addr = listener.local_addr().expect("local addr");
        let (shutdown, requests) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicUsize::new(0)),
        );
        let (s_shut, s_req) = (Arc::clone(&shutdown), Arc::clone(&requests));
        let handle = thread::spawn(move || {
            while !s_shut.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream
                            .set_nonblocking(false)
                            .expect("blocking mock request");
                        let path = read_request_path(&mut stream);
                        s_req.fetch_add(1, Ordering::Relaxed);
                        let body = if path.contains("/embeddings") {
                            r#"{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1,0.2,0.3]}],"model":"mock-embedding","usage":{"prompt_tokens":1,"total_tokens":1}}"#.to_string()
                        } else {
                            let escaped = answer.replace('\\', "\\\\").replace('"', "\\\"");
                            format!(
                                r#"{{"id":"chatcmpl-mock","object":"chat.completion","model":"mock-chat","choices":[{{"index":0,"message":{{"role":"assistant","content":"{escaped}"}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":4,"completion_tokens":4,"total_tokens":8}}}}"#
                            )
                        };
                        let resp = format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                        let _ = stream.write_all(resp.as_bytes());
                        let _ = stream.shutdown(Shutdown::Write);
                        let _ = stream.read(&mut [0u8; 1]);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1))
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            shutdown,
            requests,
            handle: Some(handle),
        }
    }
    fn addr(&self) -> SocketAddr {
        self.addr
    }
    fn request_count(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }
}

impl Drop for MockOpenAiStub {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn read_request_path(stream: &mut TcpStream) -> String {
    let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
    let (mut buf, mut out) = ([0u8; 4096], Vec::new());
    while out.len() <= 256 * 1024 {
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => out.extend_from_slice(&buf[..n]),
        }
    }
    String::from_utf8_lossy(&out)
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .unwrap_or("")
        .to_string()
}

struct EnvVarGuard {
    name: &'static str,
    previous: Option<String>,
}

impl EnvVarGuard {
    fn set(name: &'static str, value: &str) -> Self {
        let previous = std::env::var(name).ok();
        std::env::set_var(name, value);
        Self { name, previous }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        match &self.previous {
            Some(v) => std::env::set_var(self.name, v),
            None => std::env::remove_var(self.name),
        }
    }
}
