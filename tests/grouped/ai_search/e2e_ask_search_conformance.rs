use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use super::support::env_lock;

use reddb::application::SearchContextInput;
use reddb::RedDBRuntime;
use reddb_types::Value;

use super::support::PersistentRuntime;

fn open_rt() -> PersistentRuntime {
    super::support::persistent_test_runtime("ask-search-conformance")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

fn seed_multi_model(rt: &RedDBRuntime) {
    exec(
        rt,
        "CREATE TABLE incidents (id TEXT PRIMARY KEY, title TEXT, status TEXT) \
         WITH CONTEXT INDEX ON (id, title, status)",
    );
    exec(
        rt,
        "INSERT INTO incidents (id, title, status) VALUES \
           ('INC-001', 'gateway latency spike', 'open'), \
           ('INC-002', 'database failover drill', 'closed')",
    );

    exec(
        rt,
        "INSERT INTO runbooks DOCUMENT VALUES \
         ({\"title\":\"gateway recovery\",\"summary\":\"restart gateway nodes\"})",
    );
    exec(
        rt,
        "INSERT INTO runbooks DOCUMENT VALUES \
         ({\"title\":\"db rotation\",\"summary\":\"rotate database credentials\"})",
    );

    exec(
        rt,
        "INSERT INTO settings KV (key, value) VALUES ('gateway timeout', '5000ms')",
    );
    exec(
        rt,
        "INSERT INTO settings KV (key, value) VALUES ('cache ttl', '60s')",
    );

    exec(
        rt,
        "INSERT INTO topology NODE (label, node_type, role) VALUES \
           ('gateway', 'Host', 'edge')",
    );
    exec(
        rt,
        "INSERT INTO topology NODE (label, node_type, role) VALUES \
           ('database', 'Host', 'storage')",
    );

    exec(
        rt,
        "INSERT INTO notes VECTOR (dense, content) VALUES \
           ([1.0, 0.0], 'gateway healthcheck guide')",
    );
    exec(
        rt,
        "INSERT INTO notes VECTOR (dense, content) VALUES \
           ([0.0, 1.0], 'unrelated marshmallow note')",
    );
}

fn search(rt: &RedDBRuntime, query: &str) -> reddb::runtime::ContextSearchResult {
    rt.search_context_input(SearchContextInput {
        query: query.to_string(),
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

#[test]
fn search_context_returns_each_model_bucket() {
    let rt = open_rt();
    seed_multi_model(&rt);

    let result = search(&rt, "gateway");

    assert!(
        !result.tables.is_empty(),
        "table bucket should surface the incident row matching 'gateway' — got {result:#?}"
    );
    assert!(
        !result.documents.is_empty(),
        "document bucket should surface the runbook matching 'gateway' — got {result:#?}"
    );
    assert!(
        !result.key_values.is_empty(),
        "kv bucket should surface the 'gateway.timeout_ms' entry — got {result:#?}"
    );
    assert!(
        !result.graph.nodes.is_empty(),
        "graph bucket should surface the 'gateway' node — got {result:#?}"
    );
    assert!(
        !result.vectors.is_empty(),
        "vector bucket should surface the 'gateway healthcheck guide' note — got {result:#?}"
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
        "missing query should produce zero grounded matches, got {result:#?}"
    );
    assert_eq!(result.summary.total_entities, 0, "summary must agree");
}

#[test]
fn deterministic_sql_aggregate_skips_ai_provider() {
    let rt = open_rt();
    seed_multi_model(&rt);

    let result = rt
        .execute_query("SELECT COUNT(*) AS n FROM incidents")
        .expect("count(*) over incidents");

    let record = result
        .result
        .records
        .first()
        .expect("count returns at least one record");
    let count = column_as_i64(record, &result.result.columns, "n")
        .expect("`n` column should be present and integer-valued");
    assert_eq!(count, 2, "expected exact aggregate from SQL engine");
}

fn column_as_i64(
    record: &reddb::storage::query::UnifiedRecord,
    columns: &[String],
    name: &str,
) -> Option<i64> {
    if let Some(value) = record.get(name) {
        return value_to_i64(value);
    }
    let idx = columns.iter().position(|col| col == name)?;
    let value = record.schema_values().get(idx)?;
    value_to_i64(value)
}

fn value_to_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(n) => Some(*n),
        Value::UnsignedInteger(n) => i64::try_from(*n).ok(),
        Value::Float(f) => Some(*f as i64),
        _ => None,
    }
}

#[test]
fn ask_with_mock_provider_cites_grounded_sources() {
    let _env = env_lock().lock().expect("env lock");

    let stub = MockOpenAiStub::start("the incident is mocked [^1]");
    let _api_base = EnvVarGuard::set("REDDB_AI_PROVIDER", "openai");
    let _api_base2 = EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
    let _api_key = EnvVarGuard::set("REDDB_OPENAI_API_KEY", "sk-test-mock");
    let _model = EnvVarGuard::set("REDDB_OPENAI_PROMPT_MODEL", "mock-chat");

    let rt = open_rt();
    exec(&rt, "SET CONFIG ai.ask.planner = false");
    seed_multi_model(&rt);
    rt.execute_query("SET CONFIG runtime.ai.transport_retry_max_attempts = 1")
        .expect("disable transport retries");

    let result = rt
        .execute_query("ASK 'show incidents matching INC-001 with status' STRICT OFF LIMIT 5")
        .expect("ASK should succeed against the mock provider");

    let record = result
        .result
        .records
        .first()
        .expect("ASK returns one canonical row");

    let answer = record
        .get("answer")
        .and_then(|v| match v {
            Value::Text(s) => Some(s.to_string()),
            _ => None,
        })
        .expect("answer column must be Text");
    assert!(
        answer.contains("the incident is mocked"),
        "answer should be the mock-provider response verbatim, got: {answer:?}"
    );

    let provider = record
        .get("provider")
        .and_then(|v| match v {
            Value::Text(s) => Some(s.to_string()),
            _ => None,
        })
        .expect("provider column must be Text");
    assert_eq!(provider, "openai");

    let sources_count = record
        .get("sources_count")
        .and_then(|v| match v {
            Value::Integer(n) => Some(*n),
            _ => None,
        })
        .expect("sources_count column must be Integer");
    assert!(
        sources_count > 0,
        "ASK must ship at least one grounded source to the provider, got {sources_count}"
    );

    let sources_flat = record
        .get("sources_flat")
        .and_then(|v| match v {
            Value::Json(bytes) => Some(String::from_utf8_lossy(bytes).to_string()),
            Value::Text(s) => Some(s.to_string()),
            _ => None,
        })
        .expect("sources_flat column must be JSON or Text");
    assert!(
        sources_flat.contains("incidents") || sources_flat.contains("INC-001"),
        "sources_flat must reference the grounded incident, got: {sources_flat}"
    );

    assert!(
        stub.request_count() >= 1,
        "mock provider should have received at least one request"
    );
}

#[test]
fn ask_without_grounding_yields_clear_limitation() {
    let _env = env_lock().lock().expect("env lock");

    let stub = MockOpenAiStub::start("UNEXPECTED — should never be invoked");
    let _provider = EnvVarGuard::set("REDDB_AI_PROVIDER", "openai");
    let _api_base = EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
    let _api_key = EnvVarGuard::set("REDDB_OPENAI_API_KEY", "sk-test-mock");
    let _model = EnvVarGuard::set("REDDB_OPENAI_PROMPT_MODEL", "mock-chat");

    let rt = open_rt();
    seed_multi_model(&rt);
    rt.execute_query("SET CONFIG runtime.ai.transport_retry_max_attempts = 1")
        .expect("disable transport retries");

    let err = rt
        .execute_query("ASK '??? ...' STRICT OFF LIMIT 5")
        .expect_err(
            "ASK with no usable tokens must surface a clear limitation, not invent an answer",
        );

    let msg = format!("{err}").to_lowercase();
    assert!(
        msg.contains("token") || msg.contains("ground") || msg.contains("usable"),
        "expected clear grounded-limitation error, got: {msg}"
    );
    assert_eq!(
        stub.request_count(),
        0,
        "LLM must not be invoked when grounding fails — provider boundary leak"
    );
}

#[test]
fn unsupported_sql_function_resolves_deterministically() {
    let rt = open_rt();
    seed_multi_model(&rt);
    let error = rt
        .execute_query("SELECT BOGUS_NONEXISTENT_FN(id) AS x FROM incidents")
        .expect_err("unknown function must fail in the engine");
    assert!(matches!(
        error,
        reddb::RedDBError::Query(message)
            if message == "Parse error: function bogus_nonexistent_fn does not exist"
    ));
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
        let shutdown = Arc::new(AtomicBool::new(false));
        let requests = Arc::new(AtomicUsize::new(0));
        let server_shutdown = Arc::clone(&shutdown);
        let server_requests = Arc::clone(&requests);
        let handle = thread::spawn(move || {
            while !server_shutdown.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream
                            .set_nonblocking(false)
                            .expect("blocking mock request");
                        let path = read_request_path(&mut stream);
                        server_requests.fetch_add(1, Ordering::Relaxed);
                        if path.contains("/embeddings") {
                            write_embedding_response(&mut stream);
                        } else {
                            write_chat_response(&mut stream, answer);
                        }
                        let _ = stream.shutdown(std::net::Shutdown::Write);
                        let _ = stream.read(&mut [0u8; 1]);
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1));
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
    let mut buffer = [0u8; 4096];
    let mut total = 0usize;
    let mut out = Vec::new();
    loop {
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => {
                out.extend_from_slice(&buffer[..n]);
                total += n;
                if total > 256 * 1024 {
                    break;
                }
            }
            Err(err)
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.kind() == std::io::ErrorKind::TimedOut =>
            {
                break;
            }
            Err(_) => break,
        }
    }
    let text = String::from_utf8_lossy(&out);
    text.lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("")
        .to_string()
}

fn write_embedding_response(stream: &mut TcpStream) {
    let body = r#"{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1,0.2,0.3]}],"model":"mock-embedding","usage":{"prompt_tokens":1,"total_tokens":1}}"#;
    let response = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
}

fn write_chat_response(stream: &mut TcpStream, answer: &str) {
    let escaped = answer.replace('\\', "\\\\").replace('"', "\\\"");
    let body = format!(
        r#"{{"id":"chatcmpl-mock","object":"chat.completion","model":"mock-chat","choices":[{{"index":0,"message":{{"role":"assistant","content":"{escaped}"}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":4,"completion_tokens":4,"total_tokens":8}}}}"#
    );
    let response = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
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
            Some(value) => std::env::set_var(self.name, value),
            None => std::env::remove_var(self.name),
        }
    }
}
