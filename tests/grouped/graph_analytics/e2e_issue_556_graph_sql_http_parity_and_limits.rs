#[path = "../../support/mod.rs"]
mod support;

use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::time::Duration;

use reddb::runtime::{RedDBRuntime, RuntimeQueryResult};
use reddb::server::RedDBServer;
use reddb::storage::query::UnifiedRecord;
use reddb_types::Value;
use serde_json::{json, Value as JsonValue};

fn runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("runtime")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("query failed: {sql}\n{err:?}"))
}

fn text(record: &UnifiedRecord, column: &str) -> String {
    match record.get(column) {
        Some(Value::Text(value)) => value.to_string(),
        other => panic!("expected text column {column}, got {other:?}"),
    }
}

fn spawn_http_server() -> (support::TempDbFile, String) {
    let (db, rt) = support::persistent_runtime("graph-parity-http");
    let server = RedDBServer::new(rt);
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("local addr");
    server.serve_in_background_on(listener);
    (db, addr.to_string())
}

fn post_query(addr: &str, query: &str) -> JsonValue {
    let body = json!({ "query": query }).to_string();
    let request = format!(
        "POST /query HTTP/1.1\r\n\
         Host: localhost\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {}",
        body.len(),
        body
    );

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
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "expected 200 for query {query:?}, got:\n{response}"
    );
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .expect("HTTP response has body");
    let parsed: JsonValue = serde_json::from_str(body).expect("json body");
    assert_eq!(parsed.get("ok").and_then(JsonValue::as_bool), Some(true));
    parsed
}

#[test]
fn match_query_returns_same_envelope_via_sql_dsl_and_http() {
    let rt = runtime();
    let (_db, http) = spawn_http_server();

    let seeds = [
        "INSERT INTO social NODE (label, name) VALUES ('alice', 'Alice')",
        "INSERT INTO social NODE (label, name) VALUES ('bob', 'Bob')",
        "INSERT INTO social EDGE (label, from_rid, to_rid, evidence) \
         VALUES ('knows', 'alice', 'bob', 'met at the conference')",
    ];
    for stmt in seeds {
        exec(&rt, stmt);
        post_query(&http, stmt);
    }

    let query = "MATCH (a)-[r:knows]->(b) \
                 WHERE a.label = 'alice' \
                 RETURN a.name, b.name, r.evidence";

    let sql_result = exec(&rt, query);
    let http_result = post_query(&http, query);

    let sql_columns: Vec<String> = sql_result
        .result
        .columns
        .iter()
        .map(|name| name.to_string())
        .collect();
    let http_columns: Vec<String> = http_result["result"]["columns"]
        .as_array()
        .expect("http columns array")
        .iter()
        .map(|name| name.as_str().expect("column name").to_string())
        .collect();
    assert_eq!(
        sql_columns, http_columns,
        "MATCH column envelope must match across SQL/DSL and HTTP"
    );

    assert_eq!(
        sql_result.result.records.len(),
        1,
        "SQL/DSL must return one MATCH row"
    );
    let http_records = http_result["result"]["records"]
        .as_array()
        .expect("http records array");
    assert_eq!(http_records.len(), 1, "HTTP must return one MATCH row");

    let sql_row = &sql_result.result.records[0];
    let http_row = &http_records[0]["values"];
    assert_eq!(text(sql_row, "a.name"), "Alice");
    assert_eq!(http_row["a.name"], json!("Alice"));
    assert_eq!(text(sql_row, "b.name"), "Bob");
    assert_eq!(http_row["b.name"], json!("Bob"));
    assert_eq!(text(sql_row, "r.evidence"), "met at the conference");
    assert_eq!(http_row["r.evidence"], json!("met at the conference"));
}

fn graph_commands_doc() -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("docs/legacy")
        .join("query")
        .join("graph-commands.md");
    std::fs::read_to_string(&path).unwrap_or_else(|err| {
        panic!(
            "failed to read graph-commands doc at {}: {err}",
            path.display()
        )
    })
}

#[test]
fn graph_centrality_implicit_top_100_cap_is_documented() {
    let doc = graph_commands_doc();
    assert!(
        doc.contains("implicit top-100 cap"),
        "graph-commands.md must document the implicit top-100 cap for \
         GRAPH CENTRALITY; got:\n{doc}"
    );
    assert!(
        doc.contains("LIMIT 0"),
        "graph-commands.md must document the LIMIT 0 zero-row contract"
    );
}

#[test]
fn graph_centrality_implicit_top_100_cap_is_enforced_at_runtime() {
    let rt = runtime();
    for idx in 0..150u32 {
        let label = format!("n{idx:03}");
        exec(
            &rt,
            &format!("INSERT INTO mesh NODE (label, name) VALUES ('{label}', '{label}')"),
        );
    }
    for idx in 0..50u32 {
        let from = format!("n{idx:03}");
        let to = format!("n{:03}", (idx + 1) % 150);
        exec(
            &rt,
            &format!(
                "INSERT INTO mesh EDGE (label, from_rid, to_rid) VALUES \
                 ('knows', '{from}', '{to}')"
            ),
        );
    }

    let result = exec(&rt, "GRAPH CENTRALITY ALGORITHM degree");
    assert!(
        result.result.records.len() <= 100,
        "implicit cap must hold: got {} rows",
        result.result.records.len()
    );

    let zero = exec(&rt, "GRAPH CENTRALITY ALGORITHM degree LIMIT 0");
    assert_eq!(
        zero.result.records.len(),
        0,
        "GRAPH CENTRALITY LIMIT 0 must return zero rows"
    );
}

fn err_string(rt: &RedDBRuntime, sql: &str) -> String {
    match rt.execute_query(sql) {
        Ok(_) => panic!("expected `{sql}` to error"),
        Err(err) => err.to_string(),
    }
}

#[test]
fn graph_centrality_negative_limit_returns_actionable_parse_error() {
    let rt = runtime();
    let err = err_string(&rt, "GRAPH CENTRALITY ALGORITHM degree LIMIT -1");
    assert!(
        err.contains("integer"),
        "negative LIMIT error must mention the expected token 'integer'; got: {err}"
    );
}

#[test]
fn graph_centrality_unknown_order_by_metric_lists_supported_metrics() {
    let rt = runtime();
    exec(&rt, "INSERT INTO mesh NODE (label, name) VALUES ('a', 'A')");
    exec(&rt, "INSERT INTO mesh NODE (label, name) VALUES ('b', 'B')");
    let err = err_string(
        &rt,
        "GRAPH CENTRALITY ALGORITHM degree ORDER BY not_a_metric DESC",
    );
    let lower = err.to_lowercase();
    assert!(
        lower.contains("unsupported order by") || lower.contains("not_a_metric"),
        "unknown ORDER BY metric must surface an actionable message; got: {err}"
    );
}

#[test]
fn graph_centrality_unknown_algorithm_lists_supported_algorithms() {
    let rt = runtime();
    let err = err_string(&rt, "GRAPH CENTRALITY ALGORITHM bogus");
    let lower = err.to_lowercase();
    assert!(
        lower.contains("unknown centrality algorithm"),
        "unknown algorithm must name itself in the error; got: {err}"
    );
    for name in [
        "degree",
        "closeness",
        "betweenness",
        "eigenvector",
        "pagerank",
    ] {
        assert!(
            lower.contains(name),
            "unknown algorithm error must list `{name}` as a valid option; got: {err}"
        );
    }
}
