// Regression coverage for issue #540 — Documents: CREATE DOCUMENT DDL +
// insert (SQL/HTTP) + GET by id + persistence.
//
// Each test in this file maps to one bullet in the issue's `## Acceptance`
// list, so a future regression is traceable back to the specific public
// promise it broke.

#[path = "../../support/mod.rs"]
mod support;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

use reddb::server::RedDBServer;
use reddb::storage::query::UnifiedRecord;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use serde_json::{json, Value as JsonValue};
use support::{checkpoint_and_reopen, PersistentDbPath};

fn runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("runtime")
}

fn text_field<'a>(row: &'a UnifiedRecord, field: &str) -> &'a str {
    match row.get(field) {
        Some(Value::Text(value)) => value.as_ref(),
        other => panic!("expected text {field}, got {other:?} in {row:?}"),
    }
}

fn number_field(row: &UnifiedRecord, field: &str) -> f64 {
    match row.get(field) {
        Some(Value::Integer(value)) => *value as f64,
        Some(Value::Float(value)) => *value,
        other => panic!("expected number {field}, got {other:?} in {row:?}"),
    }
}

fn rid_field(row: &UnifiedRecord) -> u64 {
    match row.get("rid") {
        Some(Value::Integer(value)) => *value as u64,
        Some(Value::UnsignedInteger(value)) => *value,
        other => panic!("expected rid integer, got {other:?} in {row:?}"),
    }
}

fn spawn_http_server() -> (support::TempDbFile, RedDBRuntime, String) {
    let (db, rt) = support::persistent_runtime("documents-basics-http");
    let server = RedDBServer::new(rt.clone());
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("local addr").to_string();
    server.serve_in_background_on(listener);
    (db, rt, addr)
}

fn http_request(addr: &str, method: &str, path: &str, body: Option<JsonValue>) -> (u16, JsonValue) {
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

// Acceptance: CREATE DOCUMENT <name> DDL parses, runs, and registers a
// document-model `Collection`.
#[test]
fn create_document_ddl_registers_document_model_collection() {
    let rt = runtime();
    rt.execute_query("CREATE DOCUMENT issue540_events")
        .expect("CREATE DOCUMENT should parse and run");

    let catalog = rt
        .execute_query("SELECT name, model FROM red.collections WHERE name = 'issue540_events'")
        .expect("catalog query should succeed");
    assert_eq!(catalog.result.records.len(), 1);
    assert_eq!(
        text_field(&catalog.result.records[0], "model"),
        "document",
        "CREATE DOCUMENT must register a document-model collection",
    );
}

// Acceptance: SQL INSERT stores a JSON document.
#[test]
fn sql_insert_stores_json_document_and_get_by_id_returns_it() {
    let rt = runtime();
    rt.execute_query("CREATE DOCUMENT issue540_sql_events")
        .expect("CREATE DOCUMENT");

    let inserted = rt
        .execute_query(
            r#"INSERT INTO issue540_sql_events DOCUMENT
               VALUES ({"event_type":"login","attempts":2,"meta":{"ip":"10.0.0.1"}})
               RETURNING *"#,
        )
        .expect("SQL insert should succeed");
    assert_eq!(inserted.affected_rows, 1);
    let inserted_record = &inserted.result.records[0];
    let rid = rid_field(inserted_record);
    assert_eq!(text_field(inserted_record, "event_type"), "login");
    assert_eq!(number_field(inserted_record, "attempts"), 2.0);

    // GET by id via SQL — WHERE rid = <id> is the documented document
    // by-id lookup form alongside the HTTP /entities/{id} surface.
    let by_id = rt
        .execute_query(&format!(
            "SELECT event_type, attempts FROM issue540_sql_events WHERE rid = {rid}"
        ))
        .expect("SQL GET by id should succeed");
    assert_eq!(by_id.result.records.len(), 1);
    assert_eq!(text_field(&by_id.result.records[0], "event_type"), "login");
    assert_eq!(number_field(&by_id.result.records[0], "attempts"), 2.0);
}

#[test]
fn paged_document_join_preserves_duplicates_and_qualifier_shadowing() {
    let directory = tempfile::tempdir().expect("fixture");
    let path = directory.path().join("join.rdb");
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
        )
        .expect("bounded runtime")
    };
    let runtime = open();
    for sql in [
        "CREATE TABLE links (id INTEGER, label TEXT)",
        "INSERT INTO links (id,label) VALUES (1,'a'),(1,'b'),(2,'c')",
        "CREATE DOCUMENT join_docs",
        r#"INSERT INTO join_docs DOCUMENT VALUES ({"owner":1,"seq":10}),({"owner":1.0,"seq":11}),({"seq":12})"#,
        "CREATE INDEX doc_owner ON join_docs (owner) USING HASH",
    ] {
        runtime.execute_query(sql).expect("fixture SQL");
    }
    let read = |runtime: &RedDBRuntime| {
        let sql = concat!(
            "SELECT t.label AS label, d.seq AS seq FROM links t ",
            "LEFT JOIN join_docs d ON t.id = d.owner ORDER BY label, seq",
        );
        runtime
            .execute_query(sql)
            .expect("join")
            .result
            .records
            .into_iter()
            .map(|row| {
                (
                    text_field(&row, "label").to_owned(),
                    row.get("seq").cloned(),
                )
            })
            .collect::<Vec<_>>()
    };
    let expected = read(&runtime);
    assert_eq!(expected.len(), 5);
    assert_eq!(expected[4].0, "c");
    assert!(matches!(expected[4].1, None | Some(Value::Null)));
    runtime.db().store().persist().expect("publish index");
    drop(runtime);
    let runtime = open();
    assert_eq!(read(&runtime), expected);

    runtime
        .execute_query(
            r#"INSERT INTO join_docs DOCUMENT VALUES ({"d.owner":2,"owner":99,"seq":13})"#,
        )
        .expect("alias-shadowing document");
    let with_shadow = read(&runtime);
    assert_eq!(with_shadow.len(), 5);
    assert_eq!(with_shadow[4], ("c".to_string(), Some(Value::Integer(13))));
    runtime
        .db()
        .store()
        .persist()
        .expect("publish uncovered generation");
    drop(runtime);
    assert_eq!(read(&open()), with_shadow);
}

#[test]
fn paged_document_text_join_preserves_exact_keys_after_reopen() {
    let directory = tempfile::tempdir().expect("fixture");
    let path = directory.path().join("join.rdb");
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
        )
        .expect("bounded runtime")
    };
    let runtime = open();
    for sql in [
        "CREATE TABLE text_links (id TEXT, label TEXT)",
        "INSERT INTO text_links (id,label) VALUES ('café','accent'),('café','duplicate'),('café','decomposed'),('Café','case'),('','empty'),('1','numeric-text'),('true','boolean-text'),('[]','json-text'),('missing','unmatched')",
        "CREATE DOCUMENT text_docs",
        r#"INSERT INTO text_docs DOCUMENT VALUES
          ({"owner":"café","seq":1}),({"owner":"café","seq":2}),({"owner":"Café","seq":3}),
          ({"owner":"","seq":4}),({"owner":"1","seq":5}),({"owner":"true","seq":6}),
          ({"owner":[],"seq":7}),({"owner":"café","seq":8}),
          ({"owner":1,"seq":80}),({"owner":true,"seq":81}),({"owner":null,"seq":82}),({"seq":83})"#,
        "CREATE INDEX doc_text_owner ON text_docs (owner) USING HASH",
    ] {
        runtime.execute_query(sql).expect("fixture SQL");
    }
    let rows = |runtime: &RedDBRuntime| {
        let sql = concat!(
            "SELECT t.label AS label, d.seq AS seq FROM text_links t ",
            "LEFT JOIN text_docs d ON t.id = d.owner ORDER BY label, seq",
        );
        runtime
            .execute_query(sql)
            .expect("text join")
            .result
            .records
            .into_iter()
            .map(|row| {
                (
                    text_field(&row, "label").to_owned(),
                    row.get("seq").cloned().unwrap_or(Value::Null),
                )
            })
            .collect::<Vec<_>>()
    };
    let expected = [
        ("accent", Some(1)),
        ("accent", Some(8)),
        ("boolean-text", Some(6)),
        ("case", Some(3)),
        ("decomposed", Some(2)),
        ("duplicate", Some(1)),
        ("duplicate", Some(8)),
        ("empty", Some(4)),
        ("json-text", Some(7)),
        ("numeric-text", Some(5)),
        ("unmatched", None),
    ]
    .map(|(label, seq)| (label.to_owned(), seq.map_or(Value::Null, Value::Integer)));
    assert_eq!(rows(&runtime), expected);
    runtime.db().store().persist().expect("publish index");
    drop(runtime);
    let runtime = open();
    assert_eq!(rows(&runtime), expected);
    for sql in [
        "UPDATE text_docs SET owner = 'missing' WHERE seq = 1",
        "DELETE FROM text_docs WHERE seq = 8",
        r#"INSERT INTO text_docs DOCUMENT VALUES ({"owner":"café","seq":9})"#,
    ] {
        assert_eq!(
            runtime
                .execute_query(sql)
                .expect("pending write")
                .affected_rows,
            1
        );
    }
    let extra = (10..310)
        .map(|seq| format!(r#"({{"owner":"pending-only","seq":{seq}}})"#))
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(
        runtime
            .execute_query(&format!("INSERT INTO text_docs DOCUMENT VALUES {extra}"))
            .expect("extra pending inserts")
            .affected_rows,
        300
    );
    let mut dirty = expected
        .into_iter()
        .filter(|(_, seq)| !matches!(seq, Value::Null | Value::Integer(1 | 8)))
        .collect::<Vec<_>>();
    dirty.extend([
        ("unmatched".to_owned(), Value::Integer(1)),
        ("accent".to_owned(), Value::Integer(9)),
        ("duplicate".to_owned(), Value::Integer(9)),
    ]);
    dirty.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(rows(&runtime), dirty);
    drop(runtime);
    assert_eq!(rows(&open()), dirty);
}

// Acceptance: HTTP POST stores a JSON document and HTTP GET by id returns it.
#[test]
fn http_post_stores_document_and_http_get_by_id_returns_it() {
    let (_db, _rt, addr) = spawn_http_server();
    let (status, _) = http_request(
        &addr,
        "POST",
        "/query",
        Some(json!({ "query": "CREATE DOCUMENT issue540_http_events" })),
    );
    assert_eq!(status, 200);

    let (status, created) = http_request(
        &addr,
        "POST",
        "/collections/issue540_http_events/documents",
        Some(json!({
            "body": {
                "event_type": "logout",
                "attempts": 1,
                "meta": { "ip": "10.0.0.2" }
            }
        })),
    );
    assert_eq!(status, 200, "created={created}");
    assert_eq!(created["ok"].as_bool(), Some(true));
    let id = created["id"].as_u64().expect("created id");

    let (status, fetched) = http_request(
        &addr,
        "GET",
        &format!("/collections/issue540_http_events/entities/{id}"),
        None,
    );
    assert_eq!(status, 200, "fetched={fetched}");
    assert_eq!(fetched["data"]["named"]["event_type"], json!("logout"));
    assert_eq!(
        fetched["data"]["named"]["body"]["meta"]["ip"],
        json!("10.0.0.2")
    );
}

// Acceptance: document persists across an engine reopen.
#[test]
fn document_survives_engine_reopen() {
    let path = PersistentDbPath::new("issue540_reopen");
    let rt = path.open_runtime();
    rt.execute_query("CREATE DOCUMENT issue540_persist")
        .expect("CREATE DOCUMENT");
    rt.execute_query(
        r#"INSERT INTO issue540_persist DOCUMENT
           VALUES ({"event_type":"durable","attempts":3})"#,
    )
    .expect("INSERT");

    let reopened = checkpoint_and_reopen(&path, rt);

    let after = reopened
        .execute_query(
            "SELECT event_type, attempts FROM issue540_persist WHERE event_type = 'durable'",
        )
        .expect("post-reopen query");
    assert_eq!(after.result.records.len(), 1);
    assert_eq!(
        text_field(&after.result.records[0], "event_type"),
        "durable"
    );
    assert_eq!(number_field(&after.result.records[0], "attempts"), 3.0);
}

// Acceptance: README example for documents has at least one automated test
// backing it. The README at the repo root shows:
//
//   INSERT INTO logs DOCUMENT VALUES ({"level":"info","msg":"login"})
//
// This test exercises that exact statement end-to-end.
#[test]
fn readme_documents_example_runs_end_to_end() {
    let rt = runtime();
    rt.execute_query("CREATE DOCUMENT logs")
        .expect("CREATE DOCUMENT logs");
    let inserted = rt
        .execute_query(
            r#"INSERT INTO logs DOCUMENT
               VALUES ({"level":"info","msg":"login"}) RETURNING *"#,
        )
        .expect("README INSERT should succeed");
    assert_eq!(inserted.affected_rows, 1);

    let selected = rt
        .execute_query("SELECT level, msg FROM logs WHERE level = 'info'")
        .expect("README-style SELECT should succeed");
    assert_eq!(selected.result.records.len(), 1);
    assert_eq!(text_field(&selected.result.records[0], "level"), "info");
    assert_eq!(text_field(&selected.result.records[0], "msg"), "login");
}

#[test]
fn issue_1706_documents_docs_do_not_teach_reserved_body_field_names() {
    let docs = [
        (
            "docs/legacy/data-models/documents.md",
            include_str!("../../../docs/legacy/data-models/documents.md"),
        ),
        (
            "docs/legacy/getting-started/quickstart-document.md",
            include_str!("../../../docs/legacy/getting-started/quickstart-document.md"),
        ),
        (
            "docs/legacy/data-models/overview.md",
            include_str!("../../../docs/legacy/data-models/overview.md"),
        ),
    ];

    for (path, content) in docs {
        assert!(
            !content.contains(r#"{"kind":"signup""#),
            "{path} must not use reserved `kind` as a top-level document body field",
        );
        assert!(
            !content.contains("body->>'kind'"),
            "{path} must not teach generated columns over reserved `kind`",
        );
        assert!(
            !content.contains("SELECT kind FROM events"),
            "{path} must not teach collection-scoped projection of reserved `kind` as user data",
        );
    }

    let documents_walkthrough = docs[0].1;
    assert!(
        documents_walkthrough.contains("## Reserved field names"),
        "Documents walkthrough must have a reserved field names section",
    );
    assert!(
        documents_walkthrough
            .contains("`rid`, `collection`, `kind`, `tenant`, `created_at`, and `updated_at`"),
        "Documents walkthrough must name the reserved envelope set",
    );
    assert!(
        documents_walkthrough.contains("rejected at write time"),
        "Documents walkthrough must document write-time rejection",
    );
    assert!(
        documents_walkthrough.contains("ADR 0066"),
        "Documents walkthrough must point to ADR 0066",
    );
}

#[test]
fn issue_1706_corrected_signup_example_runs_over_http_query() {
    let (_db, _rt, addr) = spawn_http_server();
    let statements = [
        "CREATE DOCUMENT issue1706_events",
        r#"INSERT INTO issue1706_events DOCUMENT
           VALUES ({"event_type":"signup","user_id":"u_abc123"})"#,
        "SELECT event_type, user_id FROM issue1706_events WHERE event_type = 'signup'",
    ];

    let mut last = json!(null);
    for statement in statements {
        let (status, body) =
            http_request(&addr, "POST", "/query", Some(json!({ "query": statement })));
        assert_eq!(status, 200, "statement failed: {statement}; body={body}");
        last = body;
    }

    let records = last["data"]["records"]
        .as_array()
        .or_else(|| last["result"]["records"].as_array())
        .expect("query response should contain records");
    assert_eq!(records.len(), 1, "last={last}");
    let values = records[0].get("values").unwrap_or_else(|| {
        panic!(
            "query response record should contain values: {}",
            records[0]
        )
    });
    assert_eq!(values["event_type"], json!("signup"));
    assert_eq!(values["user_id"], json!("u_abc123"));
}
