// Regression coverage for issue #540 — Documents: CREATE DOCUMENT DDL +
// insert (SQL/HTTP) + GET by id + persistence.

use crate::support::{
    checkpoint_and_reopen, exec, float as number_field, http_request_json as http_request,
    in_memory_runtime as runtime, spawn_persistent_http_server, text_ref as text_field, uint,
    PersistentDbPath,
};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use serde_json::json;
use std::path::Path;

fn open_bounded(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path).with_bounded_disk_residency(true))
        .expect("bounded runtime")
}

#[test]
fn create_document_ddl_registers_document_model_collection() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT issue540_events");
    let catalog = exec(
        &rt,
        "SELECT name, model FROM red.collections WHERE name = 'issue540_events'",
    );
    assert_eq!(catalog.result.records.len(), 1);
    assert_eq!(text_field(&catalog.result.records[0], "model"), "document");
}

#[test]
fn sql_insert_stores_json_document_and_get_by_id_returns_it() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT issue540_sql_events");
    let inserted = exec(
        &rt,
        r#"INSERT INTO issue540_sql_events DOCUMENT
           VALUES ({"event_type":"login","attempts":2,"meta":{"ip":"10.0.0.1"}})
           RETURNING *"#,
    );
    assert_eq!(inserted.affected_rows, 1);
    let rec = &inserted.result.records[0];
    let rid = uint(rec, "rid");
    assert_eq!(text_field(rec, "event_type"), "login");
    assert_eq!(number_field(rec, "attempts"), 2.0);

    let by_id = exec(
        &rt,
        &format!("SELECT event_type, attempts FROM issue540_sql_events WHERE rid = {rid}"),
    );
    assert_eq!(by_id.result.records.len(), 1);
    assert_eq!(text_field(&by_id.result.records[0], "event_type"), "login");
    assert_eq!(number_field(&by_id.result.records[0], "attempts"), 2.0);
}

#[test]
fn paged_document_join_preserves_duplicates_and_qualifier_shadowing() {
    let dir = tempfile::tempdir().expect("fixture");
    let path = dir.path().join("join.rdb");
    let rt = open_bounded(&path);
    for sql in [
        "CREATE TABLE links (id INTEGER, label TEXT)",
        "INSERT INTO links (id,label) VALUES (1,'a'),(1,'b'),(2,'c')",
        "CREATE DOCUMENT join_docs",
        r#"INSERT INTO join_docs DOCUMENT VALUES ({"owner":1,"seq":10}),({"owner":1.0,"seq":11}),({"seq":12})"#,
        "CREATE INDEX doc_owner ON join_docs (owner) USING HASH",
    ] {
        exec(&rt, sql);
    }
    let read = |rt: &RedDBRuntime| {
        let sql = "SELECT t.label AS label, d.seq AS seq FROM links t LEFT JOIN join_docs d ON t.id = d.owner ORDER BY label, seq";
        exec(rt, sql)
            .result
            .records
            .into_iter()
            .map(|r| (text_field(&r, "label").to_owned(), r.get("seq").cloned()))
            .collect::<Vec<_>>()
    };
    let expected = read(&rt);
    assert_eq!(expected.len(), 5);
    assert_eq!(expected[4].0, "c");
    assert!(matches!(expected[4].1, None | Some(Value::Null)));
    rt.db().store().persist().expect("publish index");
    drop(rt);
    let rt = open_bounded(&path);
    assert_eq!(read(&rt), expected);

    exec(
        &rt,
        r#"INSERT INTO join_docs DOCUMENT VALUES ({"d.owner":2,"owner":99,"seq":13})"#,
    );
    let with_shadow = read(&rt);
    assert_eq!(with_shadow.len(), 5);
    assert_eq!(with_shadow[4], ("c".into(), Some(Value::Integer(13))));
    rt.db()
        .store()
        .persist()
        .expect("publish uncovered generation");
    drop(rt);
    assert_eq!(read(&open_bounded(&path)), with_shadow);
}

#[test]
fn paged_document_text_join_preserves_exact_keys_after_reopen() {
    let dir = tempfile::tempdir().expect("fixture");
    let path = dir.path().join("join.rdb");
    let rt = open_bounded(&path);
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
        exec(&rt, sql);
    }
    let rows = |rt: &RedDBRuntime| {
        let sql = "SELECT t.label AS label, d.seq AS seq FROM text_links t LEFT JOIN text_docs d ON t.id = d.owner ORDER BY label, seq";
        exec(rt, sql)
            .result
            .records
            .into_iter()
            .map(|r| {
                (
                    text_field(&r, "label").to_owned(),
                    r.get("seq").cloned().unwrap_or(Value::Null),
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
    .map(|(l, s)| (l.to_owned(), s.map_or(Value::Null, Value::Integer)));
    assert_eq!(rows(&rt), expected);
    rt.db().store().persist().expect("publish index");
    drop(rt);
    let rt = open_bounded(&path);
    assert_eq!(rows(&rt), expected);

    for sql in [
        "UPDATE text_docs SET owner = 'missing' WHERE seq = 1",
        "DELETE FROM text_docs WHERE seq = 8",
        r#"INSERT INTO text_docs DOCUMENT VALUES ({"owner":"café","seq":9})"#,
    ] {
        assert_eq!(exec(&rt, sql).affected_rows, 1);
    }
    let extra = (10..310)
        .map(|s| format!(r#"({{"owner":"pending-only","seq":{s}}})"#))
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(
        exec(
            &rt,
            &format!("INSERT INTO text_docs DOCUMENT VALUES {extra}")
        )
        .affected_rows,
        300
    );

    let mut dirty: Vec<_> = expected
        .into_iter()
        .filter(|(_, s)| !matches!(s, Value::Null | Value::Integer(1 | 8)))
        .collect();
    dirty.extend([
        ("unmatched".into(), Value::Integer(1)),
        ("accent".into(), Value::Integer(9)),
        ("duplicate".into(), Value::Integer(9)),
    ]);
    dirty.sort_by(|l, r| l.0.cmp(&r.0));
    assert_eq!(rows(&rt), dirty);
    drop(rt);
    assert_eq!(rows(&open_bounded(&path)), dirty);
}

#[test]
fn http_post_stores_document_and_http_get_by_id_returns_it() {
    let (_db, _rt, addr) = spawn_persistent_http_server("documents-basics-http");
    assert_eq!(
        http_request(
            &addr,
            "POST",
            "/query",
            Some(json!({ "query": "CREATE DOCUMENT issue540_http_events" }))
        )
        .0,
        200
    );
    let (status, created) = http_request(
        &addr,
        "POST",
        "/collections/issue540_http_events/documents",
        Some(
            json!({ "body": { "event_type": "logout", "attempts": 1, "meta": { "ip": "10.0.0.2" } } }),
        ),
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

#[test]
fn document_survives_engine_reopen() {
    let path = PersistentDbPath::new("issue540_reopen");
    let rt = path.open_runtime();
    exec(&rt, "CREATE DOCUMENT issue540_persist");
    exec(
        &rt,
        r#"INSERT INTO issue540_persist DOCUMENT VALUES ({"event_type":"durable","attempts":3})"#,
    );
    let reopened = checkpoint_and_reopen(&path, rt);
    let after = exec(
        &reopened,
        "SELECT event_type, attempts FROM issue540_persist WHERE event_type = 'durable'",
    );
    assert_eq!(after.result.records.len(), 1);
    assert_eq!(
        text_field(&after.result.records[0], "event_type"),
        "durable"
    );
    assert_eq!(number_field(&after.result.records[0], "attempts"), 3.0);
}

#[test]
fn readme_documents_example_runs_end_to_end() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT logs");
    assert_eq!(
        exec(
            &rt,
            r#"INSERT INTO logs DOCUMENT VALUES ({"level":"info","msg":"login"}) RETURNING *"#
        )
        .affected_rows,
        1
    );
    let selected = exec(&rt, "SELECT level, msg FROM logs WHERE level = 'info'");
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
        for forbidden in [
            r#"{"kind":"signup""#,
            "body->>'kind'",
            "SELECT kind FROM events",
        ] {
            assert!(
                !content.contains(forbidden),
                "{path} contains forbidden `{forbidden}`"
            );
        }
    }
    for required in [
        "## Reserved field names",
        "`rid`, `collection`, `kind`, `tenant`, `created_at`, and `updated_at`",
        "rejected at write time",
        "ADR 0066",
    ] {
        assert!(docs[0].1.contains(required), "missing `{required}`");
    }
}

#[test]
fn issue_1706_corrected_signup_example_runs_over_http_query() {
    let (_db, _rt, addr) = spawn_persistent_http_server("documents-basics-http");
    let mut last = json!(null);
    for sql in [
        "CREATE DOCUMENT issue1706_events",
        r#"INSERT INTO issue1706_events DOCUMENT VALUES ({"event_type":"signup","user_id":"u_abc123"})"#,
        "SELECT event_type, user_id FROM issue1706_events WHERE event_type = 'signup'",
    ] {
        let (status, body) = http_request(&addr, "POST", "/query", Some(json!({ "query": sql })));
        assert_eq!(status, 200, "statement failed: {sql}; body={body}");
        last = body;
    }
    let records = last["data"]["records"]
        .as_array()
        .or_else(|| last["result"]["records"].as_array())
        .expect("records");
    assert_eq!(records.len(), 1, "last={last}");
    let values = records[0].get("values").expect("values");
    assert_eq!(values["event_type"], json!("signup"));
    assert_eq!(values["user_id"], json!("u_abc123"));
}
