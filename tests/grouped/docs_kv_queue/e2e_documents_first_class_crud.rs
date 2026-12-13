use reddb::application::{
    CreateDocumentInput, ExecuteQueryInput, PatchEntityInput, PatchEntityOperation,
    PatchEntityOperationType,
};
use reddb::json::Value as RedJsonValue;
use reddb::EntityUseCases;
use reddb_types::Value;
use serde_json::{json, Value as JsonValue};

use crate::support::{
    checkpoint_and_reopen, exec, http_request_json as http_request, in_memory_runtime as runtime,
    spawn_persistent_http_server, text_ref as text_field, PersistentDbPath,
};

fn number_field(row: &reddb::storage::query::UnifiedRecord, field: &str) -> f64 {
    match row.get(field) {
        Some(Value::Integer(v)) => *v as f64,
        Some(Value::Float(v)) => *v,
        other => panic!("expected {field} number, got {other:?} in {row:?}"),
    }
}

fn json_field(row: &reddb::storage::query::UnifiedRecord, field: &str) -> JsonValue {
    match row.get(field) {
        Some(Value::Json(v)) => serde_json::from_slice(v).expect("valid JSON field"),
        other => panic!("expected {field} JSON, got {other:?} in {row:?}"),
    }
}

fn patch_op(
    op: PatchEntityOperationType,
    path: &[&str],
    value: Option<RedJsonValue>,
) -> PatchEntityOperation {
    PatchEntityOperation {
        op,
        path: path.iter().map(|s| (*s).into()).collect(),
        value,
    }
}

#[test]
fn create_document_insert_returning_select_and_reopen() {
    let path = PersistentDbPath::new("documents_first_class");
    let rt = path.open_runtime();

    exec(&rt, "CREATE DOCUMENT events");
    let catalog = exec(
        &rt,
        "SELECT name, model FROM red.collections WHERE name = 'events'",
    );
    assert_eq!(catalog.result.records.len(), 1);
    assert_eq!(text_field(&catalog.result.records[0], "model"), "document");

    let inserted = exec(
        &rt,
        r#"INSERT INTO events DOCUMENT VALUES ({"event_type":"login","success":true,"attempts":2,"details":{"ip":"10.0.0.5","agent":"cli"},"roles":["admin","ops"]}) RETURNING *"#,
    );
    assert_eq!(
        (inserted.affected_rows, inserted.result.records.len()),
        (1, 1)
    );
    assert!(inserted.result.records[0].get("rid").is_some());
    assert_eq!(
        text_field(&inserted.result.records[0], "event_type"),
        "login"
    );
    assert_eq!(number_field(&inserted.result.records[0], "attempts"), 2.0);

    let sel_sql = "SELECT event_type, attempts, body FROM events WHERE event_type = 'login'";
    let selected = exec(&rt, sel_sql);
    assert_eq!(selected.result.records.len(), 1);
    assert_eq!(
        text_field(&selected.result.records[0], "event_type"),
        "login"
    );
    assert!(matches!(
        selected.result.records[0].get("body"),
        Some(Value::Json(_))
    ));

    let reopened = checkpoint_and_reopen(&path, rt);
    let after = exec(&reopened, sel_sql);
    assert_eq!(after.result.records.len(), 1);
    assert_eq!(text_field(&after.result.records[0], "event_type"), "login");
    assert_eq!(number_field(&after.result.records[0], "attempts"), 2.0);
}

#[test]
fn http_document_insert_get_scan_and_delete() {
    let (_db, _rt, addr) = spawn_persistent_http_server("documents-crud-http");

    let payload = json!({
        "body": {
            "event_type": "logout", "success": false,
            "details": { "ip": "10.0.0.6", "agent": "browser" },
            "roles": ["reader", "ops"]
        }
    });
    let (st, created) = http_request(
        &addr,
        "POST",
        "/collections/events/documents",
        Some(payload),
    );
    assert_eq!(st, 200, "{created}");
    assert_eq!(created["ok"].as_bool(), Some(true));
    let id = created["id"].as_u64().expect("id");
    let entity_path = format!("/collections/events/entities/{id}");

    let (st, fetched) = http_request(&addr, "GET", &entity_path, None);
    assert_eq!(st, 200, "{fetched}");
    assert_eq!(fetched["data"]["named"]["event_type"], json!("logout"));
    assert_eq!(
        fetched["data"]["named"]["body"]["details"]["ip"],
        json!("10.0.0.6")
    );

    let (st, scanned) = http_request(
        &addr,
        "GET",
        "/collections/events/scan?offset=0&limit=10",
        None,
    );
    assert_eq!(st, 200, "{scanned}");
    assert_eq!(scanned["total"].as_u64(), Some(1));
    assert_eq!(
        scanned["items"][0]["data"]["named"]["body"]["roles"][1],
        json!("ops")
    );

    let patch = json!({
        "operations": [
            { "op": "set", "path": "/body/details/reviewed", "value": true },
            { "op": "set", "path": "/body/preferences/notifications/email", "value": "weekly" },
            { "op": "unset", "path": "/body/details/agent" },
            { "op": "unset", "path": "/body/details/missing" }
        ]
    });
    let (st, patched) = http_request(&addr, "PATCH", &entity_path, Some(patch));
    assert_eq!(st, 200, "{patched}");
    let pbody = &patched["entity"]["data"]["named"]["body"];
    assert_eq!(pbody["details"]["reviewed"], json!(true));
    assert_eq!(
        pbody["preferences"]["notifications"]["email"],
        json!("weekly")
    );
    assert!(pbody["details"].get("agent").is_none());

    let array_patch =
        json!({ "operations": [{ "op": "set", "path": "/body/roles/0", "value": "owner" }] });
    let (st, array_err) = http_request(&addr, "PATCH", &entity_path, Some(array_patch));
    assert_eq!(st, 400, "{array_err}");
    assert!(array_err["error"]
        .as_str()
        .is_some_and(|m| m.contains("array positional document patch paths")));

    let merge_patch = json!({
        "event_type": "patched",
        "details": { "ip": "127.0.0.1", "reviewed": null },
        "owner": { "team": "security" }
    });
    let (st, merged) = http_request(&addr, "PATCH", &entity_path, Some(merge_patch));
    assert_eq!(st, 200, "{merged}");
    let mnamed = &merged["entity"]["data"]["named"];
    assert_eq!(mnamed["event_type"], json!("patched"));
    assert_eq!(mnamed["body"]["event_type"], json!("patched"));
    assert!(mnamed["body"]["details"].get("reviewed").is_none());
    assert_eq!(mnamed["body"]["details"]["ip"], json!("127.0.0.1"));
    assert_eq!(mnamed["body"]["owner"]["team"], json!("security"));
    assert_eq!(mnamed["body"]["roles"], json!(["reader", "ops"]));

    let (st, deleted) = http_request(&addr, "DELETE", &entity_path, None);
    assert_eq!(st, 200, "{deleted}");
    assert_eq!(deleted["deleted"].as_bool(), Some(true));
    assert_eq!(http_request(&addr, "GET", &entity_path, None).0, 404);
}

#[test]
fn rql_document_update_body_replaces_full_body_by_id() {
    let rt = runtime();
    let entity = EntityUseCases::new(&rt);
    exec(&rt, "CREATE DOCUMENT issue1366_rql_replace");
    let created = entity
        .create_document(CreateDocumentInput {
            collection: "issue1366_rql_replace".into(),
            body: reddb::json::from_str(
                r#"{"event_type":"login","success":true,"roles":["admin","ops"],"details":{"ip":"10.0.0.5","agent":"cli"}}"#,
            )
            .expect("body JSON"),
            metadata: Vec::new(),
            node_links: Vec::new(),
            vector_links: Vec::new(),
        })
        .expect("create document");

    let replaced = exec(
        &rt,
        &format!(
            "UPDATE issue1366_rql_replace SET body = '{{\"event_type\":\"replaced\",\"details\":{{\"ip\":\"127.0.0.1\"}}}}' WHERE id = {}",
            created.id.raw()
        ),
    );
    assert_eq!(replaced.affected_rows, 1);

    let selected = exec(
        &rt,
        &format!(
            "SELECT body, event_type FROM issue1366_rql_replace WHERE id = {}",
            created.id.raw()
        ),
    );
    assert_eq!(selected.result.records.len(), 1);
    assert_eq!(
        text_field(&selected.result.records[0], "event_type"),
        "replaced"
    );
    let body = json_field(&selected.result.records[0], "body");
    assert_eq!(body["event_type"], json!("replaced"));
    assert_eq!(body["details"]["ip"], json!("127.0.0.1"));
    assert!(body.get("roles").is_none());
    assert_eq!(
        exec(
            &rt,
            "SELECT event_type FROM issue1366_rql_replace WHERE success = true"
        )
        .result
        .records
        .len(),
        0
    );
}

#[test]
fn http_put_document_replaces_full_body_by_id() {
    let (_db, _rt, addr) = spawn_persistent_http_server("documents-put-http");
    let payload = json!({
        "body": { "event_type": "login", "success": true, "roles": ["admin", "ops"], "details": { "ip": "10.0.0.5", "agent": "cli" } }
    });
    let (st, created) = http_request(
        &addr,
        "POST",
        "/collections/issue1366_http_replace/documents",
        Some(payload),
    );
    assert_eq!(st, 200, "{created}");
    let id = created["id"].as_u64().expect("id");
    let entity_path = format!("/collections/issue1366_http_replace/entities/{id}");

    let replacement =
        json!({ "body": { "event_type": "replaced", "details": { "ip": "127.0.0.1" } } });
    let (st, replaced) = http_request(&addr, "PUT", &entity_path, Some(replacement));
    assert_eq!(st, 200, "{replaced}");
    assert_eq!(
        replaced["entity"]["data"]["named"]["body"]["event_type"],
        json!("replaced")
    );
    assert!(replaced["entity"]["data"]["named"]["body"]
        .get("roles")
        .is_none());
    assert!(replaced["entity"]["data"]["named"].get("roles").is_none());

    let (st, fetched) = http_request(&addr, "GET", &entity_path, None);
    assert_eq!(st, 200, "{fetched}");
    assert_eq!(
        fetched["data"]["named"]["body"]["details"]["ip"],
        json!("127.0.0.1")
    );
    assert!(fetched["data"]["named"]["body"].get("success").is_none());

    let (st, scanned) = http_request(
        &addr,
        "GET",
        "/collections/issue1366_http_replace/scan?offset=0&limit=10",
        None,
    );
    assert_eq!(st, 200, "{scanned}");
    assert_eq!(scanned["total"].as_u64(), Some(1));
}

#[test]
fn runtime_document_patch_updates_nested_body_and_survives_reopen() {
    let path = PersistentDbPath::new("document_patch_runtime");
    let rt = path.open_runtime();
    let entity = EntityUseCases::new(&rt);
    exec(&rt, "CREATE DOCUMENT profiles");
    let created = entity
        .create_document(CreateDocumentInput {
            collection: "profiles".into(),
            body: reddb::json::from_str(
                r#"{"name":"Ada","contact":{"email":"ada@example.test","phone":"555-0100"},"settings":{"theme":"dark"}}"#,
            )
            .expect("body JSON"),
            metadata: Vec::new(),
            node_links: Vec::new(),
            vector_links: Vec::new(),
        })
        .expect("create document");

    let patched = entity
        .patch(PatchEntityInput {
            collection: "profiles".into(),
            id: created.id,
            payload: RedJsonValue::Object(Default::default()),
            operations: vec![
                patch_op(
                    PatchEntityOperationType::Set,
                    &["body", "contact", "verified"],
                    Some(RedJsonValue::Bool(true)),
                ),
                patch_op(
                    PatchEntityOperationType::Set,
                    &["body", "preferences", "notifications", "email"],
                    Some(RedJsonValue::String("weekly".into())),
                ),
                patch_op(
                    PatchEntityOperationType::Unset,
                    &["body", "contact", "phone"],
                    None,
                ),
                patch_op(
                    PatchEntityOperationType::Unset,
                    &["body", "contact", "missing"],
                    None,
                ),
            ],
        })
        .expect("patch document body");
    let patched_body = patched
        .entity
        .as_ref()
        .and_then(|e| match &e.data {
            reddb::storage::EntityData::Row(r) => r.named.as_ref(),
            _ => None,
        })
        .and_then(|n| n.get("body"))
        .and_then(|v| match v {
            Value::Json(b) => serde_json::from_slice::<JsonValue>(b).ok(),
            _ => None,
        })
        .expect("patched body");
    assert_eq!(patched_body["contact"]["verified"], json!(true));
    assert_eq!(
        patched_body["preferences"]["notifications"]["email"],
        json!("weekly")
    );
    assert!(patched_body["contact"].get("phone").is_none());

    let reopened = checkpoint_and_reopen(&path, rt);
    let after = reopened
        .execute(ExecuteQueryInput {
            query: "SELECT name, body FROM profiles WHERE name = 'Ada'".into(),
        })
        .expect("select patched");
    assert_eq!(after.result.records.len(), 1);
    let body = json_field(&after.result.records[0], "body");
    assert_eq!(body["contact"]["verified"], json!(true));
    assert_eq!(
        body["preferences"]["notifications"]["email"],
        json!("weekly")
    );
    assert!(body["contact"].get("phone").is_none());
}

#[test]
fn document_crud_conformance_persists_mutation_and_delete_across_reopen() {
    let path = PersistentDbPath::new("document_crud_conformance");
    let rt = path.open_runtime();
    exec(&rt, "CREATE DOCUMENT conformance_docs");
    exec(
        &rt,
        r#"INSERT INTO conformance_docs DOCUMENT VALUES ({"name":"alpha","score":10,"keep":"sibling","status":"draft"})"#,
    );

    let initial = exec(
        &rt,
        "SELECT name, score, keep, status FROM conformance_docs WHERE name = 'alpha'",
    );
    assert_eq!(initial.result.records.len(), 1);
    let r = &initial.result.records[0];
    assert_eq!(
        (
            text_field(r, "name"),
            number_field(r, "score"),
            text_field(r, "keep"),
            text_field(r, "status")
        ),
        ("alpha", 10.0, "sibling", "draft")
    );

    exec(
        &rt,
        "UPDATE conformance_docs SET score += 5 WHERE name = 'alpha'",
    );
    let pbody = json_field(
        &exec(
            &rt,
            "SELECT body FROM conformance_docs WHERE name = 'alpha'",
        )
        .result
        .records[0],
        "body",
    );
    assert_eq!(
        (&pbody["score"], &pbody["keep"], &pbody["status"]),
        (&json!(15), &json!("sibling"), &json!("draft"))
    );

    exec(&rt, "UPDATE conformance_docs SET name = 'beta', score = 99, keep = 'replacement', status = 'done' WHERE name = 'alpha'");
    let reopened = checkpoint_and_reopen(&path, rt);
    let after = exec(
        &reopened,
        "SELECT name, score, keep, status FROM conformance_docs WHERE name = 'beta'",
    );
    assert_eq!(after.result.records.len(), 1);
    let r = &after.result.records[0];
    assert_eq!(
        (
            text_field(r, "name"),
            number_field(r, "score"),
            text_field(r, "keep"),
            text_field(r, "status")
        ),
        ("beta", 99.0, "replacement", "done")
    );

    exec(
        &reopened,
        "DELETE FROM conformance_docs WHERE name = 'beta'",
    );
    let reopened = checkpoint_and_reopen(&path, reopened);
    let rem = exec(
        &reopened,
        "SELECT COUNT(*) AS remaining FROM conformance_docs WHERE name = 'beta'",
    );
    assert_eq!(number_field(&rem.result.records[0], "remaining"), 0.0);
}
