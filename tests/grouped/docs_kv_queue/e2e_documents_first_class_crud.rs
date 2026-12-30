use crate::runtime_ext::RuntimeTestExt;
use crate::runtime_ext::{http_request, rt as runtime};
#[path = "../../support/mod.rs"]
mod support;

use std::net::TcpListener;

use reddb::application::{
    CreateDocumentInput, PatchEntityInput, PatchEntityOperation, PatchEntityOperationType,
};
use reddb::json::Value as RedJsonValue;
use reddb::server::RedDBServer;
use reddb::EntityUseCases;
use reddb_types::Value;
use serde_json::{json, Value as JsonValue};
use support::{checkpoint_and_reopen, PersistentDbPath};

fn text_field<'a>(row: &'a reddb::storage::query::UnifiedRecord, field: &str) -> &'a str {
    match row.get(field) {
        Some(Value::Text(value)) => value.as_ref(),
        other => panic!("{field} {other:?} {row:?}"),
    }
}

fn number_field(row: &reddb::storage::query::UnifiedRecord, field: &str) -> f64 {
    match row.get(field) {
        Some(Value::Integer(value)) => *value as f64,
        Some(Value::Float(value)) => *value,
        other => panic!("{field} {other:?} {row:?}"),
    }
}

fn json_field(row: &reddb::storage::query::UnifiedRecord, field: &str) -> JsonValue {
    match row.get(field) {
        Some(Value::Json(value)) => {
            serde_json::from_slice(value).unwrap_or_else(|err| panic!("{field} {err}"))
        }
        other => panic!("{field} {other:?} {row:?}"),
    }
}

fn spawn_http_server() -> (support::TempDbFile, String) {
    let (db, rt) = support::persistent_runtime("documents-crud-http");
    let server = RedDBServer::new(rt);
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().expect("");
    server.serve_in_background_on(listener);
    (db, addr.to_string())
}

#[test]
fn create_document_insert_returning_select_and_reopen() {
    let path = PersistentDbPath::new("documents_first_class");
    let rt = path.open_runtime();

    rt.exec("CREATE DOCUMENT events");
    let catalog = rt.exec("SELECT name, model FROM red.collections WHERE name = 'events'");
    assert_eq!(catalog.result.records.len(), 1);
    assert_eq!(text_field(&catalog.result.records[0], "model"), "document");

    let inserted = rt
        .exec(
            r#"INSERT INTO events DOCUMENT VALUES ({"event_type":"login","success":true,"attempts":2,"details":{"ip":"10.0.0.5","agent":"cli"},"roles":["admin","ops"]}) RETURNING *"#,
        );
    assert_eq!(inserted.affected_rows, 1);
    assert_eq!(inserted.result.records.len(), 1);
    assert!(inserted.result.records[0].get("rid").is_some());
    assert_eq!(
        text_field(&inserted.result.records[0], "event_type"),
        "login"
    );
    assert_eq!(number_field(&inserted.result.records[0], "attempts"), 2.0);

    let selected =
        rt.exec("SELECT event_type, attempts, body FROM events WHERE event_type = 'login'");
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
    let after =
        reopened.exec("SELECT event_type, attempts, body FROM events WHERE event_type = 'login'");
    assert_eq!(after.result.records.len(), 1);
    assert_eq!(text_field(&after.result.records[0], "event_type"), "login");
    assert_eq!(number_field(&after.result.records[0], "attempts"), 2.0);
}

#[test]
fn http_document_insert_get_scan_and_delete() {
    let (_db, addr) = spawn_http_server();

    let payload = json!({
        "body": {
            "event_type": "logout",
            "success": false,
            "details": { "ip": "10.0.0.6", "agent": "browser" },
            "roles": ["reader", "ops"]
        }
    });
    let (status, created) = http_request(
        &addr,
        "POST",
        "/collections/events/documents",
        Some(payload),
    );
    assert_eq!(status, 200);
    assert_eq!(created["ok"].as_bool(), Some(true));
    let id = created["id"].as_u64().expect("");

    let (status, fetched) = http_request(
        &addr,
        "GET",
        &format!("/collections/events/entities/{id}"),
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(fetched["data"]["named"]["event_type"], json!("logout"));
    assert_eq!(
        fetched["data"]["named"]["body"]["details"]["ip"],
        json!("10.0.0.6")
    );

    let (status, scanned) = http_request(
        &addr,
        "GET",
        "/collections/events/scan?offset=0&limit=10",
        None,
    );
    assert_eq!(status, 200);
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
    let (status, patched) = http_request(
        &addr,
        "PATCH",
        &format!("/collections/events/entities/{id}"),
        Some(patch),
    );
    assert_eq!(status, 200);
    assert_eq!(
        patched["entity"]["data"]["named"]["body"]["details"]["reviewed"],
        json!(true)
    );
    assert_eq!(
        patched["entity"]["data"]["named"]["body"]["preferences"]["notifications"]["email"],
        json!("weekly")
    );
    assert!(patched["entity"]["data"]["named"]["body"]["details"]
        .get("agent")
        .is_none());

    let array_patch = json!({
        "operations": [
            { "op": "set", "path": "/body/roles/0", "value": "owner" }
        ]
    });
    let (status, array_error) = http_request(
        &addr,
        "PATCH",
        &format!("/collections/events/entities/{id}"),
        Some(array_patch),
    );
    assert_eq!(status, 400);
    assert!(array_error["error"]
        .as_str()
        .is_some_and(|message| message.contains("array positional document patch paths")));

    let merge_patch = json!({
        "event_type": "patched",
        "details": { "ip": "127.0.0.1", "reviewed": null },
        "owner": { "team": "security" }
    });
    let (status, merged) = http_request(
        &addr,
        "PATCH",
        &format!("/collections/events/entities/{id}"),
        Some(merge_patch),
    );
    assert_eq!(status, 200);
    assert_eq!(
        merged["entity"]["data"]["named"]["body"]["event_type"],
        json!("patched")
    );
    assert!(merged["entity"]["data"]["named"]["body"]["details"]
        .get("reviewed")
        .is_none());
    assert_eq!(
        merged["entity"]["data"]["named"]["body"]["details"]["ip"],
        json!("127.0.0.1")
    );
    assert_eq!(
        merged["entity"]["data"]["named"]["body"]["owner"]["team"],
        json!("security")
    );
    assert_eq!(
        merged["entity"]["data"]["named"]["body"]["roles"],
        json!(["reader", "ops"])
    );
    assert_eq!(
        merged["entity"]["data"]["named"]["event_type"],
        json!("patched")
    );

    let (status, deleted) = http_request(
        &addr,
        "DELETE",
        &format!("/collections/events/entities/{id}"),
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(deleted["deleted"].as_bool(), Some(true));

    let (status, after_delete) = http_request(
        &addr,
        "GET",
        &format!("/collections/events/entities/{id}"),
        None,
    );
    assert_eq!(status, 404);
}

#[test]
fn rql_document_update_body_replaces_full_body_by_id() {
    let rt = runtime();
    let entity = EntityUseCases::new(&rt);

    rt.exec("CREATE DOCUMENT issue1366_rql_replace");
    let created = entity
        .create_document(CreateDocumentInput {
            collection: "issue1366_rql_replace".into(),
            body: reddb::json::from_str(
                r#"{
                    "event_type": "login",
                    "success": true,
                    "roles": ["admin", "ops"],
                    "details": { "ip": "10.0.0.5", "agent": "cli" }
                }"#,
            )
            .expect(""),
            metadata: Vec::new(),
            node_links: Vec::new(),
            vector_links: Vec::new(),
        })
        .expect("");

    let replaced = rt.exec(&format!(
        "UPDATE issue1366_rql_replace \
             SET body = '{{\"event_type\":\"replaced\",\"details\":{{\"ip\":\"127.0.0.1\"}}}}' \
             WHERE id = {}",
        created.id.raw()
    ));
    assert_eq!(replaced.affected_rows, 1);

    let selected = rt.exec(&format!(
        "SELECT body, event_type FROM issue1366_rql_replace WHERE id = {}",
        created.id.raw()
    ));
    assert_eq!(selected.result.records.len(), 1);
    assert_eq!(
        text_field(&selected.result.records[0], "event_type"),
        "replaced"
    );
    let body = json_field(&selected.result.records[0], "body");
    assert_eq!(body["event_type"], json!("replaced"));
    assert_eq!(body["details"]["ip"], json!("127.0.0.1"));
    assert!(body.get("roles").is_none());
    let stale_match = rt.exec("SELECT event_type FROM issue1366_rql_replace WHERE success = true");
    assert_eq!(stale_match.result.records.len(), 0);
}

#[test]
fn http_put_document_replaces_full_body_by_id() {
    let (_db, addr) = spawn_http_server();

    let payload = json!({
        "body": {
            "event_type": "login",
            "success": true,
            "roles": ["admin", "ops"],
            "details": { "ip": "10.0.0.5", "agent": "cli" }
        }
    });
    let (status, created) = http_request(
        &addr,
        "POST",
        "/collections/issue1366_http_replace/documents",
        Some(payload),
    );
    assert_eq!(status, 200);
    let id = created["id"].as_u64().expect("");

    let replacement = json!({
        "body": {
            "event_type": "replaced",
            "details": { "ip": "127.0.0.1" }
        }
    });
    let (status, replaced) = http_request(
        &addr,
        "PUT",
        &format!("/collections/issue1366_http_replace/entities/{id}"),
        Some(replacement),
    );
    assert_eq!(status, 200);
    assert_eq!(
        replaced["entity"]["data"]["named"]["body"]["event_type"],
        json!("replaced")
    );
    assert!(replaced["entity"]["data"]["named"]["body"]
        .get("roles")
        .is_none());
    assert!(replaced["entity"]["data"]["named"].get("roles").is_none());

    let (status, fetched) = http_request(
        &addr,
        "GET",
        &format!("/collections/issue1366_http_replace/entities/{id}"),
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(
        fetched["data"]["named"]["body"]["details"]["ip"],
        json!("127.0.0.1")
    );
    assert!(fetched["data"]["named"]["body"].get("success").is_none());

    let (status, scanned) = http_request(
        &addr,
        "GET",
        "/collections/issue1366_http_replace/scan?offset=0&limit=10",
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(scanned["total"].as_u64(), Some(1));
}

#[test]
fn runtime_document_patch_updates_nested_body_and_survives_reopen() {
    let path = PersistentDbPath::new("document_patch_runtime");
    let rt = path.open_runtime();
    let entity = EntityUseCases::new(&rt);

    rt.exec("CREATE DOCUMENT profiles");
    let created = entity
        .create_document(CreateDocumentInput {
            collection: "profiles".into(),
            body: reddb::json::from_str(
                r#"{
                    "name": "Ada",
                    "contact": { "email": "ada@example.test", "phone": "555-0100" },
                    "settings": { "theme": "dark" }
                }"#,
            )
            .expect(""),
            metadata: Vec::new(),
            node_links: Vec::new(),
            vector_links: Vec::new(),
        })
        .expect("");

    let patched = entity
        .patch(PatchEntityInput {
            collection: "profiles".into(),
            id: created.id,
            payload: RedJsonValue::Object(Default::default()),
            operations: vec![
                PatchEntityOperation {
                    op: PatchEntityOperationType::Set,
                    path: vec!["body".into(), "contact".into(), "verified".into()],
                    value: Some(RedJsonValue::Bool(true)),
                },
                PatchEntityOperation {
                    op: PatchEntityOperationType::Set,
                    path: vec![
                        "body".into(),
                        "preferences".into(),
                        "notifications".into(),
                        "email".into(),
                    ],
                    value: Some(RedJsonValue::String("weekly".into())),
                },
                PatchEntityOperation {
                    op: PatchEntityOperationType::Unset,
                    path: vec!["body".into(), "contact".into(), "phone".into()],
                    value: None,
                },
                PatchEntityOperation {
                    op: PatchEntityOperationType::Unset,
                    path: vec!["body".into(), "contact".into(), "missing".into()],
                    value: None,
                },
            ],
        })
        .expect("");
    let patched_body = patched
        .entity
        .as_ref()
        .and_then(|entity| match &entity.data {
            reddb::storage::EntityData::Row(row) => row.named.as_ref(),
            _ => None,
        })
        .and_then(|named| named.get("body"))
        .and_then(|value| match value {
            Value::Json(bytes) => serde_json::from_slice::<JsonValue>(bytes).ok(),
            _ => None,
        })
        .expect("");
    assert_eq!(patched_body["contact"]["verified"], json!(true));
    assert_eq!(
        patched_body["preferences"]["notifications"]["email"],
        json!("weekly")
    );
    assert!(patched_body["contact"].get("phone").is_none());

    let reopened = checkpoint_and_reopen(&path, rt);
    let query = &reopened;
    let after = query.exec("SELECT name, body FROM profiles WHERE name = 'Ada'");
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

    rt.exec("CREATE DOCUMENT conformance_docs");
    rt.exec(
        r#"INSERT INTO conformance_docs DOCUMENT
           VALUES ({"name":"alpha","score":10,"keep":"sibling","status":"draft"})"#,
    );

    let initial =
        rt.exec("SELECT name, score, keep, status FROM conformance_docs WHERE name = 'alpha'");
    assert_eq!(initial.result.records.len(), 1);
    assert_eq!(text_field(&initial.result.records[0], "name"), "alpha");
    assert_eq!(number_field(&initial.result.records[0], "score"), 10.0);
    assert_eq!(text_field(&initial.result.records[0], "keep"), "sibling");
    assert_eq!(text_field(&initial.result.records[0], "status"), "draft");

    rt.exec("UPDATE conformance_docs SET score += 5 WHERE name = 'alpha'");
    let partial = rt.exec("SELECT body FROM conformance_docs WHERE name = 'alpha'");
    let partial_body = json_field(&partial.result.records[0], "body");
    assert_eq!(partial_body["score"], json!(15));
    assert_eq!(partial_body["keep"], json!("sibling"));
    assert_eq!(partial_body["status"], json!("draft"));

    rt.exec(
        "UPDATE conformance_docs \
         SET name = 'beta', score = 99, keep = 'replacement', status = 'done' \
         WHERE name = 'alpha'",
    );

    let reopened = checkpoint_and_reopen(&path, rt);
    let after_reopen =
        reopened.exec("SELECT name, score, keep, status FROM conformance_docs WHERE name = 'beta'");
    assert_eq!(after_reopen.result.records.len(), 1);
    assert_eq!(text_field(&after_reopen.result.records[0], "name"), "beta");
    assert_eq!(number_field(&after_reopen.result.records[0], "score"), 99.0);
    assert_eq!(
        text_field(&after_reopen.result.records[0], "keep"),
        "replacement"
    );
    assert_eq!(
        text_field(&after_reopen.result.records[0], "status"),
        "done"
    );

    reopened.exec("DELETE FROM conformance_docs WHERE name = 'beta'");
    let reopened = checkpoint_and_reopen(&path, reopened);
    let after_delete =
        reopened.exec("SELECT COUNT(*) AS remaining FROM conformance_docs WHERE name = 'beta'");
    assert_eq!(
        number_field(&after_delete.result.records[0], "remaining"),
        0.0
    );
}
