//! Events of a table `WITH EVENTS`, for one row changed or deleted by its ID,
//! as the HTTP and gRPC calls do.

use crate::application::entity::{DeleteEntityInput, PatchEntityInput};
use crate::application::ports::RuntimeEntityPort;
use crate::json::Value as JsonValue;
use crate::replication::cdc::ChangeOperation;
use crate::storage::EntityId;
use crate::RedDBRuntime;
use reddb_types::Value;

fn run(rt: &RedDBRuntime, sql: &str) -> crate::runtime::RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn row_id(rt: &RedDBRuntime, id: u64) -> EntityId {
    let found = run(rt, &format!("SELECT rid FROM t WHERE id = {id}")).result;
    let rid = found.records[0].get("rid").expect("rid").display_string();
    EntityId::new(rid.parse().expect("number"))
}

fn patch(rt: &RedDBRuntime, id: EntityId, payload: JsonValue) {
    rt.patch_entity(PatchEntityInput {
        collection: "t".into(),
        id,
        payload,
        operations: Vec::new(),
    })
    .expect("patch");
}

fn delete(rt: &RedDBRuntime, id: EntityId) -> bool {
    let collection = "t".into();
    rt.delete_entity(DeleteEntityInput { collection, id })
        .expect("delete")
        .deleted
}

fn events(rt: &RedDBRuntime) -> Vec<JsonValue> {
    let found = run(rt, "QUEUE PEEK q 100").result.records;
    found
        .iter()
        .map(|record| match record.get("payload") {
            Some(Value::Json(bytes)) => crate::json::from_slice(bytes).expect("payload"),
            other => panic!("payload: {other:?}"),
        })
        .collect()
}

fn field<'a>(event: &'a JsonValue, side: &str, name: &str) -> Option<&'a JsonValue> {
    let row = event.get(side)?;
    row.get(name).or_else(|| row.get("body")?.get(name))
}

/// `t` with the rows 1 and 2, and an empty queue `q`.
fn table(definition: &[&str], events: &str) -> RedDBRuntime {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    run(&rt, "CREATE QUEUE q");
    for sql in definition {
        run(&rt, sql);
    }
    for id in [1, 2] {
        if definition[0].contains("DOCUMENT") {
            let row = format!(r#"{{"id":{id},"name":"a"}}"#);
            run(&rt, &format!("INSERT INTO t DOCUMENT VALUES ({row})"));
        } else {
            run(&rt, &format!("INSERT INTO t (id, name) VALUES ({id}, 'a')"));
        }
    }
    run(&rt, &format!("ALTER TABLE t ENABLE EVENTS {events} TO q"));
    rt
}

const PLAIN: &[&str] = &["CREATE TABLE t (id INT, name TEXT)"];

#[test]
fn a_change_by_id_sends_its_event() {
    let kinds: [&[&str]; 4] = [
        PLAIN,
        &["CREATE TABLE t (id INT UNIQUE, name TEXT)"],
        &[
            "CREATE TABLE t (id INT, name TEXT)",
            "ALTER TABLE t SET VERSIONED = true",
        ],
        &["CREATE DOCUMENT t"],
    ];
    for definition in kinds {
        let rt = table(definition, "");
        let row = row_id(&rt, 1);
        let since = rt.cdc_current_lsn();
        patch(
            &rt,
            row,
            crate::json!({"fields": crate::json!({"name": "b"})}),
        );
        assert!(delete(&rt, row), "{definition:?}");
        assert!(!delete(&rt, row), "{definition:?}");

        let sent = events(&rt);
        let ops: Vec<_> = sent
            .iter()
            .map(|event| event.get("op").and_then(JsonValue::as_str).expect("op"))
            .collect();
        assert_eq!(ops, ["update", "delete"], "{definition:?}: {sent:?}");
        for (event, side, value) in [(0, "after", "b"), (1, "before", "b")] {
            let name = field(&sent[event], side, "name").and_then(JsonValue::as_str);
            assert_eq!(name, Some(value), "{definition:?}: {sent:?}");
        }
        let id = field(&sent[1], "before", "id").and_then(JsonValue::as_u64);
        assert_eq!(id, Some(1), "{definition:?}: {sent:?}");

        let logged: Vec<_> = rt
            .cdc_poll(since, 100)
            .into_iter()
            .filter(|change| change.collection == "t")
            .map(|change| change.operation)
            .collect();
        assert_eq!(
            logged,
            [ChangeOperation::Update, ChangeOperation::Delete],
            "{definition:?}"
        );
        assert_eq!(run(&rt, "SELECT id FROM t").result.records.len(), 1);
    }
}

#[test]
fn a_change_by_id_follows_the_definition_of_the_events() {
    for (definition, expected) in [
        ("(INSERT)", vec![]),
        ("(UPDATE)", vec!["update"]),
        ("(DELETE)", vec!["delete"]),
        ("WHERE name = 'c'", vec![]),
    ] {
        let rt = table(PLAIN, definition);
        let row = row_id(&rt, 2);
        patch(
            &rt,
            row,
            crate::json!({"fields": crate::json!({"name": "b"})}),
        );
        // Changes no column.
        patch(&rt, row, JsonValue::Object(Default::default()));
        assert!(delete(&rt, row));
        let sent = events(&rt);
        let ops: Vec<_> = sent
            .iter()
            .map(|event| event.get("op").and_then(JsonValue::as_str).expect("op"))
            .collect();
        assert_eq!(ops, expected, "{definition}");
    }
}
