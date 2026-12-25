//! Events of a table `WITH EVENTS`, for writes inside `BEGIN … COMMIT`.

use super::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::json::Value as JsonValue;
use crate::replication::cdc::ChangeOperation;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn run(rt: &RedDBRuntime, connection: u64, sql: &str) -> crate::runtime::RuntimeQueryResult {
    set_current_connection_id(connection);
    let result = rt.execute_query(sql);
    clear_current_connection_id();
    result.unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// What another connection finds in the queue: the kind of each event and the
/// `id` of its row.
fn events(rt: &RedDBRuntime) -> Vec<String> {
    let found = run(rt, 2, "QUEUE PEEK q 100").result.records;
    found
        .iter()
        .map(|record| {
            let Some(Value::Json(bytes)) = record.get("payload") else {
                panic!("payload: {:?}", record.get("payload"))
            };
            let event: JsonValue = crate::json::from_slice(bytes).expect("payload");
            let op = event.get("op").and_then(JsonValue::as_str).expect("op");
            let id = ["after", "before"].into_iter().find_map(|side| {
                let row = event.get(side)?;
                let id = row.get("id").or_else(|| row.get("body")?.get("id"))?;
                id.as_u64()
            });
            match id {
                Some(id) => format!("{op} {id}"),
                None => op.to_string(),
            }
        })
        .collect()
}

fn change_log(rt: &RedDBRuntime, since: u64) -> Vec<ChangeOperation> {
    rt.cdc_poll(since, 1_000)
        .into_iter()
        .filter(|change| change.collection == "t")
        .map(|change| change.operation)
        .collect()
}

/// `t` with the rows 1, 2 and 3, `other` with row 1, and an empty queue `q`.
fn table(documents: bool, options: RedDBOptions) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(options).expect("runtime");
    run(&rt, 2, "CREATE TABLE other (id INT)");
    run(&rt, 2, "INSERT INTO other (id) VALUES (1)");
    if documents {
        run(&rt, 2, "CREATE DOCUMENT t");
        for id in 1..=3 {
            run(&rt, 2, &insert(true, id));
        }
        run(&rt, 2, "ALTER TABLE t ENABLE EVENTS TO q");
    } else {
        run(
            &rt,
            2,
            "CREATE TABLE t (id INT, name TEXT) WITH EVENTS TO q",
        );
        run(
            &rt,
            2,
            "INSERT INTO t (id, name) VALUES (1, 'a'), (2, 'a'), (3, 'a') SUPPRESS EVENTS",
        );
    }
    rt
}

fn insert(documents: bool, id: u64) -> String {
    if documents {
        format!(r#"INSERT INTO t DOCUMENT VALUES ({{"id":{id},"name":"a"}})"#)
    } else {
        format!("INSERT INTO t (id, name) VALUES ({id}, 'a')")
    }
}

#[test]
fn a_delete_in_a_transaction_sends_its_events_with_the_commit() {
    for documents in [false, true] {
        let new = insert(documents, 9);
        let cases: Vec<(Vec<&str>, Vec<&str>, usize)> = vec![
            (vec!["DELETE FROM t WHERE id = 1"], vec!["delete 1"], 1),
            (
                vec!["DELETE FROM t"],
                vec!["delete 1", "delete 2", "delete 3"],
                3,
            ),
            (
                vec![
                    "UPDATE t SET name = 'b' WHERE id = 2",
                    "DELETE FROM t WHERE id = 2",
                ],
                vec!["update 2", "delete 2"],
                1,
            ),
            (
                vec![&new, "DELETE FROM t WHERE id = 9"],
                vec!["insert 9", "delete 9"],
                1,
            ),
            (
                vec![
                    "SAVEPOINT s",
                    "DELETE FROM t WHERE id = 1",
                    "ROLLBACK TO SAVEPOINT s",
                    "DELETE FROM t WHERE id = 3",
                ],
                vec!["delete 3"],
                1,
            ),
            (
                vec![
                    "SAVEPOINT s",
                    "DELETE FROM t WHERE id = 1",
                    "RELEASE SAVEPOINT s",
                ],
                vec!["delete 1"],
                1,
            ),
            (
                vec!["DELETE FROM t USING other o WHERE t.id = o.id"],
                vec!["delete 1"],
                1,
            ),
            (
                vec!["DELETE FROM t WHERE id = 2 RETURNING id"],
                vec!["delete 2"],
                1,
            ),
            (
                vec!["DELETE FROM t WHERE id = 1 SUPPRESS EVENTS"],
                vec![],
                1,
            ),
        ];
        for (statements, expected, deleted) in cases {
            for end in ["COMMIT", "ROLLBACK"] {
                let state = format!("documents={documents} {statements:?} {end}");
                let rt = table(documents, RedDBOptions::in_memory());
                let since = rt.cdc_current_lsn();
                run(&rt, 1, "BEGIN");
                for sql in &statements {
                    run(&rt, 1, sql);
                }
                assert!(events(&rt).is_empty(), "before the end: {state}");
                run(&rt, 1, end);
                let (expected, deleted) = if end == "COMMIT" {
                    (expected.clone(), deleted)
                } else {
                    (Vec::new(), 0)
                };
                let mut sent = events(&rt);
                if statements[0] == "DELETE FROM t" {
                    sent.sort();
                }
                assert_eq!(sent, expected, "{state}");
                let logged = change_log(&rt, since);
                let deletes = |change: &&ChangeOperation| **change == ChangeOperation::Delete;
                assert_eq!(logged.iter().filter(deletes).count(), deleted, "{state}");
            }
        }
    }
}

/// The event is stored with the row, not only in memory.
#[test]
fn an_event_of_a_delete_in_a_transaction_survives_a_restart() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("events.rdb");
    let rt = table(false, RedDBOptions::persistent(&path));
    run(&rt, 1, "BEGIN");
    run(&rt, 1, "DELETE FROM t WHERE id = 1");
    run(&rt, 1, "COMMIT");
    drop(rt);
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
    assert_eq!(events(&rt), ["delete 1"]);
    let left = run(&rt, 2, "SELECT id FROM t").result.records.len();
    assert_eq!(left, 2);
}
