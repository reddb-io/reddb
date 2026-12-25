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
/// `id` of its row. The event of an update of a table has only the changed
/// columns.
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
            if op == "update" {
                return op.to_string();
            }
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
        let mut cases: Vec<(Vec<&str>, Vec<&str>, usize)> = vec![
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
                vec!["update", "delete 2"],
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
        if !documents {
            // The server refuses `t.id` here for documents, in and out of a
            // transaction.
            cases.push((
                vec!["DELETE FROM t USING other o WHERE t.id = o.id"],
                vec!["delete 1"],
                1,
            ));
        }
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

/// A consumer uses `event_id` to notice an event it has already handled.
#[test]
fn two_rows_with_the_same_id_have_two_events() {
    let rt = table(false, RedDBOptions::in_memory());
    run(
        &rt,
        2,
        "INSERT INTO t (id, name) VALUES (1, 'b') SUPPRESS EVENTS",
    );
    run(&rt, 1, "BEGIN");
    run(&rt, 1, "DELETE FROM t WHERE id = 1");
    run(&rt, 1, "COMMIT");
    assert_eq!(events(&rt), ["delete 1", "delete 1"]);
    let found = run(&rt, 2, "QUEUE PEEK q 100").result.records;
    let ids: std::collections::HashSet<String> = found
        .iter()
        .map(|record| {
            let Some(Value::Json(bytes)) = record.get("payload") else {
                panic!("payload: {:?}", record.get("payload"))
            };
            let event: JsonValue = crate::json::from_slice(bytes).expect("payload");
            let id = event.get("event_id").and_then(JsonValue::as_str);
            id.expect("event_id").to_string()
        })
        .collect();
    assert_eq!(ids.len(), 2);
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

#[test]
fn a_replica_gets_the_delete_and_its_event() {
    let directory = tempfile::tempdir().expect("directory");
    let open = |name: &str| RedDBOptions::persistent(directory.path().join(name));
    let primary =
        open("primary.rdb").with_replication(crate::replication::ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(primary).expect("primary");
    let replica = RedDBRuntime::with_options(open("replica.rdb")).expect("replica");
    for rt in [&primary, &replica] {
        run(rt, 2, "CREATE QUEUE q");
        run(rt, 2, "CREATE TABLE t (id INT, name TEXT) WITH EVENTS TO q");
    }
    run(
        &primary,
        2,
        "INSERT INTO t (id, name) VALUES (1, 'a'), (2, 'a') SUPPRESS EVENTS",
    );
    for (delete, end) in [(1, "ROLLBACK"), (2, "COMMIT")] {
        run(&primary, 1, "BEGIN");
        run(&primary, 1, &format!("DELETE FROM t WHERE id = {delete}"));
        run(&primary, 1, end);
    }
    let replication = primary.primary_replication().expect("primary");
    replication.sync_durable_projections().expect("files");
    let plan = primary.primary_replica_file_plan().expect("file plan");
    let records = reddb_file::PrimaryReplicaWalSegment::read_from_path(plan.wal_segment_path(1))
        .expect("logical log")
        .records;
    let applier = crate::replication::logical::LogicalChangeApplier::new(0);
    for record in records {
        let change =
            crate::replication::cdc::ChangeRecord::decode(&record.payload).expect("record");
        applier
            .apply(
                replica.db().as_ref(),
                &change,
                crate::replication::logical::ApplyMode::Replica,
            )
            .expect("apply");
    }
    for rt in [&primary, &replica] {
        let left = run(rt, 2, "SELECT id FROM t").result.records;
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].get("id"), Some(&Value::Integer(1)));
        assert_eq!(events(rt), ["delete 2"]);
    }
}
