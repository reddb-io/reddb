//! `WITH EVENTS ... WHERE` follows the rules of `WHERE`, and an inserted
//! document sends an event like a row does.

use reddb_server::serde_json::{self, Value as Json};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime")
}

fn run(db: &RedDBRuntime, sql: &str) -> reddb_server::runtime::RuntimeQueryResult {
    db.execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// The waiting events, oldest first. Reading them empties the queue.
fn events(db: &RedDBRuntime, queue: &str) -> Vec<Json> {
    let messages = run(db, &format!("QUEUE PEEK {queue} 100"));
    let events = messages
        .result
        .records
        .iter()
        .map(|message| match message.get("payload") {
            Some(Value::Json(bytes)) => serde_json::from_slice(bytes).expect("event"),
            other => panic!("{other:?}"),
        })
        .collect();
    run(db, &format!("QUEUE PURGE {queue}"));
    events
}

fn numbers(events: &[Json], side: &str) -> Vec<i64> {
    let mut numbers: Vec<_> = events
        .iter()
        .map(|event| {
            let row = event.get(side).expect(side);
            row.get("no").and_then(Json::as_i64).expect("no")
        })
        .collect();
    numbers.sort_unstable();
    numbers
}

#[test]
fn an_event_filter_finds_the_rows_that_where_finds() {
    for condition in [
        "note = 'xa'",
        "note LIKE 'x%'",
        "NOT (note LIKE 'x%')",
        "note ILIKE 'X%'",
        "NOT (note ILIKE 'x%')",
        "note NOT ILIKE 'x%'",
        "LOWER(note) = 'xa'",
        "LOWER(note) NOT LIKE 'x%'",
        "flag",
        "NOT flag",
        "note IN ('xa', 'c')",
        "note NOT IN ('xa', 'c')",
        "no BETWEEN 2 AND 3",
        "NOT (no BETWEEN 2 AND 3)",
        "note STARTS WITH 'x'",
        "note IS NULL",
        "note = 'it''s'",
        "price > 9.5",
        "price = 10",
        "day >= '2026-02-01'",
        "no + 1 = 3",
        "no = other",
        "\"Key\" = 'k'",
        "(note = 'xa' OR no = 2) AND price > 1",
    ] {
        let db = runtime();
        run(
            &db,
            &format!("CREATE TABLE t (no INT, other INT, note TEXT, flag BOOLEAN, price DECIMAL(10, 2), day DATE, \"Key\" TEXT) WITH EVENTS TO q WHERE {condition}"),
        );
        for row in [
            "(1, 1, 'xa', true, 10.00, '2026-01-01', 'k')",
            "(2, 3, 'b', false, 9.00, '2026-02-01', 'K')",
            "(3, 3, 'c', true, 2.50, '2026-10-01', 'k')",
            "(4, 0, 'it''s', false, 100.00, '2025-12-31', 'x')",
            "(5, NULL, NULL, NULL, NULL, NULL, NULL)",
        ] {
            run(
                &db,
                &format!("INSERT INTO t (no, other, note, flag, price, day, \"Key\") VALUES {row}"),
            );
        }
        let mut expected: Vec<_> = run(&db, &format!("SELECT no FROM t WHERE {condition}"))
            .result
            .records
            .iter()
            .map(|row| match row.get("no") {
                Some(Value::Integer(no)) => *no,
                other => panic!("{other:?}"),
            })
            .collect();
        expected.sort_unstable();
        assert!(!expected.is_empty() && expected.len() < 5, "{condition}");
        assert_eq!(
            numbers(&events(&db, "q"), "after"),
            expected,
            "{condition}: insert"
        );

        let sent = run(&db, "EVENTS BACKFILL t TO q").affected_rows as usize;
        assert_eq!(sent, expected.len(), "{condition}: backfill");
        assert_eq!(
            numbers(&events(&db, "q"), "after"),
            expected,
            "{condition}: backfill"
        );

        run(&db, "DELETE FROM t WHERE no > 0");
        assert_eq!(
            numbers(&events(&db, "q"), "before"),
            expected,
            "{condition}: delete"
        );
    }
}

#[test]
fn the_clauses_of_a_subscription_may_come_in_any_order() {
    let db = runtime();
    run(
        &db,
        "CREATE TABLE t (no INT, note TEXT) WITH EVENTS WHERE note IN ('a', 'b') REDACT (note) TO q",
    );
    run(&db, "INSERT INTO t (no, note) VALUES (1, 'a'), (2, 'c')");
    let events = events(&db, "q");
    assert_eq!(numbers(&events, "after"), [1]);
    let after = events[0].get("after").expect("after");
    assert_eq!(after.get("note").and_then(Json::as_str), Some("[REDACTED]"));
}

#[test]
fn a_filter_that_cannot_be_tested_is_refused() {
    let db = runtime();
    run(&db, "CREATE TABLE other (no INT)");
    run(&db, "CREATE TABLE t (no INT)");
    for condition in ["no IN (SELECT no FROM other)", "no = $1", "no ="] {
        for sql in [
            format!("CREATE TABLE u (no INT) WITH EVENTS TO q WHERE {condition}"),
            format!("ALTER TABLE t ENABLE EVENTS TO q WHERE {condition}"),
            format!("ALTER TABLE t ADD SUBSCRIPTION s TO q WHERE {condition}"),
        ] {
            assert!(db.execute_query(&sql).is_err(), "{sql}");
        }
    }
    run(&db, "INSERT INTO t (no) VALUES (1)");
    assert!(run(&db, "SELECT * FROM red.subscriptions")
        .result
        .records
        .is_empty());
}

/// Without the column, the condition would let every row pass.
#[test]
fn a_column_in_the_condition_is_not_dropped() {
    let directory = tempfile::tempdir().expect("directory");
    let open = || {
        let options = RedDBOptions::persistent(directory.path().join("data.rdb"));
        RedDBRuntime::with_options(options).expect("runtime")
    };
    const DROP: &str = "ALTER TABLE t DROP COLUMN old";
    let refused = |db: &RedDBRuntime, when: &str| {
        let error = db.execute_query(DROP).expect_err(when).to_string();
        let text = "column 'old' of 't' is used by the condition of the events to 'q'";
        assert!(error.contains(text), "{when}: {error}");
        run(db, "UPDATE t SET note = 'b' WHERE no = 1");
        assert!(events(db, "q").is_empty(), "{when}");
    };
    let db = open();
    run(
        &db,
        "CREATE TABLE t (no INT, old INT, more INT, note TEXT) WITH EVENTS TO q WHERE NOT (old = 1) AND note <> 'old'",
    );
    refused(&db, "without a row");
    run(
        &db,
        "INSERT INTO t (no, old, more, note) VALUES (1, 1, 1, 'a')",
    );
    refused(&db, "with a row");
    drop(db);
    let db = open();
    refused(&db, "after a restart");
    // Nobody names this one.
    run(&db, "ALTER TABLE t DROP COLUMN more");
    run(&db, "ALTER TABLE t DISABLE EVENTS");
    run(&db, DROP);
    // Those about the table itself.
    events(&db, "q");
    run(&db, "UPDATE t SET note = 'c' WHERE no = 1");
    assert!(events(&db, "q").is_empty());
}

#[test]
fn an_inserted_document_sends_an_event() {
    // `WHERE` reads a body stored as text by its path only.
    for (binary, city) in [(true, "city"), (false, "body.city")] {
        let db = runtime();
        run(
            &db,
            &format!("SET CONFIG storage.binary_document_body = {binary}"),
        );
        run(&db, "CREATE DOCUMENT people");
        run(
            &db,
            &format!("ALTER TABLE people ENABLE EVENTS TO q REDACT (mail) WHERE {city} = 'Rome'"),
        );
        run(
            &db,
            r#"INSERT INTO people DOCUMENT VALUES ({"no": 1, "city": "Rome", "mail": "a@example.com"}), ({"no": 2, "city": "Oslo", "mail": "b@example.com"})"#,
        );
        run(
            &db,
            r#"INSERT INTO people DOCUMENT VALUES ({"no": 3, "city": "Rome"}) SUPPRESS EVENTS"#,
        );
        let sent = events(&db, "q");
        assert_eq!(numbers(&sent, "after"), [1], "binary: {binary}");
        assert_eq!(sent[0].get("op").and_then(Json::as_str), Some("insert"));
        assert_eq!(sent[0].get("kind").and_then(Json::as_str), Some("document"));
        assert!(!serde_json::to_string(&sent[0])
            .expect("text")
            .contains("a@example.com"));

        run(&db, "BEGIN");
        run(
            &db,
            r#"INSERT INTO people DOCUMENT VALUES ({"no": 4, "city": "Rome"})"#,
        );
        run(&db, "ROLLBACK");
        assert!(events(&db, "q").is_empty(), "binary: {binary}: rolled back");
    }
}
