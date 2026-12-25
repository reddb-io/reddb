//! `DROP` and `TRUNCATE` between the moment when a write has looked its
//! collection up and the moment when it stores its rows (B-1140).

use super::BEFORE_STORING;
use crate::runtime::execution_context::set_current_connection_id;
use crate::RedDBRuntime;

fn run(runtime: &RedDBRuntime, statements: &str) {
    for sql in statements.split(';') {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

fn runtime(statements: &str) -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    run(&runtime, statements);
    runtime
}

/// Another client runs `statements` in the middle of the next write.
fn in_the_middle(runtime: &RedDBRuntime, statements: &'static str) {
    let runtime = runtime.clone();
    BEFORE_STORING.set(Some(Box::new(move || {
        std::thread::spawn(move || {
            set_current_connection_id(99);
            run(&runtime, statements);
        })
        .join()
        .expect("the other client");
    })));
}

fn error(runtime: &RedDBRuntime, sql: &str) -> String {
    let error = match runtime.execute_query(sql) {
        Ok(_) => panic!("{sql} says that it has stored its rows"),
        Err(error) => error.to_string(),
    };
    assert!(
        BEFORE_STORING.take().is_none(),
        "{sql} never came to the middle"
    );
    error
}

fn exists(runtime: &RedDBRuntime, name: &str) -> bool {
    runtime.db().store().get_collection(name).is_some()
}

fn messages(runtime: &RedDBRuntime, queue: &str) -> u64 {
    let result = runtime
        .execute_query(&format!("QUEUE LEN {queue}"))
        .expect("length")
        .result;
    match result.records[0].get("len") {
        Some(reddb_types::Value::UnsignedInteger(len)) => *len,
        other => panic!("{other:?}"),
    }
}

const PUSHES: [&str; 4] = [
    "QUEUE PUSH q 'a'",
    "QUEUE PUSH q 'a' DEDUP 'k'",
    "QUEUE PUSH q BATCH ('a', 'b')",
    "QUEUE MOVE FROM waiting TO q LIMIT 10",
];

#[test]
fn a_message_does_not_bring_a_dropped_queue_back() {
    for push in PUSHES {
        for in_transaction in [false, true] {
            set_current_connection_id(7);
            let runtime = runtime("CREATE QUEUE q;CREATE QUEUE waiting;QUEUE PUSH waiting 'moved'");
            if in_transaction {
                run(&runtime, "BEGIN");
            }
            in_the_middle(&runtime, "DROP QUEUE q");
            let reason = error(&runtime, push);
            assert!(reason.contains("queue 'q' not found"), "{push}: {reason}");
            if in_transaction {
                run(&runtime, "ROLLBACK");
            }
            assert!(!exists(&runtime, "q"), "{push}, {in_transaction}");
            assert_eq!(messages(&runtime, "waiting"), 1, "{push}, {in_transaction}");
            // Its name is free again, and the new queue gets messages.
            run(&runtime, "CREATE QUEUE q;QUEUE PUSH q 'new'");
            assert_eq!(messages(&runtime, "q"), 1, "{push}, {in_transaction}");
        }
    }
}

#[test]
fn a_message_for_a_dropped_queue_is_not_for_the_next_one_with_its_name() {
    for push in PUSHES {
        let runtime = runtime("CREATE QUEUE q;CREATE QUEUE waiting;QUEUE PUSH waiting 'moved'");
        in_the_middle(&runtime, "DROP QUEUE q;CREATE QUEUE q");
        let reason = error(&runtime, push);
        assert!(reason.contains("queue 'q' not found"), "{push}: {reason}");
        assert_eq!(messages(&runtime, "q"), 0, "{push}");
        assert_eq!(messages(&runtime, "waiting"), 1, "{push}");
    }
}

/// Three batches.
const ROWS: usize = 5_000;

/// `COPY` into `t` with `statements` after its first batch.
fn copy(runtime: &RedDBRuntime, statements: &'static str) -> Result<(), String> {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("rows.csv");
    let rows: String = (0..ROWS).map(|id| format!("{id},x\n")).collect();
    std::fs::write(&path, format!("id,v\n{rows}")).expect("file");
    in_the_middle(runtime, statements);
    let copied = runtime.execute_query(&format!(
        "COPY t FROM '{}' WITH (FORMAT csv, HEADER true)",
        path.display()
    ));
    assert!(BEFORE_STORING.take().is_none(), "one batch only");
    copied.map(|_| ()).map_err(|error| error.to_string())
}

fn rows(runtime: &RedDBRuntime, table: &str) -> usize {
    let result = runtime
        .execute_query(&format!("SELECT id FROM {table}"))
        .expect("rows");
    result.result.records.len()
}

const TABLE: &str = "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)";

#[test]
fn copy_does_not_bring_a_dropped_table_back() {
    let runtime = runtime(TABLE);
    let reason = copy(&runtime, "DROP TABLE t").expect_err("no table");
    assert!(reason.contains("the table was dropped"), "{reason}");
    assert!(!exists(&runtime, "t"));
    run(&runtime, TABLE);
    assert_eq!(rows(&runtime, "t"), 0);
}

#[test]
fn copy_does_not_go_on_in_another_table_with_the_same_name() {
    let runtime = runtime(TABLE);
    let reason = copy(
        &runtime,
        "DROP TABLE t;CREATE TABLE t (id INT PRIMARY KEY, v TEXT)",
    )
    .expect_err("another table");
    assert!(reason.contains("the table was dropped"), "{reason}");
    assert_eq!(rows(&runtime, "t"), 0);
}

#[test]
fn copy_stops_when_truncate_removes_its_first_rows() {
    let runtime = runtime(TABLE);
    let reason = copy(&runtime, "TRUNCATE TABLE t").expect_err("half of the file");
    assert!(
        reason.contains("TRUNCATE removed the first 2000 rows"),
        "{reason}"
    );
    assert_eq!(rows(&runtime, "t"), 0);
}

#[test]
fn copy_goes_on_beside_changes_of_other_tables() {
    let runtime = runtime(TABLE);
    run(
        &runtime,
        "CREATE TABLE other (id INT);CREATE TABLE gone (id INT)",
    );
    copy(&runtime, "TRUNCATE TABLE other;DROP TABLE gone").expect("all rows");
    assert_eq!(rows(&runtime, "t"), ROWS);
}

#[test]
fn copy_gives_later_rows_the_default_of_a_new_column() {
    let runtime = runtime(TABLE);
    copy(&runtime, "ALTER TABLE t ADD COLUMN w TEXT DEFAULT 'd'").expect("all rows");
    let filled = runtime
        .execute_query("SELECT id FROM t WHERE w = 'd'")
        .expect("rows");
    assert_eq!(filled.result.records.len(), ROWS);
}
