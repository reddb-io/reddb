//! What a transaction may change: only the rows that it can see (B-1043).
use super::mvcc::set_current_connection_id;
use super::RedDBRuntime;
use reddb_types::Value;
use std::sync::Arc;

fn open(directory: &tempfile::TempDir) -> Arc<RedDBRuntime> {
    let options = crate::RedDBOptions::persistent(directory.path().join("lock.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(128 * 1024 * 1024);
    Arc::new(RedDBRuntime::with_options(options).expect("runtime"))
}

/// Runs `sql` for a client and returns how many rows it changed.
fn on(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<u64, String> {
    set_current_connection_id(client);
    let answer = runtime.execute_query(sql);
    answer
        .map(|answer| answer.affected_rows)
        .map_err(|error| error.to_string())
}

fn number(runtime: &RedDBRuntime, sql: &str) -> i64 {
    set_current_connection_id(9);
    let answer = runtime.execute_query(sql).expect(sql);
    match answer.result.records[0].get("n") {
        Some(Value::Integer(n) | Value::BigInt(n)) => *n,
        Some(Value::UnsignedInteger(n)) => *n as i64,
        Some(Value::Float(n)) => *n as i64,
        other => panic!("{sql}: {other:?}"),
    }
}

/// B-1043. A row that somebody else stored after `BEGIN` is not there for a
/// `SELECT` of the transaction, so its `UPDATE` and `DELETE` leave it alone.
#[test]
fn a_transaction_leaves_rows_alone_that_it_cannot_see() {
    let mut wrong = Vec::new();
    for level in ["BEGIN", "BEGIN ISOLATION LEVEL REPEATABLE READ"] {
        for change in [
            "UPDATE seen SET n = n + 1 WHERE id = 100",
            "UPDATE seen SET n = n + 1 WHERE id >= 100",
            "UPDATE seen SET n = 5 WHERE id = 100",
            "UPDATE seen SET n = 5 WHERE id >= 100",
            "DELETE FROM seen WHERE id = 100",
            "DELETE FROM seen WHERE id >= 100",
        ] {
            let directory = tempfile::tempdir().expect("directory");
            let runtime = open(&directory);
            for sql in [
                "CREATE TABLE seen (id INTEGER PRIMARY KEY, n INTEGER)",
                "INSERT INTO seen (id, n) VALUES (1, 0), (2, 0)",
            ] {
                on(&runtime, 1, sql).expect(sql);
            }
            on(&runtime, 1, level).expect(level);
            on(&runtime, 1, "UPDATE seen SET n = 3 WHERE id = 1").expect("own row");
            on(&runtime, 2, "INSERT INTO seen (id, n) VALUES (100, 0)").expect("a new row");
            set_current_connection_id(1);
            let select = "SELECT id FROM seen WHERE id = 100";
            let read = runtime.execute_query(select).expect(select);
            let read = !read.result.records.is_empty();
            let changed = on(&runtime, 1, change);
            let commit = on(&runtime, 1, "COMMIT");
            let left = number(
                &runtime,
                "SELECT COUNT(*) AS n FROM seen WHERE id = 100 AND n = 0",
            );
            let own = number(&runtime, "SELECT n FROM seen WHERE id = 1");
            println!("{level}, {change}: SELECT sees it: {read}, changed {changed:?}, COMMIT {commit:?}, left alone {left}, own row {own}");
            let right = !read && changed == Ok(0) && commit.is_ok() && left == 1 && own == 3;
            if !right {
                wrong.push(format!("{level}: {change}"));
            }
        }
    }
    assert!(wrong.is_empty(), "wrong for {wrong:#?}");
}
