//! An UPDATE or DELETE that waited for an ALTER TABLE uses the new columns
//! (B-1192).

use super::statement_frame::BEFORE_THE_LOCK;
use super::*;
use crate::RedDBOptions;

fn run(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    let result = runtime.execute_query(sql);
    result.unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn table(mode: &str) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        &format!("CREATE TABLE t (id INTEGER PRIMARY KEY, old INTEGER, mark INTEGER) {mode}"),
        "INSERT INTO t (id, old, mark) VALUES (1, 1, 0), (2, 1, 0), (3, 1, 0)",
    ] {
        run(&runtime, sql);
    }
    runtime
}

fn rows(runtime: &RedDBRuntime) -> Vec<String> {
    let found = run(runtime, "SELECT id, mark FROM t ORDER BY id").result;
    let row = |record: &UnifiedRecord| {
        ["id", "mark"].map(|name| record.get(name).map_or("-".into(), |v| v.to_string()))
    };
    found.records.iter().map(|r| row(r).join(" ")).collect()
}

/// Run `sql` while another connection makes `changes` between its checks and
/// its lock. For the statement that is the same as a wait for them.
fn run_beside(
    runtime: &RedDBRuntime,
    sql: &str,
    values: &[Value],
    changes: &'static [&'static str],
) -> Result<u64, String> {
    let other = runtime.clone();
    BEFORE_THE_LOCK.set(Some(Box::new(move || {
        let change = move || changes.iter().for_each(|sql| drop(run(&other, sql)));
        std::thread::spawn(change).join().expect("the change");
    })));
    let result = if values.is_empty() {
        runtime.execute_query(sql)
    } else {
        runtime.execute_query_with_params(sql, values)
    };
    assert!(
        BEFORE_THE_LOCK.take().is_none(),
        "{sql} did not come to its lock"
    );
    result
        .map(|result| result.affected_rows)
        .map_err(|error| error.to_string())
}

/// `old` is 1 in every row, so none of these conditions accepts a row, before
/// the change or after it.
#[test]
fn a_write_that_waited_changes_no_other_row() {
    let changes: [&'static [&'static str]; 3] = [
        &["ALTER TABLE t DROP COLUMN old"],
        &["ALTER TABLE t RENAME COLUMN old TO new"],
        &[
            "ALTER TABLE t DROP COLUMN old",
            "ALTER TABLE t ADD COLUMN old TEXT DEFAULT '1'",
        ],
    ];
    let mut wrong = Vec::new();
    for mode in ["", "STRICT", "WITH (schema_mode = 'dynamic')"] {
        for change in changes {
            for (condition, values) in [
                ("NOT (old = 1)", &[][..]),
                ("old <> 1", &[]),
                ("old NOT IN (1)", &[]),
                ("old IS NULL", &[]),
                ("COALESCE(old, 0) = 0", &[]),
                ("NOT (old = $1)", &[Value::Integer(1)]),
                ("COALESCE(old, $1) = $1", &[Value::Integer(0)]),
            ] {
                for write in ["DELETE FROM t WHERE", "UPDATE t SET mark = 1 WHERE"] {
                    let runtime = table(mode);
                    let before = rows(&runtime);
                    let sql = format!("{write} {condition}");
                    let answer = run_beside(&runtime, &sql, values, change);
                    let after = rows(&runtime);
                    if after != before {
                        wrong.push(format!("{mode} {change:?} {sql}: {answer:?} {after:?}"));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
