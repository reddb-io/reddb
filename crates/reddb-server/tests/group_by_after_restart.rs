//! Rows that are read back from the log can have their columns in another order
//! than the table. A `GROUP BY` over them must still read the named column.

use std::collections::BTreeMap;
use std::path::Path;

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const ROWS: i64 = 3000;

fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path).with_auto_checkpoint(0))
        .expect("runtime")
}

fn exec(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql:.120}: {error}"));
}

/// Column `key` of each answered row, with column `value` beside it.
fn pairs(runtime: &RedDBRuntime, sql: &str, key: &str, value: &str) -> Vec<(String, i64)> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result;
    result
        .records
        .iter()
        .map(|row| {
            let field = |name: &str| match row.get(name) {
                None | Some(Value::Null) => "NULL".to_string(),
                Some(value) => value.display_string(),
            };
            (field(key), field(value).parse().expect(sql))
        })
        .collect()
}

fn compare(runtime: &RedDBRuntime, what: &str) {
    // The first `GROUP BY` reads the rows, the later ones what it prepared. A
    // new name each time keeps a stored result from answering. The counts come
    // first: a sum can prepare more columns and hide a wrong count.
    for sum in [false, true] {
        for round in 0..4 {
            for key in ["word", "small", "flag"] {
                let name = format!("v{round}");
                let mut expected = BTreeMap::<String, i64>::new();
                let rows = format!("SELECT {key}, amount FROM t WHERE n >= -{round}");
                for (group, amount) in pairs(runtime, &rows, key, "amount") {
                    *expected.entry(group).or_default() += if sum { amount } else { 1 };
                }
                let value = if sum { "SUM(amount)" } else { "COUNT(*)" };
                let sql = format!("SELECT {key}, {value} AS {name} FROM t GROUP BY {key}");
                let groups: BTreeMap<_, _> = pairs(runtime, &sql, key, &name).into_iter().collect();
                assert_eq!(groups, expected, "{what}, {value}, round {round}, {key}");
            }
        }
    }
}

fn filled(path: &Path) -> RedDBRuntime {
    let runtime = open(path);
    exec(
        &runtime,
        "CREATE TABLE t (n BIGINT PRIMARY KEY, word TEXT, small INT, flag BOOLEAN, extra INT, amount INT)",
    );
    for from in (0..ROWS).step_by(500) {
        let rows: Vec<String> = (from..from + 500)
            .map(|n| {
                format!(
                    "({n}, 'w{}', {}, {}, 9, {})",
                    n % 3,
                    n % 5,
                    n % 2 == 0,
                    n % 11
                )
            })
            .collect();
        exec(
            &runtime,
            &format!(
                "INSERT INTO t (n, word, small, flag, extra, amount) VALUES {}",
                rows.join(", ")
            ),
        );
    }
    runtime.checkpoint().expect("checkpoint");
    runtime
}

/// Opens a copy of the files as they are now: the end of the process, without
/// another checkpoint.
fn stopped_and_opened(runtime: RedDBRuntime, directory: &Path) -> RedDBRuntime {
    std::mem::forget(runtime);
    let copy = directory.join("after");
    std::fs::create_dir(&copy).expect("directory");
    for file in std::fs::read_dir(directory).expect("files") {
        let file = file.expect("file");
        if file.file_type().expect("type").is_file() {
            std::fs::copy(file.path(), copy.join(file.file_name())).expect("copy");
        }
    }
    open(&copy.join("t.rdb"))
}

fn check(changes: &[String]) {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = filled(&directory.path().join("t.rdb"));
    for sql in changes {
        exec(&runtime, sql);
    }
    compare(&runtime, "before the stop");
    let runtime = stopped_and_opened(runtime, directory.path());
    compare(&runtime, "after the start");
    runtime.checkpoint().expect("checkpoint");
    compare(&runtime, "after a checkpoint");
}

#[test]
fn group_by_reads_the_named_column_after_a_column_was_added() {
    check(&[
        "UPDATE t SET word = 'zz' WHERE small = 1".into(),
        "ALTER TABLE t ADD COLUMN later TEXT".into(),
        "UPDATE t SET later = 'x' WHERE n % 5 < 2".into(),
        "UPDATE t SET word = 'yy' WHERE small = 2".into(),
    ]);
}

#[test]
fn group_by_reads_the_named_column_after_a_column_was_removed() {
    check(&[
        "ALTER TABLE t DROP COLUMN extra".into(),
        "UPDATE t SET word = 'zz' WHERE small = 1".into(),
    ]);
}

#[test]
fn group_by_reads_the_named_column_of_rows_without_some_columns() {
    // Which columns are left out, and which of them a later change sets, decides
    // the order in the log.
    for (columns, values, later) in [
        ("n, word, small", "'new', 1", &["amount = 4"][..]),
        ("n, word, flag", "'new', TRUE", &["amount = 4"][..]),
        ("n, word, amount", "'new', 4", &["extra = 1"][..]),
        (
            "n, amount, word",
            "4, 'new'",
            &["flag = TRUE", "small = 3"][..],
        ),
    ] {
        let mut changes: Vec<String> = (ROWS..ROWS + 5)
            .map(|n| format!("INSERT INTO t ({columns}) VALUES ({n}, {values})"))
            .collect();
        for set in later {
            changes.push(format!("UPDATE t SET {set} WHERE n >= {ROWS}"));
        }
        check(&changes);
    }
}

#[test]
fn an_insert_from_groups_stores_the_groups_of_the_named_column() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = filled(&directory.path().join("t.rdb"));
    // Before the groups: a new table makes the server prepare them again.
    exec(&runtime, "CREATE TABLE o (what TEXT, many BIGINT)");
    exec(&runtime, "ALTER TABLE t ADD COLUMN later TEXT");
    exec(&runtime, "UPDATE t SET word = 'zz' WHERE small = 1");
    let runtime = stopped_and_opened(runtime, directory.path());
    for round in 0..2 {
        exec(
            &runtime,
            &format!("SELECT word, COUNT(*) AS c{round} FROM t GROUP BY word"),
        );
    }
    exec(
        &runtime,
        "INSERT INTO o (what, many) SELECT word, COUNT(*) AS c FROM t GROUP BY word",
    );
    let mut expected = BTreeMap::<String, i64>::new();
    for (word, _) in pairs(
        &runtime,
        "SELECT word, amount FROM t WHERE n >= 0",
        "word",
        "amount",
    ) {
        *expected.entry(word).or_default() += 1;
    }
    let stored = pairs(&runtime, "SELECT what, many FROM o", "what", "many");
    assert_eq!(stored.len(), expected.len());
    assert_eq!(stored.into_iter().collect::<BTreeMap<_, _>>(), expected);
}

#[test]
fn a_delete_by_groups_keeps_the_rows_of_these_groups() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = filled(&directory.path().join("t.rdb"));
    exec(&runtime, "ALTER TABLE t ADD COLUMN later TEXT");
    exec(&runtime, "UPDATE t SET word = 'zz' WHERE small = 1");
    let runtime = stopped_and_opened(runtime, directory.path());
    for round in 0..3 {
        exec(
            &runtime,
            &format!("SELECT word, COUNT(*) AS c{round} FROM t GROUP BY word"),
        );
    }
    exec(
        &runtime,
        "DELETE FROM t WHERE word NOT IN (SELECT s.word FROM (SELECT word, COUNT(*) AS c FROM t GROUP BY word) s)",
    );
    let left = runtime
        .execute_query("SELECT n FROM t WHERE n >= 0")
        .expect("rows")
        .result
        .records
        .len();
    assert_eq!(left as i64, ROWS);
}
