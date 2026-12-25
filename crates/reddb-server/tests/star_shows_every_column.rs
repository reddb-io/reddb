//! `SELECT *` lists every column that some row of the answer has, also when it
//! is one row of many (B-475).

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const ROWS: i64 = 100;
const WITH_RARE: i64 = 42;

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// A table `t` and documents `d` with the same rows. One row has a value for
/// `rare`. The table `o` has the ids only.
fn start() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&runtime, "CREATE TABLE t (id INT, a TEXT)");
    run(&runtime, "CREATE DOCUMENT d");
    run(&runtime, "CREATE TABLE o (id INT)");
    for id in 0..ROWS {
        let (row, document) = if id == WITH_RARE {
            (
                format!("INSERT INTO t (id, a, rare) VALUES ({id}, 'x', 7)"),
                format!(r#"INSERT INTO d DOCUMENT VALUES ({{"id": {id}, "a": "x", "rare": 7}})"#),
            )
        } else {
            (
                format!("INSERT INTO t (id, a) VALUES ({id}, 'x')"),
                format!(r#"INSERT INTO d DOCUMENT VALUES ({{"id": {id}, "a": "x"}})"#),
            )
        };
        run(&runtime, &row);
        run(&runtime, &document);
        run(&runtime, &format!("INSERT INTO o (id) VALUES ({id})"));
    }
    run(&runtime, "CREATE VIEW vt AS SELECT * FROM t");
    run(&runtime, "CREATE VIEW vd AS SELECT * FROM d");
    runtime
}

#[test]
fn a_column_of_one_row_is_in_the_answer() {
    let runtime = start();
    let mut wrong = Vec::new();
    for name in ["t", "d"] {
        for (sql, times) in [
            ("SELECT * FROM {t}", 1),
            ("SELECT * FROM {t} WHERE id > 5", 1),
            ("SELECT * FROM {t} WHERE a = 'x'", 1),
            ("SELECT * FROM {t} ORDER BY id", 1),
            ("SELECT * FROM {t} ORDER BY id DESC", 1),
            ("SELECT * FROM {t} ORDER BY id LIMIT 60", 1),
            ("SELECT * FROM {t} LIMIT 60", 1),
            ("SELECT * FROM (SELECT * FROM {t}) q", 1),
            ("WITH q AS (SELECT * FROM {t}) SELECT * FROM q", 1),
            ("SELECT * FROM {t} UNION ALL SELECT * FROM {t}", 2),
            ("SELECT DISTINCT * FROM {t}", 1),
            ("SELECT * FROM v{t}", 1),
            ("SELECT * FROM {t} WHERE id IN (SELECT id FROM o)", 1),
        ] {
            let sql = sql.replace("{t}", name);
            let answer = runtime
                .execute_query(&sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .result;
            let listed = answer.columns.iter().filter(|c| *c == "rare").count();
            let values = answer
                .records
                .iter()
                .filter(|record| matches!(record.get("rare"), Some(Value::Integer(7))))
                .count();
            if (listed, values) != (1, times) {
                wrong.push(format!(
                    "{sql}: listed {listed} times, {values} values, {:?}",
                    answer.columns
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_column_without_a_value_in_the_answer_is_not_listed() {
    let runtime = start();
    for sql in [
        "SELECT * FROM t WHERE id < 10",
        "SELECT * FROM d WHERE id < 10",
    ] {
        let answer = runtime.execute_query(sql).expect(sql).result;
        assert_eq!(answer.records.len(), 10, "{sql}");
        assert!(
            !answer.columns.iter().any(|column| column == "rare"),
            "{sql}: {:?}",
            answer.columns
        );
    }
}

#[test]
fn names_that_begin_with_an_underscore_stay_out() {
    let runtime = start();
    for sql in ["SELECT * FROM t", "SELECT * FROM d"] {
        let answer = runtime.execute_query(sql).expect(sql).result;
        assert!(
            !answer.columns.iter().any(|column| column.starts_with('_')),
            "{sql}: {:?}",
            answer.columns
        );
    }
}
