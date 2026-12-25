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
            // Without an ORDER BY, LIMIT may keep any rows.
            let has_rare = |record: &&reddb_server::storage::query::UnifiedRecord| {
                matches!(record.get("id"), Some(Value::Integer(WITH_RARE)))
            };
            let times = match sql.contains("LIMIT") && !sql.contains("ORDER BY") {
                true => answer.records.iter().filter(has_rare).count(),
                false => times,
            };
            let listed = answer.columns.iter().filter(|c| *c == "rare").count();
            let values = answer
                .records
                .iter()
                .filter(|record| matches!(record.get("rare"), Some(Value::Integer(7))))
                .count();
            if (listed, values) != (times.min(1), times) {
                wrong.push(format!(
                    "{sql}: listed {listed} times, {values} values, {:?}",
                    answer.columns
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Rows that were changed come in no fixed order, so one table is not enough.
#[test]
fn a_declared_column_that_few_rows_fill_is_in_the_answer() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let mut wrong = Vec::new();
    for table in (0..40).map(|number| format!("t{number}")) {
        run(
            &runtime,
            &format!("CREATE TABLE {table} (id INT PRIMARY KEY, home JSON, note TEXT, plain TEXT)"),
        );
        run(
            &runtime,
            &format!(
                r#"INSERT INTO {table} (id, home, note, plain) VALUES (1, {{"zip":1}}, 'n', 'p')"#
            ),
        );
        for change in [
            "plain = 'q'",
            "note = 'm'",
            r#"home = {"zip":2}"#,
            "plain = 'r'",
        ] {
            run(
                &runtime,
                &format!("UPDATE {table} SET {change} WHERE id = 1"),
            );
        }
        for id in 2..22 {
            run(
                &runtime,
                &format!("INSERT INTO {table} (id, plain) VALUES ({id}, 'p')"),
            );
        }
        run(
            &runtime,
            &format!(r#"INSERT INTO {table} (id, home) VALUES (30, {{"city":"Lima"}})"#),
        );
        for condition in ["", " WHERE 1 = 1"] {
            let sql = format!("SELECT * FROM {table}{condition}");
            let answer = runtime.execute_query(&sql).expect(&sql).result;
            assert_eq!(answer.records.len(), 22, "{sql}");
            let listed = |name: &str| answer.columns.iter().filter(|c| *c == name).count();
            let home = answer
                .records
                .iter()
                .filter(|record| matches!(record.get("home"), Some(Value::Json(_))))
                .count();
            if (listed("home"), listed("note"), home) != (1, 1, 2) {
                wrong.push(format!("{sql}: {home} values, {:?}", answer.columns));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{}",
        wrong.join(
            "
"
        )
    );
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
