//! `ALTER TABLE ... DROP COLUMN` and the views that name the column.

use super::*;
use crate::RedDBOptions;

const NAMED: [&str; 19] = [
    "SELECT id FROM t WHERE NOT (gone = 1)",
    "SELECT id, gone FROM t",
    "SELECT * FROM t WHERE gone > 0",
    "SELECT x.gone FROM t AS x",
    "SELECT id, CASE WHEN gone = 1 THEN 1 ELSE 0 END AS part FROM t",
    "SELECT id FROM t ORDER BY gone LIMIT 1",
    "SELECT COUNT(gone) AS n FROM t",
    "SELECT mark, MAX(gone) AS most FROM t GROUP BY mark",
    "SELECT mark, COUNT(*) AS n FROM t GROUP BY mark HAVING MIN(gone) = 1",
    "SELECT id, ROW_NUMBER() OVER (ORDER BY gone) AS n FROM t",
    "SELECT t.id FROM t JOIN u ON t.gone = u.id",
    "SELECT t.id FROM t JOIN u ON t.id = u.id WHERE t.gone = 1",
    "SELECT id FROM u WHERE id IN (SELECT id FROM t WHERE gone IS NULL)",
    "SELECT id FROM u WHERE EXISTS (SELECT 1 FROM t WHERE t.id = u.id AND t.gone IS NULL)",
    "SELECT id FROM (SELECT * FROM t) s WHERE gone IS NULL",
    "WITH s AS (SELECT * FROM t) SELECT id FROM s WHERE gone IS NULL",
    "SELECT id FROM t WHERE gone = 1 UNION ALL SELECT id FROM u",
    "SELECT id FROM whole WHERE gone IS NULL",
    "SELECT u.id FROM u JOIN whole ON whole.id = u.id WHERE whole.gone IS NULL",
];

/// The name means something else here, or nobody names the column.
const NOT_NAMED: [&str; 11] = [
    "SELECT * FROM t",
    "SELECT id FROM t WHERE note = 'gone'",
    "SELECT id, mark AS gone FROM t",
    "SELECT id, mark AS gone FROM t ORDER BY gone",
    "SELECT gone FROM (SELECT id, mark AS gone FROM t) s",
    "SELECT id, gone FROM u WHERE gone = 1",
    "SELECT t.id, u.gone FROM t JOIN u ON t.id = u.id",
    "SELECT id FROM t WHERE id IN (SELECT id FROM u WHERE gone = 1)",
    "SELECT id FROM other WHERE gone = 1",
    "SELECT * FROM whole",
    "SELECT * FROM t JOIN u ON t.id = u.id",
];

fn run(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    let result = runtime.execute_query(sql);
    result.unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn count(runtime: &RedDBRuntime, sql: &str) -> usize {
    run(runtime, sql).result.records.len()
}

fn open(options: RedDBOptions) -> RedDBRuntime {
    RedDBRuntime::with_options(options).expect("runtime")
}

/// `u` has a column with the same name, `whole` shows all columns of `t`, and
/// `other` gives another column of `t` the name.
fn tables() -> RedDBRuntime {
    let runtime = open(RedDBOptions::in_memory());
    for sql in [
        "CREATE TABLE t (id INTEGER, gone INTEGER, mark INTEGER, note TEXT)",
        "INSERT INTO t (id, gone, mark, note) VALUES (1, 1, 0, 'a'), (2, 1, 0, 'gone')",
        "CREATE TABLE u (id INTEGER, gone INTEGER)",
        "INSERT INTO u (id, gone) VALUES (1, 1), (2, 1)",
        "CREATE VIEW whole AS SELECT * FROM t",
        "CREATE VIEW other AS SELECT id, mark AS gone FROM t",
    ] {
        run(&runtime, sql);
    }
    runtime
}

#[test]
fn a_column_that_a_view_names_is_not_dropped() {
    let mut wrong = Vec::new();
    for kind in ["VIEW", "MATERIALIZED VIEW"] {
        for body in NAMED {
            let runtime = tables();
            run(&runtime, &format!("CREATE {kind} v AS {body}"));
            match runtime.execute_query("ALTER TABLE t DROP COLUMN gone") {
                Ok(_) => wrong.push(format!("{kind} {body}: dropped")),
                Err(error) => {
                    let text = "column 'gone' of 't' is used by the view 'v'; change that before dropping the column";
                    assert!(error.to_string().contains(text), "{body}: {error}");
                    assert_eq!(count(&runtime, "SELECT id FROM t WHERE gone = 1"), 2);
                }
            }
            run(&runtime, &format!("DROP {kind} v"));
            run(&runtime, "ALTER TABLE t DROP COLUMN gone");
        }
        for body in NOT_NAMED {
            let runtime = tables();
            run(&runtime, &format!("CREATE {kind} v AS {body}"));
            if let Err(error) = runtime.execute_query("ALTER TABLE t DROP COLUMN gone") {
                wrong.push(format!("{kind} {body}: {error}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The answer doesn't depend on the rows, and a restart keeps it.
#[test]
fn a_view_keeps_the_column_of_an_empty_table_and_after_a_restart() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("data.rdb");
    let runtime = open(RedDBOptions::persistent(&path));
    for sql in [
        "CREATE TABLE t (id INTEGER, gone INTEGER)",
        "CREATE TABLE u (id INTEGER, gone INTEGER)",
        "CREATE VIEW v AS SELECT id FROM t WHERE NOT (gone = 1)",
        "CREATE MATERIALIZED VIEW w AS SELECT id FROM u WHERE NOT (gone = 1)",
    ] {
        run(&runtime, sql);
    }
    let check = |runtime: &RedDBRuntime, when: &str| {
        for (table, view) in [("t", "v"), ("u", "w")] {
            let sql = format!("ALTER TABLE {table} DROP COLUMN gone");
            let error = runtime.execute_query(&sql).expect_err(when).to_string();
            assert!(error.contains(&format!("the view '{view}'")), "{error}");
        }
    };
    check(&runtime, "before");
    drop(runtime);
    check(&open(RedDBOptions::persistent(&path)), "after a restart");
}

/// A stored function runs its statements as anybody else does.
#[test]
fn a_stored_function_deletes_no_other_rows_after_the_drop() {
    let runtime = tables();
    run(
        &runtime,
        "CREATE FUNCTION tidy() RETURNS INTEGER EFFECT WRITE AS 'DELETE FROM t WHERE NOT (gone = 1); SELECT 1'",
    );
    run(&runtime, "CALL tidy()");
    assert_eq!(count(&runtime, "SELECT id FROM t"), 2);
    run(&runtime, "ALTER TABLE t DROP COLUMN gone");
    let answer = runtime.execute_query("CALL tidy()");
    assert_eq!(count(&runtime, "SELECT id FROM t"), 2);
    let error = answer.expect_err("the column is gone").to_string();
    assert!(error.contains("unknown column 'gone'"), "{error}");
}
