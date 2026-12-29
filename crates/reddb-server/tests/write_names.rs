//! An UPDATE or DELETE with a name that doesn't exist is refused (B-534, B-422).

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

struct Db(RedDBRuntime);

const STRICT: &str = "CREATE TABLE orders (id INT, m INT, deep JSON, mark INT) STRICT";
const DECLARED: &str = "CREATE TABLE orders (id INT, m INT, deep JSON, mark INT)";
const DYNAMIC: &str =
    "CREATE TABLE orders (id INT, m INT, deep JSON, mark INT) WITH (schema_mode = 'dynamic')";
/// The first INSERT makes the table.
const UNDECLARED: &str = "";
const DOCUMENTS: &str = "CREATE DOCUMENT orders";

impl Db {
    /// `orders` with three rows, and `gone` with one.
    fn new(create: &str) -> Self {
        let db = Self(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime"));
        if !create.is_empty() {
            db.run(create);
        }
        for (id, m) in [(1, 30), (2, 10), (3, 20)] {
            db.run(&if create == DOCUMENTS {
                format!(
                    r#"INSERT INTO orders DOCUMENT VALUES ({{"id": {id}, "m": {m}, "deep": {{"n": {m}}}}})"#
                )
            } else {
                format!(r#"INSERT INTO orders (id, m, deep) VALUES ({id}, {m}, {{"n": {m}}})"#)
            });
        }
        db.run("CREATE TABLE gone (oid INT)");
        db.run("INSERT INTO gone (oid) VALUES (1)");
        db.run("CREATE TABLE gone_strict (oid INT) STRICT");
        db.run("INSERT INTO gone_strict (oid) VALUES (1)");
        db
    }

    fn run(&self, sql: &str) -> u64 {
        self.0.execute_query(sql).expect(sql).affected_rows
    }

    fn refused(&self, sql: &str) -> String {
        let before = self.rows();
        let error = self.0.execute_query(sql).expect_err(sql).to_string();
        assert_eq!(self.rows(), before, "{sql}");
        error
    }

    /// `(id, m, mark)` of every row.
    fn rows(&self) -> Vec<String> {
        let answer = self.0.execute_query("SELECT * FROM orders").expect("rows");
        let mut rows: Vec<String> = answer
            .result
            .records
            .iter()
            .map(|row| {
                let value = |name| match row.get(name) {
                    None | Some(Value::Null) => "-".to_string(),
                    Some(value) => format!("{value:?}"),
                };
                [value("id"), value("m"), value("mark")].join(" ")
            })
            .collect();
        rows.sort();
        rows
    }
}

#[test]
fn a_table_name_in_another_case_changes_no_row() {
    for create in [STRICT, DECLARED, DYNAMIC, UNDECLARED, DOCUMENTS] {
        let db = Db::new(create);
        for sql in [
            "DELETE FROM orders WHERE Orders.id NOT IN (77)",
            "DELETE FROM orders WHERE NOT (ORDERS.id = 1)",
            "DELETE FROM orders WHERE Orders.id IS NULL",
            "UPDATE orders SET mark = 1 WHERE Orders.id <> 1",
            "UPDATE orders SET mark = 1 WHERE Orders.id = 1",
            "DELETE FROM orders WHERE ABS(Orders.id) = 1",
        ] {
            let error = db.refused(sql);
            assert!(
                error.contains("unknown table or alias in '") && error.contains("it 'orders'"),
                "{create} {sql}: {error}"
            );
        }
        for sql in [
            "DELETE FROM orders WHERE id NOT IN (SELECT oid FROM gone g WHERE G.oid IS NULL)",
            "DELETE FROM orders WHERE id NOT IN (SELECT a.oid FROM gone a JOIN gone g ON G.oid = a.oid)",
        ] {
            let error = db.refused(sql);
            assert!(error.contains("'G.oid'"), "{create} {sql}: {error}");
        }
    }
    // The list of a SELECT from documents finds nothing under this name.
    let db = Db::new(DECLARED);
    db.run("CREATE DOCUMENT papers");
    db.run(r#"INSERT INTO papers DOCUMENT VALUES ({"id": 1})"#);
    let error = db.refused("DELETE FROM orders WHERE id NOT IN (SELECT P.id FROM papers p)");
    assert!(error.contains("'P.id'"), "{error}");
}

/// These places read a table name in any case.
#[test]
fn a_table_name_in_another_case_still_works_where_it_finds_the_value() {
    for create in [STRICT, DECLARED, DYNAMIC, UNDECLARED, DOCUMENTS] {
        for sql in [
            "UPDATE orders SET mark = Orders.m WHERE id = 1",
            "UPDATE orders SET mark = ABS(Orders.deep.n) WHERE id = 1",
            "UPDATE orders SET mark = 30 WHERE id IN (SELECT G.oid FROM gone g)",
            "UPDATE orders SET mark = 30 WHERE id IN (SELECT ABS(GONE.oid) FROM gone)",
            "UPDATE orders SET mark = 30 WHERE id IN (SELECT oid FROM gone g ORDER BY G.oid LIMIT 1)",
            "UPDATE orders SET mark = 30 WHERE id IN (SELECT oid FROM gone GROUP BY oid HAVING Gone.oid = 1)",
            "UPDATE orders SET mark = 30 WHERE id IN (SELECT S.oid FROM (SELECT oid FROM gone) s)",
        ] {
            let db = Db::new(create);
            assert_eq!(db.run(sql), 1, "{create} {sql}");
            let marked: Vec<_> = db
                .rows()
                .into_iter()
                .filter(|row| !row.ends_with('-'))
                .collect();
            assert!(
                marked.len() == 1 && marked[0].split(' ').next().is_some_and(|id| id.contains("(1")),
                "{create} {sql}: {marked:?}"
            );
        }
    }
}

#[test]
fn a_strict_table_has_only_its_columns() {
    let db = Db::new(STRICT);
    for (sql, name) in [
        (
            "DELETE FROM orders WHERE idd IS NULL",
            "'idd' in table 'orders'",
        ),
        (
            "DELETE FROM orders WHERE idd = 5",
            "'idd' in table 'orders'",
        ),
        ("DELETE FROM orders WHERE ID = 1", "'ID' in table 'orders'"),
        (
            "UPDATE orders SET mark = 1 WHERE orders.idd <> 5",
            "'orders.idd' in table 'orders'",
        ),
        (
            "DELETE FROM orders WHERE id NOT IN (SELECT oid FROM gone_strict g WHERE g.idd = 5)",
            "'g.idd' in table 'gone_strict'",
        ),
    ] {
        let error = db.refused(sql);
        assert!(
            error.contains(&format!("unknown column {name}")),
            "{sql}: {error}"
        );
    }
    // Also without a row.
    db.run("DELETE FROM orders");
    db.refused("DELETE FROM orders WHERE idd IS NULL");
}

#[test]
fn a_field_that_no_row_has_changes_no_row() {
    for create in [DECLARED, DYNAMIC, UNDECLARED] {
        let db = Db::new(create);
        for sql in [
            "DELETE FROM orders WHERE NOT (idd = 5)",
            "DELETE FROM orders WHERE idd IS NULL",
            "DELETE FROM orders WHERE idd <> 5",
            "DELETE FROM orders WHERE idd NOT IN (5, 6)",
            "DELETE FROM orders WHERE COALESCE(idd, 0) = 0",
            "DELETE FROM orders WHERE orders.idd IS NULL",
            "DELETE FROM orders WHERE id = 1 OR idd IS NULL",
            "UPDATE orders SET mark = 1 WHERE idd IS NULL",
            "DELETE FROM orders WHERE id NOT IN (SELECT oid FROM gone WHERE idd = 5)",
            "DELETE FROM orders WHERE NOT EXISTS (SELECT 1 FROM gone WHERE gone.idd = 5)",
            "DELETE FROM orders WHERE id IN (SELECT oid FROM gone WHERE gone.idd IS NULL)",
        ] {
            // Whether NOT accepts a NULL is not decided here.
            let before = db.rows();
            match db.0.execute_query(sql) {
                Ok(answer) => {
                    assert_eq!(answer.affected_rows, 0, "{create} {sql}");
                    assert!(sql.contains("NOT") || sql.contains("<>"), "{create} {sql}");
                }
                Err(error) => {
                    let error = error.to_string();
                    // Some of these are refused for another reason first.
                    let known = ["unknown column", "IN list is empty", "correlated"];
                    assert!(
                        known.iter().any(|part| error.contains(part)),
                        "{create} {sql}: {error}"
                    );
                }
            }
            assert_eq!(db.rows(), before, "{create} {sql}");
        }
        let error = db.refused("DELETE FROM orders WHERE idd IS NULL");
        assert!(
            error.contains("unknown column 'idd' in table 'orders'"),
            "{create}: {error}"
        );
        db.refused("DELETE FROM orders WHERE NOT (idd = 5)");
    }
}

/// The rows no longer have the values of a dropped column, so its name must not
/// accept all of them.
#[test]
fn a_dropped_column_is_a_name_that_no_row_has() {
    for create in [STRICT, DECLARED, DYNAMIC] {
        let db = Db::new(create);
        db.run("CREATE TABLE seen (oid INT, old INT)");
        db.run("INSERT INTO seen (oid, old) VALUES (1, 1)");
        db.run("UPDATE orders SET mark = 1");
        // The names of the rows are known from here on.
        assert_eq!(db.run("DELETE FROM orders WHERE NOT (mark = 1)"), 0);
        db.run("ALTER TABLE orders DROP COLUMN mark");
        db.run("ALTER TABLE seen DROP COLUMN old");
        db.run("INSERT INTO orders (id, m) VALUES (4, 40), (5, 50)");
        for sql in [
            "DELETE FROM orders WHERE NOT (mark = 1)",
            "DELETE FROM orders WHERE mark IS NULL",
            "DELETE FROM orders WHERE mark NOT IN (1)",
            "DELETE FROM orders WHERE COALESCE(mark, 0) = 0",
            "UPDATE orders SET m = 1 WHERE NOT (orders.mark = 1)",
            "DELETE FROM orders WHERE id IN (SELECT oid FROM seen WHERE old IS NULL)",
        ] {
            let error = db.refused(sql);
            assert!(error.contains("unknown column"), "{create} {sql}: {error}");
        }
        assert_eq!(db.run("DELETE FROM orders WHERE id = 5"), 1);
        // A new column with the name.
        db.run("ALTER TABLE orders ADD COLUMN mark INT");
        assert_eq!(db.run("UPDATE orders SET mark = 2 WHERE mark IS NULL"), 4);
        assert_eq!(db.run("DELETE FROM orders WHERE NOT (mark = 2)"), 0);
    }
}

/// The same after a restart, which reads the names of the columns again.
#[test]
fn a_dropped_column_stays_dropped_after_a_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let open = || {
        let options = RedDBOptions::persistent(dir.path().join("data.rdb"));
        Db(RedDBRuntime::with_options(options).expect("runtime"))
    };
    let db = open();
    db.run(DECLARED);
    db.run("INSERT INTO orders (id, m, mark) VALUES (1, 30, 1), (2, 10, 1), (3, 20, 1)");
    db.run("ALTER TABLE orders DROP COLUMN mark");
    db.0.checkpoint().expect("checkpoint");
    drop(db);
    let db = open();
    assert_eq!(db.rows().len(), 3);
    db.refused("DELETE FROM orders WHERE NOT (mark = 1)");
    db.refused("DELETE FROM orders WHERE mark IS NULL");
}

#[test]
fn a_right_write_still_works() {
    for create in [DECLARED, DYNAMIC, UNDECLARED] {
        let db = Db::new(create);
        // A name that finds nothing by itself.
        assert_eq!(db.run("DELETE FROM orders WHERE idd = 5"), 0);
        assert_eq!(db.run("DELETE FROM orders WHERE id = 9 AND idd IS NULL"), 0);
        // The usual way to fill a new field.
        assert_eq!(db.run("UPDATE orders SET flag = 1 WHERE flag IS NULL"), 3);
        assert_eq!(db.run("UPDATE orders SET flag = 2 WHERE flag <> 1"), 0);
        // Now rows have it, and one does not.
        db.run("INSERT INTO orders (id, m) VALUES (4, 40)");
        assert_eq!(db.run("DELETE FROM orders WHERE flag IS NULL"), 1);
        assert_eq!(db.run("DELETE FROM orders WHERE deep.n = 30"), 1);
        assert_eq!(db.run("DELETE FROM orders WHERE orders.deep.n = 10"), 1);
        // No row yet: nothing says that the name is wrong.
        db.run("DELETE FROM orders");
        assert_eq!(db.run("DELETE FROM orders WHERE NOT (idd = 5)"), 0);
        assert_eq!(db.run("UPDATE orders SET late = 1 WHERE late IS NULL"), 0);
    }
}

#[test]
fn a_condition_with_an_effect_runs_only_once() {
    let db = Db::new(DECLARED);
    db.run("CREATE VIEW locked AS SELECT oid FROM gone WHERE PG_TRY_ADVISORY_LOCK(534) = TRUE");
    for condition in [
        "idd IS NULL AND PG_TRY_ADVISORY_LOCK(534) = TRUE",
        "idd IS NULL AND id IN (SELECT oid FROM gone WHERE PG_TRY_ADVISORY_LOCK(534) = TRUE)",
        "idd IS NULL AND id IN (SELECT oid FROM locked)",
    ] {
        let sql = format!("UPDATE orders SET mark = 1 WHERE id = 1 AND {condition}");
        assert_eq!(db.run(&sql), 1, "{sql}");
    }
    // The clock can be read twice.
    db.refused("DELETE FROM orders WHERE idd IS NULL AND NOW() IS NOT NULL");
}

#[test]
fn an_empty_table_in_a_subquery_says_nothing() {
    let db = Db::new(DECLARED);
    db.run("CREATE TABLE keep (oid INT)");
    for select in [
        "SELECT oid FROM keep WHERE idd IS NULL",
        "SELECT a.oid FROM keep a JOIN keep b ON b.oid = a.oid WHERE idd IS NULL",
    ] {
        let sql = format!("UPDATE orders SET mark = 1 WHERE id = 1 OR id IN ({select})");
        assert_eq!(db.run(&sql), 1, "{sql}");
    }
    // One of the joined tables has a row, so the name is read.
    let error = db.refused(
        "DELETE FROM orders WHERE id IN (SELECT gone.oid FROM gone LEFT JOIN keep ON keep.oid = gone.oid WHERE idd IS NULL)",
    );
    assert!(error.contains("'idd' in table 'gone'"), "{error}");
}

#[test]
fn views_with_and_aliases_keep_their_names() {
    let db = Db::new(DECLARED);
    db.run("CREATE VIEW seen AS SELECT oid AS shown FROM gone");
    for (sql, changed) in [
        ("UPDATE orders SET mark = 1 WHERE id IN (SELECT shown FROM seen)", 1),
        ("UPDATE orders SET mark = 1 WHERE id IN (SELECT seen.shown FROM seen)", 1),
        ("UPDATE orders SET mark = 1 WHERE id IN (SELECT g.oid FROM gone g)", 1),
        (
            "UPDATE orders SET mark = 1 WHERE id IN (SELECT s.x FROM (SELECT oid AS x FROM gone) s)",
            1,
        ),
        (
            "UPDATE orders SET mark = 1 WHERE id IN (SELECT a.oid FROM gone a JOIN gone b ON a.oid = b.oid)",
            1,
        ),
    ] {
        assert_eq!(db.run(sql), changed, "{sql}");
    }
}

#[test]
fn a_prepared_update_checks_the_names_too() {
    let db = Db::new("CREATE TABLE orders (id INT PRIMARY KEY, m INT, deep JSON, mark INT)");
    let run = |sql: &str| {
        db.0.execute_query_with_params(sql, &[Value::Integer(7), Value::Integer(1)])
    };
    let changed = run("UPDATE orders SET mark = $1 WHERE orders.id = $2").expect("update");
    assert_eq!(changed.affected_rows, 1);
    let before = db.rows();
    let error = run("UPDATE orders SET mark = $1 WHERE Orders.id = $2").expect_err("another case");
    assert!(error.to_string().contains("'Orders.id'"), "{error}");
    let error = run("UPDATE orders SET mark = $1 WHERE idd <> $2").map(|a| a.affected_rows);
    assert!(!matches!(error, Ok(1..)), "{error:?}");
    assert_eq!(db.rows(), before);
}
