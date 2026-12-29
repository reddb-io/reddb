//! UPDATE and DELETE read a VIRTUAL generated column as SELECT does
//! (B-1169, B-1165).

use reddb_server::storage::query::unified::UnifiedResult;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

struct Db(RedDBRuntime);

impl Db {
    /// `v` with the rows n = 1, 2, 3, NULL, -2, and `w` with some of the values.
    fn new(mode: &str) -> Self {
        let db = Self(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime"));
        for sql in [
            &format!(
                "CREATE TABLE v (id INTEGER PRIMARY KEY, n INTEGER, name TEXT, \
                 twice INTEGER GENERATED ALWAYS AS (n * 2) VIRTUAL, \
                 four INTEGER GENERATED ALWAYS AS (twice * 2) VIRTUAL, \
                 loud TEXT GENERATED ALWAYS AS (UPPER(name)) VIRTUAL, \
                 thrice INTEGER GENERATED ALWAYS AS (n * 3) STORED) {mode}"
            ),
            "INSERT INTO v (id, n, name) VALUES (1, 1, 'ann'), (2, 2, 'bob'), (3, 3, 'cid')",
            "INSERT INTO v (id, name) VALUES (4, 'dan')",
            "INSERT INTO v (id, n) VALUES (5, -2)",
            "CREATE TABLE w (oid INTEGER, amount INTEGER)",
            "INSERT INTO w (oid, amount) VALUES (1, 4), (2, 6)",
        ] {
            db.run(sql);
        }
        db
    }

    fn run(&self, sql: &str) -> UnifiedResult {
        self.0
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .result
    }

    fn numbers(&self, sql: &str, column: &str) -> Vec<Option<i64>> {
        numbers(&self.run(sql), column)
    }

    /// The ids that `sql` gives, sorted.
    fn ids(&self, sql: &str) -> Vec<Option<i64>> {
        let mut ids = self.numbers(sql, "id");
        ids.sort();
        ids
    }
}

fn numbers(result: &UnifiedResult, column: &str) -> Vec<Option<i64>> {
    let number = |value: Option<&Value>| match value {
        Some(Value::Integer(number) | Value::BigInt(number)) => Some(*number),
        None | Some(Value::Null) => None,
        other => panic!("{column}: {other:?}"),
    };
    let rows = result.records.iter();
    rows.map(|row| number(row.get(column))).collect()
}

const MODES: [&str; 3] = ["", "STRICT", "WITH (schema_mode = 'dynamic')"];

const CONDITIONS: [&str; 34] = [
    "twice = 4",
    "4 = twice",
    "twice <> 4",
    "twice > 2",
    "twice >= 4",
    "twice < 4",
    "twice <= -4",
    "NOT (twice = 4)",
    "NOT (twice > 2)",
    "twice IS NULL",
    "twice IS NOT NULL",
    "twice IN (2, 4)",
    "twice NOT IN (4)",
    "twice NOT IN (2, 4, 99)",
    "twice BETWEEN 3 AND 5",
    "NOT (twice BETWEEN 3 AND 5)",
    "twice = 4 OR id = 1",
    "twice = 4 AND id = 1",
    "twice = 4 AND id = 2",
    "id > 1 AND NOT (twice = 6)",
    "id = 2 AND twice <> 4",
    "v.twice = 4",
    "twice + 1 = 5",
    "twice = n + 2",
    "ABS(twice) = 4",
    "COALESCE(twice, 0) = 0",
    "twice IS DISTINCT FROM 4",
    "four = 8",
    "four NOT IN (8)",
    "loud = 'BOB'",
    "loud LIKE 'B%'",
    "NOT (loud = 'BOB')",
    "twice IN (SELECT amount FROM w)",
    "twice NOT IN (SELECT amount FROM w)",
];

#[test]
fn a_write_changes_the_rows_that_select_finds() {
    for mode in MODES {
        for condition in CONDITIONS {
            let db = Db::new(mode);
            let all = db.ids("SELECT id FROM v");
            let chosen = db.ids(&format!("SELECT id FROM v WHERE {condition}"));
            let kept: Vec<_> = all.into_iter().filter(|id| !chosen.contains(id)).collect();
            let what = format!("{mode} {condition}");

            let updated = format!("UPDATE v SET name = 'new' WHERE {condition}");
            db.run(&updated);
            let changed = db.ids("SELECT id FROM v WHERE name = 'new'");
            assert_eq!(changed, chosen, "UPDATE {what}");

            let db = Db::new(mode);
            db.run("BEGIN");
            db.run(&format!("DELETE FROM v WHERE {condition}"));
            assert_eq!(db.ids("SELECT id FROM v"), kept, "DELETE in BEGIN {what}");
            db.run("ROLLBACK");
            db.run(&format!("DELETE FROM v WHERE {condition}"));
            assert_eq!(db.ids("SELECT id FROM v"), kept, "DELETE {what}");
        }
    }
}

#[test]
fn a_prepared_write_changes_the_rows_that_select_finds() {
    for condition in [
        "twice = $1",
        "twice <> $1",
        "NOT (twice = $1)",
        "twice NOT IN ($1)",
        "four > $1",
    ] {
        let db = Db::new("");
        let four = [Value::Integer(4)];
        let run = |sql: &str| {
            let answer = db.0.execute_query_with_params(sql, &four);
            answer.unwrap_or_else(|error| panic!("{sql}: {error}"))
        };
        let chosen = numbers(
            &run(&format!("SELECT id FROM v WHERE {condition}")).result,
            "id",
        );
        run(&format!("UPDATE v SET name = 'new' WHERE {condition}"));
        let changed = db.ids("SELECT id FROM v WHERE name = 'new'");
        assert_eq!(changed.len(), chosen.len(), "{condition}");
        assert!(changed.iter().all(|id| chosen.contains(id)), "{condition}");
        run(&format!("DELETE FROM v WHERE {condition}"));
        let left = db.ids("SELECT id FROM v");
        assert_eq!(left.len(), 5 - chosen.len(), "{condition}");
        assert!(left.iter().all(|id| !chosen.contains(id)), "{condition}");
    }
}

#[test]
fn set_and_order_by_read_the_value() {
    for mode in MODES {
        let db = Db::new(mode);
        db.run("UPDATE v SET n = twice WHERE id = 2");
        db.run("UPDATE v SET n = twice + n WHERE id = 3");
        db.run("UPDATE v SET n = n + v.four WHERE id = 1");
        assert_eq!(
            db.numbers("SELECT n FROM v ORDER BY id", "n"),
            [Some(5), Some(4), Some(9), None, Some(-2)],
            "{mode}"
        );
        assert_eq!(
            db.numbers("SELECT thrice FROM v WHERE id = 3", "thrice"),
            [Some(27)]
        );

        for (order, expected) in [
            ("ORDER BY twice DESC LIMIT 1", vec![Some(3)]),
            ("ORDER BY four DESC LIMIT 2", vec![Some(2), Some(3)]),
            ("ORDER BY twice LIMIT 1", vec![Some(1)]),
            ("ORDER BY loud DESC, twice LIMIT 2", vec![Some(2), Some(3)]),
        ] {
            let db = Db::new(mode);
            let first = db.ids(&format!("SELECT id FROM v WHERE n > 0 {order}"));
            assert_eq!(first, expected, "{order}");
            db.run(&format!("UPDATE v SET name = 'new' WHERE n > 0 {order}"));
            assert_eq!(
                db.ids("SELECT id FROM v WHERE name = 'new'"),
                expected,
                "{mode} {order}"
            );
        }
    }
}

#[test]
fn an_upsert_reads_the_value() {
    let db = Db::new("");
    let upsert = |set: &str| {
        db.run(&format!(
            "INSERT INTO v (id, n) VALUES (2, 7) ON CONFLICT (id) DO UPDATE SET {set}"
        ));
        db.numbers("SELECT n FROM v WHERE id = 2", "n")
    };
    assert_eq!(upsert("n = v.twice"), [Some(4)]);
    assert_eq!(upsert("n = EXCLUDED.twice"), [Some(14)]);
    assert_eq!(upsert("n = 1 WHERE v.twice = 4"), [Some(14)]);
    assert_eq!(upsert("n = 1 WHERE v.twice = 28"), [Some(1)]);
}

#[test]
fn returning_shows_the_value() {
    for (sql, expected) in [
        ("UPDATE v SET n = 9 WHERE id = 1 RETURNING", 18),
        ("UPDATE v SET name = 'x' WHERE id = 2 RETURNING", 4),
        ("DELETE FROM v WHERE id = 3 RETURNING", 6),
        ("DELETE FROM v WHERE twice = 4 RETURNING", 4),
        ("INSERT INTO v (id, n) VALUES (8, 5) RETURNING", 10),
        (
            "INSERT INTO v (id, n) VALUES (1, 5) ON CONFLICT (id) DO SELECT RETURNING",
            2,
        ),
    ] {
        for items in ["*", "twice, id", "id, four, twice"] {
            let db = Db::new("");
            let result = db.run(&format!("{sql} {items}"));
            assert_eq!(
                numbers(&result, "twice"),
                [Some(expected)],
                "{sql} {items}: {result:?}"
            );
            let columns = result.columns.iter();
            assert_eq!(columns.filter(|name| *name == "twice").count(), 1, "{sql}");
        }
    }
    let db = Db::new("");
    let upsert = "INSERT INTO v (id, n) VALUES (1, 5) \
                  ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n RETURNING id, twice";
    assert_eq!(db.numbers(upsert, "twice"), [Some(10)]);
}

#[test]
fn a_write_with_a_second_table_reads_the_value() {
    let db = Db::new("");
    let changed = "UPDATE v SET name = 'new' FROM w WHERE v.twice = w.amount RETURNING twice";
    assert_eq!(db.numbers(changed, "twice"), [Some(4), Some(6)]);
    assert_eq!(
        db.ids("SELECT id FROM v WHERE name = 'new'"),
        [Some(2), Some(3)]
    );

    db.run("UPDATE w SET amount = v.twice FROM v WHERE v.id = w.oid");
    assert_eq!(
        db.numbers("SELECT amount FROM w ORDER BY oid", "amount"),
        [Some(2), Some(4)]
    );

    db.run("DELETE FROM w USING v WHERE v.id = w.oid AND v.twice = 4");
    assert_eq!(db.numbers("SELECT oid FROM w", "oid"), [Some(1)]);
    let gone = "DELETE FROM v USING w WHERE v.id = w.oid AND v.twice < 4 RETURNING twice";
    assert_eq!(db.numbers(gone, "twice"), [Some(2)]);
    assert_eq!(
        db.ids("SELECT id FROM v"),
        [Some(2), Some(3), Some(4), Some(5)]
    );
}

/// `part` was added when a row that it cannot compute was there already.
#[test]
fn a_value_that_fails_never_hides_a_change() {
    let new = || {
        let db = Db(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime"));
        for sql in [
            "CREATE TABLE z (id INTEGER PRIMARY KEY, n INTEGER, name TEXT)",
            "INSERT INTO z (id, n) VALUES (1, 5), (2, 0), (3, 2)",
            "ALTER TABLE z ADD COLUMN part INTEGER GENERATED ALWAYS AS (10 / n) VIRTUAL",
        ] {
            db.run(sql);
        }
        db
    };
    let all = [Some(1), Some(2), Some(3)];
    for sql in [
        "DELETE FROM z RETURNING *",
        "DELETE FROM z RETURNING id, part",
        "DELETE FROM z WHERE part = 2",
        "UPDATE z SET name = 'new' RETURNING *",
        "UPDATE z SET name = 'new' RETURNING part",
        "UPDATE z SET name = 'new' RETURNING id",
    ] {
        for begin in [false, true] {
            let db = new();
            if begin {
                db.run("BEGIN");
            }
            let error = match db.0.execute_query(sql) {
                Ok(answer) => panic!("{sql}: {:?}", answer.result),
                Err(error) => error.to_string(),
            };
            assert!(error.contains("division by zero"), "{sql}: {error}");
            if begin {
                db.run("ROLLBACK");
            }
            assert_eq!(db.ids("SELECT id FROM z"), all, "{sql}");
            assert!(db.ids("SELECT id FROM z WHERE name = 'new'").is_empty());
        }
    }
    let db = new();
    let gone = db.run("DELETE FROM z WHERE id = 1 RETURNING *");
    assert_eq!(numbers(&gone, "part"), [Some(2)]);
    assert_eq!(
        db.ids("DELETE FROM z RETURNING id, n"),
        [Some(2), Some(3)],
        "without the column"
    );
    assert!(db.ids("SELECT id FROM z").is_empty());
}
