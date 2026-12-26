//! A join and a nested SELECT read a VIRTUAL generated column as they read a
//! STORED one (B-1171).

use reddb_server::{RedDBOptions, RedDBRuntime};

/// `twice` and `tw` have the same value in every row of `v`, and `vw` shows
/// some of its rows.
fn database() -> RedDBRuntime {
    let db = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE v (id INTEGER PRIMARY KEY, n INTEGER, \
         twice INTEGER GENERATED ALWAYS AS (n * 2) VIRTUAL, \
         tw INTEGER GENERATED ALWAYS AS (n * 2) STORED)",
        "INSERT INTO v (id, n) VALUES (1, 1), (2, 2), (3, 3)",
        "INSERT INTO v (id) VALUES (4)",
        "CREATE TABLE w (oid INTEGER, amount INTEGER)",
        "INSERT INTO w (oid, amount) VALUES (1, 4), (2, 6), (3, 7)",
        "CREATE VIEW vw AS SELECT id, twice, tw FROM v WHERE twice > 2",
        "CREATE VIEW va AS SELECT * FROM v",
    ] {
        run(&db, sql);
    }
    db
}

/// The rows of `sql`, sorted, each with the names and values of its columns.
fn run(db: &RedDBRuntime, sql: &str) -> Vec<String> {
    let result = db
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result;
    let rows = result.records.iter().map(|row| {
        let columns = result.columns.iter();
        columns
            .map(|name| format!("{}={:?} ", name.replace("twice", "tw"), row.get(name)))
            .collect::<String>()
    });
    let mut rows: Vec<_> = rows.collect();
    rows.sort();
    rows
}

#[test]
fn a_join_and_a_nested_select_read_the_value() {
    let db = database();
    for sql in [
        "SELECT v.id, v.twice FROM v JOIN w ON w.oid = v.id",
        "SELECT v.id, w.oid FROM v JOIN w ON w.amount = v.twice",
        "SELECT v.id, w.oid FROM w JOIN v ON v.twice = w.amount",
        "SELECT v.id, w.oid FROM v LEFT JOIN w ON w.amount = v.twice",
        "SELECT v.id, w.oid FROM v RIGHT JOIN w ON w.amount = v.twice",
        "SELECT v.id, w.oid FROM v FULL OUTER JOIN w ON w.amount = v.twice",
        "SELECT a.id, b.id FROM v AS a JOIN v AS b ON b.twice = a.n",
        "SELECT a.id, c.id FROM v AS a JOIN w ON w.oid = a.id JOIN v AS c ON c.twice = w.amount",
        "SELECT v.id FROM v JOIN w ON w.oid = v.id WHERE v.twice = 2",
        "SELECT v.id FROM v JOIN w ON w.oid = v.id WHERE NOT (v.twice = 2)",
        "SELECT v.id FROM v JOIN w ON w.oid = v.id ORDER BY v.twice DESC LIMIT 1",
        "SELECT v.twice, COUNT(*) AS c FROM v JOIN w ON w.oid <= v.id GROUP BY v.twice",
        "SELECT SUM(v.twice) AS s FROM v JOIN w ON w.oid = v.id",
        "SELECT v.twice + 1 AS x FROM v JOIN w ON w.oid = v.id",
        "SELECT v.id, l.oid FROM v CROSS JOIN LATERAL \
         (SELECT oid FROM w WHERE w.amount = v.twice) AS l",
        "SELECT vw.id, vw.twice, w.oid FROM vw JOIN w ON w.oid = vw.id",
        "SELECT vw.id, w.oid FROM vw JOIN w ON w.amount = vw.twice",
        "SELECT va.id, va.twice, w.oid FROM va JOIN w ON w.amount = va.twice",
        "SELECT id FROM v WHERE EXISTS (SELECT 1 FROM w WHERE w.amount = v.twice)",
        "SELECT id FROM v WHERE NOT EXISTS (SELECT 1 FROM w WHERE w.amount = v.twice)",
        "SELECT id FROM v WHERE EXISTS (SELECT 1 FROM w WHERE w.amount > v.twice AND w.oid = v.id)",
        "SELECT id FROM vw WHERE EXISTS (SELECT 1 FROM w WHERE w.amount = vw.twice)",
        "SELECT oid FROM w WHERE EXISTS (SELECT 1 FROM v WHERE v.twice = w.amount)",
        "SELECT oid FROM w WHERE NOT EXISTS (SELECT 1 FROM v WHERE v.twice = w.amount)",
        "SELECT oid FROM w WHERE EXISTS (SELECT 1 FROM vw WHERE vw.twice = w.amount)",
        "SELECT id, (SELECT oid FROM w WHERE w.amount = v.twice) AS o FROM v",
        "SELECT a.id, (SELECT b.id FROM v AS b WHERE b.twice = a.n) AS o FROM v AS a WHERE a.id < 4",
        "SELECT a.id, (SELECT b.twice FROM v AS b WHERE b.id = a.id) AS o FROM v AS a",
        "SELECT oid, (SELECT MAX(v.twice) FROM v WHERE v.id <= w.oid) AS o FROM w",
        "SELECT oid FROM w WHERE amount IN (SELECT twice FROM v)",
    ] {
        let stored = run(&db, &sql.replace("twice", "tw"));
        assert!(!stored.is_empty(), "{sql}");
        assert_eq!(run(&db, sql), stored, "{sql}");
    }
}

#[test]
fn a_join_shows_the_value_with_all_columns() {
    let db = database();
    let rows = db
        .execute_query("SELECT * FROM v JOIN w ON w.oid = v.id")
        .expect("join")
        .result
        .records;
    assert_eq!(rows.len(), 3);
    for row in rows {
        assert!(row.get("tw").is_some(), "{row:?}");
        assert_eq!(row.get("twice"), row.get("tw"));
    }
}

#[test]
fn a_delete_removes_the_rows_that_a_nested_select_finds() {
    for condition in [
        "v WHERE EXISTS (SELECT 1 FROM w WHERE w.amount = v.twice)",
        "v WHERE NOT EXISTS (SELECT 1 FROM w WHERE w.amount = v.twice)",
        "w WHERE EXISTS (SELECT 1 FROM v WHERE v.twice = w.amount)",
        "w WHERE NOT EXISTS (SELECT 1 FROM v WHERE v.twice = w.amount)",
        "w WHERE EXISTS (SELECT 1 FROM vw WHERE vw.twice = w.amount AND vw.id = 2)",
    ] {
        let (table, _) = condition.split_once(' ').expect("table");
        let key = if table == "v" { "id" } else { "oid" };
        let [virtual_one, stored] =
            [condition.to_string(), condition.replace("twice", "tw")].map(|condition| {
                let db = database();
                let all = run(&db, &format!("SELECT {key} FROM {table}")).len();
                run(&db, &format!("DELETE FROM {condition}"));
                let left = run(&db, &format!("SELECT {key} FROM {table}"));
                assert!(
                    !left.is_empty() && left.len() < all,
                    "{condition}: {left:?}"
                );
                left
            });
        assert_eq!(virtual_one, stored, "{condition}");
    }
}

/// `10 / n` fails for the row with `n = 0`.
#[test]
fn a_join_computes_only_the_columns_that_it_names() {
    let db = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE z (id INTEGER PRIMARY KEY, n INTEGER)",
        "INSERT INTO z (id, n) VALUES (1, 5), (2, 0), (3, 2)",
        "ALTER TABLE z ADD COLUMN part INTEGER GENERATED ALWAYS AS (10 / n) VIRTUAL",
        "CREATE VIEW zv AS SELECT id, n, part FROM z",
        "CREATE TABLE w (oid INTEGER, amount INTEGER)",
        "INSERT INTO w (oid, amount) VALUES (1, 2), (2, 6), (3, 5)",
    ] {
        run(&db, sql);
    }
    for sql in [
        "SELECT z.id, w.amount FROM z JOIN w ON w.oid = z.id",
        "SELECT z.id, w.amount FROM w LEFT JOIN z ON w.oid = z.id WHERE z.n < 9",
        "SELECT z.id, SUM(w.amount) AS s FROM z JOIN w ON w.oid = z.id GROUP BY z.id",
        "SELECT z.id, l.amount FROM z CROSS JOIN LATERAL          (SELECT amount FROM w WHERE w.oid = z.id) AS l",
        "SELECT zv.id, w.amount FROM zv JOIN w ON w.oid = zv.id",
        "SELECT id FROM z WHERE EXISTS (SELECT 1 FROM w WHERE w.oid = z.id)",
        "SELECT id, (SELECT amount FROM w WHERE w.oid = z.id) AS a FROM z",
    ] {
        assert_eq!(run(&db, sql).len(), 3, "{sql}");
    }
    for sql in [
        "SELECT z.id, z.part FROM z JOIN w ON w.oid = z.id",
        "SELECT z.id FROM z JOIN w ON w.amount = z.part",
        "SELECT * FROM z JOIN w ON w.oid = z.id",
        "SELECT z.id, l.oid FROM z CROSS JOIN LATERAL          (SELECT oid FROM w WHERE w.amount = z.part) AS l",
        "SELECT zv.id, zv.part FROM zv JOIN w ON w.oid = zv.id",
    ] {
        let error = db.execute_query(sql).map(|_| ()).expect_err(sql);
        assert!(error.to_string().contains("division by zero"), "{error}");
    }
}
