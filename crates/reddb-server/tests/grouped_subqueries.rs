//! `GROUP BY`, aggregates and `DISTINCT` inside `WITH` and `FROM (SELECT ...)`
//! give the same rows as on their own (B-376).

use reddb_server::{RedDBOptions, RedDBRuntime};

const SETUP: &[&str] = &[
    "CREATE TABLE o (o_id INT, note TEXT, n INT)",
    "INSERT INTO o (o_id, note, n) VALUES (7, 'a', 1), (8, 'b', 2), (9, 'b', 3), (10, NULL, 4)",
    "CREATE TABLE nothing (note TEXT, n INT)",
    "CREATE TABLE counts (note TEXT, c INT)",
    "CREATE VIEW counted AS SELECT note, COUNT(*) AS c FROM o GROUP BY note",
];
const COUNTED: &str = "SELECT note, COUNT(*) AS c FROM o GROUP BY note";

fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in SETUP {
        rows(&runtime, sql);
    }
    runtime
}

fn rows(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let records = result.result.records.iter();
    records
        .map(|record| {
            let mut fields: Vec<String> = record
                .iter_fields()
                .filter(|(name, _)| ["note", "c", "s", "m", "o_id"].contains(&&***name))
                .map(|(name, value)| format!("{name}={value:?}"))
                .collect();
            fields.sort();
            fields.join(", ")
        })
        .collect()
}

fn sorted(mut rows: Vec<String>) -> Vec<String> {
    rows.sort();
    rows
}

#[test]
fn an_inner_select_gives_the_same_rows_as_on_its_own() {
    let runtime = runtime();
    for (inner, count) in [
        (COUNTED, 3),
        ("SELECT COUNT(*) AS c FROM o", 1),
        ("SELECT COUNT(*) AS c FROM nothing", 1),
        ("SELECT note, COUNT(*) AS c FROM nothing GROUP BY note", 0),
        ("SELECT SUM(n) AS s, MIN(note) AS m FROM o WHERE n > 1", 1),
        (
            "SELECT note, SUM(n) AS s FROM o GROUP BY note HAVING SUM(n) > 3",
            2,
        ),
        ("SELECT note FROM o GROUP BY note", 3),
        ("SELECT DISTINCT note FROM o", 3),
        ("SELECT DISTINCT note FROM o ORDER BY note LIMIT 1", 1),
        (
            "SELECT note, COUNT(*) AS c FROM o GROUP BY note ORDER BY c DESC LIMIT 1",
            1,
        ),
    ] {
        let own = sorted(rows(&runtime, inner));
        assert_eq!(own.len(), count, "{inner}: {own:?}");
        for sql in [
            format!("SELECT * FROM ({inner}) q"),
            format!("WITH q AS ({inner}) SELECT * FROM q"),
            format!("WITH p AS ({inner}), q AS (SELECT * FROM p) SELECT * FROM q"),
        ] {
            assert_eq!(sorted(rows(&runtime, &sql)), own, "{sql}");
        }
    }
}

#[test]
fn the_outer_select_reads_the_grouped_rows() {
    let runtime = runtime();
    for (outer, own) in [
        (
            "SELECT note FROM q WHERE c > 1",
            "SELECT note FROM o GROUP BY note HAVING COUNT(*) > 1",
        ),
        (
            "SELECT note, c FROM q ORDER BY c DESC LIMIT 1",
            "SELECT note, COUNT(*) AS c FROM o GROUP BY note ORDER BY c DESC LIMIT 1",
        ),
        (
            "SELECT c AS s FROM q WHERE note = 'b'",
            "SELECT COUNT(*) AS s FROM o WHERE note = 'b'",
        ),
    ] {
        let own = rows(&runtime, own);
        assert_eq!(own.len(), 1, "{outer}: {own:?}");
        let cte = format!("WITH q AS ({COUNTED}) {outer}");
        assert_eq!(rows(&runtime, &cte), own, "{cte}");
        let subquery = outer.replacen("FROM q", &format!("FROM ({COUNTED}) q"), 1);
        assert_eq!(rows(&runtime, &subquery), own, "{subquery}");
    }
    let distinct = format!("SELECT DISTINCT c FROM ({COUNTED}) q");
    assert_eq!(rows(&runtime, &distinct).len(), 2, "{distinct}");
}

/// The outer aggregate reads the query in `FROM`, not a table with its name.
#[test]
fn an_outer_aggregate_reads_the_rows_of_the_inner_select() {
    let runtime = runtime();
    let inner = "SELECT note, n AS c FROM o WHERE n > 1";
    for (outer, own) in [
        ("SELECT COUNT(*) AS s FROM q", "SELECT COUNT(*) AS s FROM o WHERE n > 1"),
        (
            "SELECT SUM(q.c) AS s, MIN(note) AS m FROM q",
            "SELECT SUM(n) AS s, MIN(note) AS m FROM o WHERE n > 1",
        ),
        (
            "SELECT note, SUM(c) AS s FROM q GROUP BY note",
            "SELECT note, SUM(n) AS s FROM o WHERE n > 1 GROUP BY note",
        ),
        (
            "SELECT q.note AS m, COUNT(*) AS s FROM q WHERE q.c < 4 GROUP BY q.note HAVING COUNT(*) > 1",
            "SELECT note AS m, COUNT(*) AS s FROM o WHERE n > 1 AND n < 4 GROUP BY note HAVING COUNT(*) > 1",
        ),
        (
            "SELECT UPPER(note) AS m, COUNT(*) AS s FROM q WHERE note = 'b' GROUP BY UPPER(note)",
            "SELECT UPPER(note) AS m, COUNT(*) AS s FROM o WHERE note = 'b' GROUP BY UPPER(note)",
        ),
        (
            "SELECT note FROM q GROUP BY note ORDER BY note LIMIT 1",
            "SELECT note FROM o WHERE n > 1 GROUP BY note ORDER BY note LIMIT 1",
        ),
        (
            "SELECT COUNT(DISTINCT note) AS s FROM q",
            "SELECT COUNT(DISTINCT note) AS s FROM o WHERE n > 1",
        ),
        (
            "SELECT COUNT(*) AS s FROM q WHERE note = 'none'",
            "SELECT COUNT(*) AS s FROM o WHERE note = 'none'",
        ),
        (
            "SELECT note, COUNT(*) AS s FROM q WHERE note = 'none' GROUP BY note",
            "SELECT note, COUNT(*) AS s FROM o WHERE note = 'none' GROUP BY note",
        ),
    ] {
        let own = sorted(rows(&runtime, own));
        let cte = format!("WITH q AS ({inner}) {outer}");
        assert_eq!(sorted(rows(&runtime, &cte)), own, "{cte}");
        for inner in [
            inner.to_string(),
            "SELECT p.note AS note, p.c AS c FROM (SELECT note, n AS c FROM o) p WHERE p.c > 1".into(),
            "SELECT note, n AS c FROM o WHERE n = 2 UNION ALL SELECT note, n AS c FROM o WHERE n > 2".into(),
        ] {
            let subquery = outer.replacen("FROM q", &format!("FROM ({inner}) q"), 1);
            assert_eq!(sorted(rows(&runtime, &subquery)), own, "{subquery}");
        }
    }
    for (sql, count) in [
        (format!("SELECT COUNT(*) AS s FROM ({COUNTED}) q"), 3),
        ("SELECT COUNT(*) AS s FROM (SELECT DISTINCT note FROM o) q".into(), 3),
        ("SELECT COUNT(*) AS s FROM (SELECT * FROM o LIMIT 2) q".into(), 2),
        ("SELECT COUNT(*) AS s FROM UNNEST([1, 2, 3]) AS u(x)".into(), 3),
        ("WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 5) SELECT SUM(x) AS s FROM r".into(), 15),
    ] {
        assert_eq!(rows(&runtime, &sql), [format!("s=Integer({count})")], "{sql}");
    }
}

#[test]
fn a_write_stores_and_changes_the_grouped_rows() {
    let runtime = runtime();
    let stored = |sql: &str| {
        rows(&runtime, "DELETE FROM counts");
        rows(&runtime, sql);
        sorted(rows(&runtime, "SELECT note, c FROM counts"))
    };
    let own = stored(&format!("INSERT INTO counts (note, c) {COUNTED}"));
    assert_eq!(own.len(), 3);
    for sql in [
        format!("INSERT INTO counts (note, c) SELECT note, c FROM ({COUNTED}) q"),
        format!("WITH q AS ({COUNTED}) INSERT INTO counts (note, c) SELECT note, c FROM q"),
        "INSERT INTO counts (note, c) SELECT note, c FROM counted".to_string(),
    ] {
        assert_eq!(stored(&sql), own, "{sql}");
    }

    let repeated = format!("SELECT note FROM ({COUNTED}) q WHERE c > 1");
    rows(
        &runtime,
        &format!("UPDATE o SET n = 0 WHERE note IN ({repeated})"),
    );
    assert_eq!(rows(&runtime, "SELECT o_id FROM o WHERE n = 0").len(), 2);
    rows(
        &runtime,
        &format!("DELETE FROM o WHERE note IN ({repeated})"),
    );
    let left = sorted(rows(&runtime, "SELECT o_id FROM o"));
    assert_eq!(left, ["o_id=Integer(10)", "o_id=Integer(7)"]);
}
