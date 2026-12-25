//! `WITH name (columns) AS (SELECT …)` gives the columns of the SELECT new
//! names, by position.
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE wa (id INT, name TEXT)",
        "INSERT INTO wa (id, name) VALUES (1, 'one'), (2, 'two'), (3, 'two')",
        "CREATE TABLE wb (n INT, m INT)",
        "INSERT INTO wb (n, m) VALUES (2, 20), (3, 30)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    runtime
}

/// The values of the named columns, one text per row.
fn answer(runtime: &RedDBRuntime, sql: &str, columns: &[&str]) -> Vec<String> {
    let result = runtime.execute_query(sql).expect(sql).result;
    result
        .records
        .iter()
        .map(|row| {
            let values: Vec<String> = columns
                .iter()
                .map(|column| match row.get(column) {
                    Some(Value::Integer(value)) => value.to_string(),
                    Some(Value::Text(value)) => value.to_string(),
                    other => format!("{other:?}"),
                })
                .collect();
            values.join(" ")
        })
        .collect()
}

#[test]
fn the_column_list_names_the_columns() {
    let runtime = runtime();
    for (sql, columns, expected) in [
        (
            "WITH q (x) AS (SELECT id FROM wa) SELECT x FROM q ORDER BY x",
            &["x"][..],
            &["1", "2", "3"][..],
        ),
        (
            "WITH q (x, y) AS (SELECT id AS i, name FROM wa) SELECT q.y, q.x FROM q WHERE q.x > 1 ORDER BY x DESC",
            &["x", "y"],
            &["3 two", "2 two"],
        ),
        (
            "WITH q (x) AS (SELECT id FROM wa) SELECT * FROM q ORDER BY x",
            &["x"],
            &["1", "2", "3"],
        ),
        // The names of two columns change places.
        (
            "WITH q (name, id) AS (SELECT id, name FROM wa) SELECT name, id FROM q ORDER BY name",
            &["name", "id"],
            &["1 one", "2 two", "3 two"],
        ),
        // The clauses of the SELECT keep the meaning of their own names.
        (
            "WITH q (name) AS (SELECT id FROM wa ORDER BY name DESC, id DESC LIMIT 1) SELECT name FROM q",
            &["name"],
            &["3"],
        ),
        (
            "WITH q (what, times) AS (SELECT name, COUNT(*) FROM wa GROUP BY name) SELECT what, times FROM q ORDER BY what",
            &["what", "times"],
            &["one 1", "two 2"],
        ),
        (
            "WITH q (x) AS (SELECT id + 10 FROM wa) SELECT x FROM q ORDER BY x",
            &["x"],
            &["11", "12", "13"],
        ),
        // Fewer names than columns.
        (
            "WITH q (x) AS (SELECT id, name FROM wa) SELECT x, name FROM q ORDER BY x",
            &["x", "name"],
            &["1 one", "2 two", "3 two"],
        ),
        (
            "WITH q (x) AS (SELECT id FROM wa UNION SELECT m FROM wb) SELECT x FROM q ORDER BY x",
            &["x"],
            &["1", "2", "3", "20", "30"],
        ),
        (
            "WITH q (x) AS (SELECT id FROM wa) SELECT q.x AS a, wb.m AS b FROM q JOIN wb ON q.x = wb.n ORDER BY q.x",
            &["a", "b"],
            &["2 20", "3 30"],
        ),
        (
            "WITH q (x) AS (SELECT id FROM wa), r (y) AS (SELECT x FROM q WHERE x > 1) SELECT y FROM r ORDER BY y",
            &["y"],
            &["2", "3"],
        ),
        (
            "WITH q (x) AS (SELECT n FROM wb) SELECT id FROM wa WHERE id IN (SELECT x FROM q) ORDER BY id",
            &["id"],
            &["2", "3"],
        ),
        (
            "WITH RECURSIVE q (x) AS (SELECT id FROM wa) SELECT x FROM q ORDER BY x",
            &["x"],
            &["1", "2", "3"],
        ),
    ] {
        let got = answer(&runtime, sql, columns);
        assert_eq!(got, expected, "{sql}");
    }
}

#[test]
fn an_insert_stores_the_renamed_values() {
    let runtime = runtime();
    let sql = "WITH q (x) AS (SELECT id FROM wa) INSERT INTO wb (n) SELECT x FROM q";
    runtime.execute_query(sql).expect(sql);
    assert_eq!(
        answer(
            &runtime,
            "SELECT n FROM wb WHERE m IS NULL ORDER BY n",
            &["n"]
        ),
        ["1", "2", "3"]
    );
}

#[test]
fn a_column_list_that_does_not_fit_is_an_error() {
    let runtime = runtime();
    for (sql, expected) in [
        (
            "WITH q (x, y) AS (SELECT id FROM wa) SELECT x FROM q",
            "names 2 columns, but its SELECT has 1",
        ),
        (
            "WITH q (x) AS (SELECT * FROM wa) INSERT INTO wb (n) SELECT x FROM q",
            "instead of *",
        ),
    ] {
        let error = runtime.execute_query(sql).expect_err(sql).to_string();
        assert!(error.contains(expected), "{sql}: {error}");
    }
    assert_eq!(answer(&runtime, "SELECT n FROM wb", &["n"]).len(), 2);
}

#[test]
fn the_column_list_names_the_columns_of_a_join() {
    let runtime = runtime();
    let sql = "WITH q (a, b) AS (SELECT wa.id, wb.m FROM wa JOIN wb ON wa.id = wb.n) SELECT a, b FROM q ORDER BY a";
    assert_eq!(answer(&runtime, sql, &["a", "b"]), ["2 20", "3 30"]);
}
