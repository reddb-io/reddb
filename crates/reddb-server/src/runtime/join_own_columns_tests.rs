use super::*;

fn runtime(statements: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for sql in statements {
        runtime.execute_query(sql).expect(sql);
    }
    runtime
}

/// In `has`, `later` and `loose`, only the first row has an `email`.
fn people() -> RedDBRuntime {
    runtime(&[
        "CREATE TABLE people (n INT PRIMARY KEY, email TEXT)",
        "INSERT INTO people (n, email) VALUES (1, 'p1'), (2, 'p2')",
        "CREATE TABLE has (n INT PRIMARY KEY, email TEXT)",
        "INSERT INTO has (n, email) VALUES (1, 'own')",
        "INSERT INTO has (n) VALUES (2)",
        "CREATE TABLE later (n INT PRIMARY KEY)",
        "INSERT INTO later (n) VALUES (2)",
        "ALTER TABLE later ADD COLUMN email TEXT",
        "INSERT INTO later (n, email) VALUES (1, 'own')",
        "CREATE DOCUMENT loose",
        r#"INSERT INTO loose DOCUMENT VALUES ({"n":1,"email":"own"}), ({"n":2})"#,
        "CREATE TABLE link (n INT PRIMARY KEY)",
        "INSERT INTO link (n) VALUES (1), (2)",
    ])
}

fn cell(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => "-".into(),
        Some(Value::Integer(n) | Value::BigInt(n)) => n.to_string(),
        Some(Value::Float(n)) => n.to_string(),
        Some(Value::Text(text)) => text.to_string(),
        Some(other) => panic!("unexpected value {other:?}"),
    }
}

/// The rows as `1 own`, in order.
fn rows(runtime: &RedDBRuntime, sql: &str, columns: &[&str]) -> Vec<String> {
    let found = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut rows: Vec<_> = found
        .result
        .records
        .iter()
        .map(|row| {
            let cells: Vec<_> = columns.iter().map(|name| cell(row.get(name))).collect();
            cells.join(" ")
        })
        .collect();
    rows.sort();
    rows
}

#[test]
fn a_joined_row_reads_the_column_of_the_relation_it_names() {
    let runtime = people();
    for table in ["has", "later", "loose"] {
        for from in [
            format!("{table} o JOIN people p ON o.n = p.n"),
            format!("people p JOIN {table} o ON o.n = p.n"),
            format!("people p LEFT JOIN {table} o ON o.n = p.n"),
            format!("{table} o RIGHT JOIN people p ON o.n = p.n"),
            format!("{table} o FULL JOIN people p ON o.n = p.n"),
            format!("link l JOIN {table} o ON o.n = l.n JOIN people p ON o.n = p.n"),
            format!("people p JOIN link l ON l.n = p.n JOIN {table} o ON o.n = p.n"),
        ] {
            let read = |sql: String, columns: &[&str]| rows(&runtime, &sql, columns);
            assert_eq!(
                read(
                    format!("SELECT p.n AS n, o.email AS o, p.email AS p FROM {from}"),
                    &["n", "o", "p"]
                ),
                ["1 own p1", "2 - p2"],
                "{from}"
            );
            for (filter, expected) in [
                ("o.email IS NULL", "2"),
                ("o.email IS NOT NULL", "1"),
                ("o.email = 'own'", "1"),
                ("p.email = 'p2'", "2"),
                ("COALESCE(o.email, 'none') = 'none'", "2"),
            ] {
                assert_eq!(
                    read(
                        format!("SELECT p.n AS n FROM {from} WHERE {filter}"),
                        &["n"]
                    ),
                    [expected],
                    "{from} WHERE {filter}"
                );
            }
            assert!(
                read(
                    format!("SELECT p.n AS n FROM {from} WHERE o.email = p.email"),
                    &["n"]
                )
                .is_empty(),
                "{from}"
            );
            // A join of three tables can't be grouped.
            if from.contains("link") {
                continue;
            }
            assert_eq!(
                read(
                    format!("SELECT o.email AS o, COUNT(*) AS c FROM {from} GROUP BY o.email"),
                    &["o", "c"]
                ),
                ["- 1", "own 1"],
                "{from}"
            );
        }
    }
}

#[test]
fn a_write_chooses_its_rows_by_the_column_that_a_join_names() {
    let runtime = people();
    for table in ["has", "later", "loose"] {
        let join = format!("SELECT o.email FROM {table} o JOIN people p ON o.n = p.n");
        let fill = || {
            for sql in [
                "DROP TABLE IF EXISTS copies",
                "CREATE TABLE copies (n INT PRIMARY KEY, email TEXT)",
                "INSERT INTO copies (n, email) VALUES (1, 'own'), (2, 'p2'), (3, 'c')",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
        };
        let copies = || rows(&runtime, "SELECT n, email FROM copies", &["n", "email"]);
        fill();
        let sql = format!("DELETE FROM copies WHERE email IN ({join})");
        runtime.execute_query(&sql).expect(&sql);
        assert_eq!(copies(), ["2 p2", "3 c"], "{sql}");
        fill();
        let sql = format!("UPDATE copies SET email = 'x' WHERE email IN ({join})");
        runtime.execute_query(&sql).expect(&sql);
        assert_eq!(copies(), ["1 x", "2 p2", "3 c"], "{sql}");
        fill();
        let sql = format!("INSERT INTO copies (n, email) VALUES (2, 'x') ON CONFLICT (n) DO UPDATE SET email = 'x' WHERE copies.email IN ({join})");
        runtime.execute_query(&sql).expect(&sql);
        assert_eq!(copies(), ["1 own", "2 p2", "3 c"], "{sql}");
        let sql = format!("INSERT INTO copies (n, email) SELECT p.n + 10, o.email FROM people p JOIN {table} o ON o.n = p.n");
        runtime.execute_query(&sql).expect(&sql);
        assert_eq!(
            copies(),
            ["1 own", "11 own", "12 -", "2 p2", "3 c"],
            "{sql}"
        );
    }
}

/// The two tables of a join can be the same one.
#[test]
fn a_table_beside_itself_keeps_its_own_values() {
    let runtime = people();
    for table in ["has", "loose"] {
        let sql = format!("SELECT {table}.n AS n, {table}.email AS o, b.email AS b FROM {table} JOIN {table} b ON {table}.n <> b.n");
        assert_eq!(
            rows(&runtime, &sql, &["n", "o", "b"]),
            ["1 own -", "2 - own"],
            "{sql}"
        );
    }
}

#[test]
fn select_star_shows_no_name_that_the_join_added() {
    let runtime = people();
    let sql = "SELECT * FROM loose o JOIN link l ON o.n = l.n JOIN people p ON p.n = o.n WHERE o.email IS NULL";
    let found = runtime.execute_query(sql).expect(sql);
    assert_eq!(found.result.records.len(), 1);
    let names: Vec<_> = found.result.records[0]
        .column_names()
        .iter()
        .map(|name| name.to_string())
        .collect();
    assert!(
        !names
            .iter()
            .any(|name| name.contains("join_hidden") || name == "o.email"),
        "{names:?}"
    );
    // The table alone shows what its rows have.
    let sql = "SELECT * FROM has o JOIN people p ON o.n = p.n WHERE o.n = 2";
    assert_eq!(rows(&runtime, sql, &["email", "p.email"]), ["- p2"]);
}

/// The next join copies the rows of the first one. It must keep the names of a
/// written `SELECT` and of a table whose name begins with `_`.
#[test]
fn a_third_relation_keeps_the_values_of_the_first_two() {
    let runtime = people();
    runtime
        .execute_query("CREATE DOCUMENT _loose")
        .expect("create");
    runtime
        .execute_query("INSERT INTO _loose DOCUMENT VALUES ({\"n\": 1, \"email\": \"own\"})")
        .expect("insert");
    for (first, name) in [
        ("(SELECT n, email FROM has WHERE n = 1) o", "o"),
        ("(SELECT * FROM loose WHERE n = 1) AS o", "o"),
        ("_loose", "_loose"),
        ("_loose _o", "_o"),
    ] {
        for sql in [
            format!("SELECT {name}.email AS e, q.email AS p FROM link l JOIN {first} ON l.n = {name}.n JOIN people q ON q.n = {name}.n"),
            format!("SELECT {name}.email AS e, q.email AS p FROM {first} JOIN link l ON l.n = {name}.n JOIN people q ON q.n = {name}.n"),
        ] {
            assert_eq!(rows(&runtime, &sql, &["e", "p"]), ["own p1"], "{sql}");
        }
    }
}
