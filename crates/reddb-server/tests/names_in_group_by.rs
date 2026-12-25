//! A name in `GROUP BY` and `HAVING` is a column of the table first, and only
//! then a name of the `SELECT` list, as in PostgreSQL. `ORDER BY` is the other
//! way round (B-984).

use reddb_server::{RedDBOptions, RedDBRuntime};

const ROWS: [(i64, &str, i64); 4] = [
    (1, "ana", 10),
    (2, "Ana", 20),
    (3, "bob", 30),
    (4, "ana", 40),
];

/// PostgreSQL 18 gives the same answers. `{t}` is a table or documents. An
/// answer in the order of its rows has an `ORDER BY`.
const LIKE_POSTGRES: &[(&str, &[&str])] = &[
    ("SELECT UPPER(name) AS name, COUNT(*) AS n FROM {t} GROUP BY name", &["ANA 1", "ANA 2", "BOB 1"]),
    ("SELECT UPPER(name) AS u, COUNT(*) AS n FROM {t} GROUP BY u", &["ANA 3", "BOB 1"]),
    ("SELECT UPPER(name) AS u, COUNT(*) AS n FROM {t} GROUP BY name", &["ANA 1", "ANA 2", "BOB 1"]),
    ("SELECT COUNT(*) AS n, UPPER(name) AS u FROM {t} GROUP BY name", &["1 ANA", "1 BOB", "2 ANA"]),
    ("SELECT UPPER(name) || '!' AS u, COUNT(*) AS n FROM {t} GROUP BY UPPER(name)", &["ANA! 3", "BOB! 1"]),
    ("SELECT t.name AS name, COUNT(*) AS n FROM {t} t GROUP BY name", &["Ana 1", "ana 2", "bob 1"]),
    ("SELECT name AS a, UPPER(t.name) AS b FROM {t} t GROUP BY name", &["Ana ANA", "ana ANA", "bob BOB"]),
    ("SELECT v % 20 AS v, COUNT(*) AS n FROM {t} GROUP BY v", &["0 1", "0 1", "10 1", "10 1"]),
    ("SELECT id % 2 AS odd, SUM(v) AS s FROM {t} GROUP BY odd", &["0 60", "1 40"]),
    ("SELECT MAX(v) AS name, COUNT(*) AS n FROM {t} GROUP BY name HAVING UPPER(name) = 'ANA'", &["20 1", "40 2"]),
    ("SELECT UPPER(name) AS name, COUNT(*) AS n FROM {t} GROUP BY name HAVING name = 'Ana'", &["ANA 1"]),
    ("SELECT UPPER(name) AS name, COUNT(*) AS n FROM {t} GROUP BY name HAVING name LIKE 'a%'", &["ANA 2"]),
    ("SELECT UPPER(name) AS name, COUNT(*) AS n FROM {t} GROUP BY name HAVING NOT (name IN ('ana', 'bob'))", &["ANA 1"]),
    ("SELECT UPPER(name) AS u, COUNT(*) AS n FROM {t} GROUP BY name HAVING name > 'an' AND COUNT(*) > 1", &["ANA 2"]),
    ("SELECT name, COUNT(*) AS n FROM {t} t GROUP BY name HAVING t.name = 'ana'", &["ana 2"]),
    // The aggregate has the name of the column.
    ("SELECT name, MAX(v) AS v FROM {t} GROUP BY name HAVING MAX(v) > 20", &["ana 40", "bob 30"]),
    ("SELECT MIN(name) AS name, COUNT(*) AS n FROM {t} GROUP BY name HAVING name <> 'bob'", &["Ana 1", "ana 2"]),
    // ORDER BY takes the name of the SELECT list first.
    ("SELECT MAX(v) AS name, COUNT(*) AS n FROM {t} GROUP BY name ORDER BY name DESC", &["40 2", "30 1", "20 1"]),
    ("SELECT MIN(id) AS name, UPPER(name) AS id FROM {t} GROUP BY name ORDER BY id DESC, name", &["3 BOB", "1 ANA", "2 ANA"]),
    ("SELECT UPPER(name) AS name, MAX(v) AS m FROM {t} GROUP BY name ORDER BY name DESC, m DESC", &["BOB 30", "ANA 40", "ANA 20"]),
    // A query in FROM has only the columns that it names.
    ("SELECT UPPER(who) AS name, COUNT(*) AS n FROM (SELECT name AS who, v FROM {t}) q GROUP BY name", &["ANA 3", "BOB 1"]),
    ("SELECT UPPER(who) AS who, COUNT(*) AS n FROM (SELECT name AS who, v FROM {t}) q GROUP BY who", &["ANA 1", "ANA 2", "BOB 1"]),
    ("SELECT v % 20 AS x, COUNT(*) AS n FROM (SELECT v, name AS x FROM {t}) q GROUP BY v, x HAVING x = 'bob'", &["10 1"]),
];

/// The SELECT list does not read `name` here. A table says that it has that
/// column, so it counts, as in PostgreSQL. Documents don't say it.
const NOT_READ: &str = "SELECT 'x' AS name, COUNT(*) AS n FROM {t} GROUP BY name";

/// PostgreSQL 18 refuses these too, because the column is not grouped.
const REFUSED: &[&str] = &[
    "SELECT UPPER(name) AS u, name || CAST(id AS TEXT) AS name FROM {t} GROUP BY name",
    "SELECT name, MAX(id) AS top FROM {t} GROUP BY name HAVING id > 1",
    "SELECT name, COUNT(*) AS n FROM {t} t GROUP BY name HAVING t.v > 20",
    "SELECT UPPER(name) AS u, v FROM {t} GROUP BY name",
];

/// PostgreSQL refuses these. Where the column of the table can't be meant,
/// because it is not grouped, RedDB takes the name of the SELECT list.
const ONLY_HERE: &[(&str, &[&str])] = &[
    (
        "SELECT name, SUM(v) AS v FROM {t} GROUP BY name HAVING v > 20",
        &["ana 50", "bob 30"],
    ),
    (
        "SELECT MIN(id) AS id FROM {t} HAVING id > 0",
        &["1"],
    ),
    (
        "SELECT UPPER(name) AS id, COUNT(*) AS n FROM {t} GROUP BY name HAVING id = 'ANA'",
        &["ANA 1", "ANA 2"],
    ),
    (
        "SELECT id % 2 AS name, COUNT(*) AS n FROM {t} GROUP BY name",
        &["0 2", "1 2"],
    ),
    ("SELECT name, SUM(v) AS total FROM {t} GROUP BY name HAVING total > 25", &["ana 50", "bob 30"]),
    ("SELECT UPPER(name) AS u, SUM(v) AS total FROM {t} GROUP BY u HAVING u = 'ANA' AND total > 60", &["ANA 70"]),
    ("SELECT who, SUM(v) AS id FROM listed GROUP BY who HAVING id > 25", &["ana 50", "bob 30"]),
    ("SELECT UPPER(who) AS id, SUM(v) AS n FROM listed GROUP BY id", &["ANA 70", "BOB 30"]),
];

fn runtime(kind: &str) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let run = |sql: &str| {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    };
    match kind {
        "table" => run("CREATE TABLE people (id INTEGER, name TEXT, v INTEGER)"),
        _ => run("CREATE DOCUMENT people"),
    }
    for (id, name, v) in ROWS {
        if kind == "table" {
            run(&format!(
                "INSERT INTO people (id, name, v) VALUES ({id}, '{name}', {v})"
            ));
        } else {
            run(&format!(
                r#"INSERT INTO people DOCUMENT VALUES ({{"id":{id},"name":"{name}","v":{v}}})"#
            ));
        }
    }
    run("CREATE VIEW listed AS SELECT name AS who, v FROM people");
    runtime
}

fn rows(runtime: &RedDBRuntime, sql: &str) -> Result<Vec<String>, String> {
    let answer = runtime
        .execute_query(sql)
        .map_err(|error| error.to_string())?
        .result;
    let mut rows: Vec<String> = answer
        .records
        .iter()
        .map(|record| {
            let values = answer.columns.iter().map(|column| {
                let value = record
                    .get(column)
                    .map_or_else(|| "missing".to_string(), |value| value.plain_text());
                value.strip_suffix(".0").unwrap_or(&value).to_string()
            });
            values.collect::<Vec<_>>().join(" ")
        })
        .collect();
    if !sql.contains("ORDER BY") {
        rows.sort();
    }
    Ok(rows)
}

fn check(kind: &str) {
    let runtime = runtime(kind);
    let mut wrong = Vec::new();
    let not_read: &[&str] = if kind == "table" {
        &["x 1", "x 1", "x 2"]
    } else {
        &["x 4"]
    };
    for (sql, expected) in LIKE_POSTGRES
        .iter()
        .chain(ONLY_HERE)
        .chain(&[(NOT_READ, not_read)])
    {
        let sql = sql.replace("{t}", "people");
        let answer = rows(&runtime, &sql);
        if answer.as_ref().ok().is_none_or(|rows| rows != expected) {
            wrong.push(format!("{sql}\n    {answer:?}, not {expected:?}"));
        }
    }
    for sql in REFUSED {
        let sql = sql.replace("{t}", "people");
        let answer = rows(&runtime, &sql);
        if !matches!(&answer, Err(error) if error.contains("must appear in GROUP BY") || error.contains("must be an aggregate"))
        {
            wrong.push(format!("{sql}\n    {answer:?}, not refused"));
        }
    }
    assert!(wrong.is_empty(), "{kind}:\n{}", wrong.join("\n"));
}

#[test]
fn a_name_is_a_column_of_the_table_first() {
    check("table");
}

/// Documents declare no fields: a name that the SELECT list reads is one.
#[test]
fn a_name_is_a_field_of_the_documents_first() {
    check("documents");
}

/// The answer has the columns of the SELECT list, also without a group.
#[test]
fn the_columns_follow_the_select_list() {
    let runtime = runtime("table");
    for condition in ["", "WHERE id > 100"] {
        let sql =
            format!("SELECT COUNT(*) AS n, UPPER(name) AS u FROM people {condition} GROUP BY name");
        let answer = runtime.execute_query(&sql).expect(&sql).result;
        assert_eq!(answer.columns, ["n", "u"], "{sql}");
    }
}
