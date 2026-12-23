//! A SELECT over a view gives the rows that it gives over a table with the same
//! rows, or an error (B-350).

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

/// The rows that `base` and `s` hold.
const SETUP: &[&str] = &[
    "CREATE TABLE base (o_id INT, note TEXT, n INT, hidden TEXT)",
    "INSERT INTO base (o_id, note, n, hidden) VALUES (7, 'c', 1, 'h1'), (8, 'a', 2, 'h2'), (9, 'b', 3, 'h3'), (10, 'b', 3, 'h4')",
    "CREATE TABLE s (id INT, w INT)",
    "INSERT INTO s (id, w) VALUES (1, 7), (2, 9), (3, 11)",
];

/// A name, the columns and rows of the table to compare with, and the view.
const VIEWS: &[(&str, &str, &str, &str)] = &[
    ("plain", "o_id INT, note TEXT, n INT", "(8, 'a', 2), (9, 'b', 3), (10, 'b', 3)", "SELECT o_id, note, n FROM base WHERE o_id > 7"),
    ("star", "o_id INT, note TEXT, n INT, hidden TEXT", "(7, 'c', 1, 'h1'), (8, 'a', 2, 'h2'), (9, 'b', 3, 'h3'), (10, 'b', 3, 'h4')", "SELECT * FROM base"),
    ("alias", "o_id INT, n INT", "(9, 3), (10, 3)", "SELECT b.o_id, b.n FROM base b WHERE b.n > 2"),
    ("renamed", "o_id INT, n INT", "(1, 7), (2, 8), (3, 9), (3, 10)", "SELECT n AS o_id, o_id AS n FROM base"),
    ("computed", "o_id INT, n INT", "(7, 2), (8, 4), (9, 6), (10, 6)", "SELECT o_id, n * 2 AS n FROM base"),
    ("sorted", "o_id INT, note TEXT, n INT", "(10, 'b', 3), (9, 'b', 3), (8, 'a', 2), (7, 'c', 1)", "SELECT o_id, note, n FROM base ORDER BY o_id DESC"),
    ("group", "o_id INT, note TEXT, n INT", "(7, 'c', 1), (8, 'a', 1), (9, 'b', 2)", "SELECT MIN(o_id) AS o_id, note, COUNT(*) AS n FROM base GROUP BY note"),
    ("having", "o_id INT, note TEXT, n INT", "(9, 'b', 2)", "SELECT MIN(b.o_id) AS o_id, b.note, COUNT(*) AS n FROM base b GROUP BY b.note HAVING COUNT(*) > 1"),
    ("distinct", "o_id INT, n INT", "(7, 1), (8, 2), (9, 3)", "SELECT DISTINCT n + 6 AS o_id, n FROM base"),
    ("limit", "o_id INT, n INT", "(10, 3), (9, 3), (8, 2)", "SELECT o_id, n FROM base ORDER BY o_id DESC LIMIT 3"),
    ("window", "o_id INT, n INT", "(7, 1), (8, 2), (9, 3), (10, 4)", "SELECT o_id, ROW_NUMBER() OVER (ORDER BY o_id) AS n FROM base"),
    ("nested", "o_id INT, n INT", "(9, 3), (10, 3)", "SELECT o_id, n FROM v_plain WHERE n > 2"),
    ("nested_group", "o_id INT, note TEXT, n INT", "(9, 'b', 2)", "SELECT o_id, note, n FROM v_group WHERE n > 1"),
    ("exists", "o_id INT, n INT", "(7, 1), (8, 2), (9, 3), (10, 3)", "SELECT o_id, n FROM base WHERE EXISTS (SELECT 1 FROM s WHERE s.id = base.n)"),
    ("scalar", "o_id INT, n INT", "(7, 11), (8, 11), (9, 11), (10, 11)", "SELECT o_id, (SELECT MAX(w) FROM s) AS n FROM base"),
    ("join", "o_id INT, n INT", "(7, 1), (9, 3)", "SELECT b.o_id AS o_id, b.n AS n FROM base b JOIN s ON s.w = b.o_id"),
    ("join_names", "o_id INT, n INT", "(7, 1), (9, 3)", "SELECT b.o_id, b.n FROM base b JOIN s ON s.w = b.o_id"),
    ("union", "o_id INT, n INT", "(7, 1), (10, 3)", "SELECT o_id, n FROM base WHERE o_id = 7 UNION ALL SELECT o_id, n FROM base WHERE o_id = 10"),
];

/// `{}` is the view or the table.
const SELECTS: &[&str] = &[
    "SELECT * FROM {}",
    "SELECT * FROM {} y",
    "SELECT * FROM {} WHERE n > 2",
    "SELECT * FROM {} WHERE {}.n > 2",
    "SELECT * FROM {} y WHERE y.n > 2",
    "SELECT * FROM {} WHERE n > 2 AND n < 9 OR n = 1",
    "SELECT * FROM {} WHERE n * 2 > 5",
    "SELECT * FROM {} WHERE o_id = 9 AND n > 1",
    "SELECT * FROM {} WHERE n BETWEEN 2 AND 3",
    "SELECT * FROM {} WHERE note LIKE 'b%'",
    "SELECT * FROM {} LIMIT 1",
    "SELECT * FROM {} OFFSET 1",
    "SELECT * FROM {} LIMIT 2 OFFSET 2",
    "SELECT * FROM {} WHERE n > 1 LIMIT 1",
    "SELECT * FROM {} ORDER BY n DESC, o_id",
    "SELECT * FROM {} ORDER BY n DESC, o_id LIMIT 1",
    "SELECT * FROM {} y WHERE y.n > 1 ORDER BY y.n, y.o_id LIMIT 2 OFFSET 1",
    "SELECT n FROM {}",
    "SELECT {}.n FROM {}",
    "SELECT y.n FROM {} y",
    "SELECT n AS x FROM {}",
    "SELECT n + 1 AS x FROM {}",
    "SELECT CASE WHEN n > 2 THEN 'big' ELSE 'small' END AS size FROM {}",
    "SELECT n FROM {} LIMIT 1",
    "SELECT n FROM {} WHERE n > 2 LIMIT 1",
    "SELECT n AS x FROM {} WHERE n > 2 ORDER BY x DESC",
    "SELECT n AS o_id FROM {} ORDER BY o_id DESC",
    "SELECT n + 1 AS x FROM {} ORDER BY x DESC LIMIT 2",
    "SELECT DISTINCT n FROM {}",
    "SELECT DISTINCT n FROM {} ORDER BY n DESC LIMIT 1 OFFSET 1",
    "SELECT DISTINCT ON (n) n FROM {} ORDER BY n",
    "SELECT COUNT(*) AS c FROM {}",
    "SELECT COUNT(*) FROM {}",
    "SELECT COUNT(*) AS c FROM {} WHERE n > 2",
    "SELECT COUNT(DISTINCT n) AS c FROM {}",
    "SELECT SUM(n) AS c, MAX(n) AS m FROM {} WHERE n > 1",
    "SELECT SUM({}.n) AS c FROM {}",
    "SELECT MIN(y.n) AS c FROM {} y",
    "SELECT MAX(n) AS c FROM {} WHERE n > 100",
    "SELECT n, COUNT(*) AS c FROM {} GROUP BY n",
    "SELECT y.n, COUNT(*) AS c FROM {} y GROUP BY y.n",
    "SELECT n AS x, COUNT(*) AS c FROM {} GROUP BY x",
    "SELECT n, COUNT(*) AS c FROM {} GROUP BY n HAVING COUNT(*) > 1",
    "SELECT n, COUNT(*) AS c FROM {} GROUP BY n ORDER BY c DESC, n LIMIT 1",
    "SELECT n, COUNT(*) AS c FROM {} GROUP BY ROLLUP(n)",
    "SELECT n, ROW_NUMBER() OVER (ORDER BY o_id) AS r FROM {} ORDER BY r DESC",
    "SELECT * FROM {} WHERE n IN (SELECT id FROM s)",
    "SELECT COUNT(*) AS c FROM {} WHERE n IN (SELECT id FROM s)",
    "SELECT id FROM s WHERE id IN (SELECT n FROM {})",
    "SELECT id FROM s WHERE id = (SELECT MAX(n) FROM {})",
    "SELECT n FROM {} UNION SELECT id FROM s",
    "SELECT n FROM (SELECT n FROM {}) q WHERE n > 1",
    "SELECT * FROM {} WHERE EXISTS (SELECT 1 FROM s WHERE s.id = {}.n)",
    "SELECT n FROM {} WHERE EXISTS (SELECT 1 FROM s WHERE s.id = n)",
    "SELECT COUNT(*) AS c FROM {} y WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.id = y.n)",
    "SELECT n, COUNT(*) AS c FROM {} WHERE EXISTS (SELECT 1 FROM s WHERE s.id = n) AND n IN (SELECT id FROM s) GROUP BY n ORDER BY n",
    "SELECT n, (SELECT MAX(w) FROM s WHERE s.id = {}.n) AS x FROM {}",
    "SELECT id FROM s WHERE EXISTS (SELECT 1 FROM {} WHERE {}.n = s.id)",
    "SELECT nope FROM {}",
    "SELECT * FROM {} WHERE nope = 1",
];

const JOINS: &[&str] = &[
    "SELECT s.id FROM s JOIN {} ON s.id = {}.n",
    "SELECT s.id, {}.n FROM s JOIN {} ON s.id = {}.n",
    "SELECT s.id, y.n FROM s JOIN {} y ON s.id = y.n",
    "SELECT y.n FROM {} y JOIN s ON s.id = y.n",
    "SELECT s.id, n FROM s JOIN {} ON s.id = n",
    "SELECT s.id FROM s JOIN {} y ON s.id = y.n WHERE y.n > 1",
    "SELECT s.id, y.n FROM s LEFT JOIN {} y ON s.id = y.n",
    "SELECT s.id, y.n FROM s JOIN {} y ON s.id = y.n ORDER BY y.n DESC, s.id",
    "SELECT COUNT(*) AS c FROM s JOIN {} y ON s.id = y.n",
    "SELECT y.n, COUNT(*) AS c FROM s JOIN {} y ON s.id = y.n GROUP BY y.n",
    "SELECT s.id, y.n FROM s CROSS JOIN {} y",
    "SELECT * FROM s JOIN {} y ON s.id = y.n",
    "SELECT * FROM {} y JOIN s ON s.id = y.n",
];

fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in SETUP {
        run(&runtime, sql);
    }
    for (name, columns, rows, view) in VIEWS {
        run(&runtime, &format!("CREATE TABLE t_{name} ({columns})"));
        let names: Vec<&str> = columns
            .split(", ")
            .filter_map(|column| column.split(' ').next())
            .collect();
        let names = names.join(", ");
        run(
            &runtime,
            &format!("INSERT INTO t_{name} ({names}) VALUES {rows}"),
        );
        run(&runtime, &format!("CREATE VIEW v_{name} AS {view}"));
    }
    runtime
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

/// The rows without the columns that every table has, in order if `select` asks
/// for one.
fn answer(
    runtime: &RedDBRuntime,
    select: &str,
    sql: &str,
    params: &[Value],
) -> Result<Vec<String>, String> {
    const OWN: &[&str] = &[
        "o_id", "note", "n", "hidden", "id", "w", "x", "c", "m", "r", "size", "nope", "count",
    ];
    let result = if params.is_empty() {
        runtime.execute_query(sql)
    } else {
        runtime.execute_query_with_params(sql, params)
    };
    let result = result.map_err(|error| error.to_string())?;
    // A grouped row also has its key when the SELECT leaves it out, with and
    // without a view.
    let shows_note = select.contains("*") || select.contains("note");
    let last = |name: &str| name.rsplit('.').next().unwrap_or(name).to_string();
    let columns: Vec<String> = result.result.columns.iter().map(|c| last(c)).collect();
    let mut rows: Vec<String> = result
        .result
        .records
        .iter()
        .map(|record| {
            let mut fields: Vec<String> = record
                .iter_fields()
                .map(|(name, value)| (last(name), value))
                .filter(|(name, _)| columns.is_empty() || columns.contains(name))
                .filter(|(name, _)| name != "note" || shows_note)
                .filter(|(name, _)| {
                    OWN.contains(&name.to_lowercase().as_str()) || name.contains('(')
                })
                .map(|(name, value)| format!("{name}={value}"))
                .collect();
            fields.sort();
            // The key of a group is there with and without its table's name.
            fields.dedup();
            fields.join(" ")
        })
        .collect();
    if !select.contains("ORDER BY") || select.contains("DISTINCT ON") {
        rows.sort();
    }
    Ok(rows)
}

/// Without ORDER BY, LIMIT may keep any rows.
fn count(rows: &[String]) -> Vec<String> {
    let names = |row: &String| {
        let fields = row.split(' ').map(|field| field.split('=').next());
        format!("{:?}", fields.collect::<Vec<_>>())
    };
    rows.iter().map(names).collect()
}

/// Runs `select` over each view and over its table. The first list has the wrong
/// answers, the second one the statements that RedDB refuses.
fn compare(
    runtime: &RedDBRuntime,
    selects: &[&str],
    params: &[Value],
) -> (Vec<String>, Vec<String>) {
    let (mut wrong, mut refused) = (Vec::new(), Vec::new());
    for (name, ..) in VIEWS {
        for select in selects {
            let table = select.replace("{}", &format!("t_{name}"));
            let table = answer(runtime, select, &table, params);
            let sql = select.replace("{}", &format!("v_{name}"));
            let got = answer(runtime, select, &sql, params);
            let same = match (&table, &got) {
                (Ok(table), Ok(got)) => {
                    let any_rows = (select.contains("LIMIT") || select.contains("OFFSET"))
                        && !select.contains("ORDER BY");
                    table == got || any_rows && count(table) == count(got)
                }
                (Err(_), Err(_)) => true,
                (Ok(_), Err(_)) => {
                    // EXISTS reads a collection only.
                    if !select.contains("EXISTS (SELECT 1 FROM {}") {
                        refused.push(sql);
                    }
                    continue;
                }
                (Err(_), Ok(_)) => false,
            };
            if !same {
                wrong.push(format!(
                    "{sql}
    table {table:?}
    view  {got:?}"
                ));
            }
        }
    }
    println!(
        "refused
{}",
        refused.join(
            "
"
        )
    );
    (wrong, refused)
}

fn assert_none(wrong: Vec<String>) {
    assert!(
        wrong.is_empty(),
        "{} differ
{}",
        wrong.len(),
        wrong.join(
            "
"
        )
    );
}

#[test]
fn a_select_over_a_view_is_right_or_refused() {
    let (wrong, refused) = compare(&runtime(), SELECTS, &[]);
    assert_none(wrong);
    // A view that only filters and picks columns works like a table.
    let simple = ["v_plain", "v_star", "v_alias", "v_nested"];
    let names = |sql: &String| {
        let words = sql.split(|c: char| !c.is_alphanumeric() && c != '_');
        words.into_iter().any(|word| simple.contains(&word))
    };
    // Refused there too: a column that the view doesn't have, and GROUP BY the
    // name of an output column.
    let has_note = |sql: &str| sql.contains("v_plain") || sql.contains("v_star");
    let refusable = |sql: &String| {
        sql.contains("nope")
            || sql.ends_with("GROUP BY x")
            || sql.contains("note") && !has_note(sql)
    };
    let refused = refused
        .into_iter()
        .filter(|sql| names(sql) && !refusable(sql));
    assert_none(refused.collect());
}

#[test]
fn a_join_with_a_view_is_right_or_refused() {
    let (wrong, refused) = compare(&runtime(), JOINS, &[]);
    assert_none(wrong);
    let simple = [
        "v_plain ",
        "v_star ",
        "v_alias ",
        "v_nested ",
        "v_sorted ",
        "v_limit ",
    ];
    let names = |sql: &String| simple.iter().any(|name| sql.contains(name));
    assert_none(refused.into_iter().filter(names).collect());
}

/// These read the view by its name, so applications may use them today.
#[test]
fn what_other_views_can_answer_still_works() {
    let (runtime, columns) = (runtime(), "SELECT n FROM {}");
    for (select, names) in [
        ("SELECT * FROM {}", "renamed computed sorted group having distinct limit window exists scalar join join_names union"),
        (columns, "renamed computed sorted group having distinct limit window exists scalar join join_names union"),
        ("SELECT n AS x FROM {}", "renamed computed sorted group having distinct limit window exists scalar join join_names union"),
        ("SELECT o_id, n FROM {}", "distinct union"),
        ("SELECT n FROM {} WHERE o_id > 7", "distinct union"),
        ("SELECT y.n AS x FROM {} y WHERE y.n > 1", "distinct union"),
        ("SELECT * FROM {} WHERE n IN (SELECT id FROM s)", "distinct union"),
        ("SELECT n FROM (SELECT n FROM {}) q WHERE n > 1", "distinct union"),
        ("SELECT n FROM {} LIMIT 1", "renamed computed sorted group having distinct limit window exists scalar union"),
        ("SELECT * FROM {} LIMIT 2 OFFSET 1", "renamed computed sorted group having distinct limit window exists scalar union"),
        ("SELECT * FROM {} WHERE n = 3", "distinct union exists sorted"),
        ("SELECT * FROM {} WHERE o_id = 9", "computed union exists scalar"),
        ("SELECT * FROM {} WHERE note LIKE 'b%'", "group having sorted"),
        ("SELECT note, n FROM {} WHERE note = 'b'", "group having sorted"),
        ("SELECT s.id FROM s JOIN {} y ON s.w = y.o_id", "computed scalar window"),
        ("SELECT s.id FROM s JOIN {} y ON s.id = y.n", "renamed computed window"),
        ("SELECT s.id FROM s LEFT JOIN {} ON s.id = {}.n WHERE s.w > 7 ORDER BY s.id DESC", "renamed computed window"),
        ("SELECT COUNT(*) AS c FROM s JOIN {} y ON s.id = y.n", "renamed computed window"),
        ("SELECT b.o_id FROM base b JOIN {} y ON b.n = y.n", "renamed computed window"),
        ("SELECT * FROM s JOIN {} y ON s.id = y.n", "renamed computed window"),
        ("SELECT s.id, n FROM s JOIN {} ON s.id = n", "join union"),
        ("SELECT * FROM s JOIN {} y ON s.id = y.n", "join"),
    ] {
        for name in names.split(' ') {
            let table = answer(&runtime, select, &select.replace("{}", &format!("t_{name}")), &[]);
            let sql = select.replace("{}", &format!("v_{name}"));
            let got = answer(&runtime, select, &sql, &[]);
            let same = match (&table, &got) {
                (Ok(table), Ok(got)) if select.contains("LIMIT") => count(table) == count(got),
                (table, got) => table == got,
            };
            assert!(table.is_ok() && same, "{sql}: {got:?}, not {table:?}");
        }
    }
}

#[test]
fn values_reach_a_select_over_a_view() {
    let selects = [
        "SELECT * FROM {} WHERE n > $1",
        "SELECT n FROM {} WHERE {}.n > $1 ORDER BY n",
        "SELECT COUNT(*) AS c FROM {} WHERE n > $1",
        "SELECT * FROM {} LIMIT $1",
        "SELECT n FROM {} ORDER BY n LIMIT $1",
        "SELECT n, COUNT(*) AS c FROM {} GROUP BY n HAVING COUNT(*) >= $1",
    ];
    let runtime = runtime();
    for value in [1, 2] {
        assert_none(compare(&runtime, &selects, &[Value::Integer(value)]).0);
    }
}

#[test]
fn a_view_does_not_give_the_columns_it_leaves_out() {
    let runtime = runtime();
    for name in ["plain", "alias", "computed", "sorted", "limit", "nested"] {
        for select in [
            "SELECT hidden FROM {}",
            "SELECT {}.hidden FROM {}",
            "SELECT hidden AS x FROM {} WHERE n > 1",
            "SELECT MAX(hidden) AS m FROM {}",
            "SELECT * FROM {} WHERE hidden = 'h3'",
            "SELECT n FROM {} WHERE hidden = 'h3'",
            "SELECT COUNT(*) AS c FROM {} WHERE hidden = 'h3'",
        ] {
            let sql = select.replace("{}", &format!("v_{name}"));
            let rows = answer(&runtime, &sql, &sql, &[]);
            let found = rows
                .iter()
                .flatten()
                .any(|row| row.contains("=h") || select.contains("WHERE hidden") && row != "c=0");
            assert!(!found, "{sql}: {rows:?}");
        }
    }
}

#[test]
fn a_write_reads_the_rows_of_the_view() {
    let runtime = runtime();
    run(&runtime, "CREATE TABLE kept (n INT)");
    for (select, rows) in [
        ("SELECT COUNT(*) AS n FROM v_plain", vec!["n=3"]),
        ("SELECT n FROM v_plain ORDER BY n LIMIT 1", vec!["n=2"]),
        ("SELECT n FROM v_computed", vec!["n=2", "n=4", "n=6", "n=6"]),
        ("SELECT n FROM v_join_names", vec!["n=1", "n=3"]),
    ] {
        run(&runtime, "DELETE FROM kept");
        run(&runtime, &format!("INSERT INTO kept (n) {select}"));
        let kept = answer(&runtime, "SELECT n FROM kept", "SELECT n FROM kept", &[]).expect("rows");
        assert_eq!(kept, rows, "{select}");
    }
    for sql in [
        "INSERT INTO kept (n) SELECT COUNT(*) FROM v_group",
        "DELETE FROM kept WHERE n IN (SELECT MAX(n) FROM v_group)",
    ] {
        let error = runtime.execute_query(sql).expect_err(sql).to_string();
        assert!(error.contains("the view 'v_group'"), "{sql}: {error}");
    }
    run(
        &runtime,
        "DELETE FROM kept WHERE n IN (SELECT n FROM v_plain WHERE n > 2)",
    );
    let kept = answer(&runtime, "SELECT n FROM kept", "SELECT n FROM kept", &[]).expect("rows");
    assert_eq!(kept, ["n=1"]);
}

/// The scan of a nested SELECT has no EXISTS, so these gave no rows at all.
#[test]
fn exists_in_a_nested_select_is_refused() {
    let runtime = runtime();
    for sql in [
        "SELECT id FROM s WHERE id IN (SELECT n FROM base WHERE EXISTS (SELECT 1 FROM s))",
        "SELECT n FROM (SELECT n FROM base WHERE EXISTS (SELECT 1 FROM s WHERE s.id = base.n)) q",
        "WITH q AS (SELECT n FROM base WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.w = base.n)) SELECT n FROM q",
        "SELECT s.id FROM (SELECT n FROM base WHERE EXISTS (SELECT 1 FROM s)) q JOIN s ON s.id = q.n",
        "UPDATE s SET w = 0 WHERE id IN (SELECT n FROM base WHERE EXISTS (SELECT 1 FROM s))",
        "DELETE FROM s WHERE id NOT IN (SELECT n FROM base WHERE EXISTS (SELECT 1 FROM s))",
        "DELETE FROM s WHERE id IN (SELECT s.id FROM s JOIN base b ON b.n = s.id WHERE s.id NOT IN (SELECT n FROM base WHERE EXISTS (SELECT 1 FROM s)))",
    ] {
        let error = runtime.execute_query(sql).expect_err(sql).to_string();
        assert!(error.contains("EXISTS in the WHERE"), "{sql}: {error}");
    }
    let rows = answer(&runtime, "", "SELECT id, w FROM s", &[]);
    assert_eq!(rows.expect("rows"), ["id=1 w=7", "id=2 w=9", "id=3 w=11"]);
}

#[test]
fn a_join_with_a_view_keeps_the_rows_that_a_policy_allows() {
    let runtime = runtime();
    for sql in [
        "CREATE TABLE notes (id INT, note TEXT, lvl INT)",
        "INSERT INTO notes (id, note, lvl) VALUES (1, 'a', 5), (2, 'b', 9), (3, 'c', 5)",
        "CREATE POLICY low ON notes USING (lvl < 9)",
        "ALTER TABLE notes ENABLE ROW LEVEL SECURITY",
        "CREATE VIEW v_notes AS SELECT id, note FROM notes",
        "CREATE VIEW v_whole AS SELECT * FROM notes",
        "CREATE VIEW v_other AS SELECT id, note, id AS lvl FROM notes",
        "CREATE VIEW v_ids AS SELECT id AS n FROM notes",
        "CREATE TABLE o (id INT, lvl INT)",
        "INSERT INTO o (id, lvl) VALUES (1, 5), (2, 5), (3, 5)",
    ] {
        run(&runtime, sql);
    }
    for side in ["notes", "v_whole", "v_notes", "v_other"] {
        for (sql, rows) in [
            (
                "SELECT s.id, y.note FROM s JOIN {} y ON s.id = y.id",
                ["id=1 note='a'", "id=3 note='c'"],
            ),
            (
                "SELECT o.lvl AS x, y.id FROM o JOIN {} y ON o.id = y.id",
                ["id=1 x=5", "id=3 x=5"],
            ),
        ] {
            let sql = sql.replace("{}", side);
            assert_eq!(
                answer(&runtime, &sql, &sql, &[]).expect(&sql),
                rows,
                "{sql}"
            );
        }
    }
    for (sql, rows) in [
        (
            "SELECT s.id FROM s JOIN v_ids y ON s.id = y.n",
            ["id=1", "id=3"],
        ),
        (
            "SELECT s.id, n FROM s JOIN v_ids ON s.id = n",
            ["id=1 n=1", "id=3 n=3"],
        ),
        (
            "SELECT s.id FROM s JOIN v_ids ON s.id = n WHERE s.id IN (SELECT n FROM base)",
            ["id=1", "id=3"],
        ),
    ] {
        assert_eq!(answer(&runtime, sql, sql, &[]).expect(sql), rows, "{sql}");
    }
}

#[test]
fn an_error_says_which_column_the_view_does_not_have() {
    let runtime = runtime();
    for (sql, text) in [
        (
            "SELECT * FROM v_plain WHERE hidden = 'h3'",
            "the view 'v_plain' has no column 'hidden'",
        ),
        (
            "SELECT y.hidden FROM v_group y",
            "the view 'v_group' has no column 'hidden'",
        ),
        (
            "SELECT n AS x, COUNT(*) AS c FROM v_plain GROUP BY x",
            "GROUP BY 'x' over the view 'v_plain'",
        ),
    ] {
        let error = runtime.execute_query(sql).expect_err(sql).to_string();
        assert!(error.contains(text), "{sql}: {error}");
    }
}

#[test]
fn a_view_reads_columns_that_are_computed_on_read() {
    let runtime = runtime();
    for sql in [
        "CREATE TABLE prices (id INT, price INT, qty INT, total INT GENERATED ALWAYS AS (price * qty) VIRTUAL)",
        "INSERT INTO prices (id, price, qty) VALUES (1, 5, 2), (2, 7, 3)",
        "CREATE VIEW v_prices AS SELECT id, total AS n FROM prices",
        "CREATE VIEW v_top AS SELECT id, total FROM prices ORDER BY total DESC LIMIT 1",
    ] {
        run(&runtime, sql);
    }
    for (sql, rows) in [
        ("SELECT n FROM v_prices", vec!["n=10", "n=21"]),
        ("SELECT * FROM v_prices WHERE id > 1", vec!["id=2 n=21"]),
        ("SELECT total AS n FROM v_top", vec!["n=21"]),
    ] {
        let got = answer(&runtime, sql, sql, &[]);
        assert!(got.as_ref().is_ok_and(|got| *got == rows), "{sql}: {got:?}");
    }
}

#[test]
fn a_view_of_a_document_collection_keeps_its_paths() {
    let runtime = runtime();
    for sql in [
        "CREATE DOCUMENT docs",
        "INSERT INTO docs DOCUMENT VALUES ({\"id\": 1, \"a\": {\"n\": 5}})",
        "INSERT INTO docs DOCUMENT VALUES ({\"id\": 2, \"a\": {\"n\": 9}})",
        "CREATE VIEW v_docs AS SELECT * FROM docs",
        "CREATE VIEW v_paths AS SELECT id, a.n FROM docs",
        "CREATE VIEW v_path AS SELECT id, a.n AS n FROM docs",
    ] {
        run(&runtime, sql);
    }
    for (view, column) in [("v_docs", "a.n"), ("v_paths", "a.n"), ("v_path", "n")] {
        for select in [
            "SELECT {n} AS x FROM {t}",
            "SELECT id FROM {t} WHERE {n} > 5",
            "SELECT COUNT(*) AS c FROM {t} WHERE {n} > 5",
            "SELECT SUM({n}) AS c FROM {t}",
            "SELECT id, {n} AS x FROM {t} ORDER BY {n} DESC",
        ] {
            let table = select.replace("{t}", "docs").replace("{n}", "a.n");
            let sql = select.replace("{t}", view).replace("{n}", column);
            let table = answer(&runtime, select, &table, &[]);
            let got = answer(&runtime, select, &sql, &[]);
            let refused =
                view == "v_path" && got.as_ref().is_err_and(|e| e.contains("this SELECT"));
            assert!(
                table.is_ok() && (table == got || refused),
                "{sql}: {got:?}, not {table:?}"
            );
        }
    }
}
