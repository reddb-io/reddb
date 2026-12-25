//! A SELECT over a view gives the rows that it gives over a table with the same
//! rows (B-350).

use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::storage::query::UnifiedRecord;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::sync::Arc;

/// The rows that `base` holds, and the one that a test hides.
const ROWS: &str = "(7, 'c', 1, 'h1'), (8, 'a', 2, 'h2'), (9, 'b', 3, 'h3')";
const LAST_ROW: &str = "(10, 'b', 3, 'h4')";

/// A name, the columns and rows of the table to compare with, and the view.
const VIEWS: &[(&str, &str, &str, &str)] = &[
    ("plain", "o_id INT, note TEXT, n INT", "(8, 'a', 2), (9, 'b', 3), (10, 'b', 3)", "SELECT o_id, note, n FROM base WHERE o_id > 7"),
    ("star", "o_id INT, note TEXT, n INT, hidden TEXT", "(7, 'c', 1, 'h1'), (8, 'a', 2, 'h2'), (9, 'b', 3, 'h3'), (10, 'b', 3, 'h4')", "SELECT * FROM base"),
    ("star_limit", "o_id INT, note TEXT, n INT, hidden TEXT", "(10, 'b', 3, 'h4'), (9, 'b', 3, 'h3')", "SELECT * FROM base ORDER BY o_id DESC LIMIT 2"),
    ("alias", "o_id INT, n INT", "(9, 3), (10, 3)", "SELECT b.o_id, b.n FROM base b WHERE b.n > 2"),
    ("renamed", "o_id INT, n INT", "(1, 7), (2, 8), (3, 9), (3, 10)", "SELECT n AS o_id, o_id AS n FROM base"),
    ("computed", "o_id INT, n INT", "(7, 2), (8, 4), (9, 6), (10, 6)", "SELECT o_id, n * 2 AS n FROM base"),
    ("sorted", "o_id INT, note TEXT, n INT", "(10, 'b', 3), (9, 'b', 3), (8, 'a', 2), (7, 'c', 1)", "SELECT o_id, note, n FROM base ORDER BY o_id DESC"),
    ("group", "o_id INT, note TEXT, n INT", "(7, 'c', 1), (8, 'a', 1), (9, 'b', 2)", "SELECT MIN(o_id) AS o_id, note, COUNT(*) AS n FROM base GROUP BY note"),
    ("having", "o_id INT, note TEXT, n INT", "(9, 'b', 2)", "SELECT MIN(b.o_id) AS o_id, b.note, COUNT(*) AS n FROM base b GROUP BY b.note HAVING COUNT(*) > 1"),
    ("distinct", "o_id INT, n INT", "(7, 1), (8, 2), (9, 3)", "SELECT DISTINCT n + 6 AS o_id, n FROM base"),
    ("limit", "o_id INT, n INT", "(10, 3), (9, 3), (8, 2)", "SELECT o_id, n FROM base ORDER BY o_id DESC LIMIT 3"),
    ("offset", "o_id INT, n INT", "(9, 3), (8, 2)", "SELECT o_id, n FROM base ORDER BY o_id DESC LIMIT 2 OFFSET 1"),
    ("window", "o_id INT, n INT", "(7, 1), (8, 2), (9, 3), (10, 4)", "SELECT o_id, ROW_NUMBER() OVER (ORDER BY o_id) AS n FROM base"),
    ("nested", "o_id INT, n INT", "(9, 3), (10, 3)", "SELECT o_id, n FROM v_plain WHERE n > 2"),
    ("nested_group", "o_id INT, note TEXT, n INT", "(9, 'b', 2)", "SELECT o_id, note, n FROM v_group WHERE n > 1"),
    ("exists", "o_id INT, n INT", "(7, 1), (8, 2), (9, 3), (10, 3)", "SELECT o_id, n FROM base WHERE EXISTS (SELECT 1 FROM s WHERE s.id = base.n)"),
    ("scalar", "o_id INT, n INT", "(7, 11), (8, 11), (9, 11), (10, 11)", "SELECT o_id, (SELECT MAX(w) FROM s) AS n FROM base"),
    ("join", "o_id INT, n INT", "(7, 1), (9, 3)", "SELECT b.o_id AS o_id, b.n AS n FROM base b JOIN s ON s.w = b.o_id"),
    ("join_names", "o_id INT, n INT", "(7, 1), (9, 3)", "SELECT b.o_id, b.n FROM base b JOIN s ON s.w = b.o_id"),
    ("join_filter", "o_id INT, n INT", "(9, 3)", "SELECT b.o_id, b.n FROM base b JOIN s ON s.w = b.o_id WHERE b.n IN (SELECT id FROM s WHERE id > 1)"),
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

/// More joins for a SELECT that is written after JOIN (B-858).
const MORE_JOINS: &[&str] = &[
    "SELECT s.id, y.n FROM s RIGHT JOIN {} y ON s.id = y.n",
    "SELECT s.id, y.n FROM s FULL JOIN {} y ON s.id = y.n",
    "SELECT s.id, y.n FROM s JOIN {} y ON s.id = y.n AND y.n > 1",
    "SELECT s.id, y.n FROM s JOIN {} AS y ON y.n > s.id",
    "SELECT s.id, y.n + 1 AS x FROM s JOIN {} y ON s.id = y.n LIMIT 1",
    "SELECT SUM(y.n) AS c, MAX(y.o_id) AS m FROM s JOIN {} y ON s.id = y.n",
    "SELECT s.id, y.n, q.w FROM s JOIN {} y ON s.id = y.n JOIN s q ON q.id = y.n",
    "SELECT s.id, y.n, z.o_id FROM s JOIN {} y ON s.id = y.n JOIN {} z ON z.o_id = y.o_id",
    "SELECT n FROM (SELECT s.id, y.n FROM s JOIN {} y ON s.id = y.n) q WHERE n > 1",
    "SELECT id FROM s WHERE id IN (SELECT y.n FROM s JOIN {} y ON s.id = y.n)",
    "SELECT id FROM s WHERE id NOT IN (SELECT COALESCE(y.n, 0) FROM s LEFT JOIN {} y ON s.id = y.n)",
    "SELECT id FROM s WHERE id IN (SELECT y.n FROM {} y JOIN s ON s.id = y.n)",
];

/// `select` over a join, with the SELECT of the view `name` in its place.
fn written(select: &str, name: &str, view: &str) -> String {
    let own = format!("d_{name}");
    select
        .replace("{} AS y", &format!("({view}) AS y"))
        .replace("{} y", &format!("({view}) y"))
        .replace("{} z", &format!("({view}) z"))
        .replace("JOIN {} ON", &format!("JOIN ({view}) {own} ON"))
        .replace("{}", &own)
}

fn runtime() -> RedDBRuntime {
    let runtime = views_of("TEXT", &format!("{ROWS}, {LAST_ROW}"));
    for (name, columns, rows, _) in VIEWS {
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
    }
    runtime
}

/// The views of a `base` with these rows, where `note` is of the type `note`.
fn views_of(note: &str, rows: &str) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        format!("CREATE TABLE base (o_id INT, note {note}, n INT, hidden TEXT)").as_str(),
        format!("INSERT INTO base (o_id, note, n, hidden) VALUES {rows}").as_str(),
        "CREATE TABLE s (id INT, w INT)",
        "INSERT INTO s (id, w) VALUES (1, 7), (2, 9), (3, 11)",
        "CREATE TABLE s2 (x TEXT)",
        "INSERT INTO s2 (x) VALUES ('h2'), ('h3'), ('h4')",
    ] {
        run(&runtime, sql);
    }
    for (name, _, _, view) in VIEWS {
        run(&runtime, &format!("CREATE VIEW v_{name} AS {view}"));
    }
    runtime
}

/// What the user `reader` gets, who may only read.
fn reader(runtime: &RedDBRuntime, select: &str, sql: &str) -> Result<Vec<String>, String> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
        }
    }
    let _reset = Reset;
    set_current_auth_identity("reader".to_string(), Role::Read);
    answer(runtime, select, sql, &[])
}

/// Lets `reader` read everything but the `denied` resource.
fn add_reader(runtime: &RedDBRuntime, denied: &str) {
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    store.create_user("reader", "p", Role::Read).expect("user");
    let policy = format!(
        r#"{{"id":"reader","version":1,"statements":[
            {{"effect":"allow","actions":["select"],
              "resources":["database:*","table:*","collection:*"]}},
            {{"effect":"deny","actions":["select"],"resources":["{denied}"]}}]}}"#
    );
    store
        .put_policy(Policy::from_json_str(&policy).expect("policy"))
        .expect("store policy");
    store
        .attach_policy(PrincipalRef::User(UserId::platform("reader")), "reader")
        .expect("attach policy");
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(store);
}

/// Without ORDER BY, LIMIT may keep any rows.
fn same_rows(select: &str, right: &[String], got: &[String]) -> bool {
    let any_rows =
        (select.contains("LIMIT") || select.contains("OFFSET")) && !select.contains("ORDER BY");
    right == got || any_rows && count(right) == count(got)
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
    let mut rows: Vec<String> = result
        .result
        .records
        .iter()
        .map(|record| {
            let mut fields: Vec<String> = record
                .iter_fields()
                .map(|(name, value)| (name.rsplit('.').next().unwrap_or(name).to_string(), value))
                .filter(|(name, _)| {
                    OWN.contains(&name.to_lowercase().as_str()) || name.contains('(')
                })
                .map(|(name, value)| format!("{name}={value}"))
                .collect();
            fields.sort();
            fields.join(" ")
        })
        .collect();
    if !select.contains("ORDER BY") || select.contains("DISTINCT ON") {
        rows.sort();
    }
    Ok(rows)
}

/// The names of the columns in each row.
fn count(rows: &[String]) -> Vec<String> {
    let names = |row: &String| {
        let fields = row.split(' ').map(|field| field.split('=').next());
        format!("{:?}", fields.collect::<Vec<_>>())
    };
    rows.iter().map(names).collect()
}

/// Runs `select` over each view and over its table, and lists what differs.
fn differences(runtime: &RedDBRuntime, selects: &[&str], params: &[Value]) -> Vec<String> {
    let mut wrong = Vec::new();
    for (name, _, _, view) in VIEWS {
        for select in selects {
            let table = select.replace("{}", &format!("t_{name}"));
            let table = answer(runtime, select, &table, params);
            let sources = [
                select.replace("{}", &format!("v_{name}")),
                format!(
                    "WITH c_{name} AS ({view}) {}",
                    select.replace("{}", &format!("c_{name}"))
                ),
            ];
            // A join reads the SELECT of a WITH as it did before.
            let sources = if select.contains("JOIN") {
                &sources[..1]
            } else {
                &sources[..]
            };
            for sql in sources {
                let got = answer(runtime, select, sql, params);
                let same = match (&table, &got) {
                    (Ok(table), Ok(got)) => same_rows(select, table, got),
                    (Err(_), Err(_)) => true,
                    _ => false,
                };
                if !same {
                    wrong.push(format!("{sql}\n    table {table:?}\n    view  {got:?}"));
                }
            }
        }
    }
    wrong
}

fn assert_none(wrong: Vec<String>) {
    assert!(
        wrong.is_empty(),
        "{} differ\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn a_select_over_a_view_gives_the_rows_of_the_view() {
    assert_none(differences(&runtime(), SELECTS, &[]));
}

#[test]
fn a_join_with_a_view_gives_the_rows_of_the_view() {
    let runtime = runtime();
    assert_none(differences(&runtime, JOINS, &[]));
    assert_none(differences(&runtime, MORE_JOINS, &[]));
}

#[test]
fn a_join_with_a_written_select_gives_its_rows() {
    let runtime = runtime();
    let mut wrong = Vec::new();
    for (name, _, _, view) in VIEWS {
        for select in JOINS.iter().chain(MORE_JOINS) {
            let table = select.replace("{}", &format!("t_{name}"));
            let table = answer(&runtime, select, &table, &[]);
            let sql = written(select, name, view);
            let got = answer(&runtime, select, &sql, &[]);
            let same =
                matches!((&table, &got), (Ok(table), Ok(got)) if same_rows(select, table, got));
            if !same {
                wrong.push(format!("{sql}\n    table  {table:?}\n    select {got:?}"));
            }
        }
    }
    assert_none(wrong);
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
        assert_none(differences(&runtime, &selects, &[Value::Integer(value)]));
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
        // Not by a nested SELECT that reads the row around it, nor by a JOIN.
        for select in [
            "SELECT n FROM {} WHERE EXISTS (SELECT 1 FROM s2 WHERE s2.x = hidden)",
            "SELECT n FROM {} WHERE EXISTS (SELECT 1 FROM s2 WHERE s2.x = base.hidden)",
            "SELECT n FROM {} WHERE EXISTS (SELECT 1 FROM s2 WHERE s2.x = {}.hidden)",
            "SELECT n, (SELECT x FROM s2 WHERE s2.x = hidden) AS x FROM {}",
            "SELECT n, (SELECT x FROM s2 WHERE s2.x = base.hidden) AS x FROM {}",
            "SELECT s.id, y.hidden AS x FROM s JOIN {} y ON s.id = y.n",
            "SELECT s.id, hidden AS x FROM s JOIN {} y ON s.id = y.n",
            "SELECT s.id FROM s JOIN {} y ON s.id = y.n WHERE y.hidden LIKE 'h%'",
            "SELECT s2.x FROM s2 JOIN {} y ON s2.x = y.hidden",
            "SELECT s.id, base.hidden AS x FROM s JOIN {} y ON s.id = y.n",
            "SELECT s.id FROM s JOIN {} y ON s.id = y.n WHERE base.hidden LIKE 'h%'",
            "SELECT s2.x FROM s2 JOIN {} y ON s2.x = base.hidden",
            "SELECT * FROM s JOIN {} y ON s.id = y.n",
        ] {
            let sql = select.replace("{}", &format!("v_{name}"));
            let rows = answer(&runtime, &sql, &sql, &[]).unwrap_or_default();
            let found =
                match sql.contains(" x FROM ") || sql.contains('*') || sql.contains("s2.x FROM") {
                    true => rows.iter().any(|row| row.contains("='h")),
                    false => !rows.is_empty(),
                };
            assert!(!found, "{sql}: {rows:?}");
        }
    }
}

/// The policy tests a column that most views leave out and one that a view
/// gives to another column.
#[test]
fn a_view_shows_only_the_rows_that_a_policy_allows() {
    let allowed = views_of("TEXT", ROWS);
    let all = views_of("TEXT", &format!("{ROWS}, {LAST_ROW}"));
    for sql in [
        "CREATE POLICY few ON base USING (o_id <> 10 AND hidden <> 'h4')",
        "ALTER TABLE base ENABLE ROW LEVEL SECURITY",
    ] {
        run(&all, sql);
    }
    let mut wrong = Vec::new();
    for (name, _, _, view) in VIEWS {
        for select in JOINS.iter().chain(MORE_JOINS) {
            let sql = written(select, name, view);
            let right = answer(&allowed, select, &sql, &[]).expect(&sql);
            let got = reader(&all, select, &sql);
            if !got.as_ref().is_ok_and(|got| same_rows(select, &right, got)) {
                wrong.push(format!("{sql}\n    right {right:?}\n    got   {got:?}"));
            }
        }
        for select in SELECTS.iter().chain(JOINS) {
            // With a policy, a table gives an unknown column as missing and not
            // as NULL, and its LEFT JOIN loses the rows without a partner (B-814).
            if select.contains("nope") || select.contains("LEFT JOIN") {
                continue;
            }
            let sql = select.replace("{}", &format!("v_{name}"));
            let right = answer(&allowed, select, &sql, &[]);
            let got = reader(&all, select, &sql);
            let same = match (&right, &got) {
                (Ok(right), Ok(got)) => same_rows(select, right, got),
                (Err(_), Err(_)) => true,
                _ => false,
            };
            if !same {
                wrong.push(format!("{sql}\n    right {right:?}\n    got   {got:?}"));
            }
        }
    }
    assert_none(wrong);
}

/// Statements that show or test a text column, `{c}`, of a view.
const PROBES: &[&str] = &[
    "SELECT * FROM {}",
    "SELECT {c} AS x FROM {}",
    "SELECT MIN({c}) AS m FROM {}",
    "SELECT {c} AS x, COUNT(*) AS c FROM {} GROUP BY {c}",
    "SELECT DISTINCT {c} AS x FROM {}",
    "SELECT y.{c} AS x FROM s JOIN {} y ON s.id = y.n",
    "SELECT * FROM s JOIN {} y ON s.id = y.n",
    "SELECT n, (SELECT y.{c} FROM {} y ORDER BY y.o_id LIMIT 1) AS x FROM {}",
];
const GUESSES: &[&str] = &[
    "SELECT n FROM {} WHERE {c} = '{g}'",
    "SELECT COUNT(*) AS c FROM {} WHERE {c} LIKE '{g}%'",
    "SELECT n FROM {} WHERE EXISTS (SELECT 1 FROM s WHERE s.id = n AND {c} = '{g}')",
    "SELECT s.id FROM s JOIN {} y ON s.id = y.n WHERE y.{c} = '{g}'",
    "SELECT n FROM {} WHERE CASE WHEN {c} = '{g}' THEN 1 ELSE 0 END = 1",
];

/// `column` of `base` holds `values`, and `reader` must not learn them.
fn assert_unreadable(runtime: &RedDBRuntime, column: &str, values: &[&str]) {
    for (name, _, _, view) in VIEWS {
        // Over the view, and in a join also over its SELECT.
        let statements = |select: &&str| {
            let over_view = select.replace("{}", &format!("v_{name}"));
            let is_join = select.contains(" JOIN ");
            let sources = [
                Some(over_view),
                is_join.then(|| written(select, name, view)),
            ];
            sources.map(|sql| sql.map(|sql| sql.replace("{c}", column)))
        };
        for sql in PROBES.iter().flat_map(statements).flatten() {
            let rows = reader(runtime, &sql, &sql).unwrap_or_default();
            let found = values
                .iter()
                .any(|value| rows.iter().any(|row| row.contains(&format!("'{value}'"))));
            assert!(!found, "{sql}: {rows:?}");
        }
        for sql in GUESSES.iter().flat_map(statements).flatten() {
            let right = reader(runtime, &sql, &sql.replace("{g}", values[0]));
            // As long as the right one: an error can tell its place in the text.
            let wrong = "z".repeat(values[0].len());
            let wrong = reader(runtime, &sql, &sql.replace("{g}", &wrong));
            assert_eq!(right, wrong, "{sql}");
        }
    }
}

#[test]
fn a_view_does_not_show_a_masked_value() {
    let runtime = views_of("TEXT MASKED WITH DEFAULT", &format!("{ROWS}, {LAST_ROW}"));
    add_reader(&runtime, "table:nothing");
    assert_unreadable(&runtime, "note", &["b", "a", "c"]);
}

#[test]
fn a_view_does_not_show_a_denied_column() {
    let runtime = views_of("TEXT", &format!("{ROWS}, {LAST_ROW}"));
    add_reader(&runtime, "column:base.hidden");
    assert_unreadable(&runtime, "hidden", &["h3", "h1", "h2", "h4"]);
    // A view without the column can be read.
    for name in ["plain", "alias", "computed", "sorted", "group", "join"] {
        for select in [
            "SELECT n FROM {}",
            "SELECT y.n FROM s JOIN {} y ON s.id = y.n",
        ] {
            let sql = select.replace("{}", &format!("v_{name}"));
            let rows = reader(&runtime, &sql, &sql).expect(&sql);
            assert!(!rows.is_empty(), "{sql}");
        }
    }
    // The SELECT may name every column that the reader has a right to.
    for (name, _, _, view) in VIEWS {
        if view.contains('*') && !view.contains("(*)") {
            continue;
        }
        let sql = written("SELECT y.n FROM s JOIN {} y ON s.id = y.n", name, view);
        reader(&runtime, &sql, &sql).expect(&sql);
    }
}

#[test]
fn a_join_with_a_select_needs_the_right_to_read_its_table() {
    let runtime = views_of("TEXT", &format!("{ROWS}, {LAST_ROW}"));
    add_reader(&runtime, "table:base");
    for (name, _, _, view) in VIEWS {
        for select in JOINS.iter().chain(MORE_JOINS) {
            let sql = written(select, name, view);
            let got = reader(&runtime, select, &sql);
            let denied = got.as_ref().is_err_and(|error| error.contains("denied"));
            assert!(denied, "{sql}: {got:?}");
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
        ("SELECT n FROM v_computed WHERE n > 4", vec!["n=6", "n=6"]),
        ("SELECT n FROM v_join_names", vec!["n=1", "n=3"]),
    ] {
        run(&runtime, "DELETE FROM kept");
        run(&runtime, &format!("INSERT INTO kept (n) {select}"));
        let kept = answer(&runtime, "SELECT n FROM kept", "SELECT n FROM kept", &[]).expect("rows");
        assert_eq!(kept, rows, "{select}");
    }
    run(
        &runtime,
        "DELETE FROM kept WHERE n IN (SELECT n FROM v_plain WHERE n > 2)",
    );
    let kept = answer(&runtime, "SELECT n FROM kept", "SELECT n FROM kept", &[]).expect("rows");
    assert_eq!(kept, ["n=1"]);
}

/// The `rid`, `o_id` and `n` of each row of `source`. Rows without a `rid`, such
/// as groups, are left out.
fn row_ids(runtime: &RedDBRuntime, start: &str, source: &str) -> Vec<(u64, String, String)> {
    let sql = format!("{start}SELECT rid, o_id, n FROM {source}");
    let Ok(found) = runtime.execute_query(&sql) else {
        return Vec::new();
    };
    let row = |record: &UnifiedRecord| match record.get("rid") {
        Some(Value::UnsignedInteger(rid)) => {
            let value = |name| record.get(name).map_or("none".into(), Value::to_string);
            Some((*rid, value("o_id"), value("n")))
        }
        _ => None,
    };
    found.result.records.iter().filter_map(row).collect()
}

/// `docs` with the numbers of `base`, and a view that leaves out its row 7.
fn add_documents(runtime: &RedDBRuntime) {
    for sql in [
        "CREATE DOCUMENT docs",
        "INSERT INTO docs DOCUMENT VALUES ({o_id: 7, n: 1}), ({o_id: 8, n: 2}), ({o_id: 9, n: 3})",
        "CREATE VIEW v_docs AS SELECT o_id, n FROM docs WHERE o_id > 7",
    ] {
        run(runtime, sql);
    }
}

/// A condition on `rid` gives the same row as a look at all rows of the view:
/// it does not change what LIMIT, a window function or a group sees.
#[test]
fn a_view_finds_a_row_by_its_rid() {
    let runtime = runtime();
    add_documents(&runtime);
    let views = VIEWS
        .iter()
        .map(|(name, _, _, view)| (*name, *view, "base"))
        .chain([("docs", "SELECT o_id, n FROM docs WHERE o_id > 7", "docs")]);
    let mut wrong = Vec::new();
    for (name, view, table) in views {
        let has_rids = matches!(
            name,
            "plain"
                | "star"
                | "star_limit"
                | "alias"
                | "renamed"
                | "computed"
                | "sorted"
                | "limit"
                | "offset"
                | "window"
                | "nested"
                | "exists"
                | "docs"
        );
        if has_rids && row_ids(&runtime, "", &format!("v_{name}")).len() < 2 {
            wrong.push(format!("v_{name}: its rows have no rid"));
        }
        let mut every: Vec<u64> = row_ids(&runtime, "", table)
            .iter()
            .map(|row| row.0)
            .collect();
        every.push(1_000_000);
        for (source, start) in [
            (format!("v_{name}"), String::new()),
            (format!("({view})"), String::new()),
            (format!("c_{name}"), format!("WITH c_{name} AS ({view}) ")),
        ] {
            // The rows that the same source shows without the condition.
            let rows = row_ids(&runtime, &start, &format!("{source} y"));
            for rid in &every {
                let here = || rows.iter().filter(|row| row.0 == *rid);
                let o_ids: Vec<&String> = here().map(|row| &row.1).collect();
                let ns: Vec<&String> = here().map(|row| &row.2).collect();
                for (column, select, right) in [
                    ("o_id", "o_id", &o_ids),
                    ("o_id", "y.o_id", &o_ids),
                    ("x", "o_id AS x", &o_ids),
                    ("o_id", "o_id, rid", &o_ids),
                    ("o_id", "*", &o_ids),
                    ("n", "n", &ns),
                ] {
                    for rest in [
                        format!("rid = {rid}"),
                        format!("rid = {rid} LIMIT 1"),
                        format!("y.rid = {rid}"),
                        format!("rid = {rid} AND rid > 0"),
                        format!("rid IN ({rid}, 1000001)"),
                    ] {
                        let sql = format!("{start}SELECT {select} FROM {source} y WHERE {rest}");
                        let got: Result<Vec<String>, String> = runtime
                            .execute_query(&sql)
                            .map_err(|error| error.to_string())
                            .map(|found| {
                                let value = |row: &UnifiedRecord| {
                                    row.get(column).map_or("none".into(), Value::to_string)
                                };
                                found.result.records.iter().map(value).collect()
                            });
                        let same = match &got {
                            Ok(got) => got.iter().collect::<Vec<_>>() == *right,
                            // A group has no `rid` to ask for.
                            Err(_) => rows.is_empty(),
                        };
                        if !same {
                            wrong.push(format!("{sql}\n    {got:?}, not {right:?}"));
                        }
                    }
                }
            }
        }
    }
    assert_none(wrong);
}

#[test]
fn a_join_reads_the_rid_of_a_view() {
    let runtime = runtime();
    let every = row_ids(&runtime, "", "base");
    for name in ["plain", "star", "alias", "computed", "limit", "window"] {
        let sql = format!(
            "SELECT y.rid AS x, y.o_id AS c FROM s JOIN v_{name} y ON s.w = y.o_id WHERE s.w = 9"
        );
        let found = runtime.execute_query(&sql).expect(&sql).result.records;
        let row = every.iter().find(|row| row.1 == "9").expect("row 9");
        assert_eq!(found.len(), 1, "{sql}");
        assert_eq!(
            found[0].get("x"),
            Some(&Value::UnsignedInteger(row.0)),
            "{sql}"
        );
    }
}

/// An empty answer of the nested SELECT would lose the change without an error.
#[test]
fn a_write_finds_the_row_of_a_view_by_its_rid() {
    let runtime = runtime();
    add_documents(&runtime);
    for (view, table) in [
        ("v_plain", "base"),
        ("v_computed", "base"),
        ("v_limit", "base"),
        ("v_docs", "docs"),
    ] {
        let every = format!("{table} ORDER BY o_id");
        let before = row_ids(&runtime, "", &every);
        // Row 7 is not in most of the views, row 8 is in all of them.
        for (row, found) in [(0, view == "v_computed"), (1, true)] {
            let rid = before[row].0;
            let nested = format!("rid IN (SELECT rid FROM {view} WHERE rid = {rid})");
            let mut right = before.clone();
            if found {
                right[row].2 = "50".into();
            }
            run(
                &runtime,
                &format!("UPDATE {table} SET n = 50 WHERE {nested}"),
            );
            assert_eq!(row_ids(&runtime, "", &every), right, "UPDATE, {nested}");
            let old = &before[row].2;
            run(
                &runtime,
                &format!("UPDATE {table} SET n = {old} WHERE n = 50"),
            );
        }
        let last = before.len() - 1;
        let kept = &before[usize::from(view == "v_computed")..last];
        for row in [&before[0], &before[last]] {
            let rid = row.0;
            run(
                &runtime,
                &format!(
                    "DELETE FROM {table} WHERE rid IN \
                     (SELECT y.rid FROM {view} y WHERE y.rid = {rid})"
                ),
            );
        }
        assert_eq!(row_ids(&runtime, "", &every), kept, "DELETE, {view}");
        if table == "base" {
            run(&runtime, "DELETE FROM base");
            run(
                &runtime,
                &format!("INSERT INTO base (o_id, note, n, hidden) VALUES {ROWS}, {LAST_ROW}"),
            );
        }
    }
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
        "CREATE VIEW v_levels AS SELECT id, note, lvl FROM notes",
        "CREATE VIEW v_whole AS SELECT * FROM notes",
    ] {
        run(&runtime, sql);
    }
    for view in ["notes", "v_notes", "v_levels", "v_whole"] {
        let sql = format!("SELECT s.id, y.note FROM s JOIN {view} y ON s.id = y.id");
        let got = answer(&runtime, &sql, &sql, &[]);
        assert_eq!(
            got.expect(&sql),
            ["id=1 note='a'", "id=3 note='c'"],
            "{sql}"
        );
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
        ("SELECT * FROM v_prices WHERE n > 10", vec!["id=2 n=21"]),
        ("SELECT SUM(n) AS c FROM v_prices", vec!["c=31"]),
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
            assert!(
                table.is_ok() && table == got,
                "{sql}: {got:?}, not {table:?}"
            );
        }
    }
}

/// "Users without orders": with a JOIN that ignored the view, a DELETE removed
/// every user.
#[test]
fn a_join_finds_the_rows_that_a_view_has_and_those_it_has_not() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE users (id INT, mark INT)",
        "INSERT INTO users (id, mark) VALUES (1, 0), (2, 0), (3, 0), (4, 0), (5, 0)",
        "CREATE TABLE orders (id INT, user_id INT, state TEXT)",
        "INSERT INTO orders (id, user_id, state) VALUES (11, 1, 'paid'), (12, 2, 'paid'), (13, 3, 'cancelled')",
        "CREATE TABLE copies (id INT)",
    ] {
        run(&runtime, sql);
    }
    const BUYERS: &[i64] = &[1, 2, 3];
    const PAID: &[i64] = &[1, 2];
    let views = [
        ("SELECT id, user_id, state FROM orders", BUYERS),
        (
            "SELECT id, user_id, state FROM orders WHERE state = 'paid'",
            PAID,
        ),
        ("SELECT * FROM orders", BUYERS),
        ("SELECT * FROM orders WHERE state = 'paid'", PAID),
        ("SELECT user_id FROM orders", BUYERS),
        ("SELECT id, user_id AS buyer FROM orders", BUYERS),
        (
            "SELECT id AS order_id, user_id AS buyer FROM orders WHERE state = 'paid'",
            PAID,
        ),
        ("SELECT id, user_id + 0 AS buyer FROM orders", BUYERS),
    ];
    let joins = [
        ("SELECT u.id FROM users u JOIN {v} p ON p.user_id = u.id", true),
        ("SELECT u.id FROM users u JOIN {v} p ON u.id = p.user_id", true),
        ("SELECT users.id FROM users JOIN {v} ON {v}.user_id = users.id", true),
        ("SELECT p.user_id AS id FROM users u JOIN {v} p ON p.user_id = u.id", true),
        ("SELECT u.id FROM {v} p JOIN users u ON u.id = p.user_id", true),
        ("SELECT p.user_id AS id FROM {v} p JOIN users u ON u.id = p.user_id", true),
        ("SELECT u.id FROM users u LEFT JOIN {v} p ON p.user_id = u.id WHERE p.user_id IS NULL", false),
        ("SELECT u.id FROM users u LEFT JOIN {v} p ON u.id = p.user_id WHERE p.user_id IS NULL", false),
        ("SELECT users.id FROM users LEFT JOIN {v} ON {v}.user_id = users.id WHERE {v}.user_id IS NULL", false),
        ("SELECT u.id FROM users u LEFT JOIN {v} p ON p.user_id = u.id WHERE p.user_id IS NOT NULL", true),
        ("SELECT u.id FROM {v} p RIGHT JOIN users u ON u.id = p.user_id WHERE p.user_id IS NULL", false),
    ];
    let ids = |sql: &str| -> Vec<i64> {
        let result = runtime.execute_query(sql).expect(sql).result;
        let [column] = result.columns.as_slice() else {
            panic!("{sql}: {:?}", result.columns);
        };
        let value = |record: &UnifiedRecord| match record.get(column) {
            Some(Value::Integer(id)) => *id,
            other => panic!("{sql}: {other:?}"),
        };
        let mut ids: Vec<i64> = result.records.iter().map(value).collect();
        ids.sort_unstable();
        ids
    };
    let mut wrong = Vec::new();
    for (number, (body, buyers)) in views.iter().enumerate() {
        let view = format!("v{number}");
        run(&runtime, &format!("CREATE VIEW {view} AS {body}"));
        for (join, with_orders) in joins {
            let mut select = join.replace("{v}", &view);
            if body.contains("buyer") {
                select = select.replace(".user_id", ".buyer");
            }
            let expected: Vec<i64> = (1..=5)
                .filter(|id| buyers.contains(id) == with_orders)
                .collect();
            let selected = ids(&select);
            run(&runtime, &format!("INSERT INTO copies (id) {select}"));
            let copied = ids("SELECT id FROM copies");
            run(
                &runtime,
                &format!("UPDATE users SET mark = 1 WHERE id IN ({select})"),
            );
            let updated = ids("SELECT id FROM users WHERE mark = 1");
            run(
                &runtime,
                &format!("DELETE FROM copies WHERE id IN ({select})"),
            );
            let kept = ids("SELECT id FROM copies");
            if selected != expected || copied != expected || updated != expected || !kept.is_empty()
            {
                wrong.push(format!(
                    "{body}: {select}\n    right {expected:?}: SELECT {selected:?}, INSERT {copied:?}, UPDATE {updated:?}, DELETE left {kept:?}"
                ));
            }
            run(&runtime, "DELETE FROM copies");
            run(&runtime, "UPDATE users SET mark = 0");
        }
    }
    assert_none(wrong);
}
