//! A view that is a JOIN, joined again inside a subquery (B-906).

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE base (o_id INT, n INT)",
        "INSERT INTO base (o_id, n) VALUES (7, 1), (8, 2), (9, 3), (10, 3)",
        "CREATE TABLE s (id INT, w INT)",
        "INSERT INTO s (id, w) VALUES (1, 7), (2, 9), (3, 11)",
        "CREATE VIEW plain_v AS SELECT o_id, n FROM base WHERE o_id IN (7, 9)",
        "CREATE VIEW join_as AS SELECT b.o_id AS o_id, b.n AS n FROM base b JOIN s ON s.w = b.o_id",
        "CREATE VIEW join_v AS SELECT b.o_id, b.n FROM base b JOIN s ON s.w = b.o_id",
        "CREATE VIEW sub_v AS SELECT b.o_id, b.n FROM base b JOIN s ON s.w = b.o_id \
         WHERE b.n IN (SELECT id FROM s)",
    ] {
        run(&runtime, sql);
    }
    runtime
}

/// The first column of `sql`, sorted.
fn ids(runtime: &RedDBRuntime, sql: &str) -> Result<Vec<i64>, String> {
    let result = runtime
        .execute_query(sql)
        .map_err(|error| error.to_string())?
        .result;
    let column = result.columns.first().cloned().unwrap_or_default();
    let mut ids: Vec<i64> = result
        .records
        .iter()
        .map(|row| match row.get(&column) {
            Some(Value::Integer(id)) => *id,
            other => panic!("{sql}: {other:?}"),
        })
        .collect();
    ids.sort();
    Ok(ids)
}

/// Conditions over the view `{}`, and the rows of 1, 2 and 3 that they accept.
/// Each of these views has the values 1 and 3 in `n`.
const CONDITIONS: &[(&str, &[i64])] = &[
    ("id IN (SELECT y.n FROM s JOIN {} y ON s.id = y.n)", &[1, 3]),
    ("id IN (SELECT y.n FROM {} y JOIN s ON s.id = y.n)", &[1, 3]),
    (
        "id IN (SELECT y.n FROM s JOIN {} y ON s.id = y.n JOIN s q ON q.id = y.n)",
        &[1, 3],
    ),
    (
        "id IN (SELECT y.n FROM s JOIN {} y ON s.id = y.n JOIN {} z ON z.n = y.n)",
        &[1, 3],
    ),
    (
        "id IN (SELECT s.id FROM s LEFT JOIN {} y ON s.id = y.n WHERE y.n IS NULL)",
        &[2],
    ),
    (
        "id NOT IN (SELECT y.n FROM s JOIN {} y ON s.id = y.n)",
        &[2],
    ),
    (
        "id NOT IN (SELECT y.n FROM {} y JOIN s ON s.id = y.n)",
        &[2],
    ),
    (
        "id NOT IN (SELECT COALESCE(y.n, 0) FROM s LEFT JOIN {} y ON s.id = y.n)",
        &[2],
    ),
    (
        "id NOT IN (SELECT y.n FROM s JOIN {} y ON s.id = y.n UNION SELECT id FROM s WHERE id = 1)",
        &[2],
    ),
    (
        "NOT (id IN (SELECT y.n FROM s JOIN {} y ON s.id = y.n))",
        &[2],
    ),
    ("(SELECT COUNT(*) FROM s JOIN {} y ON s.id = y.n) = 0", &[]),
    (
        "(SELECT COUNT(*) FROM s JOIN {} y ON s.id = y.n) = 2",
        &[1, 2, 3],
    ),
];

/// Reads, updates and deletes the rows of `condition` in a table of its own.
fn wrong_answers(runtime: &RedDBRuntime, condition: &str, accepted: &[i64]) -> Vec<String> {
    run(runtime, "DROP TABLE IF EXISTS t");
    run(runtime, "CREATE TABLE t (id INT, mark INT)");
    run(
        runtime,
        "INSERT INTO t (id, mark) VALUES (1, 0), (2, 0), (3, 0)",
    );
    let kept: Vec<i64> = [1, 2, 3]
        .into_iter()
        .filter(|id| !accepted.contains(id))
        .collect();
    let mut wrong = Vec::new();
    for (change, read, expected) in [
        ("", format!("SELECT id FROM t WHERE {condition}"), accepted),
        (
            "UPDATE t SET mark = 1",
            "SELECT id FROM t WHERE mark = 1".to_string(),
            accepted,
        ),
        ("DELETE FROM t", "SELECT id FROM t".to_string(), &kept),
    ] {
        let sql = format!("{change} WHERE {condition}");
        let done = if change.is_empty() {
            Ok(())
        } else {
            let done = runtime.execute_query(&sql);
            done.map(|_| ()).map_err(|error| error.to_string())
        };
        let got = done.and_then(|()| ids(runtime, &read));
        if got.as_deref() != Ok(expected) {
            wrong.push(format!("{sql}: {got:?}, not {expected:?}"));
        }
    }
    wrong
}

fn assert_view(runtime: &RedDBRuntime, view: &str) {
    let mut wrong = Vec::new();
    for (condition, accepted) in CONDITIONS {
        wrong.extend(wrong_answers(
            runtime,
            &condition.replace("{}", view),
            accepted,
        ));
    }
    for (sql, expected) in [
        (
            format!("SELECT s.id FROM s JOIN {view} y ON s.id = y.n"),
            &[1, 3][..],
        ),
        (
            format!("SELECT s.id FROM s LEFT JOIN {view} y ON s.id = y.n WHERE y.n IS NULL"),
            &[2],
        ),
    ] {
        let got = ids(runtime, &sql);
        if got.as_deref() != Ok(expected) {
            wrong.push(format!("{sql}: {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{view}:\n{}", wrong.join("\n"));
}

/// `name` as a view of `select`.
fn assert_select(name: &str, select: &str) {
    let runtime = runtime();
    run(&runtime, &format!("CREATE VIEW {name} AS {select}"));
    assert_view(&runtime, name);
}

#[test]
fn a_view_without_a_join() {
    assert_view(&runtime(), "plain_v");
}

#[test]
fn a_join_with_as() {
    assert_view(&runtime(), "join_as");
}

#[test]
fn a_join_without_as() {
    assert_view(&runtime(), "join_v");
}

#[test]
fn a_join_with_a_subquery() {
    assert_view(&runtime(), "sub_v");
}

#[test]
fn a_join_with_a_star() {
    assert_select(
        "star_v",
        "SELECT b.*, s.w FROM base b JOIN s ON s.w = b.o_id",
    );
}

#[test]
fn a_join_with_every_column() {
    assert_select("all_v", "SELECT * FROM base b JOIN s ON s.w = b.o_id");
}

#[test]
fn a_join_with_group_by() {
    assert_select(
        "group_v",
        "SELECT b.n, COUNT(*) AS many FROM base b JOIN s ON s.w = b.o_id GROUP BY b.n",
    );
}

#[test]
fn a_window_function_over_a_join() {
    assert_select(
        "window_v",
        "SELECT q.n, ROW_NUMBER() OVER (ORDER BY q.n) AS place \
         FROM (SELECT b.n FROM base b JOIN s ON s.w = b.o_id) AS q",
    );
}

#[test]
fn a_view_of_a_view() {
    assert_select("outer_v", "SELECT o_id, n FROM join_v");
}

#[test]
fn a_join_with_a_view() {
    assert_select(
        "deep_v",
        "SELECT y.o_id, y.n FROM join_v y JOIN s ON s.id = y.n",
    );
}

#[test]
fn two_views_with_a_column_of_the_same_name() {
    let runtime = runtime();
    run(
        &runtime,
        "CREATE VIEW high_v AS SELECT s.w, b.n FROM s JOIN base b ON b.o_id = s.w WHERE b.n = 3",
    );
    let mut wrong = Vec::new();
    for (condition, accepted) in [
        (
            "id IN (SELECT z.n FROM join_v y JOIN high_v z ON z.n = y.n)",
            &[3][..],
        ),
        (
            "id IN (SELECT y.n FROM join_v y LEFT JOIN high_v z ON z.n = y.n)",
            &[1, 3],
        ),
        (
            "id IN (SELECT y.n FROM join_v y LEFT JOIN high_v z ON z.n = y.n WHERE z.n IS NULL)",
            &[1],
        ),
        (
            "id NOT IN (SELECT z.n FROM join_v y JOIN high_v z ON z.w = y.o_id)",
            &[1, 2],
        ),
    ] {
        wrong.extend(wrong_answers(&runtime, condition, accepted));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
