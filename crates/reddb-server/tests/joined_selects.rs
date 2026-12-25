//! `JOIN (SELECT ...) AS name` (B-858). `view_select.rs` compares many of them
//! with a join over a table with the same rows.

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{}: {error}", sql.get(..90).unwrap_or(sql));
    }
}

fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE shops (code TEXT, city TEXT, area INT)",
        "INSERT INTO shops (code, city, area) VALUES ('a', 'Rio', 1), ('b', 'Lima', 2), ('c', 'Oslo', 3)",
        "CREATE TABLE sales (id INT, shop TEXT, amount INT, \"key\" TEXT)",
        "INSERT INTO sales (id, shop, amount, \"key\") VALUES \
         (1, 'a', 10, 'k1'), (2, 'a', 30, 'k2'), (3, 'b', 5, 'k3'), (4, 'x', 7, 'k4')",
        "CREATE DOCUMENT visits",
        "INSERT INTO visits DOCUMENT VALUES \
         ({shop: 'a', n: 4, place: {floor: 2}}), ({shop: 'c', n: 9, place: {floor: 5}})",
        "CREATE VIEW totals AS SELECT shop, SUM(amount) AS total FROM sales GROUP BY shop",
    ] {
        run(&runtime, sql);
    }
    runtime
}

/// The rows of `sql` as `x|y`, sorted.
fn rows(runtime: &RedDBRuntime, sql: &str, params: &[Value]) -> Result<Vec<String>, String> {
    let result = if params.is_empty() {
        runtime.execute_query(sql)
    } else {
        runtime.execute_query_with_params(sql, params)
    };
    let result = result.map_err(|error| error.to_string())?.result;
    let text = |value: Option<&Value>| match value {
        None => "missing".to_string(),
        Some(Value::Text(text)) => text.to_string(),
        Some(value) => value.to_string(),
    };
    let mut rows: Vec<String> = result
        .records
        .iter()
        .map(|row| format!("{}|{}", text(row.get("x")), text(row.get("y"))))
        .collect();
    rows.sort();
    Ok(rows)
}

fn assert_rows(runtime: &RedDBRuntime, sql: &str, params: &[Value], expected: &[&str]) {
    match rows(runtime, sql, params) {
        Ok(rows) => assert_eq!(rows, expected, "{sql} {params:?}"),
        Err(error) => panic!("{sql} {params:?}: {error}"),
    }
}

const TOTALS: &str = "(SELECT shop, SUM(amount) AS total FROM sales GROUP BY shop)";

#[test]
fn every_kind_of_join_takes_a_select() {
    let runtime = runtime();
    let list = "SELECT s.code AS x, w.total AS y FROM shops s";
    for (sql, expected) in [
        (format!("{list} JOIN {TOTALS} w ON w.shop = s.code"), &["a|40", "b|5"][..]),
        (format!("{list} INNER JOIN {TOTALS} AS w ON s.code = w.shop"), &["a|40", "b|5"]),
        (format!("{list} LEFT JOIN {TOTALS} w ON w.shop = s.code"), &["a|40", "b|5", "c|NULL"]),
        (format!("{list} RIGHT JOIN {TOTALS} w ON w.shop = s.code"), &["NULL|7", "a|40", "b|5"]),
        (
            format!("{list} FULL JOIN {TOTALS} w ON w.shop = s.code"),
            &["NULL|7", "a|40", "b|5", "c|NULL"],
        ),
        (
            "SELECT s.code AS x, w.n AS y FROM shops s \
             CROSS JOIN (SELECT COUNT(*) AS n FROM sales) w"
                .into(),
            &["a|4", "b|4", "c|4"],
        ),
        (
            "SELECT s.code AS x, w.amount AS y FROM shops s \
             JOIN (SELECT shop, amount FROM sales ORDER BY amount DESC LIMIT 1) w ON w.shop = s.code"
                .into(),
            &["a|30"],
        ),
        (
            "SELECT s.code AS x, w.r AS y FROM shops s JOIN \
             (SELECT shop, ROW_NUMBER() OVER (ORDER BY amount) AS r FROM sales) w ON w.shop = s.code"
                .into(),
            &["a|3", "a|4", "b|1"],
        ),
        (
            "SELECT s.code AS x, w.amount AS y FROM shops s JOIN \
             (SELECT shop, amount FROM sales WHERE id = 1 UNION ALL \
              SELECT shop, amount FROM sales WHERE id = 3) w ON w.shop = s.code"
                .into(),
            &["a|10", "b|5"],
        ),
        (
            "SELECT s.code AS x, w.total AS y FROM shops s \
             JOIN (SELECT * FROM totals WHERE total > 5) w ON w.shop = s.code"
                .into(),
            &["a|40"],
        ),
        // The SELECT hides a table of the join that has the same name.
        (
            "SELECT s.code AS x, w.city AS y FROM shops s \
             JOIN (SELECT s.code, s.city FROM shops s WHERE s.area > 1) w ON w.code = s.code"
                .into(),
            &["b|Lima", "c|Oslo"],
        ),
    ] {
        assert_rows(&runtime, &sql, &[], expected);
    }
}

#[test]
fn a_select_can_be_joined_inside_every_statement() {
    let runtime = runtime();
    let join =
        format!("SELECT s.code AS x, w.total AS y FROM shops s JOIN {TOTALS} w ON w.shop = s.code");
    run(&runtime, &format!("CREATE VIEW joined AS {join}"));
    for (sql, expected) in [
        ("SELECT x, y FROM joined".to_string(), &["a|40", "b|5"][..]),
        (format!("WITH q AS ({join}) SELECT x, y FROM q"), &["a|40", "b|5"]),
        (format!("SELECT q.x, q.y FROM ({join}) q WHERE q.y > 5"), &["a|40"]),
        (
            format!("WITH t (code) AS (SELECT code FROM shops WHERE area < 2) SELECT t.code AS x, w.total AS y FROM t JOIN {TOTALS} w ON w.shop = t.code"),
            &["a|40"],
        ),
        (format!("{join} UNION ALL {join}"), &["a|40", "a|40", "b|5", "b|5"]),
        (
            format!("SELECT w.shop AS x, c.n AS y FROM {TOTALS} w JOIN (SELECT shop, COUNT(*) AS n FROM sales GROUP BY shop) c ON c.shop = w.shop"),
            &["a|2", "b|1", "x|1"],
        ),
        (
            format!("SELECT v.shop AS x, w.y AS y FROM sales v JOIN ({join}) w ON w.x = v.shop WHERE v.id > 1"),
            &["a|40", "b|5"],
        ),
        (
            "SELECT s.code AS x, w.floor AS y FROM shops s \
             JOIN (SELECT shop, place.floor AS floor FROM visits WHERE n > 1) w ON w.shop = s.code"
                .into(),
            &["a|2", "c|5"],
        ),
        (
            "SELECT v.shop AS x, w.total AS y FROM visits v LEFT JOIN \
             (SELECT shop, SUM(amount) AS total FROM sales GROUP BY shop) w ON w.shop = v.shop"
                .into(),
            &["a|40", "c|NULL"],
        ),
    ] {
        assert_rows(&runtime, &sql, &[], expected);
    }
    run(&runtime, "CREATE TABLE stored (x TEXT, y INT)");
    run(&runtime, &format!("INSERT INTO stored (x, y) {join}"));
    let stored = rows(&runtime, "SELECT x, y FROM stored", &[]).expect("stored");
    assert_eq!(stored, ["a|40", "b|5"]);
}

#[test]
fn values_reach_a_joined_select() {
    let runtime = runtime();
    let sql = "SELECT s.code AS x, w.amount AS y FROM shops s \
               JOIN (SELECT shop, amount FROM sales WHERE amount > $1) w ON w.shop = s.code \
               WHERE s.area < $2";
    for (params, expected) in [
        ([6, 9], &["a|10", "a|30"][..]),
        ([4, 9], &["a|10", "a|30", "b|5"]),
        ([4, 2], &["a|10", "a|30"]),
    ] {
        let params = params.map(Value::Integer);
        assert_rows(&runtime, sql, &params, expected);
    }
    // The same statement again with other constants, as from the plan cache.
    for (least, expected) in [
        (6, &["a|10", "a|30"][..]),
        (20, &["a|30"]),
        (4, &["a|10", "a|30", "b|5"]),
    ] {
        let sql = format!(
            "SELECT s.code AS x, w.amount AS y FROM shops s \
             JOIN (SELECT shop, amount FROM sales WHERE amount > {least}) w ON w.shop = s.code"
        );
        assert_rows(&runtime, &sql, &[], expected);
    }
}

/// Each of these would read a NULL that no row has.
#[test]
fn a_name_that_the_select_does_not_have_is_an_error() {
    let runtime = runtime();
    let plain = "FROM shops s JOIN (SELECT shop, amount FROM sales) w ON w.shop = s.code";
    for (sql, message) in [
        (format!("SELECT w.id AS x {plain}"), "has no column 'id'"),
        (format!("SELECT UPPER(w.nope) AS x {plain}"), "has no column 'nope'"),
        (format!("SELECT W.Amount AS x {plain}"), "has no column 'Amount'"),
        (format!("SELECT s.code AS x {plain} WHERE w.id = 1"), "has no column 'id'"),
        (format!("SELECT s.code AS x {plain} WHERE w.id IS NULL"), "has no column 'id'"),
        (format!("SELECT s.code AS x {plain} ORDER BY w.id"), "has no column 'id'"),
        (format!("SELECT w.id AS x, COUNT(*) AS y {plain} GROUP BY w.id"), "has no column 'id'"),
        (
            format!("SELECT s.code AS x, COUNT(*) AS y {plain} GROUP BY s.code HAVING MAX(w.id) > 1"),
            "has no column 'id'",
        ),
        (
            "SELECT s.code AS x FROM shops s JOIN (SELECT amount FROM sales) w ON w.shop = s.code".into(),
            "has no column 'shop'",
        ),
        (
            "SELECT s.code AS x FROM shops s LEFT JOIN (SELECT amount FROM sales) w ON s.code = w.shop"
                .into(),
            "has no column 'shop'",
        ),
        (
            "SELECT s.city AS x FROM shops s JOIN (SELECT shop FROM sales) w USING (code)".into(),
            "has no column 'code'",
        ),
        (
            "SELECT w.count AS x FROM shops s JOIN (SELECT shop, COUNT(*) FROM sales GROUP BY shop) w \
             ON w.shop = s.code"
                .into(),
            "has no column 'count'",
        ),
        (
            "SELECT w.id AS x FROM shops s JOIN (SELECT shop FROM sales) w ON w.shop = s.code \
             JOIN shops t ON t.code = s.code"
                .into(),
            "has no column 'id'",
        ),
        (
            "SELECT w.id AS x FROM shops s JOIN \
             (SELECT shop FROM sales UNION SELECT code FROM shops) w ON w.shop = s.code"
                .into(),
            "has no column 'id'",
        ),
        (
            "SELECT w.shop AS x FROM shops s JOIN (SELECT shop, amount AS shop FROM sales) w \
             ON w.shop = s.code"
                .into(),
            "two columns 'shop'",
        ),
        (
            "SELECT s.code AS x FROM shops s JOIN \
             (SELECT a.id, b.id FROM sales a JOIN sales b ON a.id = b.id) w ON w.id = s.area"
                .into(),
            "two columns 'id'",
        ),
        (
            "SELECT s.code AS x FROM shops s JOIN (SELECT shop FROM sales) ON shop = s.code".into(),
            "needs a name",
        ),
        (
            "SELECT s.code AS x FROM shops s JOIN (SELECT code FROM shops) s ON s.code = s.code".into(),
            "name 's' twice",
        ),
        (
            "SELECT s.code AS x FROM shops s JOIN (VALUES (1)) w ON w.a = s.area".into(),
            "must start with SELECT",
        ),
        // As for a view.
        (
            "SELECT s.city AS x FROM shops s JOIN (SELECT code FROM shops) w USING (code)".into(),
            "JOIN USING requires",
        ),
    ] {
        match rows(&runtime, &sql, &[]) {
            Err(error) => assert!(error.contains(message), "{sql}: {error}"),
            Ok(rows) => panic!("{sql}: {rows:?}"),
        }
    }
}

/// That takes LATERAL.
#[test]
fn a_joined_select_cannot_read_the_other_side() {
    let runtime = runtime();
    for (sql, message) in [
        ("SELECT s.code AS x FROM shops s JOIN (SELECT shop FROM sales WHERE id = s.area) w ON w.shop = s.code", "LATERAL"),
        ("SELECT s.code AS x FROM shops s LEFT JOIN (SELECT shop, s.area AS a FROM sales) w ON w.shop = s.code", "LATERAL"),
        ("SELECT s.code AS x FROM shops JOIN (SELECT shop FROM sales WHERE id = shops.area) w ON w.shop = shops.code", "LATERAL"),
        ("SELECT s.code AS x FROM shops s JOIN (SELECT shop FROM sales WHERE id = t.area) w ON w.shop = s.code JOIN shops t ON t.code = s.code", "LATERAL"),
        ("SELECT s.code AS x FROM shops s JOIN (SELECT shop FROM (SELECT shop FROM sales WHERE id = s.area) q) w ON w.shop = s.code", "LATERAL"),
        ("SELECT s.code AS x FROM shops s JOIN (SELECT shop FROM sales WHERE id IN (SELECT area FROM shops z WHERE z.code = s.code)) w ON w.shop = s.code", "LATERAL"),
        // Without the name of the table: only `shops` has the column.
        ("SELECT s.code AS x FROM shops s JOIN (SELECT shop FROM sales WHERE id = area) w ON w.shop = s.code", "'area' is not in"),
        ("SELECT q.x AS x FROM (SELECT s.code AS x FROM shops s JOIN (SELECT shop FROM sales WHERE id = area) w ON w.shop = s.code) q", "'area' is not in"),
        ("SELECT v.n AS x FROM visits v JOIN (SELECT shop FROM sales WHERE id = floor) w ON w.shop = v.shop", "'floor' is not in"),
    ] {
        match rows(&runtime, sql, &[]) {
            Err(error) => assert!(error.contains(message), "{sql}: {error}"),
            Ok(rows) => panic!("{sql}: {rows:?}"),
        }
    }
    let lateral = "SELECT s.code AS x, w.id AS y FROM shops s \
                   CROSS JOIN LATERAL (SELECT id FROM sales WHERE sales.id = s.area) w";
    assert_rows(&runtime, lateral, &[], &["a|1", "b|2", "c|3"]);
}

/// A name that is also an SQL word is right or an error, and never NULL.
#[test]
fn a_column_named_like_an_sql_word_is_never_null() {
    let runtime = runtime();
    let mut wrong = Vec::new();
    for (inner, outer, right) in [
        ("\"key\"", "\"key\"", "k3"),
        ("\"key\"", "key", "k3"),
        ("key", "key", "k3"),
        ("key", "\"key\"", "k3"),
        ("\"key\" AS k", "k", "k3"),
        ("amount AS level", "level", "5"),
        ("amount AS \"level\"", "level", "5"),
        ("amount AS \"Level\"", "\"Level\"", "5"),
        ("amount AS total", "total", "5"),
        ("amount AS data", "data", "5"),
        ("amount AS count", "count", "5"),
    ] {
        for (list, column) in [("w.{}", "w.{}"), ("COALESCE(w.{}, 'null')", "w.{}")] {
            let sql = format!(
                "SELECT s.code AS x, {} AS y FROM shops s \
                 JOIN (SELECT shop, {inner} FROM sales) w ON w.shop = s.code \
                 WHERE s.code = 'b' ORDER BY {}",
                list.replace("{}", outer),
                column.replace("{}", outer)
            );
            if let Ok(rows) = rows(&runtime, &sql, &[]) {
                if rows != [format!("b|{right}")] {
                    wrong.push(format!("{sql}: {rows:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    let sql = "SELECT s.code AS x, w.\"key\" AS y FROM shops s \
               JOIN (SELECT shop, \"key\" FROM sales) w ON w.shop = s.code WHERE s.code = 'b'";
    assert_rows(&runtime, sql, &[], &["b|k3"]);
}

/// The rows of the SELECT are kept in memory, so its limit is that of a view.
#[test]
fn a_joined_select_keeps_the_limits_of_a_joined_view() {
    let runtime = runtime();
    run(&runtime, "CREATE TABLE big (id INT, n INT)");
    for part in 0..10 {
        let rows: Vec<String> = (part * 500..(part + 1) * 500)
            .map(|id| format!("({id}, {})", id % 7))
            .collect();
        run(
            &runtime,
            &format!("INSERT INTO big (id, n) VALUES {}", rows.join(", ")),
        );
    }
    let bodies = [
        "SELECT id, n FROM big",
        "SELECT id, n * 2 AS n FROM big",
        "SELECT id, n FROM big ORDER BY n",
        "SELECT id, COUNT(*) AS n FROM big GROUP BY id",
        "SELECT a.id AS id, b.n AS n FROM big a JOIN big b ON a.id = b.id",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY n) AS n FROM big",
    ];
    for (index, body) in bodies.iter().enumerate() {
        run(&runtime, &format!("CREATE VIEW big{index} AS {body}"));
    }
    run(
        &runtime,
        "SET CONFIG stream.executor.max_materialized_rows = 1000",
    );
    let mut seen = Vec::new();
    for (index, body) in bodies.iter().enumerate() {
        for join in ["JOIN", "LEFT JOIN"] {
            let select = format!("SELECT COUNT(*) AS x FROM shops s {join}");
            let view = rows(
                &runtime,
                &format!("{select} big{index} w ON w.id = s.area"),
                &[],
            );
            let written = rows(
                &runtime,
                &format!("{select} ({body}) w ON w.id = s.area"),
                &[],
            );
            seen.push(format!("{join} {body}: view {view:?}, written {written:?}"));
            assert_eq!(view.is_err(), written.is_err(), "{}", seen.join("\n"));
        }
    }
    println!("limit 1000 rows:\n{}", seen.join("\n"));
}
