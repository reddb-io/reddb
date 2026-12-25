//! A join or a subquery over a view that groups gives the same rows as over a table
//! of the same rows, and a write that uses it changes the same rows (B-454, B-857).

use reddb_server::{RedDBOptions, RedDBRuntime};

const VIEWS: &[(&str, &str)] = &[
    (
        "count",
        "SELECT shop, COUNT(*) AS total FROM sales GROUP BY shop",
    ),
    (
        "sum",
        "SELECT shop, SUM(n) AS total FROM sales GROUP BY shop",
    ),
    (
        "filtered",
        "SELECT shop, COUNT(*) AS total FROM sales WHERE n > 1 GROUP BY shop",
    ),
    (
        "having",
        "SELECT shop, COUNT(*) AS total FROM sales GROUP BY shop HAVING COUNT(*) > 1",
    ),
    (
        "renamed",
        "SELECT shop_id AS shop, MAX(n) AS total FROM renamed_sales GROUP BY shop_id",
    ),
    ("distinct", "SELECT DISTINCT shop, 1 AS total FROM sales"),
    (
        "first_two",
        "SELECT shop, SUM(n) AS total FROM sales GROUP BY shop ORDER BY shop LIMIT 2",
    ),
];

/// `{}` is the view or the table.
const SELECTS: &[&str] = &[
    "SELECT o.shop AS shop, w.total AS total FROM shops o JOIN {} w ON w.shop = o.shop",
    "SELECT o.shop AS shop, w.total AS total FROM shops o JOIN {} w ON o.shop = w.shop",
    "SELECT o.shop AS shop, w.total AS total FROM shops o LEFT JOIN {} w ON w.shop = o.shop",
    "SELECT o.shop AS shop, w.total AS total FROM shops o RIGHT JOIN {} w ON w.shop = o.shop",
    "SELECT o.shop AS shop, w.total AS total FROM {} w JOIN shops o ON w.shop = o.shop",
    "SELECT o.shop AS shop, w.total AS total FROM {} w LEFT JOIN shops o ON w.shop = o.shop",
    "SELECT o.shop AS shop, w.total AS total FROM shops o JOIN {} w ON w.shop = o.shop WHERE w.total > 1",
    "SELECT o.shop AS shop, w.total AS total FROM shops o JOIN {} w ON w.shop = o.shop WHERE o.shop = 'a'",
    "SELECT o.shop AS shop, w.total AS total FROM shops o JOIN {} w ON w.shop = o.shop WHERE w.shop IN ('a', 'c')",
    "SELECT o.shop AS shop, w.total AS total FROM shops o JOIN {} w ON w.shop = o.shop AND w.total > 1",
    "SELECT o.shop AS shop, w.total AS total FROM shops o JOIN {} w ON w.shop = o.shop ORDER BY o.shop",
    "SELECT o.shop AS shop, w.total AS total FROM shops o JOIN {} w ON w.shop = o.shop ORDER BY w.total DESC, o.shop",
    "SELECT o.shop AS shop, w.total AS total FROM shops o JOIN {} w ON w.shop = o.shop ORDER BY o.shop LIMIT 1",
    "SELECT o.shop AS shop, w.total + 1 AS more FROM shops o JOIN {} w ON w.shop = o.shop",
    "SELECT o.shop AS shop, w.total * o.factor AS more FROM shops o JOIN {} w ON w.shop = o.shop",
    "SELECT COUNT(*) AS c FROM shops o JOIN {} w ON w.shop = o.shop",
    "SELECT SUM(w.total) AS s FROM shops o JOIN {} w ON w.shop = o.shop",
    "SELECT o.area AS area, SUM(w.total) AS s FROM shops o JOIN {} w ON w.shop = o.shop GROUP BY o.area",
    "SELECT o.area AS area, SUM(w.total) AS s FROM shops o JOIN {} w ON w.shop = o.shop GROUP BY o.area HAVING SUM(w.total) > 3",
    "SELECT o.shop AS shop, w.total AS total, x.total AS again FROM shops o JOIN {} w ON w.shop = o.shop JOIN {} x ON x.shop = o.shop",
    "SELECT w.shop AS shop, w.total AS total, x.total AS again FROM {} w JOIN {} x ON x.shop = w.shop",
    "SELECT s.n AS n, w.total AS total FROM sales s JOIN {} w ON w.shop = s.shop",
    "SELECT o.shop AS shop, w.total AS total, s.n AS n FROM shops o JOIN {} w ON w.shop = o.shop JOIN sales s ON s.shop = o.shop",
    "SELECT o.shop AS shop, w.total AS total FROM shops o CROSS JOIN {} w",
    "SELECT o.shop AS shop FROM shops o WHERE o.shop IN (SELECT shop FROM {} WHERE total > 1)",
    "SELECT o.shop AS shop FROM shops o WHERE o.shop NOT IN (SELECT shop FROM {} WHERE shop IS NOT NULL)",
    "WITH q AS (SELECT shop, total FROM {}) SELECT o.shop AS shop, q.total AS total FROM shops o JOIN q ON q.shop = o.shop",
    "SELECT total, area FROM shops o JOIN {} w ON w.shop = o.shop",
    "SELECT shop, total FROM {} WHERE total > 1",
    "SELECT SUM(total) AS s FROM {}",
    "SELECT DISTINCT o.area AS area, w.total AS total FROM shops o JOIN {} w ON w.shop = o.shop",
    "SELECT o.shop AS shop FROM shops o WHERE EXISTS (SELECT 1 FROM {} w WHERE w.shop = o.shop)",
    "SELECT o.shop AS shop FROM shops o WHERE NOT EXISTS (SELECT 1 FROM {} w WHERE w.shop = o.shop)",
    "SELECT o.shop AS shop FROM shops o WHERE EXISTS (SELECT * FROM {} w WHERE w.shop = o.shop AND w.total > 1)",
    "SELECT o.shop AS shop FROM shops o WHERE NOT EXISTS (SELECT w.total FROM {} w WHERE w.shop = o.shop AND w.total > o.factor)",
    "SELECT o.shop AS shop FROM shops o WHERE EXISTS (SELECT 1 FROM {} WHERE total = factor)",
    "SELECT o.shop AS shop FROM shops o WHERE EXISTS (SELECT 1 FROM {})",
    "SELECT o.shop AS shop FROM shops o WHERE EXISTS (SELECT 1 FROM {} w WHERE w.total > o.factor LIMIT 5 OFFSET 1)",
    "SELECT o.shop AS shop FROM shops o WHERE EXISTS (SELECT 1 FROM {} w WHERE w.shop = o.shop) AND NOT EXISTS (SELECT 1 FROM {} x WHERE x.shop = o.shop AND x.total > 3)",
    "SELECT x.shop AS shop, x.total AS total FROM {} x WHERE EXISTS (SELECT 1 FROM shops o WHERE o.shop = x.shop)",
    "SELECT x.shop AS shop, x.total AS total FROM {} x WHERE EXISTS (SELECT 1 FROM {} w WHERE w.shop = x.shop AND w.total > 1)",
    "SELECT x.shop AS shop, x.total AS total FROM {} x WHERE NOT EXISTS (SELECT 1 FROM {} w WHERE w.shop = x.shop AND w.total > 1)",
    "SELECT x.shop AS shop, x.total AS total FROM {} x WHERE EXISTS (SELECT 1 FROM {} w WHERE NOT (w.shop = x.shop) AND w.total > 1)",
    "SELECT s.shop AS shop, COUNT(*) AS c FROM sales s GROUP BY s.shop HAVING EXISTS (SELECT 1 FROM {} w WHERE w.shop = s.shop)",
    "SELECT s.shop AS shop, SUM(s.n) AS s FROM sales s GROUP BY s.shop HAVING NOT EXISTS (SELECT 1 FROM {} w WHERE w.total < SUM(s.n))",
    "SELECT o.shop AS shop, (SELECT w.total FROM {} w WHERE w.shop = o.shop) AS total FROM shops o",
    "SELECT o.shop AS shop, (SELECT w.total + o.factor FROM {} w WHERE w.shop = o.shop) AS more FROM shops o",
    "SELECT o.shop AS shop, (SELECT COUNT(*) FROM {} w WHERE w.total > o.factor) AS c FROM shops o",
    "SELECT o.shop AS shop, (SELECT MAX(w.total) FROM {} w WHERE w.shop <> o.shop) AS total FROM shops o",
    "SELECT o.shop AS shop, (SELECT w.total FROM {} w WHERE w.shop <> o.shop ORDER BY w.total DESC, w.shop LIMIT 1) AS total FROM shops o",
    "SELECT x.shop AS shop, (SELECT w.total FROM {} w WHERE w.shop = x.shop) AS total FROM shops x WHERE EXISTS (SELECT 1 FROM {} y WHERE y.shop = x.shop)",
];

const WRITES: &[&str] = &[
    "DELETE FROM {goal} WHERE shop IN (SELECT shop FROM {} WHERE total > 1)",
    "DELETE FROM {goal} WHERE shop NOT IN (SELECT shop FROM {} WHERE shop IS NOT NULL)",
    "DELETE FROM {goal} WHERE shop IN (SELECT o.shop FROM shops o JOIN {} w ON w.shop = o.shop WHERE w.total > 1)",
    "DELETE FROM {goal} WHERE shop IN (SELECT o.shop FROM shops o JOIN {} w ON w.shop = o.shop WHERE w.total IS NULL)",
    "UPDATE {goal} SET factor = 777 WHERE shop IN (SELECT shop FROM {} WHERE total > 1)",
    "UPDATE {goal} SET factor = 777 WHERE shop IN (SELECT o.shop FROM shops o JOIN {} w ON w.shop = o.shop WHERE w.total > 1)",
    "DELETE FROM {goal} WHERE EXISTS (SELECT 1 FROM {} w WHERE w.shop = goal.shop)",
    "DELETE FROM {goal} WHERE NOT EXISTS (SELECT 1 FROM {} w WHERE w.shop = goal.shop)",
    "DELETE FROM {goal} WHERE EXISTS (SELECT 1 FROM {} w WHERE w.shop = goal.shop AND w.total > goal.factor)",
    "INSERT INTO {goal} (shop, factor) SELECT o.shop, w.total FROM shops o JOIN {} w ON w.shop = o.shop",
];

const SHOPS: &str = "('a', 'north', 2), ('b', 'north', 3), ('c', 'south', 4), ('d', 'south', 5)";
const SALES: &str =
    "('a', 1), ('a', 2), ('a', 3), ('b', 4), ('c', 5), ('c', 6), ('e', 7), (NULL, 8)";
/// The columns that a statement above gives.
const OWN: &[&str] = &[
    "shop", "total", "more", "c", "s", "area", "again", "n", "factor",
];

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

/// The rows, in order if the statement asks for one. Whole numbers and decimals
/// of the same size are the same.
fn rows(runtime: &RedDBRuntime, sql: &str) -> Result<Vec<String>, String> {
    let result = runtime
        .execute_query(sql)
        .map_err(|error| error.to_string())?;
    let mut rows: Vec<String> = result
        .result
        .records
        .iter()
        .map(|record| {
            let mut fields: Vec<String> = record
                .iter_fields()
                .map(|(name, value)| (name.rsplit('.').next().unwrap_or(name), value))
                .filter(|(name, _)| OWN.contains(name))
                .map(|(name, value)| {
                    let value = value.to_string();
                    let value = value.strip_suffix(".0").unwrap_or(&value);
                    format!("{name}={value}")
                })
                .collect();
            fields.sort();
            fields.join(" ")
        })
        .collect();
    if !sql.contains("ORDER BY") {
        rows.sort();
    }
    Ok(rows)
}

/// `v_<name>` is each view, and `m_<name>` a table with its rows.
fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE sales (shop TEXT, n INTEGER)".to_string(),
        "CREATE TABLE renamed_sales (shop_id TEXT, n INTEGER)".to_string(),
        "CREATE TABLE shops (shop TEXT, area TEXT, factor INTEGER)".to_string(),
        format!("INSERT INTO sales (shop, n) VALUES {SALES}"),
        format!("INSERT INTO renamed_sales (shop_id, n) VALUES {SALES}"),
        format!("INSERT INTO shops (shop, area, factor) VALUES {SHOPS}"),
    ] {
        run(&runtime, &sql);
    }
    for (name, select) in VIEWS {
        run(&runtime, &format!("CREATE VIEW v_{name} AS {select}"));
        run(
            &runtime,
            &format!("CREATE TABLE m_{name} (shop TEXT, total INTEGER)"),
        );
        for row in rows(&runtime, select).expect("the rows of the view") {
            let value = |name: &str| {
                let field = row.split(' ').find_map(|field| field.strip_prefix(name));
                field.expect("field").to_string()
            };
            let shop = match value("shop=").as_str() {
                "NULL" | "null" => "NULL".to_string(),
                shop => format!("'{}'", shop.trim_matches('\'')),
            };
            let total = value("total=");
            run(
                &runtime,
                &format!("INSERT INTO m_{name} (shop, total) VALUES ({shop}, {total})"),
            );
        }
    }
    runtime
}

#[test]
fn a_select_that_joins_or_nests_a_grouping_view_reads_the_rows_of_the_view() {
    let runtime = runtime();
    let mut wrong = Vec::new();
    for (name, _) in VIEWS {
        for select in SELECTS {
            let table = rows(&runtime, &select.replace("{}", &format!("m_{name}")));
            let view = rows(&runtime, &select.replace("{}", &format!("v_{name}")));
            if table.is_err() || table != view {
                wrong.push(format!(
                    "{name}: {select}
    table {table:?}
    view  {view:?}"
                ));
            }
        }
    }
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
fn a_write_that_reads_a_view_changes_the_rows_that_it_changes_with_a_table() {
    let runtime = runtime();
    let mut wrong = Vec::new();
    for (name, _) in VIEWS {
        for write in WRITES {
            let [table, view] = ["m", "v"].map(|kind| {
                run(
                    &runtime,
                    "CREATE TABLE goal (shop TEXT, area TEXT, factor INTEGER)",
                );
                run(
                    &runtime,
                    &format!("INSERT INTO goal (shop, area, factor) VALUES {SHOPS}"),
                );
                let sql = write
                    .replace("{goal}", "goal")
                    .replace("{}", &format!("{kind}_{name}"));
                let done = runtime
                    .execute_query(&sql)
                    .map_err(|error| error.to_string());
                let left = done.and_then(|_| rows(&runtime, "SELECT shop, factor FROM goal"));
                run(&runtime, "DROP TABLE goal");
                left
            });
            if table.is_err() || table != view {
                wrong.push(format!(
                    "{name}: {write}
    table {table:?}
    view  {view:?}"
                ));
            }
        }
    }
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
