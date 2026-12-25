//! `x >= a AND x < b` is one range of one column: `COUNT` and `SUM` answer it
//! from the saved column, as they do for `BETWEEN`.
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const ROWS: i64 = 6_000;

fn seeded(path: &std::path::Path) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path)).unwrap();
    for sql in [
        "SET CONFIG runtime.result_cache.enabled = false",
        "CREATE TABLE sales (id BIGINT PRIMARY KEY, day INTEGER, shop INTEGER, amount BIGINT, note TEXT)",
        // As in a web application: the range column has an index too.
        "CREATE INDEX sales_day ON sales (day) USING BTREE",
    ] {
        rt.execute_query(sql).unwrap();
    }
    for base in (0..ROWS).step_by(500) {
        let values: Vec<_> = (base..base + 500)
            .map(|id| {
                // Every tenth row has no day.
                let day = if id % 10 == 3 {
                    "NULL".into()
                } else {
                    (id * 7 % ROWS).to_string()
                };
                format!("({id},{day},{},{},'a note')", id % 5, id % 1_009)
            })
            .collect();
        rt.execute_query(&format!(
            "INSERT INTO sales (id,day,shop,amount,note) VALUES {}",
            values.join(",")
        ))
        .unwrap();
    }
    rt
}

fn answer(rt: &RedDBRuntime, condition: &str) -> String {
    let sql = format!("SELECT COUNT(*) AS n, SUM(amount) AS s FROM sales WHERE {condition}");
    let result = rt.execute_query(&sql).unwrap().result;
    format!(
        "{:?} {:?}",
        result.records[0].get("n"),
        result.records[0].get("s")
    )
}

fn plan(rt: &RedDBRuntime, condition: &str) -> String {
    let sql = format!("EXPLAIN ANALYZE SELECT COUNT(*) AS n FROM sales WHERE {condition}");
    let result = rt.execute_query(&sql).unwrap().result;
    match result.records[0].get("table_scan") {
        Some(Value::Text(plan)) => plan.to_string(),
        other => panic!("no plan: {other:?}"),
    }
}

#[test]
fn two_bounds_on_one_column_use_the_saved_column() {
    let dir = tempfile::tempdir().unwrap();
    let rt = seeded(&dir.path().join("range.rdb"));
    let one_range = [
        "day >= 1000 AND day < 3000",
        "day < 3000 AND day >= 1000",
        "day > 999 AND day <= 2999",
        "sales.day >= 1000 AND sales.day < 3000",
        "day >= 500 AND day < 3000 AND day >= 1000",
        "day BETWEEN 0 AND 2999 AND day >= 1000",
    ];
    let other = [
        // Nothing can match.
        "day >= 3000 AND day < 1000",
        "day > 5 AND day < 6",
        // The edges of the column.
        "day >= -9000000000000000 AND day <= 9000000000000000",
        "day >= 0 AND day < 5999",
        // Two columns, and conditions that aren't a range.
        "day >= 1000 AND shop = 2",
        "day >= 1000 AND day < 3000 AND shop < 3",
        "day >= 1000 AND day <> 2000",
        "day >= 1000 AND (day < 3000 OR shop = 1)",
        "day >= 1000 AND day IS NOT NULL",
        "day >= 1000.5 AND day < 3000",
    ];
    // Before the checkpoint every query reads the rows.
    let by_rows: Vec<_> = one_range
        .iter()
        .chain(&other)
        .map(|c| answer(&rt, c))
        .collect();
    for same in &by_rows[1..one_range.len()] {
        assert_eq!(same, &by_rows[0]);
    }
    assert_ne!(by_rows[0], by_rows[one_range.len()]);
    rt.checkpoint().unwrap();
    for (condition, rows) in one_range.iter().chain(&other).zip(&by_rows) {
        assert_eq!(&answer(&rt, condition), rows, "{condition}");
    }
    // Two columns keep the present way.
    for condition in [
        "day >= 1000 AND shop = 2",
        "day >= 1000 AND day < 3000 AND shop < 3",
    ] {
        assert_eq!(plan(&rt, condition), "rows", "{condition}");
    }
    for condition in one_range {
        assert_eq!(plan(&rt, condition), "columnar", "{condition}");
    }
}
