//! A SELECT over a view of many rows keeps the limits of the server (B-350).

use reddb_server::{RedDBOptions, RedDBRuntime};

fn count(runtime: &RedDBRuntime, sql: &str) -> Result<String, String> {
    let result = runtime
        .execute_query(sql)
        .map_err(|error| error.to_string())?;
    let value = result.result.records[0].get("c").expect("c");
    Ok(value.to_string())
}

/// 20000 rows in `big`, in statements that the parser accepts.
fn runtime_with_rows() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&runtime, "CREATE TABLE big (id INT, n INT)");
    for part in 0..40 {
        let rows: Vec<String> = (part * 500..(part + 1) * 500)
            .map(|id| format!("({id}, {})", id % 7))
            .collect();
        run(
            &runtime,
            &format!("INSERT INTO big (id, n) VALUES {}", rows.join(", ")),
        );
    }
    run(
        &runtime,
        "CREATE VIEW v_twice AS SELECT id, n * 2 AS n FROM big",
    );
    runtime
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{}: {error}", sql.get(..60).unwrap_or(sql));
    }
}

#[test]
fn an_aggregate_over_a_view_keeps_the_row_and_time_limits() {
    // The runtime reads this when it starts. It is the only test in this file.
    std::env::set_var("RED_MAX_QUERY_DURATION_MS", "60000");
    let runtime = runtime_with_rows();
    run(&runtime, "CREATE VIEW v_rows AS SELECT id, n FROM big");
    run(
        &runtime,
        "CREATE VIEW v_first AS SELECT id, n FROM big ORDER BY id LIMIT 50",
    );
    assert_eq!(
        count(&runtime, "SELECT MAX(n) AS c FROM v_twice"),
        Ok("12".into())
    );

    run(
        &runtime,
        "SET CONFIG stream.executor.max_materialized_rows = 1000",
    );
    // The view only picks columns, so the rows are counted as on the table.
    assert_eq!(
        count(&runtime, "SELECT COUNT(*) AS c FROM big"),
        Ok("20000".into())
    );
    assert_eq!(
        count(&runtime, "SELECT COUNT(*) AS c FROM v_rows"),
        Ok("20000".into())
    );
    assert_eq!(
        count(&runtime, "SELECT COUNT(*) AS c FROM v_first"),
        Ok("50".into())
    );
    // Only the rows that match are kept.
    let few = "SELECT MAX(n) AS c FROM v_twice WHERE id < 7";
    assert_eq!(count(&runtime, few), Ok("12".into()));
    let error =
        count(&runtime, "SELECT n AS c FROM v_twice ORDER BY n").expect_err("too many rows");
    assert!(error.contains("1000"), "{error}");
    drop(runtime);

    std::env::set_var("RED_MAX_QUERY_DURATION_MS", "1");
    let runtime = runtime_with_rows();
    let error = count(&runtime, "SELECT MAX(n) AS c FROM v_twice").expect_err("too slow");
    assert!(error.contains("query_ms"), "{error}");
}
