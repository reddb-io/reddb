//! One statement may carry many short rows: the word limit counts for one row
//! of `VALUES`, or one item of an `IN` list, at a time.
use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_connection_id, set_current_auth_identity,
    set_current_connection_id,
};
use reddb_server::RedDBRuntime;
use reddb_types::Value;
use std::sync::Arc;

const ROWS: usize = 12_000;

fn count(runtime: &RedDBRuntime, sql: &str) -> i64 {
    let result = runtime.execute_query(sql).expect(sql).result;
    match result.records[0].get("n") {
        Some(Value::Integer(n)) => *n,
        Some(Value::UnsignedInteger(n)) => *n as i64,
        other => panic!("{sql}: {other:?}"),
    }
}

fn table() -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    runtime
        .execute_query("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
        .expect("table");
    runtime
}

#[test]
fn many_rows_with_parameters() {
    let runtime = table();
    let rows = (0..ROWS)
        .map(|row| format!("(${}, ${})", 2 * row + 1, 2 * row + 2))
        .collect::<Vec<_>>()
        .join(", ");
    let params = (0..ROWS)
        .flat_map(|row| [Value::Integer(row as i64), Value::text(format!("n{row}"))])
        .collect::<Vec<_>>();
    runtime
        .execute_query_with_params(&format!("INSERT INTO t (id, name) VALUES {rows}"), &params)
        .expect("insert");
    assert_eq!(count(&runtime, "SELECT COUNT(*) AS n FROM t"), ROWS as i64);
    assert_eq!(
        count(
            &runtime,
            &format!(
                "SELECT COUNT(*) AS n FROM t WHERE id = {0} AND name = 'n{0}'",
                ROWS - 1
            )
        ),
        1
    );
}

/// Expressions and `RETURNING` do not take the way for plain values.
#[test]
fn many_rows_of_expressions_and_long_lists() {
    let runtime = table();
    let rows = (0..ROWS)
        .map(|row| format!("(CAST({row} AS INTEGER), 'n{row}')"))
        .collect::<Vec<_>>()
        .join(",");
    let result = runtime
        .execute_query(&format!(
            "INSERT INTO t (id, name) VALUES {rows} RETURNING id"
        ))
        .expect("insert");
    assert_eq!(result.result.records.len(), ROWS);

    let every = |step: usize, item: &dyn Fn(usize) -> String| {
        (0..ROWS)
            .step_by(step)
            .map(item)
            .collect::<Vec<_>>()
            .join(",")
    };
    let plain = every(1, &|id| id.to_string());
    assert_eq!(
        count(
            &runtime,
            &format!("SELECT COUNT(*) AS n FROM t WHERE id IN ({plain})")
        ),
        ROWS as i64
    );
    assert_eq!(
        count(
            &runtime,
            &format!("SELECT COUNT(*) AS n FROM t WHERE id NOT IN ({plain})")
        ),
        0
    );
    // Items that are not plain values stay a list, not a chain of `OR`.
    let sums = every(3, &|id| format!("{id} + 1"));
    assert_eq!(
        count(
            &runtime,
            &format!("SELECT COUNT(*) AS n FROM t WHERE id IN ({sums})")
        ),
        (ROWS / 3) as i64
    );
    runtime
        .execute_query(&format!("UPDATE t SET name = 'x' WHERE id IN ({plain})"))
        .expect("update");
    assert_eq!(
        count(&runtime, "SELECT COUNT(*) AS n FROM t WHERE name = 'x'"),
        ROWS as i64
    );
    let rows = (0..ROWS)
        .map(|id| format!("({id})"))
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(
        count(
            &runtime,
            &format!("WITH v (id) AS (VALUES {rows}) SELECT COUNT(*) AS n FROM v")
        ),
        ROWS as i64
    );
}

/// The way for plain values is closed inside a transaction and for users who
/// signed in.
#[test]
fn many_plain_rows_in_a_transaction_and_from_a_signed_in_user() {
    let runtime = table();
    let insert = |first: usize| {
        let rows = (first..first + ROWS)
            .map(|row| format!("({row}, 'n{row}')"))
            .collect::<Vec<_>>()
            .join(",");
        format!("INSERT INTO t (id, name) VALUES {rows}")
    };
    set_current_connection_id(71);
    for sql in ["BEGIN", &insert(0), "COMMIT"] {
        runtime.execute_query(sql).expect("transaction");
    }
    clear_current_connection_id();
    assert_eq!(count(&runtime, "SELECT COUNT(*) AS n FROM t"), ROWS as i64);

    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    store.create_user("root", "p", Role::Admin).expect("user");
    runtime.set_auth_store(store);
    set_current_auth_identity("root".to_string(), Role::Admin);
    let inserted = runtime
        .execute_query(&insert(ROWS))
        .map(|r| r.affected_rows);
    let all = count(&runtime, "SELECT COUNT(*) AS n FROM t");
    clear_current_auth_identity();
    assert_eq!(inserted.expect("insert"), ROWS as u64);
    assert_eq!(all, 2 * ROWS as i64);
}

#[test]
fn many_vectors_as_text() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    runtime
        .execute_query("CREATE VECTOR v DIM 128 METRIC cosine")
        .expect("collection");
    let rows = (0..300)
        .map(|row| {
            let numbers = (0..128)
                .map(|at| format!("0.{}", (row * 7 + at) % 89 + 10))
                .collect::<Vec<_>>()
                .join(",");
            format!("([{numbers}], 'v{row}')")
        })
        .collect::<Vec<_>>()
        .join(",");
    runtime
        .execute_query(&format!(
            "INSERT INTO v VECTOR (dense, content) VALUES {rows}"
        ))
        .expect("insert");
    assert_eq!(count(&runtime, "SELECT COUNT(*) AS n FROM v"), 300);
}

#[test]
fn one_huge_row_is_refused_with_the_ways_out_and_stores_nothing() {
    let runtime = table();
    let sum = vec!["1"; 9_000].join(", ");
    for sql in [
        format!("INSERT INTO t (id, name) VALUES (1, 'a'), (2, [{sum}])"),
        format!("SELECT COUNT(*) AS n FROM t WHERE id IN (1, coalesce({sum}))"),
    ] {
        let error = runtime
            .execute_query(&sql)
            .expect_err("too long")
            .to_string();
        for part in ["max_tokens = 8192", "split the statement", "parameters"] {
            assert!(error.contains(part), "{error}");
        }
    }
    assert_eq!(count(&runtime, "SELECT COUNT(*) AS n FROM t"), 0);
}
