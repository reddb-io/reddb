//! A result that doesn't fit into its type is an error, wherever it is
//! calculated, and never the largest number (B-744).

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

/// `t.` stands before every column, so that joins can use them too.
const TOO_LARGE: &[&str] = &[
    "t.big + 1",
    "1 + t.big",
    "t.small - 1",
    "t.big * 2",
    "t.small / -1",
    "-t.small",
    "(t.big + 1) - 1",
    "ABS(t.big + 1)",
    "CASE WHEN t.id > 0 THEN t.big + 1 ELSE 0 END",
    "CAST(t.huge AS BIGINT)",
    "CAST(t.huge AS INTEGER)",
    "CAST(-t.huge AS BIGINT)",
    "CAST(t.huge AS BIGINT) + 1",
];

const FITS: &[(&str, i64)] = &[
    ("t.big - 1", i64::MAX - 1),
    ("t.big * 1", i64::MAX),
    ("t.small + 1", i64::MIN + 1),
    ("t.small % -1", 0),
    ("-t.big", -i64::MAX),
    ("CASE WHEN t.id > 1 THEN t.big + 1 ELSE 0 END", 0),
    ("CAST(t.part AS INTEGER)", 2),
    ("CAST(-t.part AS BIGINT)", -2),
];

fn run(runtime: &RedDBRuntime, sql: &str) -> Vec<Value> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let rows = &result.result.records;
    rows.iter()
        .map(|row| row.get("v").cloned().unwrap_or(Value::Null))
        .collect()
}

fn refused(runtime: &RedDBRuntime, sql: &str) -> String {
    match runtime.execute_query(sql) {
        Ok(result) => panic!("{sql} was accepted: {:?}", result.result.records),
        Err(error) => error.to_string(),
    }
}

/// One row with the largest and the smallest number.
fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE t (id INT, big BIGINT, small BIGINT, huge FLOAT, part FLOAT, v BIGINT)",
        "CREATE TABLE other (id INT)",
        "CREATE TABLE results (id INT, v BIGINT)",
        "INSERT INTO t (id, big, huge, part, v) VALUES (1, 9223372036854775807, 1e300, 2.9, 5)",
        "UPDATE t SET small = -9223372036854775807 - 1",
        "INSERT INTO other (id) VALUES (1)",
    ] {
        run(&runtime, sql);
    }
    runtime
}

#[test]
fn a_result_that_does_not_fit_is_refused_everywhere() {
    let runtime = runtime();
    for expr in TOO_LARGE {
        for sql in [
            format!("SELECT {expr} AS v FROM t"),
            format!("UPDATE t SET v = {expr}"),
            format!("INSERT INTO results (id, v) SELECT t.id, {expr} FROM t"),
            format!("SELECT t.id FROM t WHERE {expr} > 0"),
            format!("SELECT t.id FROM t ORDER BY {expr}"),
            format!("SELECT t.id FROM t ORDER BY {expr} LIMIT 1"),
            format!("SELECT SUM({expr}) AS v FROM t"),
            format!("SELECT {expr} AS v FROM t JOIN other ON t.id = other.id"),
            format!("SELECT t.id FROM t JOIN other ON t.id = other.id WHERE {expr} > 0"),
            format!("SELECT t.id FROM t JOIN other ON t.id = other.id ORDER BY {expr}"),
        ] {
            let error = refused(&runtime, &sql);
            assert!(error.contains("numeric overflow"), "{sql}: {error}");
        }
        let stored = run(&runtime, "SELECT v FROM t");
        assert_eq!(stored, [Value::BigInt(5)], "{expr}");
        assert_eq!(run(&runtime, "SELECT v FROM results"), [], "{expr}");
    }
    let error = refused(&runtime, "UPDATE t SET big += 1");
    assert!(error.contains("numeric overflow"), "{error}");
}

#[test]
fn a_result_that_fits_is_the_same_everywhere() {
    for (expr, expected) in FITS {
        let runtime = runtime();
        let number = |values: Vec<Value>| -> Vec<String> {
            values.iter().map(|value| value.to_string()).collect()
        };
        let expected = [expected.to_string()];
        let shown = run(&runtime, &format!("SELECT {expr} AS v FROM t"));
        assert_eq!(number(shown), expected, "SELECT {expr}");
        let found = run(
            &runtime,
            &format!("SELECT t.id AS v FROM t WHERE {expr} = {}", expected[0]),
        );
        assert_eq!(number(found), ["1"], "WHERE {expr}");
        run(&runtime, &format!("UPDATE t SET v = {expr}"));
        let stored = run(&runtime, "SELECT v FROM t");
        assert_eq!(number(stored), expected, "UPDATE {expr}");
    }
}

#[test]
fn constants_and_float_results_that_do_not_fit_are_refused() {
    let runtime = runtime();
    for sql in [
        "INSERT INTO results (id, v) VALUES (1, 9223372036854775807 + 1)",
        "INSERT INTO results (id, v) VALUES (1, -(-9223372036854775807 - 1))",
        "INSERT INTO results (id, v) VALUES (1, -9223372036854775809)",
        "UPDATE t SET huge = huge * huge",
        "SELECT huge * huge AS v FROM t",
    ] {
        refused(&runtime, sql);
    }
    assert_eq!(run(&runtime, "SELECT v FROM results"), []);
    let huge = run(&runtime, "SELECT huge AS v FROM t");
    assert_eq!(huge, [Value::Float(1e300)]);
}

/// `SUM` and `AVG` count on above the largest whole number, as before.
#[test]
fn sums_above_the_largest_number_are_decimal_numbers() {
    let runtime = runtime();
    run(
        &runtime,
        "INSERT INTO t (id, big) VALUES (2, 9223372036854775807)",
    );
    let sum = Value::Float(18_446_744_073_709_551_616.0);
    let average = Value::Float(9_223_372_036_854_775_808.0);
    assert_eq!(run(&runtime, "SELECT SUM(big) AS v FROM t"), [sum.clone()]);
    assert_eq!(
        run(&runtime, "SELECT AVG(big) AS v FROM t"),
        [average.clone()]
    );
    let over = run(&runtime, "SELECT SUM(big) OVER () AS v FROM t");
    assert_eq!(over, [sum.clone(), sum]);
    let over = run(&runtime, "SELECT AVG(big) OVER () AS v FROM t");
    assert_eq!(over, [average.clone(), average]);
}

#[test]
fn counters_unsigned_and_identity_columns_stop_at_their_end() {
    let runtime = runtime();
    for sql in [
        "CREATE TABLE u (id INT, n UNSIGNED)",
        "INSERT INTO u (id, n) VALUES (1, 9223372036854775807)",
        "UPDATE u SET n = n + 1",
        "UPDATE u SET n = n + 1",
    ] {
        run(&runtime, sql);
    }
    let above = run(&runtime, "SELECT n AS v FROM u");
    assert_eq!(above, [Value::UnsignedInteger((1 << 63) + 1)]);
    refused(&runtime, "UPDATE u SET n = n * 2");

    run(&runtime, "KV PUT counters.n = 1e300");
    refused(&runtime, "KV INCR counters.n BY -1");

    run(
        &runtime,
        "CREATE TABLE s (id SMALLINT GENERATED ALWAYS AS IDENTITY, n INT)",
    );
    let rows = |count: usize| format!("INSERT INTO s (n) VALUES {}", vec!["(1)"; count].join(", "));
    // A statement has room for 8,192 tokens.
    for count in [2_000; 16].into_iter().chain([767]) {
        run(&runtime, &rows(count));
    }
    let error = refused(&runtime, &rows(1));
    assert!(error.contains("is exhausted"), "{error}");
    let last = run(&runtime, "SELECT MAX(id) AS v FROM s");
    assert_eq!(last[0].to_string(), "32767");
}

const MANY: usize = 5_000;

/// A table and a collection of documents where only the last row overflows.
fn many() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE many (id INT PRIMARY KEY, a BIGINT, v BIGINT)",
        "CREATE INDEX many_a ON many (a) USING BTREE",
        "CREATE TABLE copied (id INT, v BIGINT)",
        "CREATE DOCUMENT docs",
    ] {
        run(&runtime, sql);
    }
    let ids: Vec<usize> = (0..MANY).collect();
    for part in ids.chunks(1_000) {
        let value = |id: usize| match id + 1 {
            MANY => i64::MAX,
            _ => id as i64,
        };
        let rows: Vec<_> = part
            .iter()
            .map(|&id| format!("({id}, {}, 0)", value(id)))
            .collect();
        let documents: Vec<_> = part
            .iter()
            .map(|&id| format!("({{\"id\": {id}, \"a\": {}, \"v\": 0}})", value(id)))
            .collect();
        for sql in [
            format!("INSERT INTO many (id, a, v) VALUES {}", rows.join(", ")),
            format!("INSERT INTO docs DOCUMENT VALUES {}", documents.join(", ")),
        ] {
            run(&runtime, &sql);
        }
    }
    runtime
}

fn everything(runtime: &RedDBRuntime) -> Vec<String> {
    let mut rows = Vec::new();
    for sql in [
        "SELECT id, a, v FROM many",
        "SELECT id, a, v FROM docs",
        "SELECT id, v FROM copied",
    ] {
        let result = runtime.execute_query(sql).expect(sql).result;
        rows.extend(result.records.iter().map(|row| {
            let values = ["id", "a", "v"].map(|name| row.get(name).cloned());
            format!("{sql}: {values:?}")
        }));
    }
    rows.sort();
    rows
}

const LAST_ROW_FAILS: &[&str] = &[
    "UPDATE many SET v = a + 1",
    "UPDATE many SET a = a + 1",
    "UPDATE many SET a += 1",
    "UPDATE many SET v = a + 1 WHERE id >= 10",
    "UPDATE docs SET v = a + 1",
    "INSERT INTO copied (id, v) SELECT id, a + 1 FROM many",
    "INSERT INTO many (id, a) VALUES (4999, 1) ON CONFLICT (id) DO UPDATE SET a = a + excluded.a",
];

/// An `UPDATE` of more than 2,048 rows is written in parts.
#[test]
fn an_overflow_in_the_last_of_many_rows_changes_nothing() {
    let runtime = many();
    let before = everything(&runtime);
    assert_eq!(before.len(), 2 * MANY);
    for sql in LAST_ROW_FAILS {
        let error = refused(&runtime, sql);
        assert!(error.contains("numeric overflow"), "{sql}: {error}");
        assert!(everything(&runtime) == before, "{sql} changed rows");
    }
    // Without the last row, the same statements work.
    run(&runtime, "UPDATE many SET v = a + 1 WHERE id < 4999");
    let changed = run(&runtime, "SELECT COUNT(*) AS v FROM many WHERE v > 0");
    assert_eq!(changed, [Value::Integer(MANY as i64 - 1)]);
}

#[test]
fn a_transaction_goes_on_after_an_overflow_as_after_every_error() {
    // What still works after `failing`, and which rows are there at the end.
    let after = |runtime: &RedDBRuntime, failing: &str| {
        run(runtime, "BEGIN");
        run(runtime, "INSERT INTO copied (id, v) VALUES (-1, 7)");
        refused(runtime, failing);
        let next = [
            "SELECT id AS v FROM copied",
            "INSERT INTO copied (id, v) VALUES (-2, 8)",
            "COMMIT",
        ]
        .map(|sql| runtime.execute_query(sql).is_ok());
        let _ = runtime.execute_query("ROLLBACK");
        let rows = everything(runtime);
        let _ = runtime.execute_query("DELETE FROM copied");
        (next, rows)
    };
    let runtime = many();
    let expected = after(&runtime, "UPDATE many SET v = a / 0");
    for sql in LAST_ROW_FAILS {
        assert!(after(&runtime, sql) == expected, "{sql}");
    }
}
