//! `CAST` of a constant converts it before it is stored (B-765), and a value
//! keeps its meaning when a column of another type takes it.

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn runtime(statements: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in statements {
        change(&runtime, sql);
    }
    runtime
}

fn change(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

fn refused(runtime: &RedDBRuntime, sql: &str) -> String {
    match runtime.execute_query(sql) {
        Ok(_) => panic!("{sql} was accepted"),
        Err(error) => error.to_string(),
    }
}

/// The column `v` of the only row.
fn stored(runtime: &RedDBRuntime, from: &str) -> Value {
    let sql = format!("SELECT v FROM {from}");
    let result = runtime
        .execute_query(&sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let records = &result.result.records;
    assert_eq!(records.len(), 1, "{sql}");
    records[0].get("v").cloned().unwrap_or(Value::Null)
}

/// A constant, and what the column has to hold. `None`: an error.
type Case = (&'static str, &'static str, Option<Value>);

fn cases() -> Vec<Case> {
    vec![
        ("INT", "CAST(2.9 AS INTEGER)", Some(Value::Integer(2))),
        ("INT", "CAST(-2.9 AS BIGINT)", Some(Value::Integer(-2))),
        ("INT", "CAST('7' AS INTEGER)", Some(Value::Integer(7))),
        ("INT", "CAST(true AS INTEGER)", Some(Value::Integer(1))),
        ("INT", "CAST(NULL AS INTEGER)", Some(Value::Null)),
        ("INT", "CAST(7 AS DECIMAL)", Some(Value::Integer(7))),
        ("INT", "CAST(7 AS TEXT)", Some(Value::Integer(7))),
        ("INT", "CAST('x' AS INTEGER)", None),
        ("INT", "CAST(1e30 AS INTEGER)", None),
        ("TEXT", "CAST(2.9 AS INTEGER)", Some(Value::text("2"))),
        ("TEXT", "CAST(5 AS TEXT)", Some(Value::text("5"))),
        ("TEXT", "CAST('x' AS INTEGER)", None),
        (
            "TEXT",
            "CAST('1.5' AS DECIMAL)",
            Some(Value::text("1.5000")),
        ),
        (
            "TEXT",
            "CAST('2024-01-01' AS DATE)",
            Some(Value::text("2024-01-01")),
        ),
        (
            "TEXT",
            "CAST('2024-01-01T10:00:00Z' AS TIMESTAMP)",
            Some(Value::text("2024-01-01 10:00:00+00")),
        ),
        ("FLOAT", "CAST(3 AS FLOAT)", Some(Value::Float(3.0))),
        ("FLOAT", "CAST('1.5' AS DECIMAL)", Some(Value::Float(1.5))),
        ("BOOLEAN", "CAST(1 AS BOOLEAN)", Some(Value::Boolean(true))),
        (
            "TIMESTAMP",
            "CAST('2024-01-01T00:00:01Z' AS TIMESTAMP)",
            Some(Value::Timestamp(1_704_067_201)),
        ),
        (
            "TIMESTAMP",
            "'2024-01-01 00:00:01'::timestamp",
            Some(Value::Timestamp(1_704_067_201)),
        ),
        ("DATE", "'2024-01-01'::date", Some(Value::Date(19_723))),
        (
            "ENUM('red', 'blue')",
            "CAST('blue' AS TEXT)",
            Some(Value::EnumValue(1)),
        ),
    ]
}

#[test]
fn an_insert_stores_the_converted_constant() {
    for (kind, constant, expected) in cases() {
        let runtime = runtime(&[&format!("CREATE TABLE c (id INT, v {kind})")]);
        let sql = format!("INSERT INTO c (id, v) VALUES (1, {constant})");
        match expected {
            Some(expected) => {
                change(&runtime, &sql);
                assert_eq!(stored(&runtime, "c"), expected, "{kind}: {sql}");
            }
            None => {
                refused(&runtime, &sql);
                let left = runtime.execute_query("SELECT id FROM c").expect("read");
                assert!(left.result.records.is_empty(), "{sql}");
            }
        }
    }
}

#[test]
fn an_update_stores_the_converted_constant() {
    for (kind, constant, expected) in cases() {
        for upsert in [false, true] {
            let runtime = runtime(&[
                &format!("CREATE TABLE c (id INT PRIMARY KEY, v {kind})"),
                "INSERT INTO c (id, v) VALUES (1, NULL)",
            ]);
            let sql = if upsert {
                format!("INSERT INTO c (id, v) VALUES (1, NULL) ON CONFLICT (id) DO UPDATE SET v = {constant}")
            } else {
                format!("UPDATE c SET v = {constant} WHERE id = 1")
            };
            match &expected {
                Some(expected) => {
                    change(&runtime, &sql);
                    assert_eq!(&stored(&runtime, "c"), expected, "{kind}: {sql}");
                }
                None => {
                    refused(&runtime, &sql);
                    assert_eq!(stored(&runtime, "c"), Value::Null, "{sql}");
                }
            }
        }
    }
}

#[test]
fn a_parameter_and_a_document_are_converted_too() {
    let runtime = runtime(&[
        "CREATE TABLE c (id INT, v TEXT)",
        "CREATE DOCUMENT d",
        "INSERT INTO d DOCUMENT VALUES ({\"id\": 1, \"v\": 0})",
    ]);
    let run = |sql: &str, value: Value| {
        runtime
            .execute_query_with_params(sql, &[value])
            .map_err(|error| error.to_string())
    };
    let insert = "INSERT INTO c (id, v) VALUES (1, CAST($1 AS INTEGER))";
    let error = run(insert, Value::text("x")).expect_err("no number");
    assert!(error.contains("CAST"), "{error}");
    run(insert, Value::Float(2.9)).expect(insert);
    assert_eq!(stored(&runtime, "c"), Value::text("2"));
    let update = "UPDATE c SET v = CAST($1 AS INTEGER)";
    run(update, Value::text("x")).expect_err("no number");
    run(update, Value::Float(3.9)).expect(update);
    assert_eq!(stored(&runtime, "c"), Value::text("3"));

    change(&runtime, "UPDATE d SET v = CAST(2.9 AS INTEGER)");
    assert!(
        matches!(stored(&runtime, "d"), Value::Integer(2) | Value::BigInt(2)),
        "{:?}",
        stored(&runtime, "d")
    );
}

/// `1.5` of a `DECIMAL` column became 15000 in a `FLOAT` column.
#[test]
fn a_column_of_another_type_takes_the_value_and_not_its_storage_form() {
    let source = [
        "CREATE TABLE s (id INT, d DECIMAL, day DATE, at TIME)",
        "INSERT INTO s (id, d, day, at) VALUES (1, '1.5', '2024-01-01', '10:00:00')",
    ];
    for (kind, column, expected) in [
        ("FLOAT", "d", Value::Float(1.5)),
        ("TEXT", "d", Value::text("1.5000")),
        ("TEXT", "day", Value::text("2024-01-01")),
        ("TEXT", "at", Value::text("10:00:00")),
    ] {
        let runtime = runtime(&source);
        change(&runtime, &format!("CREATE TABLE c (id INT, v {kind})"));
        change(
            &runtime,
            &format!("INSERT INTO c (id, v) SELECT id, {column} FROM s"),
        );
        assert_eq!(stored(&runtime, "c"), expected, "INSERT {kind} {column}");
        change(&runtime, &format!("ALTER TABLE s ADD COLUMN v {kind}"));
        change(&runtime, &format!("UPDATE s SET v = {column}"));
        assert_eq!(stored(&runtime, "s"), expected, "UPDATE {kind} {column}");
    }
    let runtime = runtime(&source);
    change(&runtime, "CREATE TABLE c (id INT, v INT)");
    refused(&runtime, "INSERT INTO c (id, v) SELECT id, d FROM s");
    change(&runtime, "UPDATE s SET d = 2");
    change(&runtime, "INSERT INTO c (id, v) SELECT id, d FROM s");
    assert_eq!(stored(&runtime, "c"), Value::Integer(2));
}
