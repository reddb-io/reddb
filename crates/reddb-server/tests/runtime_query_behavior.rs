use std::sync::{Arc, Barrier};

const TEST_CERTIFICATE: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

use reddb_server::auth::{store::AuthStore, AuthConfig};
use reddb_server::{RedDBOptions, RedDBRuntime, RuntimeQueryResult, StorageDeployPreset};
use reddb_types::Value;

fn int_at(result: &RuntimeQueryResult, row: usize, column: &str) -> i64 {
    match result.result.records[row].get(column) {
        Some(Value::Integer(value)) => *value,
        other => panic!("expected integer at row {row} column {column}, got {other:?}"),
    }
}

fn timestamp_ms_at(result: &RuntimeQueryResult, row: usize, column: &str) -> i64 {
    match result.result.records[row].get(column) {
        Some(Value::TimestampMs(value)) => *value,
        other => panic!("expected timestamp_ms at row {row} column {column}, got {other:?}"),
    }
}

fn display_at(result: &RuntimeQueryResult, row: usize, column: &str) -> String {
    result.result.records[row]
        .get(column)
        .unwrap_or_else(|| panic!("missing column {column} at row {row}"))
        .display_string()
}

fn bool_at(result: &RuntimeQueryResult, row: usize, column: &str) -> bool {
    match result.result.records[row].get(column) {
        Some(Value::Boolean(value)) => *value,
        other => panic!("expected bool at row {row} column {column}, got {other:?}"),
    }
}

fn uint_at(result: &RuntimeQueryResult, row: usize, column: &str) -> u64 {
    match result.result.records[row].get(column) {
        Some(Value::UnsignedInteger(value)) => *value,
        Some(Value::Integer(value)) => *value as u64,
        other => panic!("expected unsigned integer at row {row} column {column}, got {other:?}"),
    }
}

fn number_at_any(result: &RuntimeQueryResult, row: usize, columns: &[&str]) -> f64 {
    let value = columns
        .iter()
        .find_map(|column| result.result.records[row].get(column))
        .unwrap_or_else(|| panic!("expected one of columns {columns:?} at row {row}"));
    match value {
        Value::Integer(value) => *value as f64,
        Value::UnsignedInteger(value) => *value as f64,
        Value::Float(value) => *value,
        other => panic!("expected numeric value at row {row}, got {other:?}"),
    }
}

fn text_at<'a>(result: &'a RuntimeQueryResult, row: usize, column: &str) -> &'a str {
    match result.result.records[row].get(column) {
        Some(Value::Text(value)) => value.as_ref(),
        other => panic!("expected text at row {row} column {column}, got {other:?}"),
    }
}

fn is_null_at(result: &RuntimeQueryResult, row: usize, column: &str) -> bool {
    matches!(result.result.records[row].get(column), Some(Value::Null))
}

fn collection_model(rt: &RedDBRuntime, name: &str) -> Option<reddb_server::CollectionModel> {
    rt.db()
        .catalog_model_snapshot()
        .collections
        .into_iter()
        .find(|collection| collection.name == name)
        .map(|collection| collection.model)
}

fn insert_graph_node(rt: &RedDBRuntime, label: &str, name: &str) -> u64 {
    let res = rt
        .execute_query(&format!(
            "INSERT INTO tales NODE (label, name) VALUES ('{label}', '{name}') RETURNING *"
        ))
        .expect("insert graph node");
    match res.result.records[0].get("rid") {
        Some(Value::UnsignedInteger(value)) => *value,
        Some(Value::Integer(value)) => *value as u64,
        other => panic!("expected graph node id, got {other:?}"),
    }
}

fn sorted_text_column(result: &RuntimeQueryResult, column: &str) -> Vec<String> {
    let mut values: Vec<String> = result
        .result
        .records
        .iter()
        .map(|record| match record.get(column) {
            Some(Value::Text(value)) => value.as_ref().to_string(),
            other => panic!("expected text column {column}, got {other:?}"),
        })
        .collect();
    values.sort();
    values
}

fn describe_signature(
    result: &RuntimeQueryResult,
) -> Vec<(String, String, bool, Option<String>, bool)> {
    let mut rows = result
        .result
        .records
        .iter()
        .map(|record| {
            let text = |column: &str| match record.get(column) {
                Some(Value::Text(value)) => value.as_ref().to_string(),
                other => panic!("expected text column {column}, got {other:?}"),
            };
            let bool_value = |column: &str| match record.get(column) {
                Some(Value::Boolean(value)) => *value,
                other => panic!("expected bool column {column}, got {other:?}"),
            };
            let default = match record.get("default") {
                Some(Value::Text(value)) => Some(value.as_ref().to_string()),
                Some(Value::Null) => None,
                other => panic!("expected default text/null, got {other:?}"),
            };
            (
                text("name"),
                text("type"),
                bool_value("nullable"),
                default,
                bool_value("indexed"),
            )
        })
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

#[test]
fn join_query_executes_against_real_table_rows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE TABLE users (id INT, name TEXT)")
        .expect("create users");
    rt.execute_query("CREATE TABLE orders (id INT, user_id INT, total INT)")
        .expect("create orders");
    rt.execute_query("INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 'Linus'), (3, 'Grace')")
        .expect("insert users");
    rt.execute_query(
        "INSERT INTO orders (id, user_id, total) VALUES (10, 1, 50), (11, 2, 75), (12, 99, 999)",
    )
    .expect("insert orders");

    let result = rt
        .execute_query(
            "FROM users u JOIN orders o ON u.id = o.user_id \
             RETURN u.name, o.total ORDER BY o.total",
        )
        .expect("join executes");

    assert_eq!(result.engine, "runtime-join");
    assert_eq!(result.result.len(), 2);
    assert_eq!(text_at(&result, 0, "name"), "Ada");
    assert_eq!(int_at(&result, 0, "total"), 50);
    assert_eq!(text_at(&result, 1, "name"), "Linus");
    assert_eq!(int_at(&result, 1, "total"), 75);
}

fn seed_select_led_join_tables(rt: &RedDBRuntime) {
    rt.execute_query("CREATE TABLE users (id INT, name TEXT)")
        .expect("create users");
    rt.execute_query("CREATE TABLE orders (id INT, user_id INT, region_id INT, total INT)")
        .expect("create orders");
    rt.execute_query("CREATE TABLE regions (id INT, name TEXT)")
        .expect("create regions");
    rt.execute_query("INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 'Linus'), (3, 'Grace')")
        .expect("insert users");
    rt.execute_query(
        "INSERT INTO orders (id, user_id, region_id, total) \
         VALUES (10, 1, 100, 50), (11, 2, 200, 75), (12, 99, 999, 999)",
    )
    .expect("insert orders");
    rt.execute_query("INSERT INTO regions (id, name) VALUES (100, 'NA'), (200, 'EU')")
        .expect("insert regions");
}

#[test]
fn select_led_inner_join_executes_against_real_table_rows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_select_led_join_tables(&rt);

    let result = rt
        .execute_query(
            "SELECT u.name AS user_name, o.total AS total FROM users u JOIN orders o ON u.id = o.user_id \
             ORDER BY o.total",
        )
        .expect("select-led join executes");

    assert_eq!(result.engine, "runtime-join");
    assert_eq!(result.result.len(), 2);
    assert_eq!(text_at(&result, 0, "user_name"), "Ada");
    assert_eq!(int_at(&result, 0, "total"), 50);
    assert_eq!(text_at(&result, 1, "user_name"), "Linus");
    assert_eq!(int_at(&result, 1, "total"), 75);
}

#[test]
fn select_led_outer_and_cross_join_flavors_execute() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_select_led_join_tables(&rt);

    let left = rt
        .execute_query(
            "SELECT u.name AS user_name, o.total AS total FROM users u LEFT JOIN orders o ON u.id = o.user_id \
             ORDER BY u.name",
        )
        .expect("left join executes");
    assert_eq!(left.result.len(), 3);
    assert_eq!(text_at(&left, 0, "user_name"), "Ada");
    assert_eq!(text_at(&left, 1, "user_name"), "Grace");
    assert!(is_null_at(&left, 1, "total"));

    let right = rt
        .execute_query(
            "SELECT u.name AS user_name, o.total AS total FROM users u RIGHT JOIN orders o ON u.id = o.user_id \
             ORDER BY o.total",
        )
        .expect("right join executes");
    assert_eq!(right.result.len(), 3);
    assert_eq!(int_at(&right, 2, "total"), 999);
    assert!(is_null_at(&right, 2, "user_name"));

    let full = rt
        .execute_query(
            "SELECT u.name AS user_name, o.total AS total \
             FROM users u FULL JOIN orders o ON u.id = o.user_id",
        )
        .expect("full join executes");
    assert_eq!(full.result.len(), 4);

    let cross = rt
        .execute_query(
            "SELECT u.name AS user_name, r.name AS region_name FROM users u CROSS JOIN regions r",
        )
        .expect("cross join executes");
    assert_eq!(cross.result.len(), 6);
}

#[test]
fn select_led_multiple_table_joins_execute() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_select_led_join_tables(&rt);

    let result = rt
        .execute_query(
            "SELECT u.name AS user_name, o.total AS total, r.name AS region_name \
             FROM users u JOIN orders o ON u.id = o.user_id \
             JOIN regions r ON o.region_id = r.id ORDER BY o.total",
        )
        .expect("multiple select-led joins execute");

    assert_eq!(result.engine, "runtime-join");
    assert_eq!(result.result.len(), 2);
    assert_eq!(text_at(&result, 0, "user_name"), "Ada");
    assert_eq!(int_at(&result, 0, "total"), 50);
    assert_eq!(text_at(&result, 0, "region_name"), "NA");
    assert_eq!(text_at(&result, 1, "user_name"), "Linus");
    assert_eq!(text_at(&result, 1, "region_name"), "EU");
}

#[test]
fn inner_join_on_applies_every_condition() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    for statement in [
        "CREATE TABLE tickets (id INT, owner INT, title TEXT)",
        "CREATE TABLE people (id INT, name TEXT, age INT, active BOOLEAN)",
        "CREATE TABLE tags (ticket INT, tag TEXT)",
        "INSERT INTO tickets (id, owner, title) \
         VALUES (1, 1, 't1'), (2, 2, 't2'), (3, 2, 't3'), (4, 3, 't4')",
        "INSERT INTO people (id, name, age, active) \
         VALUES (1, 'ann', 30, true), (2, 'bob', 40, false), (3, 'cid', NULL, true)",
        "INSERT INTO tags (ticket, tag) VALUES (2, 'red'), (3, 'blue'), (4, 'red')",
    ] {
        rt.execute_query(statement)
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    let titles = |sql: &str, params: &[Value]| {
        let result = rt
            .execute_query_with_params(sql, params)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        sorted_text_column(&result, "title").join(" ")
    };

    for (condition, expected) in [
        ("p.id = 2", "t2 t3"),
        ("2 = p.id", "t2 t3"),
        ("p.name = 'bob'", "t2 t3"),
        ("p.active = false", "t2 t3"),
        ("p.active", "t1 t4"),
        ("NOT p.active", "t2 t3"),
        ("p.age > 35", "t2 t3"),
        ("p.id <> 2", "t1 t4"),
        ("p.age IS NULL", "t4"),
        ("p.name LIKE 'b%'", "t2 t3"),
        ("p.id IN (1, 2)", "t1 t2 t3"),
        ("p.id BETWEEN 1 AND 2", "t1 t2 t3"),
        ("LOWER(p.name) = 'bob'", "t2 t3"),
        ("p.id + 1 = 3", "t2 t3"),
        ("(p.name = 'bob' OR p.name = 'cid')", "t2 t3 t4"),
        ("t.id = p.id", "t1 t2"),
        ("t.id > p.id", "t3 t4"),
        ("p.id = 2 AND t.id = 3", "t3"),
        ("p.id = 2 WHERE t.id = 3", "t3"),
        ("p.id = -2", ""),
        ("p.name = NULL", ""),
        ("age = 40", "t2 t3"),
    ] {
        let sql = format!(
            "SELECT t.title AS title FROM tickets t JOIN people p ON t.owner = p.id AND {condition}"
        );
        assert_eq!(titles(&sql, &[]), expected, "{sql}");
    }

    for (on, expected) in [
        ("p.id = 2 AND t.owner = p.id", "t2 t3"),
        ("(t.owner = p.id AND p.id = 2)", "t2 t3"),
        ("t.id = t.owner AND t.owner = p.id", "t1 t2"),
        // No condition compares the two tables, so every pair is tested.
        ("p.id = 2", "t1 t2 t3 t4"),
        ("t.id = t.owner", "t1 t1 t1 t2 t2 t2"),
        ("1 = 1", "t1 t1 t1 t2 t2 t2 t3 t3 t3 t4 t4 t4"),
        (
            "t.owner = p.id AND p.id = 2 OR p.id = 3",
            "t1 t2 t2 t3 t3 t4",
        ),
    ] {
        let sql = format!("SELECT t.title AS title FROM tickets t JOIN people p ON {on}");
        assert_eq!(titles(&sql, &[]), expected, "{sql}");
    }

    for (rest, expected) in [
        ("AND p.id = 2 JOIN tags g ON g.ticket = t.id", "t2 t3"),
        ("JOIN tags g ON g.ticket = t.id AND g.tag = 'red'", "t2 t4"),
        (
            "JOIN tags g ON g.ticket = t.id AND g.tag = 'red' AND p.id = 3",
            "t4",
        ),
        ("AND p.id = 2 ORDER BY t.id DESC LIMIT 1", "t3"),
    ] {
        let sql = format!(
            "SELECT t.title AS title FROM tickets t JOIN people p ON t.owner = p.id {rest}"
        );
        assert_eq!(titles(&sql, &[]), expected, "{sql}");
    }

    let sql = "SELECT t.title AS title FROM tickets t \
               JOIN people p ON t.owner = p.id AND p.name = $1 AND t.id > $2";
    let bob = Value::text("bob".to_string());
    assert_eq!(titles(sql, &[bob.clone(), Value::Integer(2)]), "t3");
    assert_eq!(titles(sql, &[bob, Value::Integer(1)]), "t2 t3");

    let result = rt
        .execute_query(
            "SELECT p.name AS name, COUNT(*) AS n FROM tickets t \
             JOIN people p ON t.owner = p.id AND p.id = 2 GROUP BY p.name",
        )
        .expect("grouped join");
    assert_eq!(result.result.len(), 1);
    assert_eq!(text_at(&result, 0, "name"), "bob");
    assert_eq!(uint_at(&result, 0, "n"), 2);

    // Writes that read a join, or have conditions of their own.
    let left_after = |statement: &str| {
        rt.execute_query(statement)
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
        titles("SELECT title FROM tickets", &[])
    };
    assert_eq!(
        left_after(
            "UPDATE tickets SET title = 'mine' FROM people p \
             WHERE tickets.owner = p.id AND p.id = 1"
        ),
        "mine t2 t3 t4"
    );
    assert_eq!(
        left_after(
            "MERGE INTO tickets t USING people p ON t.id = p.id AND p.id > 0 \
             WHEN MATCHED THEN UPDATE SET title = p.name \
             WHEN NOT MATCHED THEN INSERT (id, owner, title) VALUES (9, 9, 'new')"
        ),
        "ann bob cid t4"
    );
    assert_eq!(
        left_after("DELETE FROM tickets USING people p WHERE tickets.owner = p.id AND p.id = 3"),
        "ann bob cid"
    );
    assert_eq!(
        left_after(
            "DELETE FROM tickets WHERE id IN (SELECT t.id FROM tickets t \
             JOIN people p ON t.owner = p.id AND p.id = 2)"
        ),
        "ann"
    );
}

fn seed_subquery_expression_tables(rt: &RedDBRuntime) {
    rt.execute_query("CREATE TABLE t (id INT, name TEXT)")
        .expect("create t");
    rt.execute_query("CREATE TABLE other (id INT, name TEXT, value INT)")
        .expect("create other");
    rt.execute_query("INSERT INTO t (id, name) VALUES (1, 'one'), (2, 'two'), (3, 'three')")
        .expect("insert t");
    rt.execute_query(
        "INSERT INTO other (id, name, value) \
         VALUES (1, 'x', 10), (2, 'y', 20), (3, 'x', 30)",
    )
    .expect("insert other");
}

#[test]
fn subquery_expr_in_predicate_executes_uncorrelated_select() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_subquery_expression_tables(&rt);

    let result = rt
        .execute_query(
            "SELECT id, name FROM t \
             WHERE id IN (SELECT id FROM other WHERE name = 'x') ORDER BY id",
        )
        .expect("IN subquery executes");

    assert_eq!(result.result.len(), 2);
    assert_eq!(int_at(&result, 0, "id"), 1);
    assert_eq!(text_at(&result, 0, "name"), "one");
    assert_eq!(int_at(&result, 1, "id"), 3);
}

#[test]
fn subquery_expr_scalar_comparison_executes() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_subquery_expression_tables(&rt);

    let result = rt
        .execute_query("SELECT id, name FROM t WHERE id = (SELECT MAX(id) FROM other)")
        .expect("scalar subquery executes");

    assert_eq!(result.result.len(), 1);
    assert_eq!(int_at(&result, 0, "id"), 3);
    assert_eq!(text_at(&result, 0, "name"), "three");
}

#[test]
fn subquery_expr_scalar_projection_executes() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_subquery_expression_tables(&rt);

    let result = rt
        .execute_query("SELECT name, (SELECT COUNT(*) FROM other) AS n FROM t ORDER BY id LIMIT 1")
        .expect("projection scalar subquery executes");

    assert_eq!(result.result.len(), 1);
    assert_eq!(text_at(&result, 0, "name"), "one");
    assert_eq!(int_at(&result, 0, "n"), 3);
}

#[test]
fn subquery_expr_scalar_multi_row_errors() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_subquery_expression_tables(&rt);

    let err = rt
        .execute_query("SELECT id FROM t WHERE id = (SELECT id FROM other)")
        .expect_err("multi-row scalar subquery must error");

    assert!(
        err.to_string()
            .contains("scalar subquery returned more than one row"),
        "unexpected error: {err}"
    );
}

#[test]
fn subquery_expr_correlated_subquery_errors() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_subquery_expression_tables(&rt);

    let err = rt
        .execute_query(
            "SELECT id FROM t \
             WHERE id = (SELECT id FROM other WHERE other.id = t.id)",
        )
        .expect_err("correlated subquery must error");

    assert!(
        err.to_string().contains("NOT_YET_SUPPORTED")
            && err.to_string().contains("correlated subqueries"),
        "unexpected error: {err}"
    );
}

fn seed_concat_tables(rt: &RedDBRuntime) {
    rt.execute_query("CREATE TABLE concat_t (id INT, name TEXT, other TEXT)")
        .expect("create concat_t");
    rt.execute_query("INSERT INTO concat_t (id, name, other) VALUES (7, 'alice', 'smith')")
        .expect("insert concat_t");
}

#[test]
fn concat_operator_literal_column_and_mixed_values_return_plain_text() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_concat_tables(&rt);

    let literal = rt
        .execute_query("SELECT 'a' || 'b' AS v")
        .expect("literal concat executes");
    assert_eq!(text_at(&literal, 0, "v"), "ab");

    let column_literal = rt
        .execute_query("SELECT name || '!' AS v FROM concat_t LIMIT 1")
        .expect("column literal concat executes");
    assert_eq!(text_at(&column_literal, 0, "v"), "alice!");

    let column_column = rt
        .execute_query("SELECT name || other AS v FROM concat_t LIMIT 1")
        .expect("column column concat executes");
    assert_eq!(text_at(&column_column, 0, "v"), "alicesmith");

    let mixed = rt
        .execute_query("SELECT name || ' (' || id || ')' AS v FROM concat_t LIMIT 1")
        .expect("mixed concat executes");
    assert_eq!(text_at(&mixed, 0, "v"), "alice (7)");
}

#[test]
fn concat_operator_formats_typed_values_on_either_side_and_in_chains() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err}"))
    };
    run(
        "CREATE TABLE parts (n INT, big BIGINT, f FLOAT, amount DECIMAL, \
         active BOOLEAN, day DATE, label TEXT)",
    );
    run(
        "INSERT INTO parts (n, big, f, amount, active, day, label) VALUES \
         (7, 9007199254740993, 2.5, '1.23', true, '2024-02-29', 'item')",
    );
    for (expr, expected) in [
        ("n || label", "7item"),
        ("label || n", "item7"),
        ("big || ':' || f", "9007199254740993:2.5"),
        (
            "amount || ':' || active || ':' || day",
            "1.2300:true:2024-02-29",
        ),
        (
            "day || ':' || active || ':' || amount",
            "2024-02-29:true:1.2300",
        ),
        ("label || (n || '!')", "item7!"),
        ("CONCAT(label, NULL, n)", "item7"),
    ] {
        let sql = format!("SELECT {expr} AS v FROM parts");
        assert_eq!(text_at(&run(&sql), 0, "v"), expected, "{sql}");
    }
    for (expr, expected) in [
        ("7 || 'x'", "7x"),
        ("'x' || 7", "x7"),
        ("true || '-' || 3", "true-3"),
        ("CONCAT('x', NULL, 'y')", "xy"),
    ] {
        let sql = format!("SELECT {expr} AS v");
        assert_eq!(text_at(&run(&sql), 0, "v"), expected, "{sql}");
    }
    for expr in [
        "NULL || n",
        "n || NULL",
        "label || NULL || n",
        "n || NULL || label",
    ] {
        let sql = format!("SELECT {expr} AS v FROM parts");
        assert_eq!(
            run(&sql).result.records[0].get("v"),
            Some(&Value::Null),
            "{sql}"
        );
    }
}

#[test]
fn concat_operator_preserves_native_column_formatting() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err}"))
    };
    run("CREATE TABLE assets (token UUID, mac MACADDR, link ROWREF, label TEXT, missing TEXT)");
    run("INSERT INTO assets (token, mac, link, label, missing) VALUES \
         ('00112233-4455-6677-8899-aabbccddeeff', '01:23:45:67:89:ab', 'row:other:42', 'item', NULL)");
    let source = run("SELECT token FROM assets");
    assert_eq!(
        source.result.records[0].get("token"),
        Some(&Value::Uuid(
            0x00112233445566778899aabbccddeeff_u128.to_be_bytes()
        ))
    );
    for (expr, expected) in [
        ("label || token", "item00112233-4455-6677-8899-aabbccddeeff"),
        ("token || label", "00112233-4455-6677-8899-aabbccddeeffitem"),
        ("mac || '/' || link", "01:23:45:67:89:ab/row:other:42"),
        (
            "CONCAT(label, missing, token)",
            "item00112233-4455-6677-8899-aabbccddeeff",
        ),
    ] {
        let sql = format!("SELECT {expr} AS v FROM assets");
        assert_eq!(text_at(&run(&sql), 0, "v"), expected, "{sql}");
    }
    let null = run("SELECT missing || token AS v FROM assets");
    assert_eq!(null.result.records[0].get("v"), Some(&Value::Null));
}

#[test]
fn concat_operator_handles_bound_values_and_nulls() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    seed_concat_tables(&rt);
    let sql = "SELECT $1 || name || $2 AS v FROM concat_t";
    for (left, right, expected) in [
        (
            Value::Integer(7),
            Value::Boolean(false),
            Value::text("7alicefalse"),
        ),
        (
            Value::Date(0),
            Value::Decimal(12_300),
            Value::text("1970-01-01alice1.2300"),
        ),
        (
            Value::Email("a@example.com".into()),
            Value::Url("https://example.com/".into()),
            Value::text("a@example.comalicehttps://example.com/"),
        ),
        (Value::Null, Value::Integer(7), Value::Null),
        (Value::Integer(7), Value::Null, Value::Null),
    ] {
        let result = rt
            .execute_query_with_params(sql, &[left, right])
            .expect(sql);
        assert_eq!(result.result.records[0].get("v"), Some(&expected));
    }
}

#[test]
fn concat_function_uses_same_plain_text_coercion_as_operator() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_concat_tables(&rt);

    let literal = rt
        .execute_query("SELECT CONCAT('a', 'b') AS v")
        .expect("literal CONCAT executes");
    assert_eq!(text_at(&literal, 0, "v"), "ab");

    let column_literal = rt
        .execute_query("SELECT CONCAT(name, '!') AS v FROM concat_t LIMIT 1")
        .expect("column literal CONCAT executes");
    assert_eq!(text_at(&column_literal, 0, "v"), "alice!");
}

#[test]
fn unaliased_expression_columns_use_source_text_labels() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE TABLE expr_label_t (id INT, name TEXT)")
        .expect("create expr_label_t");
    rt.execute_query("INSERT INTO expr_label_t (id, name) VALUES (8, 'alice')")
        .expect("insert expr_label_t");

    let upper = rt
        .execute_query("SELECT UPPER(name) FROM expr_label_t LIMIT 1")
        .expect("UPPER projection executes");
    assert_eq!(upper.result.columns, vec!["UPPER(name)"]);
    assert_eq!(text_at(&upper, 0, "UPPER(name)"), "ALICE");

    let mul = rt
        .execute_query("SELECT id * 2 FROM expr_label_t LIMIT 1")
        .expect("multiply projection executes");
    assert_eq!(mul.result.columns, vec!["id * 2"]);
    assert_eq!(int_at(&mul, 0, "id * 2"), 16);

    let concat = rt
        .execute_query("SELECT name || '!' FROM expr_label_t LIMIT 1")
        .expect("concat projection executes");
    assert_eq!(concat.result.columns, vec!["name || '!'"]);
    assert_eq!(text_at(&concat, 0, "name || '!'"), "alice!");

    let coalesce = rt
        .execute_query("SELECT COALESCE(name, 'fb') FROM expr_label_t LIMIT 1")
        .expect("COALESCE projection executes");
    assert_eq!(coalesce.result.columns, vec!["COALESCE(name, 'fb')"]);
    assert_eq!(text_at(&coalesce, 0, "COALESCE(name, 'fb')"), "alice");

    let aliased = rt
        .execute_query("SELECT UPPER(name) AS upn FROM expr_label_t LIMIT 1")
        .expect("aliased UPPER projection executes");
    assert_eq!(aliased.result.columns, vec!["upn"]);
    assert_eq!(text_at(&aliased, 0, "upn"), "ALICE");
}

#[test]
fn current_time_bare_builtins_are_single_row_scalars_and_work_in_expressions() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");

    let current_timestamp = rt
        .execute_query("SELECT CURRENT_TIMESTAMP AS ts")
        .expect("CURRENT_TIMESTAMP executes");
    assert_eq!(current_timestamp.result.records.len(), 1);
    let ts = timestamp_ms_at(&current_timestamp, 0, "ts");

    let now = rt
        .execute_query("SELECT NOW() AS ts")
        .expect("NOW executes");
    assert_eq!(now.result.records.len(), 1);
    let now_ts = timestamp_ms_at(&now, 0, "ts");
    assert!(
        (ts - now_ts).abs() <= 1_000,
        "CURRENT_TIMESTAMP {ts} should be close to NOW() {now_ts}"
    );

    let current_date = rt
        .execute_query("SELECT CURRENT_DATE AS d")
        .expect("CURRENT_DATE executes");
    assert_eq!(current_date.result.records.len(), 1);
    let date = display_at(&current_date, 0, "d");
    assert_eq!(date.len(), 10);
    assert_eq!(date.as_bytes()[4], b'-');
    assert_eq!(date.as_bytes()[7], b'-');

    let current_time = rt
        .execute_query("SELECT CURRENT_TIME AS t")
        .expect("CURRENT_TIME executes");
    assert_eq!(current_time.result.records.len(), 1);
    let time = display_at(&current_time, 0, "t");
    assert_eq!(time.len(), 8);
    assert_eq!(time.as_bytes()[2], b':');
    assert_eq!(time.as_bytes()[5], b':');

    // `created_at` is a reserved system-envelope field (ADR 0057) unless the
    // table opts into managed timestamps; this test only needs an ordinary
    // timestamp column to exercise CURRENT_TIMESTAMP, so use a non-reserved name.
    rt.execute_query("CREATE TABLE time_t (recorded_at TIMESTAMP_MS, name TEXT)")
        .expect("create time_t");
    rt.execute_query("INSERT INTO time_t (recorded_at, name) VALUES (32503680000000, 'future')")
        .expect("insert time_t");
    let projected = rt
        .execute_query("SELECT recorded_at >= CURRENT_TIMESTAMP - 86400000 AS keep_row FROM time_t")
        .expect("CURRENT_TIMESTAMP expression projects");
    assert_eq!(projected.result.records.len(), 1);
    assert!(bool_at(&projected, 0, "keep_row"));
    let filtered = rt
        .execute_query("SELECT name FROM time_t WHERE recorded_at >= CURRENT_TIMESTAMP - 86400000")
        .expect("CURRENT_TIMESTAMP works in WHERE expression");
    assert_eq!(filtered.result.records.len(), 1);
    assert_eq!(text_at(&filtered, 0, "name"), "future");
}

#[test]
fn describe_table_returns_declared_columns_and_index_flags() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query(
        "CREATE TABLE describe_users (\
         id INT PRIMARY KEY, \
         email TEXT NOT NULL, \
         name TEXT DEFAULT = 'unknown', \
         age INT\
         )",
    )
    .expect("create describe_users");
    rt.execute_query("CREATE INDEX idx_describe_users_email ON describe_users (email) USING HASH")
        .expect("create email index");

    let described = rt
        .execute_query("DESCRIBE describe_users")
        .expect("DESCRIBE executes");
    assert_eq!(
        described.result.columns,
        vec!["name", "type", "nullable", "default", "indexed"]
    );
    assert_eq!(described.result.records.len(), 4);
    assert_eq!(
        sorted_text_column(&described, "name"),
        vec!["age", "email", "id", "name"]
    );

    let row_named = |name: &str| {
        described
            .result
            .records
            .iter()
            .position(|record| {
                matches!(record.get("name"), Some(Value::Text(value)) if value.as_ref() == name)
            })
            .unwrap_or_else(|| panic!("missing DESCRIBE row for {name}"))
    };

    let id = row_named("id");
    assert_eq!(text_at(&described, id, "type"), "INT");
    assert!(!bool_at(&described, id, "nullable"));

    let email = row_named("email");
    assert_eq!(text_at(&described, email, "type"), "TEXT");
    assert!(!bool_at(&described, email, "nullable"));
    assert!(bool_at(&described, email, "indexed"));

    let name = row_named("name");
    assert!(bool_at(&described, name, "nullable"));
    assert_eq!(text_at(&described, name, "default"), "unknown");

    let age = row_named("age");
    assert!(bool_at(&described, age, "nullable"));
    assert!(is_null_at(&described, age, "default"));
    assert!(!bool_at(&described, age, "indexed"));
}

#[test]
fn describe_unknown_collection_reports_clear_error() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let err = rt
        .execute_query("DESCRIBE missing_collection")
        .unwrap_err()
        .to_string();
    assert!(err.contains("COLLECTION_NOT_FOUND"), "{err}");
}

#[test]
fn show_create_table_round_trips_declared_schema_and_indexes() {
    let original = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    original
        .execute_query(
            "CREATE TABLE show_create_users (\
             id INT PRIMARY KEY, \
             email TEXT NOT NULL UNIQUE, \
             name TEXT DEFAULT = 'unknown', \
             active BOOLEAN DEFAULT = true, \
             score FLOAT DEFAULT = 1.5\
             )",
        )
        .expect("create original table");
    original
        .execute_query(
            "CREATE INDEX idx_show_create_users_email ON show_create_users (email) USING HASH",
        )
        .expect("create email index");

    let shown = original
        .execute_query("SHOW CREATE TABLE show_create_users")
        .expect("SHOW CREATE TABLE executes");
    assert_eq!(shown.result.columns, vec!["ddl"]);
    assert_eq!(shown.result.records.len(), 1);
    let ddl = text_at(&shown, 0, "ddl");
    assert!(ddl.contains("CREATE TABLE show_create_users"), "{ddl}");
    assert!(
        ddl.contains(
            "CREATE INDEX idx_show_create_users_email ON show_create_users (email) USING HASH"
        ),
        "{ddl}"
    );

    let fresh = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("fresh runtime boots");
    for statement in ddl
        .split(';')
        .map(str::trim)
        .filter(|stmt| !stmt.is_empty())
    {
        fresh
            .execute_query(statement)
            .unwrap_or_else(|err| panic!("DDL statement failed: {statement}\n{err}"));
    }

    let original_describe = original
        .execute_query("DESCRIBE show_create_users")
        .expect("describe original");
    let fresh_describe = fresh
        .execute_query("DESCRIBE show_create_users")
        .expect("describe fresh");
    assert_eq!(
        describe_signature(&fresh_describe),
        describe_signature(&original_describe)
    );
}

#[test]
fn show_create_unknown_collection_reports_clear_error() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let err = rt
        .execute_query("SHOW CREATE TABLE missing_collection")
        .unwrap_err()
        .to_string();
    assert!(err.contains("COLLECTION_NOT_FOUND"), "{err}");
}

#[test]
fn config_reference_compares_stored_value_without_reparsing_sql() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE TABLE tokens (id INT, token TEXT)")
        .expect("create tokens");
    rt.execute_query("INSERT INTO tokens (id, token) VALUES (1, 'normal_id'), (2, 'other_id')")
        .expect("insert tokens");

    rt.execute_query("SET CONFIG my.attack = '1=1 OR 1=1'")
        .expect("store injection-shaped config");
    let blocked = rt
        .execute_query("SELECT id FROM tokens WHERE token = $config.my.attack")
        .expect("config predicate executes");
    assert_eq!(
        blocked.result.len(),
        0,
        "stored config payload must be compared as text, not parsed as SQL"
    );

    rt.execute_query("SET CONFIG my.attack = 'normal_id'")
        .expect("store matching config");
    let matched = rt
        .execute_query("SELECT id FROM tokens WHERE token = $config.my.attack")
        .expect("config predicate executes");
    assert_eq!(matched.result.len(), 1);
    assert_eq!(int_at(&matched, 0, "id"), 1);
}

#[test]
fn secret_reference_masks_projection_and_updates_vault_value() {
    let dir = tempfile::Builder::new()
        .prefix("reddb-test-runtime-secret-")
        .tempdir()
        .expect("temp dir");
    let path = dir.path().join("runtime-secret-test.rdb");

    let options = RedDBOptions::persistent(&path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless storage profile should expose pager");
    let rt = RedDBRuntime::with_options(options).expect("runtime boots");
    let pager = rt
        .db()
        .store()
        .pager()
        .expect("persistent runtime has pager")
        .clone();
    let auth_store = Arc::new(
        AuthStore::with_vault_certificate(AuthConfig::default(), pager, TEST_CERTIFICATE)
            .expect("vault opens"),
    );
    rt.set_auth_store(Arc::clone(&auth_store));

    rt.execute_query("CREATE TABLE tokens (id INT, token TEXT)")
        .expect("create tokens");
    rt.execute_query("INSERT INTO tokens (id, token) VALUES (1, 'normal_id'), (2, 'other_id')")
        .expect("insert tokens");

    rt.execute_query("SET SECRET my.attack = '1=1 OR 1=1'")
        .expect("store injection-shaped secret");
    let projected = rt
        .execute_query("SELECT $secret.my.attack AS secret_value FROM tokens LIMIT 1")
        .expect("secret projection executes");
    assert!(matches!(
        projected.result.records[0].get("secret_value"),
        Some(Value::Secret(_))
    ));
    assert_eq!(display_at(&projected, 0, "secret_value"), "***");
    let revealed = rt
        .execute_query("VAULT REVEAL red.vault.my.attack")
        .expect("reveal canonical vault entry");
    assert_eq!(text_at(&revealed, 0, "value"), "1=1 OR 1=1");
    assert!(auth_store.vault_kv_get("my.attack").is_none());
    assert_eq!(
        rt.execute_query("SELECT id FROM tokens WHERE token = $secret.my.attack")
            .expect("compare injection-shaped secret as data")
            .result
            .len(),
        0
    );

    rt.execute_query("SET SECRET my.attack = 'normal_id'")
        .expect("store matching secret");
    let revealed = rt
        .execute_query("VAULT REVEAL red.vault.my.attack")
        .expect("reveal updated canonical vault entry");
    assert_eq!(text_at(&revealed, 0, "value"), "normal_id");
    let matched = rt
        .execute_query("SELECT id FROM tokens WHERE token = $secrets.default.my.attack")
        .expect("filter by updated secret");
    assert_eq!(matched.result.len(), 1);
    assert_eq!(int_at(&matched, 0, "id"), 1);

    drop(rt);
}

// ── Issue #299 conformance: queue full → DLQ routing ─────────────────────────

#[test]
fn event_routes_to_outbox_dlq_when_target_queue_full() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE QUEUE user_events MAX_SIZE 1")
        .expect("create queue");
    rt.execute_query("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO user_events")
        .expect("create table with events");

    // First insert fills the queue (max_size=1).
    rt.execute_query("INSERT INTO users (id, name) VALUES (1, 'Alice')")
        .expect("first insert");

    // Second insert should overflow and route to DLQ.
    rt.execute_query("INSERT INTO users (id, name) VALUES (2, 'Bob')")
        .expect("second insert");

    // DLQ must exist and hold the overflow event.
    let dlq_result = rt
        .execute_query("QUEUE LEN user_events_outbox_dlq")
        .expect("DLQ is queryable");
    let dlq_len = match dlq_result.result.records[0].get("len") {
        Some(Value::UnsignedInteger(n)) => *n as usize,
        other => panic!("expected len, got {other:?}"),
    };
    assert!(
        dlq_len >= 1,
        "overflow event should be in user_events_outbox_dlq, got {dlq_len}"
    );
}

#[test]
fn target_queue_stays_at_max_size_on_overflow() {
    // Verifies the drain retry path: the original queue is not written past
    // its max_size — overflow goes to DLQ instead.
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE QUEUE orders_events MAX_SIZE 1")
        .expect("create queue");
    rt.execute_query("CREATE TABLE orders (id INT) WITH EVENTS TO orders_events")
        .expect("create table");

    rt.execute_query("INSERT INTO orders (id) VALUES (1)")
        .expect("first insert");
    rt.execute_query("INSERT INTO orders (id) VALUES (2)")
        .expect("second insert");
    rt.execute_query("INSERT INTO orders (id) VALUES (3)")
        .expect("third insert");

    // Original queue must not exceed max_size.
    let q_result = rt
        .execute_query("QUEUE LEN orders_events")
        .expect("queue is queryable");
    let q_len = match q_result.result.records[0].get("len") {
        Some(Value::UnsignedInteger(n)) => *n as usize,
        other => panic!("expected len, got {other:?}"),
    };
    assert_eq!(
        q_len, 1,
        "target queue must not exceed max_size; overflow routed to DLQ"
    );

    // DLQ must have the 2 overflow events.
    let dlq_result = rt
        .execute_query("QUEUE LEN orders_events_outbox_dlq")
        .expect("DLQ is queryable");
    let dlq_len = match dlq_result.result.records[0].get("len") {
        Some(Value::UnsignedInteger(n)) => *n as usize,
        other => panic!("expected len, got {other:?}"),
    };
    assert_eq!(dlq_len, 2, "two overflow events should be in DLQ");
}

#[test]
fn dlq_is_auto_created_on_first_overflow() {
    // Verifies DLQ auto-creation — no explicit CREATE QUEUE for the DLQ.
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE QUEUE logs_events MAX_SIZE 1")
        .expect("create queue");
    rt.execute_query("CREATE TABLE logs (msg TEXT) WITH EVENTS TO logs_events")
        .expect("create table");

    rt.execute_query("INSERT INTO logs (msg) VALUES ('first')")
        .expect("first insert");
    rt.execute_query("INSERT INTO logs (msg) VALUES ('second')")
        .expect("second insert → DLQ");

    // DLQ was never explicitly created but must exist now.
    let dlq_check = rt.execute_query("QUEUE LEN logs_events_outbox_dlq");
    assert!(
        dlq_check.is_ok(),
        "DLQ should be auto-created on first overflow: {:?}",
        dlq_check.err()
    );
    let dlq_len = match dlq_check.unwrap().result.records[0].get("len") {
        Some(Value::UnsignedInteger(n)) => *n as usize,
        other => panic!("expected len, got {other:?}"),
    };
    assert_eq!(dlq_len, 1, "one event in auto-created DLQ");
}

// ── Issue #414: SELECT row-projection must surface graph entities ────────────

#[test]
fn select_star_returns_graph_entities_inserted_into_collection() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')")
        .expect("insert node");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('prince', 'Prince Charming')")
        .expect("insert second node");
    rt.execute_query(
        "INSERT INTO tales EDGE (label, from, to) VALUES ('rescues', 'prince', 'cinderella')",
    )
    .expect("insert edge");

    let all = rt
        .execute_query("SELECT * FROM tales")
        .expect("SELECT * executes");
    assert_eq!(
        all.result.len(),
        3,
        "graph nodes and edges must surface in SELECT * (got {} rows)",
        all.result.len()
    );
    let mut entity_types: Vec<String> = all
        .result
        .records
        .iter()
        .map(|record| match record.get("red_entity_type") {
            Some(Value::Text(value)) => value.as_ref().to_string(),
            other => panic!("expected red_entity_type text, got {other:?}"),
        })
        .collect();
    entity_types.sort();
    assert_eq!(
        entity_types,
        vec![
            "graph_edge".to_string(),
            "graph_node".to_string(),
            "graph_node".to_string(),
        ]
    );

    let edge = all
        .result
        .records
        .iter()
        .find(|record| matches!(record.get("red_entity_type"), Some(Value::Text(t)) if t.as_ref() == "graph_edge"))
        .expect("edge row is present");
    match edge.get("label") {
        Some(Value::Text(value)) => assert_eq!(value.as_ref(), "rescues"),
        other => panic!("expected edge label text, got {other:?}"),
    }
    // #1369 — edges surface their endpoints as canonical rid references
    // (`from_rid`/`to_rid`), not raw `from`/`to`, keeping the public graph
    // envelope rid-based.
    assert!(edge.get("from_rid").is_some(), "edge exposes from_rid");
    assert!(edge.get("to_rid").is_some(), "edge exposes to_rid");
    assert!(edge.get("from").is_none(), "edge must not expose raw from");
    assert!(edge.get("to").is_none(), "edge must not expose raw to");

    let filtered = rt
        .execute_query("SELECT label, name FROM tales WHERE label = 'cinderella'")
        .expect("SELECT with WHERE executes");
    assert_eq!(
        filtered.result.len(),
        1,
        "WHERE label='cinderella' matches one node"
    );
    assert_eq!(text_at(&filtered, 0, "label"), "cinderella");
    assert_eq!(text_at(&filtered, 0, "name"), "Cinderella");
}

#[test]
fn create_graph_declares_collection_before_node_insert() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE GRAPH g").expect("create graph");
    assert_eq!(
        collection_model(&rt, "g"),
        Some(reddb_server::CollectionModel::GRAPH)
    );

    rt.execute_query("INSERT INTO g NODE (label, name) VALUES ('hero', 'Ada')")
        .expect("insert node into declared graph");
    let rows = rt
        .execute_query("SELECT label, name FROM g")
        .expect("select graph rows");
    assert_eq!(rows.result.len(), 1);
    assert_eq!(text_at(&rows, 0, "label"), "hero");
}

#[test]
fn create_vector_declares_dimension_and_metric() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE VECTOR embeddings DIM 4")
        .expect("create vector");
    rt.execute_query("CREATE VECTOR vec_rerank DIM 8 METRIC cosine")
        .expect("create vector with metric");

    let snapshot = rt.db().catalog_model_snapshot();
    let embeddings = snapshot
        .collections
        .iter()
        .find(|collection| collection.name == "embeddings")
        .expect("embeddings collection");
    assert_eq!(embeddings.model, reddb_server::CollectionModel::Vector);
    assert_eq!(embeddings.vector_dimension, Some(4));
    assert_eq!(
        embeddings.vector_metric,
        Some(reddb_server::storage::engine::distance::DistanceMetric::Cosine)
    );

    let rows = rt
        .execute_query("SHOW COLLECTIONS WHERE name IN ('embeddings', 'vec_rerank') ORDER BY name")
        .expect("show vector collections");
    assert_eq!(rows.result.len(), 2);
    assert_eq!(text_at(&rows, 0, "name"), "embeddings");
    assert_eq!(uint_at(&rows, 0, "dimension"), 4);
    assert_eq!(text_at(&rows, 0, "metric"), "cosine");
    assert_eq!(text_at(&rows, 1, "name"), "vec_rerank");
    assert_eq!(uint_at(&rows, 1, "dimension"), 8);
    assert_eq!(text_at(&rows, 1, "metric"), "cosine");
}

#[test]
fn show_collections_reports_declared_models_for_probabilistic_collections() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    for sql in [
        "CREATE TABLE t_users (id INT)",
        "CREATE GRAPH g_graph",
        "CREATE VECTOR v_embed DIM 2",
        "CREATE QUEUE q_jobs",
        "CREATE KV kv_cache",
        "CREATE TIMESERIES ts_metrics RETENTION 7 d",
        "CREATE HLL h_visitors",
        "CREATE SKETCH s_freqs",
        "CREATE FILTER f_seen",
    ] {
        rt.execute_query(sql)
            .unwrap_or_else(|err| panic!("{sql} failed: {err}"));
    }

    let rows = rt
        .execute_query(
            "SHOW COLLECTIONS WHERE name IN (\
             'f_seen', 'g_graph', 'h_visitors', 'kv_cache', 'q_jobs', \
             's_freqs', 't_users', 'ts_metrics', 'v_embed'\
             )",
        )
        .expect("show collections");
    // ADR 0087: standalone probabilistic structures live in `red.sketches`, not `SHOW COLLECTIONS`.
    assert_eq!(rows.result.len(), 6);

    for (name, model) in [
        ("g_graph", "graph"),
        ("kv_cache", "kv"),
        ("q_jobs", "queue"),
        ("t_users", "table"),
        ("ts_metrics", "time_series"),
        ("v_embed", "vector"),
    ] {
        let row = rows
            .result
            .records
            .iter()
            .find(
                |record| matches!(record.get("name"), Some(Value::Text(value)) if &**value == name),
            )
            .unwrap_or_else(|| panic!("missing row for {name}"));
        assert_eq!(
            row.get("model"),
            Some(&Value::text(model)),
            "unexpected model for {name}",
        );
    }

    let sketches = rt
        .execute_query(
            "SELECT name, kind FROM red.sketches WHERE name IN ('f_seen', 'h_visitors', 's_freqs')",
        )
        .expect("red.sketches");
    assert_eq!(sketches.result.len(), 3);
    for (name, kind) in [
        ("f_seen", "filter"),
        ("h_visitors", "hll"),
        ("s_freqs", "sketch"),
    ] {
        let row = sketches
            .result
            .records
            .iter()
            .find(
                |record| matches!(record.get("name"), Some(Value::Text(value)) if &**value == name),
            )
            .unwrap_or_else(|| panic!("missing sketch row for {name}"));
        assert_eq!(
            row.get("kind"),
            Some(&Value::text(kind)),
            "unexpected sketch kind for {name}",
        );
    }
}

#[test]
fn probabilistic_sql_read_forms_match_command_results() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");

    rt.execute_query("CREATE HLL h_visitors")
        .expect("create hll");
    rt.execute_query("HLL ADD h_visitors 'alice' 'bob' 'carol'")
        .expect("add hll elements");
    let hll_command = rt
        .execute_query("HLL COUNT h_visitors")
        .expect("command hll count");
    let hll_sql = rt
        .execute_query("SELECT CARDINALITY FROM h_visitors")
        .expect("sql hll count");
    assert_eq!(hll_sql.result.len(), 1);
    assert_eq!(
        uint_at(&hll_sql, 0, "cardinality"),
        uint_at(&hll_command, 0, "count")
    );

    rt.execute_query("CREATE SKETCH s_freqs")
        .expect("create sketch");
    rt.execute_query("SKETCH ADD s_freqs 'red' 3")
        .expect("add sketch red");
    rt.execute_query("SKETCH ADD s_freqs 'blue' 1")
        .expect("add sketch blue");
    let sketch_command = rt
        .execute_query("SKETCH COUNT s_freqs 'red'")
        .expect("command sketch count");
    let sketch_sql = rt
        .execute_query("SELECT FREQ('red') AS red_count, FREQ('blue') FROM s_freqs")
        .expect("sql sketch count");
    assert_eq!(sketch_sql.result.len(), 1);
    assert_eq!(
        uint_at(&sketch_sql, 0, "red_count"),
        uint_at(&sketch_command, 0, "estimate")
    );
    assert_eq!(uint_at(&sketch_sql, 0, "freq_2"), 1);

    rt.execute_query("CREATE FILTER f_seen")
        .expect("create filter");
    rt.execute_query("FILTER ADD f_seen 'alice'")
        .expect("add filter element");
    let filter_command = rt
        .execute_query("FILTER CHECK f_seen 'alice'")
        .expect("command filter check");
    let filter_sql = rt
        .execute_query("SELECT CONTAINS('alice') AS hit FROM f_seen WHERE hit = true")
        .expect("sql filter check");
    assert_eq!(filter_sql.result.len(), 1);
    assert_eq!(
        bool_at(&filter_sql, 0, "hit"),
        bool_at(&filter_command, 0, "exists")
    );

    let filtered_out = rt
        .execute_query("SELECT CONTAINS('missing') AS hit FROM f_seen WHERE hit = true")
        .expect("where applies to synthetic probabilistic row");
    assert_eq!(filtered_out.result.len(), 0);
}

#[test]
fn probabilistic_sql_read_forms_reject_wrong_collection_kind() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE SKETCH s_freqs")
        .expect("create sketch");

    let err = rt
        .execute_query("SELECT CARDINALITY FROM s_freqs")
        .expect_err("hll read form must reject sketch collections");
    let message = err.to_string();
    assert!(
        message.contains("only supported for hll collections"),
        "{message}"
    );
    assert!(message.contains("'s_freqs' is sketch"), "{message}");
}

#[test]
fn native_vector_collection_validates_inserts_and_searches_by_metric() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE VECTOR v DIM 2 METRIC cosine")
        .expect("create vector collection");

    for (name, x, y) in [
        ("a", 1.0, 0.0),
        ("b", 0.9, 0.1),
        ("c", 0.8, 0.2),
        ("d", 0.0, 1.0),
        ("e", 0.1, 0.9),
        ("f", 0.1, 0.4),
        ("g", 0.2, 0.2),
        ("h", 2.0, 0.0),
        ("i", 0.0, 2.0),
        ("j", 0.4, 0.4),
    ] {
        rt.execute_query(&format!(
            "INSERT INTO v VECTOR (embedding, content) VALUES ([{x}, {y}], '{name}')"
        ))
        .unwrap_or_else(|err| panic!("insert {name}: {err:?}"));
    }

    let wrong_dim = rt
        .execute_query("INSERT INTO v VECTOR (embedding, content) VALUES ([1.0, 2.0, 3.0], 'bad')")
        .expect_err("wrong vector dimension rejected");
    let wrong_dim = wrong_dim.to_string();
    assert!(wrong_dim.contains("expected 2"), "{wrong_dim}");
    assert!(wrong_dim.contains("got 3"), "{wrong_dim}");

    let cosine = rt
        .execute_query("VECTOR SEARCH v SIMILAR TO [1.0, 0.0] LIMIT 3")
        .expect("cosine search");
    assert_eq!(
        (0..cosine.result.len())
            .map(|row| text_at(&cosine, row, "content").to_string())
            .collect::<Vec<_>>(),
        vec!["a", "h", "b"]
    );
    let query = [1.0_f32, 0.0];
    let cosine_fixture = [
        ("a", [1.0_f32, 0.0]),
        ("h", [2.0_f32, 0.0]),
        ("b", [0.9_f32, 0.1]),
    ];
    for (row, (_, vector)) in cosine_fixture.iter().enumerate() {
        let expected = 1.0
            - reddb_server::storage::engine::distance::distance(
                &query,
                vector,
                reddb_server::storage::engine::distance::DistanceMetric::Cosine,
            ) as f64;
        let actual = match cosine.result.records[row].get("score") {
            Some(Value::Float(value)) => *value,
            other => panic!("expected cosine score, got {other:?}"),
        };
        assert_eq!(actual.to_bits(), expected.to_bits());
    }

    let l2 = rt
        .execute_query("VECTOR SEARCH v SIMILAR TO [0.0, 0.0] METRIC l2 LIMIT 3")
        .expect("l2 search");
    assert_eq!(
        (0..l2.result.len())
            .map(|row| text_at(&l2, row, "content").to_string())
            .collect::<Vec<_>>(),
        vec!["g", "f", "j"]
    );

    let inner_product = rt
        .execute_query("VECTOR SEARCH v SIMILAR TO [1.0, 0.0] METRIC inner_product LIMIT 3")
        .expect("inner product search");
    assert_eq!(
        (0..inner_product.result.len())
            .map(|row| text_at(&inner_product, row, "content").to_string())
            .collect::<Vec<_>>(),
        vec!["h", "a", "b"]
    );

    let threshold = rt
        .execute_query("VECTOR SEARCH v SIMILAR TO [0.0, 0.0] METRIC l2 THRESHOLD 0.1 LIMIT 10")
        .expect("l2 threshold search");
    assert_eq!(threshold.result.len(), 1);
    assert_eq!(text_at(&threshold, 0, "content"), "g");
}

#[test]
fn vector_turbo_collection_searches_with_inner_product_and_cosine() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE COLLECTION turbo_ip KIND vector.turbo DIM 2 METRIC IP")
        .expect("create vector.turbo collection");

    // Distinct enough angles to survive TurboQuant's 4-bit
    // quantization: "unit" hugs the X-axis (cosine ≈ 1, small IP),
    // "wide" sits at 45° with a much larger norm (cosine ≈ 0.707,
    // big IP), "orthogonal" is on the Y-axis. Under IP the longer
    // 45° vector wins; under cosine the X-aligned vector wins.
    for (name, x, y) in [
        ("wide", 3.0, 3.0),
        ("unit", 1.0, 0.0),
        ("orthogonal", 0.0, 1.0),
    ] {
        rt.execute_query(&format!(
            "INSERT INTO turbo_ip VECTOR (embedding, content) VALUES ([{x}, {y}], '{name}')"
        ))
        .unwrap_or_else(|err| panic!("insert {name}: {err:?}"));
    }

    let ip = rt
        .execute_query("VECTOR SEARCH turbo_ip SIMILAR TO [1.0, 0.0] LIMIT 3")
        .expect("inner product search uses collection metric");
    assert_eq!(text_at(&ip, 0, "content"), "wide");
    assert_eq!(text_at(&ip, 1, "content"), "unit");

    let cosine = rt
        .execute_query("VECTOR SEARCH turbo_ip SIMILAR TO [1.0, 0.0] METRIC cosine LIMIT 3")
        .expect("cosine search can override collection metric");
    assert_eq!(text_at(&cosine, 0, "content"), "unit");
    assert_eq!(text_at(&cosine, 1, "content"), "wide");

    let catalog = rt
        .execute_query("SHOW COLLECTIONS WHERE name = 'turbo_ip'")
        .expect("show vector.turbo collection");
    assert_eq!(uint_at(&catalog, 0, "dimension"), 2);
    assert_eq!(text_at(&catalog, 0, "metric"), "inner_product");
}

#[test]
fn vector_turbo_collection_reopens_without_tv_snapshot() {
    let dir = tempfile::Builder::new()
        .prefix("reddb-test-vector-turbo-reopen-")
        .tempdir()
        .expect("temp dir");
    let path = dir.path().join("reddb-vector-turbo-reopen.db");

    {
        let rt =
            RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime boots");
        rt.execute_query("CREATE COLLECTION turbo_reopen KIND vector.turbo DIM 2 METRIC cosine")
            .expect("create vector.turbo collection");
        rt.execute_query(
            "INSERT INTO turbo_reopen VECTOR (embedding, content) VALUES ([1.0, 0.0], 'persisted')",
        )
        .expect("insert vector");
    }

    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime reopens");
    let result = rt
        .execute_query("VECTOR SEARCH turbo_reopen SIMILAR TO [1.0, 0.0] LIMIT 1")
        .expect("search after reopen");
    assert_eq!(text_at(&result, 0, "content"), "persisted");
    assert!(!path.with_extension("tv").exists());
}

/// Acceptance check for issue #693 — `vector.turbo` SEARCH must
/// agree with the scalar oracle (`TurboQuantIndex::search` is the
/// reference implementation; the runtime SEARCH path goes through
/// the same scorer via `select_scorer()`). We insert N vectors,
/// run a query through the SQL surface, recompute the expected
/// top-k ranking through `TurboQuantIndex` directly with the same
/// codec seed, and assert order + score agreement.
#[test]
fn vector_turbo_search_matches_scalar_oracle_top_k() {
    use reddb_server::runtime::vector_turbo_kind::TURBO_CODEC_SEED;
    use reddb_server::storage::engine::distance::DistanceMetric;
    use reddb_server::storage::engine::turboquant::index::TurboQuantIndex;
    use reddb_server::storage::EntityId;

    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE COLLECTION turbo_oracle KIND vector.turbo DIM 8 METRIC cosine")
        .expect("create vector.turbo collection");

    // 32 vectors with deliberately distinct directions so the
    // 4-bit quantization preserves the top-k ranking against the
    // FP32 oracle. Each vector lives mostly along one axis with a
    // small jitter on a second axis — that's plenty of angular
    // separation for the 8-dim codec.
    let mut dataset: Vec<Vec<f32>> = Vec::with_capacity(32);
    for i in 0..32u32 {
        let axis = (i as usize) % 8;
        let off = ((i / 8) as f32) * 0.05;
        let mut v = vec![off; 8];
        v[axis] = 1.0 + (i as f32) * 0.001;
        dataset.push(v);
    }
    for (i, vector) in dataset.iter().enumerate() {
        let lit = vector
            .iter()
            .map(|v| format!("{v}"))
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!(
            "INSERT INTO turbo_oracle VECTOR (embedding, content) VALUES ([{lit}], 'v{i}')"
        ))
        .unwrap_or_else(|err| panic!("insert v{i}: {err:?}"));
    }

    // Query aligned with axis 3 — vectors 3, 11, 19, 27 are the
    // axis-3 cohort and should occupy the top 4 by cosine.
    let query_vec = [0.0_f32, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0];
    let query_lit = query_vec
        .iter()
        .map(|v| format!("{v}"))
        .collect::<Vec<_>>()
        .join(", ");
    let runtime_result = rt
        .execute_query(&format!(
            "VECTOR SEARCH turbo_oracle SIMILAR TO [{query_lit}] LIMIT 4"
        ))
        .expect("turbo search");
    assert_eq!(runtime_result.result.len(), 4);

    // Rebuild the same index through TurboQuantIndex with the
    // canonical codec seed and compare top-k ordering. This is the
    // scalar-oracle assertion: same dataset → same ordering, no
    // matter which scorer kernel `select_scorer()` picks at runtime.
    let mut oracle = TurboQuantIndex::new(8, TURBO_CODEC_SEED);
    for (i, vector) in dataset.iter().enumerate() {
        oracle.insert(EntityId::new((i + 1) as u64), vector.clone());
    }
    let oracle_hits = oracle.search(&query_vec, 4, DistanceMetric::Cosine);
    assert_eq!(oracle_hits.len(), 4);

    let runtime_ranks: Vec<String> = (0..4)
        .map(|row| text_at(&runtime_result, row, "content").to_string())
        .collect();
    let oracle_ranks: Vec<String> = oracle_hits
        .iter()
        .map(|hit| format!("v{}", hit.entity_id.raw() - 1))
        .collect();
    assert_eq!(
        runtime_ranks, oracle_ranks,
        "runtime SEARCH ranking must match the scalar TurboQuant oracle (issue #693)"
    );
}

#[test]
fn create_document_creates_a_usable_document_collection() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    // #1364 — CREATE DOCUMENT is supported: it provisions a document-model
    // collection that accepts DOCUMENT inserts and is queryable end-to-end.
    rt.execute_query("CREATE DOCUMENT docs")
        .expect("CREATE DOCUMENT provisions a document collection");
    rt.execute_query("INSERT INTO docs DOCUMENT VALUES ({\"title\":\"one\"})")
        .expect("document insert into the created collection");
    let res = rt
        .execute_query("SELECT * FROM docs")
        .expect("SELECT * over the document collection");
    assert_eq!(res.result.len(), 1, "the inserted document is returned");
}

#[test]
fn create_collection_kind_graph_matches_create_graph() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE COLLECTION cg KIND graph")
        .expect("create graph collection");
    assert_eq!(
        collection_model(&rt, "cg"),
        Some(reddb_server::CollectionModel::GRAPH)
    );

    rt.execute_query("INSERT INTO cg NODE (label, name) VALUES ('hero', 'Ada')")
        .expect("insert node into graph collection");
    let rows = rt
        .execute_query("SELECT label, name FROM cg")
        .expect("select graph collection rows");
    assert_eq!(rows.result.len(), 1);
    assert_eq!(text_at(&rows, 0, "name"), "Ada");
}

#[test]
fn create_collection_unknown_kind_is_executor_not_yet_supported() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let err = rt
        .execute_query("CREATE COLLECTION c KIND mystery")
        .expect_err("unknown collection kind rejected by executor");
    let msg = err.to_string();
    assert!(msg.contains("NOT_YET_SUPPORTED"), "{msg}");
    assert!(msg.contains("mystery"), "{msg}");
}

#[test]
fn create_hll_precision_is_reflected_in_hll_info() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE HLL h PRECISION 14")
        .expect("create hll with precision");
    let info = rt.execute_query("HLL INFO h").expect("hll info");
    assert_eq!(uint_at(&info, 0, "precision"), 14);
}

#[test]
fn aggregate_over_graph_collection_still_works() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('a', 'A')")
        .expect("insert a");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('b', 'B')")
        .expect("insert b");

    let agg = rt
        .execute_query("SELECT COUNT(*) AS n FROM tales")
        .expect("aggregate executes");
    let n = match agg.result.records[0].get("n") {
        Some(Value::UnsignedInteger(v)) => *v as usize,
        Some(Value::Integer(v)) => *v as usize,
        other => panic!("expected count value, got {other:?}"),
    };
    assert!(n >= 1, "aggregate must still see graph entities (got {n})");
}

#[test]
fn aggregate_keyword_columns_parse_and_execute_as_columns() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE TABLE tw (word TEXT, count INTEGER, tale TEXT)")
        .expect("create tw");
    rt.execute_query("INSERT INTO tw (word, count, tale) VALUES ('wolf', 5, 'lrc')")
        .expect("insert tw");

    let projected = rt
        .execute_query("SELECT count FROM tw")
        .expect("select count column");
    assert_eq!(int_at(&projected, 0, "count"), 5);

    let aggregate = rt
        .execute_query("SELECT word, SUM(count) FROM tw GROUP BY word")
        .expect("aggregate count column");
    assert_eq!(text_at(&aggregate, 0, "word"), "wolf");
    assert_eq!(
        number_at_any(&aggregate, 0, &["SUM(count)", "sum(count)"]),
        5.0
    );

    let count_star = rt
        .execute_query("SELECT COUNT(*) AS n FROM tw")
        .expect("count star still works");
    assert_eq!(int_at(&count_star, 0, "n"), 1);
}

#[test]
fn aggregate_function_keywords_can_all_be_user_column_names() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query(
        "CREATE TABLE metrics (word TEXT, sum INTEGER, avg INTEGER, min INTEGER, max INTEGER)",
    )
    .expect("create metrics");
    rt.execute_query(
        "INSERT INTO metrics (word, sum, avg, min, max) VALUES \
         ('wolf', 2, 4, 9, 10), ('wolf', 3, 8, 5, 12)",
    )
    .expect("insert metrics");

    let projected = rt
        .execute_query("SELECT sum, avg, min, max FROM metrics")
        .expect("select aggregate-keyword columns");
    assert_eq!(int_at(&projected, 0, "sum"), 2);
    assert_eq!(int_at(&projected, 0, "avg"), 4);
    assert_eq!(int_at(&projected, 0, "min"), 9);
    assert_eq!(int_at(&projected, 0, "max"), 10);

    let aggregate = rt
        .execute_query(
            "SELECT word, SUM(sum), AVG(avg), MIN(min), MAX(max) FROM metrics GROUP BY word",
        )
        .expect("aggregate keyword-named columns");
    assert_eq!(text_at(&aggregate, 0, "word"), "wolf");
    assert_eq!(number_at_any(&aggregate, 0, &["SUM(sum)", "sum(sum)"]), 5.0);
    assert_eq!(number_at_any(&aggregate, 0, &["AVG(avg)", "avg(avg)"]), 6.0);
    assert_eq!(number_at_any(&aggregate, 0, &["MIN(min)", "min(min)"]), 5.0);
    assert_eq!(
        number_at_any(&aggregate, 0, &["MAX(max)", "max(max)"]),
        12.0
    );
}

// ── Issue #416: GRAPH algorithms must resolve labels to ids ─────────────────

#[test]
fn graph_traverse_resolves_label_to_node_id() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')")
        .expect("insert");

    let by_label = rt
        .execute_query("GRAPH TRAVERSE 'cinderella'")
        .expect("traverse by label");
    assert!(
        !by_label.result.records.is_empty(),
        "GRAPH TRAVERSE must resolve a label to its node id"
    );
    let label0 = by_label
        .result
        .records
        .iter()
        .find_map(|r| match r.get("label") {
            Some(Value::Text(s)) => Some(s.as_ref().to_string()),
            _ => None,
        })
        .expect("label column present");
    assert_eq!(label0, "cinderella");
    let node_id = text_at(&by_label, 0, "node_id").to_string();

    let by_id = rt
        .execute_query(&format!("GRAPH TRAVERSE '{node_id}'"))
        .expect("traverse by numeric id");
    assert_eq!(text_at(&by_id, 0, "node_id"), node_id);
    assert_eq!(text_at(&by_id, 0, "label"), "cinderella");
}

#[test]
fn graph_neighborhood_resolves_label_to_node_id() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')")
        .expect("insert");

    let res = rt
        .execute_query("GRAPH NEIGHBORHOOD 'cinderella'")
        .expect("neighborhood by label");
    assert!(
        !res.result.records.is_empty(),
        "GRAPH NEIGHBORHOOD must resolve a label to its node id"
    );
    let node_id = text_at(&res, 0, "node_id").to_string();

    let by_id = rt
        .execute_query(&format!("GRAPH NEIGHBORHOOD '{node_id}'"))
        .expect("neighborhood by numeric id");
    assert_eq!(text_at(&by_id, 0, "node_id"), node_id);
    assert_eq!(text_at(&by_id, 0, "label"), "cinderella");
}

#[test]
fn graph_neighborhood_edges_in_filters_edge_labels() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')")
        .expect("alice");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')")
        .expect("bob");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('carol', 'Carol')")
        .expect("carol");
    rt.execute_query("INSERT INTO tales EDGE (label, from, to) VALUES ('EATS', 'alice', 'bob')")
        .expect("eats edge");
    rt.execute_query("INSERT INTO tales EDGE (label, from, to) VALUES ('KILLS', 'alice', 'carol')")
        .expect("kills edge");

    let res = rt
        .execute_query("GRAPH NEIGHBORHOOD 'alice' EDGES IN ('EATS') DEPTH 1")
        .expect("filtered neighborhood");
    let labels: Vec<String> = res
        .result
        .records
        .iter()
        .map(|record| first_text(record.get("label")))
        .collect();
    assert!(labels.iter().any(|label| label == "alice"), "{labels:?}");
    assert!(labels.iter().any(|label| label == "bob"), "{labels:?}");
    assert!(
        !labels.iter().any(|label| label == "carol"),
        "KILLS edge must be filtered out: {labels:?}"
    );
}

#[test]
fn graph_traverse_ambiguous_label_errors() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('hero', 'A')")
        .expect("insert a");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('hero', 'B')")
        .expect("insert b");

    let err = rt
        .execute_query("GRAPH TRAVERSE 'hero'")
        .expect_err("ambiguous label must error");
    let msg = format!("{err}");
    assert!(
        msg.contains("ambiguous"),
        "error should mention ambiguity, got: {msg}"
    );
}

#[test]
fn graph_neighborhood_ambiguous_label_errors() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('hero', 'A')")
        .expect("insert a");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('hero', 'B')")
        .expect("insert b");

    let err = rt
        .execute_query("GRAPH NEIGHBORHOOD 'hero'")
        .expect_err("ambiguous label must error");
    let msg = format!("{err}");
    assert!(
        msg.contains("ambiguous"),
        "error should mention ambiguity, got: {msg}"
    );
}

#[test]
fn graph_traverse_unknown_reference_errors() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')")
        .expect("insert");

    rt.execute_query("GRAPH TRAVERSE 'does_not_exist'")
        .expect_err("unknown reference must error");
}

#[test]
fn graph_shortest_path_resolves_labels_for_both_endpoints() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')")
        .expect("insert a");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')")
        .expect("insert b");

    let res = rt
        .execute_query("GRAPH SHORTEST_PATH 'alice' TO 'bob'")
        .expect("shortest path by labels");
    assert_eq!(
        res.result.records.len(),
        1,
        "SHORTEST_PATH always returns a single summary row"
    );
    let rec = &res.result.records[0];
    match rec.get("source") {
        Some(Value::Text(s)) => {
            assert_ne!(s.as_ref(), "alice", "source must be resolved to numeric id");
            assert!(s.as_ref().parse::<u64>().is_ok(), "source must be numeric");
        }
        other => panic!("expected text source, got {other:?}"),
    }
    let source_id = text_at(&res, 0, "source").to_string();
    let target_id = text_at(&res, 0, "target").to_string();

    let by_id = rt
        .execute_query(&format!(
            "GRAPH SHORTEST_PATH '{source_id}' TO '{target_id}'"
        ))
        .expect("shortest path by numeric ids");
    assert_eq!(text_at(&by_id, 0, "source"), source_id);
    assert_eq!(text_at(&by_id, 0, "target"), target_id);
}

#[test]
fn directed_path_keeps_visible_native_edge_identity_after_a_policy_change() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE GRAPH tales")
        .expect("create graph");
    let source = insert_graph_node(&rt, "LIS", "Lisbon");
    let target = insert_graph_node(&rt, "CIA", "Rome");
    let mut ids = Vec::new();
    for (weight, visible) in [(90, true), (10, false)] {
        let added = rt.execute_query(&format!(
            "INSERT INTO tales EDGE (label, from, to, weight, visible) VALUES ('flight',{source},{target},{weight},{visible}) RETURNING *"
        )).expect("insert parallel edge");
        ids.push(uint_at(&added, 0, "rid"));
    }
    let sql = r#"SELECT * FROM directed_path_edges(tales, 'dijkstra', '["LIS"]', '["CIA"]') ORDER BY step"#;
    assert_eq!(
        uint_at(&rt.execute_query(sql).expect("initial path"), 0, "edge_rid"),
        ids[1]
    );
    for ddl in [
        "CREATE POLICY all_nodes ON NODES OF tales USING (true)",
        "CREATE POLICY visible_edges ON EDGES OF tales USING (properties.visible=true)",
        "ALTER TABLE tales ENABLE ROW LEVEL SECURITY",
    ] {
        rt.execute_query(ddl).expect("configure graph policies");
    }
    assert_eq!(
        uint_at(&rt.execute_query(sql).expect("visible path"), 0, "edge_rid"),
        ids[0]
    );
}

#[test]
fn graph_shortest_path_no_path_is_explicit() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')")
        .expect("insert alice");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')")
        .expect("insert bob");

    let res = rt
        .execute_query("GRAPH SHORTEST_PATH 'alice' TO 'bob'")
        .expect("shortest path without edge executes");

    assert_eq!(res.result.records.len(), 1);
    assert!(!bool_at(&res, 0, "path_found"));
    assert!(is_null_at(&res, 0, "hop_count"));
    assert!(is_null_at(&res, 0, "total_weight"));
}

#[test]
fn grimms_showcase_graph_commands_resolve_labels() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let hansel = insert_graph_node(&rt, "hansel", "Hansel");
    let gretel = insert_graph_node(&rt, "gretel", "Gretel");
    rt.execute_query(&format!(
        "INSERT INTO tales EDGE (label, from, to, evidence) VALUES \
         ('HAS_TRAIT', {hansel}, {gretel}, 'siblings in the forest')"
    ))
    .expect("insert trait edge");

    let path = rt
        .execute_query("GRAPH SHORTEST_PATH 'hansel' TO 'gretel' ALGORITHM dijkstra")
        .expect("showcase shortest path resolves labels");
    assert_eq!(uint_at(&path, 0, "hop_count"), 1);

    let props = rt
        .execute_query("GRAPH PROPERTIES 'hansel'")
        .expect("showcase properties resolves label");
    assert_eq!(text_at(&props, 0, "name"), "Hansel");

    let centrality = rt
        .execute_query("GRAPH CENTRALITY LIMIT 2")
        .expect("showcase centrality limit executes");
    assert_eq!(centrality.result.len(), 2);
}

// ── Issue #420: EDGE insert accepts node labels in from/to ─────────────────

fn first_text(rec_field: Option<&Value>) -> String {
    match rec_field {
        Some(Value::Text(s)) => s.as_ref().to_string(),
        other => panic!("expected text, got {other:?}"),
    }
}

#[test]
fn edge_insert_resolves_labels_in_from_to() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')")
        .expect("insert alice");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')")
        .expect("insert bob");

    rt.execute_query("INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', 'alice', 'bob')")
        .expect("edge by label must succeed");

    // Verify edge is reachable via TRAVERSE
    let res = rt
        .execute_query("GRAPH TRAVERSE 'alice'")
        .expect("traverse from alice");
    let labels: Vec<String> = res
        .result
        .records
        .iter()
        .map(|r| first_text(r.get("label")))
        .collect();
    assert!(
        labels.iter().any(|l| l == "bob"),
        "edge alice→bob should make 'bob' reachable; got {labels:?}"
    );
}

#[test]
fn graph_traverse_edges_in_filters_every_hop() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')")
        .expect("alice");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')")
        .expect("bob");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('carol', 'Carol')")
        .expect("carol");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('dan', 'Dan')")
        .expect("dan");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('eve', 'Eve')")
        .expect("eve");
    rt.execute_query("INSERT INTO tales EDGE (label, from, to) VALUES ('EATS', 'alice', 'bob')")
        .expect("alice eats bob");
    rt.execute_query("INSERT INTO tales EDGE (label, from, to) VALUES ('KILLS', 'alice', 'carol')")
        .expect("alice kills carol");
    rt.execute_query("INSERT INTO tales EDGE (label, from, to) VALUES ('KILLS', 'bob', 'dan')")
        .expect("bob kills dan");
    rt.execute_query("INSERT INTO tales EDGE (label, from, to) VALUES ('EATS', 'bob', 'eve')")
        .expect("bob eats eve");

    let res = rt
        .execute_query("GRAPH TRAVERSE FROM 'alice' EDGES IN ('EATS') DEPTH 2")
        .expect("filtered traverse");
    let labels: Vec<String> = res
        .result
        .records
        .iter()
        .map(|record| first_text(record.get("label")))
        .collect();
    assert!(labels.iter().any(|label| label == "alice"), "{labels:?}");
    assert!(labels.iter().any(|label| label == "bob"), "{labels:?}");
    assert!(labels.iter().any(|label| label == "eve"), "{labels:?}");
    assert!(
        !labels
            .iter()
            .any(|label| label == "carol" || label == "dan"),
        "KILLS edges must be filtered at every hop: {labels:?}"
    );
}

#[test]
fn edge_insert_still_accepts_numeric_ids() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')")
        .expect("alice");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')")
        .expect("bob");
    // First user entity id is 102 (#421). Use TRAVERSE to discover ids.
    let res = rt
        .execute_query("GRAPH TRAVERSE 'alice'")
        .expect("traverse");
    let aid: u64 = match res.result.records[0].get("node_id") {
        Some(Value::Text(s)) => s.as_ref().parse().expect("numeric id"),
        other => panic!("unexpected node_id: {other:?}"),
    };
    let res = rt.execute_query("GRAPH TRAVERSE 'bob'").expect("traverse");
    let bid: u64 = match res.result.records[0].get("node_id") {
        Some(Value::Text(s)) => s.as_ref().parse().expect("numeric id"),
        other => panic!("unexpected node_id: {other:?}"),
    };
    rt.execute_query(&format!(
        "INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', {aid}, {bid})"
    ))
    .expect("numeric edge");
}

#[test]
fn edge_insert_mixed_label_and_id() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')")
        .expect("alice");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')")
        .expect("bob");
    let res = rt.execute_query("GRAPH TRAVERSE 'bob'").expect("traverse");
    let bid: u64 = match res.result.records[0].get("node_id") {
        Some(Value::Text(s)) => s.as_ref().parse().expect("numeric"),
        other => panic!("{other:?}"),
    };
    // label for `from`, numeric for `to`
    rt.execute_query(&format!(
        "INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', 'alice', {bid})"
    ))
    .expect("mixed label+id");
}

#[test]
fn edge_insert_ambiguous_label_errors() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('hero', 'A')")
        .expect("hero a");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('hero', 'B')")
        .expect("hero b");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('villain', 'V')")
        .expect("villain");

    let err = rt
        .execute_query(
            "INSERT INTO tales EDGE (label, from, to) VALUES ('FIGHTS', 'hero', 'villain')",
        )
        .expect_err("ambiguous label must error");
    assert!(
        format!("{err}").contains("ambiguous"),
        "error should mention ambiguity, got: {err}"
    );
}

#[test]
fn edge_insert_unknown_label_errors() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')")
        .expect("alice");

    let err = rt
        .execute_query("INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', 'alice', 'nope')")
        .expect_err("unknown label must error");
    let msg = format!("{err}");
    assert!(
        msg.contains("no graph node") && msg.contains("nope"),
        "error should name missing label, got: {msg}"
    );
}

// ── Issue #415: MATCH WHERE / RETURN n.foo on single-node patterns ──────────

#[test]
fn match_where_filters_nodes_by_label_property() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')")
        .expect("insert cinderella");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('prince', 'Prince')")
        .expect("insert prince");

    let res = rt
        .execute_query("MATCH (n) WHERE n.label = 'cinderella' RETURN n.name")
        .expect("MATCH executes");
    assert_eq!(
        res.result.len(),
        1,
        "WHERE n.label='cinderella' must keep exactly one node, got {}",
        res.result.len()
    );
    let name = match res.result.records[0].get("n.name") {
        Some(Value::Text(s)) => s.as_ref().to_string(),
        other => panic!("expected n.name text, got {other:?}"),
    };
    assert_eq!(name, "Cinderella");
}

#[test]
fn match_where_gives_the_same_answer_on_every_run() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    for sql in [
        // The result cache would repeat the first answer.
        "SET CONFIG runtime.result_cache.enabled = false",
        "INSERT INTO people NODE (label, name, age) VALUES ('p1', 'Zeca', 10)",
        "INSERT INTO people NODE (label, name, age) VALUES ('p2', 'Zelia', 20)",
        "INSERT INTO people NODE (label, name, age) VALUES ('p3', 'Ana', 30)",
        "INSERT INTO people NODE (label, name) VALUES ('p4', 'Bia')",
    ] {
        rt.execute_query(sql).expect(sql);
    }

    for (condition, expected) in [
        // Text conditions, twice in the same form with another value.
        ("n.name STARTS WITH 'Ze'", vec!["Zeca", "Zelia"]),
        ("n.name STARTS WITH 'An'", vec!["Ana"]),
        ("n.name ENDS WITH 'ca'", vec!["Zeca"]),
        ("n.name CONTAINS 'el'", vec!["Zelia"]),
        ("n.name LIKE 'Ze%'", vec!["Zeca", "Zelia"]),
        ("NOT n.name STARTS WITH 'Ze'", vec!["Ana", "Bia"]),
        ("n.age > 15 AND n.name STARTS WITH 'Ze'", vec!["Zelia"]),
        ("n.name STARTS WITH 'An' OR n.age = 10", vec!["Ana", "Zeca"]),
        ("n.age BETWEEN 15 AND 35", vec!["Ana", "Zelia"]),
        // Expressions.
        ("LOWER(n.name) = 'zeca'", vec!["Zeca"]),
        ("NOT LOWER(n.name) = 'zeca'", vec!["Ana", "Bia", "Zelia"]),
        ("LENGTH(n.name) > 3", vec!["Zeca", "Zelia"]),
        ("n.name ILIKE 'ze%'", vec!["Zeca", "Zelia"]),
        ("n.name || 'x' = 'Anax'", vec!["Ana"]),
        ("10 = n.age", vec!["Zeca"]),
        ("n.age + 1 > 20", vec!["Ana", "Zelia"]),
        // Without an age the condition is unknown, also after NOT.
        ("NOT n.age + 1 > 20", vec!["Zeca"]),
        ("COALESCE(n.age, 0) = 0", vec!["Bia"]),
        ("n.age IS DISTINCT FROM 10", vec!["Ana", "Bia", "Zelia"]),
    ] {
        let sql = format!("MATCH (n) WHERE {condition} RETURN n.name");
        for run in 1..=3 {
            let result = rt.execute_query(&sql).expect(&sql);
            let mut names: Vec<String> = result
                .result
                .records
                .iter()
                .map(|record| match record.get("n.name") {
                    Some(Value::Text(name)) => name.to_string(),
                    other => panic!("expected n.name text, got {other:?}"),
                })
                .collect();
            names.sort();
            assert_eq!(names, expected, "{sql}, run {run}");
        }
    }
}

#[test]
fn match_where_reports_a_condition_it_cannot_test() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO people NODE (label, name) VALUES ('p1', 'Zeca')")
        .expect("insert");
    rt.execute_query("CREATE TABLE names (name TEXT)")
        .expect("table");
    for (condition, message) in [
        ("n.name + 1 > 2", "operator Add not defined"),
        (
            "n.name IN (SELECT name FROM names)",
            "does not support a subquery",
        ),
        (
            "NOT n.name IN (SELECT name FROM names)",
            "does not support a subquery",
        ),
    ] {
        let sql = format!("MATCH (n) WHERE {condition} RETURN n.name");
        let error = rt.execute_query(&sql).expect_err(&sql).to_string();
        assert!(error.contains(message), "{sql}: {error}");
    }
}

#[test]
fn match_return_property_projects_actual_values() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('a', 'Alice')")
        .expect("insert a");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('b', 'Bob')")
        .expect("insert b");

    let res = rt
        .execute_query("MATCH (n) RETURN n.name")
        .expect("MATCH RETURN n.name executes");
    assert_eq!(res.result.len(), 2);
    let mut names: Vec<String> = res
        .result
        .records
        .iter()
        .map(|r| match r.get("n.name") {
            Some(Value::Text(s)) => s.as_ref().to_string(),
            other => panic!("expected n.name text, got {other:?}"),
        })
        .collect();
    names.sort();
    assert_eq!(names, vec!["Alice".to_string(), "Bob".to_string()]);
}

#[test]
fn match_return_whole_node_surfaces_property_bag() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')")
        .expect("insert");

    let res = rt
        .execute_query("MATCH (n) WHERE n.label = 'cinderella' RETURN n")
        .expect("MATCH RETURN n executes");
    assert_eq!(res.result.len(), 1);
    // The whole-entity projection should populate at least the node's
    // user-supplied properties as record fields.
    let rec = &res.result.records[0];
    let name = rec
        .get("n.name")
        .and_then(|v| match v {
            Value::Text(s) => Some(s.as_ref().to_string()),
            _ => None,
        })
        .expect("RETURN n must surface property 'name'");
    assert_eq!(name, "Cinderella");
}

#[test]
fn match_edge_expansion_honors_label_and_direction() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let alice = insert_graph_node(&rt, "alice", "Alice");
    let bob = insert_graph_node(&rt, "bob", "Bob");
    let clara = insert_graph_node(&rt, "clara", "Clara");
    let dave = insert_graph_node(&rt, "dave", "Dave");

    rt.execute_query(&format!(
        "INSERT INTO tales EDGE (label, from, to) VALUES \
         ('likes', {alice}, {bob}), ('likes', {clara}, {alice}), ('hates', {alice}, {dave})"
    ))
    .expect("insert graph edges");

    let outgoing = rt
        .execute_query("MATCH (a)-[:likes]->(b) WHERE a.name = 'Alice' RETURN b.name")
        .expect("outgoing MATCH executes");
    assert_eq!(sorted_text_column(&outgoing, "b.name"), vec!["Bob"]);

    let incoming = rt
        .execute_query("MATCH (a)<-[:likes]-(b) WHERE a.name = 'Alice' RETURN b.name")
        .expect("incoming MATCH executes");
    assert_eq!(sorted_text_column(&incoming, "b.name"), vec!["Clara"]);

    let undirected = rt
        .execute_query("MATCH (a)-[:likes]-(b) WHERE a.name = 'Alice' RETURN b.name")
        .expect("undirected MATCH executes");
    assert_eq!(
        sorted_text_column(&undirected, "b.name"),
        vec!["Bob", "Clara"]
    );
}

#[test]
fn match_unlabeled_edge_returns_all_direct_pairs() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let alice = insert_graph_node(&rt, "alice", "Alice");
    let bob = insert_graph_node(&rt, "bob", "Bob");
    let clara = insert_graph_node(&rt, "clara", "Clara");

    rt.execute_query(&format!(
        "INSERT INTO tales EDGE (label, from, to) VALUES \
         ('likes', {alice}, {bob}), ('hates', {alice}, {clara})"
    ))
    .expect("insert graph edges");

    let res = rt
        .execute_query("MATCH (a)-[]->(b) WHERE a.name = 'Alice' RETURN b.name")
        .expect("unlabeled MATCH executes");
    assert_eq!(sorted_text_column(&res, "b.name"), vec!["Bob", "Clara"]);
}

#[test]
fn match_return_edge_alias_projects_edge_properties() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let alice = insert_graph_node(&rt, "alice", "Alice");
    let bob = insert_graph_node(&rt, "bob", "Bob");

    rt.execute_query(&format!(
        "INSERT INTO tales EDGE (label, from, to) VALUES ('likes', {alice}, {bob})"
    ))
    .expect("insert graph edge");

    let props = rt
        .execute_query("MATCH (a)-[r:likes]->(b) RETURN r.label, r.source, r.target")
        .expect("edge property projection executes");
    assert_eq!(props.result.len(), 1);
    assert_eq!(text_at(&props, 0, "r.label"), "likes");
    assert_eq!(text_at(&props, 0, "r.source"), alice.to_string());
    assert_eq!(text_at(&props, 0, "r.target"), bob.to_string());

    let whole = rt
        .execute_query("MATCH (a)-[r:likes]->(b) RETURN r")
        .expect("whole edge projection executes");
    assert_eq!(whole.result.len(), 1);
    assert_eq!(text_at(&whole, 0, "r.label"), "likes");
    assert_eq!(text_at(&whole, 0, "r.from"), alice.to_string());
    assert_eq!(text_at(&whole, 0, "r.to"), bob.to_string());
}

#[test]
fn grimms_showcase_match_projects_trait_evidence() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let hansel = insert_graph_node(&rt, "hansel", "Hansel");
    let gretel = insert_graph_node(&rt, "gretel", "Gretel");

    rt.execute_query(&format!(
        "INSERT INTO tales EDGE (label, from, to, evidence) VALUES \
         ('HAS_TRAIT', {hansel}, {gretel}, 'siblings in the forest')"
    ))
    .expect("insert trait edge");

    let res = rt
        .execute_query(
            "MATCH (a)-[r:HAS_TRAIT]->(b) \
             WHERE a.label = 'hansel' \
             RETURN a.name, b.name, r.evidence",
        )
        .expect("showcase MATCH executes");
    assert_eq!(res.result.len(), 1);
    assert_eq!(text_at(&res, 0, "a.name"), "Hansel");
    assert_eq!(text_at(&res, 0, "b.name"), "Gretel");
    assert_eq!(text_at(&res, 0, "r.evidence"), "siblings in the forest");
}

#[test]
fn match_limit_caps_projected_rows_after_filtering() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    insert_graph_node(&rt, "hero", "Alice");
    insert_graph_node(&rt, "hero", "Bob");
    insert_graph_node(&rt, "villain", "Clara");

    let res = rt
        .execute_query("MATCH (n) WHERE n.label = 'hero' RETURN n.name LIMIT 1")
        .expect("MATCH LIMIT executes");
    assert_eq!(res.result.len(), 1, "LIMIT 1 must cap filtered MATCH rows");
    assert!(
        matches!(res.result.records[0].get("n.name"), Some(Value::Text(_))),
        "LIMIT applies after projection, so projected n.name must exist"
    );
}

#[test]
fn match_limit_zero_returns_no_rows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    insert_graph_node(&rt, "hero", "Alice");
    insert_graph_node(&rt, "hero", "Bob");

    let res = rt
        .execute_query("MATCH (n) RETURN n.name LIMIT 0")
        .expect("MATCH LIMIT 0 executes");
    assert_eq!(res.result.len(), 0, "LIMIT 0 returns zero MATCH rows");
}

#[test]
fn match_limit_caps_edge_expansion_rows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let alice = insert_graph_node(&rt, "alice", "Alice");
    let bob = insert_graph_node(&rt, "bob", "Bob");
    let clara = insert_graph_node(&rt, "clara", "Clara");

    rt.execute_query(&format!(
        "INSERT INTO tales EDGE (label, from, to) VALUES \
         ('likes', {alice}, {bob}), ('likes', {alice}, {clara})"
    ))
    .expect("insert graph edges");

    let res = rt
        .execute_query(
            "MATCH (a)-[:likes]->(b) WHERE a.name = 'Alice' RETURN a.name, b.name LIMIT 1",
        )
        .expect("MATCH edge LIMIT executes");
    assert_eq!(res.result.len(), 1, "LIMIT 1 must cap edge MATCH rows");
}

// ── Issue #419: INSERT surfaces the engine-assigned entity id ───────────────

fn u64_at(result: &RuntimeQueryResult, row: usize, column: &str) -> u64 {
    match result.result.records[row].get(column) {
        Some(Value::UnsignedInteger(value)) => *value,
        Some(Value::Integer(value)) => *value as u64,
        other => panic!("expected unsigned int at row {row} column {column}, got {other:?}"),
    }
}

#[test]
fn insert_node_returning_star_exposes_entity_id() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let res = rt
        .execute_query(
            "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella') RETURNING *",
        )
        .expect("INSERT NODE RETURNING * executes");
    assert_eq!(res.affected_rows, 1, "one node inserted");
    assert_eq!(res.result.len(), 1, "one RETURNING row");
    let id = u64_at(&res, 0, "rid");
    assert!(id > 0, "engine-assigned id must be present (got {id})");
    assert_eq!(text_at(&res, 0, "label"), "cinderella");
    assert_eq!(text_at(&res, 0, "name"), "Cinderella");
}

#[test]
fn insert_returning_star_exposes_entity_id_for_non_graph_entities() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let cases = [
        "INSERT INTO users (name) VALUES ('Alice') RETURNING *",
        "INSERT INTO docs DOCUMENT VALUES ({\"title\":\"one\"}) RETURNING *",
        "INSERT INTO settings KV (key, value) VALUES ('max_retries', 5) RETURNING *",
        "INSERT INTO embeddings VECTOR (dense, content) VALUES ([1.0, 0.0], 'axis') RETURNING *",
    ];

    for sql in cases {
        let res = rt.execute_query(sql).expect("INSERT RETURNING * executes");
        assert_eq!(res.affected_rows, 1, "{sql}");
        assert_eq!(res.result.len(), 1, "{sql}");
        let id = u64_at(&res, 0, "rid");
        assert!(id > 0, "{sql} must expose rid");
    }
}

#[test]
fn insert_on_conflict_do_nothing_skips_the_duplicate_row() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)")
        .expect("create users");
    runtime
        .execute_query("INSERT INTO users (id, name) VALUES (1, 'Ada')")
        .expect("insert original user");

    let result = runtime
        .execute_query("INSERT INTO users (id, name) VALUES (1, 'Grace') ON CONFLICT DO NOTHING")
        .expect("duplicate insert should be ignored");

    assert_eq!(result.affected_rows, 0);
    let selected = runtime
        .execute_query("SELECT name FROM users WHERE id = 1")
        .expect("select original user");
    assert_eq!(selected.result.records.len(), 1);
    assert_eq!(text_at(&selected, 0, "name"), "Ada");
}

#[test]
fn insert_document_on_conflict_do_nothing_uses_a_unique_index() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE DOCUMENT profiles")
        .expect("create document collection");
    runtime
        .execute_query("CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH")
        .expect("create document identity index");
    runtime
        .execute_query(
            "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\",\"name\":\"Ada\"})",
        )
        .expect("insert original document");

    let ignored = runtime
        .execute_query(
            "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\",\"name\":\"Grace\"}) \
             ON CONFLICT (email) DO NOTHING",
        )
        .expect("duplicate document should be ignored");

    assert_eq!(ignored.affected_rows, 0);
    let selected = runtime
        .execute_query("SELECT name FROM profiles WHERE email = 'ada@example.com'")
        .expect("select original document");
    assert_eq!(selected.result.len(), 1);
    assert_eq!(text_at(&selected, 0, "name"), "Ada");
}

#[test]
fn insert_document_on_conflict_target_does_not_hide_another_unique_index() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE DOCUMENT profiles")
        .expect("create document collection");
    runtime
        .execute_query("CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH")
        .expect("create email identity index");
    runtime
        .execute_query("CREATE UNIQUE INDEX profiles_username ON profiles (username) USING HASH")
        .expect("create username identity index");
    runtime
        .execute_query(
            "INSERT INTO profiles DOCUMENT \
             VALUES ({\"email\":\"ada@example.com\",\"username\":\"ada\"})",
        )
        .expect("insert original document");

    let error = runtime
        .execute_query(
            "INSERT INTO profiles DOCUMENT \
             VALUES ({\"email\":\"grace@example.com\",\"username\":\"ada\"}) \
             ON CONFLICT (email) DO NOTHING",
        )
        .expect_err("an email target must not hide a username conflict");
    assert!(error.to_string().contains("unique index"));

    let selected = runtime
        .execute_query("SELECT email FROM profiles")
        .expect("verify the rejected document was not persisted");
    assert_eq!(selected.result.len(), 1);
    assert_eq!(text_at(&selected, 0, "email"), "ada@example.com");
}

#[test]
fn insert_document_on_conflict_do_update_uses_excluded_fields() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE DOCUMENT profiles")
        .expect("create document collection");
    runtime
        .execute_query("CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH")
        .expect("create document identity index");
    runtime
        .execute_query(
            "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\",\"name\":\"Ada\"})",
        )
        .expect("insert original document");

    let updated = runtime
        .execute_query(
            "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\",\"name\":\"Grace\"}) \
             ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name",
        )
        .expect("conflicting document should be updated");

    assert_eq!(updated.affected_rows, 1);
    let selected = runtime
        .execute_query("SELECT name FROM profiles WHERE email = 'ada@example.com'")
        .expect("select updated document");
    assert_eq!(selected.result.len(), 1);
    assert_eq!(text_at(&selected, 0, "name"), "Grace");
}

#[test]
fn insert_document_on_conflict_do_update_returning_exposes_the_updated_document() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE DOCUMENT profiles")
        .expect("create document collection");
    runtime
        .execute_query("CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH")
        .expect("create document identity index");
    runtime
        .execute_query(
            "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\",\"name\":\"Ada\"})",
        )
        .expect("insert original document");

    let returned = runtime
        .execute_query(
            "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\",\"name\":\"Grace\"}) \
             ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING email, name",
        )
        .expect("conflicting document update should return its post-image");

    assert_eq!(returned.affected_rows, 1);
    assert_eq!(returned.result.len(), 1);
    assert_eq!(text_at(&returned, 0, "email"), "ada@example.com");
    assert_eq!(text_at(&returned, 0, "name"), "Grace");
}

#[test]
fn document_upserts_are_stored_after_earlier_updates() {
    fn affected(runtime: &RedDBRuntime, sql: &str) -> u64 {
        let result = runtime.execute_query(sql);
        result
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .affected_rows
    }
    fn visits(runtime: &RedDBRuntime) -> i64 {
        let selected = runtime
            .execute_query("SELECT visits FROM profiles")
            .expect("select document");
        assert_eq!(selected.result.len(), 1, "one document for one key");
        int_at(&selected, 0, "visits")
    }
    let visit = "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada\",\"visits\":1}) \
                  ON CONFLICT (email) DO UPDATE SET visits = visits + EXCLUDED.visits";
    let ignored = "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada\",\"visits\":100}) \
                    ON CONFLICT (email) DO NOTHING";

    let directory = tempfile::tempdir().expect("directory");
    let persistent = RedDBOptions::persistent(directory.path().join("upserts.rdb"));
    for options in [RedDBOptions::in_memory(), persistent.clone()] {
        let runtime = RedDBRuntime::with_options(options).expect("runtime boots");
        for sql in [
            "CREATE DOCUMENT profiles",
            "CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        for expected in 1..=4 {
            assert_eq!(affected(&runtime, visit), 1);
            assert_eq!(visits(&runtime), expected);
        }
        let update = "UPDATE profiles SET visits = 10 WHERE email = 'ada'";
        assert_eq!(affected(&runtime, update), 1);
        assert_eq!(affected(&runtime, ignored), 0);
        let returned = runtime
            .execute_query(&format!("{visit} RETURNING visits"))
            .expect("upsert after a plain update");
        assert_eq!(returned.affected_rows, 1);
        assert_eq!(int_at(&returned, 0, "visits"), 11);
        assert_eq!(visits(&runtime), 11);
    }

    let runtime = RedDBRuntime::with_options(persistent).expect("runtime reopens");
    assert_eq!(affected(&runtime, ignored), 0);
    for expected in 12..=13 {
        assert_eq!(affected(&runtime, visit), 1);
        assert_eq!(visits(&runtime), expected);
    }

    // An update can free the key for another document.
    let rename = "UPDATE profiles SET email = 'grace' WHERE email = 'ada'";
    assert_eq!(affected(&runtime, rename), 1);
    assert_eq!(affected(&runtime, visit), 1);
    let selected = runtime
        .execute_query("SELECT email, visits FROM profiles ORDER BY email")
        .expect("select documents");
    assert_eq!(selected.result.len(), 2);
    assert_eq!(text_at(&selected, 0, "email"), "ada");
    assert_eq!(int_at(&selected, 0, "visits"), 1);
    assert_eq!(int_at(&selected, 1, "visits"), 13);
}

#[test]
fn concurrent_document_upserts_are_all_stored() {
    const WRITERS: usize = 8;

    let runtime =
        Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots"));
    for sql in [
        "CREATE DOCUMENT profiles",
        "CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let barrier = Arc::new(Barrier::new(WRITERS));
    let writers: Vec<_> = (0..WRITERS)
        .map(|_| {
            let runtime = Arc::clone(&runtime);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..1_000 {
                    match runtime.execute_query(
                        "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada\",\"visits\":1}) \
                          ON CONFLICT (email) DO UPDATE SET visits = visits + EXCLUDED.visits",
                    ) {
                        Ok(result) => return assert_eq!(result.affected_rows, 1),
                        // The server asks to retry the statement.
                        Err(error) if error.to_string().contains("serialization conflict") => {
                            std::thread::sleep(std::time::Duration::from_millis(1));
                        }
                        Err(error) => panic!("{error}"),
                    }
                }
                panic!("the upsert never succeeded");
            })
        })
        .collect();
    for writer in writers {
        writer.join().expect("writer");
    }

    let selected = runtime
        .execute_query("SELECT visits FROM profiles")
        .expect("select document");
    assert_eq!(selected.result.len(), 1);
    assert_eq!(int_at(&selected, 0, "visits"), WRITERS as i64);
}

#[test]
fn insert_node_on_conflict_do_nothing_uses_a_unique_index() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE GRAPH people")
        .expect("create graph collection");
    runtime
        .execute_query("CREATE UNIQUE INDEX people_email ON people (email) USING HASH")
        .expect("create node identity index");
    runtime
        .execute_query(
            "INSERT INTO people NODE (label, email, name) \
             VALUES ('person', 'ada@example.com', 'Ada')",
        )
        .expect("insert original node");

    let ignored = runtime
        .execute_query(
            "INSERT INTO people NODE (label, email, name) \
             VALUES ('person', 'ada@example.com', 'Grace') \
             ON CONFLICT (email) DO NOTHING",
        )
        .expect("duplicate node should be ignored");

    assert_eq!(ignored.affected_rows, 0);
    let selected = runtime
        .execute_query("SELECT name FROM people WHERE email = 'ada@example.com'")
        .expect("select original node");
    assert_eq!(selected.result.len(), 1);
    assert_eq!(text_at(&selected, 0, "name"), "Ada");
}

#[test]
fn insert_node_on_conflict_do_nothing_skips_duplicates_in_the_same_batch() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE GRAPH people")
        .expect("create graph collection");
    runtime
        .execute_query("CREATE UNIQUE INDEX people_email ON people (email) USING HASH")
        .expect("create node identity index");

    let inserted = runtime
        .execute_query(
            "INSERT INTO people NODE (label, email, name) VALUES \
             ('person', 'ada@example.com', 'Ada'), \
             ('person', 'ada@example.com', 'Duplicate'), \
             ('person', 'grace@example.com', 'Grace') \
             ON CONFLICT (email) DO NOTHING RETURNING email, name",
        )
        .expect("later duplicate node should be ignored before the graph batch");

    assert_eq!(inserted.affected_rows, 2);
    assert_eq!(inserted.result.len(), 2);
    assert_eq!(text_at(&inserted, 0, "email"), "ada@example.com");
    assert_eq!(text_at(&inserted, 0, "name"), "Ada");
    assert_eq!(text_at(&inserted, 1, "email"), "grace@example.com");
    assert_eq!(text_at(&inserted, 1, "name"), "Grace");
}

#[test]
fn insert_node_on_conflict_do_update_uses_excluded_properties() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE GRAPH people")
        .expect("create graph collection");
    runtime
        .execute_query("CREATE UNIQUE INDEX people_email ON people (email) USING HASH")
        .expect("create node identity index");
    runtime
        .execute_query(
            "INSERT INTO people NODE (label, email, name) \
             VALUES ('person', 'ada@example.com', 'Ada')",
        )
        .expect("insert original node");

    let updated = runtime
        .execute_query(
            "INSERT INTO people NODE (label, email, name) \
             VALUES ('person', 'ada@example.com', 'Grace') \
             ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name",
        )
        .expect("conflicting node should be updated");

    assert_eq!(updated.affected_rows, 1);
    let selected = runtime
        .execute_query("SELECT name FROM people WHERE email = 'ada@example.com'")
        .expect("select updated node");
    assert_eq!(selected.result.len(), 1);
    assert_eq!(text_at(&selected, 0, "name"), "Grace");
}

#[test]
fn insert_edge_on_conflict_do_nothing_uses_a_unique_index() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE GRAPH network")
        .expect("create graph collection");
    runtime
        .execute_query("INSERT INTO network NODE (label) VALUES ('ada'), ('grace')")
        .expect("insert edge endpoints");
    runtime
        .execute_query("CREATE UNIQUE INDEX edge_external_id ON network (external_id) USING HASH")
        .expect("create edge identity index");
    runtime
        .execute_query(
            "INSERT INTO network EDGE (label, from, to, external_id, note) \
             VALUES ('knows', 'ada', 'grace', 'edge-1', 'original')",
        )
        .expect("insert original edge");

    let ignored = runtime
        .execute_query(
            "INSERT INTO network EDGE (label, from, to, external_id, note) \
             VALUES ('knows', 'ada', 'grace', 'edge-1', 'duplicate') \
             ON CONFLICT (external_id) DO NOTHING",
        )
        .expect("duplicate edge should be ignored");

    assert_eq!(ignored.affected_rows, 0);
    let selected = runtime
        .execute_query("SELECT note FROM network WHERE external_id = 'edge-1'")
        .expect("select original edge");
    assert_eq!(selected.result.len(), 1);
    assert_eq!(text_at(&selected, 0, "note"), "original");
}

#[test]
fn insert_edge_on_conflict_do_update_uses_excluded_properties() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE GRAPH network")
        .expect("create graph collection");
    runtime
        .execute_query("INSERT INTO network NODE (label) VALUES ('ada'), ('grace')")
        .expect("insert edge endpoints");
    runtime
        .execute_query("CREATE UNIQUE INDEX edge_external_id ON network (external_id) USING HASH")
        .expect("create edge identity index");
    runtime
        .execute_query(
            "INSERT INTO network EDGE (label, from, to, external_id, note) \
             VALUES ('knows', 'ada', 'grace', 'edge-1', 'original')",
        )
        .expect("insert original edge");

    let updated = runtime
        .execute_query(
            "INSERT INTO network EDGE (label, from, to, external_id, note) \
             VALUES ('knows', 'ada', 'grace', 'edge-1', 'updated') \
             ON CONFLICT (external_id) DO UPDATE SET note = EXCLUDED.note",
        )
        .expect("conflicting edge should be updated");

    assert_eq!(updated.affected_rows, 1);
    let selected = runtime
        .execute_query("SELECT note FROM network WHERE external_id = 'edge-1'")
        .expect("select updated edge");
    assert_eq!(selected.result.len(), 1);
    assert_eq!(text_at(&selected, 0, "note"), "updated");
}

#[test]
fn insert_on_conflict_column_target_only_handles_the_selected_unique_rule() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE)")
        .expect("create users");
    runtime
        .execute_query("INSERT INTO users (id, email) VALUES (1, 'ada@example.com')")
        .expect("insert original user");

    let primary_key_error = runtime
        .execute_query(
            "INSERT INTO users (id, email) VALUES (1, 'grace@example.com') \
             ON CONFLICT (email) DO NOTHING",
        )
        .expect_err("an email target must not hide a primary-key conflict");
    assert!(primary_key_error.to_string().contains("primary key"));

    let ignored = runtime
        .execute_query(
            "INSERT INTO users (id, email) VALUES (2, 'ada@example.com') \
             ON CONFLICT (email) DO NOTHING",
        )
        .expect("the selected email conflict should be ignored");
    assert_eq!(ignored.affected_rows, 0);
}

#[test]
fn insert_on_conflict_do_update_uses_the_excluded_row() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE TABLE users (email TEXT UNIQUE, name TEXT)")
        .expect("create users");
    runtime
        .execute_query("INSERT INTO users (email, name) VALUES ('ada@example.com', 'Ada')")
        .expect("insert original user");

    let result = runtime
        .execute_query(
            "INSERT INTO users (email, name) VALUES ('ada@example.com', 'Grace') \
             ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name",
        )
        .expect("conflicting insert should update the existing row");

    assert_eq!(result.affected_rows, 1);
    let selected = runtime
        .execute_query("SELECT name FROM users WHERE email = 'ada@example.com'")
        .expect("select updated user");
    assert_eq!(selected.result.records.len(), 1);
    assert_eq!(text_at(&selected, 0, "name"), "Grace");
}

#[test]
fn insert_on_conflict_do_update_combines_existing_and_excluded_values() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE TABLE counters (name TEXT PRIMARY KEY, value INT)")
        .expect("create counters");
    runtime
        .execute_query("INSERT INTO counters (name, value) VALUES ('jobs', 2)")
        .expect("insert original counter");

    runtime
        .execute_query(
            "INSERT INTO counters (name, value) VALUES ('jobs', 3) \
             ON CONFLICT (name) DO UPDATE SET value = value + EXCLUDED.value",
        )
        .expect("conflict update expression should execute");

    let selected = runtime
        .execute_query("SELECT value FROM counters WHERE name = 'jobs'")
        .expect("select updated counter");
    assert_eq!(int_at(&selected, 0, "value"), 5);
}

#[test]
fn insert_on_conflict_do_update_returning_exposes_the_updated_row() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE TABLE users (email TEXT UNIQUE, name TEXT)")
        .expect("create users");
    runtime
        .execute_query("INSERT INTO users (email, name) VALUES ('ada@example.com', 'Ada')")
        .expect("insert original user");

    let result = runtime
        .execute_query(
            "INSERT INTO users (email, name) VALUES ('ada@example.com', 'Grace') \
             ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING email, name",
        )
        .expect("conflict update returning should execute");

    assert_eq!(result.affected_rows, 1);
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(text_at(&result, 0, "email"), "ada@example.com");
    assert_eq!(text_at(&result, 0, "name"), "Grace");
}

#[test]
fn insert_on_conflict_do_nothing_skips_later_duplicates_in_the_same_batch() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)")
        .expect("create users");

    let result = runtime
        .execute_query(
            "INSERT INTO users (id, name) VALUES (1, 'Ada'), (1, 'Grace'), (2, 'Linus') \
             ON CONFLICT DO NOTHING RETURNING id, name",
        )
        .expect("later duplicate input rows should be ignored");

    assert_eq!(result.affected_rows, 2);
    assert_eq!(result.result.records.len(), 2);
    assert_eq!(int_at(&result, 0, "id"), 1);
    assert_eq!(text_at(&result, 0, "name"), "Ada");
    assert_eq!(int_at(&result, 1, "id"), 2);
    assert_eq!(text_at(&result, 1, "name"), "Linus");
}

#[test]
fn insert_on_conflict_do_select_returns_existing_row_without_cdc() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE TABLE accounts (id INT PRIMARY KEY, email TEXT UNIQUE, name TEXT) WITH timestamps = true")
        .expect("create accounts");
    let before_insert = runtime.cdc_current_lsn();
    let created = runtime
        .execute_query(
            "INSERT INTO accounts (id, email, name) VALUES (1, 'ada@example.com', 'Ada') \
         ON CONFLICT (email) DO SELECT RETURNING rid, id, name, created_at",
        )
        .expect("create account");
    let after_insert = runtime.cdc_current_lsn();
    assert!(after_insert > before_insert);
    let selected = runtime
        .execute_query(
            "INSERT INTO accounts (id, email, name) VALUES (2, 'ada@example.com', 'Grace') \
         ON CONFLICT (email) DO SELECT RETURNING rid, id, name, created_at",
        )
        .expect("return existing account");
    assert_eq!(created.affected_rows, 1);
    assert_eq!(selected.affected_rows, 1);
    assert_eq!(selected.result.records.len(), 1);
    assert_eq!(uint_at(&selected, 0, "rid"), uint_at(&created, 0, "rid"));
    assert_eq!(int_at(&selected, 0, "id"), 1);
    assert_eq!(text_at(&selected, 0, "name"), "Ada");
    assert_eq!(
        selected.result.records[0].get("created_at"),
        created.result.records[0].get("created_at"),
    );
    assert_eq!(runtime.cdc_current_lsn(), after_insert);

    let other_key = runtime
        .execute_query(
            "INSERT INTO accounts (id, email) VALUES (1, 'grace@example.com') \
         ON CONFLICT (email) DO SELECT RETURNING id",
        )
        .expect_err("the email target cannot handle a primary-key conflict");
    assert!(other_key.to_string().contains("primary key"), "{other_key}");
    let invalid_target = runtime
        .execute_query(
            "INSERT INTO accounts (id, name) VALUES (2, 'Grace') \
         ON CONFLICT (name) DO SELECT RETURNING id",
        )
        .expect_err("name is not unique");
    assert!(
        invalid_target.to_string().contains("no unique"),
        "{invalid_target}"
    );
}

#[test]
fn concurrent_insert_on_conflict_do_select_returns_one_rid() {
    const WRITERS: usize = 8;
    let runtime =
        Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots"));
    runtime
        .execute_query("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)")
        .expect("create accounts");
    let start_lsn = runtime.cdc_current_lsn();
    let barrier = Arc::new(Barrier::new(WRITERS));
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let runtime = Arc::clone(&runtime);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                let result = runtime
                    .execute_query(&format!(
                        "INSERT INTO accounts (id, name) VALUES (1, 'writer-{writer}') \
                 ON CONFLICT (id) DO SELECT RETURNING rid, name"
                    ))
                    .expect("create or read account");
                assert_eq!(result.affected_rows, 1);
                (
                    uint_at(&result, 0, "rid"),
                    text_at(&result, 0, "name").to_string(),
                )
            })
        })
        .collect();
    let results: Vec<_> = writers
        .into_iter()
        .map(|writer| writer.join().expect("writer thread"))
        .collect();
    assert!(results.iter().all(|row| row == &results[0]));
    let stored = runtime
        .execute_query("SELECT id FROM accounts")
        .expect("read accounts");
    assert_eq!(stored.result.records.len(), 1);
    assert_eq!(runtime.cdc_current_lsn(), start_lsn + 1);
}

#[test]
fn insert_on_conflict_do_select_respects_transaction_visibility() {
    use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)")
        .expect("create accounts");
    let sql = "INSERT INTO accounts (id, name) VALUES (1, 'Ada') ON CONFLICT (id) DO SELECT RETURNING rid";
    set_current_connection_id(93_001);
    runtime
        .execute_query("BEGIN")
        .expect("begin writer transaction");
    let inserted = runtime.execute_query(sql).expect("insert uncommitted row");
    let own = runtime.execute_query(sql).expect("read own pending row");
    assert_eq!(uint_at(&own, 0, "rid"), uint_at(&inserted, 0, "rid"));

    set_current_connection_id(93_002);
    runtime
        .execute_query("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .expect("begin reader transaction");
    let pending = runtime
        .execute_query(sql)
        .expect_err("another transaction owns this key");
    assert!(
        pending.to_string().contains("serialization conflict"),
        "{pending}"
    );
    runtime
        .execute_query("ROLLBACK")
        .expect("end reader transaction");
    runtime
        .execute_query("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .expect("capture snapshot before commit");

    set_current_connection_id(93_001);
    runtime
        .execute_query("COMMIT")
        .expect("publish writer transaction");
    set_current_connection_id(93_002);
    let hidden = runtime
        .execute_query(sql)
        .expect_err("row was committed after the snapshot");
    assert!(
        hidden.to_string().contains("serialization conflict"),
        "{hidden}"
    );
    runtime
        .execute_query("ROLLBACK")
        .expect("release stale snapshot");

    set_current_connection_id(93_001);
    runtime
        .execute_query("BEGIN")
        .expect("begin another writer transaction");
    let rollback_sql = sql.replace("(1, 'Ada')", "(2, 'Ada')");
    runtime
        .execute_query(&rollback_sql)
        .expect("insert row to roll back");
    set_current_connection_id(93_002);
    let pending = runtime
        .execute_query(&rollback_sql)
        .expect_err("wait for the conflicting transaction");
    assert!(
        pending.to_string().contains("serialization conflict"),
        "{pending}"
    );
    set_current_connection_id(93_001);
    runtime
        .execute_query("ROLLBACK")
        .expect("release unique key");
    set_current_connection_id(93_002);
    runtime
        .execute_query(&rollback_sql)
        .expect("create row after rollback");
    clear_current_connection_id();
}

#[test]
fn concurrent_insert_on_conflict_do_nothing_has_one_winner() {
    const WRITERS: usize = 8;

    let runtime =
        Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots"));
    runtime
        .execute_query("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)")
        .expect("create users");
    let barrier = Arc::new(Barrier::new(WRITERS));
    let mut writers = Vec::new();
    for writer in 0..WRITERS {
        let runtime = Arc::clone(&runtime);
        let barrier = Arc::clone(&barrier);
        writers.push(std::thread::spawn(move || {
            barrier.wait();
            runtime.execute_query(&format!(
                "INSERT INTO users (id, name) VALUES (1, 'writer-{writer}') \
                 ON CONFLICT DO NOTHING"
            ))
        }));
    }

    let affected_rows = writers
        .into_iter()
        .map(|writer| {
            writer
                .join()
                .expect("writer thread should not panic")
                .expect("conflicting writers should not error")
                .affected_rows
        })
        .sum::<u64>();
    assert_eq!(affected_rows, 1);
    let selected = runtime
        .execute_query("SELECT id FROM users")
        .expect("select winner");
    assert_eq!(selected.result.records.len(), 1);
}

#[test]
fn concurrent_document_on_conflict_do_nothing_has_one_winner() {
    const WRITERS: usize = 8;

    let runtime =
        Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots"));
    runtime
        .execute_query("CREATE DOCUMENT profiles")
        .expect("create document collection");
    runtime
        .execute_query("CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH")
        .expect("create document identity index");
    let barrier = Arc::new(Barrier::new(WRITERS));
    let mut writers = Vec::new();
    for writer in 0..WRITERS {
        let runtime = Arc::clone(&runtime);
        let barrier = Arc::clone(&barrier);
        writers.push(std::thread::spawn(move || {
            barrier.wait();
            runtime.execute_query(&format!(
                "INSERT INTO profiles DOCUMENT \
                 VALUES ({{\"email\":\"ada@example.com\",\"writer\":{writer}}}) \
                 ON CONFLICT (email) DO NOTHING"
            ))
        }));
    }

    let affected_rows = writers
        .into_iter()
        .map(|writer| {
            writer
                .join()
                .expect("writer thread should not panic")
                .expect("conflicting document writers should not error")
                .affected_rows
        })
        .sum::<u64>();
    assert_eq!(affected_rows, 1);
    let selected = runtime
        .execute_query("SELECT email FROM profiles")
        .expect("select winner");
    assert_eq!(selected.result.len(), 1);
}

#[test]
fn insert_on_conflict_retries_when_the_conflicting_key_is_uncommitted() {
    use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    set_current_connection_id(91_001);
    runtime
        .execute_query("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)")
        .expect("create users");
    runtime
        .execute_query("BEGIN")
        .expect("begin first transaction");
    runtime
        .execute_query("INSERT INTO users (id, name) VALUES (1, 'Ada') ON CONFLICT DO NOTHING")
        .expect("stage first insert");

    set_current_connection_id(91_002);
    runtime
        .execute_query("BEGIN")
        .expect("begin second transaction");
    let error = runtime
        .execute_query("INSERT INTO users (id, name) VALUES (1, 'Grace') ON CONFLICT DO NOTHING")
        .expect_err("an uncommitted conflicting key should require a retry");
    assert!(error.to_string().contains("serialization conflict"));

    set_current_connection_id(91_001);
    runtime
        .execute_query("ROLLBACK")
        .expect("rollback first transaction");
    set_current_connection_id(91_002);
    let retried = runtime
        .execute_query("INSERT INTO users (id, name) VALUES (1, 'Grace') ON CONFLICT DO NOTHING")
        .expect("retry after rollback should insert");
    assert_eq!(retried.affected_rows, 1);
    runtime.execute_query("COMMIT").expect("commit retry");

    clear_current_connection_id();
}

#[test]
fn document_on_conflict_retries_when_the_conflicting_key_is_uncommitted() {
    use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE DOCUMENT profiles")
        .expect("create document collection");
    runtime
        .execute_query("CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH")
        .expect("create document identity index");

    set_current_connection_id(92_001);
    runtime
        .execute_query("BEGIN")
        .expect("begin first transaction");
    runtime
        .execute_query(
            "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\"}) \
             ON CONFLICT (email) DO NOTHING",
        )
        .expect("stage first document");

    set_current_connection_id(92_002);
    runtime
        .execute_query("BEGIN")
        .expect("begin second transaction");
    let error = runtime
        .execute_query(
            "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\"}) \
             ON CONFLICT (email) DO NOTHING",
        )
        .expect_err("an uncommitted document identity should require a retry");
    assert!(error.to_string().contains("serialization conflict"));

    set_current_connection_id(92_001);
    runtime
        .execute_query("ROLLBACK")
        .expect("rollback first transaction");
    set_current_connection_id(92_002);
    let retried = runtime
        .execute_query(
            "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\"}) \
             ON CONFLICT (email) DO NOTHING",
        )
        .expect("retry after rollback should insert the document");
    assert_eq!(retried.affected_rows, 1);
    runtime.execute_query("COMMIT").expect("commit retry");

    clear_current_connection_id();
}

#[test]
fn insert_on_conflict_rejects_timeseries_and_multi_row_update_shapes() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime
        .execute_query("CREATE TIMESERIES metrics")
        .expect("create metrics");
    let model_error = runtime
        .execute_query(
            "INSERT INTO metrics (metric, value, timestamp) VALUES ('cpu', 1.0, 1) \
             ON CONFLICT DO NOTHING",
        )
        .expect_err("ON CONFLICT should reject time-series ambiguity");
    assert!(model_error
        .to_string()
        .contains("not supported for time-series"));

    runtime
        .execute_query("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)")
        .expect("create users");
    let batch_error = runtime
        .execute_query(
            "INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 'Grace') \
             ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
        )
        .expect_err("multi-row conflict updates should fail before mutation");
    assert!(batch_error
        .to_string()
        .contains("multi-row ON CONFLICT DO UPDATE"));
    let selected = runtime
        .execute_query("SELECT id FROM users")
        .expect("verify no partial rows");
    assert!(selected.result.records.is_empty());
}

#[test]
fn insert_edge_returning_star_exposes_entity_id() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let a = rt
        .execute_query("INSERT INTO tales NODE (label, name) VALUES ('a', 'A') RETURNING *")
        .expect("insert a");
    let b = rt
        .execute_query("INSERT INTO tales NODE (label, name) VALUES ('b', 'B') RETURNING *")
        .expect("insert b");
    let a_id = u64_at(&a, 0, "rid");
    let b_id = u64_at(&b, 0, "rid");

    let res = rt
        .execute_query(&format!(
            "INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', {a_id}, {b_id}) RETURNING *"
        ))
        .expect("INSERT EDGE RETURNING * executes");
    assert_eq!(res.affected_rows, 1);
    assert_eq!(res.result.len(), 1);
    let id = u64_at(&res, 0, "rid");
    assert!(id > 0);
    assert_eq!(text_at(&res, 0, "label"), "KNOWS");
}

#[test]
fn insert_multi_row_node_returning_star_emits_one_row_per_insert() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let res = rt
        .execute_query(
            "INSERT INTO tales NODE (label, name) VALUES ('a', 'A'), ('b', 'B') RETURNING *",
        )
        .expect("multi-row NODE insert executes");
    assert_eq!(res.affected_rows, 2);
    assert_eq!(res.result.len(), 2);
    let id_a = u64_at(&res, 0, "rid");
    let id_b = u64_at(&res, 1, "rid");
    assert!(id_a > 0 && id_b > 0 && id_a != id_b);
}

#[test]
fn insert_multi_row_edge_returning_star_emits_one_row_per_insert() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let a = rt
        .execute_query("INSERT INTO tales NODE (label, name) VALUES ('a', 'A') RETURNING *")
        .expect("insert a");
    let b = rt
        .execute_query("INSERT INTO tales NODE (label, name) VALUES ('b', 'B') RETURNING *")
        .expect("insert b");
    let c = rt
        .execute_query("INSERT INTO tales NODE (label, name) VALUES ('c', 'C') RETURNING *")
        .expect("insert c");
    let a_id = u64_at(&a, 0, "rid");
    let b_id = u64_at(&b, 0, "rid");
    let c_id = u64_at(&c, 0, "rid");

    let res = rt
        .execute_query(&format!(
            "INSERT INTO tales EDGE (label, from, to) VALUES \
             ('KNOWS', {a_id}, {b_id}), ('KNOWS', {b_id}, {c_id}) RETURNING *"
        ))
        .expect("multi-row EDGE insert executes");
    assert_eq!(res.affected_rows, 2);
    assert_eq!(res.result.len(), 2);
    let id_a = u64_at(&res, 0, "rid");
    let id_b = u64_at(&res, 1, "rid");
    assert!(id_a > 0 && id_b > 0 && id_a != id_b);
    assert_eq!(text_at(&res, 0, "label"), "KNOWS");
    assert_eq!(text_at(&res, 1, "label"), "KNOWS");
}

#[test]
fn insert_multi_row_node_failure_is_atomic() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let err = rt
        .execute_query(
            "INSERT INTO tales NODE (label, name, _ttl_ms) VALUES \
             ('a', 'A', 60000), ('b', 'B', -1) RETURNING *",
        )
        .expect_err("invalid second NODE row must fail");
    assert!(
        err.to_string().contains("_ttl_ms"),
        "expected TTL metadata validation error, got {err}"
    );

    let all = rt
        .execute_query("SELECT * FROM tales")
        .expect("SELECT after failed insert executes");
    assert_eq!(all.result.len(), 0, "failed batch must leave no graph rows");
}

#[test]
fn insert_multi_row_edge_failure_is_atomic() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let a = rt
        .execute_query("INSERT INTO tales NODE (label, name) VALUES ('a', 'A') RETURNING *")
        .expect("insert a");
    let b = rt
        .execute_query("INSERT INTO tales NODE (label, name) VALUES ('b', 'B') RETURNING *")
        .expect("insert b");
    let a_id = u64_at(&a, 0, "rid");
    let b_id = u64_at(&b, 0, "rid");

    let err = rt
        .execute_query(&format!(
            "INSERT INTO tales EDGE (label, from, to) VALUES \
             ('KNOWS', {a_id}, {b_id}), ('TREE_CHILD', {b_id}, {a_id}) RETURNING *"
        ))
        .expect_err("invalid second EDGE row must fail");
    assert!(
        err.to_string().contains("TREE_CHILD"),
        "expected reserved edge label error, got {err}"
    );

    let all = rt
        .execute_query("SELECT * FROM tales")
        .expect("SELECT after failed insert executes");
    let edge_count = all
        .result
        .records
        .iter()
        .filter(|record| {
            matches!(
                record.get("red_entity_type"),
                Some(Value::Text(value)) if value.as_ref() == "graph_edge"
            )
        })
        .count();
    assert_eq!(edge_count, 0, "failed batch must leave no graph edges");
}

// ── Issue #421: first user-inserted entity id is documented & pinned ────────
//
// Ids `1..FIRST_USER_ENTITY_ID` are reserved for internal collection-descriptor
// and config-default entities seeded at boot; the engine bumps the allocator up
// to `FIRST_USER_ENTITY_ID` after seeding so the first user INSERT always gets
// that id — stable regardless of how many config defaults the build ships
// (#1369; previously the offset drifted up by one per config default). The
// offset is part of the documented contract in `docs/legacy/data-models/graphs.md` and
// `docs/legacy/engine/file-format.md`. If you change `FIRST_USER_ENTITY_ID`, update the
// docs in the same commit — the number IS the contract for users computing ids
// off-thread.

#[test]
fn first_user_entity_id_is_the_reserved_floor() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let res = rt
        .execute_query(
            "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella') RETURNING *",
        )
        .expect("first user insert");
    let id = u64_at(&res, 0, "rid");
    assert_eq!(
        id, 1024,
        "first user-inserted entity id must be FIRST_USER_ENTITY_ID (1024, the \
         reserved internal-id floor). If you changed FIRST_USER_ENTITY_ID, update \
         docs/legacy/data-models/graphs.md AND docs/legacy/engine/file-format.md."
    );
}

#[test]
fn first_file_backed_user_entity_id_is_the_reserved_floor() {
    let dir = tempfile::Builder::new()
        .prefix("reddb-test-first-user-entity-id-")
        .tempdir()
        .expect("temp dir");
    let path = dir.path().join("first-user-entity-id.rdb");

    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime boots");
    let res = rt
        .execute_query(
            "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella') RETURNING *",
        )
        .expect("first persistent user insert");
    let id = u64_at(&res, 0, "rid");
    drop(rt);

    assert_eq!(
        id, 1024,
        "first file-backed user-inserted entity id must match FIRST_USER_ENTITY_ID (1024)"
    );
}

// ── Issue #423: GRAPH PROPERTIES '<id-or-label>' per-node lookup ────────────

#[test]
fn graph_properties_no_arg_returns_graph_wide_stats() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')")
        .expect("insert");
    let res = rt
        .execute_query("GRAPH PROPERTIES")
        .expect("no-arg form still works");
    assert_eq!(res.result.records.len(), 1);
    assert!(res.result.records[0].get("node_count").is_some());
}

#[test]
fn graph_properties_by_label_returns_property_bag() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')")
        .expect("insert");
    let res = rt
        .execute_query("GRAPH PROPERTIES 'cinderella'")
        .expect("by label resolves");
    assert_eq!(res.result.records.len(), 1);
    let rec = &res.result.records[0];
    match rec.get("label") {
        Some(Value::Text(s)) => assert_eq!(s.as_ref(), "cinderella"),
        other => panic!("expected label text, got {other:?}"),
    }
    match rec.get("name") {
        Some(Value::Text(s)) => assert_eq!(s.as_ref(), "Cinderella"),
        other => panic!("expected property 'name' surfaced as column, got {other:?}"),
    }
}

#[test]
fn graph_properties_by_numeric_id_returns_property_bag() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let ins = rt
        .execute_query(
            "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella') RETURNING *",
        )
        .expect("insert");
    let id = u64_at(&ins, 0, "rid");
    let res = rt
        .execute_query(&format!("GRAPH PROPERTIES '{id}'"))
        .expect("by numeric id resolves");
    assert_eq!(res.result.records.len(), 1);
    let rec = &res.result.records[0];
    match rec.get("node_id") {
        Some(Value::Text(s)) => assert_eq!(s.as_ref(), &id.to_string()),
        other => panic!("expected node_id={id}, got {other:?}"),
    }
}

#[test]
fn graph_properties_missing_label_errors() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')")
        .expect("insert");
    let err = rt
        .execute_query("GRAPH PROPERTIES 'does_not_exist'")
        .expect_err("missing must error");
    let msg = format!("{err}");
    assert!(
        msg.contains("does_not_exist") || msg.to_lowercase().contains("not found"),
        "error must surface missing reference, got: {msg}"
    );
}

#[test]
fn graph_properties_ambiguous_label_errors() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('hero', 'A')")
        .expect("hero a");
    rt.execute_query("INSERT INTO tales NODE (label, name) VALUES ('hero', 'B')")
        .expect("hero b");
    let err = rt
        .execute_query("GRAPH PROPERTIES 'hero'")
        .expect_err("ambiguous must error");
    assert!(
        format!("{err}").contains("ambiguous"),
        "error must mention ambiguity, got: {err}"
    );
}

// ── Issue #422 tracer: GRAPH CENTRALITY LIMIT N ─────────────────────────────

fn seed_centrality_graph(rt: &RedDBRuntime, n: usize) {
    for i in 0..n {
        rt.execute_query(&format!(
            "INSERT INTO net NODE (label, name) VALUES ('n{i}', 'Node {i}')"
        ))
        .unwrap_or_else(|e| panic!("seed node {i}: {e}"));
    }
    // Build a hub-and-spoke so degrees differ — n0 connects to every other node.
    for i in 1..n {
        rt.execute_query(&format!(
            "INSERT INTO net EDGE (label, from, to) VALUES ('e', 'n0', 'n{i}')"
        ))
        .unwrap_or_else(|e| panic!("seed edge n0->n{i}: {e}"));
    }
}

#[test]
fn graph_centrality_limit_caps_returned_rows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_centrality_graph(&rt, 6);
    let res = rt
        .execute_query("GRAPH CENTRALITY LIMIT 3")
        .expect("limit 3 parses+executes");
    assert_eq!(res.result.records.len(), 3, "LIMIT 3 must cap output rows");
}

#[test]
fn graph_centrality_limit_zero_returns_no_rows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_centrality_graph(&rt, 4);
    let res = rt
        .execute_query("GRAPH CENTRALITY LIMIT 0")
        .expect("limit 0 parses+executes");
    assert_eq!(
        res.result.records.len(),
        0,
        "LIMIT 0 returns zero rows (SQL semantics)"
    );
}

#[test]
fn graph_centrality_without_limit_uses_implicit_top_100() {
    // Sanity: omitted LIMIT keeps the historical implicit cap (verified by
    // simply executing and producing rows; cap exercised in scale tests).
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_centrality_graph(&rt, 4);
    let res = rt
        .execute_query("GRAPH CENTRALITY")
        .expect("no-limit form still works");
    assert!(
        !res.result.records.is_empty(),
        "default centrality must surface at least one row"
    );
    assert!(
        res.result.records.len() <= 100,
        "default cap is 100, got {}",
        res.result.records.len()
    );
}

#[test]
fn graph_centrality_limit_combined_with_algorithm() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_centrality_graph(&rt, 8);
    let res = rt
        .execute_query("GRAPH CENTRALITY ALGORITHM pagerank LIMIT 2")
        .expect("ALGORITHM + LIMIT both parse");
    assert_eq!(
        res.result.records.len(),
        2,
        "ALGORITHM pagerank LIMIT 2 must cap output rows"
    );
}

// ── Issue #422 slice: GRAPH COMPONENTS LIMIT N ─────────────────────────────

fn seed_components_graph(rt: &RedDBRuntime) {
    for label in ["a1", "a2", "a3", "b1", "b2", "c1"] {
        rt.execute_query(&format!(
            "INSERT INTO components_net NODE (label, name) VALUES ('{label}', '{label}')"
        ))
        .unwrap_or_else(|e| panic!("seed node {label}: {e}"));
    }
    for (from, to) in [("a1", "a2"), ("a2", "a3"), ("b1", "b2")] {
        rt.execute_query(&format!(
            "INSERT INTO components_net EDGE (label, from, to) VALUES ('link', '{from}', '{to}')"
        ))
        .unwrap_or_else(|e| panic!("seed edge {from}->{to}: {e}"));
    }
}

#[test]
fn graph_components_limit_caps_returned_rows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_components_graph(&rt);
    let res = rt
        .execute_query("GRAPH COMPONENTS MODE weak LIMIT 2")
        .expect("components limit parses+executes");
    assert_eq!(res.result.records.len(), 2, "LIMIT 2 must cap output rows");
}

#[test]
fn graph_components_order_by_size_asc_then_limit() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_components_graph(&rt);
    let res = rt
        .execute_query("GRAPH COMPONENTS MODE weak ORDER BY component_size ASC LIMIT 2")
        .expect("components order+limit parses+executes");
    assert_eq!(res.result.records.len(), 2, "LIMIT 2 must cap output rows");
    assert_eq!(int_at(&res, 0, "size"), 1, "smallest component first");
    assert_eq!(
        int_at(&res, 1, "size"),
        2,
        "second-smallest component second"
    );
}

#[test]
fn graph_community_order_by_size_desc_limit_executes() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_components_graph(&rt);
    let res = rt
        .execute_query("GRAPH COMMUNITY ALGORITHM louvain ORDER BY size DESC LIMIT 1")
        .expect("community order+limit parses+executes");
    assert!(
        res.result.records.len() <= 1,
        "LIMIT 1 must cap community output rows"
    );
}

#[test]
fn graph_community_return_assignments_emits_per_node_rows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_components_graph(&rt);
    let res = rt
        .execute_query("GRAPH COMMUNITY ALGORITHM louvain RETURN ASSIGNMENTS")
        .expect("community RETURN ASSIGNMENTS parses+executes");
    // Per-node shape: node_id + community_id, not the aggregate community_id+size.
    assert_eq!(
        res.result.columns,
        vec!["node_id".to_string(), "community_id".to_string()],
        "RETURN ASSIGNMENTS exposes node->community columns"
    );
    assert!(
        !res.result.records.is_empty(),
        "the seed graph has connected nodes to assign"
    );
    for rec in &res.result.records {
        let node_id = rec.get("node_id").and_then(|v| v.as_text());
        let community_id = rec.get("community_id").and_then(|v| v.as_text());
        assert!(
            node_id.is_some_and(|s| !s.is_empty()),
            "every assignment row carries a node_id"
        );
        assert!(
            community_id.is_some_and(|s| s.starts_with("community:")),
            "every assignment row carries a community_id"
        );
    }
    // node_id is unique per row (one assignment per node)
    let mut ids: Vec<_> = res
        .result
        .records
        .iter()
        .filter_map(|r| {
            r.get("node_id")
                .and_then(|v| v.as_text())
                .map(str::to_string)
        })
        .collect();
    let total = ids.len();
    ids.sort();
    ids.dedup();
    assert_eq!(
        ids.len(),
        total,
        "each node appears in exactly one assignment row"
    );
}

#[test]
fn graph_community_return_assignments_limit_caps_rows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed_components_graph(&rt);
    let res = rt
        .execute_query("GRAPH COMMUNITY ALGORITHM louvain RETURN ASSIGNMENTS LIMIT 2")
        .expect("community RETURN ASSIGNMENTS LIMIT parses+executes");
    assert!(
        res.result.records.len() <= 2,
        "LIMIT 2 caps per-node assignment rows"
    );
}

#[test]
fn graph_shortest_path_limit_zero_returns_no_rows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("INSERT INTO path_net NODE (label, name) VALUES ('alice', 'Alice')")
        .expect("insert alice");
    rt.execute_query("INSERT INTO path_net NODE (label, name) VALUES ('bob', 'Bob')")
        .expect("insert bob");
    let res = rt
        .execute_query("GRAPH SHORTEST_PATH 'alice' TO 'bob' LIMIT 0")
        .expect("shortest path limit parses+executes");
    assert_eq!(res.result.records.len(), 0, "LIMIT 0 returns zero rows");
}

/// A declared column has a position, but only table rows are stored by position.
/// Nodes and edges keep the value under its name, and a condition used to read it
/// as NULL: at once for the first added column, after a restart for all of them.
#[test]
fn conditions_on_added_columns_work_for_every_kind_of_data() {
    let dir = tempfile::tempdir().expect("temp dir");
    let options = RedDBOptions::persistent(dir.path().join("added-columns.rdb"));
    let rt = RedDBRuntime::with_options(options.clone()).expect("runtime boots");
    for sql in [
        "CREATE GRAPH nodes",
        "CREATE GRAPH edges",
        "CREATE TIMESERIES series RETENTION 90 d",
        "CREATE DOCUMENT docs",
        "CREATE TABLE records (id INT, mark TEXT)",
        "CREATE VECTOR content_vectors DIM 2 METRIC cosine",
        "ALTER TABLE content_vectors ADD COLUMN content TEXT",
        "INSERT INTO content_vectors VECTOR (dense, content) VALUES ([1.0, 0.0], 'a')",
        "INSERT INTO content_vectors VECTOR (dense, content) VALUES ([0.0, 1.0], 'b')",
    ] {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    for name in ["nodes", "edges", "series", "docs", "records"] {
        for column in ["town", "city"] {
            rt.execute_query(&format!("ALTER TABLE {name} ADD COLUMN {column} TEXT"))
                .expect("add column");
        }
    }
    let ends = ["n1", "n2"].map(|label| {
        let node = rt
            .execute_query(&format!(
                "INSERT INTO edges NODE (label) VALUES ('{label}') RETURNING *"
            ))
            .expect("node");
        u64_at(&node, 0, "rid")
    });
    drop(rt);
    let rt = RedDBRuntime::with_options(options).expect("runtime reopens");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let marks = |name: &str, condition: &str| {
        let result = run(&format!("SELECT mark FROM {name} WHERE {condition}"));
        let mut marks: Vec<_> = result
            .result
            .records
            .iter()
            .filter_map(|record| match record.get("mark") {
                Some(Value::Text(mark)) => Some(mark.to_string()),
                _ => None,
            })
            .collect();
        marks.sort();
        marks
    };

    let edge = format!("'e', {}, {}, ", ends[0], ends[1]);
    // How to insert each kind, and the UPDATE when the kind allows one.
    let kinds = [
        ("nodes", "NODE (label, ", "'n', ", Some("nodes NODES")),
        (
            "edges",
            "EDGE (label, from, to, ",
            edge.as_str(),
            Some("edges EDGES"),
        ),
        ("series", "(metric, value, ", "'m', 1.0, ", None),
        ("docs", "DOCUMENT", "", Some("docs")),
        ("records", "(id, ", "1, ", Some("records")),
    ];
    for (name, columns, values, update) in kinds {
        let insert = || {
            for (mark, place) in [("a", Some("Rio")), ("b", None), ("c", Some("SP"))] {
                run(&match (name, place) {
                    ("docs", Some(place)) => format!(
                        r#"INSERT INTO docs DOCUMENT VALUES ({{"mark": "{mark}", "town": "{place}", "city": "{place}"}})"#
                    ),
                    ("docs", None) => {
                        format!(r#"INSERT INTO docs DOCUMENT VALUES ({{"mark": "{mark}"}})"#)
                    }
                    (_, Some(place)) => format!(
                        "INSERT INTO {name} {columns}mark, town, city) VALUES ({values}'{mark}', '{place}', '{place}')"
                    ),
                    (_, None) => {
                        format!("INSERT INTO {name} {columns}mark) VALUES ({values}'{mark}')")
                    }
                });
            }
        };
        let fill = || {
            run(&format!("DELETE FROM {name} WHERE mark IS NOT NULL"));
            insert();
        };
        insert();
        for column in ["town", "city"] {
            for (condition, expected) in [
                (format!("{column} = 'Rio'"), &["a"][..]),
                (format!("{column} <> 'Rio'"), &["c"][..]),
                (format!("{column} IS NULL"), &["b"][..]),
                (
                    format!("NOT ({column} = 'Rio') AND {column} IS NOT NULL"),
                    &["c"][..],
                ),
            ] {
                assert_eq!(marks(name, &condition), expected, "{name}: {condition}");
                let Some(update) = update else {
                    continue; // append-only
                };
                let others: Vec<_> = ["a", "b", "c"]
                    .into_iter()
                    .filter(|mark| !expected.contains(mark))
                    .collect();
                run(&format!(
                    "UPDATE {update} SET mark = 'hit' WHERE {condition}"
                ));
                assert_eq!(
                    marks(name, "mark <> 'hit'"),
                    others,
                    "UPDATE {name}: {condition}"
                );
                fill();
                run(&format!(
                    "DELETE FROM {name} WHERE {condition} AND mark IS NOT NULL"
                ));
                assert_eq!(
                    marks(name, "mark IS NOT NULL"),
                    others,
                    "DELETE {name}: {condition}"
                );
                fill();
            }
        }
    }

    // A vector stores only its content, which is right with or without a position.
    let found = run("SELECT content FROM content_vectors WHERE content = 'a'");
    assert_eq!(found.result.records.len(), 1);
    assert_eq!(
        run("DELETE FROM content_vectors WHERE content = 'a'").affected_rows,
        1
    );
    let left = run("SELECT content FROM content_vectors WHERE content IS NOT NULL");
    assert_eq!(left.result.records.len(), 1);
    assert_eq!(text_at(&left, 0, "content"), "b");
}

/// `c1` used to mean the second value of a row, whatever its column is called.
#[test]
fn columns_named_like_a_position_are_read_by_their_name() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let marks = |name: &str, condition: &str| {
        let result = run(&format!("SELECT mark FROM {name} WHERE {condition}"));
        let mut marks: Vec<_> = (0..result.result.records.len())
            .map(|row| text_at(&result, row, "mark").to_string())
            .collect();
        marks.sort();
        marks
    };
    let columns = "(mark TEXT, other TEXT, c1 TEXT)";
    run(&format!("CREATE TABLE single_rows {columns}"));
    run(&format!("CREATE TABLE many_rows {columns}"));
    run("CREATE GRAPH graph_rows");
    run("CREATE DOCUMENT document_rows");
    let fill = |name: &str| {
        run(&format!("DELETE FROM {name} WHERE mark IS NOT NULL"));
        let inserts: &[&str] = match name {
            "single_rows" => &[
                "(mark, other, c1) VALUES ('a', 'x', 'Rio')",
                "(mark, other) VALUES ('b', 'x')",
                "(mark, other, c1) VALUES ('c', 'x', 'SP')",
            ],
            "many_rows" => &[
                "(mark, other, c1) VALUES ('a', 'x', 'Rio'), ('b', 'x', NULL), ('c', 'x', 'SP')",
            ],
            "graph_rows" => &[
                "NODE (label, mark, other, c1) VALUES ('n', 'a', 'x', 'Rio')",
                "NODE (label, mark, other) VALUES ('n', 'b', 'x')",
                "NODE (label, mark, other, c1) VALUES ('n', 'c', 'x', 'SP')",
            ],
            _ => &[
                r#"DOCUMENT VALUES ({"mark": "a", "other": "x", "c1": "Rio"})"#,
                r#"DOCUMENT VALUES ({"mark": "b", "other": "x"})"#,
                r#"DOCUMENT VALUES ({"mark": "c", "other": "x", "c1": "SP"})"#,
            ],
        };
        for insert in inserts {
            run(&format!("INSERT INTO {name} {insert}"));
        }
    };
    for (name, update) in [
        ("single_rows", "single_rows"),
        ("many_rows", "many_rows"),
        ("graph_rows", "graph_rows NODES"),
        ("document_rows", "document_rows"),
    ] {
        fill(name);
        for (condition, expected) in [
            ("c1 = 'Rio'", &["a"][..]),
            ("c1 = 'x'", &[][..]),
            ("c1 IN ('Rio', 'SP')", &["a", "c"][..]),
            ("c1 > 'S'", &["c"][..]),
            ("c1 IS NULL", &["b"][..]),
            ("c1 IS NOT NULL", &["a", "c"][..]),
        ] {
            assert_eq!(marks(name, condition), expected, "{name}: {condition}");
            let count = run(&format!(
                "SELECT COUNT(*) AS n FROM {name} WHERE {condition}"
            ));
            assert_eq!(
                uint_at(&count, 0, "n"),
                expected.len() as u64,
                "COUNT {name}: {condition}"
            );
            let others: Vec<_> = ["a", "b", "c"]
                .into_iter()
                .filter(|mark| !expected.contains(mark))
                .collect();
            run(&format!(
                "UPDATE {update} SET other = 'hit' WHERE {condition}"
            ));
            assert_eq!(
                marks(name, "other = 'x'"),
                others,
                "UPDATE {name}: {condition}"
            );
            fill(name);
            run(&format!("DELETE FROM {name} WHERE {condition}"));
            assert_eq!(
                marks(name, "mark IS NOT NULL"),
                others,
                "DELETE {name}: {condition}"
            );
            fill(name);
        }
    }
    for name in ["single_rows", "many_rows"] {
        let result = run(&format!(
            "SELECT COUNT(c1) AS n, MAX(c1) AS highest FROM {name}"
        ));
        assert_eq!(uint_at(&result, 0, "n"), 2, "{name}");
        assert_eq!(text_at(&result, 0, "highest"), "SP", "{name}");
        let groups = run(&format!("SELECT c1, COUNT(*) AS n FROM {name} GROUP BY c1"));
        assert_eq!(groups.result.records.len(), 3, "{name}");
        let last = run(&format!(
            "SELECT mark FROM {name} WHERE c1 IS NOT NULL ORDER BY c1 DESC LIMIT 1"
        ));
        assert_eq!(text_at(&last, 0, "mark"), "c", "{name}");
    }
}

// ── H3 spatial scalar functions (PRD #1574 slice 1, #1575) ──────────

#[test]
fn h3_index_encodes_paris_to_known_cell() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    // Paris (Notre-Dame) at resolution 9. The expected cell id is the
    // value h3o produces for these coordinates — pinned here so a codec
    // change is caught.
    let res = rt
        .execute_query("SELECT h3_index(48.8566, 2.3522, 9) AS cell")
        .expect("h3_index executes");
    assert_eq!(uint_at(&res, 0, "cell"), 617_550_903_642_685_439);
}

#[test]
fn h3_to_latlng_round_trips_the_cell_center() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let res = rt
        .execute_query("SELECT h3_to_latlng(h3_index(48.8566, 2.3522, 9)) AS center")
        .expect("h3_to_latlng executes");
    match res.result.records[0].get("center") {
        Some(Value::Array(elems)) => {
            assert_eq!(elems.len(), 2, "expected [lat, lon] pair, got {elems:?}");
            let lat = match &elems[0] {
                Value::Float(v) => *v,
                other => panic!("lat not float: {other:?}"),
            };
            let lon = match &elems[1] {
                Value::Float(v) => *v,
                other => panic!("lon not float: {other:?}"),
            };
            assert!(
                (lat - 48.8566).abs() < 0.05 && (lon - 2.3522).abs() < 0.05,
                "cell center drifted: ({lat}, {lon})"
            );
        }
        other => panic!("expected Array center, got {other:?}"),
    }
}

#[test]
fn h3_ring_k1_returns_self_plus_six_neighbors() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let res = rt
        .execute_query("SELECT h3_ring(h3_index(48.8566, 2.3522, 9), 1) AS ring")
        .expect("h3_ring executes");
    match res.result.records[0].get("ring") {
        Some(Value::Array(cells)) => {
            assert_eq!(cells.len(), 7, "k=1 kRing over a hexagon is self + 6");
            assert!(
                cells.contains(&Value::UnsignedInteger(617_550_903_642_685_439)),
                "ring must include the center cell: {cells:?}"
            );
            assert!(
                cells.iter().all(|c| matches!(c, Value::UnsignedInteger(_))),
                "every ring entry is a u64 cell id"
            );
        }
        other => panic!("expected Array ring, got {other:?}"),
    }
}

#[test]
fn a_write_that_compares_with_null_changes_nothing() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    rt.execute_query("CREATE TABLE stock (id INT PRIMARY KEY, n INT)")
        .expect("create");
    rt.execute_query("INSERT INTO stock (id, n) VALUES (1, 10), (2, 20), (3, NULL)")
        .expect("insert");
    let rows = || {
        let result = rt
            .execute_query("SELECT id, n FROM stock ORDER BY id")
            .expect("select");
        (0..result.result.records.len())
            .map(|row| {
                let n = (!is_null_at(&result, row, "n")).then(|| int_at(&result, row, "n"));
                (int_at(&result, row, "id"), n)
            })
            .collect::<Vec<_>>()
    };
    let before = rows();
    for sql in [
        "DELETE FROM stock WHERE n <> $1",
        "DELETE FROM stock WHERE NOT (n = $1)",
        "UPDATE stock SET n = 0 WHERE NOT (n > $1)",
        "UPDATE stock SET n = 0 WHERE NOT (n IN (10, $1))",
        "INSERT INTO stock (id, n) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET n = 5 WHERE stock.n <> $1",
    ] {
        let error = rt
            .execute_query_with_params(sql, &[Value::Null])
            .expect_err(sql)
            .to_string();
        assert!(error.contains("use IS NULL or IS NOT NULL"), "{sql}: {error}");
        assert_eq!(rows(), before, "{sql}");
    }
    let error = rt
        .execute_query("DELETE FROM stock WHERE n <> NULL")
        .expect_err("NULL in the text");
    assert!(error.to_string().contains("use IS NULL or IS NOT NULL"));

    // These match no row, as in standard SQL, so they still run.
    for sql in [
        "DELETE FROM stock WHERE n > $1",
        "DELETE FROM stock WHERE n NOT IN (10, $1)",
    ] {
        let result = rt
            .execute_query_with_params(sql, &[Value::Null])
            .expect(sql);
        assert_eq!(result.affected_rows, 0, "{sql}");
        assert_eq!(rows(), before, "{sql}");
    }

    // With a value the same statements work as before.
    let result = rt
        .execute_query_with_params("DELETE FROM stock WHERE n <> $1", &[Value::Integer(10)])
        .expect("delete with a value");
    assert!(result.affected_rows >= 1);
    assert_eq!(rows()[0], (1, Some(10)));
    assert!(rows().iter().all(|(id, _)| *id != 2));
}

/// Dates, decimals and money were compared as text, where `9` comes after
/// `100` and every day of the 1700000000s before `2025` (B-402).
#[test]
fn a_column_compares_by_the_meaning_of_its_type() {
    // The type, five values in order, and spellings of the third.
    let types: &[(&str, [&str; 5], &[&str])] = &[
        (
            "DECIMAL",
            ["-100.5", "-9", "50", "100", "2000.5"],
            &["50", "50.0", "'50'", "'50.00'"],
        ),
        (
            "NUMERIC(10, 2)",
            ["-100.5", "-9", "0.1", "100", "2000.5"],
            &["0.1", "'0.10'"],
        ),
        (
            "DECIMAL_TEXT",
            [
                "'-100.5'",
                "'-9'",
                "'50.0'",
                "'100'",
                "'1000000000000000000000.5'",
            ],
            &["50", "'50'", "'50.00'"],
        ),
        (
            "MONEY",
            [
                "'USD -100.5'",
                "'USD 9'",
                "'USD 50'",
                "'USD 100'",
                "'USD 2000.5'",
            ],
            &["'USD 50'", "'50.00 USD'"],
        ),
        (
            "INT",
            ["-100", "-9", "50", "100", "2000"],
            &["50", "'50'", "'50.0'"],
        ),
        (
            "FLOAT",
            ["-100.5", "-9.5", "50.5", "100.5", "2000.5"],
            &["50.5", "'50.5'"],
        ),
        (
            "DATE",
            [
                "'1969-12-20'",
                "'1999-12-31'",
                "'2025-06-01'",
                "'2025-06-02'",
                "'2031-01-01'",
            ],
            &["'2025-06-01'", "'2025-06-01T00:00:00Z'"],
        ),
        (
            "TIMESTAMP",
            [
                "'1969-12-20 10:00:00'",
                "'1999-12-31 10:00:00'",
                "'2025-06-01 00:00:00'",
                "'2025-06-02 00:00:01'",
                "'2031-01-01 00:00:00'",
            ],
            &[
                "'2025-06-01'",
                "'2025-06-01 00:00:00'",
                "'2025-06-01T02:00:00+02:00'",
                "1748736000",
            ],
        ),
        (
            "TIMESTAMPTZ",
            [
                "'1969-12-20 10:00:00'",
                "'1999-12-31 10:00:00'",
                "'2025-06-01 00:00:00'",
                "'2025-06-01 00:00:00.001'",
                "'2031-01-01 00:00:00'",
            ],
            &[
                "'2025-06-01'",
                "'2025-06-01T00:00:00.000Z'",
                "1748736000000",
                "1748736000",
            ],
        ),
    ];
    let conditions = |middle: &str, values: &[&str; 5]| -> Vec<(String, Vec<i64>)> {
        let (first, fourth) = (values[0], values[3]);
        let list = vec![middle; 10].join(", ");
        vec![
            (format!("v < {middle}"), vec![0, 1]),
            (format!("v <= {middle}"), vec![0, 1, 2]),
            (format!("v > {middle}"), vec![3, 4]),
            (format!("v >= {middle}"), vec![2, 3, 4]),
            (format!("v = {middle}"), vec![2]),
            (format!("v <> {middle}"), vec![0, 1, 3, 4]),
            (format!("{middle} < v"), vec![3, 4]),
            (format!("NOT (v >= {middle})"), vec![0, 1]),
            (format!("v BETWEEN {middle} AND {fourth}"), vec![2, 3]),
            (format!("v IN ({middle}, {first})"), vec![0, 2]),
            (format!("v NOT IN ({middle}, {first})"), vec![1, 3, 4]),
            (format!("v IN ({list})"), vec![2]),
        ]
    };
    fn run(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    }
    fn ids(result: &RuntimeQueryResult) -> Vec<i64> {
        (0..result.result.records.len())
            .map(|row| int_at(result, row, "id"))
            .collect()
    }
    fn fill(rt: &RedDBRuntime, table: &str, values: &[&str; 5]) {
        let rows: Vec<String> = values
            .iter()
            .enumerate()
            .map(|(id, value)| format!("({id}, {value}, 0)"))
            .collect();
        let rows = rows.join(", ");
        run(
            rt,
            &format!("INSERT INTO {table} (id, v, hit) VALUES {rows}"),
        );
    }

    let rt = RedDBRuntime::in_memory().expect("runtime");
    for (position, (kind, values, spellings)) in types.iter().enumerate() {
        let t = format!("t{position}");
        run(
            &rt,
            &format!("CREATE TABLE {t} (id INT PRIMARY KEY, v {kind}, hit INT)"),
        );
        fill(&rt, &t, values);
        for (condition, expected) in spellings.iter().flat_map(|text| conditions(text, values)) {
            let what = format!("{kind}: {condition}");
            let select = format!("SELECT id FROM {t} WHERE {condition} ORDER BY id");
            assert_eq!(ids(&run(&rt, &select)), expected, "{what}");
            let count = run(
                &rt,
                &format!("SELECT COUNT(*) AS n FROM {t} WHERE {condition}"),
            );
            assert_eq!(
                uint_at(&count, 0, "n"),
                expected.len() as u64,
                "COUNT {what}"
            );

            run(&rt, &format!("UPDATE {t} SET hit = 1 WHERE {condition}"));
            let hit = format!("SELECT id FROM {t} WHERE hit = 1 ORDER BY id");
            assert_eq!(ids(&run(&rt, &hit)), expected, "UPDATE {what}");
            run(&rt, &format!("DELETE FROM {t} WHERE {condition}"));
            let left: Vec<i64> = (0..5).filter(|id| !expected.contains(id)).collect();
            let all = format!("SELECT id FROM {t} ORDER BY id");
            assert_eq!(ids(&run(&rt, &all)), left, "DELETE {what}");
            run(&rt, &format!("DELETE FROM {t}"));
            fill(&rt, &t, values);
        }

        for (sql, expected) in [
            (
                format!("SELECT id FROM {t} ORDER BY v DESC"),
                vec![4, 3, 2, 1, 0],
            ),
            (format!("SELECT id FROM {t} ORDER BY v LIMIT 2"), vec![0, 1]),
            (
                format!("SELECT id FROM {t} WHERE v = (SELECT MIN(v) FROM {t})"),
                vec![0],
            ),
            (
                format!("SELECT id FROM {t} WHERE v = (SELECT MAX(v) FROM {t})"),
                vec![4],
            ),
        ] {
            assert_eq!(ids(&run(&rt, &sql)), expected, "{kind}: {sql}");
        }
        run(
            &rt,
            &format!("UPDATE {t} SET hit = 2 ORDER BY v DESC LIMIT 1"),
        );
        let hit = format!("SELECT id FROM {t} WHERE hit = 2");
        assert_eq!(ids(&run(&rt, &hit)), [4], "{kind}: UPDATE with ORDER BY");

        let middle = spellings[0];
        for (id, value) in values.iter().enumerate() {
            run(
                &rt,
                &format!(
                    "INSERT INTO {t} (id, v, hit) VALUES ({id}, {value}, 0) \
                     ON CONFLICT (id) DO UPDATE SET hit = 3 WHERE {t}.v < {middle}"
                ),
            );
        }
        let hit = format!("SELECT id FROM {t} WHERE hit = 3 ORDER BY id");
        assert_eq!(ids(&run(&rt, &hit)), [0, 1], "{kind}: ON CONFLICT WHERE");

        // The value arrives as text from a driver.
        let text = Value::text(middle.trim_matches('\''));
        for (condition, expected) in [("v < $1", vec![0, 1]), ("NOT (v < $1)", vec![2, 3, 4])] {
            let result = rt
                .execute_query_with_params(
                    &format!("SELECT id FROM {t} WHERE {condition} ORDER BY id"),
                    std::slice::from_ref(&text),
                )
                .unwrap_or_else(|error| panic!("{kind} {condition}: {error}"));
            assert_eq!(ids(&result), expected, "{kind}: {condition}");
        }
        let result = rt
            .execute_query_with_params(&format!("DELETE FROM {t} WHERE v > $1"), &[text])
            .unwrap_or_else(|error| panic!("{kind} DELETE with $1: {error}"));
        assert_eq!(result.affected_rows, 2, "{kind}: DELETE with $1");
    }

    // The same reads with an index, and again after a restart.
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("types.rdb");
    let boot =
        || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime boots");
    let mut rt = boot();
    for (position, (kind, values, _)) in types.iter().enumerate() {
        let t = format!("t{position}");
        run(
            &rt,
            &format!("CREATE TABLE {t} (id INT, v {kind}, hit INT)"),
        );
        for (id, value) in values.iter().enumerate() {
            run(
                &rt,
                &format!("INSERT INTO {t} (id, v, hit) VALUES ({id}, {value}, 0)"),
            );
        }
        run(&rt, &format!("INSERT INTO {t} (id) VALUES (9)"));
        if !kind.starts_with("DECIMAL_TEXT") && !kind.starts_with("MONEY") {
            run(&rt, &format!("CREATE INDEX i{position} ON {t} (v)"));
        }
    }
    for state in ["before", "after"] {
        if state == "after" {
            rt.checkpoint().expect("checkpoint");
            drop(rt);
            rt = boot();
        }
        for (position, (kind, values, spellings)) in types.iter().enumerate() {
            for text in *spellings {
                for (condition, expected) in conditions(text, values) {
                    // The row without a value is no part of this test.
                    let sql = format!(
                        "SELECT id FROM t{position} WHERE v IS NOT NULL AND {condition} ORDER BY id"
                    );
                    assert_eq!(
                        ids(&run(&rt, &sql)),
                        expected,
                        "{state}, {kind}: {condition}"
                    );
                    if !condition.contains("NOT") && !condition.contains("<>") {
                        let sql =
                            format!("SELECT id FROM t{position} WHERE {condition} ORDER BY id");
                        assert_eq!(
                            ids(&run(&rt, &sql)),
                            expected,
                            "{state}, {kind}: {condition}"
                        );
                    }
                }
            }
        }
    }
}

/// `UPDATE` and `DELETE` look up a value in an index, where another type has
/// another key. They have to find the rows that a scan finds (B-402).
#[test]
fn writes_find_the_same_rows_with_every_index() {
    let millisecond = ["9000", "999999999000", "1748736000000", "10000000000000"];
    // The type, four values in order, and spellings of each of them.
    let types: &[(&str, [&str; 4], [&[&str]; 4])] = &[
        (
            "INT",
            ["-100", "7", "50", "1000"],
            [
                &["-100", "'-100'"],
                &["7", "7.0", "'7'", "'7.0'"],
                &["50", "'50'"],
                &["1000"],
            ],
        ),
        (
            "BIGINT",
            ["-100", "7", "50", "9007199254740993"],
            [
                &["-100", "'-100'"],
                &["7", "7.0", "'7'"],
                &["50"],
                &["9007199254740993", "'9007199254740993'"],
            ],
        ),
        (
            "FLOAT",
            ["-9.5", "7", "50.25", "1000"],
            [
                &["-9.5", "'-9.5'"],
                &["7", "7.0", "'7'"],
                &["50.25"],
                &["1000", "'1000'"],
            ],
        ),
        (
            "DECIMAL",
            ["-9.5", "7", "50.25", "1000"],
            [
                &["-9.5", "'-9.5'"],
                &["7", "7.00", "'7.00'"],
                &["50.25"],
                &["1000", "'1000'"],
            ],
        ),
        (
            "DATE",
            [
                "'1960-01-01'",
                "'1985-01-01'",
                "'2000-01-01'",
                "'2025-06-01'",
            ],
            [
                &["'1960-01-01'"],
                &["'1985-01-01'", "'1985-01-01T00:00:00Z'"],
                &["'2000-01-01'"],
                &["'2025-06-01'", "1748736000", "20240"],
            ],
        ),
        (
            "TIMESTAMP",
            [
                "'1960-01-01 00:00:00'",
                "'1985-01-01 00:00:00'",
                "'2000-01-01 00:00:00'",
                "'2025-06-01 00:00:00'",
            ],
            [
                &["'1960-01-01'", "-315619200"],
                &["'1985-01-01'", "473385600"],
                &["'2000-01-01'", "946684800"],
                &["'2025-06-01'", "1748736000", "'1748736000'"],
            ],
        ),
        (
            "TIMESTAMPTZ",
            [
                "'1960-01-01T00:00:00Z'",
                "'1985-01-01T00:00:00Z'",
                "'2000-01-01T00:00:00Z'",
                "'2025-06-01T00:00:00Z'",
            ],
            [
                &["'1960-01-01'", "-315619200000", "-315619200"],
                &["'1985-01-01'", "473385600000", "473385600"],
                &["'2000-01-01'", "946684800000"],
                &["'2025-06-01'", "1748736000000", "1748736000"],
            ],
        ),
        (
            "TIMESTAMP_MS",
            millisecond,
            [
                &["9000"],
                &["999999999000"],
                &["1748736000000", "'1748736000000'"],
                &["10000000000000"],
            ],
        ),
        (
            "MONEY",
            ["'USD 9'", "'USD 10'", "'USD 50'", "'USD 100'"],
            [
                &["'USD 9'"],
                &["'USD 10'", "'USD 10.00'"],
                &["'50.00 USD'"],
                &["'USD 100'"],
            ],
        ),
        (
            "UUID",
            [
                "'00000001-0000-4000-8000-000000000000'",
                "'00000002-0000-4000-8000-000000000000'",
                "'00000003-0000-4000-8000-000000000000'",
                "'00000004-0000-4000-8000-00000000000a'",
            ],
            [
                &["'00000001-0000-4000-8000-000000000000'"],
                &["'00000002-0000-4000-8000-000000000000'"],
                &["'00000003-0000-4000-8000-000000000000'"],
                &["'00000004-0000-4000-8000-00000000000A'"],
            ],
        ),
        // In the order of the list, not of the alphabet.
        (
            "ENUM('new', 'paid', 'sent', 'lost')",
            ["'new'", "'paid'", "'sent'", "'lost'"],
            [&["'new'"], &["'paid'", "'PAID'"], &["'sent'"], &["'lost'"]],
        ),
        (
            "COLOR",
            ["'#000001'", "'#0000ff'", "'#00ff00'", "'#ff0000'"],
            [
                &["'#000001'"],
                &["'#0000ff'", "'#0000FF'"],
                &["'#00ff00'"],
                &["'#ff0000'"],
            ],
        ),
        (
            "EMAIL",
            ["'a@x.com'", "'b@x.com'", "'c@x.com'", "'d@x.com'"],
            [
                &["'a@x.com'"],
                &["'b@x.com'", "'B@x.com'"],
                &["'c@x.com'"],
                &["'d@x.com'"],
            ],
        ),
    ];
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let ids = |sql: &str| -> Vec<i64> {
        let result = run(sql);
        (0..result.result.records.len())
            .map(|row| int_at(&result, row, "id"))
            .collect()
    };
    // The value of a literal as a driver sends it.
    let parameter = |literal: &str| match literal.strip_prefix('\'') {
        Some(text) => Value::text(text.trim_end_matches('\'')),
        None => literal
            .parse()
            .map(Value::Integer)
            .unwrap_or_else(|_| Value::Float(literal.parse().expect("a number"))),
    };
    for (position, (kind, values, spellings)) in types.iter().enumerate() {
        for (method, index) in ["", "USING BTREE", "USING HASH", "UNIQUE"]
            .into_iter()
            .enumerate()
        {
            let t = format!("w{position}_{method}");
            run(&format!(
                "CREATE TABLE {t} (id INT, v {kind}, kind INT, hit INT)"
            ));
            match index {
                "" => {}
                "UNIQUE" => drop(run(&format!("CREATE UNIQUE INDEX i_{t} ON {t} (v)"))),
                method => drop(run(&format!("CREATE INDEX i_{t} ON {t} (v) {method}"))),
            }
            run(&format!("CREATE INDEX k_{t} ON {t} (kind) USING HASH"));
            let insert = |id: usize| {
                run(&format!(
                    "INSERT INTO {t} (id, v, kind, hit) VALUES ({id}, {}, 1, 0)",
                    values[id]
                ));
            };
            (0..4).for_each(insert);
            let mut step = 0;
            for (id, literal) in spellings
                .iter()
                .enumerate()
                .flat_map(|(id, literals)| literals.iter().map(move |literal| (id, *literal)))
            {
                let this = vec![id as i64];
                let below: Vec<i64> = (0..id as i64).collect();
                let above: Vec<i64> = (id as i64 + 1..4).collect();
                let others: Vec<i64> = (0..4).filter(|other| *other != id as i64).collect();
                for (condition, expected) in [
                    ("v = $1", &this),
                    ("v IN ($1)", &this),
                    ("v = $1 AND kind = 1", &this),
                    ("v < $1", &below),
                    ("kind = 1 AND v > $1", &above),
                    ("v BETWEEN $1 AND $1", &this),
                    ("v <> $1", &others),
                    ("v NOT IN ($1)", &others),
                    ("NOT (v = $1)", &others),
                ] {
                    let what = format!("{kind} {index}: {condition} with {literal}");
                    let plain = condition.replace("$1", literal);
                    let select = format!("SELECT id FROM {t} WHERE {plain} ORDER BY id");
                    assert_eq!(&ids(&select), expected, "{what}");
                    let prepared = rt
                        .execute_query_with_params(
                            &format!("SELECT id FROM {t} WHERE {condition} ORDER BY id"),
                            &[parameter(literal)],
                        )
                        .unwrap_or_else(|error| panic!("SELECT {what}: {error}"));
                    let found: Vec<i64> = (0..prepared.result.records.len())
                        .map(|row| int_at(&prepared, row, "id"))
                        .collect();
                    assert_eq!(&found, expected, "{what}, as a value");
                    let count = run(&format!("SELECT COUNT(*) AS c FROM {t} WHERE {plain}"));
                    assert_eq!(uint_at(&count, 0, "c"), expected.len() as u64, "{what}");
                    step += 1;
                    run(&format!("UPDATE {t} SET hit = {step} WHERE {plain}"));
                    let hit = format!("SELECT id FROM {t} WHERE hit = {step} ORDER BY id");
                    assert_eq!(&ids(&hit), expected, "UPDATE {what}");

                    let left: Vec<i64> = (0..4).filter(|id| !expected.contains(id)).collect();
                    for sent in ["in the text", "as a value"] {
                        let sql = format!("DELETE FROM {t} WHERE ");
                        if sent == "as a value" {
                            rt.execute_query_with_params(
                                &format!("{sql}{condition}"),
                                &[parameter(literal)],
                            )
                            .unwrap_or_else(|error| panic!("DELETE {what}: {error}"));
                        } else {
                            run(&format!("{sql}{plain}"));
                        }
                        let all = format!("SELECT id FROM {t} ORDER BY id");
                        assert_eq!(ids(&all), left, "DELETE {what}, {sent}");
                        expected.iter().for_each(|id| insert(*id as usize));
                    }
                }
            }
        }
    }
}

/// Noon is no `DATE`, so the index on two columns has no key for it (B-402).
#[test]
fn an_index_on_two_columns_answers_only_for_its_own_types() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    run("CREATE TABLE visits (id INT, shop TEXT, day DATE)");
    run("CREATE INDEX visits_shop_day ON visits (shop, day)");
    run(
        "INSERT INTO visits (id, shop, day) VALUES (1, 'a', '1985-01-01'), \
         (2, 'a', '2025-06-01'), (3, 'a', '2025-06-02'), (4, 'b', '2025-06-01')",
    );
    for (condition, expected) in [
        ("shop = 'a' AND day < '2025-06-01T12:00:00Z'", vec![1, 2]),
        ("day >= '2025-06-01T12:00:00Z' AND shop = 'a'", vec![3]),
        ("shop = 'a' AND day <= '2025-06-01'", vec![1, 2]),
        (
            "shop = 'a' AND day BETWEEN '2025-06-01' AND '2025-06-01T12:00:00Z'",
            vec![2],
        ),
    ] {
        let result = run(&format!(
            "SELECT id FROM visits WHERE {condition} ORDER BY id"
        ));
        let ids: Vec<i64> = (0..result.result.records.len())
            .map(|row| int_at(&result, row, "id"))
            .collect();
        assert_eq!(ids, expected, "{condition}");
    }
}

/// A driver sends the values of a list as text or as their own type. A `DELETE`
/// with `NOT IN` took the rows that the list names as well (B-402).
#[test]
fn a_list_of_parameters_keeps_the_rows_that_it_names() {
    let id = |last: char| format!("00000000-0000-4000-8000-00000000000{last}");
    let (first, second, third) = (id('a'), id('b'), id('c'));
    // The type, and the text of three values. The list names the first two.
    let types: &[(&str, [&str; 3])] = &[
        ("INT", ["7", "50", "700"]),
        ("BIGINT", ["7", "9007199254740993", "9007199254740992"]),
        ("FLOAT", ["7", "50.25", "700"]),
        ("DECIMAL", ["7.00", "50.25", "700"]),
        ("NUMERIC(10, 2)", ["7", "50.250", "700"]),
        ("MONEY", ["USD 7", "USD 50.00", "USD 700"]),
        ("DATE", ["1985-01-01", "2025-06-01", "2031-01-01"]),
        ("TIME", ["09:00:00", "10:30:00", "23:00:00"]),
        (
            "TIMESTAMP",
            [
                "1985-01-01 00:00:00",
                "2025-06-01 12:00:00",
                "2031-01-01 00:00:00",
            ],
        ),
        (
            "TIMESTAMPTZ",
            [
                "1985-01-01T00:00:00Z",
                "2025-06-01T12:00:00Z",
                "2031-01-01T00:00:00Z",
            ],
        ),
        ("UUID", [&first, &second, &third]),
        ("EMAIL", ["a@x.com", "b@x.com", "c@x.com"]),
        ("URL", ["https://a.com", "https://b.com", "https://c.com"]),
        (
            "PHONE",
            ["+5511999990001", "+5511999990002", "+5511999990003"],
        ),
        ("PORT", ["80", "443", "5432"]),
        ("SEMVER", ["1.2.3", "1.10.0", "2.0.0"]),
        ("IPV4", ["10.0.0.1", "10.0.0.2", "10.0.0.10"]),
        ("INET", ["10.0.0.1", "10.0.0.2", "10.0.0.10"]),
        ("CIDR", ["10.0.0.0/8", "10.1.0.0/16", "10.2.0.0/16"]),
        (
            "MACADDR",
            [
                "aa:bb:cc:dd:ee:01",
                "aa:bb:cc:dd:ee:02",
                "aa:bb:cc:dd:ee:03",
            ],
        ),
        ("COUNTRY2", ["BR", "US", "DE"]),
        ("CURRENCY", ["BRL", "USD", "EUR"]),
        ("LANG2", ["pt", "en", "de"]),
        ("COLOR", ["#ff0000", "#00ff00", "#0000ff"]),
        ("BLOB", ["a", "b", "c"]),
        ("LATITUDE", ["10.5", "20.5", "30.5"]),
        ("BOOLEAN", ["true", "true", "false"]),
        ("TEXT", ["a", "b", "c"]),
        ("ENUM('new', 'paid', 'sent')", ["new", "paid", "sent"]),
    ];
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str, values: &[Value]| {
        rt.execute_query_with_params(sql, values)
            .unwrap_or_else(|error| panic!("{sql} with {values:?}: {error}"))
    };
    let ids = |sql: &str, values: &[Value]| -> Vec<i64> {
        let result = run(sql, values);
        (0..result.result.records.len())
            .map(|row| int_at(&result, row, "id"))
            .collect()
    };
    for (position, (kind, values)) in types.iter().enumerate() {
        for index in ["", "BTREE", "HASH"] {
            let t = format!("list{position}{index}");
            run(
                &format!("CREATE TABLE {t} (id INT, v {kind}, hit INT)"),
                &[],
            );
            if !index.is_empty() {
                run(&format!("CREATE INDEX i_{t} ON {t} (v) USING {index}"), &[]);
            }
            let quoted = matches!(*kind, "INT" | "BIGINT" | "FLOAT" | "PORT" | "LATITUDE");
            let literal = |value: &str| match (quoted, *kind) {
                (true, _) | (_, "BOOLEAN") => value.to_owned(),
                _ => format!("'{value}'"),
            };
            let rows: Vec<String> = values
                .iter()
                .enumerate()
                .map(|(id, value)| format!("({id}, {}, 0)", literal(value)))
                .collect();
            let fill = format!("INSERT INTO {t} (id, v, hit) VALUES {}", rows.join(", "));
            run(&fill, &[]);
            let stored = run(&format!("SELECT v FROM {t} WHERE id < 2 ORDER BY id"), &[]);
            let own: Vec<Value> = (0..2)
                .map(|row| stored.result.records[row].get("v").cloned().expect("v"))
                .collect();
            let text = vec![Value::text(values[0]), Value::text(values[1])];
            let mixed = vec![own[0].clone(), text[1].clone()];

            let mut conditions = vec!["v NOT IN ($1, $2)", "NOT (v IN ($1, $2))"];
            // The name of a variant means nothing without the column.
            if !kind.starts_with("ENUM") {
                conditions.push("COALESCE(v, v) NOT IN ($1, $2)");
            }
            let cast = format!("v NOT IN (CAST($1 AS {kind}), CAST($2 AS {kind}))");
            for (sent, list) in [("text", &text), ("its own type", &own), ("both", &mixed)] {
                // The advice for older versions. A TIMESTAMP reads only seconds.
                if sent == "text" && !kind.starts_with("ENUM") && *kind != "TIMESTAMP" {
                    conditions.push(&cast);
                } else {
                    conditions.retain(|condition| *condition != cast);
                }
                for condition in &conditions {
                    let what = format!("{kind} {index}, sent as {sent}: {condition}");
                    let select = format!("SELECT id FROM {t} WHERE {condition}");
                    assert_eq!(ids(&select, list), [2], "SELECT, {what}");
                    run(&format!("UPDATE {t} SET hit = 1 WHERE {condition}"), list);
                    let hit = format!("SELECT id FROM {t} WHERE hit = 1");
                    assert_eq!(ids(&hit, &[]), [2], "UPDATE, {what}");
                    run(&format!("DELETE FROM {t} WHERE {condition}"), list);
                    let all = format!("SELECT id FROM {t} ORDER BY id");
                    assert_eq!(ids(&all, &[]), [0, 1], "DELETE, {what}");
                    run(&format!("DELETE FROM {t}"), &[]);
                    run(&fill, &[]);
                }
            }
        }
    }
}

/// For these types `=` with text found no row and `<>` selected all of them, so
/// a `DELETE` emptied the table (B-804). `value_compare.rs` has the list of all
/// types, and a new type does not compile without a rule.
#[test]
fn the_other_types_compare_with_the_text_of_their_values() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str, values: &[Value]| {
        rt.execute_query_with_params(sql, values)
            .unwrap_or_else(|error| panic!("{sql} with {values:?}: {error}"))
    };
    let ids = |sql: &str, values: &[Value]| -> Vec<i64> {
        let result = run(sql, values);
        (0..result.result.records.len())
            .map(|row| int_at(&result, row, "id"))
            .collect()
    };
    let refused = |sql: &str, values: &[Value]| {
        let result = rt.execute_query_with_params(sql, values);
        let error = result.expect_err(sql).to_string();
        assert!(error.contains("cannot be compared"), "{sql}: {error}");
    };
    // The type, three values as an INSERT takes them, the text of the first two,
    // text that is no value of the type, and whether a column can have an index.
    type Case = (
        &'static str,
        [&'static str; 3],
        [&'static str; 2],
        Option<&'static str>,
        bool,
    );
    let cases: &[Case] = &[
        (
            "CRON",
            ["'0 6 * * 1'", "'0 6 * * 2'", "'0 7 * * 1'"],
            ["0 6 * * 1", "0 6 * * 2"],
            Some("every Monday"),
            true,
        ),
        (
            "CRON('America/New_York')",
            ["'0 6 * * 1'", "'0 6 * * 2'", "'0 6 * * 1 [UTC]'"],
            ["0 6 * * 1", "0  6 * * 2 [America/New_York]"],
            Some("every Monday"),
            true,
        ),
        (
            "PAGEREF",
            ["9", "10", "90"],
            ["9", "page:10"],
            Some("first"),
            true,
        ),
        (
            "VECTOR",
            ["[1, 2]", "[1, 3]", "[1, 4]"],
            ["[1, 2]", "[1.0,3]"],
            Some("near"),
            false,
        ),
        (
            "JSON",
            ["{\"a\": 1}", "{\"a\": 2}", "{\"a\": 3}"],
            ["{\"a\": 1}", "{\"a\":2}"],
            Some("a"),
            false,
        ),
        (
            "JSON",
            ["[1, 2]", "[1, 3]", "[1, 4]"],
            ["[1, 2]", "[1,3]"],
            Some("a"),
            false,
        ),
        (
            "ROWREF",
            ["'t:9'", "'t:10'", "'u:9'"],
            ["t:9", "row:t:10"],
            None,
            true,
        ),
        (
            "VECTORREF",
            ["'t:9'", "'t:10'", "'u:9'"],
            ["t:9", "vector:t:10"],
            None,
            true,
        ),
        (
            "DOCREF",
            ["'t#9'", "'t#10'", "'u#9'"],
            ["t#9", "t#10"],
            None,
            true,
        ),
        ("NODEREF", ["'a'", "'b'", "'c'"], ["a", "b"], None, true),
        ("EDGEREF", ["'a'", "'b'", "'c'"], ["a", "b"], None, true),
        ("TABLEREF", ["'a'", "'b'", "'c'"], ["a", "b"], None, true),
        (
            "KEYREF",
            ["'k:a'", "'k:b'", "'l:a'"],
            ["k:a", "k:b"],
            None,
            true,
        ),
    ];
    for (position, (kind, values, texts, other, has_index)) in cases.iter().enumerate() {
        for index in ["", "BTREE", "HASH"] {
            if !index.is_empty() && !has_index {
                continue;
            }
            let t = format!("other{position}{index}");
            run(
                &format!("CREATE TABLE {t} (id INT, v {kind}, hit INT)"),
                &[],
            );
            run(&format!("CREATE TABLE {t}_names (id INT, w TEXT)"), &[]);
            if !index.is_empty() {
                run(&format!("CREATE INDEX i_{t} ON {t} (v) USING {index}"), &[]);
            }
            let rows = [0, 1, 2].map(|id: usize| format!("({id}, {}, 0)", values[id]));
            let fill = format!("INSERT INTO {t} (id, v, hit) VALUES {}", rows.join(", "));
            run(&fill, &[]);
            for (id, text) in texts.iter().enumerate() {
                let sql = format!("INSERT INTO {t}_names (id, w) VALUES ({id}, $1)");
                run(&sql, &[Value::text(*text)]);
            }
            let sent = texts.map(Value::text);
            let (first, second) = (texts[0], texts[1]);
            let mut conditions: Vec<(String, &[Value], &[i64])> = vec![
                (format!("v = '{first}'"), &[], &[0]),
                (format!("v = '{second}'"), &[], &[1]),
                (format!("v <> '{first}'"), &[], &[1, 2]),
                (format!("'{first}' <> v"), &[], &[1, 2]),
                (format!("NOT (v = '{second}')"), &[], &[0, 2]),
                (format!("v NOT IN ('{first}', '{second}')"), &[], &[2]),
                ("v <> $1".into(), &sent[..1], &[1, 2]),
                ("v NOT IN ($1, $2)".into(), &sent, &[2]),
                (format!("v NOT IN (SELECT w FROM {t}_names)"), &[], &[2]),
            ];
            // A list, as a statement or a driver without lists writes it.
            let json = Value::Json(first.as_bytes().to_vec());
            if values[0].starts_with('[') {
                conditions.push((format!("v = {first}"), &[], &[0]));
                conditions.push((format!("v <> {first}"), &[], &[1, 2]));
            }
            if *kind == "VECTOR" {
                conditions.push(("v <> $1".into(), std::slice::from_ref(&json), &[1, 2]));
            }
            if matches!(*kind, "PAGEREF" | "ROWREF" | "VECTORREF" | "DOCREF") {
                // By number: 9 comes before 10, as in the index.
                conditions.push((format!("v < '{second}'"), &[], &[0]));
                conditions.push((format!("v > '{first}'"), &[], &[1, 2]));
                conditions.push((format!("v BETWEEN '{first}' AND '{second}'"), &[], &[0, 1]));
            }
            for (condition, sent, expected) in &conditions {
                let what = format!("{kind} {index}: {condition}");
                let select = format!("SELECT id FROM {t} WHERE {condition} ORDER BY id");
                assert_eq!(ids(&select, sent), *expected, "SELECT, {what}");
                run(&format!("UPDATE {t} SET hit = 1 WHERE {condition}"), sent);
                let hit = format!("SELECT id FROM {t} WHERE hit = 1 ORDER BY id");
                assert_eq!(ids(&hit, &[]), *expected, "UPDATE, {what}");
                run(&format!("DELETE FROM {t} WHERE {condition}"), sent);
                let left: Vec<i64> = (0..3).filter(|id| !expected.contains(id)).collect();
                let all = format!("SELECT id FROM {t} ORDER BY id");
                assert_eq!(ids(&all, &[]), left, "DELETE, {what}");
                run(&format!("DELETE FROM {t}"), &[]);
                run(&fill, &[]);
            }
            if let Some(other) = other {
                for condition in [format!("v <> '{other}'"), format!("NOT (v = '{other}')")] {
                    refused(&format!("DELETE FROM {t} WHERE {condition}"), &[]);
                    refused(&format!("UPDATE {t} SET hit = 1 WHERE {condition}"), &[]);
                }
                let equal = format!("SELECT id FROM {t} WHERE v = '{other}'");
                assert_eq!(ids(&equal, &[]), Vec::<i64>::new(), "{kind} {index}");
            }

            // A join finds the partner of each row that has one.
            if matches!(*kind, "PAGEREF" | "JSON") || kind.starts_with("CRON") {
                let alone = format!(
                    "SELECT o.id AS id FROM {t} o LEFT JOIN {t}_names n ON o.v = n.w \
                     WHERE n.id IS NULL"
                );
                // Text without a time zone is the partner of a rule in any zone.
                let expected: &[i64] = if kind.starts_with("CRON(") { &[] } else { &[2] };
                assert_eq!(ids(&alone, &[]), expected, "{kind} {index}, LEFT JOIN");
            }

            // The condition of a row policy follows the same rules.
            run(
                &format!("CREATE POLICY p_{t} ON {t} USING (v <> '{first}')"),
                &[],
            );
            run(&format!("ALTER TABLE {t} ENABLE ROW LEVEL SECURITY"), &[]);
            let all = format!("SELECT id FROM {t} ORDER BY id");
            assert_eq!(ids(&all, &[]), [1, 2], "{kind} {index}, row policy");
        }
    }
}

/// An `ARRAY` and a `PASSWORD` take no text, so none of their values equals it.
#[test]
fn a_write_refuses_text_next_to_a_type_that_takes_none() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    rt.execute_query("CREATE TABLE sealed (id INT, tags ARRAY, pw PASSWORD, v VECTOR)")
        .expect("create");
    for condition in [
        "tags <> 'a'",
        "tags NOT IN ('a', 'b')",
        "pw <> '***'",
        "NOT (pw = 'a')",
        "v <> 7",
        "v <> ['a']",
    ] {
        for write in ["DELETE FROM sealed", "UPDATE sealed SET id = 1"] {
            let sql = format!("{write} WHERE {condition}");
            let error = rt.execute_query(&sql).expect_err(&sql).to_string();
            assert!(error.contains("cannot be compared"), "{sql}: {error}");
        }
    }
}

/// An `ENUM` row holds the place of its value in the list of the type. Compared
/// with the text of the statement, no row was equal and `<>` found all (B-402).
#[test]
fn an_enum_compares_with_the_names_of_its_values() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let ids = |sql: &str| -> Vec<i64> {
        let result = run(sql);
        (0..result.result.records.len())
            .map(|row| int_at(&result, row, "id"))
            .collect()
    };
    run("CREATE TABLE orders (id INT, status ENUM('new', 'paid', 'sent'), hit INT)");
    run("CREATE TABLE parts (id INT, order_id INT, status TEXT)");
    run("CREATE TABLE states (id INT, status ENUM('new', 'paid', 'sent'))");
    run("CREATE VIEW all_orders AS SELECT id, status FROM orders");
    run("INSERT INTO parts (id, order_id, status) VALUES (1, 1, 'new'), (2, 2, 'paid')");
    run("INSERT INTO states (id, status) VALUES (1, 'new'), (2, 'paid')");
    let fill = || {
        run(
            "INSERT INTO orders (id, status, hit) VALUES (1, 'new', 0), (2, 'paid', 0), \
             (3, 'sent', 0)",
        )
    };
    fill();
    let joined = "SELECT o.id AS id FROM orders o JOIN parts p ON o.id = p.order_id";
    for (condition, expected) in [
        ("status <> 'paid'".to_owned(), vec![1, 3]),
        ("NOT (status = 'paid')".to_owned(), vec![1, 3]),
        ("'paid' <> status".to_owned(), vec![1, 3]),
        ("status NOT IN ('new', 'paid')".to_owned(), vec![3]),
        (
            "status NOT IN (SELECT status FROM parts)".to_owned(),
            vec![3],
        ),
        (
            "status NOT IN (SELECT status FROM states)".to_owned(),
            vec![3],
        ),
        (
            "status IN (SELECT status FROM parts)".to_owned(),
            vec![1, 2],
        ),
        ("status > 'new' AND status <= 'sent'".to_owned(), vec![2, 3]),
        (
            format!("id IN ({joined} WHERE o.status <> 'paid')"),
            vec![1],
        ),
        (
            format!("id IN ({joined} WHERE o.status NOT IN ('new'))"),
            vec![2],
        ),
        (
            "id IN (SELECT o.id FROM orders o LEFT JOIN states s ON o.status = s.status \
             WHERE s.id IS NULL)"
                .to_owned(),
            vec![3],
        ),
    ] {
        let select = format!("SELECT id FROM orders WHERE {condition} ORDER BY id");
        assert_eq!(ids(&select), expected, "{condition}");
        run(&format!("DELETE FROM orders WHERE {condition}"));
        let left: Vec<i64> = (1..4).filter(|id| !expected.contains(id)).collect();
        assert_eq!(
            ids("SELECT id FROM orders ORDER BY id"),
            left,
            "DELETE WHERE {condition}"
        );
        run("DELETE FROM orders");
        fill();
    }
    assert_eq!(ids("SELECT id FROM orders ORDER BY status DESC"), [3, 2, 1]);
    run("INSERT INTO states (id, status) VALUES (3, 'sent')");
    run("CREATE UNIQUE INDEX one_state ON states (status)");
    run("INSERT INTO states (id, status) VALUES (9, 'paid') \
         ON CONFLICT (status) DO UPDATE SET id = 9 WHERE states.status <> 'paid'");
    assert_eq!(ids("SELECT id FROM states ORDER BY id"), [1, 2, 3]);

    // Without the table of the column nobody knows the names, and a name that is
    // not in the list has no place in it. Both would match every row.
    for condition in [
        "status <> 'late'",
        "status = 1",
        "status NOT IN ('paid', 'late')",
        "status NOT LIKE 'pa%'",
        "NOT (status ILIKE 'pa%')",
        "COALESCE(status, status) <> 'paid'",
        "COALESCE(status, status) NOT IN ('paid')",
        "id IN (SELECT q.id FROM (SELECT id, status FROM orders) q WHERE q.status <> 'paid')",
        "id IN (SELECT o.id FROM orders o LEFT JOIN parts p ON o.status = p.status \
         WHERE p.id IS NULL)",
        "id IN (SELECT o.id FROM orders o JOIN parts p ON o.id = p.order_id \
         WHERE o.status <> 'late')",
    ] {
        for sql in [
            format!("DELETE FROM orders WHERE {condition}"),
            format!("UPDATE orders SET hit = 1 WHERE {condition}"),
            format!("SELECT id FROM orders WHERE {condition}"),
        ] {
            assert!(rt.execute_query(&sql).is_err(), "{sql}");
        }
        assert_eq!(ids("SELECT id FROM orders WHERE hit = 0"), [1, 2, 3]);
    }
    for sql in [
        "SELECT status, COUNT(*) AS c FROM orders GROUP BY status HAVING status <> 'paid'",
        "DELETE FROM orders USING parts WHERE orders.id = parts.order_id \
         AND orders.status NOT IN ('paid')",
    ] {
        assert!(rt.execute_query(sql).is_err(), "{sql}");
    }
    assert_eq!(ids("SELECT id FROM orders"), [1, 2, 3]);
    // A plain view reads its table together with the condition.
    assert_eq!(
        ids("SELECT * FROM all_orders WHERE status <> 'paid'"),
        [1, 3]
    );

    // This `status` is a column of the WITH, not the one of the table.
    let named_alike = "WITH orders AS (SELECT id, CAST(id AS TEXT) AS status FROM orders)";
    for sql in [
        "SELECT id FROM orders WHERE status = '2'",
        "SELECT p.id AS id FROM orders o JOIN parts p ON o.id = p.order_id WHERE status = '2'",
    ] {
        assert_eq!(ids(&format!("{named_alike} {sql}")), [2], "{sql}");
    }
}

/// `NOT IN` and an outer join select the rows without a partner. A partner of
/// another type was not found, so a `DELETE` took every row (B-402).
#[test]
fn a_partner_of_another_type_is_found() {
    let numbers: &[(&str, &str, &str)] = &[
        ("INT", "7", "50"),
        ("BIGINT", "7", "50"),
        ("FLOAT", "7.0", "50"),
        ("DECIMAL", "7", "50"),
        ("NUMERIC(10, 2)", "7.00", "50"),
        ("DECIMAL_TEXT", "'7.0'", "'50'"),
    ];
    let texts: &[(&str, &str, &str)] = &[("INT", "7", "50"), ("TEXT", "'7'", "'50'")];
    let decimal_texts: &[(&str, &str, &str)] =
        &[("DECIMAL", "7", "50"), ("TEXT", "'7.00'", "'50'")];
    let moments: &[(&str, &str, &str)] = &[
        ("DATE", "'2025-06-01'", "'2025-06-03'"),
        (
            "TIMESTAMP",
            "'2025-06-01 00:00:00'",
            "'2025-06-03 00:00:00'",
        ),
        (
            "TIMESTAMPTZ",
            "'2025-06-01T00:00:00Z'",
            "'2025-06-03T00:00:00Z'",
        ),
        ("TEXT", "'2025-06-01T00:00:00Z'", "'2025-06-03T00:00:00Z'"),
    ];
    let one = "'00000000-0000-4000-8000-00000000000a'";
    let two = "'00000000-0000-4000-8000-00000000000b'";
    let uuids: &[(&str, &str, &str)] = &[("UUID", one, two), ("TEXT", one, two)];
    let money: &[(&str, &str, &str)] = &[("MONEY", "'USD 7'", "'USD 50'")];

    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let ids = |sql: &str| -> Vec<i64> {
        let result = run(sql);
        (0..result.result.records.len())
            .map(|row| int_at(&result, row, "id"))
            .collect()
    };
    let mut table = 0;
    for group in [numbers, texts, decimal_texts, moments, uuids, money] {
        for (kind, first, second) in group {
            for (other, partner, _) in group {
                if kind == other && *kind == "TEXT" {
                    continue;
                }
                table += 1;
                let (t, p) = (format!("t{table}"), format!("p{table}"));
                let what = format!("{kind} next to {other}");
                run(&format!("CREATE TABLE {t} (id INT, v {kind})"));
                run(&format!("CREATE TABLE {p} (id INT, v {other})"));
                run(&format!("CREATE TABLE copy_{t} (id INT)"));
                run(&format!("INSERT INTO {p} (id, v) VALUES (1, {partner})"));
                let fill = || {
                    run(&format!(
                        "INSERT INTO {t} (id, v) VALUES (1, {first}), (2, {second})"
                    ))
                };
                fill();
                let without = format!(
                    "SELECT o.id AS id FROM {t} o LEFT JOIN {p} n ON o.v = n.v WHERE n.id IS NULL"
                );
                let with = format!("SELECT o.id AS id FROM {t} o JOIN {p} n ON o.v = n.v");
                assert_eq!(ids(&with), [1], "JOIN, {what}");
                assert_eq!(ids(&without), [2], "LEFT JOIN, {what}");
                run(&format!("INSERT INTO copy_{t} (id) {without}"));
                assert_eq!(
                    ids(&format!("SELECT id FROM copy_{t}")),
                    [2],
                    "INSERT, {what}"
                );
                for (condition, left) in [
                    (format!("v NOT IN (SELECT v FROM {p})"), 1),
                    (format!("NOT (v IN (SELECT v FROM {p}))"), 1),
                    (format!("v IN (SELECT v FROM {p})"), 2),
                    (format!("id IN ({without})"), 1),
                    (format!("id IN ({with})"), 2),
                ] {
                    run(&format!("DELETE FROM {t} WHERE {condition}"));
                    assert_eq!(
                        ids(&format!("SELECT id FROM {t}")),
                        [left],
                        "DELETE WHERE {condition}, {what}"
                    );
                    run(&format!("DELETE FROM {t}"));
                    fill();
                }
            }
        }
    }

    // Both sides of a full join keep their rows, and NULL finds no partner.
    run("CREATE TABLE a (id INT, v INT)");
    run("CREATE TABLE b (id INT, v DECIMAL)");
    run("INSERT INTO a (id, v) VALUES (1, 7), (2, 8), (3, NULL)");
    run("INSERT INTO b (id, v) VALUES (4, 7.0), (5, 9.5), (6, NULL)");
    let pairs = run("SELECT a.id AS x, b.id AS y FROM a FULL OUTER JOIN b ON a.v = b.v");
    let mut pairs: Vec<_> = pairs
        .result
        .records
        .iter()
        .map(|record| (record.get("x").cloned(), record.get("y").cloned()))
        .map(|(x, y)| {
            let id = |value: Option<Value>| match value {
                Some(Value::Integer(id)) => id,
                _ => 0,
            };
            (id(x), id(y))
        })
        .collect();
    pairs.sort_unstable();
    assert_eq!(pairs, [(0, 5), (0, 6), (1, 4), (2, 0), (3, 0)]);
}

/// An expression has no declared type. A quoted number next to its result is a
/// number, and a list keeps the rows that it names (B-402).
#[test]
fn expressions_compare_quoted_numbers_as_numbers() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    run("CREATE TABLE n (id INT, i INT, f FLOAT, d DECIMAL, day DATE, t TEXT)");
    let fill = || {
        run(
            "INSERT INTO n (id, i, f, d, day, t) VALUES (1, 7, 7, 7, '1985-01-01', 'a'), \
             (2, 50, 50.5, 50.5, '2025-06-01', 'b'), (3, 700, 700, 700, '2031-01-01', 'c')",
        )
    };
    fill();
    for (condition, expected) in [
        ("COALESCE(i, 0) > '9'", vec![2, 3]),
        ("COALESCE(f, f) < '100'", vec![1, 2]),
        ("COALESCE(d, d) < '100'", vec![1, 2]),
        ("'100' > i + 0", vec![1, 2]),
        ("NOT (ABS(i) > '9')", vec![1]),
        ("COALESCE(day, day) < '2025-06-01'", vec![1]),
        ("COALESCE(i, 0) NOT IN ('7', '50.0')", vec![3]),
        ("COALESCE(f, f) NOT IN ('7', 50.5)", vec![3]),
        ("COALESCE(d, d) NOT IN ('7.0', '50.50')", vec![3]),
        (
            "COALESCE(day, day) NOT IN ('1985-01-01', '2031-01-01')",
            vec![2],
        ),
        // The select list wrote the text with its quotes.
        (
            "t NOT IN (SELECT CAST(t AS TEXT) FROM n WHERE id = 1)",
            vec![2, 3],
        ),
        ("COALESCE(i, 0) BETWEEN '9' AND '100'", vec![2]),
        ("NOT (COALESCE(i, 0) BETWEEN '9' AND '100')", vec![1, 3]),
    ] {
        let selected = run(&format!("SELECT id FROM n WHERE {condition} ORDER BY id"));
        let selected: Vec<i64> = (0..selected.result.records.len())
            .map(|row| int_at(&selected, row, "id"))
            .collect();
        assert_eq!(selected, expected, "{condition}");
        run(&format!("DELETE FROM n WHERE {condition}"));
        let left = uint_at(&run("SELECT COUNT(*) AS c FROM n"), 0, "c");
        assert_eq!(left, 3 - expected.len() as u64, "DELETE WHERE {condition}");
        run("DELETE FROM n");
        fill();
    }
    // Only a write refuses text that is no number.
    let selected = run("SELECT id FROM n WHERE i + 0 < 'many'");
    assert!(selected.result.records.is_empty());
}

/// Rows, indexes and a `CHECK` rule from v1.62.23, opened by this version. The
/// file was written by `red-windows-x86_64.exe` of that release (B-402).
#[test]
fn typed_columns_of_an_older_version_compare_by_value() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("typed.rdb");
    let fixture = include_bytes!("fixtures/typed-columns-1.62.23.rdb.gz");
    let mut source = flate2::read::GzDecoder::new(&fixture[..]);
    std::io::copy(
        &mut source,
        &mut std::fs::File::create(&path).expect("create"),
    )
    .expect("unpack");
    let boot =
        || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime boots");
    let mut rt = boot();
    for state in ["first start", "second start"] {
        let run = |sql: &str| {
            rt.execute_query(sql)
                .unwrap_or_else(|error| panic!("{state}, {sql}: {error}"))
        };
        let ids = |sql: &str| -> Vec<i64> {
            let result = run(sql);
            (0..result.result.records.len())
                .map(|row| int_at(&result, row, "id"))
                .collect()
        };
        // The same rows without an index, with BTREE, HASH and UNIQUE.
        for t in ["old_none", "old_btree", "old_hash", "old_unique"] {
            for (condition, expected) in [
                ("made < '2025-06-01'", vec![1, 2, 3]),
                ("made = '2025-06-01'", vec![4]),
                ("made = 1748736000", vec![4]),
                ("made IN ('1985-01-01', 1748736000)", vec![2, 4]),
                ("seen >= '2000-01-01'", vec![3, 4, 5]),
                ("seen = 1748736000000", vec![4]),
                ("seen < 473385600000", vec![1]),
                ("born <= '1985-01-01'", vec![1, 2]),
                ("born = '2000-01-01'", vec![3]),
                ("price > 9", vec![2, 3, 4, 5]),
                ("price = '10.50'", vec![2]),
                ("price NOT IN (7, 10.5)", vec![3, 4, 5]),
                ("n < '50'", vec![1, 2]),
                ("n = '50'", vec![3]),
                ("cost >= 'USD 50'", vec![3, 4, 5]),
            ] {
                let select = format!("SELECT id FROM {t} WHERE {condition} ORDER BY id");
                assert_eq!(ids(&select), expected, "{state}, {t}: {condition}");
                run(&format!("UPDATE {t} SET hit = 0"));
                run(&format!("UPDATE {t} SET hit = 1 WHERE {condition}"));
                let hit = format!("SELECT id FROM {t} WHERE hit = 1 ORDER BY id");
                assert_eq!(ids(&hit), expected, "{state}, UPDATE {t}: {condition}");
            }
            let by_day = format!("SELECT id FROM {t} ORDER BY made DESC LIMIT 2");
            assert_eq!(ids(&by_day), [5, 4], "{state}, {t}");
        }
        // CHECK (n > 9) and CHECK (code NOT IN (10, 100)). The old version took
        // the code 10 of the first row, because a list did not find decimals.
        assert_eq!(ids("SELECT id FROM old_check WHERE code = 10"), [1]);
        for values in ["(9, 8, 5)", "(9, 50, 100)"] {
            let sql = format!("INSERT INTO old_check (id, n, code) VALUES {values}");
            let error = rt.execute_query(&sql).expect_err(&sql).to_string();
            assert!(error.contains("CHECK constraint violated"), "{error}");
        }
        run("INSERT INTO old_check (id, n, code) VALUES (9, 50, 7)");
        run("DELETE FROM old_check WHERE id = 9");
        if state == "first start" {
            rt.checkpoint().expect("checkpoint");
            drop(rt);
            rt = boot();
        }
    }
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    for t in ["old_none", "old_btree", "old_hash", "old_unique"] {
        run(&format!("DELETE FROM {t} WHERE made < '2025-06-01'"));
        run(&format!("DELETE FROM {t} WHERE seen = 1748736000000"));
        let left = run(&format!("SELECT id FROM {t}"));
        assert_eq!(left.result.records.len(), 1, "{t}");
        assert_eq!(int_at(&left, 0, "id"), 5, "{t}");
    }
}

#[test]
fn text_that_is_no_value_of_the_column_type_is_refused() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    run(
        "CREATE TABLE orders (id INT PRIMARY KEY, created TIMESTAMP, price DECIMAL, cost MONEY, \
         n INT, opens TIME)",
    );
    run("INSERT INTO orders (id, created, price, cost, n, opens) \
         VALUES (1, '2025-01-01 00:00:00', 9, 'USD 9', 1, '10:00:00')");
    let count = || uint_at(&run("SELECT COUNT(*) AS n FROM orders WHERE n = 1"), 0, "n");
    for condition in [
        "created < 'yesterday'",
        "NOT (created >= 'yesterday')",
        "'yesterday' > created",
        "id = 1 AND created <> 'yesterday'",
        "created IN ('2025-01-01', 'soon')",
        "created BETWEEN '2025-01-01' AND 'soon'",
        "NOT (price = 'cheap')",
        "n < 'many'",
        "NOT (cost > 5)",
        "cost <> -5",
        "NOT (n + 1 > 'many')",
        "NOT (COALESCE(n, 0) > 'many')",
        "NOT (COALESCE(created, created) > 'soon')",
        "opens <> 'soon'",
        "opens < 'soon'",
        "opens NOT IN ('soon', '11:00:00')",
        // A computed value has a type too (B-958).
        "COALESCE(n, 0) <> 'many'",
        "NOT (COALESCE(n, 0) = 'many')",
        "COALESCE(n, 0) NOT IN ('many')",
        "COALESCE(n, 0) NOT IN (5, 'many')",
        "'many' <> COALESCE(NULL, n)",
        "NOT (COALESCE(NULL, n) > 'many')",
        "COALESCE(created, '2025-01-01 00:00:00') <> 'soon'",
        "n + 0 <> 'many'",
        "ABS(n) <> 'many'",
        "CAST(n AS INT) <> 'many'",
        "CASE WHEN n > 5 THEN 1 ELSE 0 END <> 'many'",
    ] {
        for sql in [
            format!("DELETE FROM orders WHERE {condition}"),
            format!("UPDATE orders SET n = 2 WHERE {condition}"),
        ] {
            let error = rt.execute_query(&sql).expect_err(&sql).to_string();
            assert!(error.contains("cannot be compared with"), "{sql}: {error}");
            assert_eq!(count(), 1, "{sql}");
        }
    }
    for sql in [
        "DELETE FROM orders WHERE NOT (created > $1)",
        "SELECT id FROM orders WHERE created > $1",
        "INSERT INTO orders (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET n = 2 WHERE orders.created < $1",
    ] {
        let error = rt
            .execute_query_with_params(sql, &[Value::text("yesterday")])
            .expect_err(sql)
            .to_string();
        assert!(error.contains("cannot be compared with"), "{sql}: {error}");
        assert_eq!(count(), 1, "{sql}");
    }
    assert!(rt
        .execute_query("SELECT id FROM orders WHERE opens > 'soon'")
        .is_err());
    for condition in [
        "opens < '24:00:00'",
        "opens < '10:00:00.5'",
        "opens > '9:59'",
    ] {
        let result = run(&format!("SELECT id FROM orders WHERE {condition}"));
        assert_eq!(result.result.records.len(), 1, "{condition}");
    }
    // Nothing equals the text, and a read may say so.
    let result = run("SELECT id FROM orders WHERE created = 'yesterday'");
    assert!(result.result.records.is_empty());
}

/// With a second table, `NOT IN` changed every row (B-958).
#[test]
fn a_joined_write_refuses_text_that_is_no_value_of_the_type() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    run("CREATE TABLE orders (id INT, n INT)");
    run("CREATE TABLE picked (ref INT, day DATE)");
    run("INSERT INTO orders (id, n) VALUES (1, 5), (2, 6)");
    run("INSERT INTO picked (ref, day) VALUES (1, '2025-01-01'), (2, '2025-01-01')");
    let left = || {
        uint_at(
            &run("SELECT COUNT(*) AS c FROM orders WHERE n < 100"),
            0,
            "c",
        )
    };
    for condition in [
        "o.n NOT IN ('many')",
        "n NOT IN (5, 'many')",
        "NOT (o.n IN ('many'))",
        "COALESCE(o.n, 0) NOT IN ('many')",
        "p.day NOT IN ('soon')",
        "day NOT IN ('soon')",
    ] {
        for sql in [
            format!("DELETE FROM orders o USING picked p WHERE p.ref = o.id AND {condition}"),
            format!("UPDATE orders o SET n = 100 FROM picked p WHERE p.ref = o.id AND {condition}"),
            format!(
                "MERGE INTO orders o USING picked p ON p.ref = o.id AND {condition} \
                 WHEN MATCHED THEN UPDATE SET n = 100 \
                 WHEN NOT MATCHED THEN INSERT (id, n) VALUES (p.ref, 1)"
            ),
        ] {
            let error = rt.execute_query(&sql).expect_err(&sql).to_string();
            assert!(error.contains("cannot be compared with"), "{sql}: {error}");
            assert_eq!(left(), 2, "{sql}");
        }
    }
    run("DELETE FROM orders o USING picked p WHERE p.ref = o.id AND o.n NOT IN ('5') AND p.day IN ('2025-01-01')");
    assert_eq!(left(), 1);
}

/// `COALESCE` can give text of its own, and text can say a value of the type.
#[test]
fn a_write_can_compare_a_computed_value_with_text_that_fits() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    for (condition, deleted) in [
        ("COALESCE(n, 'none') = 'none'", vec![2]),
        ("COALESCE(n, 'none') <> 'none'", vec![1]),
        ("COALESCE(n, 0) = '5'", vec![1]),
        ("COALESCE(n, 0) <> '5'", vec![2]),
        ("n + 0 <> 5 AND id = 1", vec![]),
        ("n + 0 <> 6 AND id = 1", vec![1]),
        ("n + 0 <> '6' AND id = 1", vec![1]),
        ("COALESCE(n, note) = 'x'", vec![]),
        ("COALESCE(note, 'none') <> 'many'", vec![1, 2]),
        ("CAST(n AS TEXT) <> 'many' AND id = 1", vec![1]),
        ("LOWER(note) <> 'many' AND id = 1", vec![1]),
        ("COALESCE(day, '2025-01-01') = '2025-01-01'", vec![1, 2]),
        ("COALESCE(day, '2025-01-01') <> '2025-01-01'", vec![]),
        ("CASE WHEN n = 5 THEN 'five' ELSE 0 END = 'five'", vec![1]),
    ] {
        let _ = rt.execute_query("DROP TABLE t");
        run("CREATE TABLE t (id INT, n INT, note TEXT, day DATE)");
        run("INSERT INTO t (id, n, note, day) VALUES (1, 5, 'x', '2025-01-01'), (2, NULL, NULL, NULL)");
        run(&format!("DELETE FROM t WHERE {condition}"));
        let left = run("SELECT id FROM t ORDER BY id");
        let left: Vec<i64> = (0..left.result.records.len())
            .map(|row| int_at(&left, row, "id"))
            .collect();
        let expected: Vec<i64> = [1, 2]
            .into_iter()
            .filter(|id| !deleted.contains(id))
            .collect();
        assert_eq!(left, expected, "{condition}");
    }
    // A read still says that nothing equals the text.
    let read = run("SELECT id FROM t WHERE COALESCE(n, 0) = 'many'");
    assert!(read.result.records.is_empty());
}

/// Some drivers send every parameter as text.
#[test]
fn a_write_can_compare_a_computed_value_with_a_text_parameter() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let count = |condition: &str| {
        let sql = format!("SELECT COUNT(*) AS c FROM t WHERE {condition}");
        uint_at(&run(&sql), 0, "c")
    };
    for condition in ["n + 0 <> $1", "COALESCE(n, 0) <> $1", "ABS(n) NOT IN ($1)"] {
        let _ = rt.execute_query("DROP TABLE t");
        run("CREATE TABLE t (id INT, n INT)");
        run("INSERT INTO t (id, n) VALUES (1, 5), (2, 6)");
        let delete = format!("DELETE FROM t WHERE {condition}");
        let update = format!("UPDATE t SET n = 7 WHERE {condition}");
        for sql in [&delete, &update] {
            let error = rt
                .execute_query_with_params(sql, &[Value::text("many")])
                .expect_err(sql)
                .to_string();
            assert!(error.contains("cannot be compared with"), "{sql}: {error}");
            assert_eq!(count("n IN (5, 6)"), 2, "{sql}");
        }
        rt.execute_query_with_params(&update, &[Value::text("5")])
            .unwrap_or_else(|error| panic!("{update}: {error}"));
        assert_eq!((count("n = 5"), count("n = 7")), (1, 1), "{update}");
        rt.execute_query_with_params(&delete, &[Value::text("5")])
            .unwrap_or_else(|error| panic!("{delete}: {error}"));
        assert_eq!((count("n = 5"), count("id > 0")), (1, 1), "{delete}");
    }
}

#[test]
fn a_refused_write_in_a_transaction_changes_no_row() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    run("CREATE TABLE t (id INT, n INT)");
    run("INSERT INTO t (id, n) VALUES (1, 5), (2, 6)");
    let rows = || {
        let rows = run("SELECT id, n FROM t ORDER BY id");
        (0..rows.result.records.len())
            .map(|row| (int_at(&rows, row, "id"), int_at(&rows, row, "n")))
            .collect::<Vec<_>>()
    };
    for sql in [
        "DELETE FROM t WHERE n + 0 <> 'many'",
        "DELETE FROM t WHERE COALESCE(n, 0) NOT IN ('many')",
        "UPDATE t SET n = 7 WHERE n + 0 <> 'many'",
        "UPDATE t SET n = 7 WHERE COALESCE(n, 0) <> 'many'",
    ] {
        run("BEGIN");
        let error = rt.execute_query(sql).expect_err(sql).to_string();
        assert!(error.contains("cannot be compared with"), "{sql}: {error}");
        assert_eq!(rows(), [(1, 5), (2, 6)], "{sql}");
        run("COMMIT");
        assert_eq!(rows(), [(1, 5), (2, 6)], "{sql}");
    }
}

/// `LIKE` read the backslash as text and `ILIKE` as an escape (B-421).
#[test]
fn like_and_ilike_read_a_backslash_the_same_way() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    run("CREATE TABLE notes (id INT, note TEXT)");
    run(
        r"INSERT INTO notes (id, note) VALUES (1, '50%'), (2, '50\x'), (3, '50 euros'), (4, 'a_b')",
    );
    for index in ["", "CREATE INDEX i_note ON notes (note) USING BTREE"] {
        if !index.is_empty() {
            run(index);
        }
        for (pattern, expected) in [
            (r"50\%", vec![1]),
            // SQL text reads two backslashes as one.
            (r"50\\\\%", vec![2]),
            ("50%", vec![1, 2, 3]),
            (r"a\_b", vec![4]),
        ] {
            for operator in ["LIKE", "ILIKE"] {
                let sql =
                    format!("SELECT id FROM notes WHERE note {operator} '{pattern}' ORDER BY id");
                let result = run(&sql);
                let ids: Vec<i64> = (0..result.result.records.len())
                    .map(|row| int_at(&result, row, "id"))
                    .collect();
                assert_eq!(ids, expected, "{sql}, index: {index:?}");
            }
        }
    }
}

/// A parameter or a negative number in the list must not hide the text that is
/// no value: `NOT IN` would select every other row (B-402).
#[test]
fn a_list_with_text_that_is_no_value_changes_no_row() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let types = [
        ("INT", "-3", "7"),
        ("BIGINT", "-3", "7"),
        ("FLOAT", "-3", "7.5"),
        ("DECIMAL", "-3", "7.5"),
        ("DATE", "'1970-01-10'", "'2025-06-01'"),
        (
            "TIMESTAMP",
            "'1970-01-10 00:00:00'",
            "'2025-06-01 00:00:00'",
        ),
    ];
    for (number, (kind, first, second)) in types.iter().enumerate() {
        for index in ["", "BTREE", "HASH"] {
            let t = format!("list_{number}_{}", index.to_lowercase());
            run(&format!("CREATE TABLE {t} (id INT, hit INT, c {kind})"));
            if !index.is_empty() {
                run(&format!("CREATE INDEX {t}_c ON {t} (c) USING {index}"));
            }
            run(&format!(
                "INSERT INTO {t} (id, hit, c) VALUES (1, 0, {first}), (2, 0, {second})"
            ));
            for (condition, params) in [
                (format!("c NOT IN ($1, {first})"), vec![Value::text("abc")]),
                (format!("c NOT IN ($1, {first})"), vec![Value::text("")]),
                ("c NOT IN ($1)".to_string(), vec![Value::text("")]),
                (format!("c NOT IN ('abc', {first})"), vec![]),
            ] {
                for sql in [
                    format!("DELETE FROM {t} WHERE {condition}"),
                    format!("UPDATE {t} SET hit = 1 WHERE {condition}"),
                ] {
                    let what = format!("{sql} with {params:?}, {kind} {index}");
                    let error = rt
                        .execute_query_with_params(&sql, &params)
                        .expect_err(&what)
                        .to_string();
                    assert!(error.contains("cannot be compared with"), "{what}: {error}");
                    let left = run(&format!("SELECT COUNT(*) AS n FROM {t} WHERE hit = 0"));
                    assert_eq!(uint_at(&left, 0, "n"), 2, "{what}");
                }
            }
        }
    }
}

#[test]
fn built_in_times_compare_with_dates() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let found = |sql: &str| run(sql).result.records.len();
    run("CREATE TABLE events (id INT)");
    run("INSERT INTO events (id) VALUES (1)");
    run("CREATE GRAPH nodes");
    run("INSERT INTO nodes NODE (label, id) VALUES ('n', 1)");
    for name in ["events", "nodes"] {
        for (condition, expected) in [
            ("created_at > '2025-06-01'", 1),
            ("created_at > '2025-06-01T00:00:00.123Z'", 1),
            ("created_at < '2025-06-01'", 0),
            ("created_at > 1748736000", 1),
            ("created_at > NOW() - INTERVAL '1 day'", 1),
            ("created_at < NOW() - INTERVAL '1 day'", 0),
            ("rcreated_at < CAST('2025-06-01' AS DATE)", 0),
        ] {
            let sql = format!("SELECT id FROM {name} WHERE {condition}");
            assert_eq!(found(&sql), expected, "{sql}");
        }
    }
    let deleted = run("DELETE FROM events WHERE created_at < '2025-06-01'");
    assert_eq!(deleted.affected_rows, 0);

    run("CREATE HYPERTABLE samples TIME_COLUMN ts CHUNK_INTERVAL '1d'");
    for (id, ts) in [
        (1, "1577836800000000000"),
        (2, "1735689600000000000"),
        (3, "1893456000000000000"),
    ] {
        run(&format!("INSERT INTO samples (id, ts) VALUES ({id}, {ts})"));
    }
    for (condition, expected) in [
        ("ts < '2025-06-01'", 2),
        ("ts > '2025-06-01'", 1),
        ("ts BETWEEN '2024-01-01' AND '2025-06-01'", 1),
        ("ts < 1748736000000000000", 2),
    ] {
        let sql = format!("SELECT id FROM samples WHERE {condition}");
        assert_eq!(found(&sql), expected, "{sql}");
    }
}

/// Without a rate, one currency is neither more nor less than another.
#[test]
fn money_in_another_currency_has_no_order() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    run("CREATE TABLE prices (id INT, price MONEY)");
    run("INSERT INTO prices (id, price) VALUES \
         (1, 'BRL 500'), (2, 'USD 9'), (3, 'USD 100'), (4, 'BRL 9'), (5, 'EUR 7')");
    let deleted = run("DELETE FROM prices WHERE price < 'USD 50'");
    assert_eq!(deleted.affected_rows, 1);
    let result = run("SELECT id FROM prices ORDER BY price");
    let ids: Vec<i64> = (0..result.result.records.len())
        .map(|row| int_at(&result, row, "id"))
        .collect();
    assert_eq!(ids, [4, 1, 5, 3]);
}

/// B-418: a text condition was always false where it is evaluated as an expression.
#[test]
fn text_conditions_give_the_same_answer_everywhere() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    };
    let ids = |sql: &str| {
        let result = run(sql);
        let mut ids: Vec<i64> = (0..result.result.records.len())
            .map(|row| int_at(&result, row, "id"))
            .collect();
        ids.sort();
        ids
    };
    for sql in [
        // The result cache would repeat the first answer.
        "SET CONFIG runtime.result_cache.enabled = false",
        "CREATE TABLE people (id INTEGER, email TEXT, n INTEGER, pattern TEXT, hit INTEGER)",
        "INSERT INTO people (id, email, n, pattern) VALUES (1, 'Boss@example.com', 7, 'Boss%')",
        "INSERT INTO people (id, email, n, pattern) VALUES (2, 'anna@example.com', 71, 'x%')",
        "INSERT INTO people (id, email, n, pattern) VALUES (3, 'joão 50%_off', 5, 'jo_o%')",
        "INSERT INTO people (id, n) VALUES (4, 17)",
        "CREATE TABLE side (id INTEGER)",
        "INSERT INTO side (id) VALUES (1), (2), (3), (4)",
    ] {
        run(sql);
    }

    for (condition, expected) in [
        ("email LIKE '%@example.com'", vec![1, 2]),
        ("email LIKE 'boss%'", vec![]),
        ("email LIKE 'Boss%'", vec![1]),
        ("email LIKE '%nn_@%'", vec![2]),
        ("email LIKE 'anna@example.com'", vec![2]),
        // `_` is one character, and the value can contain a `%` itself.
        ("email LIKE 'jo_o 50%'", vec![3]),
        ("email LIKE 'joão 5_%'", vec![3]),
        ("email LIKE 'joão 50%off'", vec![3]),
        ("email LIKE pattern", vec![1, 3]),
        ("email LIKE NULL", vec![]),
        ("n LIKE '7%'", vec![1, 2]),
        ("n ILIKE '_7'", vec![4]),
        ("email ILIKE 'BOSS%'", vec![1]),
        (
            "email IS NOT NULL AND email NOT LIKE '%@example.com'",
            vec![3],
        ),
        ("email IS NOT NULL AND email NOT ILIKE 'BOSS%'", vec![2, 3]),
        // Without an email the condition is unknown, also after NOT.
        ("LOWER(email) LIKE 'boss%'", vec![1]),
        ("NOT (LOWER(email) LIKE 'boss%')", vec![2, 3]),
        ("LOWER(email) NOT LIKE 'boss%'", vec![2, 3]),
        ("STARTS_WITH(n, '7')", vec![1, 2]),
        ("email ~ '^[Bj]o'", vec![1, 3]),
        ("n BETWEEN 6 AND 20", vec![1, 4]),
        ("n IN (5, 7)", vec![1, 3]),
        ("n IS DISTINCT FROM 5", vec![1, 2, 4]),
        // Not accepted by CASE, so tested in the other places only.
        ("email STARTS WITH 'Boss'", vec![1]),
        ("email ENDS WITH '.com'", vec![1, 2]),
        ("n STARTS WITH '7'", vec![1, 2]),
        ("n ENDS WITH '7'", vec![1, 4]),
        ("email CONTAINS 'example'", vec![1, 2]),
    ] {
        let missing: Vec<i64> = (1..=4).filter(|id| !expected.contains(id)).collect();
        let sql = format!("SELECT id FROM people WHERE {condition}");
        assert_eq!(ids(&sql), expected, "{sql}");
        let exists = format!("(SELECT 1 FROM people WHERE people.id = side.id AND {condition})");
        let sql = format!("SELECT id FROM side WHERE EXISTS {exists}");
        assert_eq!(ids(&sql), expected, "{sql}");
        let sql = format!("SELECT id FROM side WHERE NOT EXISTS {exists}");
        assert_eq!(ids(&sql), missing, "{sql}");
        let sql = format!(
            "SELECT side.id AS id FROM side JOIN people ON side.id = people.id WHERE {condition}"
        );
        assert_eq!(ids(&sql), expected, "{sql}");
        if [" STARTS WITH ", " ENDS WITH ", " CONTAINS "]
            .iter()
            .any(|operator| condition.contains(operator))
        {
            continue;
        }
        run(&format!(
            "UPDATE people SET hit = CASE WHEN {condition} THEN 1 ELSE 0 END"
        ));
        assert_eq!(
            ids("SELECT id FROM people WHERE hit = 1"),
            expected,
            "UPDATE with {condition}"
        );
        let sql = format!("SELECT id, CASE WHEN {condition} THEN 1 ELSE 0 END AS hit FROM people");
        let result = run(&sql);
        let mut hits: Vec<i64> = (0..result.result.records.len())
            .filter(|row| int_at(&result, *row, "hit") == 1)
            .map(|row| int_at(&result, row, "id"))
            .collect();
        hits.sort();
        assert_eq!(hits, expected, "{sql}");
    }
}

/// B-418: these removed every row.
#[test]
fn a_delete_with_a_text_condition_keeps_the_other_rows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let left = |sql: &str, params: &[Value]| {
        for setup in [
            "DROP TABLE IF EXISTS people",
            "DROP TABLE IF EXISTS side",
            "CREATE TABLE people (id INTEGER, email TEXT)",
            "INSERT INTO people (id, email) VALUES (1, 'boss@example.com'), (2, 'x@other.com')",
            "CREATE TABLE side (id INTEGER)",
            "INSERT INTO side (id) VALUES (1), (2)",
        ] {
            rt.execute_query(setup).expect(setup);
        }
        rt.execute_query_with_params(sql, params)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let table = if sql.contains("FROM side") {
            "side"
        } else {
            "people"
        };
        let result = rt
            .execute_query(&format!("SELECT id FROM {table} ORDER BY id"))
            .expect("rows");
        (0..result.result.records.len())
            .map(|row| int_at(&result, row, "id"))
            .collect::<Vec<_>>()
    };
    let example = Value::text("%@example.com");
    for (sql, params, expected) in [
        (
            "DELETE FROM side WHERE NOT EXISTS (SELECT 1 FROM people \
             WHERE people.id = side.id AND people.email LIKE '%@example.com')",
            vec![],
            vec![1],
        ),
        (
            "DELETE FROM side WHERE NOT EXISTS (SELECT 1 FROM people \
             WHERE people.id = side.id AND people.email LIKE $1)",
            vec![example.clone()],
            vec![1],
        ),
        (
            "DELETE FROM people WHERE NOT (LOWER(email) LIKE '%@example.com')",
            vec![],
            vec![1],
        ),
        (
            "DELETE FROM people WHERE email NOT LIKE $1",
            vec![example.clone()],
            vec![1],
        ),
        (
            "DELETE FROM people WHERE email LIKE $1",
            vec![example],
            vec![2],
        ),
        // Unknown for every row, so nothing is removed.
        (
            "DELETE FROM people WHERE email NOT LIKE $1",
            vec![Value::Null],
            vec![1, 2],
        ),
        (
            "DELETE FROM people WHERE NOT (email LIKE $1)",
            vec![Value::Null],
            vec![1, 2],
        ),
        (
            "DELETE FROM people WHERE email NOT ILIKE NULL",
            vec![],
            vec![1, 2],
        ),
        (
            "DELETE FROM people WHERE NOT (id > 0 AND email LIKE NULL)",
            vec![],
            vec![1, 2],
        ),
        // NULLIF gives NULL for row 2, so the row stays, as a SELECT says.
        (
            "DELETE FROM people WHERE NULLIF(email, 'x@other.com') NOT LIKE '%.org'",
            vec![],
            vec![2],
        ),
    ] {
        assert_eq!(left(sql, &params), expected, "{sql} {params:?}");
    }
}

/// Row 3 has no values, so these conditions are unknown for it.
#[test]
fn writes_change_only_the_rows_a_select_lists() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let ids = |sql: &str| {
        let result = rt
            .execute_query(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        (0..result.result.records.len())
            .map(|row| int_at(&result, row, "id"))
            .collect::<Vec<_>>()
    };
    for condition in [
        "NOT enabled",
        "email NOT ILIKE '%@x.com'",
        "LOWER(email) NOT LIKE '%@x.com'",
        "NOT (id > 0 AND email ILIKE '%@x.com')",
    ] {
        for setup in [
            "DROP TABLE IF EXISTS flags",
            "CREATE TABLE flags (id INTEGER, enabled BOOLEAN, email TEXT, hit INTEGER)",
            "INSERT INTO flags (id, enabled, email) VALUES (1, true, 'a@x.com'), (2, false, 'b@y.com')",
            "INSERT INTO flags (id) VALUES (3)",
        ] {
            rt.execute_query(setup).expect(setup);
        }
        assert_eq!(
            ids(&format!("SELECT id FROM flags WHERE {condition}")),
            [2],
            "SELECT with {condition}"
        );
        rt.execute_query(&format!("UPDATE flags SET hit = 1 WHERE {condition}"))
            .expect(condition);
        assert_eq!(
            ids("SELECT id FROM flags WHERE hit = 1"),
            [2],
            "UPDATE with {condition}"
        );
        rt.execute_query(&format!("DELETE FROM flags WHERE {condition}"))
            .expect(condition);
        assert_eq!(
            ids("SELECT id FROM flags ORDER BY id"),
            [1, 3],
            "DELETE with {condition}"
        );
    }
}

#[test]
fn an_event_filter_with_not_leaves_out_the_other_rows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    for (table, condition) in [
        ("a", "NOT (note ILIKE 'x%')"),
        ("b", "note NOT ILIKE 'x%'"),
        ("c", "NOT flag"),
    ] {
        for sql in [
            format!(
                "CREATE TABLE {table} (note TEXT, flag BOOLEAN) WITH EVENTS TO {table}_events WHERE {condition}"
            ),
            format!("INSERT INTO {table} (note, flag) VALUES ('xa', true)"),
        ] {
            rt.execute_query(&sql).expect(&sql);
        }
        let events = rt
            .execute_query(&format!("QUEUE PEEK {table}_events 10"))
            .expect(condition);
        assert_eq!(events.result.records.len(), 0, "{condition}");
    }
}

#[test]
fn an_update_reports_an_invalid_regular_expression() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    for sql in [
        "CREATE TABLE people (id INTEGER, email TEXT)",
        "INSERT INTO people (id, email) VALUES (1, 'boss@example.com')",
    ] {
        rt.execute_query(sql).expect(sql);
    }
    let sql = "UPDATE people SET id = CASE WHEN email ~ '(' THEN 2 ELSE 3 END";
    let error = rt.execute_query(sql).expect_err(sql).to_string();
    assert!(error.contains("invalid regular expression"), "{error}");
    let result = rt.execute_query("SELECT id FROM people").expect("rows");
    assert_eq!(int_at(&result, 0, "id"), 1);
}

#[test]
fn joined_writes_read_the_fields_of_documents() {
    let fresh = |events: bool| {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE DOCUMENT t",
            r#"INSERT INTO t DOCUMENT VALUES ({"id":1,"name":"a","rare":1})"#,
            r#"INSERT INTO t DOCUMENT VALUES ({"id":2,"name":"b"})"#,
            r#"INSERT INTO t DOCUMENT VALUES ({"id":3,"name":"c"})"#,
            "CREATE TABLE other (id INT, tag TEXT)",
            "INSERT INTO other (id, tag) VALUES (1, 'x'), (5, 'y')",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        // From here on the documents have a table definition, without columns.
        if events {
            let sql = "ALTER TABLE t ENABLE EVENTS TO sent";
            rt.execute_query(sql).expect(sql);
        }
        rt
    };
    let shown = |rt: &RedDBRuntime, table: &str, column: &str| -> Vec<String> {
        let sql = format!("SELECT id, {column} FROM {table} ORDER BY id");
        let result = rt.execute_query(&sql).expect(&sql);
        (0..result.result.records.len())
            .map(|row| {
                let id = display_at(&result, row, "id");
                let Some(Value::Text(text)) = result.result.records[row].get(column) else {
                    panic!("no text in {column} at row {row}");
                };
                format!("{id}{text}")
            })
            .collect()
    };
    let documents = ["1a", "2b", "3c"];
    let rows = ["1x", "5y"];

    for (sql, documents, rows) in [
        (
            "DELETE FROM t USING other o WHERE t.id = o.id",
            &documents[1..],
            &rows[..],
        ),
        (
            "DELETE FROM t USING other o WHERE t.id = o.id AND t.missing = 1",
            &documents,
            &rows,
        ),
        (
            "DELETE FROM t USING other o WHERE t.rare = o.id",
            &documents[1..],
            &rows,
        ),
        // `other` has no column `name`, so it is a field of the documents.
        (
            "DELETE FROM t USING other o WHERE t.id = o.id AND name = 'b'",
            &documents,
            &rows,
        ),
        (
            "DELETE FROM t USING other o WHERE t.id = o.id AND name = 'a'",
            &documents[1..],
            &rows,
        ),
        (
            "DELETE FROM other USING t WHERE other.id = t.id",
            &documents,
            &rows[1..],
        ),
        (
            "UPDATE t SET name = o.tag FROM other o WHERE t.id = o.id",
            &["1x", "2b", "3c"],
            &rows,
        ),
        (
            "MERGE INTO other o USING t ON o.id = t.id \
             WHEN MATCHED THEN UPDATE SET tag = t.name \
             WHEN NOT MATCHED THEN INSERT (id, tag) VALUES (t.id, t.name)",
            &documents,
            &["1a", "2b", "3c", "5y"],
        ),
    ] {
        for events in [false, true] {
            let rt = fresh(events);
            rt.execute_query(sql).expect(sql);
            assert_eq!(shown(&rt, "t", "name"), documents, "{sql}");
            assert_eq!(shown(&rt, "other", "tag"), rows, "{sql}");
        }
    }

    let rt = fresh(true);
    for (sql, reason) in [
        // `id` can be a field of the documents. Read as `o.id`, the condition
        // is true for every document.
        ("DELETE FROM t USING other o WHERE id = o.id", "ambiguous"),
        (
            "UPDATE t SET name = 'z' FROM other o WHERE id = o.id",
            "ambiguous",
        ),
        ("DELETE FROM t USING other o WHERE t.id = 1 AND tag = 'x'", "ambiguous"),
        (
            "MERGE INTO other o USING t ON id = t.id              WHEN MATCHED THEN UPDATE SET tag = 'z'              WHEN NOT MATCHED THEN INSERT (id, tag) VALUES (t.id, 'z')",
            "ambiguous",
        ),
        (
            "DELETE FROM t USING other o WHERE t.id = o.id RETURNING *",
            "name the fields",
        ),
        (
            "MERGE INTO t USING other o ON t.id = o.id \
             WHEN MATCHED THEN UPDATE SET name = o.tag \
             WHEN NOT MATCHED THEN INSERT (id, name) VALUES (o.id, o.tag)",
            "MERGE into documents",
        ),
    ] {
        let error = rt.execute_query(sql).expect_err(sql).to_string();
        assert!(error.contains(reason), "{sql}: {error}");
        assert_eq!(shown(&rt, "t", "name"), documents, "{sql}");
        assert_eq!(shown(&rt, "other", "tag"), rows, "{sql}");
    }
    let sql = "DELETE FROM t USING other o WHERE t.id = o.id RETURNING id, name";
    let deleted = rt.execute_query(sql).expect(sql);
    assert_eq!(deleted.affected_rows, 1);
    assert_eq!(int_at(&deleted, 0, "id"), 1);
    assert_eq!(display_at(&deleted, 0, "name"), "'a'");

    // Two tables have lists of columns: a name that one of them has is clear.
    for sql in [
        "CREATE TABLE plain (n INT)",
        "INSERT INTO plain (n) VALUES (5)",
        "DELETE FROM other USING plain WHERE id = n",
    ] {
        rt.execute_query(sql).expect(sql);
    }
    assert_eq!(shown(&rt, "other", "tag"), ["1x"]);
}

/// B-713: `NOT BETWEEN` was a syntax error in `WHERE`.
#[test]
fn not_between_selects_what_between_leaves_out() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    run("CREATE TABLE stock (id INT, n INT, low INT, high INT)");
    run("INSERT INTO stock (id, n, low, high) VALUES (1, 5, 1, 9), (2, 15, 1, 9), (3, 25, 20, 30), (4, 35, 1, 9)");
    let ids = |sql: &str| -> Vec<i64> {
        run(sql)
            .result
            .records
            .iter()
            .map(|row| match row.get("id") {
                Some(reddb_types::Value::Integer(id)) => *id,
                other => panic!("{sql}: {other:?}"),
            })
            .collect()
    };
    for (condition, expected) in [
        ("n NOT BETWEEN 10 AND 30", vec![1, 4]),
        ("n NOT BETWEEN low AND high", vec![2, 4]),
        ("n + 10 NOT BETWEEN 10 AND 30", vec![3, 4]),
        ("n NOT BETWEEN 10 AND 30 AND id > 1", vec![4]),
        ("stock.n NOT BETWEEN 10 AND 30", vec![1, 4]),
    ] {
        assert_eq!(
            ids(&format!(
                "SELECT id FROM stock WHERE {condition} ORDER BY id"
            )),
            expected,
            "{condition}"
        );
    }
    // Both spellings give the same rows, also without a value.
    run("CREATE TABLE gaps (id INT, n INT, low INT, high INT)");
    run("INSERT INTO gaps (id, n, low, high) VALUES (1, 5, 1, 9), (2, 15, 1, 9), (3, NULL, 1, 9), (4, 5, NULL, 9), (5, 15, NULL, 9), (6, 5, 1, NULL), (7, 0, 1, NULL)");
    for (value, bounds) in [
        ("n", "1 AND 9"),
        ("n", "low AND high"),
        ("n", "1 AND high"),
        ("n + 1", "1 AND 9"),
    ] {
        assert_eq!(
            ids(&format!(
                "SELECT id FROM gaps WHERE {value} NOT BETWEEN {bounds} ORDER BY id"
            )),
            ids(&format!(
                "SELECT id FROM gaps WHERE NOT ({value} BETWEEN {bounds}) ORDER BY id"
            )),
            "{value} NOT BETWEEN {bounds}"
        );
    }
    assert_eq!(
        ids("SELECT id FROM gaps WHERE n NOT BETWEEN 1 AND 9 ORDER BY id"),
        [2, 3, 5, 7]
    );
    run("CREATE INDEX stock_n ON stock (n) USING BTREE");
    assert_eq!(
        ids("SELECT id FROM stock WHERE n NOT BETWEEN 10 AND 30 ORDER BY id"),
        [1, 4]
    );
    assert_eq!(
        run("UPDATE stock SET low = 0 WHERE n NOT BETWEEN 10 AND 30").affected_rows,
        2
    );
    assert_eq!(
        run("DELETE FROM stock WHERE n NOT BETWEEN 10 AND 30").affected_rows,
        2
    );
    assert_eq!(ids("SELECT id FROM stock ORDER BY id"), [2, 3]);
}
