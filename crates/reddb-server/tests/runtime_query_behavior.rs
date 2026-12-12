use std::sync::{Arc, Barrier};

const TEST_CERTIFICATE: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

use reddb_server::auth::{store::AuthStore, AuthConfig};
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime, RuntimeQueryResult, StorageDeployPreset};
use reddb_types::Value;

fn rt() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("query failed: {sql}\n{err}"))
}

fn exec_all(rt: &RedDBRuntime, stmts: &[&str]) {
    for sql in stmts {
        exec(rt, sql);
    }
}

fn exec_err(rt: &RedDBRuntime, sql: &str) -> String {
    rt.execute_query(sql)
        .expect_err(&format!("expected error for: {sql}"))
        .to_string()
}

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
        Value::Integer(v) => *v as f64,
        Value::UnsignedInteger(v) => *v as f64,
        Value::Float(v) => *v,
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
        .find(|c| c.name == name)
        .map(|c| c.model)
}

fn insert_graph_node(rt: &RedDBRuntime, label: &str, name: &str) -> u64 {
    let res = exec(
        rt,
        &format!("INSERT INTO tales NODE (label, name) VALUES ('{label}', '{name}') RETURNING *"),
    );
    uint_at(&res, 0, "rid")
}

fn sorted_text_column(result: &RuntimeQueryResult, column: &str) -> Vec<String> {
    let mut values: Vec<String> = (0..result.result.len())
        .map(|row| text_at(result, row, column).to_string())
        .collect();
    values.sort();
    values
}

fn text_column(result: &RuntimeQueryResult, column: &str) -> Vec<String> {
    (0..result.result.len())
        .map(|row| text_at(result, row, column).to_string())
        .collect()
}

fn describe_signature(
    result: &RuntimeQueryResult,
) -> Vec<(String, String, bool, Option<String>, bool)> {
    let mut rows: Vec<_> = (0..result.result.len())
        .map(|row| {
            let default = match result.result.records[row].get("default") {
                Some(Value::Text(v)) => Some(v.as_ref().to_string()),
                Some(Value::Null) => None,
                other => panic!("expected default text/null, got {other:?}"),
            };
            (
                text_at(result, row, "name").to_string(),
                text_at(result, row, "type").to_string(),
                bool_at(result, row, "nullable"),
                default,
                bool_at(result, row, "indexed"),
            )
        })
        .collect();
    rows.sort();
    rows
}

#[test]
fn join_query_executes_against_real_table_rows() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INT, name TEXT)",
            "CREATE TABLE orders (id INT, user_id INT, total INT)",
            "INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 'Linus'), (3, 'Grace')",
            "INSERT INTO orders (id, user_id, total) VALUES (10, 1, 50), (11, 2, 75), (12, 99, 999)",
        ],
    );
    let result = exec(
        &rt,
        "FROM users u JOIN orders o ON u.id = o.user_id RETURN u.name, o.total ORDER BY o.total",
    );
    assert_eq!(
        (result.engine.as_str(), result.result.len()),
        ("runtime-join", 2)
    );
    assert_eq!(
        (text_at(&result, 0, "name"), int_at(&result, 0, "total")),
        ("Ada", 50)
    );
    assert_eq!(
        (text_at(&result, 1, "name"), int_at(&result, 1, "total")),
        ("Linus", 75)
    );
}

fn seed_select_led_join_tables(rt: &RedDBRuntime) {
    exec_all(
        rt,
        &[
            "CREATE TABLE users (id INT, name TEXT)",
            "CREATE TABLE orders (id INT, user_id INT, region_id INT, total INT)",
            "CREATE TABLE regions (id INT, name TEXT)",
            "INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 'Linus'), (3, 'Grace')",
            "INSERT INTO orders (id, user_id, region_id, total) VALUES (10, 1, 100, 50), (11, 2, 200, 75), (12, 99, 999, 999)",
            "INSERT INTO regions (id, name) VALUES (100, 'NA'), (200, 'EU')",
        ],
    );
}

#[test]
fn select_led_inner_join_executes_against_real_table_rows() {
    let rt = rt();
    seed_select_led_join_tables(&rt);
    let result = exec(
        &rt,
        "SELECT u.name AS user_name, o.total AS total FROM users u JOIN orders o ON u.id = o.user_id ORDER BY o.total",
    );
    assert_eq!(
        (result.engine.as_str(), result.result.len()),
        ("runtime-join", 2)
    );
    assert_eq!(
        (
            text_at(&result, 0, "user_name"),
            int_at(&result, 0, "total")
        ),
        ("Ada", 50)
    );
    assert_eq!(
        (
            text_at(&result, 1, "user_name"),
            int_at(&result, 1, "total")
        ),
        ("Linus", 75)
    );
}

#[test]
fn select_led_outer_and_cross_join_flavors_execute() {
    let rt = rt();
    seed_select_led_join_tables(&rt);

    let left = exec(
        &rt,
        "SELECT u.name AS user_name, o.total AS total FROM users u LEFT JOIN orders o ON u.id = o.user_id ORDER BY u.name",
    );
    assert_eq!(left.result.len(), 3);
    assert_eq!(
        (
            text_at(&left, 0, "user_name"),
            text_at(&left, 1, "user_name")
        ),
        ("Ada", "Grace")
    );
    assert!(is_null_at(&left, 1, "total"));

    let right = exec(
        &rt,
        "SELECT u.name AS user_name, o.total AS total FROM users u RIGHT JOIN orders o ON u.id = o.user_id ORDER BY o.total",
    );
    assert_eq!((right.result.len(), int_at(&right, 2, "total")), (3, 999));
    assert!(is_null_at(&right, 2, "user_name"));

    let full = exec(
        &rt,
        "SELECT u.name AS user_name, o.total AS total FROM users u FULL JOIN orders o ON u.id = o.user_id",
    );
    assert_eq!(full.result.len(), 4);

    let cross = exec(
        &rt,
        "SELECT u.name AS user_name, r.name AS region_name FROM users u CROSS JOIN regions r",
    );
    assert_eq!(cross.result.len(), 6);
}

#[test]
fn select_led_multiple_table_joins_execute() {
    let rt = rt();
    seed_select_led_join_tables(&rt);
    let result = exec(
        &rt,
        "SELECT u.name AS user_name, o.total AS total, r.name AS region_name FROM users u JOIN orders o ON u.id = o.user_id JOIN regions r ON o.region_id = r.id ORDER BY o.total",
    );
    assert_eq!(
        (result.engine.as_str(), result.result.len()),
        ("runtime-join", 2)
    );
    assert_eq!(
        (
            text_at(&result, 0, "user_name"),
            int_at(&result, 0, "total"),
            text_at(&result, 0, "region_name")
        ),
        ("Ada", 50, "NA")
    );
    assert_eq!(
        (
            text_at(&result, 1, "user_name"),
            text_at(&result, 1, "region_name")
        ),
        ("Linus", "EU")
    );
}

fn seed_subquery_expression_tables(rt: &RedDBRuntime) {
    exec_all(
        rt,
        &[
            "CREATE TABLE t (id INT, name TEXT)",
            "CREATE TABLE other (id INT, name TEXT, value INT)",
            "INSERT INTO t (id, name) VALUES (1, 'one'), (2, 'two'), (3, 'three')",
            "INSERT INTO other (id, name, value) VALUES (1, 'x', 10), (2, 'y', 20), (3, 'x', 30)",
        ],
    );
}

#[test]
fn subquery_expr_in_predicate_executes_uncorrelated_select() {
    let rt = rt();
    seed_subquery_expression_tables(&rt);
    let result = exec(
        &rt,
        "SELECT id, name FROM t WHERE id IN (SELECT id FROM other WHERE name = 'x') ORDER BY id",
    );
    assert_eq!(result.result.len(), 2);
    assert_eq!(
        (
            int_at(&result, 0, "id"),
            text_at(&result, 0, "name"),
            int_at(&result, 1, "id")
        ),
        (1, "one", 3)
    );
}

#[test]
fn subquery_expr_scalar_comparison_executes() {
    let rt = rt();
    seed_subquery_expression_tables(&rt);
    let result = exec(
        &rt,
        "SELECT id, name FROM t WHERE id = (SELECT MAX(id) FROM other)",
    );
    assert_eq!(
        (
            result.result.len(),
            int_at(&result, 0, "id"),
            text_at(&result, 0, "name")
        ),
        (1, 3, "three")
    );
}

#[test]
fn subquery_expr_scalar_projection_executes() {
    let rt = rt();
    seed_subquery_expression_tables(&rt);
    let result = exec(
        &rt,
        "SELECT name, (SELECT COUNT(*) FROM other) AS n FROM t ORDER BY id LIMIT 1",
    );
    assert_eq!(
        (
            result.result.len(),
            text_at(&result, 0, "name"),
            int_at(&result, 0, "n")
        ),
        (1, "one", 3)
    );
}

#[test]
fn subquery_expr_scalar_multi_row_errors() {
    let rt = rt();
    seed_subquery_expression_tables(&rt);
    let err = exec_err(&rt, "SELECT id FROM t WHERE id = (SELECT id FROM other)");
    assert!(
        err.contains("scalar subquery returned more than one row"),
        "unexpected error: {err}"
    );
}

#[test]
fn subquery_expr_correlated_subquery_errors() {
    let rt = rt();
    seed_subquery_expression_tables(&rt);
    let err = exec_err(
        &rt,
        "SELECT id FROM t WHERE id = (SELECT id FROM other WHERE other.id = t.id)",
    );
    assert!(
        err.contains("NOT_YET_SUPPORTED") && err.contains("correlated subqueries"),
        "unexpected error: {err}"
    );
}

fn seed_concat_tables(rt: &RedDBRuntime) {
    exec_all(
        rt,
        &[
            "CREATE TABLE concat_t (id INT, name TEXT, other TEXT)",
            "INSERT INTO concat_t (id, name, other) VALUES (7, 'alice', 'smith')",
        ],
    );
}

#[test]
fn concat_operator_literal_column_and_mixed_values_return_plain_text() {
    let rt = rt();
    seed_concat_tables(&rt);
    for (sql, expected) in [
        ("SELECT 'a' || 'b' AS v", "ab"),
        ("SELECT name || '!' AS v FROM concat_t LIMIT 1", "alice!"),
        (
            "SELECT name || other AS v FROM concat_t LIMIT 1",
            "alicesmith",
        ),
        (
            "SELECT name || ' (' || id || ')' AS v FROM concat_t LIMIT 1",
            "alice (7)",
        ),
    ] {
        assert_eq!(text_at(&exec(&rt, sql), 0, "v"), expected);
    }
}

#[test]
fn concat_function_uses_same_plain_text_coercion_as_operator() {
    let rt = rt();
    seed_concat_tables(&rt);
    assert_eq!(
        text_at(&exec(&rt, "SELECT CONCAT('a', 'b') AS v"), 0, "v"),
        "ab"
    );
    assert_eq!(
        text_at(
            &exec(&rt, "SELECT CONCAT(name, '!') AS v FROM concat_t LIMIT 1"),
            0,
            "v"
        ),
        "alice!"
    );
}

#[test]
fn unaliased_expression_columns_use_source_text_labels() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE TABLE expr_label_t (id INT, name TEXT)",
            "INSERT INTO expr_label_t (id, name) VALUES (8, 'alice')",
        ],
    );
    for (sql, col, expected) in [
        (
            "SELECT UPPER(name) FROM expr_label_t LIMIT 1",
            "UPPER(name)",
            "ALICE",
        ),
        (
            "SELECT name || '!' FROM expr_label_t LIMIT 1",
            "name || '!'",
            "alice!",
        ),
        (
            "SELECT COALESCE(name, 'fb') FROM expr_label_t LIMIT 1",
            "COALESCE(name, 'fb')",
            "alice",
        ),
        (
            "SELECT UPPER(name) AS upn FROM expr_label_t LIMIT 1",
            "upn",
            "ALICE",
        ),
    ] {
        let res = exec(&rt, sql);
        assert_eq!(res.result.columns, vec![col]);
        assert_eq!(text_at(&res, 0, col), expected);
    }
    let mul = exec(&rt, "SELECT id * 2 FROM expr_label_t LIMIT 1");
    assert_eq!(mul.result.columns, vec!["id * 2"]);
    assert_eq!(int_at(&mul, 0, "id * 2"), 16);
}

#[test]
fn current_time_bare_builtins_are_single_row_scalars_and_work_in_expressions() {
    let rt = rt();
    let current_timestamp = exec(&rt, "SELECT CURRENT_TIMESTAMP AS ts");
    let now = exec(&rt, "SELECT NOW() AS ts");
    assert_eq!((current_timestamp.result.len(), now.result.len()), (1, 1));
    let (ts, now_ts) = (
        timestamp_ms_at(&current_timestamp, 0, "ts"),
        timestamp_ms_at(&now, 0, "ts"),
    );
    assert!(
        (ts - now_ts).abs() <= 1_000,
        "CURRENT_TIMESTAMP {ts} vs NOW() {now_ts}"
    );

    let current_date = exec(&rt, "SELECT CURRENT_DATE AS d");
    assert_eq!(current_date.result.len(), 1);
    let date = display_at(&current_date, 0, "d");
    assert_eq!(
        (date.len(), date.as_bytes()[4], date.as_bytes()[7]),
        (10, b'-', b'-')
    );

    let current_time = exec(&rt, "SELECT CURRENT_TIME AS t");
    assert_eq!(current_time.result.len(), 1);
    let time = display_at(&current_time, 0, "t");
    assert_eq!(
        (time.len(), time.as_bytes()[2], time.as_bytes()[5]),
        (8, b':', b':')
    );

    exec_all(
        &rt,
        &[
            "CREATE TABLE time_t (recorded_at TIMESTAMP_MS, name TEXT)",
            "INSERT INTO time_t (recorded_at, name) VALUES (32503680000000, 'future')",
        ],
    );
    let projected = exec(
        &rt,
        "SELECT recorded_at >= CURRENT_TIMESTAMP - 86400000 AS keep_row FROM time_t",
    );
    assert_eq!(projected.result.len(), 1);
    assert!(bool_at(&projected, 0, "keep_row"));
    let filtered = exec(
        &rt,
        "SELECT name FROM time_t WHERE recorded_at >= CURRENT_TIMESTAMP - 86400000",
    );
    assert_eq!(
        (filtered.result.len(), text_at(&filtered, 0, "name")),
        (1, "future")
    );
}

#[test]
fn describe_table_returns_declared_columns_and_index_flags() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE TABLE describe_users (id INT PRIMARY KEY, email TEXT NOT NULL, name TEXT DEFAULT = 'unknown', age INT)",
            "CREATE INDEX idx_describe_users_email ON describe_users (email) USING HASH",
        ],
    );
    let described = exec(&rt, "DESCRIBE describe_users");
    assert_eq!(
        described.result.columns,
        vec!["name", "type", "nullable", "default", "indexed"]
    );
    assert_eq!(described.result.len(), 4);
    assert_eq!(
        sorted_text_column(&described, "name"),
        vec!["age", "email", "id", "name"]
    );

    let row_named = |name: &str| {
        (0..described.result.len())
            .find(|&r| text_at(&described, r, "name") == name)
            .unwrap_or_else(|| panic!("missing DESCRIBE row for {name}"))
    };
    let id = row_named("id");
    assert_eq!(
        (
            text_at(&described, id, "type"),
            bool_at(&described, id, "nullable")
        ),
        ("INT", false)
    );
    let email = row_named("email");
    assert_eq!(
        (
            text_at(&described, email, "type"),
            bool_at(&described, email, "nullable"),
            bool_at(&described, email, "indexed")
        ),
        ("TEXT", false, true)
    );
    let name = row_named("name");
    assert_eq!(
        (
            bool_at(&described, name, "nullable"),
            text_at(&described, name, "default")
        ),
        (true, "unknown")
    );
    let age = row_named("age");
    assert_eq!(
        (
            bool_at(&described, age, "nullable"),
            is_null_at(&described, age, "default"),
            bool_at(&described, age, "indexed")
        ),
        (true, true, false)
    );
}

#[test]
fn describe_unknown_collection_reports_clear_error() {
    assert!(exec_err(&rt(), "DESCRIBE missing_collection").contains("COLLECTION_NOT_FOUND"));
}

#[test]
fn show_create_table_round_trips_declared_schema_and_indexes() {
    let original = rt();
    exec_all(
        &original,
        &[
            "CREATE TABLE show_create_users (id INT PRIMARY KEY, email TEXT NOT NULL UNIQUE, name TEXT DEFAULT = 'unknown', active BOOLEAN DEFAULT = true, score FLOAT DEFAULT = 1.5)",
            "CREATE INDEX idx_show_create_users_email ON show_create_users (email) USING HASH",
        ],
    );
    let shown = exec(&original, "SHOW CREATE TABLE show_create_users");
    assert_eq!(
        (shown.result.columns.as_slice(), shown.result.len()),
        (&["ddl".to_string()][..], 1)
    );
    let ddl = text_at(&shown, 0, "ddl");
    assert!(ddl.contains("CREATE TABLE show_create_users"), "{ddl}");
    assert!(
        ddl.contains(
            "CREATE INDEX idx_show_create_users_email ON show_create_users (email) USING HASH"
        ),
        "{ddl}"
    );

    let fresh = rt();
    for stmt in ddl.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        exec(&fresh, stmt);
    }
    assert_eq!(
        describe_signature(&exec(&fresh, "DESCRIBE show_create_users")),
        describe_signature(&exec(&original, "DESCRIBE show_create_users"))
    );
}

#[test]
fn show_create_unknown_collection_reports_clear_error() {
    assert!(
        exec_err(&rt(), "SHOW CREATE TABLE missing_collection").contains("COLLECTION_NOT_FOUND")
    );
}

#[test]
fn config_reference_compares_stored_value_without_reparsing_sql() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE TABLE tokens (id INT, token TEXT)",
            "INSERT INTO tokens (id, token) VALUES (1, 'normal_id'), (2, 'other_id')",
            "SET CONFIG my.attack = '1=1 OR 1=1'",
        ],
    );
    assert_eq!(
        exec(&rt, "SELECT id FROM tokens WHERE token = $config.my.attack")
            .result
            .len(),
        0
    );
    exec(&rt, "SET CONFIG my.attack = 'normal_id'");
    let matched = exec(&rt, "SELECT id FROM tokens WHERE token = $config.my.attack");
    assert_eq!((matched.result.len(), int_at(&matched, 0, "id")), (1, 1));
}

#[test]
fn secret_reference_masks_projection_and_updates_vault_value() {
    let dir = tempfile::Builder::new()
        .prefix("reddb-test-runtime-secret-")
        .tempdir()
        .expect("temp dir");
    let options = RedDBOptions::persistent(dir.path().join("runtime-secret-test.rdb"))
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless profile");
    let rt = RedDBRuntime::with_options(options).expect("runtime boots");
    let pager = rt.db().store().pager().expect("pager").clone();
    let auth_store = Arc::new(
        AuthStore::with_vault_certificate(AuthConfig::default(), pager, TEST_CERTIFICATE)
            .expect("vault opens"),
    );
    rt.set_auth_store(Arc::clone(&auth_store));
    exec_all(
        &rt,
        &[
            "CREATE TABLE tokens (id INT, token TEXT)",
            "INSERT INTO tokens (id, token) VALUES (1, 'normal_id'), (2, 'other_id')",
            "SET SECRET my.attack = '1=1 OR 1=1'",
        ],
    );
    let projected = exec(
        &rt,
        "SELECT $secret.my.attack AS secret_value FROM tokens LIMIT 1",
    );
    assert!(matches!(
        projected.result.records[0].get("secret_value"),
        Some(Value::Secret(_))
    ));
    assert_eq!(display_at(&projected, 0, "secret_value"), "***");
    assert_eq!(
        text_at(&exec(&rt, "VAULT REVEAL red.vault.my.attack"), 0, "value"),
        "1=1 OR 1=1"
    );
    assert!(auth_store.vault_kv_get("my.attack").is_none());
    assert_eq!(
        exec(&rt, "SELECT id FROM tokens WHERE token = $secret.my.attack")
            .result
            .len(),
        0
    );

    exec(&rt, "SET SECRET my.attack = 'normal_id'");
    assert_eq!(
        text_at(&exec(&rt, "VAULT REVEAL red.vault.my.attack"), 0, "value"),
        "normal_id"
    );
    let matched = exec(
        &rt,
        "SELECT id FROM tokens WHERE token = $secrets.default.my.attack",
    );
    assert_eq!((matched.result.len(), int_at(&matched, 0, "id")), (1, 1));
}

#[test]
fn event_routes_to_outbox_dlq_when_target_queue_full() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE user_events MAX_SIZE 1",
            "CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO user_events",
            "INSERT INTO users (id, name) VALUES (1, 'Alice')",
            "INSERT INTO users (id, name) VALUES (2, 'Bob')",
        ],
    );
    let dlq_len = uint_at(&exec(&rt, "QUEUE LEN user_events_outbox_dlq"), 0, "len");
    assert!(
        dlq_len >= 1,
        "overflow event should be in DLQ, got {dlq_len}"
    );
}

#[test]
fn target_queue_stays_at_max_size_on_overflow() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE orders_events MAX_SIZE 1",
            "CREATE TABLE orders (id INT) WITH EVENTS TO orders_events",
            "INSERT INTO orders (id) VALUES (1)",
            "INSERT INTO orders (id) VALUES (2)",
            "INSERT INTO orders (id) VALUES (3)",
        ],
    );
    assert_eq!(uint_at(&exec(&rt, "QUEUE LEN orders_events"), 0, "len"), 1);
    assert_eq!(
        uint_at(&exec(&rt, "QUEUE LEN orders_events_outbox_dlq"), 0, "len"),
        2
    );
}

#[test]
fn dlq_is_auto_created_on_first_overflow() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE logs_events MAX_SIZE 1",
            "CREATE TABLE logs (msg TEXT) WITH EVENTS TO logs_events",
            "INSERT INTO logs (msg) VALUES ('first')",
            "INSERT INTO logs (msg) VALUES ('second')",
        ],
    );
    assert_eq!(
        uint_at(&exec(&rt, "QUEUE LEN logs_events_outbox_dlq"), 0, "len"),
        1
    );
}

#[test]
fn select_star_returns_graph_entities_inserted_into_collection() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')",
            "INSERT INTO tales NODE (label, name) VALUES ('prince', 'Prince Charming')",
            "INSERT INTO tales EDGE (label, from, to) VALUES ('rescues', 'prince', 'cinderella')",
        ],
    );
    let all = exec(&rt, "SELECT * FROM tales");
    assert_eq!(all.result.len(), 3);
    assert_eq!(
        sorted_text_column(&all, "red_entity_type"),
        vec!["graph_edge", "graph_node", "graph_node"]
    );

    let edge = all
        .result
        .records
        .iter()
        .find(|r| matches!(r.get("red_entity_type"), Some(Value::Text(t)) if t.as_ref() == "graph_edge"))
        .expect("edge row");
    assert_eq!(edge.get("label"), Some(&Value::text("rescues")));
    assert!(edge.get("from_rid").is_some() && edge.get("to_rid").is_some());
    assert!(edge.get("from").is_none() && edge.get("to").is_none());

    let filtered = exec(
        &rt,
        "SELECT label, name FROM tales WHERE label = 'cinderella'",
    );
    assert_eq!(
        (
            filtered.result.len(),
            text_at(&filtered, 0, "label"),
            text_at(&filtered, 0, "name")
        ),
        (1, "cinderella", "Cinderella")
    );
}

#[test]
fn create_graph_declares_collection_before_node_insert() {
    let rt = rt();
    exec(&rt, "CREATE GRAPH g");
    assert_eq!(
        collection_model(&rt, "g"),
        Some(reddb_server::CollectionModel::Graph)
    );
    exec(
        &rt,
        "INSERT INTO g NODE (label, name) VALUES ('hero', 'Ada')",
    );
    let rows = exec(&rt, "SELECT label, name FROM g");
    assert_eq!((rows.result.len(), text_at(&rows, 0, "label")), (1, "hero"));
}

#[test]
fn create_vector_declares_dimension_and_metric() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE VECTOR embeddings DIM 4",
            "CREATE VECTOR vec_rerank DIM 8 METRIC cosine",
        ],
    );
    let snapshot = rt.db().catalog_model_snapshot();
    let embeddings = snapshot
        .collections
        .iter()
        .find(|c| c.name == "embeddings")
        .expect("embeddings");
    assert_eq!(embeddings.model, reddb_server::CollectionModel::Vector);
    assert_eq!(embeddings.vector_dimension, Some(4));
    assert_eq!(
        embeddings.vector_metric,
        Some(reddb_server::storage::engine::distance::DistanceMetric::Cosine)
    );

    let rows = exec(
        &rt,
        "SHOW COLLECTIONS WHERE name IN ('embeddings', 'vec_rerank') ORDER BY name",
    );
    assert_eq!(rows.result.len(), 2);
    assert_eq!(
        (
            text_at(&rows, 0, "name"),
            uint_at(&rows, 0, "dimension"),
            text_at(&rows, 0, "metric")
        ),
        ("embeddings", 4, "cosine")
    );
    assert_eq!(
        (
            text_at(&rows, 1, "name"),
            uint_at(&rows, 1, "dimension"),
            text_at(&rows, 1, "metric")
        ),
        ("vec_rerank", 8, "cosine")
    );
}

#[test]
fn show_collections_reports_declared_models_for_probabilistic_collections() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE TABLE t_users (id INT)",
            "CREATE GRAPH g_graph",
            "CREATE VECTOR v_embed DIM 2",
            "CREATE QUEUE q_jobs",
            "CREATE KV kv_cache",
            "CREATE TIMESERIES ts_metrics RETENTION 7 d",
            "CREATE HLL h_visitors",
            "CREATE SKETCH s_freqs",
            "CREATE FILTER f_seen",
        ],
    );
    let rows = exec(
        &rt,
        "SHOW COLLECTIONS WHERE name IN ('f_seen', 'g_graph', 'h_visitors', 'kv_cache', 'q_jobs', 's_freqs', 't_users', 'ts_metrics', 'v_embed')",
    );
    assert_eq!(rows.result.len(), 9);
    for (name, model) in [
        ("f_seen", "filter"),
        ("g_graph", "graph"),
        ("h_visitors", "hll"),
        ("kv_cache", "kv"),
        ("q_jobs", "queue"),
        ("s_freqs", "sketch"),
        ("t_users", "table"),
        ("ts_metrics", "time_series"),
        ("v_embed", "vector"),
    ] {
        let row = rows
            .result
            .records
            .iter()
            .find(|r| matches!(r.get("name"), Some(Value::Text(v)) if &**v == name))
            .unwrap_or_else(|| panic!("missing row for {name}"));
        assert_eq!(
            row.get("model"),
            Some(&Value::text(model)),
            "unexpected model for {name}"
        );
    }
}

#[test]
fn probabilistic_sql_read_forms_match_command_results() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE HLL h_visitors",
            "HLL ADD h_visitors 'alice' 'bob' 'carol'",
        ],
    );
    let hll_cmd = exec(&rt, "HLL COUNT h_visitors");
    let hll_sql = exec(&rt, "SELECT CARDINALITY FROM h_visitors");
    assert_eq!(
        (hll_sql.result.len(), uint_at(&hll_sql, 0, "cardinality")),
        (1, uint_at(&hll_cmd, 0, "count"))
    );

    exec_all(
        &rt,
        &[
            "CREATE SKETCH s_freqs",
            "SKETCH ADD s_freqs 'red' 3",
            "SKETCH ADD s_freqs 'blue' 1",
        ],
    );
    let sketch_cmd = exec(&rt, "SKETCH COUNT s_freqs 'red'");
    let sketch_sql = exec(
        &rt,
        "SELECT FREQ('red') AS red_count, FREQ('blue') FROM s_freqs",
    );
    assert_eq!(
        (
            sketch_sql.result.len(),
            uint_at(&sketch_sql, 0, "red_count"),
            uint_at(&sketch_sql, 0, "freq_2")
        ),
        (1, uint_at(&sketch_cmd, 0, "estimate"), 1)
    );

    exec_all(&rt, &["CREATE FILTER f_seen", "FILTER ADD f_seen 'alice'"]);
    let filter_cmd = exec(&rt, "FILTER CHECK f_seen 'alice'");
    let filter_sql = exec(
        &rt,
        "SELECT CONTAINS('alice') AS hit FROM f_seen WHERE hit = true",
    );
    assert_eq!(
        (filter_sql.result.len(), bool_at(&filter_sql, 0, "hit")),
        (1, bool_at(&filter_cmd, 0, "exists"))
    );
    assert_eq!(
        exec(
            &rt,
            "SELECT CONTAINS('missing') AS hit FROM f_seen WHERE hit = true"
        )
        .result
        .len(),
        0
    );
}

#[test]
fn probabilistic_sql_read_forms_reject_wrong_collection_kind() {
    let rt = rt();
    exec(&rt, "CREATE SKETCH s_freqs");
    let msg = exec_err(&rt, "SELECT CARDINALITY FROM s_freqs");
    assert!(
        msg.contains("only supported for hll collections") && msg.contains("'s_freqs' is sketch"),
        "{msg}"
    );
}

#[test]
fn native_vector_collection_validates_inserts_and_searches_by_metric() {
    let rt = rt();
    exec(&rt, "CREATE VECTOR v DIM 2 METRIC cosine");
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
        exec(
            &rt,
            &format!("INSERT INTO v VECTOR (embedding, content) VALUES ([{x}, {y}], '{name}')"),
        );
    }
    let wrong_dim = exec_err(
        &rt,
        "INSERT INTO v VECTOR (embedding, content) VALUES ([1.0, 2.0, 3.0], 'bad')",
    );
    assert!(
        wrong_dim.contains("expected 2") && wrong_dim.contains("got 3"),
        "{wrong_dim}"
    );

    let cosine = exec(&rt, "VECTOR SEARCH v SIMILAR TO [1.0, 0.0] LIMIT 3");
    assert_eq!(text_column(&cosine, "content"), vec!["a", "h", "b"]);
    let query = [1.0_f32, 0.0];
    for (row, vector) in [[1.0_f32, 0.0], [2.0, 0.0], [0.9, 0.1]].iter().enumerate() {
        let expected = 1.0
            - reddb_server::storage::engine::distance::distance(
                &query,
                vector,
                reddb_server::storage::engine::distance::DistanceMetric::Cosine,
            ) as f64;
        let actual = match cosine.result.records[row].get("score") {
            Some(Value::Float(v)) => *v,
            other => panic!("expected cosine score, got {other:?}"),
        };
        assert_eq!(actual.to_bits(), expected.to_bits());
    }
    assert_eq!(
        text_column(
            &exec(
                &rt,
                "VECTOR SEARCH v SIMILAR TO [0.0, 0.0] METRIC l2 LIMIT 3"
            ),
            "content"
        ),
        vec!["g", "f", "j"]
    );
    assert_eq!(
        text_column(
            &exec(
                &rt,
                "VECTOR SEARCH v SIMILAR TO [1.0, 0.0] METRIC inner_product LIMIT 3"
            ),
            "content"
        ),
        vec!["h", "a", "b"]
    );
    let threshold = exec(
        &rt,
        "VECTOR SEARCH v SIMILAR TO [0.0, 0.0] METRIC l2 THRESHOLD 0.1 LIMIT 10",
    );
    assert_eq!(
        (threshold.result.len(), text_at(&threshold, 0, "content")),
        (1, "g")
    );
}

#[test]
fn vector_turbo_collection_searches_with_inner_product_and_cosine() {
    let rt = rt();
    exec(
        &rt,
        "CREATE COLLECTION turbo_ip KIND vector.turbo DIM 2 METRIC IP",
    );
    for (name, x, y) in [
        ("wide", 3.0, 3.0),
        ("unit", 1.0, 0.0),
        ("orthogonal", 0.0, 1.0),
    ] {
        exec(
            &rt,
            &format!(
                "INSERT INTO turbo_ip VECTOR (embedding, content) VALUES ([{x}, {y}], '{name}')"
            ),
        );
    }
    let ip = exec(&rt, "VECTOR SEARCH turbo_ip SIMILAR TO [1.0, 0.0] LIMIT 3");
    assert_eq!(
        (text_at(&ip, 0, "content"), text_at(&ip, 1, "content")),
        ("wide", "unit")
    );
    let cosine = exec(
        &rt,
        "VECTOR SEARCH turbo_ip SIMILAR TO [1.0, 0.0] METRIC cosine LIMIT 3",
    );
    assert_eq!(
        (
            text_at(&cosine, 0, "content"),
            text_at(&cosine, 1, "content")
        ),
        ("unit", "wide")
    );
    let catalog = exec(&rt, "SHOW COLLECTIONS WHERE name = 'turbo_ip'");
    assert_eq!(
        (
            uint_at(&catalog, 0, "dimension"),
            text_at(&catalog, 0, "metric")
        ),
        (2, "inner_product")
    );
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
        exec_all(
            &rt,
            &[
                "CREATE COLLECTION turbo_reopen KIND vector.turbo DIM 2 METRIC cosine",
                "INSERT INTO turbo_reopen VECTOR (embedding, content) VALUES ([1.0, 0.0], 'persisted')",
            ],
        );
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime reopens");
    assert_eq!(
        text_at(
            &exec(
                &rt,
                "VECTOR SEARCH turbo_reopen SIMILAR TO [1.0, 0.0] LIMIT 1"
            ),
            0,
            "content"
        ),
        "persisted"
    );
    assert!(!path.with_extension("tv").exists());
}

#[test]
fn vector_turbo_search_matches_scalar_oracle_top_k() {
    use reddb_server::runtime::vector_turbo_kind::TURBO_CODEC_SEED;
    use reddb_server::storage::engine::distance::DistanceMetric;
    use reddb_server::storage::engine::turboquant::index::TurboQuantIndex;
    use reddb_server::storage::EntityId;

    let rt = rt();
    exec(
        &rt,
        "CREATE COLLECTION turbo_oracle KIND vector.turbo DIM 8 METRIC cosine",
    );
    let dataset: Vec<Vec<f32>> = (0..32u32)
        .map(|i| {
            let mut v = vec![((i / 8) as f32) * 0.05; 8];
            v[(i as usize) % 8] = 1.0 + (i as f32) * 0.001;
            v
        })
        .collect();
    for (i, vector) in dataset.iter().enumerate() {
        let lit = vector
            .iter()
            .map(|v| format!("{v}"))
            .collect::<Vec<_>>()
            .join(", ");
        exec(
            &rt,
            &format!(
                "INSERT INTO turbo_oracle VECTOR (embedding, content) VALUES ([{lit}], 'v{i}')"
            ),
        );
    }
    let query_vec = [0.0_f32, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0];
    let query_lit = query_vec
        .iter()
        .map(|v| format!("{v}"))
        .collect::<Vec<_>>()
        .join(", ");
    let runtime_result = exec(
        &rt,
        &format!("VECTOR SEARCH turbo_oracle SIMILAR TO [{query_lit}] LIMIT 4"),
    );
    assert_eq!(runtime_result.result.len(), 4);

    let mut reference = TurboQuantIndex::new(8, TURBO_CODEC_SEED);
    for (i, vector) in dataset.iter().enumerate() {
        reference.insert(EntityId::new((i + 1) as u64), vector.clone());
    }
    let expected_ranks: Vec<String> = reference
        .search(&query_vec, 4, DistanceMetric::Cosine)
        .iter()
        .map(|hit| format!("v{}", hit.entity_id.raw() - 1))
        .collect();
    assert_eq!(text_column(&runtime_result, "content"), expected_ranks);
}

#[test]
fn create_document_creates_a_usable_document_collection() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE DOCUMENT docs",
            "INSERT INTO docs DOCUMENT VALUES ({\"title\":\"one\"})",
        ],
    );
    assert_eq!(exec(&rt, "SELECT * FROM docs").result.len(), 1);
}

#[test]
fn create_collection_kind_graph_matches_create_graph() {
    let rt = rt();
    exec(&rt, "CREATE COLLECTION cg KIND graph");
    assert_eq!(
        collection_model(&rt, "cg"),
        Some(reddb_server::CollectionModel::Graph)
    );
    exec(
        &rt,
        "INSERT INTO cg NODE (label, name) VALUES ('hero', 'Ada')",
    );
    let rows = exec(&rt, "SELECT label, name FROM cg");
    assert_eq!((rows.result.len(), text_at(&rows, 0, "name")), (1, "Ada"));
}

#[test]
fn create_collection_unknown_kind_is_executor_not_yet_supported() {
    let msg = exec_err(&rt(), "CREATE COLLECTION c KIND mystery");
    assert!(
        msg.contains("NOT_YET_SUPPORTED") && msg.contains("mystery"),
        "{msg}"
    );
}

#[test]
fn create_hll_precision_is_reflected_in_hll_info() {
    let rt = rt();
    exec(&rt, "CREATE HLL h PRECISION 14");
    assert_eq!(uint_at(&exec(&rt, "HLL INFO h"), 0, "precision"), 14);
}

#[test]
fn aggregate_over_graph_collection_still_works() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('a', 'A')",
            "INSERT INTO tales NODE (label, name) VALUES ('b', 'B')",
        ],
    );
    assert!(uint_at(&exec(&rt, "SELECT COUNT(*) AS n FROM tales"), 0, "n") >= 1);
}

#[test]
fn aggregate_keyword_columns_parse_and_execute_as_columns() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE TABLE tw (word TEXT, count INTEGER, tale TEXT)",
            "INSERT INTO tw (word, count, tale) VALUES ('wolf', 5, 'lrc')",
        ],
    );
    assert_eq!(int_at(&exec(&rt, "SELECT count FROM tw"), 0, "count"), 5);
    let agg = exec(&rt, "SELECT word, SUM(count) FROM tw GROUP BY word");
    assert_eq!(
        (
            text_at(&agg, 0, "word"),
            number_at_any(&agg, 0, &["SUM(count)", "sum(count)"])
        ),
        ("wolf", 5.0)
    );
    assert_eq!(
        int_at(&exec(&rt, "SELECT COUNT(*) AS n FROM tw"), 0, "n"),
        1
    );
}

#[test]
fn aggregate_function_keywords_can_all_be_user_column_names() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE TABLE metrics (word TEXT, sum INTEGER, avg INTEGER, min INTEGER, max INTEGER)",
            "INSERT INTO metrics (word, sum, avg, min, max) VALUES ('wolf', 2, 4, 9, 10), ('wolf', 3, 8, 5, 12)",
        ],
    );
    let proj = exec(&rt, "SELECT sum, avg, min, max FROM metrics");
    assert_eq!(
        (
            int_at(&proj, 0, "sum"),
            int_at(&proj, 0, "avg"),
            int_at(&proj, 0, "min"),
            int_at(&proj, 0, "max")
        ),
        (2, 4, 9, 10)
    );
    let agg = exec(
        &rt,
        "SELECT word, SUM(sum), AVG(avg), MIN(min), MAX(max) FROM metrics GROUP BY word",
    );
    assert_eq!(text_at(&agg, 0, "word"), "wolf");
    assert_eq!(number_at_any(&agg, 0, &["SUM(sum)", "sum(sum)"]), 5.0);
    assert_eq!(number_at_any(&agg, 0, &["AVG(avg)", "avg(avg)"]), 6.0);
    assert_eq!(number_at_any(&agg, 0, &["MIN(min)", "min(min)"]), 5.0);
    assert_eq!(number_at_any(&agg, 0, &["MAX(max)", "max(max)"]), 12.0);
}

#[test]
fn graph_traverse_resolves_label_to_node_id() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')",
    );
    let by_label = exec(&rt, "GRAPH TRAVERSE 'cinderella'");
    assert!(!by_label.result.records.is_empty());
    assert_eq!(text_at(&by_label, 0, "label"), "cinderella");
    let node_id = text_at(&by_label, 0, "node_id").to_string();
    let by_id = exec(&rt, &format!("GRAPH TRAVERSE '{node_id}'"));
    assert_eq!(
        (text_at(&by_id, 0, "node_id"), text_at(&by_id, 0, "label")),
        (node_id.as_str(), "cinderella")
    );
}

#[test]
fn graph_neighborhood_resolves_label_to_node_id() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')",
    );
    let res = exec(&rt, "GRAPH NEIGHBORHOOD 'cinderella'");
    assert!(!res.result.records.is_empty());
    let node_id = text_at(&res, 0, "node_id").to_string();
    let by_id = exec(&rt, &format!("GRAPH NEIGHBORHOOD '{node_id}'"));
    assert_eq!(
        (text_at(&by_id, 0, "node_id"), text_at(&by_id, 0, "label")),
        (node_id.as_str(), "cinderella")
    );
}

#[test]
fn graph_neighborhood_edges_in_filters_edge_labels() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')",
            "INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')",
            "INSERT INTO tales NODE (label, name) VALUES ('carol', 'Carol')",
            "INSERT INTO tales EDGE (label, from, to) VALUES ('EATS', 'alice', 'bob')",
            "INSERT INTO tales EDGE (label, from, to) VALUES ('KILLS', 'alice', 'carol')",
        ],
    );
    let labels = text_column(
        &exec(&rt, "GRAPH NEIGHBORHOOD 'alice' EDGES IN ('EATS') DEPTH 1"),
        "label",
    );
    assert!(
        labels.iter().any(|l| l == "alice") && labels.iter().any(|l| l == "bob"),
        "{labels:?}"
    );
    assert!(
        !labels.iter().any(|l| l == "carol"),
        "KILLS edge must be filtered out: {labels:?}"
    );
}

#[test]
fn graph_traverse_ambiguous_label_errors() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('hero', 'A')",
            "INSERT INTO tales NODE (label, name) VALUES ('hero', 'B')",
        ],
    );
    assert!(exec_err(&rt, "GRAPH TRAVERSE 'hero'").contains("ambiguous"));
}

#[test]
fn graph_neighborhood_ambiguous_label_errors() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('hero', 'A')",
            "INSERT INTO tales NODE (label, name) VALUES ('hero', 'B')",
        ],
    );
    assert!(exec_err(&rt, "GRAPH NEIGHBORHOOD 'hero'").contains("ambiguous"));
}

#[test]
fn graph_traverse_unknown_reference_errors() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')",
    );
    rt.execute_query("GRAPH TRAVERSE 'does_not_exist'")
        .expect_err("unknown reference must error");
}

#[test]
fn graph_shortest_path_resolves_labels_for_both_endpoints() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')",
            "INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')",
        ],
    );
    let res = exec(&rt, "GRAPH SHORTEST_PATH 'alice' TO 'bob'");
    assert_eq!(res.result.len(), 1);
    let source_id = text_at(&res, 0, "source").to_string();
    let target_id = text_at(&res, 0, "target").to_string();
    assert!(source_id != "alice" && source_id.parse::<u64>().is_ok());
    let by_id = exec(
        &rt,
        &format!("GRAPH SHORTEST_PATH '{source_id}' TO '{target_id}'"),
    );
    assert_eq!(
        (text_at(&by_id, 0, "source"), text_at(&by_id, 0, "target")),
        (source_id.as_str(), target_id.as_str())
    );
}

#[test]
fn directed_path_keeps_visible_native_edge_identity_after_a_policy_change() {
    let rt = rt();
    exec(&rt, "CREATE GRAPH tales");
    let source = insert_graph_node(&rt, "LIS", "Lisbon");
    let target = insert_graph_node(&rt, "CIA", "Rome");
    let ids: Vec<u64> = [(90, true), (10, false)]
        .into_iter()
        .map(|(w, v)| {
            uint_at(
                &exec(
                    &rt,
                    &format!("INSERT INTO tales EDGE (label, from, to, weight, visible) VALUES ('flight',{source},{target},{w},{v}) RETURNING *"),
                ),
                0,
                "rid",
            )
        })
        .collect();
    let sql = r#"SELECT * FROM directed_path_edges(tales, 'dijkstra', '["LIS"]', '["CIA"]') ORDER BY step"#;
    assert_eq!(uint_at(&exec(&rt, sql), 0, "edge_rid"), ids[1]);
    exec_all(
        &rt,
        &[
            "CREATE POLICY all_nodes ON NODES OF tales USING (true)",
            "CREATE POLICY visible_edges ON EDGES OF tales USING (properties.visible=true)",
            "ALTER TABLE tales ENABLE ROW LEVEL SECURITY",
        ],
    );
    assert_eq!(uint_at(&exec(&rt, sql), 0, "edge_rid"), ids[0]);
}

#[test]
fn graph_shortest_path_no_path_is_explicit() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')",
            "INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')",
        ],
    );
    let res = exec(&rt, "GRAPH SHORTEST_PATH 'alice' TO 'bob'");
    assert_eq!(res.result.len(), 1);
    assert!(!bool_at(&res, 0, "path_found"));
    assert!(is_null_at(&res, 0, "hop_count") && is_null_at(&res, 0, "total_weight"));
}

#[test]
fn grimms_showcase_graph_commands_resolve_labels() {
    let rt = rt();
    let hansel = insert_graph_node(&rt, "hansel", "Hansel");
    let gretel = insert_graph_node(&rt, "gretel", "Gretel");
    exec(&rt, &format!("INSERT INTO tales EDGE (label, from, to, evidence) VALUES ('HAS_TRAIT', {hansel}, {gretel}, 'siblings in the forest')"));
    assert_eq!(
        uint_at(
            &exec(
                &rt,
                "GRAPH SHORTEST_PATH 'hansel' TO 'gretel' ALGORITHM dijkstra"
            ),
            0,
            "hop_count"
        ),
        1
    );
    assert_eq!(
        text_at(&exec(&rt, "GRAPH PROPERTIES 'hansel'"), 0, "name"),
        "Hansel"
    );
    assert_eq!(exec(&rt, "GRAPH CENTRALITY LIMIT 2").result.len(), 2);
}

#[test]
fn edge_insert_resolves_labels_in_from_to() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')",
            "INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')",
            "INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', 'alice', 'bob')",
        ],
    );
    let labels = text_column(&exec(&rt, "GRAPH TRAVERSE 'alice'"), "label");
    assert!(labels.iter().any(|l| l == "bob"), "got {labels:?}");
}

#[test]
fn graph_traverse_edges_in_filters_every_hop() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')",
            "INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')",
            "INSERT INTO tales NODE (label, name) VALUES ('carol', 'Carol')",
            "INSERT INTO tales NODE (label, name) VALUES ('dan', 'Dan')",
            "INSERT INTO tales NODE (label, name) VALUES ('eve', 'Eve')",
            "INSERT INTO tales EDGE (label, from, to) VALUES ('EATS', 'alice', 'bob')",
            "INSERT INTO tales EDGE (label, from, to) VALUES ('KILLS', 'alice', 'carol')",
            "INSERT INTO tales EDGE (label, from, to) VALUES ('KILLS', 'bob', 'dan')",
            "INSERT INTO tales EDGE (label, from, to) VALUES ('EATS', 'bob', 'eve')",
        ],
    );
    let labels = text_column(
        &exec(&rt, "GRAPH TRAVERSE FROM 'alice' EDGES IN ('EATS') DEPTH 2"),
        "label",
    );
    assert!(
        ["alice", "bob", "eve"]
            .iter()
            .all(|n| labels.iter().any(|l| l == n)),
        "{labels:?}"
    );
    assert!(
        !labels.iter().any(|l| l == "carol" || l == "dan"),
        "{labels:?}"
    );
}

#[test]
fn edge_insert_still_accepts_numeric_ids() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')",
            "INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')",
        ],
    );
    let aid: u64 = text_at(&exec(&rt, "GRAPH TRAVERSE 'alice'"), 0, "node_id")
        .parse()
        .expect("numeric");
    let bid: u64 = text_at(&exec(&rt, "GRAPH TRAVERSE 'bob'"), 0, "node_id")
        .parse()
        .expect("numeric");
    exec(
        &rt,
        &format!("INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', {aid}, {bid})"),
    );
}

#[test]
fn edge_insert_mixed_label_and_id() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')",
            "INSERT INTO tales NODE (label, name) VALUES ('bob', 'Bob')",
        ],
    );
    let bid: u64 = text_at(&exec(&rt, "GRAPH TRAVERSE 'bob'"), 0, "node_id")
        .parse()
        .expect("numeric");
    exec(
        &rt,
        &format!("INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', 'alice', {bid})"),
    );
}

#[test]
fn edge_insert_ambiguous_label_errors() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('hero', 'A')",
            "INSERT INTO tales NODE (label, name) VALUES ('hero', 'B')",
            "INSERT INTO tales NODE (label, name) VALUES ('villain', 'V')",
        ],
    );
    assert!(exec_err(
        &rt,
        "INSERT INTO tales EDGE (label, from, to) VALUES ('FIGHTS', 'hero', 'villain')"
    )
    .contains("ambiguous"));
}

#[test]
fn edge_insert_unknown_label_errors() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('alice', 'Alice')",
    );
    let msg = exec_err(
        &rt,
        "INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', 'alice', 'nope')",
    );
    assert!(
        msg.contains("no graph node") && msg.contains("nope"),
        "{msg}"
    );
}

#[test]
fn match_where_filters_nodes_by_label_property() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')",
            "INSERT INTO tales NODE (label, name) VALUES ('prince', 'Prince')",
        ],
    );
    let res = exec(&rt, "MATCH (n) WHERE n.label = 'cinderella' RETURN n.name");
    assert_eq!(
        (res.result.len(), text_at(&res, 0, "n.name")),
        (1, "Cinderella")
    );
}

#[test]
fn match_return_property_projects_actual_values() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('a', 'Alice')",
            "INSERT INTO tales NODE (label, name) VALUES ('b', 'Bob')",
        ],
    );
    let res = exec(&rt, "MATCH (n) RETURN n.name");
    assert_eq!(sorted_text_column(&res, "n.name"), vec!["Alice", "Bob"]);
}

#[test]
fn match_return_whole_node_surfaces_property_bag() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')",
    );
    let res = exec(&rt, "MATCH (n) WHERE n.label = 'cinderella' RETURN n");
    assert_eq!(
        (res.result.len(), text_at(&res, 0, "n.name")),
        (1, "Cinderella")
    );
}

#[test]
fn match_edge_expansion_honors_label_and_direction() {
    let rt = rt();
    let (alice, bob, clara, dave) = (
        insert_graph_node(&rt, "alice", "Alice"),
        insert_graph_node(&rt, "bob", "Bob"),
        insert_graph_node(&rt, "clara", "Clara"),
        insert_graph_node(&rt, "dave", "Dave"),
    );
    exec(&rt, &format!("INSERT INTO tales EDGE (label, from, to) VALUES ('likes', {alice}, {bob}), ('likes', {clara}, {alice}), ('hates', {alice}, {dave})"));
    assert_eq!(
        sorted_text_column(
            &exec(
                &rt,
                "MATCH (a)-[:likes]->(b) WHERE a.name = 'Alice' RETURN b.name"
            ),
            "b.name"
        ),
        vec!["Bob"]
    );
    assert_eq!(
        sorted_text_column(
            &exec(
                &rt,
                "MATCH (a)<-[:likes]-(b) WHERE a.name = 'Alice' RETURN b.name"
            ),
            "b.name"
        ),
        vec!["Clara"]
    );
    assert_eq!(
        sorted_text_column(
            &exec(
                &rt,
                "MATCH (a)-[:likes]-(b) WHERE a.name = 'Alice' RETURN b.name"
            ),
            "b.name"
        ),
        vec!["Bob", "Clara"]
    );
}

#[test]
fn match_unlabeled_edge_returns_all_direct_pairs() {
    let rt = rt();
    let (alice, bob, clara) = (
        insert_graph_node(&rt, "alice", "Alice"),
        insert_graph_node(&rt, "bob", "Bob"),
        insert_graph_node(&rt, "clara", "Clara"),
    );
    exec(&rt, &format!("INSERT INTO tales EDGE (label, from, to) VALUES ('likes', {alice}, {bob}), ('hates', {alice}, {clara})"));
    assert_eq!(
        sorted_text_column(
            &exec(
                &rt,
                "MATCH (a)-[]->(b) WHERE a.name = 'Alice' RETURN b.name"
            ),
            "b.name"
        ),
        vec!["Bob", "Clara"]
    );
}

#[test]
fn match_return_edge_alias_projects_edge_properties() {
    let rt = rt();
    let (alice, bob) = (
        insert_graph_node(&rt, "alice", "Alice"),
        insert_graph_node(&rt, "bob", "Bob"),
    );
    exec(
        &rt,
        &format!("INSERT INTO tales EDGE (label, from, to) VALUES ('likes', {alice}, {bob})"),
    );

    let props = exec(
        &rt,
        "MATCH (a)-[r:likes]->(b) RETURN r.label, r.source, r.target",
    );
    assert_eq!(props.result.len(), 1);
    assert_eq!(
        (
            text_at(&props, 0, "r.label"),
            text_at(&props, 0, "r.source"),
            text_at(&props, 0, "r.target")
        ),
        (
            "likes",
            alice.to_string().as_str(),
            bob.to_string().as_str()
        )
    );

    let whole = exec(&rt, "MATCH (a)-[r:likes]->(b) RETURN r");
    assert_eq!(whole.result.len(), 1);
    assert_eq!(
        (
            text_at(&whole, 0, "r.label"),
            text_at(&whole, 0, "r.from"),
            text_at(&whole, 0, "r.to")
        ),
        (
            "likes",
            alice.to_string().as_str(),
            bob.to_string().as_str()
        )
    );
}

#[test]
fn grimms_showcase_match_projects_trait_evidence() {
    let rt = rt();
    let (hansel, gretel) = (
        insert_graph_node(&rt, "hansel", "Hansel"),
        insert_graph_node(&rt, "gretel", "Gretel"),
    );
    exec(&rt, &format!("INSERT INTO tales EDGE (label, from, to, evidence) VALUES ('HAS_TRAIT', {hansel}, {gretel}, 'siblings in the forest')"));
    let res = exec(
        &rt,
        "MATCH (a)-[r:HAS_TRAIT]->(b) WHERE a.label = 'hansel' RETURN a.name, b.name, r.evidence",
    );
    assert_eq!(
        (
            res.result.len(),
            text_at(&res, 0, "a.name"),
            text_at(&res, 0, "b.name"),
            text_at(&res, 0, "r.evidence")
        ),
        (1, "Hansel", "Gretel", "siblings in the forest")
    );
}

#[test]
fn match_limit_caps_projected_rows_after_filtering() {
    let rt = rt();
    insert_graph_node(&rt, "hero", "Alice");
    insert_graph_node(&rt, "hero", "Bob");
    insert_graph_node(&rt, "villain", "Clara");
    let res = exec(
        &rt,
        "MATCH (n) WHERE n.label = 'hero' RETURN n.name LIMIT 1",
    );
    assert_eq!(res.result.len(), 1);
    assert!(matches!(
        res.result.records[0].get("n.name"),
        Some(Value::Text(_))
    ));
}

#[test]
fn match_limit_zero_returns_no_rows() {
    let rt = rt();
    insert_graph_node(&rt, "hero", "Alice");
    insert_graph_node(&rt, "hero", "Bob");
    assert_eq!(exec(&rt, "MATCH (n) RETURN n.name LIMIT 0").result.len(), 0);
}

#[test]
fn match_limit_caps_edge_expansion_rows() {
    let rt = rt();
    let (alice, bob, clara) = (
        insert_graph_node(&rt, "alice", "Alice"),
        insert_graph_node(&rt, "bob", "Bob"),
        insert_graph_node(&rt, "clara", "Clara"),
    );
    exec(&rt, &format!("INSERT INTO tales EDGE (label, from, to) VALUES ('likes', {alice}, {bob}), ('likes', {alice}, {clara})"));
    assert_eq!(
        exec(
            &rt,
            "MATCH (a)-[:likes]->(b) WHERE a.name = 'Alice' RETURN a.name, b.name LIMIT 1"
        )
        .result
        .len(),
        1
    );
}

#[test]
fn insert_node_returning_star_exposes_entity_id() {
    let rt = rt();
    let res = exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella') RETURNING *",
    );
    assert_eq!((res.affected_rows, res.result.len()), (1, 1));
    assert!(uint_at(&res, 0, "rid") > 0);
    assert_eq!(
        (text_at(&res, 0, "label"), text_at(&res, 0, "name")),
        ("cinderella", "Cinderella")
    );
}

#[test]
fn insert_returning_star_exposes_entity_id_for_non_graph_entities() {
    let rt = rt();
    for sql in [
        "INSERT INTO users (name) VALUES ('Alice') RETURNING *",
        "INSERT INTO docs DOCUMENT VALUES ({\"title\":\"one\"}) RETURNING *",
        "INSERT INTO settings KV (key, value) VALUES ('max_retries', 5) RETURNING *",
        "INSERT INTO embeddings VECTOR (dense, content) VALUES ([1.0, 0.0], 'axis') RETURNING *",
    ] {
        let res = exec(&rt, sql);
        assert_eq!((res.affected_rows, res.result.len()), (1, 1), "{sql}");
        assert!(uint_at(&res, 0, "rid") > 0, "{sql} must expose rid");
    }
}

fn seed_profiles_doc(rt: &RedDBRuntime, with_ada: bool) {
    exec_all(
        rt,
        &[
            "CREATE DOCUMENT profiles",
            "CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH",
        ],
    );
    if with_ada {
        exec(rt, "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\",\"name\":\"Ada\"})");
    }
}

fn seed_people_graph(rt: &RedDBRuntime, with_ada: bool) {
    exec_all(
        rt,
        &[
            "CREATE GRAPH people",
            "CREATE UNIQUE INDEX people_email ON people (email) USING HASH",
        ],
    );
    if with_ada {
        exec(rt, "INSERT INTO people NODE (label, email, name) VALUES ('person', 'ada@example.com', 'Ada')");
    }
}

fn seed_network_edge(rt: &RedDBRuntime) {
    exec_all(
        rt,
        &[
            "CREATE GRAPH network",
            "INSERT INTO network NODE (label) VALUES ('ada'), ('grace')",
            "CREATE UNIQUE INDEX edge_external_id ON network (external_id) USING HASH",
            "INSERT INTO network EDGE (label, from, to, external_id, note) VALUES ('knows', 'ada', 'grace', 'edge-1', 'original')",
        ],
    );
}

#[test]
fn insert_on_conflict_do_nothing_skips_the_duplicate_row() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT)",
            "INSERT INTO users (id, name) VALUES (1, 'Ada')",
        ],
    );
    assert_eq!(
        exec(
            &rt,
            "INSERT INTO users (id, name) VALUES (1, 'Grace') ON CONFLICT DO NOTHING"
        )
        .affected_rows,
        0
    );
    let sel = exec(&rt, "SELECT name FROM users WHERE id = 1");
    assert_eq!((sel.result.len(), text_at(&sel, 0, "name")), (1, "Ada"));
}

#[test]
fn insert_document_on_conflict_do_nothing_uses_a_unique_index() {
    let rt = rt();
    seed_profiles_doc(&rt, true);
    assert_eq!(
        exec(&rt, "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\",\"name\":\"Grace\"}) ON CONFLICT (email) DO NOTHING").affected_rows,
        0
    );
    let sel = exec(
        &rt,
        "SELECT name FROM profiles WHERE email = 'ada@example.com'",
    );
    assert_eq!((sel.result.len(), text_at(&sel, 0, "name")), (1, "Ada"));
}

#[test]
fn insert_document_on_conflict_target_does_not_hide_another_unique_index() {
    let rt = rt();
    seed_profiles_doc(&rt, false);
    exec_all(
        &rt,
        &[
            "CREATE UNIQUE INDEX profiles_username ON profiles (username) USING HASH",
            "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\",\"username\":\"ada\"})",
        ],
    );
    assert!(exec_err(&rt, "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"grace@example.com\",\"username\":\"ada\"}) ON CONFLICT (email) DO NOTHING").contains("unique index"));
    let sel = exec(&rt, "SELECT email FROM profiles");
    assert_eq!(
        (sel.result.len(), text_at(&sel, 0, "email")),
        (1, "ada@example.com")
    );
}

#[test]
fn insert_document_on_conflict_do_update_uses_excluded_fields() {
    let rt = rt();
    seed_profiles_doc(&rt, true);
    assert_eq!(
        exec(&rt, "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\",\"name\":\"Grace\"}) ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name").affected_rows,
        1
    );
    let sel = exec(
        &rt,
        "SELECT name FROM profiles WHERE email = 'ada@example.com'",
    );
    assert_eq!((sel.result.len(), text_at(&sel, 0, "name")), (1, "Grace"));
}

#[test]
fn insert_document_on_conflict_do_update_returning_exposes_the_updated_document() {
    let rt = rt();
    seed_profiles_doc(&rt, true);
    let ret = exec(&rt, "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\",\"name\":\"Grace\"}) ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING email, name");
    assert_eq!(
        (
            ret.affected_rows,
            ret.result.len(),
            text_at(&ret, 0, "email"),
            text_at(&ret, 0, "name")
        ),
        (1, 1, "ada@example.com", "Grace")
    );
}

#[test]
fn insert_node_on_conflict_do_nothing_uses_a_unique_index() {
    let rt = rt();
    seed_people_graph(&rt, true);
    assert_eq!(exec(&rt, "INSERT INTO people NODE (label, email, name) VALUES ('person', 'ada@example.com', 'Grace') ON CONFLICT (email) DO NOTHING").affected_rows, 0);
    let sel = exec(
        &rt,
        "SELECT name FROM people WHERE email = 'ada@example.com'",
    );
    assert_eq!((sel.result.len(), text_at(&sel, 0, "name")), (1, "Ada"));
}

#[test]
fn insert_node_on_conflict_do_nothing_skips_duplicates_in_the_same_batch() {
    let rt = rt();
    seed_people_graph(&rt, false);
    let ins = exec(&rt, "INSERT INTO people NODE (label, email, name) VALUES ('person', 'ada@example.com', 'Ada'), ('person', 'ada@example.com', 'Duplicate'), ('person', 'grace@example.com', 'Grace') ON CONFLICT (email) DO NOTHING RETURNING email, name");
    assert_eq!((ins.affected_rows, ins.result.len()), (2, 2));
    assert_eq!(
        (text_at(&ins, 0, "email"), text_at(&ins, 0, "name")),
        ("ada@example.com", "Ada")
    );
    assert_eq!(
        (text_at(&ins, 1, "email"), text_at(&ins, 1, "name")),
        ("grace@example.com", "Grace")
    );
}

#[test]
fn insert_node_on_conflict_do_update_uses_excluded_properties() {
    let rt = rt();
    seed_people_graph(&rt, true);
    assert_eq!(exec(&rt, "INSERT INTO people NODE (label, email, name) VALUES ('person', 'ada@example.com', 'Grace') ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name").affected_rows, 1);
    let sel = exec(
        &rt,
        "SELECT name FROM people WHERE email = 'ada@example.com'",
    );
    assert_eq!((sel.result.len(), text_at(&sel, 0, "name")), (1, "Grace"));
}

#[test]
fn insert_edge_on_conflict_do_nothing_uses_a_unique_index() {
    let rt = rt();
    seed_network_edge(&rt);
    assert_eq!(exec(&rt, "INSERT INTO network EDGE (label, from, to, external_id, note) VALUES ('knows', 'ada', 'grace', 'edge-1', 'duplicate') ON CONFLICT (external_id) DO NOTHING").affected_rows, 0);
    let sel = exec(&rt, "SELECT note FROM network WHERE external_id = 'edge-1'");
    assert_eq!(
        (sel.result.len(), text_at(&sel, 0, "note")),
        (1, "original")
    );
}

#[test]
fn insert_edge_on_conflict_do_update_uses_excluded_properties() {
    let rt = rt();
    seed_network_edge(&rt);
    assert_eq!(exec(&rt, "INSERT INTO network EDGE (label, from, to, external_id, note) VALUES ('knows', 'ada', 'grace', 'edge-1', 'updated') ON CONFLICT (external_id) DO UPDATE SET note = EXCLUDED.note").affected_rows, 1);
    let sel = exec(&rt, "SELECT note FROM network WHERE external_id = 'edge-1'");
    assert_eq!((sel.result.len(), text_at(&sel, 0, "note")), (1, "updated"));
}

#[test]
fn insert_on_conflict_column_target_only_handles_the_selected_unique_rule() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE)",
            "INSERT INTO users (id, email) VALUES (1, 'ada@example.com')",
        ],
    );
    assert!(exec_err(&rt, "INSERT INTO users (id, email) VALUES (1, 'grace@example.com') ON CONFLICT (email) DO NOTHING").contains("primary key"));
    assert_eq!(exec(&rt, "INSERT INTO users (id, email) VALUES (2, 'ada@example.com') ON CONFLICT (email) DO NOTHING").affected_rows, 0);
}

#[test]
fn insert_on_conflict_do_update_uses_the_excluded_row() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (email TEXT UNIQUE, name TEXT)",
            "INSERT INTO users (email, name) VALUES ('ada@example.com', 'Ada')",
        ],
    );
    assert_eq!(exec(&rt, "INSERT INTO users (email, name) VALUES ('ada@example.com', 'Grace') ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name").affected_rows, 1);
    let sel = exec(
        &rt,
        "SELECT name FROM users WHERE email = 'ada@example.com'",
    );
    assert_eq!((sel.result.len(), text_at(&sel, 0, "name")), (1, "Grace"));
}

#[test]
fn insert_on_conflict_do_update_combines_existing_and_excluded_values() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE TABLE counters (name TEXT PRIMARY KEY, value INT)",
            "INSERT INTO counters (name, value) VALUES ('jobs', 2)",
        ],
    );
    exec(&rt, "INSERT INTO counters (name, value) VALUES ('jobs', 3) ON CONFLICT (name) DO UPDATE SET value = value + EXCLUDED.value");
    assert_eq!(
        int_at(
            &exec(&rt, "SELECT value FROM counters WHERE name = 'jobs'"),
            0,
            "value"
        ),
        5
    );
}

#[test]
fn insert_on_conflict_do_update_returning_exposes_the_updated_row() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (email TEXT UNIQUE, name TEXT)",
            "INSERT INTO users (email, name) VALUES ('ada@example.com', 'Ada')",
        ],
    );
    let res = exec(&rt, "INSERT INTO users (email, name) VALUES ('ada@example.com', 'Grace') ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING email, name");
    assert_eq!(
        (
            res.affected_rows,
            res.result.len(),
            text_at(&res, 0, "email"),
            text_at(&res, 0, "name")
        ),
        (1, 1, "ada@example.com", "Grace")
    );
}

#[test]
fn insert_on_conflict_do_nothing_skips_later_duplicates_in_the_same_batch() {
    let rt = rt();
    exec(&rt, "CREATE TABLE users (id INT PRIMARY KEY, name TEXT)");
    let res = exec(&rt, "INSERT INTO users (id, name) VALUES (1, 'Ada'), (1, 'Grace'), (2, 'Linus') ON CONFLICT DO NOTHING RETURNING id, name");
    assert_eq!((res.affected_rows, res.result.len()), (2, 2));
    assert_eq!(
        (int_at(&res, 0, "id"), text_at(&res, 0, "name")),
        (1, "Ada")
    );
    assert_eq!(
        (int_at(&res, 1, "id"), text_at(&res, 1, "name")),
        (2, "Linus")
    );
}

#[test]
fn insert_on_conflict_do_select_returns_existing_row_without_cdc() {
    let rt = rt();
    exec(&rt, "CREATE TABLE accounts (id INT PRIMARY KEY, email TEXT UNIQUE, name TEXT) WITH timestamps = true");
    let before = rt.cdc_current_lsn();
    let created = exec(&rt, "INSERT INTO accounts (id, email, name) VALUES (1, 'ada@example.com', 'Ada') ON CONFLICT (email) DO SELECT RETURNING rid, id, name, created_at");
    let after = rt.cdc_current_lsn();
    assert!(after > before);
    let sel = exec(&rt, "INSERT INTO accounts (id, email, name) VALUES (2, 'ada@example.com', 'Grace') ON CONFLICT (email) DO SELECT RETURNING rid, id, name, created_at");
    assert_eq!(
        (created.affected_rows, sel.affected_rows, sel.result.len()),
        (1, 1, 1)
    );
    assert_eq!(
        (
            uint_at(&sel, 0, "rid"),
            int_at(&sel, 0, "id"),
            text_at(&sel, 0, "name")
        ),
        (uint_at(&created, 0, "rid"), 1, "Ada")
    );
    assert_eq!(
        sel.result.records[0].get("created_at"),
        created.result.records[0].get("created_at")
    );
    assert_eq!(rt.cdc_current_lsn(), after);

    assert!(exec_err(&rt, "INSERT INTO accounts (id, email) VALUES (1, 'grace@example.com') ON CONFLICT (email) DO SELECT RETURNING id").contains("primary key"));
    assert!(exec_err(&rt, "INSERT INTO accounts (id, name) VALUES (2, 'Grace') ON CONFLICT (name) DO SELECT RETURNING id").contains("no unique"));
}

#[test]
fn concurrent_insert_on_conflict_do_select_returns_one_rid() {
    const WRITERS: usize = 8;
    let runtime = Arc::new(rt());
    exec(
        &runtime,
        "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)",
    );
    let start_lsn = runtime.cdc_current_lsn();
    let barrier = Arc::new(Barrier::new(WRITERS));
    let results: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let (runtime, barrier) = (Arc::clone(&runtime), Arc::clone(&barrier));
            std::thread::spawn(move || {
                barrier.wait();
                let res = exec(&runtime, &format!("INSERT INTO accounts (id, name) VALUES (1, 'writer-{writer}') ON CONFLICT (id) DO SELECT RETURNING rid, name"));
                assert_eq!(res.affected_rows, 1);
                (uint_at(&res, 0, "rid"), text_at(&res, 0, "name").to_string())
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|w| w.join().expect("writer thread"))
        .collect();
    assert!(results.iter().all(|row| row == &results[0]));
    assert_eq!(exec(&runtime, "SELECT id FROM accounts").result.len(), 1);
    assert_eq!(runtime.cdc_current_lsn(), start_lsn + 1);
}

#[test]
fn insert_on_conflict_do_select_respects_transaction_visibility() {
    let rt = rt();
    exec(&rt, "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)");
    let sql = "INSERT INTO accounts (id, name) VALUES (1, 'Ada') ON CONFLICT (id) DO SELECT RETURNING rid";
    set_current_connection_id(93_001);
    exec(&rt, "BEGIN");
    let inserted = exec(&rt, sql);
    let own = exec(&rt, sql);
    assert_eq!(uint_at(&own, 0, "rid"), uint_at(&inserted, 0, "rid"));

    set_current_connection_id(93_002);
    exec(&rt, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    assert!(exec_err(&rt, sql).contains("serialization conflict"));
    exec_all(&rt, &["ROLLBACK", "BEGIN ISOLATION LEVEL REPEATABLE READ"]);

    set_current_connection_id(93_001);
    exec(&rt, "COMMIT");
    set_current_connection_id(93_002);
    assert!(exec_err(&rt, sql).contains("serialization conflict"));
    exec(&rt, "ROLLBACK");

    set_current_connection_id(93_001);
    let rollback_sql = sql.replace("(1, 'Ada')", "(2, 'Ada')");
    exec_all(&rt, &["BEGIN", &rollback_sql]);
    set_current_connection_id(93_002);
    assert!(exec_err(&rt, &rollback_sql).contains("serialization conflict"));
    set_current_connection_id(93_001);
    exec(&rt, "ROLLBACK");
    set_current_connection_id(93_002);
    exec(&rt, &rollback_sql);
    clear_current_connection_id();
}

fn assert_concurrent_one_winner(
    setup: &[&str],
    make_sql: impl Fn(usize) -> String + Send + Sync + 'static,
    verify_sql: &str,
) {
    const WRITERS: usize = 8;
    let runtime = Arc::new(rt());
    exec_all(&runtime, setup);
    let barrier = Arc::new(Barrier::new(WRITERS));
    let make_sql = Arc::new(make_sql);
    let affected: u64 = (0..WRITERS)
        .map(|writer| {
            let (runtime, barrier, make_sql) = (
                Arc::clone(&runtime),
                Arc::clone(&barrier),
                Arc::clone(&make_sql),
            );
            std::thread::spawn(move || {
                barrier.wait();
                exec(&runtime, &make_sql(writer)).affected_rows
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|w| w.join().expect("writer"))
        .sum();
    assert_eq!(affected, 1);
    assert_eq!(exec(&runtime, verify_sql).result.len(), 1);
}

#[test]
fn concurrent_insert_on_conflict_do_nothing_has_one_winner() {
    assert_concurrent_one_winner(
        &["CREATE TABLE users (id INT PRIMARY KEY, name TEXT)"],
        |w| format!("INSERT INTO users (id, name) VALUES (1, 'writer-{w}') ON CONFLICT DO NOTHING"),
        "SELECT id FROM users",
    );
}

#[test]
fn concurrent_document_on_conflict_do_nothing_has_one_winner() {
    assert_concurrent_one_winner(
        &[
            "CREATE DOCUMENT profiles",
            "CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH",
        ],
        |w| {
            format!("INSERT INTO profiles DOCUMENT VALUES ({{\"email\":\"ada@example.com\",\"writer\":{w}}}) ON CONFLICT (email) DO NOTHING")
        },
        "SELECT email FROM profiles",
    );
}

fn assert_uncommitted_conflict_retries(
    conn_a: u64,
    conn_b: u64,
    setup: &[&str],
    sql_a: &str,
    sql_b: &str,
) {
    let rt = rt();
    exec_all(&rt, setup);
    set_current_connection_id(conn_a);
    exec_all(&rt, &["BEGIN", sql_a]);
    set_current_connection_id(conn_b);
    exec(&rt, "BEGIN");
    assert!(exec_err(&rt, sql_b).contains("serialization conflict"));
    set_current_connection_id(conn_a);
    exec(&rt, "ROLLBACK");
    set_current_connection_id(conn_b);
    assert_eq!(exec(&rt, sql_b).affected_rows, 1);
    exec(&rt, "COMMIT");
    clear_current_connection_id();
}

#[test]
fn insert_on_conflict_retries_when_the_conflicting_key_is_uncommitted() {
    assert_uncommitted_conflict_retries(
        91_001,
        91_002,
        &["CREATE TABLE users (id INT PRIMARY KEY, name TEXT)"],
        "INSERT INTO users (id, name) VALUES (1, 'Ada') ON CONFLICT DO NOTHING",
        "INSERT INTO users (id, name) VALUES (1, 'Grace') ON CONFLICT DO NOTHING",
    );
}

#[test]
fn document_on_conflict_retries_when_the_conflicting_key_is_uncommitted() {
    let sql = "INSERT INTO profiles DOCUMENT VALUES ({\"email\":\"ada@example.com\"}) ON CONFLICT (email) DO NOTHING";
    assert_uncommitted_conflict_retries(
        92_001,
        92_002,
        &[
            "CREATE DOCUMENT profiles",
            "CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH",
        ],
        sql,
        sql,
    );
}

#[test]
fn insert_on_conflict_rejects_timeseries_and_multi_row_update_shapes() {
    let rt = rt();
    exec(&rt, "CREATE TIMESERIES metrics");
    assert!(exec_err(&rt, "INSERT INTO metrics (metric, value, timestamp) VALUES ('cpu', 1.0, 1) ON CONFLICT DO NOTHING").contains("not supported for time-series"));
    exec(&rt, "CREATE TABLE users (id INT PRIMARY KEY, name TEXT)");
    assert!(exec_err(&rt, "INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 'Grace') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name").contains("multi-row ON CONFLICT DO UPDATE"));
    assert!(exec(&rt, "SELECT id FROM users").result.records.is_empty());
}

#[test]
fn insert_edge_returning_star_exposes_entity_id() {
    let rt = rt();
    let (a_id, b_id) = (
        insert_graph_node(&rt, "a", "A"),
        insert_graph_node(&rt, "b", "B"),
    );
    let res = exec(
        &rt,
        &format!(
            "INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', {a_id}, {b_id}) RETURNING *"
        ),
    );
    assert_eq!(
        (
            res.affected_rows,
            res.result.len(),
            text_at(&res, 0, "label")
        ),
        (1, 1, "KNOWS")
    );
    assert!(uint_at(&res, 0, "rid") > 0);
}

#[test]
fn insert_multi_row_node_returning_star_emits_one_row_per_insert() {
    let rt = rt();
    let res = exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('a', 'A'), ('b', 'B') RETURNING *",
    );
    assert_eq!((res.affected_rows, res.result.len()), (2, 2));
    let (id_a, id_b) = (uint_at(&res, 0, "rid"), uint_at(&res, 1, "rid"));
    assert!(id_a > 0 && id_b > 0 && id_a != id_b);
}

#[test]
fn insert_multi_row_edge_returning_star_emits_one_row_per_insert() {
    let rt = rt();
    let (a, b, c) = (
        insert_graph_node(&rt, "a", "A"),
        insert_graph_node(&rt, "b", "B"),
        insert_graph_node(&rt, "c", "C"),
    );
    let res = exec(&rt, &format!("INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', {a}, {b}), ('KNOWS', {b}, {c}) RETURNING *"));
    assert_eq!((res.affected_rows, res.result.len()), (2, 2));
    let (id_a, id_b) = (uint_at(&res, 0, "rid"), uint_at(&res, 1, "rid"));
    assert!(id_a > 0 && id_b > 0 && id_a != id_b);
    assert_eq!(
        (text_at(&res, 0, "label"), text_at(&res, 1, "label")),
        ("KNOWS", "KNOWS")
    );
}

#[test]
fn insert_multi_row_node_failure_is_atomic() {
    let rt = rt();
    assert!(exec_err(&rt, "INSERT INTO tales NODE (label, name, _ttl_ms) VALUES ('a', 'A', 60000), ('b', 'B', -1) RETURNING *").contains("_ttl_ms"));
    assert_eq!(exec(&rt, "SELECT * FROM tales").result.len(), 0);
}

#[test]
fn insert_multi_row_edge_failure_is_atomic() {
    let rt = rt();
    let (a, b) = (
        insert_graph_node(&rt, "a", "A"),
        insert_graph_node(&rt, "b", "B"),
    );
    assert!(exec_err(&rt, &format!("INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', {a}, {b}), ('TREE_CHILD', {b}, {a}) RETURNING *")).contains("TREE_CHILD"));
    let edge_count = exec(&rt, "SELECT * FROM tales")
        .result
        .records
        .iter()
        .filter(|r| matches!(r.get("red_entity_type"), Some(Value::Text(v)) if v.as_ref() == "graph_edge"))
        .count();
    assert_eq!(edge_count, 0);
}

#[test]
fn first_user_entity_id_is_the_reserved_floor() {
    assert_eq!(insert_graph_node(&rt(), "cinderella", "Cinderella"), 1024);
}

#[test]
fn first_file_backed_user_entity_id_is_the_reserved_floor() {
    let dir = tempfile::Builder::new()
        .prefix("reddb-test-first-user-entity-id-")
        .tempdir()
        .expect("temp dir");
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(
        dir.path().join("first-user-entity-id.rdb"),
    ))
    .expect("runtime boots");
    assert_eq!(insert_graph_node(&rt, "cinderella", "Cinderella"), 1024);
}

#[test]
fn graph_properties_no_arg_returns_graph_wide_stats() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')",
    );
    let res = exec(&rt, "GRAPH PROPERTIES");
    assert_eq!(res.result.len(), 1);
    assert!(res.result.records[0].get("node_count").is_some());
}

#[test]
fn graph_properties_by_label_returns_property_bag() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')",
    );
    let res = exec(&rt, "GRAPH PROPERTIES 'cinderella'");
    assert_eq!(
        (
            res.result.len(),
            text_at(&res, 0, "label"),
            text_at(&res, 0, "name")
        ),
        (1, "cinderella", "Cinderella")
    );
}

#[test]
fn graph_properties_by_numeric_id_returns_property_bag() {
    let rt = rt();
    let id = insert_graph_node(&rt, "cinderella", "Cinderella");
    let res = exec(&rt, &format!("GRAPH PROPERTIES '{id}'"));
    assert_eq!(
        (res.result.len(), text_at(&res, 0, "node_id")),
        (1, id.to_string().as_str())
    );
}

#[test]
fn graph_properties_missing_label_errors() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella')",
    );
    let msg = exec_err(&rt, "GRAPH PROPERTIES 'does_not_exist'");
    assert!(
        msg.contains("does_not_exist") || msg.to_lowercase().contains("not found"),
        "{msg}"
    );
}

#[test]
fn graph_properties_ambiguous_label_errors() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO tales NODE (label, name) VALUES ('hero', 'A')",
            "INSERT INTO tales NODE (label, name) VALUES ('hero', 'B')",
        ],
    );
    assert!(exec_err(&rt, "GRAPH PROPERTIES 'hero'").contains("ambiguous"));
}

fn seed_centrality_graph(rt: &RedDBRuntime, n: usize) {
    for i in 0..n {
        exec(
            rt,
            &format!("INSERT INTO net NODE (label, name) VALUES ('n{i}', 'Node {i}')"),
        );
    }
    for i in 1..n {
        exec(
            rt,
            &format!("INSERT INTO net EDGE (label, from, to) VALUES ('e', 'n0', 'n{i}')"),
        );
    }
}

#[test]
fn graph_centrality_limit_caps_returned_rows() {
    let rt = rt();
    seed_centrality_graph(&rt, 6);
    assert_eq!(exec(&rt, "GRAPH CENTRALITY LIMIT 3").result.len(), 3);
}

#[test]
fn graph_centrality_limit_zero_returns_no_rows() {
    let rt = rt();
    seed_centrality_graph(&rt, 4);
    assert_eq!(exec(&rt, "GRAPH CENTRALITY LIMIT 0").result.len(), 0);
}

#[test]
fn graph_centrality_without_limit_uses_implicit_top_100() {
    let rt = rt();
    seed_centrality_graph(&rt, 4);
    let len = exec(&rt, "GRAPH CENTRALITY").result.len();
    assert!((1..=100).contains(&len), "got {len}");
}

#[test]
fn graph_centrality_limit_combined_with_algorithm() {
    let rt = rt();
    seed_centrality_graph(&rt, 8);
    assert_eq!(
        exec(&rt, "GRAPH CENTRALITY ALGORITHM pagerank LIMIT 2")
            .result
            .len(),
        2
    );
}

fn seed_components_graph(rt: &RedDBRuntime) {
    for label in ["a1", "a2", "a3", "b1", "b2", "c1"] {
        exec(
            rt,
            &format!("INSERT INTO components_net NODE (label, name) VALUES ('{label}', '{label}')"),
        );
    }
    for (from, to) in [("a1", "a2"), ("a2", "a3"), ("b1", "b2")] {
        exec(rt, &format!("INSERT INTO components_net EDGE (label, from, to) VALUES ('link', '{from}', '{to}')"));
    }
}

#[test]
fn graph_components_limit_caps_returned_rows() {
    let rt = rt();
    seed_components_graph(&rt);
    assert_eq!(
        exec(&rt, "GRAPH COMPONENTS MODE weak LIMIT 2").result.len(),
        2
    );
}

#[test]
fn graph_components_order_by_size_asc_then_limit() {
    let rt = rt();
    seed_components_graph(&rt);
    let res = exec(
        &rt,
        "GRAPH COMPONENTS MODE weak ORDER BY component_size ASC LIMIT 2",
    );
    assert_eq!(
        (
            res.result.len(),
            int_at(&res, 0, "size"),
            int_at(&res, 1, "size")
        ),
        (2, 1, 2)
    );
}

#[test]
fn graph_community_order_by_size_desc_limit_executes() {
    let rt = rt();
    seed_components_graph(&rt);
    assert!(
        exec(
            &rt,
            "GRAPH COMMUNITY ALGORITHM louvain ORDER BY size DESC LIMIT 1"
        )
        .result
        .len()
            <= 1
    );
}

#[test]
fn graph_community_return_assignments_emits_per_node_rows() {
    let rt = rt();
    seed_components_graph(&rt);
    let res = exec(&rt, "GRAPH COMMUNITY ALGORITHM louvain RETURN ASSIGNMENTS");
    assert_eq!(res.result.columns, vec!["node_id", "community_id"]);
    assert!(!res.result.records.is_empty());
    let mut ids = Vec::new();
    for rec in &res.result.records {
        let node_id = rec
            .get("node_id")
            .and_then(|v| v.as_text())
            .expect("node_id");
        let community_id = rec
            .get("community_id")
            .and_then(|v| v.as_text())
            .expect("community_id");
        assert!(!node_id.is_empty() && community_id.starts_with("community:"));
        ids.push(node_id.to_string());
    }
    let total = ids.len();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), total);
}

#[test]
fn graph_community_return_assignments_limit_caps_rows() {
    let rt = rt();
    seed_components_graph(&rt);
    assert!(
        exec(
            &rt,
            "GRAPH COMMUNITY ALGORITHM louvain RETURN ASSIGNMENTS LIMIT 2"
        )
        .result
        .len()
            <= 2
    );
}

#[test]
fn graph_shortest_path_limit_zero_returns_no_rows() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "INSERT INTO path_net NODE (label, name) VALUES ('alice', 'Alice')",
            "INSERT INTO path_net NODE (label, name) VALUES ('bob', 'Bob')",
        ],
    );
    assert_eq!(
        exec(&rt, "GRAPH SHORTEST_PATH 'alice' TO 'bob' LIMIT 0")
            .result
            .len(),
        0
    );
}

#[test]
fn h3_index_encodes_paris_to_known_cell() {
    assert_eq!(
        uint_at(
            &exec(&rt(), "SELECT h3_index(48.8566, 2.3522, 9) AS cell"),
            0,
            "cell"
        ),
        617_550_903_642_685_439
    );
}

#[test]
fn h3_to_latlng_round_trips_the_cell_center() {
    let res = exec(
        &rt(),
        "SELECT h3_to_latlng(h3_index(48.8566, 2.3522, 9)) AS center",
    );
    match res.result.records[0].get("center") {
        Some(Value::Array(elems)) => {
            assert_eq!(elems.len(), 2);
            let (Value::Float(lat), Value::Float(lon)) = (&elems[0], &elems[1]) else {
                panic!("expected [lat, lon] floats, got {elems:?}");
            };
            assert!((lat - 48.8566).abs() < 0.05 && (lon - 2.3522).abs() < 0.05);
        }
        other => panic!("expected Array center, got {other:?}"),
    }
}

#[test]
fn h3_ring_k1_returns_self_plus_six_neighbors() {
    let res = exec(
        &rt(),
        "SELECT h3_ring(h3_index(48.8566, 2.3522, 9), 1) AS ring",
    );
    match res.result.records[0].get("ring") {
        Some(Value::Array(cells)) => {
            assert_eq!(cells.len(), 7);
            assert!(cells.contains(&Value::UnsignedInteger(617_550_903_642_685_439)));
            assert!(cells.iter().all(|c| matches!(c, Value::UnsignedInteger(_))));
        }
        other => panic!("expected Array ring, got {other:?}"),
    }
}
