//! `MIN` and `MAX` over a `JOIN` give the same answer in every form of the
//! query, and also when a table of the database has a mask (B-549).
use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::{RedDBOptions, RedDBRuntime};
use std::sync::Arc;

/// Each row with its values in the order of `columns`.
fn rows(runtime: &RedDBRuntime, sql: &str, columns: &[&str]) -> Vec<Vec<String>> {
    let answer = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let show = |row: &reddb_server::storage::query::unified::UnifiedRecord, column: &str| match row
        .get(column)
    {
        // Text comes in quotes.
        Some(value) if !value.is_null() => value.to_string().trim_matches('\'').to_string(),
        _ => "NULL".to_string(),
    };
    let records = answer.result.records.iter();
    records
        .map(|row| columns.iter().map(|column| show(row, column)).collect())
        .collect()
}

fn check(runtime: &RedDBRuntime, who: &str) {
    let join = "FROM a JOIN b ON a.id = b.aid";
    for (sql, expected) in [
        (
            format!("SELECT MIN(a.n) AS lo, MAX(a.n) AS hi {join}"),
            vec![["-5", "10"]],
        ),
        (
            format!("SELECT MIN(a.name) AS lo, MAX(a.name) AS hi {join}"),
            vec![["ann", "cyd"]],
        ),
        (
            format!("SELECT MIN(a.n + 1) AS lo, MAX(a.n * 2) AS hi {join}"),
            vec![["-4", "20"]],
        ),
        (
            format!("SELECT MIN(a.n) AS lo, MAX(b.id) AS hi {join} WHERE a.id > 9"),
            vec![["NULL", "NULL"]],
        ),
        (
            format!("SELECT MIN(b.id) FILTER (WHERE a.id = 2) AS lo, MAX(b.id) AS hi {join}"),
            vec![["3", "4"]],
        ),
        (
            format!("SELECT MIN(b.id) AS lo, MAX(b.id) AS hi {join} GROUP BY a.id ORDER BY a.id"),
            vec![["1", "2"], ["3", "3"], ["4", "4"]],
        ),
        (
            format!(
                "SELECT MIN(b.id) AS lo, MAX(b.id) AS hi {join} GROUP BY a.id \
                 HAVING MAX(b.id) > 2 ORDER BY MIN(b.id) DESC"
            ),
            vec![["4", "4"], ["3", "3"]],
        ),
    ] {
        assert_eq!(rows(runtime, &sql, &["lo", "hi"]), expected, "{who}: {sql}");
    }
}

#[test]
fn min_and_max_over_a_join() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let run = |sql: &str| {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    };
    for sql in [
        "CREATE TABLE a (id INT, n INT, name TEXT)",
        "CREATE TABLE b (id INT, aid INT)",
        "INSERT INTO a (id, n, name) VALUES (1, 10, 'ann'), (2, -5, 'bob'), (3, NULL, 'cyd')",
        "INSERT INTO b (id, aid) VALUES (1, 1), (2, 1), (3, 2), (4, 3)",
    ] {
        run(sql);
    }
    check(&runtime, "no mask");

    // A mask on a table that is not in the query.
    run("CREATE TABLE card (id INT, pin TEXT MASKED WITH DEFAULT)");
    run("INSERT INTO card (id, pin) VALUES (1, '4711')");
    let users = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        ..AuthConfig::default()
    }));
    users.create_user("alice", "p", Role::Write).expect("user");
    runtime.set_auth_store(users);
    let pin = "SELECT MIN(card.pin) AS lo, MAX(card.pin) AS hi FROM card JOIN b ON card.id = b.aid";
    assert_eq!(rows(&runtime, pin, &["lo", "hi"]), [["4711", "4711"]]);

    set_current_auth_identity("alice".to_string(), Role::Write);
    check(&runtime, "alice");
    let masked = rows(&runtime, pin, &["lo", "hi"]);
    clear_current_auth_identity();
    assert_eq!(masked.len(), 1, "{masked:?}");
    assert!(!masked[0].contains(&"4711".to_string()), "{masked:?}");
}
