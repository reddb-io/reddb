//! A statement reads one version of its tables. An `AS OF` that names another
//! one further inside is refused. It was ignored before, so a DELETE could remove
//! rows that it should keep (B-478).

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// `users` has the row 1 with the email `old` at the tag `v1`. Now it has the
/// email `new`, and there is a row 3.
fn start() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE users (id INT, email TEXT)",
        "ALTER TABLE users SET VERSIONED = true",
        "CREATE TABLE plain (id INT, n INT)",
        "INSERT INTO plain (id, n) VALUES (1, 0)",
        "INSERT INTO plain (id, n) VALUES (3, 0)",
        "INSERT INTO users (id, email) VALUES (1, 'old')",
        "CHECKPOINT 'one'",
        "CREATE TAG 'v1'",
        "INSERT INTO users (id, email) VALUES (3, 'late')",
        "UPDATE users SET email = 'new' WHERE id = 1",
    ] {
        run(&runtime, sql);
    }
    runtime
}

/// The values of `column`, sorted.
fn values(runtime: &RedDBRuntime, sql: &str, column: &str) -> Vec<String> {
    let answer = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut values: Vec<_> = answer
        .result
        .records
        .iter()
        .map(|record| match record.get(column) {
            Some(Value::Text(text)) => text.to_string(),
            other => format!("{other:?}"),
        })
        .collect();
    values.sort();
    values
}

#[test]
fn a_version_inside_the_statement_is_refused_and_nothing_changes() {
    let runtime = start();
    let refused = |sql: &str| {
        let error = match runtime.execute_query(sql) {
            Ok(_) => panic!("{sql}: not refused"),
            Err(error) => error.to_string(),
        };
        assert!(error.contains("AS OF works only"), "{sql}: {error}");
    };
    for past in [
        "users AS OF TAG 'v1'",
        "users u AS OF TAG 'v1'",
        "users AS  OF TAG 'v1'",
        "users AS\nOF TAG 'v1'",
        "users as /* then */ of tag 'v1'",
        "users AS -- then\n OF TAG 'v1'",
    ] {
        for sql in [
            "SELECT email FROM (SELECT email FROM PAST) q",
            "WITH q AS (SELECT id, email FROM PAST) SELECT id, email FROM q",
            "SELECT id FROM users WHERE id IN (SELECT id FROM PAST)",
            "SELECT id FROM plain WHERE EXISTS (SELECT 1 FROM PAST)",
            "SELECT id, (SELECT email FROM PAST LIMIT 1) AS e FROM plain",
            "SELECT id FROM PAST UNION ALL SELECT id FROM plain",
            "SELECT id FROM plain UNION ALL SELECT id FROM PAST",
            "SELECT id FROM users AS OF BRANCH 'main' WHERE id IN (SELECT id FROM PAST)",
            "INSERT INTO plain (id) SELECT id FROM PAST",
            "UPDATE plain SET n = 1 WHERE id IN (SELECT id FROM PAST)",
            "DELETE FROM users WHERE id IN (SELECT id FROM PAST)",
            "DELETE FROM users WHERE id NOT IN (SELECT id FROM PAST)",
            "CREATE VIEW v AS SELECT id FROM PAST",
            "CREATE MATERIALIZED VIEW m AS SELECT id FROM PAST",
            "CREATE VIEW w AS SELECT id FROM plain WHERE id IN (SELECT id FROM PAST)",
        ] {
            refused(&sql.replace("PAST", past));
        }
    }
    assert_eq!(
        values(&runtime, "SELECT email FROM users", "email"),
        ["late", "new"]
    );
    let changed = "SELECT id FROM plain WHERE n = 1 OR id > 3";
    assert!(values(&runtime, changed, "id").is_empty());
    for view in ["v", "m", "w"] {
        run(
            &runtime,
            &format!("CREATE VIEW {view} AS SELECT id FROM plain"),
        );
    }
}

#[test]
fn the_version_of_the_statement_counts_everywhere_in_it() {
    let runtime = start();
    for sql in [
        "SELECT email FROM users AS OF TAG 'v1'",
        "SELECT email FROM users u AS OF TAG 'v1' WHERE id > 0",
        "SELECT email FROM users AS OF TAG 'v1' WHERE id IN (SELECT id FROM users)",
        "SELECT email FROM users AS OF TAG 'v1' WHERE id IN (SELECT id FROM users AS OF TAG 'v1')",
        // Any space or comment between the two words.
        "SELECT email FROM users AS  OF TAG 'v1'",
        "SELECT email FROM users as\tof tag 'v1'",
        "SELECT email FROM users AS\r\n    OF TAG 'v1'",
        "SELECT email FROM users AS /* then */ OF TAG 'v1'",
        "SELECT email FROM users AS -- then\n OF TAG 'v1'",
    ] {
        assert_eq!(values(&runtime, sql, "email"), ["old"], "{sql}");
    }
    // The words can also be part of a text.
    assert_eq!(
        values(
            &runtime,
            "SELECT email FROM users WHERE email <> 'as of' AND id IN (SELECT id FROM plain)",
            "email"
        ),
        ["late", "new"]
    );
}
