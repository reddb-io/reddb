//! `CREATE INDEX` with the name of another index of the table (B-883).

use reddb_server::{RedDBOptions, RedDBRuntime};

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn refused(runtime: &RedDBRuntime, sql: &str, reason: &str) {
    let error = match runtime.execute_query(sql) {
        Ok(_) => panic!("{sql}: accepted"),
        Err(error) => error.to_string(),
    };
    assert!(error.contains(reason), "{sql}: {error}");
}

const INDEXES: [&str; 6] = [
    "CREATE INDEX one ON users (n)",
    "CREATE INDEX one ON users (email)",
    "CREATE INDEX one ON users (n) USING HASH",
    "CREATE INDEX one ON users (n) USING BITMAP",
    "CREATE UNIQUE INDEX one ON users (n)",
    "CREATE INDEX CONCURRENTLY one ON users (n)",
];

#[test]
fn an_index_name_can_be_used_once_in_a_table() {
    for unique in [
        "CREATE UNIQUE INDEX one ON users (email)",
        "CREATE UNIQUE INDEX one ON users (email) USING HASH",
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let options = || RedDBOptions::persistent(dir.path().join("data.rdb"));
        let runtime = RedDBRuntime::with_options(options()).expect("runtime");
        run(
            &runtime,
            "CREATE TABLE users (id INTEGER, email TEXT, n INTEGER)",
        );
        run(
            &runtime,
            "INSERT INTO users (id, email, n) VALUES (1, 'a', 1), (2, 'b', 1)",
        );
        run(&runtime, unique);
        let check = |runtime: &RedDBRuntime| {
            refused(runtime, unique, "'one' already exists");
            for sql in INDEXES {
                if !sql.contains("UNIQUE") {
                    refused(runtime, sql, "'one' already exists");
                }
                run(runtime, &sql.replace("one ON", "IF NOT EXISTS one ON"));
                refused(
                    runtime,
                    "INSERT INTO users (id, email, n) VALUES (3, 'a', 3)",
                    "",
                );
            }
        };
        check(&runtime);
        drop(runtime);
        let runtime = RedDBRuntime::with_options(options()).expect("restart");
        check(&runtime);

        // The name is free on another table, and after the index is dropped.
        run(&runtime, "CREATE TABLE others (email TEXT)");
        run(&runtime, "CREATE INDEX one ON others (email)");
        refused(
            &runtime,
            "INSERT INTO users (id, email, n) VALUES (3, 'a', 3)",
            "",
        );
        run(&runtime, "DROP INDEX one ON users");
        run(
            &runtime,
            "INSERT INTO users (id, email, n) VALUES (3, 'a', 3)",
        );
        run(&runtime, "CREATE INDEX one ON users (n)");
        drop(runtime);
        let runtime = RedDBRuntime::with_options(options()).expect("restart");
        refused(
            &runtime,
            "CREATE INDEX one ON users (id)",
            "'one' already exists",
        );
        let found = runtime
            .execute_query("SELECT id FROM users WHERE n = 1")
            .expect("query");
        assert_eq!(found.result.records.len(), 2);
    }
}

#[test]
fn documents_keep_a_unique_index_too() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&runtime, "CREATE DOCUMENT users");
    run(&runtime, "CREATE UNIQUE INDEX one ON users (email)");
    let insert = "INSERT INTO users DOCUMENT VALUES ({\"email\":\"a\",\"n\":1})";
    run(&runtime, insert);
    refused(
        &runtime,
        "CREATE INDEX one ON users (n)",
        "'one' already exists",
    );
    refused(&runtime, insert, "violate");
}

#[test]
fn the_index_of_the_primary_key_keeps_its_name() {
    let dir = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(dir.path().join("data.rdb"));
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    run(
        &runtime,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, n INTEGER)",
    );
    run(&runtime, "INSERT INTO users (id, n) VALUES (1, 1)");
    refused(
        &runtime,
        "CREATE INDEX __pk_idx_users ON users (n)",
        "already exists",
    );
    refused(
        &runtime,
        "INSERT INTO users (id, n) VALUES (1, 2)",
        "violate",
    );
}

/// The server makes `idx_id` by itself. An explicit one takes its place.
#[test]
fn the_automatic_index_on_id_gives_way() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&runtime, "CREATE TABLE users (id INTEGER, n INTEGER)");
    run(&runtime, "INSERT INTO users (id, n) VALUES (1, 1)");
    refused(
        &runtime,
        "CREATE INDEX idx_id ON users (n)",
        "'idx_id' already exists",
    );
    run(&runtime, "CREATE UNIQUE INDEX idx_id ON users (id)");
    refused(
        &runtime,
        "INSERT INTO users (id, n) VALUES (1, 2)",
        "violate",
    );
    refused(
        &runtime,
        "CREATE INDEX idx_id ON users (id)",
        "'idx_id' already exists",
    );
    refused(
        &runtime,
        "INSERT INTO users (id, n) VALUES (1, 2)",
        "violate",
    );
}
