//! A statement gets its secrets before it reads a row (B-840).
use super::execution_context::{
    clear_current_auth_identity, current_secret_value, set_current_auth_identity, SecretStoreGuard,
};
use super::RuntimeQueryResult;
use crate::auth::{AuthConfig, AuthStore, Role};
use crate::{RedDBOptions, RedDBResult, RedDBRuntime};
use reddb_types::Value;
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::Duration;

const POLICY: [&str; 2] = [
    "CREATE POLICY p ON t USING (token = $secret.my.attack)",
    "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
];

/// A table with the tokens 'a', 'b' and 'a', and a secret with the value 'a'. A
/// server in memory has no vault, and only a user without rights can ask it.
fn runtime(options: RedDBOptions) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    if let Some(pager) = runtime.db().store().pager() {
        let auth = AuthStore::with_vault_certificate(
            AuthConfig::default(),
            Arc::clone(pager),
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        )
        .expect("vault");
        auth.ensure_vault_secret_key();
        runtime.set_auth_store(Arc::new(auth));
        runtime
            .execute_query("SET SECRET my.attack = 'a'")
            .expect("secret");
    } else {
        runtime.set_auth_store(Arc::new(AuthStore::new(AuthConfig::default())));
    }
    for sql in [
        "CREATE TABLE t (id INTEGER, token TEXT)",
        "INSERT INTO t (id, token) VALUES (1, 'a'), (2, 'b'), (3, 'a')",
        "CREATE TABLE names (id INTEGER, name TEXT)",
        "INSERT INTO names (id, name) VALUES (1, 'one'), (2, 'two'), (3, 'three')",
        "CREATE VIEW v AS SELECT id FROM t WHERE token = $secret.my.attack",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    runtime
}

fn runtime_with_vault() -> (tempfile::TempDir, RedDBRuntime) {
    let directory = tempfile::tempdir().expect("temporary directory");
    let runtime = runtime(RedDBOptions::persistent(directory.path().join("a.rdb")));
    (directory, runtime)
}

/// Runs `sql` as a user whom the row policies limit. This user may not use the
/// secret and gets NULL for it.
fn as_clerk(runtime: &RedDBRuntime, sql: &str) -> RedDBResult<RuntimeQueryResult> {
    set_current_auth_identity("clerk".into(), Role::Write);
    let result = runtime.execute_query(sql);
    clear_current_auth_identity();
    result
}

fn ids(result: RedDBResult<RuntimeQueryResult>) -> Vec<i64> {
    let mut ids: Vec<_> = result
        .expect("rows")
        .result
        .records
        .iter()
        .map(|row| match row.get("id") {
            Some(Value::Integer(id) | Value::BigInt(id)) => *id,
            other => panic!("expected an id, found {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn uses_of_the_secret(runtime: &RedDBRuntime) -> usize {
    runtime
        .execute_query("SELECT action FROM red.control_events WHERE action = 'vault:use'")
        .expect("events")
        .result
        .records
        .len()
}

#[test]
fn a_statement_with_a_secret_lets_a_write_in_progress_finish() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let options = |server: &str, at: usize| {
        let file = directory.path().join(format!("{server}{at}.rdb"));
        match server {
            "memory" => RedDBOptions::in_memory(),
            "disk" => RedDBOptions::persistent(file),
            _ => RedDBOptions::persistent(file)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        }
    };
    let keys = [
        "CREATE TABLE hidden_keys (name TEXT)",
        "INSERT INTO hidden_keys (name) VALUES ('closed')",
        "KV PUT cache.open = 'a'",
        "CREATE POLICY p ON cache USING (key NOT IN (SELECT name FROM hidden_keys))",
        "ALTER TABLE cache ENABLE ROW LEVEL SECURITY",
    ];
    let commands: [(&[&str], &str); 13] = [
        (&[], "DELETE FROM t WHERE token = $secret.my.attack"),
        (&[], "SELECT id FROM t WHERE token = $secret.my.attack"),
        (
            &[],
            "SELECT COUNT(*) FROM t WHERE token = $secret.my.attack",
        ),
        (&[], "SELECT id, $secret.my.attack AS s FROM t"),
        (&[], "UPDATE t SET id = 5 WHERE token = $secret.my.attack"),
        (&[], "SELECT id FROM v"),
        (
            &[],
            "SELECT a.id FROM t a JOIN names b ON a.id = b.id WHERE a.token = $secret.my.attack",
        ),
        (
            &[],
            "SELECT id FROM names WHERE id IN (SELECT id FROM t WHERE token = $secret.my.attack)",
        ),
        (
            &[],
            "SELECT id FROM names UNION SELECT id FROM t WHERE token = $secret.my.attack",
        ),
        (&POLICY, "SELECT id FROM t"),
        (&POLICY, "UPDATE t SET id = 5"),
        (&POLICY, "DELETE FROM t"),
        // A stored value whose policy has a subquery of its own.
        (&keys, "DELETE FROM t WHERE token = KV(cache, open)"),
    ];
    let mut wrong = Vec::new();
    for (server, commands) in [
        ("memory", &commands[..]),
        ("disk", &commands[..]),
        ("primary", &commands[..1]),
    ] {
        for (at, (setup, command)) in commands.iter().enumerate() {
            // A server for each command: the lock of a blocked one is never
            // released.
            let server_runtime = runtime(options(server, at));
            for sql in *setup {
                server_runtime.execute_query(sql).expect(sql);
            }
            let limited = server == "memory" || !setup.is_empty();
            let (finished, wait) = channel();
            let (writer, write_finished) = (server_runtime.clone(), finished.clone());
            let (begun, wait_for_begin) = channel();
            std::thread::spawn(move || {
                let store = writer.db().store();
                let _write = store.vault_publication_lock.lock();
                begun.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(300));
                writer
                    .execute_query("INSERT INTO t (id, token) VALUES (4, 'b')")
                    .unwrap();
                write_finished.send(None).unwrap();
            });
            wait_for_begin.recv().unwrap();
            let command = command.to_string();
            let sql = command.clone();
            std::thread::spawn(move || {
                let result = if limited {
                    as_clerk(&server_runtime, &sql)
                } else {
                    server_runtime.execute_query(&sql)
                };
                let error = result.err();
                finished.send(error.map(|error| error.to_string())).unwrap();
            });
            for _ in 0..2 {
                match wait.recv_timeout(Duration::from_secs(10)) {
                    Ok(None) => {}
                    Ok(Some(error)) => wrong.push(format!("{server}: {command}: {error}")),
                    Err(_) => wrong.push(format!("{server}: {command}: blocked forever")),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn statements_with_a_secret_and_writes_do_not_block_each_other() {
    let (_directory, runtime) = runtime_with_vault();
    let (finished, wait) = channel();
    for client in 0..4 {
        let (runtime, finished) = (runtime.clone(), finished.clone());
        std::thread::spawn(move || {
            for round in 0..150 {
                let sql = match (client, round % 3) {
                    (0 | 1, _) => {
                        format!("INSERT INTO t (id, token) VALUES ({round}, 'a'), ({round}, 'b')")
                    }
                    (_, 0) => "SELECT id FROM t WHERE token = $secret.my.attack".into(),
                    (_, 1) => "UPDATE t SET id = 5 WHERE token = $secret.my.attack".into(),
                    _ => "DELETE FROM t WHERE token = $secret.my.attack".into(),
                };
                // Two changes of the same row can refuse each other.
                let _ = runtime.execute_query(&sql);
            }
            finished.send(()).unwrap();
        });
    }
    for _ in 0..4 {
        wait.recv_timeout(Duration::from_secs(120))
            .expect("a client is blocked");
    }
}

#[test]
fn a_statement_looks_a_secret_up_once() {
    let check = |runtime: &RedDBRuntime, sql: &str, expected: &[i64]| {
        let before = uses_of_the_secret(runtime);
        assert_eq!(ids(runtime.execute_query(sql)), expected, "{sql}");
        assert_eq!(uses_of_the_secret(runtime) - before, 1, "{sql}");
    };
    let (_directory, database) = runtime_with_vault();
    for (sql, expected) in [
        (
            "SELECT id FROM t WHERE token = $secret.my.attack",
            &[1, 3][..],
        ),
        ("SELECT id FROM v", &[1, 3]),
        (
            "SELECT id FROM t WHERE token = $secret.my.attack \
             UNION ALL SELECT id FROM t WHERE token = $secret.my.attack",
            &[1, 1, 3, 3],
        ),
        (
            "SELECT id FROM names WHERE id IN (SELECT id FROM t WHERE token = $secret.my.attack) \
             AND 'a' = $secret.my.attack",
            &[1, 3],
        ),
        (
            "SELECT a.id AS id FROM t a JOIN names b ON a.id = b.id WHERE a.token = $secret.my.attack",
            &[1, 3],
        ),
        ("SELECT id FROM v WHERE id > 1", &[3]),
    ] {
        check(&database, sql, expected);
    }
    let before = uses_of_the_secret(&database);
    let deleted = database
        .execute_query("DELETE FROM t WHERE token = $secret.my.attack")
        .expect("delete");
    assert_eq!(deleted.affected_rows, 2);
    assert_eq!(uses_of_the_secret(&database) - before, 1);
    assert_eq!(ids(database.execute_query("SELECT id FROM t")), [2]);

    // A policy gives a user the rows that the same condition would.
    let (_directory, database) = runtime_with_vault();
    let own = ids(as_clerk(
        &database,
        "SELECT id FROM t WHERE token = $secret.my.attack",
    ));
    for sql in POLICY {
        database.execute_query(sql).expect(sql);
    }
    for sql in [
        "SELECT id FROM t",
        "SELECT id FROM t WHERE id IN (SELECT id FROM t)",
    ] {
        let before = uses_of_the_secret(&database);
        assert_eq!(ids(as_clerk(&database, sql)), own, "{sql}");
        assert_eq!(uses_of_the_secret(&database) - before, 1, "{sql}");
    }
    let before = uses_of_the_secret(&database);
    let deleted = as_clerk(&database, "DELETE FROM t").expect("delete");
    assert_eq!(deleted.affected_rows as usize, own.len());
    assert_eq!(uses_of_the_secret(&database) - before, 1);
}

#[test]
fn a_definition_does_not_look_its_secret_up() {
    let runtime = runtime(RedDBOptions::in_memory());
    let before = uses_of_the_secret(&runtime);
    for sql in ["CREATE VIEW w AS SELECT id FROM t WHERE token = $secret.my.attack"]
        .iter()
        .chain(&POLICY)
    {
        runtime.execute_query(sql).expect(sql);
    }
    assert_eq!(uses_of_the_secret(&runtime), before);
}

#[test]
fn a_failed_lookup_stops_the_statement_before_it_reads_a_row() {
    let runtime = runtime(RedDBOptions::in_memory());
    runtime
        .execute_query("CREATE TABLE empty (id INTEGER, token TEXT)")
        .expect("table");
    // The name of a vault is missing.
    for sql in [
        "SELECT id FROM empty WHERE token = $secrets.platform.x",
        "SELECT id FROM t WHERE id = 1 AND token = $secrets.platform.x",
        "UPDATE t SET id = 9 WHERE id = 1 OR token = $secrets.platform.x",
        "DELETE FROM t WHERE id = 1 OR token = $secrets.platform.x",
    ] {
        let error = runtime.execute_query(sql).expect_err(sql).to_string();
        assert!(error.contains("platform.<vault>.<path>"), "{sql}: {error}");
    }
    assert_eq!(ids(runtime.execute_query("SELECT id FROM t")), [1, 2, 3]);
}

#[test]
fn a_secret_that_a_statement_changes_is_looked_up_again() {
    let (_directory, runtime) = runtime_with_vault();
    let _statement = SecretStoreGuard::install(&runtime);
    let text = |value: &str| Some(Value::text(value.to_string()));
    let secret = || current_secret_value("red.vault/my.attack");
    assert_eq!(secret(), text("a"));
    let before = uses_of_the_secret(&runtime);
    {
        // A part of the statement has its values, another user does not.
        let _part = SecretStoreGuard::install(&runtime);
        assert_eq!(secret(), text("a"));
        assert_eq!(uses_of_the_secret(&runtime), before);
        set_current_auth_identity("clerk".into(), Role::Write);
        {
            let _other = SecretStoreGuard::install(&runtime);
            assert_eq!(secret(), None);
        }
        clear_current_auth_identity();
        assert_eq!(secret(), text("a"));
    }
    runtime
        .execute_query("SET SECRET my.attack = 'b'")
        .expect("new value");
    assert_eq!(secret(), text("b"));
}

#[test]
fn a_table_that_is_scanned_in_parallel_knows_the_secret() {
    use crate::storage::query::executors::parallel_scan::MIN_PARALLEL_ROWS;
    let (_directory, runtime) = runtime_with_vault();
    runtime
        .execute_query("CREATE TABLE many (id INTEGER, token TEXT)")
        .expect("table");
    let last = 2 * MIN_PARALLEL_ROWS;
    let rows = (1..=last)
        .map(|id| format!("({id}, '{}')", if id == last { "a" } else { "b" }))
        .collect::<Vec<_>>()
        .join(",");
    runtime
        .execute_query(&format!("INSERT INTO many (id, token) VALUES {rows}"))
        .expect("rows");
    let found = runtime.execute_query("SELECT id FROM many WHERE token = $secret.my.attack");
    assert_eq!(ids(found), [last as i64]);
}
