//! `ALTER TABLE ... DROP COLUMN` removes the values from the rows.

use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// More than one commit of the statement.
const MANY: i64 = 2_500;

fn exec(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// The rows of `sql`, with the values as text.
fn rows(runtime: &RedDBRuntime, sql: &str, columns: &[&str]) -> Vec<Vec<Option<String>>> {
    let answer = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let value = |value: Option<&Value>| match value {
        None | Some(Value::Null) => None,
        Some(Value::Text(text)) => Some(text.to_string()),
        Some(Value::Integer(number)) => Some(number.to_string()),
        Some(other) => Some(format!("{other:?}")),
    };
    let records = answer.result.records.iter();
    records
        .map(|record| columns.iter().map(|name| value(record.get(name))).collect())
        .collect()
}

fn count(runtime: &RedDBRuntime, table: &str, condition: &str) -> String {
    let sql = format!("SELECT COUNT(*) AS n FROM {table} WHERE {condition}");
    rows(runtime, &sql, &["n"])[0][0].clone().expect("a count")
}

fn indexes(runtime: &RedDBRuntime, table: &str) -> Vec<String> {
    let mut names: Vec<_> = rows(runtime, &format!("SHOW INDEXES ON {table}"), &["name"])
        .into_iter()
        .filter_map(|row| row[0].clone())
        // Every table has entries of its own, such as `users::metadata-btree`.
        .filter(|name| !name.contains("::"))
        .collect();
    names.sort();
    names
}

/// No answer holds a value of the column, whichever way the rows were stored.
fn assert_gone(runtime: &RedDBRuntime, table: &str, count_of_rows: i64, when: &str) {
    let whole = runtime
        .execute_query(&format!("SELECT * FROM {table}"))
        .expect("rows");
    assert_eq!(whole.result.records.len(), count_of_rows as usize, "{when}");
    assert!(
        !format!("{:?}", whole.result.records).contains("secret"),
        "{when}"
    );
    for condition in [
        "phone IS NOT NULL",
        "phone = 'secret 1'",
        "phone LIKE 'sec%'",
    ] {
        assert_eq!(count(runtime, table, condition), "0", "{when}: {condition}");
    }
    let sql = format!("SELECT id, phone, name FROM {table} WHERE id IN (1, {count_of_rows})");
    let mut seen = rows(runtime, &sql, &["id", "phone", "name"]);
    seen.sort();
    let row = |id: i64| vec![Some(id.to_string()), None, Some(format!("name {id}"))];
    let mut expected = vec![row(1), row(count_of_rows)];
    expected.sort();
    assert_eq!(seen, expected, "{when}");
}

fn every_kind_of_file(test: impl Fn(&dyn Fn() -> RedDBOptions)) {
    let directory = tempfile::tempdir().expect("directory");
    let folder = directory.path().join("folder.rdb");
    test(&|| RedDBOptions::persistent(&folder));
    let file = directory.path().join("file.rdb");
    test(&|| RedDBOptions::embedded_single_file(&file).expect("options"));
}

#[test]
fn a_dropped_column_takes_its_values_along() {
    every_kind_of_file(|options| {
        let runtime = RedDBRuntime::with_options(options()).expect("runtime");
        exec(
            &runtime,
            "CREATE TABLE users (id INT PRIMARY KEY, phone TEXT, name TEXT)",
        );
        exec(&runtime, "CREATE INDEX by_name ON users (name)");
        exec(&runtime, "CREATE INDEX by_phone ON users (phone)");
        exec(&runtime, "CREATE INDEX by_both ON users (name, phone)");
        // One row alone and many together are stored in different ways.
        exec(
            &runtime,
            "INSERT INTO users (id, phone, name) VALUES (1, 'secret 1', 'name 1')",
        );
        let many: Vec<_> = (2..=MANY)
            .map(|id| format!("({id}, 'secret {id}', 'name {id}')"))
            .collect();
        exec(
            &runtime,
            &format!(
                "INSERT INTO users (id, phone, name) VALUES {}",
                many.join(", ")
            ),
        );
        exec(
            &runtime,
            "UPDATE users SET phone = 'secret again' WHERE id = 3",
        );
        exec(&runtime, "ALTER TABLE users DROP COLUMN phone");
        assert_gone(&runtime, "users", MANY, "at once");
        assert_eq!(indexes(&runtime, "users"), ["__pk_idx_users", "by_name"]);
        assert_eq!(count(&runtime, "users", "name = 'name 7'"), "1");
        drop(runtime);

        let runtime = RedDBRuntime::with_options(options()).expect("runtime");
        assert_gone(&runtime, "users", MANY, "after a restart");
        assert_eq!(indexes(&runtime, "users"), ["__pk_idx_users", "by_name"]);

        // A new column with the name starts empty, also in an index.
        exec(&runtime, "ALTER TABLE users ADD COLUMN phone TEXT");
        exec(&runtime, "CREATE INDEX by_phone ON users (phone)");
        assert_gone(&runtime, "users", MANY, "with a new column");
        exec(&runtime, "UPDATE users SET phone = 'secret 1' WHERE id = 9");
        let sql = "SELECT id FROM users WHERE phone = 'secret 1'";
        assert_eq!(rows(&runtime, sql, &["id"]), [[Some("9".to_string())]]);
    });
}

#[test]
fn a_new_column_with_a_default_gives_every_row_the_default() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE t (id INT, state TEXT)",
        "INSERT INTO t (id, state) VALUES (1, 'old')",
        "INSERT INTO t (id, state) VALUES (2, 'old'), (3, 'old')",
        "ALTER TABLE t DROP COLUMN state",
        "ALTER TABLE t ADD COLUMN state TEXT DEFAULT 'new'",
    ] {
        exec(&runtime, sql);
    }
    assert_eq!(count(&runtime, "t", "state = 'new'"), "3");
}

#[test]
fn a_dropped_key_no_longer_refuses_a_row() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT)",
        "INSERT INTO t (id, name) VALUES (1, 'a')",
        "ALTER TABLE t DROP COLUMN id",
        "ALTER TABLE t ADD COLUMN id INT",
        "INSERT INTO t (id, name) VALUES (1, 'b')",
        "INSERT INTO t (id, name) VALUES (1, 'c')",
    ] {
        exec(&runtime, sql);
    }
    assert_eq!(count(&runtime, "t", "id = 1"), "2");
    // A table can also lose its only column.
    for sql in [
        "CREATE TABLE one (v TEXT)",
        "INSERT INTO one (v) VALUES ('a'), ('b')",
        "ALTER TABLE one DROP COLUMN v",
        "ALTER TABLE one ADD COLUMN v TEXT",
    ] {
        exec(&runtime, sql);
    }
    assert_eq!(count(&runtime, "one", "v IS NULL"), "2");
}

/// An earlier version left the values of a dropped column in the rows. Then the
/// table has no such column, but the rows do.
#[test]
fn the_values_of_a_column_that_was_dropped_before_can_be_removed() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE users (id INT, name TEXT)",
        "INSERT INTO users (id, name, phone) VALUES (1, 'name 1', 'secret 1')",
        "INSERT INTO users (id, name) VALUES (2, 'name 2')",
    ] {
        exec(&runtime, sql);
    }
    assert_eq!(count(&runtime, "users", "phone = 'secret 1'"), "1");
    exec(&runtime, "ALTER TABLE users DROP COLUMN phone");
    assert_gone(&runtime, "users", 2, "dropped again");
}

#[test]
fn the_statement_waits_for_an_open_transaction() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    exec(&runtime, "CREATE TABLE t (id INT, v TEXT)");
    exec(&runtime, "INSERT INTO t (id, v) VALUES (1, 'a')");
    set_current_connection_id(41);
    exec(&runtime, "BEGIN");
    exec(&runtime, "INSERT INTO t (id, v) VALUES (2, 'b')");
    // The transaction itself can't drop the column of its own row.
    let refused = runtime.execute_query("ALTER TABLE t DROP COLUMN v");
    assert!(refused.is_err());
    assert_eq!(count(&runtime, "t", "v IS NOT NULL"), "2");
    std::thread::scope(|scope| {
        let dropped = scope.spawn(|| {
            set_current_connection_id(42);
            exec(&runtime, "ALTER TABLE t DROP COLUMN v");
        });
        std::thread::sleep(Duration::from_millis(300));
        assert!(!dropped.is_finished());
        exec(&runtime, "COMMIT");
        dropped.join().expect("drop column");
    });
    assert_eq!(count(&runtime, "t", "v IS NULL"), "2");
    clear_current_connection_id();
}

/// Writers go on while the values are removed. No write gets lost, and no new
/// version of a row brings an old value back.
#[test]
fn the_table_can_be_written_in_the_meantime() {
    const ROWS: i64 = 20_000;
    let directory = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(directory.path().join("t.rdb"));
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    exec(
        &runtime,
        "CREATE TABLE t (id INT PRIMARY KEY, phone TEXT, n INT)",
    );
    for block in 0..ROWS / 1_000 {
        let rows: Vec<_> = (block * 1_000..(block + 1) * 1_000)
            .map(|id| format!("({id}, 'secret {id}', 0)"))
            .collect();
        let rows = rows.join(", ");
        exec(
            &runtime,
            &format!("INSERT INTO t (id, phone, n) VALUES {rows}"),
        );
    }
    let done = AtomicBool::new(false);
    let (updated, added, kept) = std::thread::scope(|scope| {
        // Changes rows from the end, which come last.
        let updates = scope.spawn(|| {
            set_current_connection_id(61);
            let mut updated = 0;
            while !done.load(Ordering::Relaxed) && updated < ROWS / 2 {
                updated += 1;
                let id = ROWS - updated;
                exec(&runtime, &format!("UPDATE t SET n = 1 WHERE id = {id}"));
            }
            updated
        });
        let inserts = scope.spawn(|| {
            set_current_connection_id(62);
            let mut added = 0;
            while !done.load(Ordering::Relaxed) {
                let id = ROWS + added;
                exec(&runtime, &format!("INSERT INTO t (id, n) VALUES ({id}, 2)"));
                added += 1;
            }
            added
        });
        // Every second transaction is rolled back.
        let transactions = scope.spawn(|| {
            set_current_connection_id(63);
            let (mut id, mut kept) = (0, 0);
            while !done.load(Ordering::Relaxed) && id < ROWS / 2 {
                exec(&runtime, "BEGIN");
                exec(&runtime, &format!("UPDATE t SET n = 3 WHERE id = {id}"));
                std::thread::sleep(Duration::from_millis(3));
                if id % 2 == 0 {
                    exec(&runtime, "COMMIT");
                    kept += 1;
                } else {
                    exec(&runtime, "ROLLBACK");
                }
                id += 1;
                std::thread::sleep(Duration::from_millis(3));
            }
            kept
        });
        set_current_connection_id(64);
        let dropped = runtime.execute_query("ALTER TABLE t DROP COLUMN phone");
        done.store(true, Ordering::Relaxed);
        dropped.expect("drop column");
        let updated = updates.join().expect("updates");
        let added = inserts.join().expect("inserts");
        (updated, added, transactions.join().expect("transactions"))
    });
    assert_eq!(count(&runtime, "t", "phone IS NOT NULL"), "0");
    let whole = runtime.execute_query("SELECT * FROM t").expect("rows");
    assert!(!format!("{:?}", whole.result.records).contains("secret"));
    assert_eq!(count(&runtime, "t", "n = 1"), updated.to_string());
    assert_eq!(count(&runtime, "t", "n = 2"), added.to_string());
    assert_eq!(count(&runtime, "t", "n = 3"), kept.to_string());
    assert_eq!(count(&runtime, "t", "id >= 0"), (ROWS + added).to_string());
    exec(&runtime, "ALTER TABLE t ADD COLUMN phone TEXT");
    assert_eq!(count(&runtime, "t", "phone IS NOT NULL"), "0");
    clear_current_connection_id();
}

#[test]
fn the_name_can_be_used_again_after_the_values_are_gone() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let both = "ALTER TABLE t DROP COLUMN v, ADD COLUMN v INT";
    exec(&runtime, "CREATE TABLE t (id INT, v TEXT)");
    // Without values one statement can do both.
    exec(&runtime, both);
    exec(&runtime, "INSERT INTO t (id, v) VALUES (1, 7)");
    let error = runtime.execute_query(both).expect_err(both).to_string();
    assert!(error.contains("statement of its own"), "{error}");
    assert_eq!(count(&runtime, "t", "v = 7"), "1");
    exec(&runtime, "ALTER TABLE t DROP COLUMN v");
    exec(&runtime, "ALTER TABLE t ADD COLUMN v INT");
    assert_eq!(count(&runtime, "t", "v IS NULL"), "1");
    // A refused statement leaves nothing behind.
    exec(&runtime, "INSERT INTO t (id, v) VALUES (2, 8)");
    let refused = "ALTER TABLE t DROP COLUMN v, ALTER COLUMN missing DROP DEFAULT";
    runtime.execute_query(refused).expect_err(refused);
    exec(&runtime, "CREATE INDEX by_v ON t (v)");
    assert_eq!(count(&runtime, "t", "v = 8"), "1");
}

#[test]
fn a_column_that_a_rule_of_the_table_reads_stays() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE notes (id INT, owner TEXT, state TEXT, extra TEXT)",
        "INSERT INTO notes (id, owner, state, extra) VALUES (1, 'ann', 'open', 'x')",
        "CREATE POLICY own ON notes USING (owner IS NULL OR owner = CURRENT_USER())",
        "CREATE TABLE tasks (id INT, note INT)",
        "CREATE POLICY open_notes ON tasks USING (note IN (SELECT id FROM notes WHERE state = 'open'))",
        "CREATE TABLE blocked (note INT)",
        "INSERT INTO blocked (note) VALUES (7)",
        "CREATE POLICY not_blocked ON tasks USING (note NOT IN (SELECT * FROM blocked))",
        "CREATE TABLE bills (id INT, org TEXT) TENANT BY (org)",
        "INSERT INTO bills (id, org) VALUES (1, 'acme')",
    ] {
        exec(&runtime, sql);
    }
    for (table, column) in [
        ("notes", "owner"),
        ("notes", "state"),
        ("blocked", "note"),
        ("bills", "org"),
    ] {
        let sql = format!("ALTER TABLE {table} DROP COLUMN {column}");
        let error = runtime.execute_query(&sql).expect_err(&sql).to_string();
        assert!(error.contains("is used by"), "{sql}: {error}");
    }
    assert_eq!(count(&runtime, "notes", "owner = 'ann'"), "1");
    exec(&runtime, "ALTER TABLE notes DROP COLUMN extra");
    exec(&runtime, "DROP POLICY own ON notes");
    exec(&runtime, "ALTER TABLE notes DROP COLUMN owner");
    assert_eq!(count(&runtime, "notes", "owner IS NULL"), "1");
}
