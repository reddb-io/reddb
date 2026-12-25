//! Reads through an index and the list of closed row versions (B-715). Every
//! answer is compared with a full read of the same snapshot, and each test says
//! which way the read has to go.

use super::closed_rows::LISTED_READS;
use super::impl_dml_batch::{FAIL_INDEX_ENTRY, UPDATE_COMMITTED};
use super::transaction_index_tests::{first_rows, Server, SETUPS};
use super::transaction_writers_tests::rows;
use std::sync::mpsc::channel;
use std::time::Duration;

/// The ids that match, and whether the list was used.
fn read(server: &Server, connection: u64, condition: &str) -> (Vec<i64>, bool) {
    let before = LISTED_READS.get();
    let found = rows(server, connection, condition);
    let listed = LISTED_READS.get() > before;
    let full = condition.replace("id ", "id + 0 ").replace("v ", "v + 0 ");
    assert_eq!(found, rows(server, connection, &full), "{condition}");
    (found.into_iter().map(|row| row.0).collect(), listed)
}

/// The rows with `v = 5`, in the ways an index can find them. A HASH index has
/// no order, so a range reads the table there.
fn check_five(server: &Server, connection: u64, expected: &[i64], listed: bool, step: &str) {
    for (condition, is_range) in [
        ("v = 5", false),
        ("v >= 5 AND v < 6", true),
        ("v = 5 AND owner < 9", false),
    ] {
        let listed = listed && !(is_range && step.starts_with("HASH"));
        assert_eq!(
            read(server, connection, condition),
            (expected.to_vec(), listed),
            "{step}: {condition}"
        );
    }
    // Without `v = 5` the row can still be there with another value.
    let (found, by_list) = read(server, connection, "id = 5");
    assert!(!expected.contains(&5) || found == [5], "{step}: {found:?}");
    assert_eq!(by_list, listed, "{step}: id = 5");
}

#[test]
fn an_old_snapshot_finds_the_closed_rows_through_an_index() {
    for (method, on_disk) in SETUPS {
        let server = Server::start(method, on_disk);
        let check = |expected: &[i64], step: &str| {
            let step = format!("{method}, on disk: {on_disk}: {step}");
            check_five(&server, 1, expected, true, &step);
        };
        let first = first_rows(5);
        server.run(3, "BEGIN");
        server.run(3, "UPDATE items SET v = 50 WHERE id = 65");
        server.run(1, "BEGIN");
        check(&first, "an open UPDATE");
        server.run(3, "DELETE FROM items WHERE id = 95");
        server.run(2, "UPDATE items SET v = 50 WHERE id = 5");
        server.run(2, "UPDATE items SET owner = owner + 1 WHERE id = 5");
        server.run(2, "DELETE FROM items WHERE id = 35");
        check(&first, "others changed it");
        server.run(3, "COMMIT");
        check(&first, "they are done");
        server.checkpoint();
        check(&first, "after a checkpoint");
        server.runtime.try_reclaim_history_tick();
        check(&first, "after a cleanup");

        // The transaction's own rows.
        let before = LISTED_READS.get();
        assert_eq!(
            server.run(1, "UPDATE items SET v = 6 WHERE id = 125"),
            1,
            "{method}"
        );
        assert!(
            LISTED_READS.get() > before,
            "{method}, on disk: {on_disk}: the target of an UPDATE was looked for in the table"
        );
        server.run(1, "SAVEPOINT s");
        server.run(1, "UPDATE items SET v = 6 WHERE v = 5 AND id > 200");
        let own: Vec<i64> = first
            .iter()
            .copied()
            .filter(|id| *id != 125 && *id <= 200)
            .collect();
        check(&own, "own changes");
        server.run(1, "ROLLBACK TO SAVEPOINT s");
        let own: Vec<i64> = first.iter().copied().filter(|id| *id != 125).collect();
        check(&own, "a part of them undone");
        server.run(1, "ROLLBACK");

        server.run(1, "BEGIN");
        let now: Vec<i64> = first
            .iter()
            .copied()
            .filter(|id| ![5, 35, 65, 95].contains(id))
            .collect();
        check_five(&server, 1, &now, false, "nobody changes the table");
        server.run(1, "COMMIT");
    }
}

#[test]
fn an_undone_change_is_found_once() {
    for (method, on_disk) in SETUPS {
        for end in ["ROLLBACK", "ROLLBACK TO SAVEPOINT s"] {
            let server = Server::start(method, on_disk);
            let step = format!("{method}, on disk: {on_disk}, {end}");
            server.run(2, "BEGIN");
            server.run(2, "SAVEPOINT s");
            server.run(2, "UPDATE items SET v = 5 WHERE v = 6");
            server.run(2, "UPDATE items SET owner = 7 WHERE v = 5");
            server.run(2, "DELETE FROM items WHERE id = 5");
            server.run(1, "BEGIN");
            check_five(&server, 1, &first_rows(5), true, &step);
            server.run(2, end);
            check_five(&server, 1, &first_rows(5), true, &step);
            server.run(1, "COMMIT");
            let _ = server.try_run(2, "ROLLBACK");
        }
    }
}

/// One UPDATE closes more versions than the list keeps. A snapshot from before
/// reads the table, a snapshot from after uses the index.
#[test]
fn a_change_of_the_whole_table_is_not_listed() {
    for (method, on_disk) in SETUPS {
        let server = Server::start(method, on_disk);
        let step = format!("{method}, on disk: {on_disk}");
        let values: Vec<String> = (1_000..6_000)
            .map(|id| format!("({id}, {}, 1)", 100 + id))
            .collect();
        server.run(
            1,
            &format!(
                "INSERT INTO items (id, v, owner) VALUES {}",
                values.join(", ")
            ),
        );
        if on_disk {
            server.checkpoint();
        }
        server.run(1, "BEGIN");
        assert_eq!(read(&server, 1, "v = 5").0, first_rows(5));
        assert_eq!(server.run(2, "UPDATE items SET owner = owner + 1"), 5_300);
        check_five(&server, 1, &first_rows(5), false, &step);

        server.run(3, "BEGIN");
        assert_eq!(read(&server, 3, "v = 5").0, first_rows(5));
        server.run(2, "UPDATE items SET v = 50 WHERE id = 35");
        check_five(&server, 3, &first_rows(5), true, &step);
        check_five(&server, 1, &first_rows(5), false, &step);
        server.run(1, "COMMIT");
        server.run(3, "COMMIT");
    }
}

/// An UPDATE without a transaction commits first and adds the entries of the
/// new version then. A snapshot from in between sees the new version.
#[test]
fn a_new_version_is_found_before_its_index_entry_is_there() {
    for (method, on_disk) in SETUPS {
        let server = Server::start(method, on_disk);
        let step = format!("{method}, on disk: {on_disk}");
        server.run(1, "BEGIN");
        assert_eq!(read(&server, 1, "v = 5").0, first_rows(5));
        let (paused, is_paused) = channel();
        let (go_on, may_go_on) = channel::<()>();
        std::thread::scope(|scope| {
            let server = &server;
            scope.spawn(move || {
                UPDATE_COMMITTED.set(Some(Box::new(move || {
                    paused.send(()).expect("test waits");
                    let _ = may_go_on.recv_timeout(Duration::from_secs(20));
                })));
                server.run(2, "UPDATE items SET v = 5 WHERE id = 6");
            });
            is_paused
                .recv_timeout(Duration::from_secs(20))
                .expect("the UPDATE is committed");
            server.run(3, "BEGIN");
            let mut now = first_rows(5);
            now.insert(1, 6);
            assert_eq!(read(server, 3, "v = 5").0, now, "{step}: new snapshot");
            assert_eq!(read(server, 3, "id = 6").0, [6], "{step}: new snapshot");
            check_five(server, 1, &first_rows(5), true, &step);
            let _ = go_on.send(());
        });
        assert_eq!(read(&server, 3, "v = 5").0.len(), 11, "{step}");
        server.run(3, "COMMIT");
        server.run(1, "COMMIT");
    }
}

#[test]
fn an_emptied_table_is_not_read_through_the_list() {
    for (method, on_disk) in SETUPS {
        let server = Server::start(method, on_disk);
        server.run(1, "BEGIN");
        assert_eq!(read(&server, 1, "v = 5").0, first_rows(5));
        server.run(2, "UPDATE items SET v = 50 WHERE id = 5");
        server.run(2, "TRUNCATE TABLE items");
        // `read` compares it with the full read.
        read(&server, 1, "v = 5");
        server.run(2, "INSERT INTO items (id, v, owner) VALUES (5, 5, 1)");
        read(&server, 1, "v = 5");
        server.run(1, "COMMIT");
        assert_eq!(read(&server, 1, "v = 5").0, [5], "{method}: {on_disk}");
    }
}

/// The new version of a stored UPDATE has no index entries, and its statement
/// reports an error. Nobody may look for rows in these indexes then.
#[test]
fn an_index_that_lacks_a_stored_row_is_not_used() {
    for (method, on_disk) in SETUPS {
        let server = Server::start(method, on_disk);
        let step = format!("{method}, on disk: {on_disk}");
        server.run(2, "BEGIN");
        server.run(2, "UPDATE items SET v = 50 WHERE id = 65");
        FAIL_INDEX_ENTRY.set(true);
        let error = server.try_run(1, "UPDATE items SET v = 5 WHERE id IN (6, 7)");
        assert!(error.is_err(), "{step}");
        server.run(1, "BEGIN");
        let mut now = first_rows(5);
        now.splice(1..1, [6, 7]);
        for _ in 0..2 {
            assert_eq!(read(&server, 1, "v = 5"), (now.clone(), false), "{step}");
            // The list of unusable indexes is made again.
            server.runtime.refresh_runtime_index_queryability();
        }
        server.run(1, "COMMIT");
        server.run(2, "ROLLBACK");
        now.push(300);
        server.run(1, "INSERT INTO items (id, v, owner) VALUES (300, 5, 1)");
        assert_eq!(read(&server, 1, "v = 5").0, now, "{step}: later");
    }
}

/// The row matches the index and its secret can't be read. A full read reports
/// that, so a read with the list does too.
#[test]
fn an_error_in_a_candidate_is_an_error_of_the_query() {
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use reddb_types::Value;

    let runtime = crate::RedDBRuntime::with_options(
        crate::RedDBOptions::in_memory().with_memory_budget(128 * 1024),
    )
    .expect("runtime");
    let auth = std::sync::Arc::new(crate::auth::AuthStore::new(
        crate::auth::AuthConfig::default(),
    ));
    auth.ensure_vault_secret_key();
    let key = auth.vault_secret_key().expect("key");
    runtime.set_auth_store(auth);
    // Small when it is stored, and larger than the memory limit when read.
    let encoded = Value::text("x".repeat(512 * 1024)).to_bytes();
    let nonce = [7u8; 12];
    let mut secret = nonce.to_vec();
    secret.extend(crate::crypto::aes_gcm::aes256_gcm_encrypt(
        &key,
        &nonce,
        b"reddb.secret.value",
        &encoded,
    ));
    let run = |connection: u64, sql: &str, values: &[Value]| {
        set_current_connection_id(71_900 + connection);
        let result = runtime.execute_query_with_params(sql, values);
        clear_current_connection_id();
        result
    };
    for sql in [
        "CREATE TABLE sealed (id INTEGER, v INTEGER, note SECRET)",
        "CREATE INDEX sealed_v ON sealed (v)",
    ] {
        run(1, sql, &[]).expect(sql);
    }
    run(
        1,
        "INSERT INTO sealed (id, v, note) VALUES (1, 5, $1), (2, 6, $1)",
        &[Value::Secret(secret)],
    )
    .expect("rows");
    let query = "SELECT id FROM sealed WHERE v = 5 AND note IN ('x', 'y')";
    run(1, "BEGIN", &[]).expect("BEGIN");
    for listed in [false, true] {
        let before = LISTED_READS.get();
        let error = run(1, query, &[]).expect_err(query).to_string();
        assert!(error.contains("read memory limit"), "{error}");
        assert_eq!(LISTED_READS.get() > before, listed, "{query}");
        run(2, "UPDATE sealed SET v = 7 WHERE id = 2", &[]).expect("UPDATE");
    }
    run(1, "COMMIT", &[]).expect("COMMIT");
}

/// Counts and sums take the rows of the index and the list, too.
#[test]
fn an_aggregate_uses_the_list_beside_writers() {
    let answer = |server: &Server, connection: u64, sql: &str| {
        let before = LISTED_READS.get();
        let result = server.try_run(connection, sql).expect(sql).result;
        let rows: Vec<String> = result
            .records
            .iter()
            .map(|row| {
                let values: Vec<_> = result.columns.iter().map(|name| row.get(name)).collect();
                format!("{values:?}")
            })
            .collect();
        (rows, LISTED_READS.get() > before)
    };
    for (method, on_disk) in SETUPS {
        let server = Server::start(method, on_disk);
        let check = |connection: u64, step: &str| {
            for (columns, end) in [
                ("COUNT(*) AS n", ""),
                (
                    "COUNT(*) AS n, SUM(id) AS s, MIN(id) AS a, MAX(id) AS b, AVG(owner) AS m",
                    "",
                ),
                ("COUNT(DISTINCT owner) AS n", ""),
                ("owner, COUNT(*) AS n", " GROUP BY owner ORDER BY owner"),
                (
                    "owner, SUM(id) AS n",
                    " GROUP BY owner HAVING COUNT(*) > 0 ORDER BY owner",
                ),
            ] {
                let sql = |v: &str| format!("SELECT {columns} FROM items WHERE {v} = 5{end}");
                let (listed, by_list) = answer(&server, connection, &sql("v"));
                let (full, by_table) = answer(&server, connection, &sql("v + 0"));
                let step = format!("{method}, on disk: {on_disk}: {step}: {}", sql("v"));
                assert!(by_list, "{step}");
                assert!(!by_table, "{step}");
                assert!(!full.is_empty(), "{step}");
                assert_eq!(listed, full, "{step}");
            }
        };
        server.run(3, "BEGIN");
        server.run(3, "UPDATE items SET v = 50 WHERE id = 65");
        check(1, "beside an open UPDATE");
        server.run(1, "BEGIN");
        server.run(2, "UPDATE items SET v = 50 WHERE id = 5");
        server.run(2, "UPDATE items SET v = 5 WHERE id = 6");
        server.run(2, "DELETE FROM items WHERE id = 35");
        server.run(2, "INSERT INTO items (id, v, owner) VALUES (900000, 5, 1)");
        check(1, "with an old snapshot");
        check(2, "with a new one");
        server.run(3, "COMMIT");
        check(1, "all of them done");
        server.run(1, "UPDATE items SET v = 5 WHERE id = 7");
        server.run(1, "DELETE FROM items WHERE id = 95");
        check(1, "own changes");
        server.run(1, "ROLLBACK");
    }
}

/// A client can't tell which way its answer came: the same columns, the same
/// values and, with ORDER BY, the same order.
#[test]
fn an_answer_with_the_list_looks_like_that_of_a_full_read() {
    let answer = |server: &Server, sql: &str| {
        let before = LISTED_READS.get();
        let result = server.try_run(1, sql).expect(sql).result;
        let mut rows: Vec<String> = result
            .records
            .iter()
            .map(|row| {
                let values: Vec<_> = result.columns.iter().map(|name| row.get(name)).collect();
                format!("{values:?}")
            })
            .collect();
        if !sql.contains("ORDER BY") {
            rows.sort_unstable();
        }
        ((result.columns, rows), LISTED_READS.get() > before)
    };
    for (method, on_disk) in SETUPS {
        let server = Server::start(method, on_disk);
        server.run(1, "BEGIN");
        assert_eq!(read(&server, 1, "v = 5").0, first_rows(5));
        server.run(2, "UPDATE items SET v = 50 WHERE id = 5");
        server.run(2, "DELETE FROM items WHERE id = 35");
        for (columns, end) in [
            ("*", ""),
            ("id", ""),
            ("v AS w, id, org", ""),
            ("owner + 1 AS next, id", ""),
            ("*", " ORDER BY id DESC"),
            ("org, id", " ORDER BY id LIMIT 3 OFFSET 1"),
        ] {
            let sql = |v: &str| format!("SELECT {columns} FROM items WHERE {v} = 5{end}");
            let (listed, by_list) = answer(&server, &sql("v"));
            let (full, by_table) = answer(&server, &sql("v + 0"));
            let step = format!("{method}, on disk: {on_disk}: {}", sql("v"));
            // A calculated column always takes the full read here.
            assert_eq!(by_list, !columns.contains('+'), "{step}");
            assert!(!by_table, "{step}");
            assert!(!full.1.is_empty(), "{step}");
            assert_eq!(listed, full, "{step}");
        }
        server.run(1, "COMMIT");
    }
}
