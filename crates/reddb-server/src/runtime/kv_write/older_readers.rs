//! A reader keeps the value of a key that it started with, whatever writers do
//! to the key meanwhile (B-698).
use super::tests::{run_as, servers};
use super::*;
use crate::replication::ReplicationConfig;
use crate::runtime::execution_context::set_current_connection_id;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

const BEGIN: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ";

fn column(runtime: &RedDBRuntime, sql: &str, name: &str) -> Vec<Value> {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result
        .records
        .iter()
        .filter_map(|record| record.get(name).cloned())
        .filter(|value| *value != Value::Null)
        .collect()
}

/// What `connection` finds for the key `one`, in every way to read it.
fn check(runtime: &RedDBRuntime, connection: u64, expected: Option<i64>, when: &str) {
    set_current_connection_id(connection);
    let expected: Vec<Value> = expected.map(Value::Integer).into_iter().collect();
    for sql in [
        "SELECT value FROM pairs WHERE key = 'one'",
        "SELECT value FROM pairs WHERE key IN ('one', 'none')",
        "SELECT value FROM pairs WHERE value < 1000",
        "SELECT value FROM pairs WHERE value + 0 < 1000",
        "KV GET pairs.one",
    ] {
        assert_eq!(column(runtime, sql, "value"), expected, "{when}: {sql}");
    }
    let sql = "SELECT COUNT(*) AS n FROM pairs WHERE value < 1000";
    let count = column(runtime, sql, "n");
    assert_eq!(count, [Value::Integer(expected.len() as i64)], "{when}");
}

/// The stored rows of the key, visible or not.
fn stored(runtime: &RedDBRuntime, key: &str) -> usize {
    let rows = runtime.db().store().get_collection("pairs").expect("pairs");
    rows.query_all(|row| {
        let row = row.data.as_row().expect("row");
        row.get_field("key") == Some(&Value::text(key))
    })
    .len()
}

/// Cleans up until `rows` of the key are left, and once more.
fn clean(runtime: &RedDBRuntime, rows: usize, when: &str) {
    let store = runtime.db().store();
    for _ in 0..200 {
        store.remove_unread_replaced_rows().expect("clean up");
        if stored(runtime, "one") <= rows {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    store.remove_unread_replaced_rows().expect("clean up");
    assert_eq!(stored(runtime, "one"), rows, "{when}: stored rows");
}

/// Statements that change the key `one` from `n - 1` to `n`.
fn writes(n: i64) -> [Vec<String>; 6] {
    let before = n - 1;
    [
        vec![format!("KV PUT pairs.one = {n}")],
        vec![format!(
            "INSERT INTO pairs KV (key, value) VALUES ('one', {n})"
        )],
        vec![format!(
            "INSERT INTO pairs KV (key, value) VALUES ('two', {}), ('one', {n})",
            n + 1000
        )],
        vec!["KV INCR pairs.one BY 1".into()],
        vec![format!("KV CAS pairs.one EXPECT {before} SET {n}")],
        vec![
            "BEGIN".into(),
            format!("KV PUT pairs.one = {n}"),
            "COMMIT".into(),
        ],
    ]
}

fn open(path: &Path, replication: ReplicationConfig) -> RedDBRuntime {
    let options = crate::RedDBOptions::persistent(path)
        .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaSmall.selection())
        .expect("profile")
        .with_replication(replication);
    RedDBRuntime::with_options(options).expect("runtime")
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir(to).expect("folder");
    for entry in std::fs::read_dir(from).expect("read") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy");
        }
    }
}

#[test]
fn readers_of_different_values_keep_them_until_they_end() {
    for index in ["", "CREATE INDEX by_value ON pairs (value) USING BTREE"] {
        for (server, runtime) in servers() {
            if !index.is_empty() {
                run_as(1, &runtime, index).expect(index);
            }
            for kind in 0..writes(1).len() {
                let place = format!("{server}, {index}, {:?}", writes(1)[kind]);
                run_as(1, &runtime, "DELETE FROM pairs").expect("start empty");
                run_as(1, &runtime, "KV PUT pairs.two = 1000").expect("another key");
                run_as(1, &runtime, "KV PUT pairs.one = 0").expect("the key");
                for n in 1..=4 {
                    run_as(100 + n as u64, &runtime, BEGIN).expect(BEGIN);
                    for sql in &writes(n)[kind] {
                        run_as(1, &runtime, sql).expect(sql);
                    }
                    for reader in 1..=n {
                        let when = format!("{place}: reader {reader} after write {n}");
                        check(&runtime, 100 + reader as u64, Some(reader - 1), &when);
                    }
                    check(&runtime, 2, Some(n), &format!("{place}: after write {n}"));
                }
                let in_transaction = writes(1)[kind].len() > 1;
                let mut left = vec![1, 2, 3, 4];
                for ended in [3, 1, 4, 2] {
                    let end = ["COMMIT", "ROLLBACK"][ended as usize % 2];
                    run_as(100 + ended, &runtime, end).expect(end);
                    left.retain(|reader| *reader != ended);
                    let when = format!("{place}: without reader {ended}");
                    if !in_transaction {
                        clean(&runtime, 1 + left.len(), &when);
                    }
                    for reader in &left {
                        check(&runtime, 100 + reader, Some(*reader as i64 - 1), &when);
                    }
                    check(&runtime, 2, Some(4), &when);
                }
                assert_eq!(runtime.db().store().replaced_rows_kept(), 0, "{place}");
            }
        }
    }
}

/// The oldest writer that both readers do not see is the same open
/// transaction, so only the snapshots themselves tell their values apart.
#[test]
fn readers_with_the_same_horizon_keep_their_own_values() {
    for (server, runtime) in servers() {
        run_as(1, &runtime, "KV PUT pairs.one = 0").expect("the key");
        run_as(9, &runtime, "BEGIN").expect("open writer");
        run_as(9, &runtime, "KV PUT pairs.two = 1000").expect("open writer");
        for n in 1..=3 {
            run_as(100 + n as u64, &runtime, BEGIN).expect(BEGIN);
            let sql = format!("KV PUT pairs.one = {n}");
            run_as(1, &runtime, &sql).expect(&sql);
        }
        for n in 1..=3 {
            check(&runtime, 100 + n as u64, Some(n - 1), server);
        }
        // The writer needs the value 0 as well, it began first.
        run_as(9, &runtime, "ROLLBACK").expect("end");
        run_as(101, &runtime, "COMMIT").expect("end");
        clean(&runtime, 3, server);
        run_as(103, &runtime, "COMMIT").expect("end");
        clean(&runtime, 2, server);
        check(&runtime, 102, Some(1), server);
        run_as(102, &runtime, "COMMIT").expect("end");
        clean(&runtime, 1, server);
        check(&runtime, 2, Some(3), server);
    }
}

#[test]
fn readers_keep_a_key_that_is_deleted_and_stored_again() {
    for (server, runtime) in servers() {
        run_as(1, &runtime, "KV PUT pairs.one = 0").expect("the key");
        run_as(101, &runtime, BEGIN).expect(BEGIN);
        run_as(1, &runtime, "KV DELETE pairs.one").expect("delete");
        run_as(102, &runtime, BEGIN).expect(BEGIN);
        let all = |when: &str, now: Option<i64>| {
            check(&runtime, 101, Some(0), when);
            check(&runtime, 102, None, when);
            check(&runtime, 2, now, when);
        };
        all(&format!("{server}, deleted"), None);
        run_as(1, &runtime, "KV PUT pairs.one = 1").expect("again");
        all(&format!("{server}, stored again"), Some(1));
        clean(&runtime, 2, server);
        run_as(102, &runtime, "COMMIT").expect("end");
        clean(&runtime, 2, server);
        run_as(101, &runtime, "COMMIT").expect("end");
        clean(&runtime, 1, server);
        check(&runtime, 2, Some(1), server);
    }
}

/// Without readers nothing is kept, with one there is one more row for each
/// key that it reads, however often the keys change.
#[test]
fn many_replacements_keep_one_row_for_a_reader() {
    for (server, runtime) in servers() {
        run_as(1, &runtime, "KV PUT pairs.one = 0").expect("the key");
        for reader in [false, true] {
            if reader {
                run_as(101, &runtime, BEGIN).expect(BEGIN);
            }
            let first = if reader { 500 } else { 0 };
            for n in first..first + 490 {
                let sql = format!("KV PUT pairs.one = {n}");
                run_as(1, &runtime, &sql).expect(&sql);
                let rows = stored(&runtime, "one");
                // Rows of short statements in the background can come on top.
                assert!(rows <= 6, "{server}, reader {reader}, write {n}: {rows}");
            }
            clean(&runtime, 1 + usize::from(reader), server);
            check(&runtime, 2, Some(first + 489), server);
        }
        check(&runtime, 101, Some(489), server);
        run_as(101, &runtime, "COMMIT").expect("end");
        clean(&runtime, 1, server);
    }
}

#[test]
fn a_reader_and_its_value_survive_checkpoints_but_not_a_restart() {
    let directory = tempfile::tempdir().expect("directory");
    for (name, replication) in [
        ("alone", ReplicationConfig::standalone()),
        ("primary", ReplicationConfig::primary()),
    ] {
        let folder = directory.path().join(name);
        std::fs::create_dir(&folder).expect("folder");
        let killed = directory.path().join(format!("{name}-killed"));
        {
            let runtime = open(&folder.join("data.rdb"), replication.clone());
            runtime.execute_query("CREATE KV pairs").expect("catalog");
            for (n, checkpoint) in [(0, true), (1, false), (2, true), (3, true), (4, false)] {
                let sql = format!("KV PUT pairs.one = {n}");
                run_as(1, &runtime, &sql).expect(&sql);
                run_as(100 + n, &runtime, BEGIN).expect(BEGIN);
                if checkpoint {
                    runtime.checkpoint().expect("checkpoint");
                }
                for reader in 0..=n {
                    let when = format!("{name}: reader {reader} after write {n}");
                    check(&runtime, 100 + reader, Some(reader as i64), &when);
                }
            }
            copy_tree(&folder, &killed);
        }
        for (when, folder) in [("after a stop", &folder), ("after a kill", &killed)] {
            for turn in ["", ", again"] {
                let runtime = open(&folder.join("data.rdb"), replication.clone());
                let when = format!("{name} {when}{turn}");
                check(&runtime, 2, Some(4), &when);
                runtime.checkpoint().expect("checkpoint");
                check(&runtime, 2, Some(4), &when);
            }
        }
    }
}

#[test]
fn a_write_that_cannot_be_logged_changes_nothing_for_any_reader() {
    for (server, runtime) in servers() {
        run_as(1, &runtime, "KV PUT pairs.one = 0").expect("the key");
        run_as(101, &runtime, BEGIN).expect(BEGIN);
        run_as(1, &runtime, "KV PUT pairs.one = 1").expect("replaced");
        run_as(102, &runtime, BEGIN).expect(BEGIN);
        for kind in 0..5 {
            let place = format!("{server}, {:?}", writes(2)[kind]);
            let fails = &runtime.db().store().test_fail_deferred_wal_append;
            fails.store(true, Ordering::Release);
            let failed = run_as(1, &runtime, &writes(2)[kind][0]);
            let used = !fails.swap(false, Ordering::AcqRel);
            if used {
                assert!(failed.is_err(), "{place}: {failed:?}");
            } else {
                // It has another way to the log.
                failed.expect(&place);
                run_as(1, &runtime, "KV PUT pairs.one = 1").expect("back");
            }
            check(&runtime, 101, Some(0), &place);
            check(&runtime, 102, Some(1), &place);
            check(&runtime, 2, Some(1), &place);
        }
        for reader in [101, 102] {
            run_as(reader, &runtime, "COMMIT").expect("end");
        }
        clean(&runtime, 1, server);
        check(&runtime, 2, Some(1), server);
    }
}

/// A transaction that still reads a replaced row must not end it again: new
/// readers would find the key twice, or a deleted key once more.
#[test]
fn a_transaction_cannot_replace_a_row_that_another_write_ended() {
    let mine = [
        "KV PUT pairs.one = 7",
        "INSERT INTO pairs KV (key, value) VALUES ('one', 7)",
        "KV INCR pairs.one BY 7",
        "KV CAS pairs.one EXPECT 0 SET 7",
        "KV DELETE pairs.one",
    ];
    for (server, runtime) in servers() {
        for (other, now) in [
            ("KV PUT pairs.one = 1", Some(1)),
            ("KV DELETE pairs.one", None),
        ] {
            for sql in mine {
                let place = format!("{server}, {other}, {sql}");
                run_as(1, &runtime, "DELETE FROM pairs").expect("start empty");
                run_as(1, &runtime, "KV PUT pairs.one = 0").expect("the key");
                run_as(101, &runtime, BEGIN).expect(BEGIN);
                run_as(1, &runtime, other).expect(other);
                let error = run_as(101, &runtime, sql).expect_err(&place);
                assert!(error.to_string().contains("conflict"), "{place}: {error}");
                check(&runtime, 2, now, &place);
                run_as(101, &runtime, "ROLLBACK").expect("end");
                check(&runtime, 2, now, &place);
                clean(&runtime, usize::from(now.is_some()), &place);
            }
        }
    }
}

/// Readers and writers at the same time: every read finds every key once.
#[test]
fn no_read_misses_a_key_that_writers_replace() {
    const KEYS: usize = 8;
    let directory = tempfile::tempdir().expect("directory");
    let mut all = servers();
    let on_disk = open(
        &directory.path().join("data.rdb"),
        ReplicationConfig::primary(),
    );
    on_disk.execute_query("CREATE KV pairs").expect("catalog");
    all.push(("primary on disk", on_disk));
    for (server, runtime) in all {
        let names: Vec<_> = (0..KEYS).map(|key| format!("n{key}")).collect();
        for name in &names {
            run_as(1, &runtime, &format!("KV PUT pairs.{name} = 0")).expect("the key");
        }
        let stop = Arc::new(AtomicBool::new(false));
        let writers: Vec<_> = (0..3_u64)
            .map(|writer| {
                let (runtime, stop) = (runtime.clone(), Arc::clone(&stop));
                std::thread::spawn(move || {
                    let mut n = 0_usize;
                    while !stop.load(Ordering::SeqCst) {
                        let (a, b) = (n % KEYS, (n + 3) % KEYS);
                        let sql = match (n + writer as usize) % 4 {
                            0 => format!("KV PUT pairs.n{a} = {n}"),
                            1 => format!("KV INCR pairs.n{a} BY 1"),
                            2 => format!("INSERT INTO pairs KV (key, value) VALUES ('n{a}', {n})"),
                            _ => format!(
                                "INSERT INTO pairs KV (key, value) VALUES ('n{b}', {n}), ('n{a}', {n})"
                            ),
                        };
                        run_as(10 + writer, &runtime, &sql).expect(&sql);
                        n += 1;
                    }
                    n
                })
            })
            .collect();
        let readers: Vec<_> = (0..3_u64)
            .map(|reader| {
                let (runtime, names) = (runtime.clone(), names.clone());
                std::thread::spawn(move || {
                    set_current_connection_id(20 + reader);
                    let list = names.join("', '");
                    let queries = [
                        "SELECT key FROM pairs".to_string(),
                        "SELECT key FROM pairs WHERE value >= 0".to_string(),
                        format!("SELECT key FROM pairs WHERE key IN ('{list}')"),
                    ];
                    let expected: Vec<Value> = names
                        .iter()
                        .map(|name| Value::text(name.as_str()))
                        .collect();
                    for turn in 0..400 {
                        let sql = &queries[turn % queries.len()];
                        let mut found = column(&runtime, sql, "key");
                        found.sort_by_key(|value| format!("{value:?}"));
                        assert_eq!(found, expected, "read {turn}: {sql}");
                        let name = &names[turn % names.len()];
                        let sql = format!("SELECT value FROM pairs WHERE key = '{name}'");
                        assert_eq!(column(&runtime, &sql, "value").len(), 1, "{sql}");
                        let sql = format!("KV GET pairs.{name}");
                        assert_eq!(column(&runtime, &sql, "value").len(), 1, "{sql}");
                    }
                })
            })
            .collect();
        for _ in 0..3 {
            runtime.checkpoint().expect("checkpoint");
        }
        let failed: Vec<_> = readers
            .into_iter()
            .filter_map(|reader| reader.join().err())
            .collect();
        stop.store(true, Ordering::SeqCst);
        for writer in writers {
            assert!(writer.join().expect("writer") > 0);
        }
        assert!(failed.is_empty(), "{server}: a reader missed a key");
        let store = runtime.db().store();
        for _ in 0..200 {
            store.remove_unread_replaced_rows().expect("clean up");
            if store.replaced_rows_kept() == 0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        for name in &names {
            assert_eq!(stored(&runtime, name), 1, "{server}: {name}");
        }
    }
}

/// A replica gets the new row and the end of the earlier one together, and its
/// readers keep what they started with.
#[test]
fn readers_of_a_replica_keep_their_values() {
    use crate::replication::cdc::ChangeRecord;
    use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
    let directory = tempfile::tempdir().expect("directory");
    let primary = open(
        &directory.path().join("primary.rdb"),
        ReplicationConfig::primary(),
    );
    let folder = directory.path().join("replica");
    std::fs::create_dir(&folder).expect("folder");
    let replica = open(&folder.join("data.rdb"), ReplicationConfig::standalone());
    let position = std::cell::Cell::new(0);
    let follow = |sql: &str| {
        run_as(1, &primary, sql).expect(sql);
        let applier = LogicalChangeApplier::new(position.get());
        let log = primary.primary_replication().expect("primary");
        for (_, bytes) in log.wal_buffer.read_since(position.get(), usize::MAX) {
            let change = ChangeRecord::decode(&bytes).expect("record");
            applier
                .apply(&replica.db(), &change, ApplyMode::Replica)
                .expect("apply");
        }
        position.set(applier.last_applied_lsn());
    };
    follow("CREATE KV pairs");
    follow("KV PUT pairs.one = 0");
    // This reader makes the primary keep every row that it replaces.
    run_as(50, &primary, BEGIN).expect(BEGIN);
    let mut readers = vec![(100, Some(0))];
    run_as(100, &replica, BEGIN).expect(BEGIN);
    let mut now = Some(0);
    for step in 1..=7 {
        if step == 7 {
            follow("KV DELETE pairs.one");
            now = None;
        } else {
            for sql in &writes(step)[step as usize - 1] {
                follow(sql);
            }
            now = now.map(|_| step);
        }
        for (reader, value) in &readers {
            check(&replica, *reader, *value, &format!("step {step}"));
        }
        check(&primary, 2, now, &format!("primary, step {step}"));
        check(&replica, 2, now, &format!("replica, step {step}"));
        run_as(100 + step as u64, &replica, BEGIN).expect(BEGIN);
        readers.push((100 + step as u64, now));
    }
    check(&primary, 50, Some(0), "the reader of the primary");
    let sent = position.get();
    run_as(50, &primary, "COMMIT").expect("end");
    clean(&primary, stored(&primary, "one").min(1), "primary");
    // Taking the kept rows away is nothing that a replica has to know.
    let log = primary.primary_replication().expect("primary");
    assert!(log.wal_buffer.read_since(sent, usize::MAX).is_empty());
}
