use super::*;
use crate::replication::ReplicationConfig;
use crate::RedDBOptions;
use reddb_types::Value;

const MIB: u64 = 1024 * 1024;
const LIMIT: u64 = 1000 * MIB;

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn refused(runtime: &RedDBRuntime, sql: &str) {
    let error = match runtime.execute_query(sql) {
        Ok(_) => panic!("{sql}: accepted"),
        Err(error) => error.to_string(),
    };
    assert!(error.contains(AT_MEMORY_LIMIT), "{sql}: {error}");
}

fn count(runtime: &RedDBRuntime, table: &str) -> usize {
    let sql = format!("SELECT id FROM {table}");
    let result = runtime.execute_query(&sql).expect("read at the limit");
    result.result.records.len()
}

/// Pretend that the server uses `percent` of its limit.
fn use_memory(runtime: &RedDBRuntime, percent: u64) {
    runtime
        .inner
        .memory_line
        .pretend((LIMIT / 100 * percent, LIMIT));
}

fn primary(path: &std::path::Path) -> RedDBOptions {
    RedDBOptions::persistent(path.join("data.rdb")).with_replication(ReplicationConfig::primary())
}

const SETUP: [&str; 8] = [
    "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
    "INSERT INTO t (id, n) VALUES (1, 1), (2, 2), (3, 3)",
    "CREATE DOCUMENT docs",
    "CREATE VECTOR vecs DIM 2",
    "CREATE GRAPH net",
    "INSERT INTO net NODE (label, name) VALUES ('ana', 'Ana')",
    "CREATE QUEUE jobs",
    "CREATE KV cache",
];

const GROWTH: [&str; 10] = [
    "INSERT INTO t (id, n) VALUES (4, 4)",
    "INSERT INTO t (id, n) VALUES (4, 4), (5, 5)",
    "UPDATE t SET n = 9 WHERE id = 1",
    "CREATE INDEX by_n ON t (n)",
    "INSERT INTO docs DOCUMENT VALUES ({\"a\":1})",
    "INSERT INTO vecs VECTOR (embedding, content) VALUES ([1.0, 0.0], 'a')",
    "INSERT INTO net NODE (label, name) VALUES ('bob', 'Bob')",
    "QUEUE PUSH jobs 'one'",
    "KV PUT cache.a = 'b'",
    "UPDATE t SET n = n + 1 WHERE id = 1",
];

#[test]
fn a_primary_at_its_limit_refuses_growth_and_still_reads_and_deletes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = RedDBRuntime::with_options(primary(dir.path())).expect("runtime");
    assert!(runtime.keeps_rows_in_memory() && runtime.may_refuse_growth());
    for sql in SETUP {
        run(&runtime, sql);
    }

    use_memory(&runtime, LINE_PERCENT);
    for sql in GROWTH {
        refused(&runtime, sql);
    }
    assert_eq!(count(&runtime, "t"), 3, "nothing changed");
    run(&runtime, "SELECT n, COUNT(*) FROM t GROUP BY n ORDER BY n");
    run(&runtime, "DELETE FROM t WHERE id = 3");
    run(&runtime, "VACUUM");
    assert_eq!(count(&runtime, "t"), 2);
    let seen = runtime.memory_line().expect("measured");
    assert!(seen.refuses && seen.refused_total >= GROWTH.len() as u64);

    // A little below the line is not enough to start again.
    use_memory(&runtime, RESUME_PERCENT);
    refused(&runtime, GROWTH[0]);
    use_memory(&runtime, RESUME_PERCENT - 1);
    for sql in GROWTH {
        // Two of them write the same row.
        if sql != GROWTH[1] {
            run(&runtime, sql);
        }
    }
    assert_eq!(count(&runtime, "t"), 3);
    assert!(!runtime.memory_line().expect("measured").refuses);
}

/// It has no replication, but its rows can't leave the memory either.
#[test]
fn a_server_without_a_data_file_refuses_a_short_update_too() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    assert!(runtime.primary_replication().is_none() && runtime.keeps_rows_in_memory());
    for sql in SETUP {
        run(&runtime, sql);
    }
    let one = |runtime: &RedDBRuntime| {
        let result = runtime
            .execute_query("SELECT n FROM t WHERE id = 1")
            .expect("read at the limit");
        result.result.records[0].get("n").cloned()
    };
    // The first statement takes the short way below the line.
    let sql = "UPDATE t SET n = n + 1 WHERE id = 1";
    run(&runtime, sql);
    assert_eq!(one(&runtime), Some(Value::Integer(2)));

    use_memory(&runtime, LINE_PERCENT);
    refused(&runtime, sql);
    refused(&runtime, "UPDATE t SET n = 9 WHERE id = 1");
    assert_eq!(one(&runtime), Some(Value::Integer(2)), "nothing changed");
    use_memory(&runtime, RESUME_PERCENT - 1);
    run(&runtime, sql);
    assert_eq!(one(&runtime), Some(Value::Integer(3)));
}

#[test]
fn the_line_leaves_a_server_alone_that_keeps_its_rows_on_disk() {
    let dir = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(dir.path().join("data.rdb"));
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    assert!(!runtime.keeps_rows_in_memory());
    use_memory(&runtime, 100);
    for sql in SETUP.into_iter().chain([GROWTH[0], GROWTH[2], GROWTH[3]]) {
        run(&runtime, sql);
    }
    assert_eq!(runtime.memory_line(), None, "it doesn't even measure");
}

#[test]
fn a_replica_does_not_refuse_what_its_primary_sends() {
    let dir = tempfile::tempdir().expect("tempdir");
    let replica = ReplicationConfig::replica("http://127.0.0.1:1");
    let options = RedDBOptions::persistent(dir.path().join("data.rdb"))
        .with_replication(replica)
        .with_replica_loop_enabled(false);
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    use_memory(&runtime, 100);
    runtime
        .check_memory_line("t", MIB)
        .expect("a replica follows");
}

#[test]
fn a_statement_must_fit_into_the_rest() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    use_memory(&runtime, LINE_PERCENT - 10);
    let check = |growth| runtime.check_memory_line("t", growth);
    let error = check(60 * MIB).expect_err("120 MiB don't fit into 100");
    assert!(error.to_string().contains("smaller statements"), "{error}");
    check(40 * MIB).expect("80 MiB fit");
    assert!(!runtime.memory_line().expect("measured").refuses);

    // Without a new measurement only a part of the rest is given away.
    let counted = runtime.memory_accounting().admission_committed_bytes();
    let accepted = runtime
        .inner
        .memory_line
        .accepted_until
        .load(Ordering::Acquire);
    assert!(accepted > counted && accepted - counted <= 26 * MIB);

    use_memory(&runtime, 100);
    check(1).expect_err("full");
    runtime
        .check_memory_line("red.config", MIB)
        .expect("the server's own records");
}

#[test]
fn a_large_delete_must_fit_too() {
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = RedDBRuntime::with_options(primary(dir.path())).expect("runtime");
    use_memory(&runtime, 90);
    run(&runtime, "CREATE TABLE t (id INTEGER, txt TEXT)");
    let check = |rows| runtime.check_memory_for_delete("t", rows);
    check(50_000).expect("33 MiB fit into 50");
    let error = check(100_000).expect_err("66 MiB don't").to_string();
    assert!(error.contains(AT_MEMORY_LIMIT), "{error}");
    assert!(error.contains("at most 74898 rows"), "{error}");
    use_memory(&runtime, 100);
    check(10_000).expect("a small one always works");
    check(10_001).expect_err("no room at all");
    // Long values are copied: fewer of such rows fit.
    use_memory(&runtime, 10);
    let text = "x".repeat(10_000);
    for id in 0..20 {
        run(
            &runtime,
            &format!("INSERT INTO t (id, txt) VALUES ({id}, '{text}')"),
        );
    }
    use_memory(&runtime, 90);
    check(1_000).expect("29 MiB fit into 50");
    check(3_000).expect_err("87 MiB don't");
    use_memory(&runtime, 100);
    check(100).expect("a few rows always work");
    check(1_000).expect_err("no room at all");
}

#[test]
fn a_large_update_must_fit_and_changes_nothing_if_it_does_not() {
    let (one, two) = (tempfile::tempdir(), tempfile::tempdir());
    let (one, two) = (one.expect("tempdir"), two.expect("tempdir"));
    let on_disk = RedDBOptions::persistent(one.path().join("data.rdb"));
    for options in [on_disk, primary(two.path())] {
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        run(
            &runtime,
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
        );
        const ROWS: usize = 3 * super::super::impl_dml::UPDATE_APPLY_CHUNK_SIZE + 5;
        for first in (0..ROWS).step_by(500) {
            let rows: Vec<_> = (first..ROWS.min(first + 500))
                .map(|id| format!("({id}, 0)"))
                .collect();
            run(
                &runtime,
                &format!("INSERT INTO t (id, n) VALUES {}", rows.join(", ")),
            );
        }
        let changed = |runtime: &RedDBRuntime| {
            let found = runtime
                .execute_query("SELECT id FROM t WHERE n > 0")
                .expect("read at the limit");
            found.result.records.len()
        };
        // Ten MiB are left. A primary would refuse any growth at 94 percent.
        if runtime.keeps_rows_in_memory() {
            use_memory(&runtime, LINE_PERCENT - 1);
        } else {
            use_memory(&runtime, UPDATE_PERCENT - 1);
            for sql in ["UPDATE t SET n = 1", "UPDATE t SET n = n + 1"] {
                refused(&runtime, sql);
                assert_eq!(changed(&runtime), 0, "{sql}");
            }
            run(&runtime, "UPDATE t SET n = n + 1 WHERE id < 100");
            assert_eq!(changed(&runtime), 100);
            use_memory(&runtime, UPDATE_PERCENT - 5);
        }
        run(&runtime, "UPDATE t SET n = n + 1");
        assert_eq!(changed(&runtime), ROWS);
    }
}

/// The budget counts a long text about five times. The check must not.
#[test]
fn an_update_of_long_rows_needs_what_the_rows_take() {
    let dir = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(dir.path().join("data.rdb"));
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    assert!(!runtime.keeps_rows_in_memory());
    run(&runtime, "CREATE TABLE t (id INTEGER, n INTEGER, txt TEXT)");
    let text = "x".repeat(4_000);
    for first in (0..2_500).step_by(100) {
        let rows: Vec<_> = (first..first + 100)
            .map(|id| format!("({id}, 0, '{text}')"))
            .collect();
        run(
            &runtime,
            &format!("INSERT INTO t (id, n, txt) VALUES {}", rows.join(", ")),
        );
    }
    // 10 MiB are left, then 30. The rows need about 16 more once most of them
    // are prepared.
    use_memory(&runtime, UPDATE_PERCENT - 1);
    refused(&runtime, "UPDATE t SET n = n + 1");
    use_memory(&runtime, UPDATE_PERCENT - 3);
    run(&runtime, "UPDATE t SET n = n + 1");
}

#[test]
fn the_page_cache_gives_back_what_is_missing_and_no_more() {
    let dir = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(dir.path().join("data.rdb"))
        .with_memory_budget(256 * MIB)
        .with_auto_checkpoint(0);
    let open = || RedDBRuntime::with_options(options.clone()).expect("runtime");
    let runtime = open();
    run(&runtime, "CREATE TABLE t (id INTEGER, txt TEXT)");
    // A text that a page can't make much smaller.
    let text = |id: u32| -> String {
        let word = |n: u32| (id * 250 + n).wrapping_mul(2_654_435_761);
        (0..250).map(|n| format!("{:08x}", word(n))).collect()
    };
    for first in (0..6_000).step_by(400) {
        let rows: Vec<_> = (first..first + 400)
            .map(|id| format!("({id}, '{}')", text(id)))
            .collect();
        run(
            &runtime,
            &format!("INSERT INTO t (id, txt) VALUES {}", rows.join(", ")),
        );
    }
    runtime.checkpoint().expect("checkpoint");
    drop(runtime);
    let runtime = open();
    let read_all = || {
        let found = runtime.execute_query("SELECT id FROM t WHERE txt <> ''");
        found.expect("read").result.records.len()
    };
    assert_eq!(read_all(), 6_000);
    let store = runtime.db().store();
    let pager = store.pager().expect("pager");
    let (before, target) = (store.page_cache_bytes_in_use(), pager.cache_target());
    assert!(before > 4 * MIB, "{before} bytes to give back from");
    store.shrink_page_cache(before / 2);
    let after = store.page_cache_bytes_in_use();
    assert!(after <= before - before / 2, "{after} of {before}");
    assert!(after >= before / 5, "{after} of {before}: too much");
    assert_eq!(pager.cache_target(), target, "it may grow again");
    assert_eq!(read_all(), 6_000);

    // An UPDATE takes nothing from the cache if all of it would not be enough.
    use_memory(&runtime, UPDATE_PERCENT);
    let before = store.page_cache_bytes_in_use();
    let too_many = (before / STORED_ROW_BYTES) as usize + 1;
    let check = |rows| runtime.check_memory_for_update("t", rows, 0, || 0);
    check(too_many).expect_err("more than the cache holds");
    assert_eq!(store.page_cache_bytes_in_use(), before);
    let few = super::super::impl_dml::UPDATE_APPLY_CHUNK_SIZE + 1;
    // The pretended memory stays the same, so this one is refused too.
    check(few).expect_err("no room");
    let after = store.page_cache_bytes_in_use();
    let given_back = few as u64 * STORED_ROW_BYTES;
    assert!(after <= before - given_back, "{after} of {before}");
}

#[test]
fn an_update_asks_for_the_rows_to_come_and_for_storing_all() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    // 100 MiB are left.
    use_memory(&runtime, UPDATE_PERCENT - 10);
    let room = 100 * MIB;
    let check =
        |prepared, left, bytes| runtime.check_memory_for_update("t", prepared, left, || bytes);
    let all = (room / (PREPARED_ROW_BYTES + STORED_ROW_BYTES)) as usize;
    check(0, all, 0).expect("these rows fit");
    let error = check(0, all + 1, 0).expect_err("one too many").to_string();
    assert!(error.contains(AT_MEMORY_LIMIT), "{error}");
    assert!(error.contains(&format!("at most {all} rows")), "{error}");
    // Prepared rows are in use already, but storing them isn't.
    let stored = (room / STORED_ROW_BYTES) as usize;
    check(stored, 0, 0).expect("storing fits");
    check(stored + 1, 0, 0).expect_err("storing doesn't");
    // Long values: 10,000 rows of 10 KB.
    check(10_000, 0, 0).expect("short rows");
    check(10_000, 0, 10_000 * 10_000).expect_err("long rows");
    use_memory(&runtime, 100);
    check(0, 2_048, 0).expect("a small one is never asked");
    check(0, 2_049, 0).expect_err("no room at all");
    check(3_000, 0, 0).expect_err("no room to store them");
}

/// TRUNCATE and VACUUM delete a part at a time and give its memory back before
/// the next one. Together they are still one result, also after a restart.
#[test]
fn truncate_and_vacuum_free_memory_as_they_go() {
    let dir = tempfile::tempdir().expect("tempdir");
    let open = || RedDBRuntime::with_options(primary(dir.path())).expect("runtime");
    let runtime = open();
    let rows: Vec<_> = (0..450).map(|id| format!("({id}, {id})")).collect();
    for table in ["a", "b", "c"] {
        run(
            &runtime,
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, n INTEGER)"),
        );
        run(
            &runtime,
            &format!("INSERT INTO {table} (id, n) VALUES {}", rows.join(", ")),
        );
    }
    let memory = |runtime: &RedDBRuntime| runtime.db().store().segment_memory_bytes();
    let before = memory(&runtime);
    run(&runtime, "TRUNCATE TABLE a");
    run(&runtime, "DELETE FROM b WHERE n >= 100");
    run(&runtime, "VACUUM b");
    run(&runtime, "DROP TABLE c");
    assert!(
        memory(&runtime) < before / 2,
        "{} of {before}",
        memory(&runtime)
    );
    let check = |runtime: &RedDBRuntime| {
        assert_eq!((count(runtime, "a"), count(runtime, "b")), (0, 100));
        let found = runtime
            .execute_query("SELECT n FROM b WHERE id = 99")
            .expect("read");
        assert_eq!(found.result.records.len(), 1);
        runtime
            .execute_query("SELECT id FROM c")
            .expect_err("dropped");
    };
    check(&runtime);
    run(&runtime, "INSERT INTO a (id, n) VALUES (7, 7)");
    run(&runtime, "DELETE FROM a WHERE id = 7");
    drop(runtime);
    check(&open());
}
