//! A statement whose log write fails changes nothing that a query can see (B-933).

use super::*;
use crate::api::DurabilityMode;
use crate::replication::ReplicationConfig;
use crate::storage::profile::StorageDeployPreset;
use crate::RedDBOptions;

/// The setup of a collection `t`, and a statement that writes to it.
const STATEMENTS: &[(&[&str], &str)] = &[
    (
        &["CREATE TABLE t (id INT, n INT)"],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
    ),
    (
        &["CREATE TABLE t (id INT, n INT) WITH EVENTS TO sent"],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
    ),
    (
        &["CREATE TABLE t (id INT, n INT) WITH EVENTS TO sent"],
        "INSERT INTO t (id, n) VALUES (1, 5)",
    ),
    (
        &["CREATE TABLE t (id INT PRIMARY KEY, n INT) WITH EVENTS TO sent"],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 5) ON CONFLICT (id) DO UPDATE SET n = 6",
    ),
    (
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, n INT UNIQUE)",
            "CREATE INDEX t_n ON t (n) USING BTREE",
        ],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 6)",
    ),
    (
        &["CREATE TABLE t (id INT PRIMARY KEY, n INT)"],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 5) RETURNING id",
    ),
    (
        &["CREATE TABLE t (id INT, n INT)"],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 5) WITH EXPIRES AT 9999999999000",
    ),
    (
        &["CREATE TABLE t (id INT, n INT)"],
        "INSERT INTO t (id, n) VALUES (1, 5) WITH EXPIRES AT 9999999999000",
    ),
    (
        &[
            "CREATE TABLE t (id INT, n INT)",
            "ALTER TABLE t SET VERSIONED = true",
        ],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
    ),
    (
        &[
            "CREATE TABLE t (id INT, n INT) WITH EVENTS TO sent",
            "ALTER TABLE t SET VERSIONED = true",
        ],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
    ),
    (
        &[
            "CREATE TABLE p (id INT PRIMARY KEY)",
            "INSERT INTO p (id) VALUES (5)",
            "CREATE TABLE t (id INT, n INT, FOREIGN KEY (n) REFERENCES p (id))",
        ],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
    ),
    (
        &[
            "CREATE TABLE s (id INT, n INT)",
            "INSERT INTO s (id, n) VALUES (1, 5), (2, 5)",
            "CREATE TABLE t (id INT, n INT)",
        ],
        "INSERT INTO t (id, n) SELECT id, n FROM s",
    ),
    (
        &["CREATE DOCUMENT t"],
        "INSERT INTO t DOCUMENT VALUES ({id: 1, n: 5}), ({id: 2, n: 5})",
    ),
    (
        &["CREATE VECTOR t DIM 2 METRIC cosine"],
        "INSERT INTO t VECTOR (embedding, content) VALUES ([1, 0], 'a'), ([0, 1], 'b')",
    ),
    (
        &["CREATE GRAPH t"],
        "INSERT INTO t NODE (label, n) VALUES ('a', 5), ('b', 5)",
    ),
    (
        &["CREATE KV t"],
        "INSERT INTO t (key, value) VALUES ('a', 5), ('b', 5)",
    ),
    (
        &["CREATE TIMESERIES t"],
        "INSERT INTO t (metric, value, timestamp) VALUES ('a', 5, 1000), ('b', 5, 2000)",
    ),
    (
        &[
            "CREATE TABLE t (id INT, n INT)",
            "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
        ],
        "UPDATE t SET n = 6",
    ),
    (
        &[
            "CREATE TABLE t (id INT, n INT) WITH EVENTS TO sent",
            "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
        ],
        "UPDATE t SET n = 6",
    ),
    (
        &[
            "CREATE TABLE t (id INT, n INT)",
            "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
        ],
        "DELETE FROM t",
    ),
    (
        &[
            "CREATE TABLE t (id INT, n INT) WITH EVENTS TO sent",
            "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
        ],
        "DELETE FROM t",
    ),
    (
        &[
            "CREATE TABLE t (id INT, n INT)",
            "BEGIN",
            "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
        ],
        "COMMIT",
    ),
    (
        &[
            "CREATE TABLE t (id INT, n INT) WITH EVENTS TO sent",
            "BEGIN",
            "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
        ],
        "COMMIT",
    ),
];

fn open(role: &str) -> (tempfile::TempDir, RedDBRuntime) {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = start(&directory.path().join("data.rdb"), role);
    (directory, runtime)
}

fn start(path: &std::path::Path, role: &str) -> RedDBRuntime {
    // The log is a file of its own here, as in the server.
    let mut options = RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("profile")
        .with_durability_mode(DurabilityMode::WalDurableGrouped);
    if role == "primary" {
        options = options.with_replication(ReplicationConfig::primary());
    }
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    let workers = runtime.background_tasks.as_ref().expect("workers");
    workers.shutdown();
    runtime
}

#[test]
fn a_write_that_the_log_refuses_changes_nothing() {
    let mut wrong = Vec::new();
    for role in ["single server", "primary"] {
        for (setup, statement) in STATEMENTS {
            let (_directory, runtime) = open(role);
            let rows = || {
                ["SELECT * FROM t", "SELECT * FROM t WHERE n = 5"].map(|sql| {
                    let found = runtime.execute_query(sql);
                    found.ok().map(|found| found.result.records.len())
                })
            };
            let mut before = [None, None];
            for sql in *setup {
                if *sql == "BEGIN" {
                    before = rows();
                }
                if let Err(error) = runtime.execute_query(sql) {
                    wrong.push(format!("{role}: {sql}: {error}"));
                }
            }
            if *statement != "COMMIT" {
                before = rows();
            }
            runtime.db().store().test_fail_wal_flush_after(0);
            let error = runtime.execute_query(statement).map(|_| ()).err();
            let after = rows();
            if error.is_none() || after != before {
                let error = error.map(|error| error.to_string());
                wrong.push(format!(
                    "{role}: {setup:?} {statement}: {before:?} -> {after:?}, {error:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A write that is too large for the disk (B-1151). Unlike after a failure, the
/// same server goes on.
#[test]
fn a_write_that_does_not_fit_changes_nothing_and_can_be_repeated() {
    let mut wrong = Vec::new();
    for role in ["single server", "primary"] {
        for (setup, statement) in STATEMENTS {
            let (directory, runtime) = open(role);
            let store = runtime.db().store();
            let rows = |runtime: &RedDBRuntime| {
                ["SELECT * FROM t", "SELECT * FROM t WHERE n = 5"].map(|sql| {
                    let found = runtime.execute_query(sql);
                    found.ok().map(|found| found.result.records.len())
                })
            };
            let mut before = [None, None];
            for sql in *setup {
                if *sql == "BEGIN" {
                    before = rows(&runtime);
                }
                if let Err(error) = runtime.execute_query(sql) {
                    wrong.push(format!("{role}: {sql}: {error}"));
                }
            }
            if *statement != "COMMIT" {
                before = rows(&runtime);
            }
            let mut note = |step: &str, found: String| {
                wrong.push(format!("{role}: {setup:?} {statement}: {step}: {found}"));
            };
            let sent = (role == "primary").then(|| sent_rows(&runtime));
            store.refuse_rows_for_test(true);
            let refused = runtime.execute_query(statement).map(|_| ());
            store.refuse_rows_for_test(false);
            if let Err(error) = refused {
                if matches!(error, crate::api::RedDBError::CommitUncertain { .. }) {
                    panic!("{role} {statement}: uncertain outcome, no retry: {error}");
                }
                if error.to_string().contains("INVALID_OPERATION") {
                    continue; // Refused with any disk.
                }
                if !error.to_string().contains("the disk is almost full") {
                    note("refused", error.to_string());
                    continue;
                }
                let after = rows(&runtime);
                if after != before {
                    note("after", format!("{before:?} -> {after:?}"));
                }
                if (role == "primary").then(|| sent_rows(&runtime)) != sent {
                    note("sent", format!("more than {sent:?}"));
                }
                let again: &[&str] = if *statement == "COMMIT" {
                    let _ = runtime.execute_query("ROLLBACK");
                    &[
                        "BEGIN",
                        "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
                        "COMMIT",
                    ]
                } else {
                    std::slice::from_ref(statement)
                };
                for sql in again {
                    if let Err(error) = runtime.execute_query(sql) {
                        note("again", format!("{sql}: {error}"));
                    }
                }
            } else if !statement.starts_with("DELETE") {
                note("refused", "it was not".into());
            }
            if let Some(failure) = store.write_failure() {
                note("failure", format!("{failure:?}"));
            }
            let live = rows(&runtime);
            drop((store, runtime));
            let started = rows(&start(&directory.path().join("data.rdb"), role));
            if live != started || live == before {
                note("start", format!("{before:?} -> {live:?} -> {started:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Keep the same-server retry above. Here the file must also be correct if
/// the process ends after the refusal, before the client retries anything.
#[test]
fn a_disk_refusal_survives_reopen_before_the_only_retry() {
    fn rows(runtime: &RedDBRuntime) -> Vec<(i64, i64)> {
        use reddb_types::Value::Integer;
        let answer = runtime
            .execute_query("SELECT id, n FROM t")
            .expect("read t");
        let mut rows: Vec<_> = answer
            .result
            .records
            .iter()
            .map(|row| match (row.get("id"), row.get("n")) {
                (Some(Integer(id)), Some(Integer(n))) => (*id, *n),
                other => panic!("invalid row: {other:?}"),
            })
            .collect();
        rows.sort_unstable();
        rows
    }

    const INSERT: &str = "INSERT INTO t (id, n) VALUES (3, 31), (4, 41)";
    type Case = (&'static str, bool, u64, &'static [(i64, i64)]);
    let cases: [Case; 4] = [
        (INSERT, false, 2, &[(1, 11), (2, 21), (3, 31), (4, 41)]),
        (
            "UPDATE t SET n = n + 1 WHERE id = 1",
            false,
            1,
            &[(1, 12), (2, 21)],
        ),
        ("DELETE FROM t WHERE id = 1", false, 1, &[(2, 21)]),
        (INSERT, true, 2, &[(1, 11), (2, 21), (3, 31), (4, 41)]),
    ];
    for role in ["single server", "primary"] {
        for (sql, transaction, affected, expected) in cases {
            let (directory, runtime) = open(role);
            let path = directory.path().join("data.rdb");
            let case = format!("{role}, transaction={transaction}, {sql}");
            // No unique constraint to hide a duplicated insert on replay.
            runtime
                .execute_query("CREATE TABLE t (id INT, n INT)")
                .expect("table");
            let seed = runtime
                .execute_query("INSERT INTO t (id, n) VALUES (1, 11), (2, 21)")
                .expect("seed");
            assert_eq!(seed.affected_rows, 2, "{case}");
            let before = rows(&runtime);
            assert_eq!(before, [(1, 11), (2, 21)], "{case}");
            let sent = (role == "primary").then(|| sent_rows(&runtime));
            let statement = if transaction {
                runtime.execute_query("BEGIN").expect("begin");
                assert_eq!(
                    runtime.execute_query(sql).expect("stage").affected_rows,
                    affected
                );
                "COMMIT"
            } else {
                sql
            };
            let store = runtime.db().store();
            // DELETE can proceed without reserving space for new rows. Force
            // the lower log-space limit for that case only.
            if sql.starts_with("DELETE") {
                store.set_free_disk_for_test(Some(1));
            } else {
                store.refuse_rows_for_test(true);
            }
            let reply = runtime.execute_query(statement);
            store.set_free_disk_for_test(None);
            store.refuse_rows_for_test(false);
            match reply {
                Err(crate::api::RedDBError::CommitUncertain { lsn, detail }) => {
                    panic!("{case}: uncertain at {lsn}, no retry: {detail}")
                }
                Err(error) if error.to_string().contains("the disk is almost full") => {}
                Err(error) => panic!("{case}: unexpected failure, no retry: {error}"),
                Ok(_) => panic!("{case}: unexpectedly acknowledged, no retry"),
            }
            assert_eq!(store.write_failure(), None, "{case}");
            assert_eq!(rows(&runtime), before, "{case}: after refusal");
            assert_eq!(
                (role == "primary").then(|| sent_rows(&runtime)),
                sent,
                "{case}"
            );
            drop((store, runtime));

            let runtime = start(&path, role);
            assert_eq!(rows(&runtime), before, "{case}: before retry");
            assert_eq!(
                (role == "primary").then(|| sent_rows(&runtime)),
                sent,
                "{case}: inserts in the log before retry"
            );
            if transaction {
                runtime.execute_query("BEGIN").expect("begin retry");
            }
            let reply = runtime
                .execute_query(sql)
                .unwrap_or_else(|e| panic!("{case}: retry: {e:?}"));
            assert_eq!(reply.affected_rows, affected, "{case}");
            if transaction {
                runtime
                    .execute_query("COMMIT")
                    .unwrap_or_else(|e| panic!("{case}: retry commit: {e:?}"));
            }
            assert_eq!(rows(&runtime), expected, "{case}: acknowledged");
            drop(runtime);
            assert_eq!(
                rows(&start(&path, role)),
                expected,
                "{case}: after second reopen"
            );
        }
    }
}

/// The new rows of `t` that a primary sent to its replicas.
fn sent_rows(runtime: &RedDBRuntime) -> usize {
    use crate::replication::cdc::{ChangeOperation, ChangeRecord};
    let primary = runtime.primary_replication().expect("primary");
    // A worker of its own writes the records to this file.
    primary.sync_durable_projections().expect("written");
    let records = primary.logical_wal_spool.as_ref().expect("records");
    let records = records.read_since(0, 10_000).expect("records");
    let is_row = |(_, bytes): &(u64, Vec<u8>)| {
        let record = ChangeRecord::decode(bytes).expect("record");
        record.collection == "t" && record.operation == ChangeOperation::Insert
    };
    records.iter().filter(|record| is_row(record)).count()
}

/// The rows before a wrong one are not stored either, and no replica gets them.
#[test]
fn a_wrong_row_stops_the_whole_insert() {
    let cases = [
        (
            "CREATE TIMESERIES t",
            "INSERT INTO t (metric, value, timestamp) VALUES ('a', 5, 1000), ('b', 5, 'x')",
            "INSERT INTO t (metric, value, timestamp) VALUES ('a', 5, 1000)",
        ),
        (
            "CREATE TIMESERIES t",
            "INSERT INTO t (metric, value, timestamp) VALUES ('a', 5, 1000), ('b', 'x', 2000)",
            "INSERT INTO t (metric, value, timestamp) VALUES ('a', 5, 1000)",
        ),
        (
            "CREATE TABLE t (id INT PRIMARY KEY, n INT) WITH EVENTS TO sent",
            "INSERT INTO t (id, n) VALUES (1, 5), (1, 6)",
            "INSERT INTO t (id, n) VALUES (1, 5)",
        ),
    ];
    for role in ["single server", "primary"] {
        for (setup, insert, right) in cases {
            let (_directory, runtime) = open(role);
            runtime.execute_query(setup).expect(setup);
            assert!(runtime.execute_query(insert).is_err(), "{role}: {insert}");
            let rows = runtime.execute_query("SELECT * FROM t").expect("rows");
            assert_eq!(rows.result.records.len(), 0, "{role}: {insert}");
            if role == "primary" {
                assert_eq!(sent_rows(&runtime), 0, "{insert}");
                runtime.execute_query(right).expect(right);
                assert_eq!(sent_rows(&runtime), 1, "{right}");
            }
        }
    }
}

/// A `value` that is no number was stored as 1 (B-983).
#[test]
fn a_point_in_time_takes_only_a_number() {
    let (_directory, runtime) = open("single server");
    let run = |sql: &str| runtime.execute_query(sql);
    run("CREATE TIMESERIES t").expect("series");
    run("CREATE TABLE f (value FLOAT)").expect("table");
    // A time series refuses DELETE.
    let empty = || {
        run("DROP TIMESERIES t").expect("drop");
        run("CREATE TIMESERIES t").expect("series");
        run("DELETE FROM f").expect("empty");
    };
    let stored = |table: &str| {
        let rows = run(&format!("SELECT value FROM {table}")).expect("rows");
        let rows = rows.result.records;
        assert!(rows.len() <= 1, "{table}: {} rows", rows.len());
        rows.first().map(|row| match row.get("value") {
            Some(Value::Float(number)) => number.to_string(),
            other => panic!("{table}: {other:?}"),
        })
    };
    for value in [
        "2.5",
        "7",
        "-3",
        "'2.5'",
        "'-1e3'",
        "CAST('2.5' AS DECIMAL)",
        "'NaN'",
        "'inf'",
        "'x'",
        "''",
        "' 2.5'",
        "true",
        "[1, 2]",
        "{a: 1}",
    ] {
        empty();
        let point = format!("INSERT INTO t (metric, value) VALUES ('load', {value})");
        let row = format!("INSERT INTO f (value) VALUES ({value})");
        let (point, row) = (run(&point).map(|_| ()), run(&row).map(|_| ()));
        assert_eq!(point.is_ok(), row.is_ok(), "{value}: {point:?}, {row:?}");
        assert_eq!(stored("t"), stored("f"), "{value}");
        if let Err(error) = point {
            let error = error.to_string();
            assert!(error.contains("metric 'load'"), "{value}: {error}");
        }
    }
    // NULL is no number either. Only a point that names no value counts as 1.
    empty();
    let error = run("INSERT INTO t (metric, value) VALUES ('load', NULL)").map(|_| ());
    let error = error.expect_err("NULL").to_string();
    assert!(error.contains("metric 'load'"), "{error}");
    assert_eq!(stored("t"), None);
    run("INSERT INTO t (metric) VALUES ('load')").expect("without a value");
    assert_eq!(stored("t").as_deref(), Some("1"));
}

/// A log can refuse one write and accept the next one.
#[test]
fn a_refused_insert_can_be_repeated() {
    use std::sync::atomic::Ordering::SeqCst;
    let cases = [
        (
            "CREATE TABLE t (id INT PRIMARY KEY, n INT UNIQUE) WITH EVENTS TO sent",
            "INSERT INTO t (id, n) VALUES (1, 5), (2, 6)",
            2,
        ),
        (
            "CREATE TABLE t (id INT PRIMARY KEY, n INT UNIQUE)",
            "INSERT INTO t (id, n) VALUES (1, 5), (2, 6) WITH EXPIRES AT 9999999999000",
            0,
        ),
        (
            "CREATE TIMESERIES t",
            "INSERT INTO t (metric, value, timestamp) VALUES ('a', 5, 1000), ('b', 5, 2000)",
            0,
        ),
    ];
    for role in ["single server", "primary"] {
        for (setup, insert, events) in cases {
            let (_directory, runtime) = open(role);
            let run = |sql: &str| runtime.execute_query(sql);
            run(setup).expect(setup);
            let state = || {
                let rows = run("SELECT * FROM t").expect("rows").result.records.len();
                let keys = ["id = 1", "n = 6"].map(|filter| {
                    let found = run(&format!("SELECT * FROM t WHERE {filter}"));
                    found.map_or(0, |found| found.result.records.len())
                });
                let sent = run("QUEUE LEN sent").ok().and_then(|sent| {
                    let first = sent.result.records.first()?;
                    first.get("len").map(|len| len.to_string())
                });
                (rows, keys, sent)
            };
            let before = state();
            let refuse = &runtime.db().store().test_fail_deferred_wal_append;
            refuse.store(true, SeqCst);
            let refused = run(insert).map(|_| ()).expect_err(insert).to_string();
            assert!(refused.contains("injected"), "{role}: {insert}: {refused}");
            assert!(!refuse.load(SeqCst), "{role}: {insert}");
            assert_eq!(state(), before, "{role}: {insert}");

            run(insert).unwrap_or_else(|error| panic!("{role}: {insert}: {error}"));
            let (rows, _, sent) = state();
            assert_eq!(rows, 2, "{role}: {insert}");
            if events > 0 {
                assert_eq!(sent, Some(events.to_string()), "{role}: {insert}");
            }
        }
    }
}
