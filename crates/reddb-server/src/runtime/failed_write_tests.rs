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
    // The log is a file of its own here, as in the server.
    let mut options = RedDBOptions::persistent(directory.path().join("data.rdb"))
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("profile")
        .with_durability_mode(DurabilityMode::WalDurableGrouped);
    if role == "primary" {
        options = options.with_replication(ReplicationConfig::primary());
    }
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    let workers = runtime.background_tasks.as_ref().expect("workers");
    workers.shutdown();
    (directory, runtime)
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

/// The rows before a wrong one are not stored either.
#[test]
fn a_wrong_row_stops_the_whole_insert() {
    let cases = [
        (
            "CREATE TIMESERIES t",
            "INSERT INTO t (metric, value, timestamp) VALUES ('a', 5, 1000), ('b', 'x', 2000)",
        ),
        (
            "CREATE TABLE t (id INT PRIMARY KEY, n INT) WITH EVENTS TO sent",
            "INSERT INTO t (id, n) VALUES (1, 5), (1, 6)",
        ),
    ];
    for role in ["single server", "primary"] {
        for (setup, insert) in cases {
            let (_directory, runtime) = open(role);
            runtime.execute_query(setup).expect(setup);
            assert!(runtime.execute_query(insert).is_err(), "{role}: {insert}");
            let rows = runtime.execute_query("SELECT * FROM t").expect("rows");
            assert_eq!(rows.result.records.len(), 0, "{role}: {insert}");
        }
    }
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
