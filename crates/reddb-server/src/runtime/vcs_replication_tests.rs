//! A replica follows `main` only, whatever happens to branches on the primary
//! (B-576).

use super::*;
use crate::replication::cdc::ChangeRecord;
use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
use crate::replication::ReplicationConfig;
use crate::runtime::impl_replica_loop::sync_replicated_change_aux_state;
use crate::{RedDBOptions, StorageDeployPreset};
use std::path::Path;

fn open(path: &Path, replication: ReplicationConfig) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaSmall.selection())
        .expect("profile")
        .with_replication(replication);
    RedDBRuntime::with_options(options).expect("runtime")
}

fn run(runtime: &RedDBRuntime, statements: &[&str]) {
    for sql in statements {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

/// Everything the primary sent since the applier's position.
fn sent(primary: &RedDBRuntime, applier: &LogicalChangeApplier) -> Vec<ChangeRecord> {
    let log = primary.primary_replication().expect("primary");
    let after = applier.last_applied_lsn();
    let records = log.wal_buffer.read_since(after, usize::MAX);
    let decode = |bytes: Vec<u8>| ChangeRecord::decode(&bytes).expect("record");
    records
        .into_iter()
        .map(|(_, bytes)| decode(bytes))
        .collect()
}

fn follow(primary: &RedDBRuntime, replica: &RedDBRuntime, applier: &LogicalChangeApplier) {
    for record in sent(primary, applier) {
        applier
            .apply(&replica.db(), &record, ApplyMode::Replica)
            .expect("apply");
        sync_replicated_change_aux_state(replica, &record);
    }
}

fn rows(runtime: &RedDBRuntime, table: &str) -> Vec<String> {
    let sql = format!("SELECT id, v FROM {table} ORDER BY id");
    let result = runtime.execute_query(&sql).expect(&sql).result;
    let cell = |value: Option<&Value>| value.map_or("-".into(), Value::display_string);
    let row = |row: &crate::storage::query::unified::UnifiedRecord| {
        format!("{}={}", cell(row.get("id")), cell(row.get("v")))
    };
    result.records.iter().map(row).collect()
}

const START: [&str; 6] = [
    "CREATE TABLE sales (id INT, v INT)",
    "CREATE TABLE plain (id INT, v INT)",
    "ALTER TABLE sales SET VERSIONED = true",
    "INSERT INTO sales (id, v) VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
    "INSERT INTO plain (id, v) VALUES (1, 10), (2, 20)",
    "CHECKPOINT 'first'",
];

#[test]
fn work_on_a_branch_stays_on_the_primary() {
    let directory = tempfile::tempdir().expect("directory");
    let primary = open(
        &directory.path().join("primary.rdb"),
        ReplicationConfig::primary(),
    );
    let replica = open(
        &directory.path().join("replica.rdb"),
        ReplicationConfig::standalone(),
    );
    let applier = LogicalChangeApplier::new(0);
    run(&primary, &START);
    follow(&primary, &replica, &applier);
    let main = rows(&primary, "sales");
    assert_eq!(rows(&replica, "sales"), main);

    run(
        &primary,
        &[
            "CREATE BRANCH 'draft'",
            "CHECKOUT draft",
            "INSERT INTO sales (id, v) VALUES (5, 50)",
            "INSERT INTO sales (id, v) VALUES (6, 60), (7, 70)",
            "UPDATE sales SET v = 21 WHERE id = 2",
            "DELETE FROM sales WHERE id = 3",
            "BEGIN",
            "INSERT INTO sales (id, v) VALUES (8, 80)",
            "UPDATE sales SET v = 11 WHERE id = 1",
            // Not versioned: the same on every branch, so it is sent.
            "UPDATE plain SET v = 11 WHERE id = 1",
            "COMMIT",
        ],
    );
    follow(&primary, &replica, &applier);
    assert_eq!(rows(&replica, "sales"), main);
    assert_eq!(rows(&replica, "plain"), rows(&primary, "plain"));

    run(
        &primary,
        &[
            "CHECKPOINT 'second'",
            "CHECKOUT main",
            "DELETE FROM sales WHERE id = 4",
            "UPDATE sales SET v = 12 WHERE id = 1",
            "INSERT INTO sales (id, v) VALUES (9, 90)",
        ],
    );
    follow(&primary, &replica, &applier);
    assert_eq!(rows(&primary, "sales"), ["1=12", "2=20", "3=30", "9=90"]);
    assert_eq!(rows(&replica, "sales"), rows(&primary, "sales"));
}

/// MERGE and RESET give `main` a new epoch. A replica copied after that has
/// rows of the old one, and changes to them must still arrive.
#[test]
fn a_replica_copied_after_a_merge_follows_changes_of_older_rows() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("primary.rdb");
    let primary = open(&path, ReplicationConfig::primary());
    run(&primary, &START);
    run(
        &primary,
        &[
            "CREATE BRANCH 'draft'",
            "CHECKOUT draft",
            "UPDATE sales SET v = 21 WHERE id = 2",
            "CHECKPOINT 'second'",
            "CHECKOUT main",
            "MERGE 'draft'",
        ],
    );
    primary.checkpoint().expect("checkpoint");
    let log = primary.primary_replication().expect("primary");
    let applier = LogicalChangeApplier::new(log.wal_buffer.current_lsn());
    let copy = directory.path().join("copy");
    std::fs::create_dir(&copy).expect("folder");
    for file in std::fs::read_dir(directory.path()).expect("folder") {
        let file = file.expect("file");
        if file.path().is_file() {
            std::fs::copy(file.path(), copy.join(file.file_name())).expect("copy");
        }
    }
    let replica = open(&copy.join("primary.rdb"), ReplicationConfig::standalone());
    assert_eq!(rows(&replica, "sales"), rows(&primary, "sales"));

    run(
        &primary,
        &[
            "DELETE FROM sales WHERE id = 1",
            "UPDATE sales SET v = 31 WHERE id = 3",
            "UPDATE sales SET v = 22 WHERE id = 2",
            "INSERT INTO sales (id, v) VALUES (5, 50)",
        ],
    );
    follow(&primary, &replica, &applier);
    assert_eq!(rows(&primary, "sales"), ["2=22", "3=31", "4=40", "5=50"]);
    assert_eq!(rows(&replica, "sales"), rows(&primary, "sales"));
}
