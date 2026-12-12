use reddb_server::replication::cdc::{ChangeOperation, ChangeRecord};
use reddb_server::replication::logical::{ApplyMode, LogicalChangeApplier};
use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};
use std::path::Path;

fn primary_opts(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path).with_replication(ReplicationConfig::primary())
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql).expect(sql);
}

fn row_count(rt: &RedDBRuntime, sql: &str) -> usize {
    rt.execute_query(sql).expect(sql).result.records.len()
}

fn logical_records(rt: &RedDBRuntime) -> Vec<ChangeRecord> {
    let path = rt
        .primary_replica_file_plan()
        .expect("file plan")
        .wal_segment_path(1);
    if !path.exists() {
        return Vec::new();
    }
    reddb_file::PrimaryReplicaWalSegment::read_from_path(path)
        .expect("logical WAL")
        .records
        .into_iter()
        .map(|r| ChangeRecord::decode(&r.payload).expect("record"))
        .collect()
}

fn apply_all(replica: &RedDBRuntime, records: &[ChangeRecord]) {
    let applier = LogicalChangeApplier::new(0);
    for record in records {
        applier
            .apply(replica.db().as_ref(), record, ApplyMode::Replica)
            .expect("apply");
    }
}

#[test]
fn rollback_never_publishes_logical_changes() {
    let dir = tempfile::tempdir().unwrap();
    let rt = RedDBRuntime::with_options(primary_opts(&dir.path().join("primary.rdb"))).unwrap();
    exec(&rt, "CREATE TABLE rollback_rows (id INT)");
    let before = rt.primary_logical_head_lsn();
    set_current_connection_id(9001);
    exec(&rt, "BEGIN");
    exec(&rt, "INSERT INTO rollback_rows (id) VALUES (42)");
    let during = rt.primary_logical_head_lsn();
    exec(&rt, "ROLLBACK");
    clear_current_connection_id();
    assert_eq!((during, rt.primary_logical_head_lsn()), (before, before));
    assert!(logical_records(&rt).is_empty());
    assert_eq!(row_count(&rt, "SELECT * FROM rollback_rows"), 0);
}

#[test]
fn commit_publishes_only_surviving_savepoint_changes_in_commit_order() {
    let dir = tempfile::tempdir().unwrap();
    let opts = primary_opts(&dir.path().join("primary.rdb"));
    let primary = RedDBRuntime::with_options(opts.clone()).unwrap();
    let replica = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    for rt in [&primary, &replica] {
        exec(rt, "CREATE TABLE committed_rows (id INT)");
    }
    set_current_connection_id(9002);
    for sql in [
        "BEGIN",
        "INSERT INTO committed_rows (id) VALUES (1)",
        "SAVEPOINT discarded",
        "INSERT INTO committed_rows (id) VALUES (2)",
        "ROLLBACK TO SAVEPOINT discarded",
    ] {
        exec(&primary, sql);
    }
    clear_current_connection_id();
    exec(&primary, "INSERT INTO committed_rows (id) VALUES (3)");
    set_current_connection_id(9002);
    exec(&primary, "COMMIT");
    clear_current_connection_id();

    let records = logical_records(&primary);
    assert_eq!(
        records.iter().map(|r| r.lsn).collect::<Vec<_>>(),
        vec![1, 2]
    );
    apply_all(&replica, &records);
    assert_eq!(row_count(&replica, "SELECT * FROM committed_rows"), 2);
    assert_eq!(
        row_count(&replica, "SELECT * FROM committed_rows WHERE id = 2"),
        0
    );
    drop(primary);
    assert_eq!(
        logical_records(&RedDBRuntime::with_options(opts).unwrap()).len(),
        2
    );
}

#[test]
#[cfg(debug_assertions)]
fn durable_transaction_recovers_projection_after_process_loss() {
    for point in ["before_wal", "after_wal", "after_projection"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("primary.rdb");
        let opts = primary_opts(&path);
        {
            let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
            exec(&rt, "CREATE TABLE crash_rows (id INT)");
            exec(&rt, "INSERT INTO crash_rows (id) VALUES (99)");
            rt.flush().unwrap();
        }
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "transaction_projection_crash_child",
                "--nocapture",
            ])
            .env("REDDB_TRANSACTION_REPLICATION_CRASH_PATH", &path)
            .env("REDDB_TRANSACTION_REPLICATION_CRASH_AT", point)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(173), "crash at {point}");
        let expected = if point == "before_wal" { 1 } else { 2 };
        let recovered = RedDBRuntime::with_options(opts.clone()).unwrap();
        assert_eq!(
            row_count(&recovered, "SELECT * FROM crash_rows"),
            expected,
            "{point}"
        );
        assert_eq!(logical_records(&recovered).len(), expected, "{point}");
        drop(recovered);
        assert_eq!(
            logical_records(&RedDBRuntime::with_options(opts).unwrap()).len(),
            expected,
            "{point}"
        );
    }
}

#[test]
#[cfg(debug_assertions)]
fn transaction_projection_crash_child() {
    let Ok(path) = std::env::var("REDDB_TRANSACTION_REPLICATION_CRASH_PATH") else {
        return;
    };
    let rt = RedDBRuntime::with_options(primary_opts(Path::new(&path))).unwrap();
    set_current_connection_id(9010);
    for sql in [
        "BEGIN",
        "INSERT INTO crash_rows (id) VALUES (1), (2)",
        "SAVEPOINT removed",
        "INSERT INTO crash_rows (id) VALUES (3)",
        "ROLLBACK TO SAVEPOINT removed",
        "DELETE FROM crash_rows WHERE id = 99",
        "COMMIT",
    ] {
        exec(&rt, sql);
    }
    panic!("expected crash point");
}

#[test]
fn projection_io_failure_retains_ordered_commits_without_reusing_lsns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("primary.rdb");
    let opts = primary_opts(&path);
    let primary = RedDBRuntime::with_options(opts.clone()).unwrap();
    exec(&primary, "CREATE TABLE durable_rows (id INT)");
    let spool = reddb_server::replication::primary::LogicalWalSpool::path_for(&path);
    let saved = dir.path().join("saved.spool");
    std::fs::rename(&spool, &saved).unwrap();
    std::fs::create_dir(&spool).unwrap();

    set_current_connection_id(9020);
    exec(&primary, "BEGIN");
    exec(&primary, "INSERT INTO durable_rows (id) VALUES (1)");
    let err = primary
        .execute_query("COMMIT")
        .expect_err("publication fails");
    clear_current_connection_id();
    assert!(err.to_string().contains("locally durable"));
    assert!(primary
        .execute_query("INSERT INTO durable_rows (id) VALUES (2)")
        .is_err());
    assert_eq!(row_count(&primary, "SELECT * FROM durable_rows"), 2);

    std::fs::remove_dir(&spool).unwrap();
    std::fs::rename(&saved, &spool).unwrap();
    exec(&primary, "INSERT INTO durable_rows (id) VALUES (3)");
    let records = logical_records(&primary);
    assert_eq!(
        records.iter().map(|r| r.lsn).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );

    let replica = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    exec(&replica, "CREATE TABLE durable_rows (id INT)");
    apply_all(&replica, &records);
    assert_eq!(row_count(&replica, "SELECT * FROM durable_rows"), 3);
    drop(primary);
    assert_eq!(
        logical_records(&RedDBRuntime::with_options(opts).unwrap()).len(),
        3
    );
}

#[test]
fn transaction_batch_is_one_record_and_cdc_cursor_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let opts = primary_opts(&dir.path().join("primary.rdb"));
    let primary = RedDBRuntime::with_options(opts.clone()).unwrap();
    exec(&primary, "CREATE TABLE batched (id INT)");
    set_current_connection_id(9030);
    exec(&primary, "BEGIN");
    exec(&primary, "INSERT INTO batched (id) VALUES (1), (2), (3)");
    exec(&primary, "COMMIT");
    clear_current_connection_id();
    let records = logical_records(&primary);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].operation, ChangeOperation::Transaction);

    set_current_connection_id(9030);
    exec(&primary, "BEGIN");
    exec(&primary, "DELETE FROM batched");
    exec(&primary, "COMMIT");
    clear_current_connection_id();
    let before = primary.cdc_current_lsn();
    assert!(before >= 6);
    drop(primary);

    let reopened = RedDBRuntime::with_options(opts).unwrap();
    exec(&reopened, "INSERT INTO batched (id) VALUES (4)");
    assert!(reopened.cdc_current_lsn() > before);
    assert_eq!(logical_records(&reopened).len(), 3);
}

#[test]
fn oversized_transaction_cannot_commit_a_partial_source_or_projection() {
    let dir = tempfile::tempdir().unwrap();
    let opts = primary_opts(&dir.path().join("primary.rdb"));
    let primary = RedDBRuntime::with_options(opts.clone()).unwrap();
    exec(&primary, "CREATE TABLE bounded (id INT, payload BLOB)");
    set_current_connection_id(9040);
    exec(&primary, "BEGIN");
    let mut seed = 1u64;
    let bytes = (0..3 * 1024 * 1024)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as u8
        })
        .collect();
    let err = primary
        .execute_query_with_params(
            "INSERT INTO bounded (id, payload) VALUES (1, $1)",
            &[reddb_types::Value::Blob(bytes)],
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("replication buffer limit"),
        "{err}"
    );
    assert!(primary.execute_query("COMMIT").is_err());
    clear_current_connection_id();
    assert_eq!(row_count(&primary, "SELECT id FROM bounded"), 0);
    assert!(logical_records(&primary).is_empty());
    drop(primary);
    let reopened = RedDBRuntime::with_options(opts).unwrap();
    assert_eq!(row_count(&reopened, "SELECT id FROM bounded"), 0);
    assert!(logical_records(&reopened).is_empty());
}

#[test]
fn autocommit_multi_row_insert_publishes_batched_outbox_and_retires_prior_frontier() {
    let dir = tempfile::tempdir().unwrap();
    let opts = primary_opts(&dir.path().join("primary_batch.rdb"));
    let primary = RedDBRuntime::with_options(opts.clone()).unwrap();
    exec(&primary, "CREATE TABLE bulk_items (id INT, note TEXT)");
    let values = (1..=50)
        .map(|i| format!("({i}, 'row-{i}')"))
        .collect::<Vec<_>>()
        .join(", ");
    exec(
        &primary,
        &format!("INSERT INTO bulk_items (id, note) VALUES {values}"),
    );
    exec(
        &primary,
        "INSERT INTO bulk_items (id, note) VALUES (51, 'row-51')",
    );

    let mut outbox_rows = 0usize;
    if let Some(manager) = primary.db().store().get_collection("red.storage.metadata") {
        let _ = manager.try_for_each_entity(
            usize::MAX,
            &mut |e: &reddb_server::storage::UnifiedEntity| {
                if let reddb_server::storage::EntityData::Row(row) = &e.data {
                    if row.get_field("key").and_then(|v| v.as_text())
                        == Some("replication.transaction_outbox")
                    {
                        outbox_rows += 1;
                    }
                }
                true
            },
        );
    }
    assert_eq!(outbox_rows, 1);
    let lsns: Vec<u64> = logical_records(&primary).iter().map(|r| r.lsn).collect();
    assert_eq!(lsns, (1..=51u64).collect::<Vec<_>>());
    drop(primary);

    let reopened = RedDBRuntime::with_options(opts).unwrap();
    exec(
        &reopened,
        "INSERT INTO bulk_items (id, note) VALUES (52, 'row-52')",
    );
    let after = logical_records(&reopened);
    assert_eq!((after.len(), after.last().map(|r| r.lsn)), (52, Some(52)));
}
