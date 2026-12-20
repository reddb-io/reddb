use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};

fn is_catalog_create_envelope(record: &reddb_server::replication::cdc::ChangeRecord) -> bool {
    use reddb_server::replication::cdc::ChangeOperation;
    record.operation == ChangeOperation::Transaction
        && record
            .metadata
            .as_ref()
            .and_then(|value| value.as_str())
            .and_then(ChangeOperation::from_wire_str)
            .is_some_and(ChangeOperation::is_catalog_create)
}

fn logical_records(runtime: &RedDBRuntime) -> Vec<reddb_server::replication::cdc::ChangeRecord> {
    let plan = runtime.primary_replica_file_plan().expect("file plan");
    let path = plan.wal_segment_path(1);
    if !path.exists() {
        return Vec::new();
    }
    reddb_file::PrimaryReplicaWalSegment::read_from_path(path)
        .expect("logical WAL")
        .records
        .into_iter()
        .map(|record| {
            reddb_server::replication::cdc::ChangeRecord::decode(&record.payload).expect("record")
        })
        .filter(|record| !is_catalog_create_envelope(record))
        .collect()
}

#[test]
fn rollback_never_publishes_logical_changes() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("primary.rdb"))
            .with_replication(ReplicationConfig::primary()),
    )
    .expect("primary");
    runtime
        .execute_query("CREATE TABLE rollback_rows (id INT)")
        .expect("schema");
    let before = runtime.primary_logical_head_lsn();
    set_current_connection_id(9001);
    runtime.execute_query("BEGIN").expect("begin");
    runtime
        .execute_query("INSERT INTO rollback_rows (id) VALUES (42)")
        .expect("insert");
    let during = runtime.primary_logical_head_lsn();
    runtime.execute_query("ROLLBACK").expect("rollback");
    clear_current_connection_id();
    assert_eq!(during, before, "uncommitted changes must remain private");
    assert_eq!(runtime.primary_logical_head_lsn(), before);
    assert!(logical_records(&runtime).is_empty());
    assert!(runtime
        .execute_query("SELECT * FROM rollback_rows")
        .expect("query")
        .result
        .records
        .is_empty());
}

#[test]
fn commit_publishes_only_surviving_savepoint_changes_in_commit_order() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("primary.rdb");
    let options = RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary");
    let replica = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("replica store");
    for runtime in [&primary, &replica] {
        runtime
            .execute_query("CREATE TABLE committed_rows (id INT)")
            .expect("schema");
    }
    set_current_connection_id(9002);
    primary.execute_query("BEGIN").expect("begin");
    primary
        .execute_query("INSERT INTO committed_rows (id) VALUES (1)")
        .expect("insert");
    primary
        .execute_query("SAVEPOINT discarded")
        .expect("savepoint");
    primary
        .execute_query("INSERT INTO committed_rows (id) VALUES (2)")
        .expect("insert");
    primary
        .execute_query("ROLLBACK TO SAVEPOINT discarded")
        .expect("rollback savepoint");
    clear_current_connection_id();
    primary
        .execute_query("INSERT INTO committed_rows (id) VALUES (3)")
        .expect("autocommit");
    set_current_connection_id(9002);
    primary.execute_query("COMMIT").expect("commit");
    clear_current_connection_id();
    let records = logical_records(&primary);
    assert_eq!(records.len(), 2, "aborted savepoint must not be published");
    assert_eq!(
        records.iter().map(|record| record.lsn).collect::<Vec<_>>(),
        vec![2, 3]
    );
    let applier = reddb_server::replication::logical::LogicalChangeApplier::new(0);
    for record in &records {
        applier
            .apply(
                replica.db().as_ref(),
                record,
                reddb_server::replication::logical::ApplyMode::Replica,
            )
            .expect("apply");
    }
    assert_eq!(
        replica
            .execute_query("SELECT * FROM committed_rows")
            .expect("query")
            .result
            .records
            .len(),
        2
    );
    assert!(replica
        .execute_query("SELECT * FROM committed_rows WHERE id = 2")
        .expect("query")
        .result
        .records
        .is_empty());
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("reopen");
    assert_eq!(
        logical_records(&reopened).len(),
        2,
        "restart does not duplicate projection"
    );
}

#[test]
#[cfg(debug_assertions)]
fn durable_transaction_recovers_projection_after_process_loss() {
    for point in ["before_wal", "after_wal", "after_projection"] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("primary.rdb");
        let options =
            RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("primary");
            runtime
                .execute_query("CREATE TABLE crash_rows (id INT)")
                .expect("schema");
            runtime
                .execute_query("INSERT INTO crash_rows (id) VALUES (99)")
                .expect("seed deleted row");
            runtime.flush().expect("checkpoint schema");
        }
        let status = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args([
                "--exact",
                "transaction_projection_crash_child",
                "--nocapture",
            ])
            .env("REDDB_TRANSACTION_REPLICATION_CRASH_PATH", &path)
            .env("REDDB_TRANSACTION_REPLICATION_CRASH_AT", point)
            .status()
            .expect("crash child");
        assert_eq!(status.code(), Some(173), "crash at {point}");
        let recovered = RedDBRuntime::with_options(options.clone()).expect("recover");
        let expected = if point == "before_wal" { 1 } else { 2 };
        assert_eq!(
            recovered
                .execute_query("SELECT * FROM crash_rows")
                .expect("query")
                .result
                .records
                .len(),
            expected,
            "source after {point}"
        );
        assert_eq!(
            logical_records(&recovered).len(),
            expected,
            "projection after {point}"
        );
        drop(recovered);
        let reopened = RedDBRuntime::with_options(options).expect("reopen recovered primary");
        assert_eq!(
            logical_records(&reopened).len(),
            expected,
            "idempotent recovery after {point}"
        );
    }
}

#[test]
#[cfg(debug_assertions)]
fn transaction_projection_crash_child() {
    let Ok(path) = std::env::var("REDDB_TRANSACTION_REPLICATION_CRASH_PATH") else {
        return;
    };
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(path).with_replication(ReplicationConfig::primary()),
    )
    .expect("primary");
    set_current_connection_id(9010);
    runtime.execute_query("BEGIN").expect("begin");
    runtime
        .execute_query("INSERT INTO crash_rows (id) VALUES (1), (2)")
        .expect("insert");
    runtime
        .execute_query("SAVEPOINT removed")
        .expect("savepoint");
    runtime
        .execute_query("INSERT INTO crash_rows (id) VALUES (3)")
        .expect("discarded insert");
    runtime
        .execute_query("ROLLBACK TO SAVEPOINT removed")
        .expect("rollback savepoint");
    runtime
        .execute_query("DELETE FROM crash_rows WHERE id = 99")
        .expect("delete");
    runtime.execute_query("COMMIT").expect("commit");
    panic!("expected crash point");
}

#[test]
fn projection_io_failure_retains_ordered_commits_without_reusing_lsns() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("primary.rdb");
    let options = RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary");
    primary
        .execute_query("CREATE TABLE durable_rows (id INT)")
        .expect("schema");
    let spool = reddb_server::replication::primary::LogicalWalSpool::path_for(&path);
    primary
        .primary_replication()
        .expect("primary replication")
        .logical_wal_spool
        .as_ref()
        .expect("logical WAL spool")
        .close_writer();
    let saved = directory.path().join("saved.spool");
    std::fs::rename(&spool, &saved).expect("retain original spool");
    std::fs::create_dir(&spool).expect("make spool append fail");
    set_current_connection_id(9020);
    primary.execute_query("BEGIN").expect("begin");
    primary
        .execute_query("INSERT INTO durable_rows (id) VALUES (1)")
        .expect("insert");
    let commit_error = primary
        .execute_query("COMMIT")
        .expect_err("publication fails");
    clear_current_connection_id();
    assert!(commit_error.to_string().contains("locally durable"));
    assert!(primary
        .execute_query("INSERT INTO durable_rows (id) VALUES (2)")
        .is_err());
    assert_eq!(
        primary
            .execute_query("SELECT * FROM durable_rows")
            .expect("local rows")
            .result
            .records
            .len(),
        2
    );
    std::fs::remove_dir(&spool).expect("remove injected failure");
    std::fs::rename(&saved, &spool).expect("restore original spool");
    // Recovery must also work without a restart. A third commit drains the
    // retained prefix before publishing its own record.
    primary
        .execute_query("INSERT INTO durable_rows (id) VALUES (3)")
        .expect("recover and publish");
    let records = logical_records(&primary);
    assert_eq!(
        records.iter().map(|record| record.lsn).collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
    let replica = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("replica store");
    replica
        .execute_query("CREATE TABLE durable_rows (id INT)")
        .expect("replica schema");
    let applier = reddb_server::replication::logical::LogicalChangeApplier::new(0);
    for record in &records {
        applier
            .apply(
                replica.db().as_ref(),
                record,
                reddb_server::replication::logical::ApplyMode::Replica,
            )
            .expect("apply ordered commits");
    }
    assert_eq!(
        replica
            .execute_query("SELECT * FROM durable_rows")
            .expect("replica rows")
            .result
            .records
            .len(),
        3
    );
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("reopen");
    assert_eq!(logical_records(&reopened).len(), 3);
}

#[test]
fn transaction_batch_is_one_record_and_cdc_cursor_survives_reopen() {
    let directory = tempfile::tempdir().expect("temporary directory should be created");
    let options = RedDBOptions::persistent(directory.path().join("primary.rdb"))
        .with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary runtime should open");
    primary
        .execute_query("CREATE TABLE batched (id INT)")
        .expect("batched table should be created");
    set_current_connection_id(9030);
    primary
        .execute_query("BEGIN")
        .expect("transaction should begin");
    primary
        .execute_query("INSERT INTO batched (id) VALUES (1), (2), (3)")
        .expect("batched insert should succeed");
    primary
        .execute_query("COMMIT")
        .expect("insert transaction should commit");
    clear_current_connection_id();
    let records = logical_records(&primary);
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].operation,
        reddb_server::replication::cdc::ChangeOperation::Transaction
    );
    set_current_connection_id(9030);
    primary
        .execute_query("BEGIN")
        .expect("transaction should begin");
    primary
        .execute_query("DELETE FROM batched")
        .expect("batched delete should succeed");
    primary
        .execute_query("COMMIT")
        .expect("delete transaction should commit");
    clear_current_connection_id();
    let before = primary.cdc_current_lsn();
    assert!(before >= 6);
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("primary runtime should reopen");
    reopened
        .execute_query("INSERT INTO batched (id) VALUES (4)")
        .expect("post-reopen insert should succeed");
    assert!(reopened.cdc_current_lsn() > before);
    assert_eq!(logical_records(&reopened).len(), 3);
}

#[test]
fn oversized_transaction_cannot_commit_a_partial_source_or_projection() {
    let directory = tempfile::tempdir().expect("temporary directory should be created");
    let options = RedDBOptions::persistent(directory.path().join("primary.rdb"))
        .with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary runtime should open");
    primary
        .execute_query("CREATE TABLE bounded (id INT, payload BLOB)")
        .expect("bounded table should be created");
    set_current_connection_id(9040);
    primary
        .execute_query("BEGIN")
        .expect("transaction should begin");
    // Incompressible bytes exercise the encoded-record limit (MAX_PENDING_BYTES = 4 MiB),
    // not the value compressor's best case for a repeated string. With M-07 Part 6A `RCB1`
    // compact binary encoding (zero 2x hex expansion), 5 MiB raw exceeds the 4 MiB ceiling.
    let mut seed = 1u64;
    let bytes = (0..5 * 1024 * 1024)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as u8
        })
        .collect();
    let payload = reddb_types::Value::Blob(bytes);
    let error = primary
        .execute_query_with_params(
            "INSERT INTO bounded (id, payload) VALUES (1, $1)",
            &[payload],
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("replication buffer limit"),
        "{error}"
    );
    assert!(primary.execute_query("COMMIT").is_err());
    clear_current_connection_id();
    assert!(primary
        .execute_query("SELECT id FROM bounded")
        .expect("bounded table should remain queryable")
        .result
        .records
        .is_empty());
    assert!(logical_records(&primary).is_empty());
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("primary runtime should reopen");
    assert!(reopened
        .execute_query("SELECT id FROM bounded")
        .expect("bounded table should remain queryable after reopen")
        .result
        .records
        .is_empty());
    assert!(logical_records(&reopened).is_empty());
}

#[test]
fn autocommit_multi_row_insert_publishes_batched_outbox_and_retires_prior_frontier() {
    let directory = tempfile::tempdir().expect("temporary directory should be created");
    let options = RedDBOptions::persistent(directory.path().join("primary_batch.rdb"))
        .with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary runtime should open");
    primary
        .execute_query("CREATE TABLE bulk_items (id INT, note TEXT)")
        .expect("table should be created");

    let values = (1..=50)
        .map(|i| format!("({i}, 'row-{i}')"))
        .collect::<Vec<_>>()
        .join(", ");
    primary
        .execute_query(&format!(
            "INSERT INTO bulk_items (id, note) VALUES {values}"
        ))
        .expect("50-row autocommit insert should succeed");

    // Advance durable projection frontier (automatic syncs are amortized every
    // 256 records) so the follow-up insert can safely retire the 50-row outbox
    // atomically in its replacement WAL batch.
    primary
        .primary_replication()
        .expect("primary replication")
        .sync_durable_projections()
        .expect("sync durable projections");

    // Follow with a single-row autocommit insert and verify outbox stays at 1 retained frontier row.
    primary
        .execute_query("INSERT INTO bulk_items (id, note) VALUES (51, 'row-51')")
        .expect("single-row follow-up insert should succeed");

    let mut outbox_rows = 0usize;
    if let Some(manager) = primary.db().store().get_collection("red.storage.metadata") {
        let _ = manager.try_for_each_entity(
            usize::MAX,
            &mut |entity: &reddb_server::storage::UnifiedEntity| {
                if let reddb_server::storage::EntityData::Row(row) = &entity.data {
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
    assert_eq!(
        outbox_rows, 1,
        "already-published outbox rows must be retired atomically in the replacement WAL batch"
    );

    let records = logical_records(&primary);
    let lsns: Vec<u64> = records.iter().map(|r| r.lsn).collect();
    assert_eq!(lsns, (2..=52u64).collect::<Vec<_>>());

    // Reopen must preserve all 51 DML records (LSN 2..=52 after CREATE TABLE LSN 1)
    // and continue allocating cleanly at LSN 53.
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("reopen primary");
    reopened
        .execute_query("INSERT INTO bulk_items (id, note) VALUES (52, 'row-52')")
        .expect("post-reopen insert should succeed");
    let after_reopen = logical_records(&reopened);
    assert_eq!(after_reopen.len(), 52);
    assert_eq!(after_reopen.last().map(|r| r.lsn), Some(53));
}

#[test]
fn outbox_backed_projection_amortizes_syncs_and_recovers_cleanly() {
    let directory = tempfile::tempdir().expect("temporary directory should be created");
    let options = RedDBOptions::persistent(directory.path().join("primary_proj.rdb"))
        .with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary runtime should open");
    primary
        .execute_query("CREATE TABLE proj_items (id INT, note TEXT)")
        .expect("table should be created");

    for i in 1..=20 {
        primary
            .execute_query(&format!(
                "INSERT INTO proj_items (id, note) VALUES ({i}, 'row-{i}')"
            ))
            .expect("single-row insert should succeed");
    }

    let repl = primary.primary_replication().expect("primary replication");
    let (current_lsn, durable_lsn, syncs_total, records_total) = repl.projection_stats();
    assert!(
        current_lsn >= 20,
        "expected at least 20 logical records, got {current_lsn}"
    );
    assert!(
        records_total >= 20,
        "expected projection_records_total >= 20, got {records_total}"
    );
    assert!(
        syncs_total <= 2,
        "expected amortized projection syncs <= 2 for 20 single-row commits, got {syncs_total}"
    );
    assert!(
        durable_lsn <= current_lsn,
        "durable_projection_lsn ({durable_lsn}) must never exceed current_lsn ({current_lsn})"
    );

    // Explicit flush must advance durable_projection_lsn to current_lsn.
    primary.flush().expect("flush should sync projections");
    let (after_cur, after_dur, _, _) = repl.projection_stats();
    assert_eq!(after_dur, after_cur);

    // Clean drop + reopen must preserve every record in both WAL segment and spool.
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("reopen primary");
    assert_eq!(logical_records(&reopened).len(), 20);
    let plan = reopened.primary_replica_file_plan().expect("file plan");
    let seg = reddb_file::PrimaryReplicaWalSegment::read_from_path(plan.wal_segment_path(1))
        .expect("segment should be readable after reopen");
    assert!(
        seg.records.len() >= 20,
        "expected >= 20 WAL segment records after reopen, got {}",
        seg.records.len()
    );
}

#[test]
fn async_projection_worker_io_failure_latches_and_recovers_in_order() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("primary_async_err.rdb");
    let options = RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary");
    primary
        .execute_query("CREATE TABLE async_rows (id INT)")
        .expect("schema");
    let repl = primary.primary_replication().expect("primary replication");
    // Simulate a live StreamWalBidi subscriber so PrimaryProjectionWorker runs
    // on the asynchronous background offload path.
    let _stream_guard = repl.register_active_wal_stream();
    let spool = reddb_server::replication::primary::LogicalWalSpool::path_for(&path);
    repl.logical_wal_spool
        .as_ref()
        .expect("logical WAL spool")
        .close_writer();
    let saved = directory.path().join("saved.spool");
    std::fs::rename(&spool, &saved).expect("retain original spool");
    std::fs::create_dir(&spool).expect("make spool append fail");

    // Enqueue an async projection write whose background disk write will fail.
    let _ = primary.execute_query("INSERT INTO async_rows (id) VALUES (1)");
    // Draining projections MUST surface the latched background I/O error and
    // leave reconciliation armed rather than silently dropping the record.
    let sync_err = repl
        .sync_durable_projections()
        .expect_err("background projection I/O failure must surface");
    assert!(!sync_err.to_string().is_empty());

    // Restore the spool and commit a second row: recovery must replay row 1
    // from the durable `.rdb` outbox before publishing row 2 with zero gaps.
    std::fs::remove_dir(&spool).expect("remove injected failure");
    std::fs::rename(&saved, &spool).expect("restore original spool");
    primary
        .execute_query("INSERT INTO async_rows (id) VALUES (2)")
        .expect("recovery commit should succeed");
    repl.sync_durable_projections()
        .expect("projections should sync cleanly after recovery");
    let records = logical_records(&primary);
    assert_eq!(
        records.iter().map(|record| record.lsn).collect::<Vec<_>>(),
        vec![2, 3],
        "failed async projection must be replayed in exact LSN order on recovery"
    );
}

#[test]
fn b48_primary_kv_fused_outbox_survives_reopen_in_grouped_and_strict_modes() {
    use reddb_server::api::DurabilityMode;
    use reddb_server::replication::cdc::ChangeOperation;
    use reddb_server::storage::profile::StorageDeployPreset;
    use reddb_types::Value;

    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("b48_primary_kv.rdb");
    let options = RedDBOptions::persistent(&path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
        .expect("ha profile")
        .with_durability_mode(DurabilityMode::WalDurableGrouped)
        .with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("open primary");

    primary
        .execute_query("CREATE KV kv_b48")
        .expect("create kv catalog");

    // Seed 10 keys with TTL metadata, then overwrite them 30 times, plus INCR & CAS.
    for i in 0..10usize {
        primary
            .execute_query(&format!("KV PUT kv_b48.k{i} = 'seed-{i}' EXPIRE 600s"))
            .expect("seed kv");
    }
    for round in 1..=30usize {
        let i = round % 10;
        primary
            .execute_query(&format!("KV PUT kv_b48.k{i} = 'val-{round}'"))
            .expect("overwrite kv");
    }
    for _ in 0..10usize {
        primary
            .execute_query("KV INCR kv_b48.hits")
            .expect("kv incr");
    }
    primary
        .execute_query("KV PUT kv_b48.guard = 'keep-me' EXPIRE 600s")
        .expect("seed guard");
    primary
        .execute_query("KV CAS kv_b48.guard EXPECT 'keep-me' SET 'swapped'")
        .expect("kv cas");

    // Verify Strict mode also fuses cleanly on WAL-backed stores without
    // losing data across restart.
    primary
        .execute_query("SET CONFIG durability.mode = 'strict'")
        .expect("set strict");
    primary
        .execute_query("KV PUT kv_b48.guard = 'strict-ok'")
        .expect("strict overwrite");
    assert_eq!(
        primary
            .execute_query("KV GET kv_b48.guard")
            .expect("read strict guard")
            .result
            .records[0]
            .get("value"),
        Some(&Value::text("strict-ok"))
    );

    // Outbox rows must be retired atomically rather than accumulating per KV op.
    let mut outbox_rows = 0usize;
    if let Some(manager) = primary.db().store().get_collection("red.config") {
        let _ = manager.try_for_each_entity(
            usize::MAX,
            &mut |entity: &reddb_server::storage::UnifiedEntity| {
                if let reddb_server::storage::EntityData::Row(row) = &entity.data {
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
    assert!(
        outbox_rows <= 2,
        "already-published KV outbox rows must be retired atomically, found {outbox_rows}"
    );

    // Verify logical WAL records decode cleanly including compact inner
    // Transaction members for overwrites.
    primary.flush().expect("flush projections");
    let records = logical_records(&primary);
    let tx_count = records
        .iter()
        .filter(|r| {
            r.operation == ChangeOperation::Transaction
                && r.metadata.is_none()
                && r.refresh_records.as_ref().is_some_and(|inner| {
                    inner.len() == 2
                        && inner.iter().all(|b| {
                            reddb_server::replication::cdc::ChangeRecord::decode(b).is_ok()
                        })
                })
        })
        .count();
    assert!(
        tx_count >= 40,
        "expected >= 40 compact KV replacement Transaction records, got {tx_count}"
    );

    // Reopen Primary from disk and confirm all values & logical LSN continuity survive.
    let head_before_drop = primary.primary_logical_head_lsn();
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("reopen primary");
    assert_eq!(
        reopened
            .execute_query("KV GET kv_b48.guard")
            .expect("guard after reopen")
            .result
            .records[0]
            .get("value"),
        Some(&Value::text("strict-ok"))
    );
    assert_eq!(
        reopened
            .execute_query("KV GET kv_b48.k0")
            .expect("k0 after reopen")
            .result
            .records[0]
            .get("value"),
        Some(&Value::text("val-30"))
    );
    assert_eq!(
        reopened
            .execute_query("KV GET kv_b48.hits")
            .expect("hits after reopen")
            .result
            .records[0]
            .get("value"),
        Some(&Value::Integer(10))
    );
    reopened
        .execute_query("KV PUT kv_b48.after = 'reopened'")
        .expect("post-reopen kv put");
    assert!(reopened.primary_logical_head_lsn() > head_before_drop);
}
