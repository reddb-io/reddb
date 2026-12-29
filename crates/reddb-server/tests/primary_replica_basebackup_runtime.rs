use std::fs;
use std::path::PathBuf;
use std::process::{Command, ExitCode};

use reddb_server::{RedDBOptions, RedDBRuntime};

#[path = "support/primary_replica_file.rs"]
mod primary_replica_file;

const BASEBACKUP_CRASH_CHILD_ENV: &str = "REDDB_PRIMARY_REPLICA_BASEBACKUP_RUNTIME_CRASH_CHILD";
const BASEBACKUP_CRASH_DATA_PATH_ENV: &str = "REDDB_PRIMARY_REPLICA_BASEBACKUP_RUNTIME_DATA_PATH";
const PRIMARY_REPLICA_CRASH_ENV: &str = "REDDB_PRIMARY_REPLICA_CRASH_AT";

#[test]
fn runtime_creates_chunked_primary_replica_basebackup() {
    let data_path = primary_replica_file::temp_data_path("primary_replica_basebackup");
    primary_replica_file::cleanup(&data_path);

    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("runtime boots");
    runtime
        .execute_query("INSERT INTO backup_items (id, name) VALUES (1, 'alpha')")
        .expect("insert row");

    let manifest = runtime
        .create_primary_replica_basebackup(64)
        .expect("create basebackup")
        .expect("basebackup manifest");
    assert_eq!(manifest.timeline, reddb_file::TimelineId::initial());
    assert!(!manifest.chunks.is_empty());

    let plan = runtime
        .primary_replica_file_plan()
        .expect("primary-replica plan");
    let backup = reddb_file::BaseBackupPlan::new(
        manifest.timeline,
        manifest.start_lsn,
        manifest.checkpoint_lsn,
    );
    assert!(plan.basebackup_path(&backup).exists());
    manifest
        .verify_snapshot_parts(plan.basebackup_dir())
        .expect("basebackup chunks verify");
    let snapshot = manifest
        .read_snapshot_parts(plan.basebackup_dir())
        .expect("read basebackup snapshot");
    assert!(!snapshot.is_empty());
    let staged_root = data_path.with_extension("basebackup-staged");
    let _ = fs::remove_dir_all(&staged_root);
    if manifest.chunks.len() > 1 {
        let first = &manifest.chunks[0];
        let first_bytes = fs::read(plan.basebackup_dir().join(&first.relative_path))
            .expect("read first source basebackup chunk");
        let first_staged_path = staged_root.join(&first.relative_path);
        fs::create_dir_all(first_staged_path.parent().expect("first chunk parent"))
            .expect("create first staged parent");
        fs::write(&first_staged_path, first_bytes).expect("pre-stage first chunk");

        let second = &manifest.chunks[1];
        let second_staged_path = staged_root.join(&second.relative_path);
        fs::create_dir_all(second_staged_path.parent().expect("second chunk parent"))
            .expect("create second staged parent");
        fs::write(&second_staged_path, b"corrupt").expect("pre-stage corrupt second chunk");

        let recovered = reddb_server::replication::replica::recover_staged_basebackup_chunks(
            &manifest,
            &staged_root,
        )
        .expect("recover staged chunks");
        assert!(
            recovered.contains(&first.ordinal),
            "valid pre-staged chunk should be reused"
        );
        assert!(
            !recovered.contains(&second.ordinal),
            "corrupt pre-staged chunk should not be reused"
        );
        assert!(
            !second_staged_path.exists(),
            "corrupt pre-staged chunk should be removed for redownload"
        );
    }
    for chunk in &manifest.chunks {
        let chunk_bytes = fs::read(plan.basebackup_dir().join(&chunk.relative_path))
            .expect("read source basebackup chunk");
        let payload = reddb_wire::replication::BaseBackupChunk {
            snapshot_available: true,
            replica_id: "replica-test".to_string(),
            slot_restart_lsn: manifest.checkpoint_lsn,
            snapshot_lsn: Some(manifest.checkpoint_lsn),
            snapshot_token: None,
            snapshot_total_bytes: Some(manifest.snapshot_bytes),
            snapshot_checksum: None,
            snapshot_offset: chunk.snapshot_offset,
            next_snapshot_offset: None,
            snapshot_complete: chunk.ordinal as usize + 1 == manifest.chunks.len(),
            snapshot_path: None,
            snapshot_chunk: None,
            snapshot_hex: None,
            metadata_binary: None,
            metadata_json: None,
            basebackup_available: true,
            basebackup_timeline: Some(manifest.timeline.0),
            basebackup_start_lsn: Some(manifest.start_lsn),
            basebackup_checkpoint_lsn: Some(manifest.checkpoint_lsn),
            basebackup_snapshot_bytes: Some(manifest.snapshot_bytes),
            basebackup_snapshot_checksum: Some(manifest.snapshot_checksum.into()),
            basebackup_manifest: Some(manifest.encode()),
            basebackup_chunks: Vec::new(),
            basebackup_chunk_ordinal: Some(chunk.ordinal),
            basebackup_chunk: Some(chunk_bytes),
        };
        let staged = reddb_server::replication::replica::stage_basebackup_snapshot_chunk(
            &payload,
            &staged_root,
        )
        .expect("stage basebackup chunk")
        .expect("basebackup payload");
        assert_eq!(staged.manifest, manifest);
        assert_eq!(staged.chunk_ordinal, Some(chunk.ordinal));
    }
    manifest
        .verify_snapshot_parts(&staged_root)
        .expect("staged chunks verify");
    let restore_path = data_path.with_extension("basebackup-restore.rdb");
    let checkpoint_lsn = runtime
        .materialize_primary_replica_basebackup_snapshot(&manifest, &staged_root, &restore_path)
        .expect("materialize basebackup snapshot");
    assert_eq!(checkpoint_lsn, manifest.checkpoint_lsn);
    let restored = RedDBRuntime::with_options(RedDBOptions::persistent(&restore_path))
        .expect("restored runtime opens");
    let result = restored
        .execute_query("SELECT id, name FROM backup_items WHERE id = 1")
        .expect("query restored basebackup");
    assert_eq!(result.result.len(), 1);

    let _ = fs::remove_file(&restore_path);
    let _ = fs::remove_dir_all(&staged_root);
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn late_replica_replays_only_writes_after_the_backup_and_reopens() {
    use reddb_server::replication::cdc::ChangeRecord;
    use reddb_server::replication::logical::{ApplyMode, LogicalChangeApplier};
    use reddb_server::replication::primary::LogicalWalSpool;
    use reddb_server::runtime::mvcc::{clear_current_tenant, set_current_tenant};
    use reddb_server::ReplicationConfig;

    fn labels(runtime: &RedDBRuntime) -> Vec<String> {
        let result = runtime
            .execute_query("SELECT label FROM recovery_items ORDER BY id")
            .expect("read recovered rows");
        result
            .result
            .records
            .iter()
            .map(|row| {
                row.get("label")
                    .and_then(reddb_types::Value::as_text)
                    .expect("named text column")
                    .to_owned()
            })
            .collect()
    }

    let dir = tempfile::tempdir().expect("temporary store");
    let source = dir.path().join("primary.rdb");
    let target = dir.path().join("late.rdb");
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(&source).with_replication(ReplicationConfig::primary()),
    )
    .expect("open primary");
    let create = |name: &str| {
        set_current_tenant("acme".into());
        let created = primary.execute_query(&format!("CREATE TABLE {name} (id INT, label TEXT)"));
        clear_current_tenant();
        created.expect("create table");
    };
    // The tenant that made a table stays its owner in the copy and in the log.
    let check_owner = |runtime: &RedDBRuntime, name: &str| {
        let db = runtime.db();
        let made = db.collection_contract(name).expect("definition");
        let key = format!("collection_tenants.red.created.{name}");
        assert_eq!(
            db.store().get_config(&key),
            Some(reddb_types::Value::text(format!(
                "{} acme",
                made.created_at_unix_ms
            ))),
            "{name}"
        );
    };
    create("recovery_items");
    check_owner(&primary, "recovery_items");
    primary
        .execute_query("INSERT INTO recovery_items (id, label) VALUES (1, 'before')")
        .expect("seed backup");
    primary.flush().expect("checkpoint initial row");
    let manifest = primary
        .create_primary_replica_basebackup(64 * 1024)
        .expect("make backup")
        .expect("backup manifest");
    let plan = primary.primary_replica_file_plan().expect("file plan");

    // No replica exists yet. Both writes must come from replay, not the snapshot.
    for sql in [
        "INSERT INTO recovery_items (id, label) VALUES (3, 'third')",
        "INSERT INTO recovery_items (id, label) VALUES (2, 'second')",
    ] {
        primary.execute_query(sql).expect("write after backup");
    }
    create("made_later");
    primary.flush().expect("publish logical changes");
    let expected = ["before", "second", "third"];
    assert_eq!(labels(&primary), expected);
    let cut = primary
        .materialize_primary_replica_basebackup_snapshot(&manifest, plan.basebackup_dir(), &target)
        .expect("restore the earlier cut");
    assert_eq!(cut, manifest.checkpoint_lsn);
    let mut options = RedDBOptions::persistent(&target)
        .with_replication(ReplicationConfig::replica("http://127.0.0.1:1"));
    options.replica_loop_enabled = false;
    let replica = RedDBRuntime::with_options(options.clone()).expect("open late replica");
    assert_eq!(labels(&replica), ["before"]);
    check_owner(&replica, "recovery_items");

    let spool = LogicalWalSpool::open(&source).expect("open logical WAL");
    let end = spool.current_lsn();
    assert!(end > cut);
    let applier = LogicalChangeApplier::new(cut);
    let mut cursor = cut;
    while cursor < end {
        let batch = spool.read_since(cursor, 1).expect("read next record");
        let [(lsn, data)] = batch.as_slice() else {
            panic!("missing logical record after {cursor} up to {end}");
        };
        assert!(*lsn > cursor && *lsn <= end);
        let change = ChangeRecord::decode(data).expect("decode change");
        assert_eq!(change.lsn, *lsn);
        applier
            .apply(replica.db().as_ref(), &change, ApplyMode::Replica)
            .expect("apply change");
        cursor = *lsn;
    }
    assert_eq!(applier.last_applied_lsn(), end);
    assert_eq!(labels(&replica), expected);
    replica.flush().expect("checkpoint caught-up replica");
    drop(replica);
    let reopened = RedDBRuntime::with_options(options).expect("reopen the complete replica");
    assert_eq!(labels(&reopened), expected);
    check_owner(&reopened, "recovery_items");
    check_owner(&reopened, "made_later");
}

#[test]
fn runtime_basebackup_retry_recovers_orphaned_parts_after_crash() {
    if std::env::var(BASEBACKUP_CRASH_CHILD_ENV).ok().as_deref() == Some("1") {
        return;
    }

    let data_path = primary_replica_file::temp_data_path("primary_replica_basebackup_parts_crash");
    primary_replica_file::cleanup(&data_path);

    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path))
            .expect("runtime boots");
        runtime
            .execute_query("INSERT INTO backup_items (id, name) VALUES (1, 'alpha')")
            .expect("insert row");
        runtime.flush().expect("flush runtime");
    }

    let child = Command::new(std::env::current_exe().expect("current test exe"))
        .arg("--exact")
        .arg("runtime_basebackup_crash_child")
        .arg("--nocapture")
        .env(BASEBACKUP_CRASH_CHILD_ENV, "1")
        .env(BASEBACKUP_CRASH_DATA_PATH_ENV, &data_path)
        .env(
            PRIMARY_REPLICA_CRASH_ENV,
            "basebackup_after_parts_dir_rename",
        )
        .status()
        .expect("run crash child");
    assert_eq!(child.code(), Some(173), "child should crash");

    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("runtime reopens");
    let plan = runtime
        .primary_replica_file_plan()
        .expect("primary-replica plan");
    assert!(
        plan.list_basebackups()
            .expect("list basebackups after crash")
            .is_empty(),
        "parts-only crash must not publish a visible basebackup"
    );

    let manifest = runtime
        .create_primary_replica_basebackup(64)
        .expect("retry basebackup after parts-only crash")
        .expect("basebackup manifest");
    manifest
        .verify_snapshot_parts(plan.basebackup_dir())
        .expect("retried basebackup chunks verify");
    let restore_path = data_path.with_extension("basebackup-retry-restore.rdb");
    runtime
        .materialize_primary_replica_basebackup_snapshot(
            &manifest,
            plan.basebackup_dir(),
            &restore_path,
        )
        .expect("materialize retried basebackup");
    let restored = RedDBRuntime::with_options(RedDBOptions::persistent(&restore_path))
        .expect("restored runtime opens");
    assert_eq!(
        restored
            .execute_query("SELECT id, name FROM backup_items WHERE id = 1")
            .expect("query restored row")
            .result
            .len(),
        1
    );

    let _ = fs::remove_file(&restore_path);
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_basebackup_crash_child() -> ExitCode {
    if std::env::var(BASEBACKUP_CRASH_CHILD_ENV).ok().as_deref() != Some("1") {
        return ExitCode::SUCCESS;
    }
    let data_path =
        PathBuf::from(std::env::var(BASEBACKUP_CRASH_DATA_PATH_ENV).expect("data path env"));
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("runtime boots");
    let _ = runtime.create_primary_replica_basebackup(64);
    ExitCode::from(1)
}

#[test]
fn runtime_classifies_catchup_mode_from_available_basebackups() {
    let data_path = primary_replica_file::temp_data_path("primary_replica_catchup_mode");
    primary_replica_file::cleanup(&data_path);

    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("runtime boots");
    assert_eq!(
        runtime
            .primary_replica_catchup_mode(1, 0)
            .expect("catchup mode")
            .expect("file plan"),
        reddb_file::ReplicaCatchupMode::Reclone,
        "without a usable basebackup, a replica behind retention must reclone"
    );

    runtime
        .execute_query("INSERT INTO catchup_items (id, name) VALUES (1, 'alpha')")
        .expect("insert row");
    let manifest = runtime
        .create_primary_replica_basebackup(64)
        .expect("create basebackup")
        .expect("basebackup manifest");
    assert_eq!(
        runtime
            .primary_replica_catchup_mode(manifest.checkpoint_lsn, 0)
            .expect("catchup mode")
            .expect("file plan"),
        reddb_file::ReplicaCatchupMode::BaseBackupThenWal,
        "a usable basebackup lets the replica rebuild from snapshot then WAL"
    );

    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_catchup_mode_uses_visible_basebackup_or_reclone_after_wal_gap() {
    let data_path = primary_replica_file::temp_data_path("primary_replica_catchup_gap");
    primary_replica_file::cleanup(&data_path);

    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("runtime boots");
    runtime
        .execute_query("INSERT INTO catchup_gap_items (id, name) VALUES (1, 'alpha')")
        .expect("insert row");
    let manifest = runtime
        .create_primary_replica_basebackup(64)
        .expect("create basebackup")
        .expect("basebackup manifest");
    let available_from_lsn = manifest.checkpoint_lsn;
    let replica_lsn = available_from_lsn.saturating_sub(1);
    assert_eq!(
        runtime
            .primary_replica_catchup_mode(available_from_lsn, replica_lsn)
            .expect("catchup mode")
            .expect("file plan"),
        reddb_file::ReplicaCatchupMode::BaseBackupThenWal,
        "replica behind retention should rebuild from visible basebackup then WAL"
    );

    let plan = runtime
        .primary_replica_file_plan()
        .expect("primary-replica plan");
    let backup = reddb_file::BaseBackupPlan::new(
        manifest.timeline,
        manifest.start_lsn,
        manifest.checkpoint_lsn,
    );
    fs::remove_file(plan.basebackup_path(&backup)).expect("remove visible basebackup manifest");
    assert_eq!(
        runtime
            .primary_replica_catchup_mode(available_from_lsn, replica_lsn)
            .expect("catchup mode without backup")
            .expect("file plan"),
        reddb_file::ReplicaCatchupMode::Reclone,
        "replica behind retention with no visible basebackup must reclone"
    );

    primary_replica_file::cleanup(&data_path);
}
