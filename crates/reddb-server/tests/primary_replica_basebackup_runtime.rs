use std::fs;
use std::path::PathBuf;
use std::process::{Command, ExitCode};

use reddb_server::{RedDBOptions, RedDBRuntime};

#[path = "support/primary_replica_file.rs"]
mod primary_replica_file;

const BASEBACKUP_CRASH_CHILD_ENV: &str = "REDDB_PRIMARY_REPLICA_BASEBACKUP_RUNTIME_CRASH_CHILD";
const BASEBACKUP_CRASH_DATA_PATH_ENV: &str = "REDDB_PRIMARY_REPLICA_BASEBACKUP_RUNTIME_DATA_PATH";
const PRIMARY_REPLICA_CRASH_ENV: &str = "REDDB_PRIMARY_REPLICA_CRASH_AT";

fn open(path: &std::path::Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("runtime boots")
}

#[test]
fn runtime_creates_chunked_primary_replica_basebackup() {
    let data_path = primary_replica_file::temp_data_path("primary_replica_basebackup");
    primary_replica_file::cleanup(&data_path);
    let rt = open(&data_path);
    rt.execute_query("INSERT INTO backup_items (id, name) VALUES (1, 'alpha')")
        .unwrap();
    let manifest = rt.create_primary_replica_basebackup(64).unwrap().unwrap();
    assert_eq!(manifest.timeline, reddb_file::TimelineId::initial());
    assert!(!manifest.chunks.is_empty());

    let plan = rt.primary_replica_file_plan().unwrap();
    let backup = reddb_file::BaseBackupPlan::new(
        manifest.timeline,
        manifest.start_lsn,
        manifest.checkpoint_lsn,
    );
    assert!(plan.basebackup_path(&backup).exists());
    manifest
        .verify_snapshot_parts(plan.basebackup_dir())
        .unwrap();
    assert!(!manifest
        .read_snapshot_parts(plan.basebackup_dir())
        .unwrap()
        .is_empty());

    let staged_root = data_path.with_extension("basebackup-staged");
    let _ = fs::remove_dir_all(&staged_root);
    if manifest.chunks.len() > 1 {
        let (first, second) = (&manifest.chunks[0], &manifest.chunks[1]);
        let p1 = staged_root.join(&first.relative_path);
        fs::create_dir_all(p1.parent().unwrap()).unwrap();
        fs::write(
            &p1,
            fs::read(plan.basebackup_dir().join(&first.relative_path)).unwrap(),
        )
        .unwrap();
        let p2 = staged_root.join(&second.relative_path);
        fs::create_dir_all(p2.parent().unwrap()).unwrap();
        fs::write(&p2, b"corrupt").unwrap();
        let recovered = reddb_server::replication::replica::recover_staged_basebackup_chunks(
            &manifest,
            &staged_root,
        )
        .unwrap();
        assert!(
            recovered.contains(&first.ordinal)
                && !recovered.contains(&second.ordinal)
                && !p2.exists()
        );
    }
    for chunk in &manifest.chunks {
        let chunk_bytes = fs::read(plan.basebackup_dir().join(&chunk.relative_path)).unwrap();
        let payload = reddb_wire::replication::BaseBackupChunk {
            snapshot_available: true,
            replica_id: "replica-test".into(),
            slot_restart_lsn: manifest.checkpoint_lsn,
            snapshot_lsn: Some(manifest.checkpoint_lsn),
            snapshot_token: None,
            snapshot_total_bytes: Some(manifest.snapshot_bytes),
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
        .unwrap()
        .unwrap();
        assert_eq!(
            (staged.manifest, staged.chunk_ordinal),
            (manifest.clone(), Some(chunk.ordinal))
        );
    }
    manifest.verify_snapshot_parts(&staged_root).unwrap();
    let restore_path = data_path.with_extension("basebackup-restore.rdb");
    assert_eq!(
        rt.materialize_primary_replica_basebackup_snapshot(&manifest, &staged_root, &restore_path)
            .unwrap(),
        manifest.checkpoint_lsn
    );
    assert_eq!(
        open(&restore_path)
            .execute_query("SELECT id, name FROM backup_items WHERE id = 1")
            .unwrap()
            .result
            .len(),
        1
    );
    let _ = fs::remove_file(&restore_path);
    let _ = fs::remove_dir_all(&staged_root);
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_basebackup_retry_recovers_orphaned_parts_after_crash() {
    if std::env::var(BASEBACKUP_CRASH_CHILD_ENV).ok().as_deref() == Some("1") {
        return;
    }
    let data_path = primary_replica_file::temp_data_path("primary_replica_basebackup_parts_crash");
    primary_replica_file::cleanup(&data_path);
    {
        let rt = open(&data_path);
        rt.execute_query("INSERT INTO backup_items (id, name) VALUES (1, 'alpha')")
            .unwrap();
        rt.flush().unwrap();
    }
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "runtime_basebackup_crash_child", "--nocapture"])
        .env(BASEBACKUP_CRASH_CHILD_ENV, "1")
        .env(BASEBACKUP_CRASH_DATA_PATH_ENV, &data_path)
        .env(
            PRIMARY_REPLICA_CRASH_ENV,
            "basebackup_after_parts_dir_rename",
        )
        .status()
        .unwrap();
    assert_eq!(child.code(), Some(173));

    let rt = open(&data_path);
    let plan = rt.primary_replica_file_plan().unwrap();
    assert!(plan.list_basebackups().unwrap().is_empty());
    let manifest = rt.create_primary_replica_basebackup(64).unwrap().unwrap();
    manifest
        .verify_snapshot_parts(plan.basebackup_dir())
        .unwrap();
    let restore_path = data_path.with_extension("basebackup-retry-restore.rdb");
    rt.materialize_primary_replica_basebackup_snapshot(
        &manifest,
        plan.basebackup_dir(),
        &restore_path,
    )
    .unwrap();
    assert_eq!(
        open(&restore_path)
            .execute_query("SELECT id, name FROM backup_items WHERE id = 1")
            .unwrap()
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
    let data_path = PathBuf::from(std::env::var(BASEBACKUP_CRASH_DATA_PATH_ENV).unwrap());
    let _ = open(&data_path).create_primary_replica_basebackup(64);
    ExitCode::from(1)
}

#[test]
fn runtime_classifies_catchup_mode_from_available_basebackups() {
    let data_path = primary_replica_file::temp_data_path("primary_replica_catchup_mode");
    primary_replica_file::cleanup(&data_path);
    let rt = open(&data_path);
    assert_eq!(
        rt.primary_replica_catchup_mode(1, 0).unwrap().unwrap(),
        reddb_file::ReplicaCatchupMode::Reclone
    );
    rt.execute_query("INSERT INTO catchup_items (id, name) VALUES (1, 'alpha')")
        .unwrap();
    let manifest = rt.create_primary_replica_basebackup(64).unwrap().unwrap();
    assert_eq!(
        rt.primary_replica_catchup_mode(manifest.checkpoint_lsn, 0)
            .unwrap()
            .unwrap(),
        reddb_file::ReplicaCatchupMode::BaseBackupThenWal
    );
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_catchup_mode_uses_visible_basebackup_or_reclone_after_wal_gap() {
    let data_path = primary_replica_file::temp_data_path("primary_replica_catchup_gap");
    primary_replica_file::cleanup(&data_path);
    let rt = open(&data_path);
    rt.execute_query("INSERT INTO catchup_gap_items (id, name) VALUES (1, 'alpha')")
        .unwrap();
    let manifest = rt.create_primary_replica_basebackup(64).unwrap().unwrap();
    let (avail, replica_lsn) = (
        manifest.checkpoint_lsn,
        manifest.checkpoint_lsn.saturating_sub(1),
    );
    assert_eq!(
        rt.primary_replica_catchup_mode(avail, replica_lsn)
            .unwrap()
            .unwrap(),
        reddb_file::ReplicaCatchupMode::BaseBackupThenWal
    );
    let plan = rt.primary_replica_file_plan().unwrap();
    let backup = reddb_file::BaseBackupPlan::new(
        manifest.timeline,
        manifest.start_lsn,
        manifest.checkpoint_lsn,
    );
    fs::remove_file(plan.basebackup_path(&backup)).unwrap();
    assert_eq!(
        rt.primary_replica_catchup_mode(avail, replica_lsn)
            .unwrap()
            .unwrap(),
        reddb_file::ReplicaCatchupMode::Reclone
    );
    primary_replica_file::cleanup(&data_path);
}
