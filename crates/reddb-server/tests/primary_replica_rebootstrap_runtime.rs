use std::fs;
use std::path::Path;

use reddb_server::replication::cdc::ChangeRecord;
use reddb_server::replication::logical::{ApplyMode, ApplyOutcome, LogicalChangeApplier};
use reddb_server::{RedDBOptions, RedDBRuntime, ReplicationConfig};

#[path = "support/primary_replica_file.rs"]
mod primary_replica_file;

fn seed_active(path: &Path, sql: &str) {
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("runtime");
    rt.execute_query(sql).expect(sql);
    rt.flush().expect("flush");
}

fn materialize_from_source(
    source_path: &Path,
    data_path: &Path,
    insert_sql: &str,
    write_marker: bool,
    post_sql: Option<&str>,
) -> (u64, Vec<(u64, Vec<u8>)>) {
    let src = RedDBRuntime::with_options(
        RedDBOptions::persistent(source_path).with_replication(ReplicationConfig::primary()),
    )
    .expect("source");
    src.execute_query(insert_sql).expect(insert_sql);
    let manifest = src.create_primary_replica_basebackup(64).unwrap().unwrap();
    let plan = src.primary_replica_file_plan().unwrap();
    let pending_path = reddb_file::layout::rebootstrap_pending_path(data_path);
    let checkpoint_lsn = src
        .materialize_primary_replica_basebackup_snapshot(
            &manifest,
            plan.basebackup_dir(),
            &pending_path,
        )
        .expect("materialize pending");
    if write_marker {
        reddb_file::write_rebootstrap_ready_marker(
            data_path,
            &reddb_file::ReplicaRebootstrapReadyMarker {
                pending_path,
                checkpoint_lsn,
                timeline: manifest.timeline,
            },
        )
        .expect("write ready marker");
    }
    let post = if let Some(sql) = post_sql {
        src.execute_query(sql).expect(sql);
        src.flush().unwrap();
        let records = reddb_server::replication::primary::LogicalWalSpool::open(source_path)
            .unwrap()
            .read_since(checkpoint_lsn, 10)
            .unwrap();
        assert!(!records.is_empty());
        records
    } else {
        Vec::new()
    };
    (checkpoint_lsn, post)
}

#[test]
fn runtime_promotes_ready_rebootstrap_pending_file_on_restart() {
    let data_path = primary_replica_file::temp_data_path("replica_rebootstrap_restart");
    let source_path = primary_replica_file::temp_data_path("replica_rebootstrap_source");
    primary_replica_file::cleanup(&data_path);
    primary_replica_file::cleanup(&source_path);

    seed_active(
        &data_path,
        "INSERT INTO old_items (id, name) VALUES (1, 'old')",
    );
    let (checkpoint_lsn, post_records) = materialize_from_source(
        &source_path,
        &data_path,
        "INSERT INTO new_items (id, name) VALUES (7, 'new')",
        true,
        Some("INSERT INTO new_items (id, name) VALUES (8, 'after')"),
    );

    let promoted = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    assert_eq!(
        promoted
            .execute_query("SELECT id, name FROM new_items WHERE id = 7")
            .unwrap()
            .result
            .len(),
        1
    );
    assert!(promoted
        .execute_query("SELECT id, name FROM old_items WHERE id = 1")
        .is_err());
    assert!(reddb_file::layout::rebootstrap_previous_path(&data_path).exists());
    assert!(!reddb_file::layout::rebootstrap_ready_marker_path(&data_path).exists());
    assert!(!reddb_file::layout::rebootstrap_pending_path(&data_path).exists());
    assert!(
        primary_replica_file::show_config_value(&promoted, "replication.last_applied_lsn")
            .contains(&checkpoint_lsn.to_string())
    );

    let applier = LogicalChangeApplier::new(checkpoint_lsn);
    let promoted_db = promoted.db();
    let before_replay = promoted.current_snapshot();
    let mut last_applied = checkpoint_lsn;
    for (lsn, data) in post_records {
        let record = ChangeRecord::decode(&data).unwrap();
        assert!(record.lsn > checkpoint_lsn);
        if matches!(
            applier
                .apply(promoted_db.as_ref(), &record, ApplyMode::Replica)
                .unwrap(),
            ApplyOutcome::Applied
        ) {
            last_applied = lsn;
        }
    }
    assert_eq!(applier.last_applied_lsn(), last_applied);
    assert_eq!(
        promoted
            .execute_query("SELECT id, name FROM new_items WHERE id = 8")
            .unwrap()
            .result
            .len(),
        1
    );
    let replayed = promoted_db
        .store()
        .get_collection("new_items")
        .unwrap()
        .query_all(|e| e.xmin > before_replay.xid);
    assert!(!replayed.is_empty());
    let after_replay = promoted.current_snapshot();
    for entity in replayed {
        assert!(!before_replay.sees(entity.xmin, entity.xmax));
        assert!(after_replay.sees(entity.xmin, entity.xmax));
        assert!(promoted.snapshot_manager().peek_next_xid() > entity.xmin);
    }
    let _ = fs::remove_file(reddb_file::layout::rebootstrap_previous_path(&data_path));
    primary_replica_file::cleanup(&data_path);
    primary_replica_file::cleanup(&source_path);
}

#[test]
fn runtime_consumes_leftover_rebootstrap_marker_after_completed_rename_crash() {
    let data_path = primary_replica_file::temp_data_path("replica_rebootstrap_marker_after_rename");
    let source_path =
        primary_replica_file::temp_data_path("replica_rebootstrap_marker_after_rename_source");
    primary_replica_file::cleanup(&data_path);
    primary_replica_file::cleanup(&source_path);

    seed_active(
        &data_path,
        "INSERT INTO old_items (id, name) VALUES (1, 'old')",
    );
    let (checkpoint_lsn, _) = materialize_from_source(
        &source_path,
        &data_path,
        "INSERT INTO promoted_items (id, name) VALUES (7, 'promoted')",
        true,
        None,
    );
    let pending_path = reddb_file::layout::rebootstrap_pending_path(&data_path);
    let previous_path = reddb_file::layout::rebootstrap_previous_path(&data_path);
    let _ = fs::remove_file(&previous_path);
    fs::rename(&data_path, &previous_path).unwrap();
    fs::rename(&pending_path, &data_path).unwrap();
    assert!(reddb_file::layout::rebootstrap_ready_marker_path(&data_path).exists());

    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    assert_eq!(
        reopened
            .execute_query("SELECT id, name FROM promoted_items WHERE id = 7")
            .unwrap()
            .result
            .len(),
        1
    );
    assert!(
        primary_replica_file::show_config_value(&reopened, "replication.last_applied_lsn")
            .contains(&checkpoint_lsn.to_string())
    );
    assert!(!reddb_file::layout::rebootstrap_ready_marker_path(&data_path).exists());
    assert!(previous_path.exists());
    let _ = fs::remove_file(previous_path);
    primary_replica_file::cleanup(&data_path);
    primary_replica_file::cleanup(&source_path);
}

#[test]
fn runtime_fails_closed_on_ready_rebootstrap_marker_with_missing_pending_file() {
    let data_path = primary_replica_file::temp_data_path("replica_rebootstrap_missing_pending");
    primary_replica_file::cleanup(&data_path);
    seed_active(
        &data_path,
        "INSERT INTO stable_items (id, name) VALUES (1, 'stable')",
    );

    let pending_path = reddb_file::layout::rebootstrap_pending_path(&data_path);
    let _ = fs::remove_file(&pending_path);
    reddb_file::write_rebootstrap_ready_marker(
        &data_path,
        &reddb_file::ReplicaRebootstrapReadyMarker {
            pending_path,
            checkpoint_lsn: 123_456,
            timeline: reddb_file::TimelineId::initial(),
        },
    )
    .unwrap();
    let msg = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path))
        .err()
        .unwrap()
        .to_string();
    assert!(msg.contains("pending database is missing"), "{msg}");
    assert!(
        data_path.exists()
            && reddb_file::layout::rebootstrap_ready_marker_path(&data_path).exists()
    );
    assert!(!reddb_file::layout::rebootstrap_previous_path(&data_path).exists());

    let _ = fs::remove_file(reddb_file::layout::rebootstrap_ready_marker_path(
        &data_path,
    ));
    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    assert_eq!(
        reopened
            .execute_query("SELECT id, name FROM stable_items WHERE id = 1")
            .unwrap()
            .result
            .len(),
        1
    );
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_ignores_incomplete_rebootstrap_staging_without_ready_marker() {
    let data_path = primary_replica_file::temp_data_path("replica_rebootstrap_incomplete_staging");
    primary_replica_file::cleanup(&data_path);
    seed_active(
        &data_path,
        "INSERT INTO stable_items (id, name) VALUES (1, 'stable')",
    );

    let staging_root = reddb_file::layout::rebootstrap_staging_root(&data_path);
    fs::create_dir_all(&staging_root).unwrap();
    fs::write(staging_root.join("partial.chunk"), b"incomplete").unwrap();

    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    assert_eq!(
        reopened
            .execute_query("SELECT id, name FROM stable_items WHERE id = 1")
            .unwrap()
            .result
            .len(),
        1
    );
    assert!(!reddb_file::layout::rebootstrap_previous_path(&data_path).exists());
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_fails_closed_on_corrupt_ready_rebootstrap_pending_file() {
    let data_path = primary_replica_file::temp_data_path("replica_rebootstrap_corrupt_pending");
    primary_replica_file::cleanup(&data_path);
    seed_active(
        &data_path,
        "INSERT INTO stable_items (id, name) VALUES (1, 'stable')",
    );

    let pending_path = reddb_file::layout::rebootstrap_pending_path(&data_path);
    fs::write(&pending_path, b"not an embedded rdb").unwrap();
    reddb_file::write_rebootstrap_ready_marker(
        &data_path,
        &reddb_file::ReplicaRebootstrapReadyMarker {
            pending_path: pending_path.clone(),
            checkpoint_lsn: 9,
            timeline: reddb_file::TimelineId::initial(),
        },
    )
    .unwrap();
    let msg = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path))
        .err()
        .unwrap()
        .to_string();
    assert!(msg.contains("pending replica rebootstrap"), "{msg}");
    assert!(
        data_path.exists() && !reddb_file::layout::rebootstrap_previous_path(&data_path).exists()
    );

    let _ = fs::remove_file(reddb_file::layout::rebootstrap_ready_marker_path(
        &data_path,
    ));
    let _ = fs::remove_file(&pending_path);
    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    assert_eq!(
        reopened
            .execute_query("SELECT id, name FROM stable_items WHERE id = 1")
            .unwrap()
            .result
            .len(),
        1
    );
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_fails_closed_on_corrupt_ready_rebootstrap_marker() {
    let data_path = primary_replica_file::temp_data_path("replica_rebootstrap_corrupt_marker");
    let source_path =
        primary_replica_file::temp_data_path("replica_rebootstrap_corrupt_marker_source");
    primary_replica_file::cleanup(&data_path);
    primary_replica_file::cleanup(&source_path);
    seed_active(
        &data_path,
        "INSERT INTO stable_items (id, name) VALUES (1, 'stable')",
    );
    materialize_from_source(
        &source_path,
        &data_path,
        "INSERT INTO fresh_items (id, name) VALUES (7, 'fresh')",
        false,
        None,
    );
    let pending_path = reddb_file::layout::rebootstrap_pending_path(&data_path);
    fs::write(
        reddb_file::layout::rebootstrap_ready_marker_path(&data_path),
        b"not json",
    )
    .unwrap();

    let msg = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path))
        .err()
        .unwrap()
        .to_string();
    assert!(msg.contains("pending replica rebootstrap marker"), "{msg}");
    assert!(
        data_path.exists()
            && pending_path.exists()
            && !reddb_file::layout::rebootstrap_previous_path(&data_path).exists()
    );

    let _ = fs::remove_file(reddb_file::layout::rebootstrap_ready_marker_path(
        &data_path,
    ));
    let _ = fs::remove_file(&pending_path);
    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    assert_eq!(
        reopened
            .execute_query("SELECT id, name FROM stable_items WHERE id = 1")
            .unwrap()
            .result
            .len(),
        1
    );
    primary_replica_file::cleanup(&data_path);
    primary_replica_file::cleanup(&source_path);
}
