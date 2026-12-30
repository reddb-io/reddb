#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use runtime_ext::RuntimeTestExt;
use std::fs;

use reddb_server::replication::cdc::ChangeRecord;
use reddb_server::replication::logical::{ApplyMode, LogicalChangeApplier};
use reddb_server::{RedDBOptions, RedDBRuntime, ReplicationConfig};

#[path = "support/primary_replica_file.rs"]
mod primary_replica_file;

#[test]
fn runtime_promotes_ready_rebootstrap_pending_file_on_restart() {
    let data_path = primary_replica_file::temp_data_path("replica_rebootstrap_restart");
    let source_path = primary_replica_file::temp_data_path("replica_rebootstrap_source");
    primary_replica_file::cleanup(&data_path);
    primary_replica_file::cleanup(&source_path);

    {
        let old_runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
        old_runtime.exec("INSERT INTO old_items (id, name) VALUES (1, 'old')");
        old_runtime.flush().expect("");
    }

    let (checkpoint_lsn, post_checkpoint_records) = {
        let source_runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&source_path).with_replication(ReplicationConfig::primary()),
        )
        .expect("");
        source_runtime.exec("INSERT INTO new_items (id, name) VALUES (7, 'new')");
        let manifest = source_runtime
            .create_primary_replica_basebackup(64)
            .expect("")
            .expect("");
        let plan = source_runtime.primary_replica_file_plan().expect("");
        let pending_path = reddb_file::layout::rebootstrap_pending_path(&data_path);
        let checkpoint_lsn = source_runtime
            .materialize_primary_replica_basebackup_snapshot(
                &manifest,
                plan.basebackup_dir(),
                &pending_path,
            )
            .expect("");
        reddb_file::write_rebootstrap_ready_marker(
            &data_path,
            &reddb_file::ReplicaRebootstrapReadyMarker {
                pending_path,
                checkpoint_lsn,
                timeline: manifest.timeline,
            },
        )
        .expect("");
        source_runtime.exec("INSERT INTO new_items (id, name) VALUES (8, 'after')");
        source_runtime.flush().expect("");
        let post_checkpoint_records =
            reddb_server::replication::primary::LogicalWalSpool::open(&source_path)
                .expect("")
                .read_since(checkpoint_lsn, 10)
                .expect("");
        assert!(!post_checkpoint_records.is_empty());
        (checkpoint_lsn, post_checkpoint_records)
    };

    let promoted = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    let result = promoted.exec("SELECT id, name FROM new_items WHERE id = 7");
    assert_eq!(result.result.len(), 1);
    assert!(promoted
        .execute_query("SELECT id, name FROM old_items WHERE id = 1")
        .is_err());
    assert!(reddb_file::layout::rebootstrap_previous_path(&data_path).exists());
    assert!(!reddb_file::layout::rebootstrap_ready_marker_path(&data_path).exists());
    assert!(!reddb_file::layout::rebootstrap_pending_path(&data_path).exists());
    let config = promoted.exec("SHOW CONFIG replication.last_applied_lsn");
    let config_value = config
        .result
        .records
        .first()
        .and_then(|record| record.get("value"))
        .map(|value| format!("{value:?}"))
        .expect("");
    assert!(config_value.contains(&checkpoint_lsn.to_string()));
    let applier = LogicalChangeApplier::new(checkpoint_lsn);
    let promoted_db = promoted.db();
    let before_replay = promoted.current_snapshot();
    let mut last_applied = checkpoint_lsn;
    for (lsn, data) in post_checkpoint_records {
        let record = ChangeRecord::decode(&data).expect("");
        assert!(record.lsn > checkpoint_lsn);
        let outcome = applier
            .apply(promoted_db.as_ref(), &record, ApplyMode::Replica)
            .expect("");
        if matches!(
            outcome,
            reddb_server::replication::logical::ApplyOutcome::Applied
        ) {
            last_applied = lsn;
        }
    }
    assert_eq!(applier.last_applied_lsn(), last_applied);
    let post_result = promoted.exec("SELECT id, name FROM new_items WHERE id = 8");
    assert_eq!(post_result.result.len(), 1);
    let replayed = promoted_db
        .store()
        .get_collection("new_items")
        .expect("")
        .query_all(|entity| entity.xmin > before_replay.xid);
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

    {
        let old_runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
        old_runtime.exec("INSERT INTO old_items (id, name) VALUES (1, 'old')");
        old_runtime.flush().expect("");
    }

    let pending_path = reddb_file::layout::rebootstrap_pending_path(&data_path);
    let checkpoint_lsn = {
        let source_runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&source_path).with_replication(ReplicationConfig::primary()),
        )
        .expect("");
        source_runtime.exec("INSERT INTO promoted_items (id, name) VALUES (7, 'promoted')");
        let manifest = source_runtime
            .create_primary_replica_basebackup(64)
            .expect("")
            .expect("");
        let plan = source_runtime.primary_replica_file_plan().expect("");
        let checkpoint_lsn = source_runtime
            .materialize_primary_replica_basebackup_snapshot(
                &manifest,
                plan.basebackup_dir(),
                &pending_path,
            )
            .expect("");
        reddb_file::write_rebootstrap_ready_marker(
            &data_path,
            &reddb_file::ReplicaRebootstrapReadyMarker {
                pending_path: pending_path.clone(),
                checkpoint_lsn,
                timeline: manifest.timeline,
            },
        )
        .expect("");
        checkpoint_lsn
    };

    let previous_path = reddb_file::layout::rebootstrap_previous_path(&data_path);
    let _ = fs::remove_file(&previous_path);
    fs::rename(&data_path, &previous_path).expect("");
    fs::rename(&pending_path, &data_path).expect("");
    assert!(reddb_file::layout::rebootstrap_ready_marker_path(&data_path).exists());

    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    let result = reopened.exec("SELECT id, name FROM promoted_items WHERE id = 7");
    assert_eq!(result.result.len(), 1);
    let config_value =
        primary_replica_file::show_config_value(&reopened, "replication.last_applied_lsn");
    assert!(config_value.contains(&checkpoint_lsn.to_string()));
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

    {
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&data_path).with_bounded_disk_residency(false),
        )
        .expect("");
        runtime.exec("INSERT INTO stable_items (id, name) VALUES (1, 'stable')");
        runtime.flush().expect("");
    }

    let pending_path = reddb_file::layout::rebootstrap_pending_path(&data_path);
    let _ = fs::remove_file(&pending_path);
    reddb_file::write_rebootstrap_ready_marker(
        &data_path,
        &reddb_file::ReplicaRebootstrapReadyMarker {
            pending_path: pending_path.clone(),
            checkpoint_lsn: 123_456,
            timeline: reddb_file::TimelineId::initial(),
        },
    )
    .expect("");

    let err = match RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_bounded_disk_residency(false),
    ) {
        Ok(_) => panic!(),
        Err(err) => err,
    };
    let message = err.to_string();
    assert!(message.contains("pending database is missing"));
    assert!(data_path.exists());
    assert!(reddb_file::layout::rebootstrap_ready_marker_path(&data_path).exists());
    assert!(!reddb_file::layout::rebootstrap_previous_path(&data_path).exists());

    let _ = fs::remove_file(reddb_file::layout::rebootstrap_ready_marker_path(
        &data_path,
    ));
    let reopened = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_bounded_disk_residency(false),
    )
    .expect("");
    let result = reopened.exec("SELECT id, name FROM stable_items WHERE id = 1");
    assert_eq!(result.result.len(), 1);

    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_ignores_incomplete_rebootstrap_staging_without_ready_marker() {
    let data_path = primary_replica_file::temp_data_path("replica_rebootstrap_incomplete_staging");
    primary_replica_file::cleanup(&data_path);

    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
        runtime.exec("INSERT INTO stable_items (id, name) VALUES (1, 'stable')");
        runtime.flush().expect("");
    }

    let staging_root = reddb_file::layout::rebootstrap_staging_root(&data_path);
    fs::create_dir_all(&staging_root).expect("");
    fs::write(staging_root.join("partial.chunk"), b"incomplete").expect("");

    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    let result = reopened.exec("SELECT id, name FROM stable_items WHERE id = 1");
    assert_eq!(result.result.len(), 1);
    assert!(!reddb_file::layout::rebootstrap_previous_path(&data_path).exists());

    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_fails_closed_on_corrupt_ready_rebootstrap_pending_file() {
    let data_path = primary_replica_file::temp_data_path("replica_rebootstrap_corrupt_pending");
    primary_replica_file::cleanup(&data_path);

    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
        runtime.exec("INSERT INTO stable_items (id, name) VALUES (1, 'stable')");
        runtime.flush().expect("");
    }

    let pending_path = reddb_file::layout::rebootstrap_pending_path(&data_path);
    fs::write(&pending_path, b"not an embedded rdb").expect("");
    reddb_file::write_rebootstrap_ready_marker(
        &data_path,
        &reddb_file::ReplicaRebootstrapReadyMarker {
            pending_path: pending_path.clone(),
            checkpoint_lsn: 9,
            timeline: reddb_file::TimelineId::initial(),
        },
    )
    .expect("");

    let err = match RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)) {
        Ok(_) => panic!(),
        Err(err) => err,
    };
    let message = err.to_string();
    assert!(message.contains("pending replica rebootstrap"));
    assert!(data_path.exists());
    assert!(!reddb_file::layout::rebootstrap_previous_path(&data_path).exists());

    let _ = fs::remove_file(reddb_file::layout::rebootstrap_ready_marker_path(
        &data_path,
    ));
    let _ = fs::remove_file(&pending_path);
    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    let result = reopened.exec("SELECT id, name FROM stable_items WHERE id = 1");
    assert_eq!(result.result.len(), 1);

    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_fails_closed_on_corrupt_ready_rebootstrap_marker() {
    let data_path = primary_replica_file::temp_data_path("replica_rebootstrap_corrupt_marker");
    let source_path =
        primary_replica_file::temp_data_path("replica_rebootstrap_corrupt_marker_source");
    primary_replica_file::cleanup(&data_path);
    primary_replica_file::cleanup(&source_path);

    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
        runtime.exec("INSERT INTO stable_items (id, name) VALUES (1, 'stable')");
        runtime.flush().expect("");
    }

    let pending_path = reddb_file::layout::rebootstrap_pending_path(&data_path);
    {
        let source_runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&source_path).with_replication(ReplicationConfig::primary()),
        )
        .expect("");
        source_runtime.exec("INSERT INTO fresh_items (id, name) VALUES (7, 'fresh')");
        let manifest = source_runtime
            .create_primary_replica_basebackup(64)
            .expect("")
            .expect("");
        let plan = source_runtime.primary_replica_file_plan().expect("");
        source_runtime
            .materialize_primary_replica_basebackup_snapshot(
                &manifest,
                plan.basebackup_dir(),
                &pending_path,
            )
            .expect("");
    }
    fs::write(
        reddb_file::layout::rebootstrap_ready_marker_path(&data_path),
        b"not json",
    )
    .expect("");

    let err = match RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)) {
        Ok(_) => panic!(),
        Err(err) => err,
    };
    let message = err.to_string();
    assert!(message.contains("pending replica rebootstrap marker"));
    assert!(data_path.exists());
    assert!(pending_path.exists());
    assert!(!reddb_file::layout::rebootstrap_previous_path(&data_path).exists());

    let _ = fs::remove_file(reddb_file::layout::rebootstrap_ready_marker_path(
        &data_path,
    ));
    let _ = fs::remove_file(&pending_path);
    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    let result = reopened.exec("SELECT id, name FROM stable_items WHERE id = 1");
    assert_eq!(result.result.len(), 1);

    primary_replica_file::cleanup(&data_path);
    primary_replica_file::cleanup(&source_path);
}

#[test]
fn a_start_after_a_failed_switch_uses_the_previous_database() {
    let paged_with_four_logs = |path: &std::path::Path| {
        let mut options = RedDBOptions::persistent(path)
            .with_storage_profile(
                reddb_server::storage::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("");
        options.wal_lanes = Some(4);
        options
    };
    let single_file =
        |path: &std::path::Path| RedDBOptions::persistent(path).with_bounded_disk_residency(false);
    let kinds: [(&str, &dyn Fn(&std::path::Path) -> RedDBOptions); 2] =
        [("paged", &paged_with_four_logs), ("single", &single_file)];
    for (name, options) in kinds {
        let folder = tempfile::tempdir().expect("");
        let data_path = folder.path().join("data.rdb");
        {
            let old = RedDBRuntime::with_options(options(&data_path)).expect("");
            old.exec("CREATE TABLE items (id INT PRIMARY KEY)");
            for id in 1..=40 {
                old.exec(&format!("INSERT INTO items (id) VALUES ({id})"));
            }
        }
        let pending_path = reddb_file::layout::rebootstrap_pending_path(&data_path);
        reddb_file::EmbeddedRdbArtifact::create_with_snapshot(&pending_path, b"RDST broken")
            .expect("");
        reddb_file::write_rebootstrap_ready_marker(
            &data_path,
            &reddb_file::ReplicaRebootstrapReadyMarker {
                pending_path,
                checkpoint_lsn: 25,
                timeline: reddb_file::TimelineId(2),
            },
        )
        .expect("");
        reddb_file::promote_rebootstrap_pending_database(&data_path).expect("");
        assert!(RedDBRuntime::with_options(options(&data_path)).is_err());
        reddb_file::undo_rebootstrap_promotion(&data_path).expect("");

        let started = RedDBRuntime::with_options(options(&data_path))
            .unwrap_or_else(|error| panic!("{name} {error}"));
        let rows = started
            .execute_query("SELECT id FROM items")
            .unwrap_or_else(|error| panic!("{name} {error}"));
        assert_eq!(rows.result.records.len(), 40);
    }
}
