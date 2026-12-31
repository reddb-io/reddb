use reddb_server::api::DurabilityMode;
use reddb_server::replication::{primary::PrimaryReplication, ReplicationConfig};
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use std::path::Path;

fn options(path: &Path, mode: &str) -> RedDBOptions {
    let durability = match mode {
        "strict" => DurabilityMode::Strict,
        "grouped" => DurabilityMode::WalDurableGrouped,
        "async" => DurabilityMode::Async,
        _ => panic!(),
    };
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("")
        .with_memory_budget(64 * 1024 * 1024)
        .with_durability_mode(durability)
        .with_replication(ReplicationConfig::primary())
}

fn assert_no_control_sidecars(runtime: &RedDBRuntime, path: &Path) {
    assert!(!PrimaryReplication::slot_path_for(path).exists());
    assert!(!PrimaryReplication::slot_catalog_path_for(path).exists());
    assert!(!runtime
        .primary_replica_timeline_history_path()
        .expect("")
        .exists());
    assert!(!runtime
        .replica_relay_manifest_path("replica-a")
        .expect("")
        .exists());
    assert!(!reddb_file::physical_metadata_binary_path(path).exists());
}

#[test]
fn control_records_survive_process_exit_and_repeated_cold_boot_in_every_durability_mode() {
    const CHILD: &str = "REDDB_INTERNAL_REPLICATION_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let mode = std::env::var("REDDB_INTERNAL_REPLICATION_MODE").expect("");
        let runtime = RedDBRuntime::with_options(options(Path::new(&path), &mode)).expect("");
        runtime
            .ack_primary_replica_lsn_and_prune("replica-a", 42, 40, 0, 0)
            .expect("");
        runtime
            .ack_primary_replica_lsn_and_prune("replica-promoted", 42, 40, 0, 0)
            .expect("");
        runtime
            .record_failover_timeline_promotion("replica-promoted", 40)
            .expect("");
        runtime
            .record_replica_relay_batch("replica-a", &[(1, b"record".to_vec())], 1)
            .expect("");
        assert_no_control_sidecars(&runtime, Path::new(&path));
        std::process::exit(0);
    }
    for mode in ["strict", "grouped", "async"] {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("data.rdb");
        let status = std::process::Command::new(std::env::current_exe().expect(""))
            .args(["--exact", "replication_metadata_internal::control_records_survive_process_exit_and_repeated_cold_boot_in_every_durability_mode", "--nocapture"])
            .env(CHILD, &path)
            .env("REDDB_INTERNAL_REPLICATION_MODE", mode)
            .status().expect("");
        assert!(status.success());
        for _ in 0..3 {
            let runtime = RedDBRuntime::with_options(options(&path, mode)).expect("");
            let catalog = runtime.primary_replica_slot_catalog().expect("").expect("");
            assert!(!catalog
                .slots
                .iter()
                .any(|slot| slot.replica_id == "replica-promoted"));
            let slot = catalog
                .slots
                .iter()
                .find(|slot| slot.replica_id == "replica-a")
                .expect("");
            assert_eq!(slot.restart_lsn, 40);
            assert_eq!(slot.confirmed_flush_lsn, 40);
            let history = runtime
                .primary_replica_timeline_history()
                .expect("")
                .expect("");
            assert_eq!(history.current(), Some(reddb_file::TimelineId(2)));
            assert_eq!(history.ancestor_lsn(reddb_file::TimelineId(2)), Some(40));
            let relay = runtime
                .replica_relay_manifest("replica-a")
                .expect("")
                .expect("");
            assert_eq!(relay.flushed_lsn, 1);
            assert_eq!(relay.applied_lsn, 1);
            runtime.checkpoint().expect("");
            assert_no_control_sidecars(&runtime, &path);
        }
    }
}

#[test]
fn strict_slot_advance_survives_a_kill_before_the_next_checkpoint() {
    const CHILD: &str = "REDDB_STRICT_SLOT_KILL_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let path = Path::new(&path);
        let runtime = RedDBRuntime::with_options(options(path, "strict")).unwrap();
        assert!(runtime.db().store().wal_lane_count() > 0);
        runtime
            .ack_primary_replica_lsn_and_prune("replica-a", 10, 8, 0, 0)
            .unwrap();
        runtime.checkpoint().unwrap();
        runtime
            .ack_primary_replica_lsn_and_prune("replica-a", 100, 80, 0, 0)
            .unwrap();
        std::fs::write(path.with_extension("ready"), b"ack").unwrap();
        std::thread::sleep(std::time::Duration::from_secs(60));
        panic!("parent did not kill the writer");
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("slots.rdb");
    let ready = path.with_extension("ready");
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "replication_metadata_internal::strict_slot_advance_survives_a_kill_before_the_next_checkpoint",
            "--nocapture",
        ])
        .env(CHILD, &path)
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !ready.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "writer exited before ACK"
        );
        if std::time::Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("slot advance timed out");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    let runtime = RedDBRuntime::with_options(options(&path, "strict")).unwrap();
    let catalog = runtime.primary_replica_slot_catalog().unwrap().unwrap();
    assert_eq!(catalog.slots.len(), 1);
    let slot = &catalog.slots[0];
    assert_eq!(slot.replica_id, "replica-a");
    assert_eq!(slot.restart_lsn, 80);
    assert_eq!(slot.confirmed_write_lsn, 100);
    assert_eq!(slot.confirmed_flush_lsn, 80);
}

#[test]
fn legacy_slot_catalog_is_imported_before_retiring_its_files() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    {
        let legacy = PrimaryReplication::new(Some(&path));
        legacy.register_replica("replica-a".into());
        legacy.ack_replica_lsn("replica-a", 30, 20);
    }
    assert!(PrimaryReplication::slot_path_for(&path).exists());
    assert!(PrimaryReplication::slot_catalog_path_for(&path).exists());
    for _ in 0..2 {
        let runtime = RedDBRuntime::with_options(options(&path, "async")).expect("");
        let catalog = runtime.primary_replica_slot_catalog().expect("").expect("");
        assert_eq!(catalog.slots[0].restart_lsn, 20);
        assert_eq!(catalog.slots[0].confirmed_write_lsn, 30);
        assert_no_control_sidecars(&runtime, &path);
        runtime.checkpoint().expect("");
    }
}
