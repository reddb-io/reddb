#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::storage::engine::pager_warmup::warmup_manifest_path;
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use runtime_ext::RuntimeTestExt;
use std::path::Path;

fn options(path: &Path, preset: StorageDeployPreset) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(preset.selection())
        .expect("")
}

fn values(runtime: &RedDBRuntime) -> Vec<String> {
    runtime
        .exec("SELECT value FROM items ORDER BY id")
        .result
        .records
        .iter()
        .map(|row| match row.get("value").expect("") {
            reddb_types::Value::Text(text) => text.to_string(),
            value => panic!("{value:?}"),
        })
        .collect()
}

fn seed(runtime: &RedDBRuntime) {
    runtime.exec("CREATE TABLE items (id INT PRIMARY KEY, value TEXT)");
    runtime.exec("INSERT INTO items (id,value) VALUES (1,'original')");
}

fn no_metadata_sidecars(root: &Path) {
    for entry in std::fs::read_dir(root).expect("") {
        let path = entry.expect("").path();
        if path.is_dir() {
            no_metadata_sidecars(&path);
            continue;
        }
        let name = path.file_name().expect("").to_string_lossy();
        assert!(
            name.ends_with(".rdb")
                || name.ends_with(".wal")
                || name.ends_with("-wal")
                || name.ends_with("-uwal")
                || name.ends_with(".audit.log")
                || name.ends_with(".writer.lock")
                || name.ends_with(".rdb.warmup")
        );
    }
}

#[test]
fn independent_fork_preserves_rows_contracts_and_isolation_after_cold_boot() {
    for preset in [
        StorageDeployPreset::Embedded,
        StorageDeployPreset::Serverless,
        StorageDeployPreset::PrimaryReplicaProductionHa,
    ] {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("data.rdb");
        let parent = RedDBRuntime::with_options(options(&path, preset)).expect("");
        seed(&parent);
        let fork = parent.fork_store("experiment").expect("");
        assert_eq!(fork.shared_by_reference, 0);
        assert_eq!(fork.collections_total, fork.hydrated);
        let fork_path = parent.fork_store_path("experiment").expect("").expect("");
        parent.exec("UPDATE items SET value='parent' WHERE id=1");
        let child = RedDBRuntime::with_options(options(&fork_path, preset)).expect("");
        assert_eq!(values(&child), ["original"]);
        assert!(child
            .execute_query("INSERT INTO items (id,value) VALUES (1,'duplicate')")
            .is_err());
        child.exec("UPDATE items SET value='fork' WHERE id=1");
        assert_eq!(values(&parent), ["parent"]);
        child.checkpoint().expect("");
        parent.checkpoint().expect("");
        drop(child);
        drop(parent);
        for _ in 0..3 {
            let parent = RedDBRuntime::with_options(options(&path, preset)).expect("");
            let child = RedDBRuntime::with_options(options(&fork_path, preset)).expect("");
            assert_eq!(values(&parent), ["parent"]);
            assert_eq!(values(&child), ["fork"]);
            assert_eq!(parent.list_store_forks().expect("").len(), 1);
            assert!(child.list_store_forks().expect("").is_empty());
            no_metadata_sidecars(directory.path());
        }
    }
}

#[test]
fn fork_drop_detach_and_promotion_preserve_the_right_database() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let preset = StorageDeployPreset::Serverless;
    let parent = RedDBRuntime::with_options(options(&path, preset)).expect("");
    seed(&parent);
    parent.exec("FORK STORE AS discard");
    let discarded = parent.fork_store_path("discard").expect("").expect("");
    drop(RedDBRuntime::with_options(options(&discarded, preset)).expect(""));
    assert!(warmup_manifest_path(&discarded).exists());
    parent.exec("DROP FORK discard");
    assert!(!discarded.exists());
    assert!(!warmup_manifest_path(&discarded).exists());
    parent.exec("DROP FORK IF EXISTS discard");
    parent.fork_store("keep").expect("");
    let detached = parent.fork_store_path("keep").expect("").expect("");
    assert!(parent.detach_fork_store("keep").expect(""));
    assert!(!parent.drop_fork_store("keep").expect(""));
    parent.fork_store("replacement").expect("");
    let promoted = parent.fork_store_path("replacement").expect("").expect("");
    {
        let child = RedDBRuntime::with_options(options(&promoted, preset)).expect("");
        child.exec("UPDATE items SET value='replacement' WHERE id=1");
        child.checkpoint().expect("");
    }
    parent.exec("PROMOTE FORK replacement");
    assert!(parent.list_store_forks().expect("").is_empty());
    assert_eq!(
        parent.promote_fork_store("replacement").expect(""),
        promoted
    );
    drop(parent);
    for (path, expected) in [
        (&path, "original"),
        (&detached, "original"),
        (&promoted, "replacement"),
    ] {
        let runtime = RedDBRuntime::with_options(options(path, preset)).expect("");
        assert_eq!(values(&runtime), [expected]);
    }
    no_metadata_sidecars(directory.path());
}

#[test]
fn forks_reject_read_only_transactions_and_busy_destinations() {
    assert!(RedDBRuntime::in_memory()
        .expect("")
        .fork_store("ephemeral")
        .is_err());
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let preset = StorageDeployPreset::Serverless;
    let runtime = RedDBRuntime::with_options(options(&path, preset)).expect("");
    seed(&runtime);
    runtime.exec("BEGIN");
    assert!(runtime.fork_store("transaction").is_err());
    runtime.exec("ROLLBACK");
    runtime.fork_store("busy").expect("");
    let child_path = runtime.fork_store_path("busy").expect("").expect("");
    let child = RedDBRuntime::with_options(options(&child_path, preset)).expect("");
    assert!(
        RedDBRuntime::with_options(options(&child_path, StorageDeployPreset::Embedded)).is_err()
    );
    assert!(runtime.promote_fork_store("busy").is_err());
    assert!(runtime.drop_fork_store("busy").is_err());
    assert_eq!(values(&child), ["original"]);
    drop(child);
    assert!(runtime.drop_fork_store("busy").expect(""));
    runtime.checkpoint().expect("");
    drop(runtime);
    let readonly =
        RedDBRuntime::with_options(options(&path, preset).with_read_only(true)).expect("");
    assert!(readonly.fork_store("denied").is_err());
    assert!(readonly.detach_fork_store("denied").is_err());
    assert!(readonly.drop_fork_store("denied").is_err());
    no_metadata_sidecars(directory.path());
}

#[test]
fn bounded_fork_excludes_another_connections_uncommitted_versions() {
    use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let open = |path: &Path| {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("")
    };
    let parent = open(&path);
    seed(&parent);
    parent.checkpoint().expect("");
    set_current_connection_id(42);
    parent.exec("BEGIN");
    parent.exec("UPDATE items SET value='pending' WHERE id=1");
    clear_current_connection_id();
    parent.fork_store("committed").expect("");
    let child_path = parent.fork_store_path("committed").expect("").expect("");
    set_current_connection_id(42);
    parent.exec("COMMIT");
    clear_current_connection_id();
    assert_eq!(values(&parent), ["pending"]);
    parent.checkpoint().expect("");
    drop(parent);
    for _ in 0..3 {
        let child = open(&child_path);
        assert!(child
            .db()
            .store()
            .get_collection("items")
            .expect("")
            .has_backing());
        assert_eq!(values(&child), ["original"]);
        child.checkpoint().expect("");
    }
    no_metadata_sidecars(directory.path());
}

#[test]
fn drop_refuses_a_replaced_fork_file() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let foreign_path = directory.path().join("foreign.rdb");
    let preset = StorageDeployPreset::Serverless;
    let parent = RedDBRuntime::with_options(options(&path, preset)).expect("");
    seed(&parent);
    parent.fork_store("owned").expect("");
    let child_path = parent.fork_store_path("owned").expect("").expect("");
    {
        let foreign = RedDBRuntime::with_options(options(&foreign_path, preset)).expect("");
        seed(&foreign);
        foreign.checkpoint().expect("");
    }
    std::fs::copy(&foreign_path, &child_path).expect("");
    let before = std::fs::read(&child_path).expect("");
    assert!(parent.drop_fork_store("owned").is_err());
    assert_eq!(std::fs::read(&child_path).expect(""), before);
}

#[test]
fn replacement_primary_does_not_inherit_the_parents_replication_slots() {
    use reddb_server::replication::ReplicationConfig;
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let preset = StorageDeployPreset::Serverless;
    let parent = RedDBRuntime::with_options(
        options(&path, preset).with_replication(ReplicationConfig::primary()),
    )
    .expect("");
    seed(&parent);
    parent
        .ack_primary_replica_lsn_and_prune("parent-replica", 10, 8, 0, 0)
        .expect("");
    parent.fork_store("replacement").expect("");
    let child_path = parent.promote_fork_store("replacement").expect("");
    let replacement = RedDBRuntime::with_options(
        options(&child_path, preset).with_replication(ReplicationConfig::primary()),
    )
    .expect("");
    assert!(replacement
        .primary_replica_slot_catalog()
        .expect("")
        .expect("")
        .slots
        .is_empty());
    assert_eq!(
        parent
            .primary_replica_slot_catalog()
            .expect("")
            .expect("")
            .slots
            .len(),
        1
    );
    assert_eq!(values(&replacement), ["original"]);
}
