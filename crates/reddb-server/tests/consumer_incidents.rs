//! Reproductions from Hunter and Red Router. Only disposable stores are opened.
use reddb_server::replication::cdc::{change_record_from_entity, ChangeOperation};
use reddb_server::replication::logical::{ApplyMode, LogicalChangeApplier};
use reddb_server::storage::{EntityId, UnifiedEntity, UnifiedStore};
use reddb_server::{RedDBOptions, RedDBRuntime, RuntimeQueryResult};
use reddb_types::Value;
use std::path::Path;

fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("open runtime")
}

fn open_ro(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path).with_read_only(true))
        .expect("ro open")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql).expect(sql)
}

fn row_count(rt: &RedDBRuntime, sql: &str) -> usize {
    exec(rt, sql).result.records.len()
}

fn change_rec(
    lsn: u64,
    op: ChangeOperation,
    table: &str,
    entity: &UnifiedEntity,
) -> reddb_server::replication::cdc::ChangeRecord {
    change_record_from_entity(lsn, 1, op, table, "table", entity, 12, None)
}

fn to_legacy_snapshot(path: &Path) {
    let artifact = reddb_server::storage::EmbeddedRdbArtifact::open(path).unwrap();
    let snapshot = reddb_server::storage::EmbeddedRdbArtifact::read_snapshot(&artifact)
        .unwrap()
        .unwrap();
    std::fs::write(path, snapshot).unwrap();
}

#[test]
fn historical_empty_system_aliases_survive_runtime_cold_boot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("historical.rdb");
    let mut bytes = reddb_file::encode_native_store_header(12);
    reddb_file::encode_native_dump_count(&mut bytes, 3);
    for name in ["red_queue_meta", "red.queue.meta"] {
        reddb_file::encode_native_dump_collection_header(&mut bytes, name, 0);
    }
    reddb_file::encode_native_dump_collection_header(&mut bytes, "fixture_owner", 1);
    let row = UnifiedEntity::table_row(
        EntityId::new(41),
        "fixture_owner",
        1,
        vec![Value::Integer(7)],
    );
    reddb_file::encode_native_dump_entity_record(
        &mut bytes,
        &reddb_engine::storage::metadata_codec::serialize_entity_record(&row, None, 12),
    );
    reddb_file::encode_native_dump_count(&mut bytes, 0);
    reddb_file::encode_native_dump_entity_record(&mut bytes, &[]);
    reddb_file::append_native_store_crc32_footer(&mut bytes);
    std::fs::write(&path, &bytes).unwrap();
    for _ in 0..3 {
        let rt = open(&path);
        let store = rt.db().store();
        let rows = store
            .get_collection("fixture_owner")
            .unwrap()
            .query_all(|_| true);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, row.id);
        assert!(store
            .list_collections()
            .iter()
            .all(|n| n != "red_queue_meta"));
        assert!(store.get_collection("red.queue.meta").is_some());
        rt.flush().unwrap();
    }
}

#[test]
fn retired_red_config_collection_boots_untouched_and_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("retired.rdb");
    {
        let store = UnifiedStore::open(&path).unwrap();
        store
            .insert_auto(
                "red_config",
                UnifiedEntity::table_row(
                    EntityId::new(1),
                    "red_config",
                    1,
                    vec![Value::text("pre-rename")],
                ),
            )
            .unwrap();
        store.persist().unwrap();
    }
    for _ in 0..2 {
        let rt = open(&path);
        let store = rt.db().store();
        assert_eq!(store.retired_collections_present(), vec!["red_config"]);
        assert_eq!(store.get_collection("red_config").unwrap().count(), 1);
        assert!(store.get_collection("red.config").is_some());
        assert!(rt.execute_query("SELECT * FROM red_config").is_err());
        rt.flush().unwrap();
    }
}

#[test]
fn read_only_open_query_and_drop_preserve_database_bytes() {
    read_only_fixture(false);
}

#[test]
fn read_only_legacy_snapshot_is_not_promoted() {
    read_only_fixture(true);
}

fn read_only_fixture(legacy: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("readonly.rdb");
    {
        let rt = open(&path);
        exec(&rt, "CREATE TABLE owner (id INT PRIMARY KEY, payload TEXT)");
        exec(
            &rt,
            "INSERT INTO owner (id, payload) VALUES (1, 'preserved')",
        );
        rt.flush().unwrap();
    }
    if legacy {
        to_legacy_snapshot(&path);
    }
    let before = std::fs::read(&path).unwrap();
    {
        let rt = open_ro(&path);
        assert_eq!(row_count(&rt, "SELECT payload FROM owner WHERE id = 1"), 1);
        assert!(rt
            .execute_query("INSERT INTO owner (id, payload) VALUES (2, 'denied')")
            .is_err());
        let entity = rt
            .db()
            .store()
            .get_collection("owner")
            .unwrap()
            .query_all(|e| e.xmax == 0)
            .pop()
            .unwrap();
        let applier = LogicalChangeApplier::new(0);
        assert!(applier
            .apply(
                &rt.db(),
                &change_rec(1, ChangeOperation::Delete, "owner", &entity),
                ApplyMode::Replica
            )
            .is_err());
        assert_eq!(applier.last_applied_lsn(), 0);
        assert_eq!(row_count(&rt, "SELECT id FROM owner"), 1);
        rt.flush().unwrap();
        rt.db().flush_local_only().unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[test]
fn replica_replay_updates_populated_secondary_index_before_advancing_lsn() {
    let (primary, replica) = (
        RedDBRuntime::in_memory().unwrap(),
        RedDBRuntime::in_memory().unwrap(),
    );
    for rt in [&primary, &replica] {
        exec(rt, "CREATE TABLE replicated (id INT, status TEXT)");
    }
    exec(
        &primary,
        "INSERT INTO replicated (id, status) VALUES (1, 'ready'), (2, 'ready')",
    );
    let mut entities = primary
        .db()
        .store()
        .get_collection("replicated")
        .unwrap()
        .query_all(|_| true);
    entities.sort_by_key(|e| e.id.raw());
    assert_eq!(entities.len(), 2);

    let applier = LogicalChangeApplier::new(0);
    applier
        .apply(
            &replica.db(),
            &change_rec(1, ChangeOperation::Insert, "replicated", &entities[0]),
            ApplyMode::Replica,
        )
        .unwrap();
    exec(
        &replica,
        "CREATE INDEX replica_status ON replicated (status) USING HASH",
    );
    let index = replica
        .index_store_ref()
        .find_index_for_column("replicated", "status")
        .unwrap();
    assert_eq!(replica.index_store_ref().entries_indexed(&index), Some(1));
    applier
        .apply(
            &replica.db(),
            &change_rec(2, ChangeOperation::Insert, "replicated", &entities[1]),
            ApplyMode::Replica,
        )
        .unwrap();
    assert_eq!(applier.last_applied_lsn(), 2);
    assert_eq!(row_count(&replica, "SELECT id FROM replicated"), 2);
    assert_eq!(
        (
            replica.index_store_ref().entries_indexed(&index),
            row_count(&replica, "SELECT id FROM replicated WHERE status = 'ready'")
        ),
        (Some(2), 2)
    );
}

#[cfg(target_os = "windows")]
#[test]
fn windows_memory_probe_detects_host_ram() {
    use reddb_server::storage::{memory_budget, DeployProfile};
    assert!(memory_budget::host_inputs(DeployProfile::Embedded, None).physical_ram_bytes > 0);
}

#[cfg(target_os = "windows")]
#[test]
fn cold_boot_fits_one_mib_windows_stack() {
    const CHILD_PATH: &str = "REDDB_CONSUMER_STACK_CHILD_PATH";
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        std::thread::Builder::new()
            .stack_size(1024 * 1024)
            .spawn(move || {
                let rt = open(Path::new(&path));
                assert_eq!(row_count(&rt, "SELECT id FROM stack_fixture"), 1);
            })
            .unwrap()
            .join()
            .unwrap();
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stack.rdb");
    {
        let rt = open(&path);
        exec(&rt, "CREATE TABLE stack_fixture (id INT)");
        exec(&rt, "INSERT INTO stack_fixture (id) VALUES (1)");
        rt.flush().unwrap();
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "cold_boot_fits_one_mib_windows_stack",
            "--nocapture",
        ])
        .env(CHILD_PATH, &path)
        .status()
        .unwrap();
    assert!(
        status.success(),
        "cold boot failed on 1 MiB Windows stack: {status}"
    );
}

#[test]
fn read_only_missing_path_creates_no_artifacts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing/database.rdb");
    assert!(
        RedDBRuntime::with_options(RedDBOptions::persistent(&path).with_read_only(true)).is_err()
    );
    assert!(!path.parent().unwrap().exists());
}

#[test]
fn replica_update_and_delete_survive_wal_only_recovery_with_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica.rdb");
    let (primary, replica) = (RedDBRuntime::in_memory().unwrap(), open(&path));
    for rt in [&primary, &replica] {
        exec(rt, "CREATE TABLE replay_rows (id INT, status TEXT)");
    }
    exec(
        &primary,
        "INSERT INTO replay_rows (id, status) VALUES (1, 'old')",
    );
    let source_row = || {
        primary
            .db()
            .store()
            .get_collection("replay_rows")
            .unwrap()
            .query_all(|e| e.xmax == 0)
            .pop()
            .unwrap()
    };
    let applier = LogicalChangeApplier::new(0);
    applier
        .apply(
            &replica.db(),
            &change_rec(1, ChangeOperation::Insert, "replay_rows", &source_row()),
            ApplyMode::Replica,
        )
        .unwrap();
    exec(
        &replica,
        "CREATE INDEX replay_status ON replay_rows (status) USING HASH",
    );
    replica.flush().unwrap();

    exec(
        &primary,
        "UPDATE replay_rows SET status = 'new' WHERE id = 1",
    );
    applier
        .apply(
            &replica.db(),
            &change_rec(2, ChangeOperation::Update, "replay_rows", &source_row()),
            ApplyMode::Replica,
        )
        .unwrap();
    let verify = |rt: &RedDBRuntime, live: usize| {
        assert_eq!(
            row_count(rt, "SELECT id FROM replay_rows WHERE status = 'old'"),
            0
        );
        assert_eq!(
            row_count(rt, "SELECT id FROM replay_rows WHERE status = 'new'"),
            live
        );
        assert_eq!(row_count(rt, "SELECT id FROM replay_rows"), live);
    };
    verify(&replica, 1);
    let recovered_update = dir.path().join("update.rdb");
    std::fs::copy(&path, &recovered_update).unwrap();
    verify(&open(&recovered_update), 1);

    applier
        .apply(
            &replica.db(),
            &change_rec(3, ChangeOperation::Delete, "replay_rows", &source_row()),
            ApplyMode::Replica,
        )
        .unwrap();
    assert_eq!(applier.last_applied_lsn(), 3);
    verify(&replica, 0);
    let recovered_delete = dir.path().join("delete.rdb");
    std::fs::copy(&path, &recovered_delete).unwrap();
    for _ in 0..2 {
        verify(&open(&recovered_delete), 0);
    }
}

#[test]
fn read_only_native_pager_opens_without_recovery_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("paged.rdb");
    UnifiedStore::open(&path).unwrap().persist().unwrap();
    let before = std::fs::read(&path).unwrap();
    let reader = open_ro(&path);
    reader.flush().unwrap();
    drop(reader);
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[test]
fn promoted_legacy_snapshot_keeps_new_writes_in_wal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.rdb");
    {
        let rt = open(&path);
        exec(&rt, "CREATE TABLE promoted_rows (id INT)");
        exec(&rt, "INSERT INTO promoted_rows (id) VALUES (1)");
        rt.flush().unwrap();
    }
    to_legacy_snapshot(&path);
    let rt = open(&path);
    exec(&rt, "INSERT INTO promoted_rows (id) VALUES (2)");
    let crash_path = dir.path().join("crash.rdb");
    std::fs::copy(&path, &crash_path).unwrap();
    assert_eq!(
        row_count(&open(&crash_path), "SELECT id FROM promoted_rows"),
        2
    );
}

#[test]
fn rejected_replica_payload_does_not_publish_data_or_advance_frontier() {
    let replica = RedDBRuntime::in_memory().unwrap();
    exec(&replica, "CREATE TABLE validated_replay (id INT)");
    let row = UnifiedEntity::table_row(
        EntityId::new(91000),
        "validated_replay",
        1,
        vec![Value::Integer(1)],
    );
    let record = change_rec(1, ChangeOperation::Insert, "validated_replay", &row);
    let applier = LogicalChangeApplier::new(0);
    let mut invalid_metadata = record.clone();
    invalid_metadata.metadata = Some(reddb_wire::replication::ChangeRecordJsonValue::Null);
    let mut invalid_identity = record.clone();
    invalid_identity.entity_id += 1;
    for invalid in [invalid_metadata, invalid_identity] {
        assert!(applier
            .apply(&replica.db(), &invalid, ApplyMode::Replica)
            .is_err());
        assert_eq!(applier.last_applied_lsn(), 0);
        assert_eq!(row_count(&replica, "SELECT id FROM validated_replay"), 0);
    }
    applier
        .apply(&replica.db(), &record, ApplyMode::Replica)
        .unwrap();
    assert_eq!(applier.last_applied_lsn(), 1);
}
