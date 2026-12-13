use reddb_server::storage::{
    EntityData, EntityId, EntityKind, Metadata, MetadataValue, RowData, UnifiedEntity,
    UnifiedStore, UnifiedStoreConfig,
};
use reddb_types::Value;
use std::path::Path;

const BUDGET: usize = 128 * 1024;

fn cold_config() -> UnifiedStoreConfig {
    UnifiedStoreConfig {
        page_cache_slots: Some(8),
        resident_memory_bytes_max: Some(BUDGET as u64),
        ..UnifiedStoreConfig::default()
    }
}

fn open_cold(path: &Path) -> UnifiedStore {
    UnifiedStore::open_with_config(path, cold_config()).expect("cold reopen")
}

fn cold_fixture(path: &Path) {
    let store = UnifiedStore::open(path).expect("create fixture");
    store.create_collection("rows").expect("collection");
    store
        .get_collection("rows")
        .unwrap()
        .bulk_insert(
            (1..=8)
                .map(|id| {
                    UnifiedEntity::table_row(
                        EntityId::new(id),
                        "rows",
                        id * 3,
                        vec![Value::Integer(id as i64)],
                    )
                })
                .collect(),
        )
        .expect("seed rows");
    store.persist().expect("checkpoint seed");
}

fn read_row(store: &UnifiedStore, id: u64) -> UnifiedEntity {
    store
        .try_get("rows", EntityId::new(id), BUDGET)
        .expect("read")
        .expect("row")
}

fn row_col(store: &UnifiedStore, id: u64, col: usize) -> Value {
    read_row(store, id).data.as_row().expect("row").columns[col].clone()
}

fn is_absent(store: &UnifiedStore, id: u64) -> bool {
    store
        .try_get("rows", EntityId::new(id), BUDGET)
        .expect("read")
        .is_none()
}

fn set_col(entity: &mut UnifiedEntity, col: usize, val: Value) {
    let EntityData::Row(data) = &mut entity.data else {
        panic!("row");
    };
    data.columns[col] = val;
}

fn spawn_wal_crash(path: &Path) {
    let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "cold_wal_crash_child", "--nocapture"])
        .env("REDDB_BOUNDED_WAL_CRASH_PATH", path)
        .status()
        .expect("crash subprocess");
    assert_eq!(status.code(), Some(91));
}

fn named_key_row(id: u64, key: &str, value: Value) -> UnifiedEntity {
    let mut entity = UnifiedEntity::table_row(EntityId::new(id), "keys", id, vec![]);
    entity.data = EntityData::Row(RowData::with_names(
        vec![Value::text(key), value],
        vec!["key".into(), "value".into()],
    ));
    entity
}

#[test]
fn paged_reopen_and_checkpoint_keep_cold_rows_under_the_resident_budget() {
    let dir = tempfile::tempdir().expect("private fixture");
    let path = dir.path().join("cold.rdb");
    {
        let store = UnifiedStore::open(&path).expect("create fixture");
        store.create_collection("rows").unwrap();
        store
            .get_collection("rows")
            .unwrap()
            .bulk_insert(
                (1..=2048)
                    .map(|id| {
                        UnifiedEntity::table_row(
                            EntityId::new(id),
                            "rows",
                            id * 3,
                            vec![Value::Integer(id as i64), Value::text("x".repeat(2048))],
                        )
                    })
                    .collect(),
            )
            .unwrap();
        store.persist().unwrap();
    }
    {
        let store = open_cold(&path);
        assert!(store.segment_memory_bytes() <= BUDGET as u64);
        assert_eq!(store.get_collection("rows").unwrap().count(), 2048);
        let mut row = read_row(&store, 2048);
        set_col(&mut row, 1, Value::text("changed"));
        store.get_collection("rows").unwrap().update(row).unwrap();
        assert!(store.delete("rows", EntityId::new(1024)).unwrap());
        store.persist().unwrap();
        assert!(store.segment_memory_bytes() <= BUDGET as u64);
    }
    let store = open_cold(&path);
    assert_eq!(store.get_collection("rows").unwrap().count(), 2047);
    for id in [1, 1023, 1025] {
        assert_eq!(row_col(&store, id, 1), Value::text("x".repeat(2048)));
    }
    assert!(is_absent(&store, 1024));
    assert_eq!(row_col(&store, 2048, 1), Value::text("changed"));
    let next = store
        .insert_auto(
            "rows",
            UnifiedEntity::table_row(
                EntityId::new(0),
                "rows",
                0,
                vec![Value::Integer(2049), Value::text("next")],
            ),
        )
        .unwrap();
    let row = read_row(&store, next.raw());
    assert!(next.raw() > 2048);
    assert!(matches!(row.kind, EntityKind::TableRow { row_id, .. } if row_id > 6144));
}

#[test]
fn cold_base_rejects_duplicate_individual_and_bulk_ids() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("duplicates.rdb");
    cold_fixture(&path);
    let store = open_cold(&path);
    let manager = store.get_collection("rows").unwrap();
    let dup = UnifiedEntity::table_row(EntityId::new(4), "rows", 12, vec![Value::Integer(99)]);
    assert!(manager.insert(dup.clone()).is_err());
    assert!(manager.bulk_insert(vec![dup]).is_err());
    assert_eq!(manager.count(), 8);
    assert_eq!(row_col(&store, 4, 0), Value::Integer(4));
}

#[test]
fn cold_hot_update_and_batch_delete_survive_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mutations.rdb");
    cold_fixture(&path);
    {
        let store = open_cold(&path);
        let mut row = read_row(&store, 4);
        set_col(&mut row, 0, Value::Integer(99));
        store
            .get_collection("rows")
            .unwrap()
            .update_hot_with_metadata(row, &[], None)
            .unwrap();
        assert_eq!(
            store
                .delete_batch("rows", &[EntityId::new(2), EntityId::new(6)])
                .unwrap()
                .len(),
            2
        );
        store.persist().unwrap();
        store.persist().unwrap();
    }
    let store = open_cold(&path);
    assert_eq!(store.get_collection("rows").unwrap().count(), 6);
    assert_eq!(row_col(&store, 4, 0), Value::Integer(99));
    assert!(is_absent(&store, 2) && is_absent(&store, 6));
}

#[test]
fn cold_metadata_reads_and_replacements_survive_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.rdb");
    cold_fixture(&path);
    {
        let store = open_cold(&path);
        let mut metadata = Metadata::new();
        metadata.set("source", MetadataValue::String("cold".into()));
        store
            .set_metadata("rows", EntityId::new(4), metadata)
            .unwrap();
        store.persist().unwrap();
    }
    let store = open_cold(&path);
    let md = store
        .get_collection("rows")
        .unwrap()
        .try_get_metadata(EntityId::new(4), BUDGET)
        .unwrap()
        .unwrap();
    assert_eq!(
        md.get("source"),
        Some(&MetadataValue::String("cold".into()))
    );
}

#[test]
fn cold_wal_crash_child() {
    let Some(path) = std::env::var_os("REDDB_BOUNDED_WAL_CRASH_PATH") else {
        return;
    };
    let store = open_cold(Path::new(&path));
    let mut entity = read_row(&store, 4);
    set_col(&mut entity, 0, Value::Integer(99));
    store
        .get_collection("rows")
        .unwrap()
        .update(entity)
        .unwrap();
    store
        .set_metadata("rows", EntityId::new(4), Metadata::new())
        .unwrap();
    store
        .delete_batch("rows", &[EntityId::new(2), EntityId::new(6)])
        .unwrap();
    std::process::exit(91);
}

#[test]
fn cold_wal_replay_updates_existing_ids_without_inflating_counts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replay.rdb");
    cold_fixture(&path);
    spawn_wal_crash(&path);
    for _ in 0..2 {
        let store = open_cold(&path);
        assert_eq!(store.get_collection("rows").unwrap().count(), 6);
        assert_eq!(row_col(&store, 4, 0), Value::Integer(99));
        assert!(is_absent(&store, 2) && is_absent(&store, 6));
        store.persist().unwrap();
    }
}

#[test]
fn cold_scan_merges_mutations_in_physical_order_and_propagates_limits() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scan.rdb");
    cold_fixture(&path);
    let store = open_cold(&path);
    let manager = store.get_collection("rows").unwrap();
    store.delete("rows", EntityId::new(3)).unwrap();
    manager
        .insert(UnifiedEntity::table_row(
            EntityId::new(9),
            "rows",
            27,
            vec![Value::Integer(9)],
        ))
        .unwrap();
    let mut ids = Vec::new();
    manager
        .try_for_each_entity(BUDGET, |e| {
            ids.push(e.id.raw());
            true
        })
        .unwrap();
    assert_eq!(ids, vec![1, 2, 4, 5, 6, 7, 8, 9]);
    assert!(manager.try_for_each_entity(1, |_| true).is_err());
    let mut first = Vec::new();
    manager
        .try_scan_for_each(None, BUDGET, |e| {
            first.push(e.id.raw());
            false
        })
        .unwrap();
    assert_eq!(first, vec![1]);
}

#[test]
fn cold_writes_leave_captured_published_generation_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("generation.rdb");
    cold_fixture(&path);
    let store = open_cold(&path);
    let (base, _) = store
        .get_collection("rows")
        .unwrap()
        .current_backing_overlay()
        .unwrap();
    let before = base
        .get_record(EntityId::new(4), BUDGET)
        .unwrap()
        .unwrap()
        .bytes;
    store.delete_batch("rows", &[EntityId::new(4)]).unwrap();
    store
        .insert_auto(
            "rows",
            UnifiedEntity::table_row(EntityId::new(0), "rows", 0, vec![Value::Integer(99)]),
        )
        .unwrap();
    assert_eq!(
        base.get_record(EntityId::new(4), BUDGET)
            .unwrap()
            .unwrap()
            .bytes,
        before
    );
    store.persist().unwrap();
    assert_eq!(
        base.get_record(EntityId::new(4), BUDGET)
            .unwrap()
            .unwrap()
            .bytes,
        before
    );
    assert!(is_absent(&store, 4));
}

#[test]
fn cold_checkpoint_preserves_deleted_identity_high_water_marks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("identity-high-water.rdb");
    cold_fixture(&path);
    {
        let store = open_cold(&path);
        store.delete("rows", EntityId::new(8)).unwrap();
        store.persist().unwrap();
    }
    let store = open_cold(&path);
    let id = store
        .insert_auto(
            "rows",
            UnifiedEntity::table_row(EntityId::new(0), "rows", 0, vec![Value::Integer(99)]),
        )
        .unwrap();
    assert!(
        id.raw() > 8,
        "deleted physical identities must not be reused: {id}"
    );
    assert!(
        matches!(read_row(&store, id.raw()).kind, EntityKind::TableRow { row_id, .. } if row_id > 24)
    );
}

#[test]
fn prepared_boot_uses_resume_metadata_without_decoding_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("prepared.rdb");
    cold_fixture(&path);
    {
        let store = open_cold(&path);
        store.create_collection("empty").unwrap();
        store.persist().unwrap();
    }
    assert!(UnifiedStore::open(&path).is_err());
    let mut cfg = cold_config();
    cfg.resident_memory_bytes_max = Some(1);
    let store = UnifiedStore::open_with_config(&path, cfg).expect("prepared boot");
    assert_eq!(store.get_collection("rows").unwrap().count(), 8);
    assert_eq!(store.get_collection("empty").unwrap().count(), 0);
    assert!(store.try_get("rows", EntityId::new(1), 1).is_err());
}

#[test]
fn prepared_short_wal_boot_does_not_rebuild_unrelated_cold_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("short-wal.rdb");
    cold_fixture(&path);
    {
        let store = UnifiedStore::open(&path).unwrap();
        let blob: Vec<u8> = (0..32 * 1024)
            .scan(0x1234_5678_u32, |s, _| {
                *s ^= *s << 13;
                *s ^= *s >> 17;
                *s ^= *s << 5;
                Some(*s as u8)
            })
            .collect();
        store
            .get_collection("rows")
            .unwrap()
            .insert(UnifiedEntity::table_row(
                EntityId::new(9),
                "rows",
                27,
                vec![Value::Blob(blob)],
            ))
            .unwrap();
        store.persist().unwrap();
    }
    open_cold(&path).persist().unwrap();
    spawn_wal_crash(&path);
    for _ in 0..2 {
        let mut cfg = cold_config();
        cfg.resident_memory_bytes_max = Some(4096);
        let store = UnifiedStore::open_with_config(&path, cfg).expect("short WAL boot");
        assert_eq!(store.get_collection("rows").unwrap().count(), 7);
        assert_eq!(
            store
                .try_get("rows", EntityId::new(4), 4096)
                .unwrap()
                .unwrap()
                .data
                .as_row()
                .unwrap()
                .columns[0],
            Value::Integer(99)
        );
        assert!(store.try_get("rows", EntityId::new(9), 4096).is_err());
    }
}

#[test]
fn cold_base_rejects_duplicate_ids_in_sealed_mutation_overlay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sealed-overlay.rdb");
    cold_fixture(&path);
    let store = open_cold(&path);
    let manager = store.get_collection("rows").unwrap();
    let row = UnifiedEntity::table_row(EntityId::new(9), "rows", 27, vec![Value::Integer(9)]);
    manager.insert(row.clone()).unwrap();
    manager.force_seal().unwrap();
    assert!(manager.insert(row).is_err());
    assert_eq!(manager.count(), 9);
}

#[test]
fn owned_cold_cursor_keeps_its_overlay_and_metadata_across_publication() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owned-cursor.rdb");
    cold_fixture(&path);
    let store = open_cold(&path);
    let manager = store.get_collection("rows").unwrap();
    let mut row = read_row(&store, 4);
    set_col(&mut row, 0, Value::Integer(99));
    manager.update(row).unwrap();
    let mut md = Metadata::new();
    md.set("generation", MetadataValue::String("before".into()));
    store.set_metadata("rows", EntityId::new(7), md).unwrap();
    let cursor = manager.try_paged_entity_cursor(None).unwrap().unwrap();

    store.delete("rows", EntityId::new(2)).unwrap();
    let mut md = Metadata::new();
    md.set("generation", MetadataValue::String("after".into()));
    store.set_metadata("rows", EntityId::new(7), md).unwrap();
    store.persist().unwrap();
    store.persist().unwrap();

    let rows = cursor.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(
        rows.iter().map(|(e, _)| e.id.raw()).collect::<Vec<_>>(),
        (1..=8).collect::<Vec<_>>()
    );
    assert_eq!(
        rows[3].0.data.as_row().unwrap().columns[0],
        Value::Integer(99)
    );
    assert_eq!(
        rows[6].1.as_ref().unwrap().get("generation"),
        Some(&MetadataValue::String("before".into()))
    );
    assert!(is_absent(&store, 2));
    assert_eq!(
        manager
            .try_get_metadata(EntityId::new(7), BUDGET)
            .unwrap()
            .unwrap()
            .get("generation"),
        Some(&MetadataValue::String("after".into()))
    );
}

#[test]
fn cold_insert_preserves_sequence_order_after_reopen() {
    for cold in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sequence.rdb");
        cold_fixture(&path);
        let cfg = if cold {
            cold_config()
        } else {
            UnifiedStoreConfig::default()
        };
        let store = UnifiedStore::open_with_config(&path, cfg).unwrap();
        let prev = read_row(&store, 8).sequence_id;
        let id = store
            .insert_auto(
                "rows",
                UnifiedEntity::table_row(EntityId::new(0), "rows", 0, vec![Value::Integer(99)]),
            )
            .unwrap();
        let next = read_row(&store, id.raw()).sequence_id;
        assert!(next > prev, "cold={cold}: {prev} -> {next}");
        if cold {
            store.delete("rows", id).unwrap();
            store.persist().unwrap();
            drop(store);
            let store = open_cold(&path);
            let succ = store
                .insert_auto(
                    "rows",
                    UnifiedEntity::table_row(
                        EntityId::new(0),
                        "rows",
                        0,
                        vec![Value::Integer(100)],
                    ),
                )
                .unwrap();
            assert!(read_row(&store, succ.raw()).sequence_id > next);
        }
    }
}

#[test]
fn prepared_key_lookup_does_not_decode_unrelated_large_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("key-index.rdb");
    {
        let store = UnifiedStore::open(&path).unwrap();
        store.create_collection("keys").unwrap();
        store
            .insert(
                "keys",
                named_key_row(1, "unrelated", Value::text("x".repeat(32 * 1024))),
            )
            .unwrap();
        store
            .insert("keys", named_key_row(2, "wanted", Value::Integer(7)))
            .unwrap();
        store.persist().unwrap();
    }
    let store = open_cold(&path);
    let manager = store.get_collection("keys").unwrap();
    assert_eq!(
        manager
            .try_project_key_entity("wanted", None, false, 4096, |e| e.id)
            .unwrap(),
        Some(EntityId::new(2))
    );
    assert!(manager
        .try_project_key_entity("unrelated", None, false, 4096, |_| ())
        .is_err());
    assert_eq!(
        manager
            .try_project_key_entity("missing", None, false, 4096, |_| ())
            .unwrap(),
        None
    );

    let (source, _) = manager.current_backing_overlay().unwrap();
    let mut cursor = source.owned_key_cursor("wanted").unwrap().unwrap();
    drop(source);
    assert!(store.delete("keys", EntityId::new(2)).unwrap());
    store.persist().unwrap();
    store.persist().unwrap();
    let record = cursor.next_record(4096).unwrap().unwrap();
    let (entity, _) = record
        .decode_with_budget(store.format_version(), 4096)
        .unwrap();
    assert_eq!(
        entity.data.as_row().unwrap().get_field("value"),
        Some(&Value::Integer(7))
    );
    assert!(cursor.next_record(4096).unwrap().is_none());
    drop(cursor);
    store.persist().unwrap();
    assert_eq!(
        manager
            .try_project_key_entity("wanted", None, false, 4096, |_| ())
            .unwrap(),
        None
    );
}

#[test]
fn prepared_legacy_positional_keys_keep_a_fallible_scan_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("positional-keys.rdb");
    {
        let store = UnifiedStore::open(&path).unwrap();
        store.create_collection("keys").unwrap();
        store
            .insert("keys", named_key_row(1, "named", Value::Integer(1)))
            .unwrap();
        store
            .insert(
                "keys",
                UnifiedEntity::table_row(
                    EntityId::new(2),
                    "keys",
                    2,
                    vec![Value::text("positional"), Value::Integer(2)],
                ),
            )
            .unwrap();
        store.persist().unwrap();
    }
    for _ in 0..3 {
        let store = open_cold(&path);
        let manager = store.get_collection("keys").unwrap();
        manager.set_column_schema_if_empty(vec!["key".into(), "value".into()]);
        assert_eq!(
            manager
                .try_project_key_entity("positional", None, false, 4096, |e| e.id)
                .unwrap(),
            Some(EntityId::new(2))
        );
        assert_eq!(manager.count(), 2);
        store.persist().unwrap();
    }
}
