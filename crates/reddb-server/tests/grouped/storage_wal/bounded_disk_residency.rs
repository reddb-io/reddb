use reddb_server::storage::{EntityId, UnifiedEntity, UnifiedStore, UnifiedStoreConfig};
use reddb_types::Value;

fn cold_config() -> UnifiedStoreConfig {
    UnifiedStoreConfig {
        page_cache_slots: Some(8),
        resident_memory_bytes_max: Some(128 * 1024),
        ..UnifiedStoreConfig::default()
    }
}

#[test]
fn paged_reopen_and_checkpoint_keep_cold_rows_under_the_resident_budget() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("cold.rdb");
    {
        let store = UnifiedStore::open(&path).expect("");
        store.create_collection("rows").expect("");
        let manager = store.get_collection("rows").expect("");
        manager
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
            .expect("");
        store.persist().expect("");
    }
    {
        let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
        assert!(
            store.segment_memory_bytes() <= 128 * 1024,
            "{}",
            store.segment_memory_bytes()
        );
        assert_eq!(store.get_collection("rows").expect("").count(), 2048);
        let mut row = store
            .try_get("rows", EntityId::new(2048), 128 * 1024)
            .expect("")
            .expect("");
        let reddb_server::storage::EntityData::Row(data) = &mut row.data else {
            panic!()
        };
        data.columns[1] = Value::text("changed");
        store
            .get_collection("rows")
            .expect("")
            .update(row)
            .expect("");
        assert!(store.delete("rows", EntityId::new(1024)).expect(""));
        store.persist().expect("");
        assert!(store.segment_memory_bytes() <= 128 * 1024);
    }
    let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
    assert_eq!(store.get_collection("rows").expect("").count(), 2047);
    for id in [1, 1023, 1025] {
        assert_eq!(
            store
                .try_get("rows", EntityId::new(id), 128 * 1024)
                .expect("")
                .expect("")
                .data
                .as_row()
                .expect("")
                .columns[1],
            Value::text("x".repeat(2048))
        );
    }
    assert!(store
        .try_get("rows", EntityId::new(1024), 128 * 1024)
        .expect("")
        .is_none());
    assert_eq!(
        store
            .try_get("rows", EntityId::new(2048), 128 * 1024)
            .expect("")
            .expect("")
            .data
            .as_row()
            .expect("")
            .columns[1],
        Value::text("changed")
    );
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
        .expect("");
    let row = store
        .try_get("rows", next, 128 * 1024)
        .expect("")
        .expect("");
    assert!(next.raw() > 2048);
    assert!(
        matches!(row.kind, reddb_server::storage::EntityKind::TableRow { row_id, .. } if row_id > 6144)
    );
}

fn cold_fixture(path: &std::path::Path) {
    let store = UnifiedStore::open(path).expect("");
    store.create_collection("rows").expect("");
    store
        .get_collection("rows")
        .expect("")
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
        .expect("");
    store.persist().expect("");
}

#[test]
fn cold_base_rejects_duplicate_individual_and_bulk_ids() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("duplicates.rdb");
    cold_fixture(&path);
    let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
    let manager = store.get_collection("rows").expect("");
    let duplicate =
        UnifiedEntity::table_row(EntityId::new(4), "rows", 12, vec![Value::Integer(99)]);
    assert!(manager.insert(duplicate.clone()).is_err());
    assert!(manager.bulk_insert(vec![duplicate]).is_err());
    assert_eq!(manager.count(), 8);
    assert_eq!(
        store
            .try_get("rows", EntityId::new(4), 128 * 1024)
            .expect("")
            .expect("")
            .data
            .as_row()
            .expect("")
            .columns[0],
        Value::Integer(4)
    );
}

#[test]
fn cold_hot_update_and_batch_delete_survive_checkpoint() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("mutations.rdb");
    cold_fixture(&path);
    {
        let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
        let manager = store.get_collection("rows").expect("");
        let mut row = store
            .try_get("rows", EntityId::new(4), 128 * 1024)
            .expect("")
            .expect("");
        let reddb_server::storage::EntityData::Row(data) = &mut row.data else {
            panic!()
        };
        data.columns[0] = Value::Integer(99);
        manager.update_hot_with_metadata(row, &[], None).expect("");
        assert_eq!(
            store
                .delete_batch("rows", &[EntityId::new(2), EntityId::new(6)])
                .expect("")
                .len(),
            2
        );
        store.persist().expect("");
        store.persist().expect("");
    }
    let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
    assert_eq!(store.get_collection("rows").expect("").count(), 6);
    assert_eq!(
        store
            .try_get("rows", EntityId::new(4), 128 * 1024)
            .expect("")
            .expect("")
            .data
            .as_row()
            .expect("")
            .columns[0],
        Value::Integer(99)
    );
    for id in [2, 6] {
        assert!(store
            .try_get("rows", EntityId::new(id), 128 * 1024)
            .expect("")
            .is_none());
    }
}

#[test]
fn cold_metadata_reads_and_replacements_survive_checkpoint() {
    use reddb_server::storage::{Metadata, MetadataValue};
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("metadata.rdb");
    cold_fixture(&path);
    {
        let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
        let mut metadata = Metadata::new();
        metadata.set("source", MetadataValue::String("cold".into()));
        store
            .set_metadata("rows", EntityId::new(4), metadata)
            .expect("");
        store.persist().expect("");
    }
    let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
    let metadata = store
        .get_collection("rows")
        .expect("")
        .try_get_metadata(EntityId::new(4), 128 * 1024)
        .expect("")
        .expect("");
    assert_eq!(
        metadata.get("source"),
        Some(&MetadataValue::String("cold".into()))
    );
}

#[test]
fn cold_wal_crash_child() {
    let Some(path) = std::env::var_os("REDDB_BOUNDED_WAL_CRASH_PATH") else {
        return;
    };
    let store =
        UnifiedStore::open_with_config(std::path::PathBuf::from(path), cold_config()).expect("");
    let mut entity = store
        .try_get("rows", EntityId::new(4), 128 * 1024)
        .expect("")
        .expect("");
    let reddb_server::storage::EntityData::Row(row) = &mut entity.data else {
        panic!()
    };
    row.columns[0] = Value::Integer(99);
    store
        .get_collection("rows")
        .expect("")
        .update(entity.clone())
        .expect("");
    store
        .set_metadata(
            "rows",
            EntityId::new(4),
            reddb_server::storage::Metadata::new(),
        )
        .expect("");
    store
        .delete_batch("rows", &[EntityId::new(2), EntityId::new(6)])
        .expect("");
    std::process::exit(91);
}

#[test]
fn cold_wal_replay_updates_existing_ids_without_inflating_counts() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("replay.rdb");
    cold_fixture(&path);
    let status = std::process::Command::new(std::env::current_exe().expect(""))
        .args([
            "--exact",
            "bounded_disk_residency::cold_wal_crash_child",
            "--nocapture",
        ])
        .env("REDDB_BOUNDED_WAL_CRASH_PATH", &path)
        .status()
        .expect("");
    assert_eq!(status.code(), Some(91));
    for _ in 0..2 {
        let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
        assert_eq!(store.get_collection("rows").expect("").count(), 6);
        assert_eq!(
            store
                .try_get("rows", EntityId::new(4), 128 * 1024)
                .expect("")
                .expect("")
                .data
                .as_row()
                .expect("")
                .columns[0],
            Value::Integer(99)
        );
        for id in [2, 6] {
            assert!(store
                .try_get("rows", EntityId::new(id), 128 * 1024)
                .expect("")
                .is_none());
        }
        store.persist().expect("");
    }
}

#[test]
fn cold_scan_merges_mutations_in_physical_order_and_propagates_limits() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("scan.rdb");
    cold_fixture(&path);
    let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
    let manager = store.get_collection("rows").expect("");
    store.delete("rows", EntityId::new(3)).expect("");
    manager
        .insert(UnifiedEntity::table_row(
            EntityId::new(9),
            "rows",
            27,
            vec![Value::Integer(9)],
        ))
        .expect("");
    let mut ids = Vec::new();
    manager
        .try_for_each_entity(128 * 1024, |entity| {
            ids.push(entity.id.raw());
            true
        })
        .expect("");
    assert_eq!(ids, vec![1, 2, 4, 5, 6, 7, 8, 9]);
    assert!(manager.try_for_each_entity(1, |_| true).is_err());
    let mut first = Vec::new();
    manager
        .try_scan_for_each(None, 128 * 1024, |entity| {
            first.push(entity.id.raw());
            false
        })
        .expect("");
    assert_eq!(first, vec![1]);
}

#[test]
fn cold_writes_leave_captured_published_generation_unchanged() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("generation.rdb");
    cold_fixture(&path);
    let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
    let manager = store.get_collection("rows").expect("");
    let (base, _) = manager.current_backing_overlay().expect("");
    let before = base
        .get_record(EntityId::new(4), 128 * 1024)
        .expect("")
        .expect("")
        .bytes;
    store.delete_batch("rows", &[EntityId::new(4)]).expect("");
    store
        .insert_auto(
            "rows",
            UnifiedEntity::table_row(EntityId::new(0), "rows", 0, vec![Value::Integer(99)]),
        )
        .expect("");
    assert_eq!(
        base.get_record(EntityId::new(4), 128 * 1024)
            .expect("")
            .expect("")
            .bytes,
        before
    );
    store.persist().expect("");
    assert_eq!(
        base.get_record(EntityId::new(4), 128 * 1024)
            .expect("")
            .expect("")
            .bytes,
        before
    );
    assert!(store
        .try_get("rows", EntityId::new(4), 128 * 1024)
        .expect("")
        .is_none());
}

#[test]
fn cold_checkpoint_preserves_deleted_identity_high_water_marks() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("identity-high-water.rdb");
    cold_fixture(&path);
    {
        let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
        store.delete("rows", EntityId::new(8)).expect("");
        store.persist().expect("");
    }
    let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
    let id = store
        .insert_auto(
            "rows",
            UnifiedEntity::table_row(EntityId::new(0), "rows", 0, vec![Value::Integer(99)]),
        )
        .expect("");
    assert!(id.raw() > 8);
    let entity = store.try_get("rows", id, 128 * 1024).expect("").expect("");
    assert!(
        matches!(entity.kind, reddb_server::storage::EntityKind::TableRow { row_id, .. } if row_id > 24)
    );
}

#[test]
fn prepared_boot_uses_resume_metadata_without_decoding_rows() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("prepared.rdb");
    cold_fixture(&path);
    {
        let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
        store.create_collection("empty").expect("");
        store.persist().expect("");
    }
    assert!(UnifiedStore::open(&path).is_err());
    let mut config = cold_config();
    config.resident_memory_bytes_max = Some(1);
    let store = UnifiedStore::open_with_config(&path, config).expect("");
    assert_eq!(store.get_collection("rows").expect("").count(), 8);
    assert_eq!(store.get_collection("empty").expect("").count(), 0);
    assert!(store.try_get("rows", EntityId::new(1), 1).is_err());
}

#[test]
fn prepared_short_wal_boot_does_not_rebuild_unrelated_cold_payloads() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("short-wal.rdb");
    cold_fixture(&path);
    {
        let store = UnifiedStore::open(&path).expect("");
        store
            .get_collection("rows")
            .expect("")
            .insert(UnifiedEntity::table_row(
                EntityId::new(9),
                "rows",
                27,
                vec![Value::Blob(
                    (0..32 * 1024)
                        .scan(0x1234_5678_u32, |state, _| {
                            *state ^= *state << 13;
                            *state ^= *state >> 17;
                            *state ^= *state << 5;
                            Some(*state as u8)
                        })
                        .collect(),
                )],
            ))
            .expect("");
        store.persist().expect("");
    }
    {
        let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
        store.persist().expect("");
    }
    let status = std::process::Command::new(std::env::current_exe().expect(""))
        .args([
            "--exact",
            "bounded_disk_residency::cold_wal_crash_child",
            "--nocapture",
        ])
        .env("REDDB_BOUNDED_WAL_CRASH_PATH", &path)
        .status()
        .expect("");
    assert_eq!(status.code(), Some(91));
    for _ in 0..2 {
        let mut config = cold_config();
        config.resident_memory_bytes_max = Some(4096);
        let store = UnifiedStore::open_with_config(&path, config).expect("");
        assert_eq!(store.get_collection("rows").expect("").count(), 7);
        assert_eq!(
            store
                .try_get("rows", EntityId::new(4), 4096)
                .expect("")
                .expect("")
                .data
                .as_row()
                .expect("")
                .columns[0],
            Value::Integer(99)
        );
        assert!(store.try_get("rows", EntityId::new(9), 4096).is_err());
    }
}

#[test]
fn cold_base_rejects_duplicate_ids_in_sealed_mutation_overlay() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("sealed-overlay.rdb");
    cold_fixture(&path);
    let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
    let manager = store.get_collection("rows").expect("");
    let row = UnifiedEntity::table_row(EntityId::new(9), "rows", 27, vec![Value::Integer(9)]);
    manager.insert(row.clone()).expect("");
    manager.force_seal().expect("");
    assert!(manager.insert(row).is_err());
    assert_eq!(manager.count(), 9);
}

#[test]
fn owned_cold_cursor_keeps_its_overlay_and_metadata_across_publication() {
    use reddb_server::storage::{EntityData, Metadata, MetadataValue};
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("owned-cursor.rdb");
    cold_fixture(&path);
    let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
    let manager = store.get_collection("rows").expect("");
    let mut row = store
        .try_get("rows", EntityId::new(4), 128 * 1024)
        .expect("")
        .expect("");
    let EntityData::Row(data) = &mut row.data else {
        panic!()
    };
    data.columns[0] = Value::Integer(99);
    manager.update(row).expect("");
    let mut metadata = Metadata::new();
    metadata.set("generation", MetadataValue::String("before".into()));
    store
        .set_metadata("rows", EntityId::new(7), metadata)
        .expect("");
    let cursor = manager.try_paged_entity_cursor(None).expect("").expect("");
    store.delete("rows", EntityId::new(2)).expect("");
    let mut metadata = Metadata::new();
    metadata.set("generation", MetadataValue::String("after".into()));
    store
        .set_metadata("rows", EntityId::new(7), metadata)
        .expect("");
    store.persist().expect("");
    store.persist().expect("");
    let rows = cursor.collect::<Result<Vec<_>, _>>().expect("");
    assert_eq!(
        rows.iter()
            .map(|(entity, _)| entity.id.raw())
            .collect::<Vec<_>>(),
        (1..=8).collect::<Vec<_>>()
    );
    assert_eq!(
        rows[3].0.data.as_row().expect("").columns[0],
        Value::Integer(99)
    );
    assert_eq!(
        rows[6].1.as_ref().expect("").get("generation"),
        Some(&MetadataValue::String("before".into()))
    );
    assert!(store
        .try_get("rows", EntityId::new(2), 128 * 1024)
        .expect("")
        .is_none());
    assert_eq!(
        manager
            .try_get_metadata(EntityId::new(7), 128 * 1024)
            .expect("")
            .expect("")
            .get("generation"),
        Some(&MetadataValue::String("after".into()))
    );
}

#[test]
fn cold_insert_preserves_sequence_order_after_reopen() {
    for cold in [false, true] {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("sequence.rdb");
        cold_fixture(&path);
        let config = if cold {
            cold_config()
        } else {
            UnifiedStoreConfig::default()
        };
        let store = UnifiedStore::open_with_config(&path, config).expect("");
        let previous = store
            .try_get("rows", EntityId::new(8), 128 * 1024)
            .expect("")
            .expect("")
            .sequence_id;
        let id = store
            .insert_auto(
                "rows",
                UnifiedEntity::table_row(EntityId::new(0), "rows", 0, vec![Value::Integer(99)]),
            )
            .expect("");
        let next = store
            .try_get("rows", id, 128 * 1024)
            .expect("")
            .expect("")
            .sequence_id;
        assert!(next > previous);
        if cold {
            store.delete("rows", id).expect("");
            store.persist().expect("");
            drop(store);
            let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
            let successor = store
                .insert_auto(
                    "rows",
                    UnifiedEntity::table_row(
                        EntityId::new(0),
                        "rows",
                        0,
                        vec![Value::Integer(100)],
                    ),
                )
                .expect("");
            let sequence = store
                .try_get("rows", successor, 128 * 1024)
                .expect("")
                .expect("")
                .sequence_id;
            assert!(sequence > next);
        }
    }
}

#[test]
fn prepared_key_lookup_does_not_decode_unrelated_large_values() {
    use reddb_server::storage::{EntityData, RowData};
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("key-index.rdb");
    {
        let store = UnifiedStore::open(&path).expect("");
        store.create_collection("keys").expect("");
        for (id, key, value) in [
            (1, "unrelated", Value::text("x".repeat(32 * 1024))),
            (2, "wanted", Value::Integer(7)),
        ] {
            let mut entity = UnifiedEntity::table_row(EntityId::new(id), "keys", id, vec![]);
            entity.data = EntityData::Row(RowData::with_names(
                vec![Value::text(key), value],
                vec!["key".into(), "value".into()],
            ));
            store.insert("keys", entity).expect("");
        }
        store.persist().expect("");
    }
    let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
    let manager = store.get_collection("keys").expect("");
    assert_eq!(
        manager
            .try_project_key_entity("wanted", None, false, 4096, |entity| entity.id)
            .expect(""),
        Some(EntityId::new(2))
    );
    assert!(manager
        .try_project_key_entity("unrelated", None, false, 4096, |_| ())
        .is_err());
    assert_eq!(
        manager
            .try_project_key_entity("missing", None, false, 4096, |_| ())
            .expect(""),
        None
    );
    let (source, _) = manager.current_backing_overlay().expect("");
    let mut cursor = source.owned_key_cursor("wanted").expect("").expect("");
    drop(source);
    assert!(store.delete("keys", EntityId::new(2)).expect(""));
    store.persist().expect("");
    store.persist().expect("");
    let record = cursor.next_record(4096).expect("").expect("");
    let (entity, _) = record
        .decode_with_budget(store.format_version(), 4096)
        .expect("");
    assert_eq!(
        entity.data.as_row().expect("").get_field("value"),
        Some(&Value::Integer(7))
    );
    assert!(cursor.next_record(4096).expect("").is_none());
    drop(cursor);
    store.persist().expect("");
    assert_eq!(
        manager
            .try_project_key_entity("wanted", None, false, 4096, |_| ())
            .expect(""),
        None
    );
}

#[test]
fn prepared_legacy_positional_keys_keep_a_fallible_scan_fallback() {
    use reddb_server::storage::{EntityData, RowData};
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("positional-keys.rdb");
    {
        let store = UnifiedStore::open(&path).expect("");
        store.create_collection("keys").expect("");
        let mut named = UnifiedEntity::table_row(EntityId::new(1), "keys", 1, vec![]);
        named.data = EntityData::Row(RowData::with_names(
            vec![Value::text("named"), Value::Integer(1)],
            vec!["key".into(), "value".into()],
        ));
        store.insert("keys", named).expect("");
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
            .expect("");
        store.persist().expect("");
    }
    for _ in 0..3 {
        let store = UnifiedStore::open_with_config(&path, cold_config()).expect("");
        let manager = store.get_collection("keys").expect("");
        manager.set_column_schema_if_empty(vec!["key".into(), "value".into()]);
        assert_eq!(
            manager
                .try_project_key_entity("positional", None, false, 4096, |entity| entity.id)
                .expect(""),
            Some(EntityId::new(2))
        );
        assert_eq!(manager.count(), 2);
        store.persist().expect("");
    }
}
