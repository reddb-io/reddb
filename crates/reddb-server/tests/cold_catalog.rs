#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::storage::{EntityId, UnifiedEntity};
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use runtime_ext::RuntimeTestExt;

#[test]
fn legacy_table_catalog_preserves_model_schema_and_count_after_cold_reopen() {
    let directory = tempfile::tempdir().expect("");
    let options = RedDBOptions::persistent(directory.path().join("catalog.rdb"))
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("")
        .with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(false);
    let expected_indexes = {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        let store = runtime.db().store();
        store.create_collection("legacy_catalog_rows").expect("");
        for id in 1..=3 {
            store
                .insert(
                    "legacy_catalog_rows",
                    UnifiedEntity::table_row(
                        EntityId::new(1_000_000 + id),
                        "legacy_catalog_rows",
                        id,
                        vec![Value::Integer(id as i64), Value::text("persisted")],
                    ),
                )
                .expect("");
        }
        assert_legacy_table_catalog(&runtime);
        runtime.checkpoint().expect("");
        legacy_physical_indexes(&runtime)
    };
    let cold_options = RedDBOptions::persistent(directory.path().join("catalog.rdb"))
        .with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(true);
    for _ in 0..2 {
        let runtime = RedDBRuntime::with_options(cold_options.clone()).expect("");
        assert_legacy_table_catalog(&runtime);
        assert_eq!(legacy_physical_indexes(&runtime), expected_indexes);
        runtime.checkpoint().expect("");
        assert_eq!(legacy_physical_indexes(&runtime), expected_indexes);
    }
}

fn legacy_physical_indexes(runtime: &RedDBRuntime) -> Vec<(String, String, String, bool)> {
    let mut indexes = runtime
        .db()
        .physical_metadata()
        .expect("")
        .indexes
        .into_iter()
        .filter(|index| index.collection.as_deref() == Some("legacy_catalog_rows"))
        .map(|index| {
            (
                index.name,
                format!("{:?}", index.kind),
                index.backend,
                index.enabled,
            )
        })
        .collect::<Vec<_>>();
    indexes.sort();
    assert!(!indexes.is_empty());
    indexes
}

fn assert_legacy_table_catalog(runtime: &RedDBRuntime) {
    let result = runtime
        .exec(
            "SELECT model, schema_mode, entities FROM red.collections WHERE name = 'legacy_catalog_rows'",
        );
    assert_eq!(result.result.records.len(), 1);
    let descriptor = &result.result.records[0];
    assert_eq!(descriptor.get("model"), Some(&Value::text("table")));
    assert_eq!(descriptor.get("schema_mode"), Some(&Value::text("strict")));
    assert_eq!(descriptor.get("entities"), Some(&Value::UnsignedInteger(3)));
    let tables = runtime.exec("SELECT name FROM red.tables WHERE name = 'legacy_catalog_rows'");
    assert_eq!(tables.result.records.len(), 1);
    let count = runtime.exec("SELECT COUNT(*) AS total FROM legacy_catalog_rows");
    assert_eq!(
        count.result.records[0]
            .get("total")
            .expect("")
            .display_string(),
        "3"
    );
}

fn cold_fixture() -> (tempfile::TempDir, RedDBRuntime) {
    let directory = tempfile::tempdir().expect("");
    let options = RedDBOptions::persistent(directory.path().join("catalog.rdb"))
        .with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(true);
    {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        let store = runtime.db().store();
        store.create_collection("legacy_catalog_rows").expect("");
        for id in 1..=3 {
            store
                .insert(
                    "legacy_catalog_rows",
                    UnifiedEntity::table_row(
                        EntityId::new(1_000_000 + id),
                        "legacy_catalog_rows",
                        id,
                        vec![Value::Integer(id as i64)],
                    ),
                )
                .expect("");
        }
        runtime.checkpoint().expect("");
    }
    let runtime = RedDBRuntime::with_options(options).expect("");
    (directory, runtime)
}

#[test]
fn cold_catalog_merges_replacements_deletions_and_resident_inserts_once() {
    let (_directory, runtime) = cold_fixture();
    let store = runtime.db().store();
    let manager = store.get_collection("legacy_catalog_rows").expect("");
    manager
        .update(UnifiedEntity::vector(
            EntityId::new(1_000_001),
            "legacy_catalog_rows",
            vec![1.0, 0.0],
        ))
        .expect("");
    store
        .delete("legacy_catalog_rows", EntityId::new(1_000_002))
        .expect("");
    store
        .insert(
            "legacy_catalog_rows",
            UnifiedEntity::table_row(
                EntityId::new(1_000_004),
                "legacy_catalog_rows",
                4,
                vec![Value::Integer(4)],
            ),
        )
        .expect("");
    for checkpoint in [false, true] {
        if checkpoint {
            runtime.checkpoint().expect("");
        }
        let catalog = runtime.try_catalog().expect("");
        let descriptor = catalog
            .collections
            .iter()
            .find(|collection| collection.name == "legacy_catalog_rows")
            .expect("");
        assert_eq!(
            descriptor.model,
            reddb_server::catalog::CollectionModel::TABLE
        );
        assert_eq!(descriptor.entities, 3);
    }
}

#[test]
fn cold_catalog_propagates_corruption_instead_of_reporting_an_empty_collection() {
    use reddb_engine::storage::page::{Page, PageType};
    let (directory, runtime) = cold_fixture();
    let store = runtime.db().store();
    let manager = store.get_collection("legacy_catalog_rows").expect("");
    let root = manager.backing_root_page().expect("");
    let pager = store.pager().expect("");
    let original = pager.read_page(root).expect("");
    pager
        .write_page(root, Page::new(PageType::Overflow, root))
        .expect("");
    let results: Vec<_> = [
        "red.collections",
        "red.tables",
        "red.columns",
        "red.indices",
    ]
    .into_iter()
    .map(|view| {
        (
            view,
            runtime.execute_query(&format!("SELECT * FROM {view}")),
        )
    })
    .collect();
    pager.write_page(root, original).expect("");
    for (view, result) in results {
        let error = result.expect_err("storage errors must not become a successful empty catalog");
        assert!(error.to_string().to_lowercase().contains("page"));
    }
    let fenced = runtime.exec_err("SELECT * FROM red.collections");
    assert!(fenced.to_string().contains("proof mutation failed"));
    drop(manager);
    drop(store);
    drop(runtime);
    let options = RedDBOptions::persistent(directory.path().join("catalog.rdb"))
        .with_memory_budget(64 * 1024 * 1024);
    let reopened = RedDBRuntime::with_options(options).expect("");
    assert_legacy_table_catalog(&reopened);
    let stats =
        reopened.exec("SELECT metric, value FROM red.stats WHERE collection = 'red.memory_budget'");
    assert!(stats.result.records.iter().any(|row| {
        row.get("metric") == Some(&Value::text("bounded_disk_residency"))
            && row.get("value") == Some(&Value::UnsignedInteger(1))
    }));
}

#[test]
fn cold_catalog_shares_memory_admission_with_other_queries() {
    use reddb_server::storage::memory_pools::MemoryPool;
    let (_directory, runtime) = cold_fixture();
    let accounting = runtime.memory_accounting();
    let occupied = runtime.memory_budget().resolved_bytes;
    accounting.charge(MemoryPool::QueryBuffers, occupied);
    let result = runtime.execute_query("SELECT * FROM red.collections");
    assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), occupied);
    accounting.release(MemoryPool::QueryBuffers, occupied);
    let error = result.expect_err("catalog cannot bypass shared query admission");
    assert!(matches!(
        error,
        reddb_server::RedDBError::MaterializationLimitExceeded { .. }
    ));
    assert_legacy_table_catalog(&runtime);
    assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), 0);
}
