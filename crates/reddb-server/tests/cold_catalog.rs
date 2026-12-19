use reddb_server::storage::{EntityId, UnifiedEntity};
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;

#[test]
fn legacy_table_catalog_preserves_model_schema_and_count_after_cold_reopen() {
    let directory = tempfile::tempdir().expect("private catalog fixture");
    let options = RedDBOptions::persistent(directory.path().join("catalog.rdb"))
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("native paged legacy fixture")
        .with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(false);
    let expected_indexes = {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("ordinary runtime");
        let store = runtime.db().store();
        store
            .create_collection("legacy_catalog_rows")
            .expect("legacy collection");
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
                .expect("legacy row without a declared contract");
        }
        assert_legacy_table_catalog(&runtime);
        runtime.checkpoint().expect("persist ordinary fixture");
        legacy_physical_indexes(&runtime)
    };
    // The legacy profile creates a native paged file. Explicit bounded
    // residency currently opens that file through the standalone profile.
    let cold_options = RedDBOptions::persistent(directory.path().join("catalog.rdb"))
        .with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(true);
    for _ in 0..2 {
        let runtime =
            RedDBRuntime::with_options(cold_options.clone()).expect("disk-resident reopen");
        assert_legacy_table_catalog(&runtime);
        assert_eq!(legacy_physical_indexes(&runtime), expected_indexes);
        runtime.checkpoint().expect("checkpoint cold catalog");
        assert_eq!(legacy_physical_indexes(&runtime), expected_indexes);
    }
}

fn legacy_physical_indexes(runtime: &RedDBRuntime) -> Vec<(String, String, String, bool)> {
    let mut indexes = runtime
        .db()
        .physical_metadata()
        .expect("physical metadata")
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
    assert!(
        !indexes.is_empty(),
        "ordinary recovery has an index inventory"
    );
    indexes
}

fn assert_legacy_table_catalog(runtime: &RedDBRuntime) {
    let result = runtime
        .execute_query(
            "SELECT model, schema_mode, entities FROM red.collections WHERE name = 'legacy_catalog_rows'",
        )
        .expect("authoritative catalog query");
    assert_eq!(result.result.records.len(), 1);
    let descriptor = &result.result.records[0];
    assert_eq!(descriptor.get("model"), Some(&Value::text("table")));
    assert_eq!(descriptor.get("schema_mode"), Some(&Value::text("strict")));
    assert_eq!(descriptor.get("entities"), Some(&Value::UnsignedInteger(3)));
    let tables = runtime
        .execute_query("SELECT name FROM red.tables WHERE name = 'legacy_catalog_rows'")
        .expect("typed table catalog must include cold legacy tables");
    assert_eq!(tables.result.records.len(), 1);
    let count = runtime
        .execute_query("SELECT COUNT(*) AS total FROM legacy_catalog_rows")
        .expect("cold data remains present");
    assert_eq!(
        count.result.records[0]
            .get("total")
            .expect("count result")
            .display_string(),
        "3"
    );
}

fn cold_fixture() -> (tempfile::TempDir, RedDBRuntime) {
    let directory = tempfile::tempdir().expect("private catalog fixture");
    let options = RedDBOptions::persistent(directory.path().join("catalog.rdb"))
        .with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(true);
    {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
        let store = runtime.db().store();
        store
            .create_collection("legacy_catalog_rows")
            .expect("collection");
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
                .expect("seed legacy row");
        }
        runtime.checkpoint().expect("persist fixture");
    }
    let runtime = RedDBRuntime::with_options(options).expect("cold reopen");
    (directory, runtime)
}

#[test]
fn cold_catalog_merges_replacements_deletions_and_resident_inserts_once() {
    let (_directory, runtime) = cold_fixture();
    let store = runtime.db().store();
    let manager = store
        .get_collection("legacy_catalog_rows")
        .expect("collection");
    manager
        .update(UnifiedEntity::vector(
            EntityId::new(1_000_001),
            "legacy_catalog_rows",
            vec![1.0, 0.0],
        ))
        .expect("replace a cold table row with a resident vector");
    store
        .delete("legacy_catalog_rows", EntityId::new(1_000_002))
        .expect("delete cold row");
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
        .expect("resident insert");
    for checkpoint in [false, true] {
        if checkpoint {
            runtime.checkpoint().expect("publish the merged generation");
        }
        let catalog = runtime.try_catalog().expect("authoritative catalog");
        let descriptor = catalog
            .collections
            .iter()
            .find(|collection| collection.name == "legacy_catalog_rows")
            .expect("legacy collection");
        assert_eq!(
            descriptor.model,
            reddb_server::catalog::CollectionModel::Table
        );
        assert_eq!(
            descriptor.entities, 3,
            "shadowed and deleted base rows are excluded"
        );
    }
}

#[test]
fn cold_catalog_propagates_corruption_instead_of_reporting_an_empty_collection() {
    use reddb_engine::storage::page::{Page, PageType};
    let (directory, runtime) = cold_fixture();
    let store = runtime.db().store();
    let manager = store
        .get_collection("legacy_catalog_rows")
        .expect("collection");
    let root = manager.backing_root_page().expect("cold root");
    let pager = store.pager().expect("native pager");
    let original = pager.read_page(root).expect("original page");
    pager
        .write_page(root, Page::new(PageType::Overflow, root))
        .expect("inject corruption into the disposable fixture");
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
    pager
        .write_page(root, original)
        .expect("restore fixture page");
    for (view, result) in results {
        let error = result.expect_err("storage errors must not become a successful empty catalog");
        assert!(
            error.to_string().to_lowercase().contains("page"),
            "{view}: {error}"
        );
    }
    let fenced = runtime
        .execute_query("SELECT * FROM red.collections")
        .expect_err("restoring bytes alone must not clear a failed proof");
    assert!(
        fenced.to_string().contains("proof mutation failed"),
        "{fenced}"
    );
    // Restoring bytes cannot clear a failed generation proof in a live tree.
    // Reopen the prepared file through the default path and verify the catalog.
    drop(manager);
    drop(store);
    drop(runtime);
    let options = RedDBOptions::persistent(directory.path().join("catalog.rdb"))
        .with_memory_budget(64 * 1024 * 1024);
    let reopened = RedDBRuntime::with_options(options).expect("reopen restored generation");
    assert_legacy_table_catalog(&reopened);
    let stats = reopened
        .execute_query("SELECT metric, value FROM red.stats WHERE collection = 'red.memory_budget'")
        .expect("active paging policy");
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
    assert!(
        matches!(
            error,
            reddb_server::RedDBError::MaterializationLimitExceeded { .. }
        ),
        "{error}"
    );
    assert_legacy_table_catalog(&runtime);
    assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), 0);
}
