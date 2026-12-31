use crate::runtime_ext;
use reddb_server::storage::engine::{BTree, HEADER_SIZE, PAGE_SIZE};
use reddb_server::storage::{EntityId, UnifiedEntity, UnifiedStore, UnifiedStoreConfig};
use reddb_types::Value;
#[allow(unused_imports)]
use runtime_ext::RuntimeTestExt;
use std::{path::Path, sync::Arc};

fn open(path: &Path) -> UnifiedStore {
    UnifiedStore::open_with_config(path, UnifiedStoreConfig::default().with_page_cache_slots(4))
        .unwrap()
}

fn published_file_bytes(store: &UnifiedStore) -> Vec<u8> {
    use reddb_file::VfsFile;
    use std::io::SeekFrom;
    store
        .pager()
        .unwrap()
        .with_file(|file| {
            let position = file.seek(SeekFrom::Current(0)).unwrap();
            let length = usize::try_from(file.file_len().unwrap()).unwrap();
            let mut bytes = vec![0; length];
            file.seek(SeekFrom::Start(0)).unwrap();
            file.read_exact(&mut bytes).unwrap();
            file.seek(SeekFrom::Start(position)).unwrap();
            bytes
        })
        .unwrap()
}

fn payload(id: u64) -> String {
    let mut state = id + 1;
    (0..1800)
        .map(|_| {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            char::from(b'!' + ((state >> 24) % 90) as u8)
        })
        .collect()
}

fn seed(path: &Path) {
    let store = open(path);
    store.create_collection("rows").unwrap();
    for id in 1..=400 {
        store
            .insert(
                "rows",
                UnifiedEntity::table_row(
                    EntityId::new(id),
                    "rows",
                    id,
                    vec![Value::text(payload(id))],
                ),
            )
            .unwrap();
    }
    store.persist().unwrap();
}

fn root(store: &UnifiedStore) -> u32 {
    let page = store.pager().unwrap().read_manifest_page().unwrap();
    let data = &page.as_bytes()[HEADER_SIZE..];
    let header = reddb_file::decode_native_paged_metadata_header(data)
        .unwrap()
        .unwrap();
    assert_eq!(header.collection_count, 1);
    let mut position = reddb_file::METADATA_HEADER_BYTES;
    let collection = reddb_file::decode_native_paged_collection_root(data, &mut position).unwrap();
    assert_eq!(collection.collection, "rows");
    collection.root_page
}

fn insert_unpublished_row(store: &UnifiedStore) {
    store
        .get_collection("rows")
        .unwrap()
        .insert(UnifiedEntity::table_row(
            EntityId::new(401),
            "rows",
            401,
            vec![Value::text(payload(401))],
        ))
        .unwrap();
}

#[test]
fn unchanged_checkpoint_reuses_the_published_tree_without_growing_the_file() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.rdb");
    seed(&path);
    let store = open(&path);
    let old_root = root(&store);
    let initial_length = std::fs::metadata(&path).unwrap().len();
    store.persist().unwrap();
    assert_eq!(root(&store), old_root);
    let stable_length = std::fs::metadata(&path).unwrap().len();
    if stable_length != initial_length {
        let catalog = store.pager().unwrap().manifest_page_id().unwrap();
        assert_eq!(u64::from(catalog) * PAGE_SIZE as u64, initial_length);
        assert_eq!(stable_length, initial_length + PAGE_SIZE as u64);
    }
    drop(store);
    let store = open(&path);
    for _ in 0..3 {
        store.persist().unwrap();
        assert_eq!(root(&store), old_root);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), stable_length);
    }
}

#[test]
fn repeated_changed_checkpoints_reuse_retired_pages() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    seed(&path);
    let store = open(&path);
    let manager = store.get_collection("rows").expect("");
    let initial_bytes = std::fs::metadata(&path).expect("").len();
    for revision in 1..=24 {
        let mut entity = manager.get(EntityId::new(1)).expect("");
        entity.updated_at += 1;
        manager.update(entity).expect("");
        store.persist().expect("");
        let bytes = std::fs::metadata(&path).expect("").len();
        assert!(bytes <= initial_bytes * 4);
    }
    drop(manager);
    drop(store);
    let recovered = open(&path);
    assert_eq!(recovered.get_collection("rows").expect("").count(), 400);
}

#[test]
fn retired_generations_are_reused_across_restarts() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    seed(&path);
    let initial_bytes = std::fs::metadata(&path).expect("").len();
    for _ in 0..12 {
        let store = open(&path);
        let manager = store.get_collection("rows").expect("");
        let mut entity = manager.get(EntityId::new(1)).expect("");
        entity.updated_at += 1;
        manager.update(entity).expect("");
        store.persist().expect("");
        assert!(std::fs::metadata(&path).expect("").len() <= initial_bytes * 4);
        assert_eq!(manager.count(), 400);
    }
}

#[test]
fn checkpoint_retains_the_previously_published_tree_generation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.rdb");
    seed(&path);
    let store = open(&path);
    let pager = Arc::clone(store.pager().unwrap());
    let old_root = root(&store);
    let old_bytes = pager.read_page(old_root).unwrap().as_bytes().to_vec();
    insert_unpublished_row(&store);
    store.persist().unwrap();
    assert_ne!(root(&store), old_root);
    assert!(pager.read_page(old_root).unwrap().as_bytes().as_slice() == old_bytes.as_slice());
    let old = BTree::with_root(pager, old_root);
    let mut cursor = old.cursor_first().unwrap();
    let mut count = 0;
    while cursor.next().unwrap().is_some() {
        count += 1;
    }
    assert_eq!(count, 400);
}

#[test]
fn physical_metadata_fingerprint_changes_after_an_update_without_a_row_count_change() {
    use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let options = RedDBOptions::persistent(&path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("");
    let runtime = RedDBRuntime::with_options(options).expect("");
    runtime.exec("CREATE TABLE checkpoint_rows (value INT)");
    runtime.exec("INSERT INTO checkpoint_rows (value) VALUES (1)");
    runtime.checkpoint().expect("");
    let physical_root = || {
        runtime
            .db()
            .physical_metadata()
            .expect("")
            .superblock
            .collection_roots["checkpoint_rows"]
    };
    let before = physical_root();
    runtime.checkpoint().expect("");
    assert_eq!(physical_root(), before);
    let manager = runtime
        .db()
        .store()
        .get_collection("checkpoint_rows")
        .expect("");
    let mut entity = manager.query_all(|_| true).remove(0);
    entity.updated_at += 1;
    manager.update(entity).expect("");
    runtime.checkpoint().expect("");
    assert_ne!(physical_root(), before);
    let after = physical_root();
    runtime.checkpoint().expect("");
    assert_eq!(physical_root(), after);
}

#[test]
fn physical_metadata_inspection_does_not_publish_native_ahead_metadata() {
    use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let options = RedDBOptions::persistent(&path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("");
    let runtime = RedDBRuntime::with_options(options).expect("");
    runtime.exec("CREATE TABLE inspection_rows (value INT)");
    runtime.exec("INSERT INTO inspection_rows (value) VALUES (1)");
    runtime.checkpoint().expect("");
    let sidecar = reddb_server::physical::PhysicalMetadataFile::metadata_binary_path_for(&path);
    assert!(!sidecar.exists());
    let metadata_before = runtime
        .db()
        .store()
        .try_get_storage_metadata("physical")
        .expect("");
    let store = runtime.db().store();
    let pager = store.pager().expect("");
    let mut physical = pager.header().expect("").physical;
    physical.sequence += 1;
    pager.update_physical_header(physical).expect("");
    pager.sync().expect("");
    let before = published_file_bytes(&store);
    for _ in 0..3 {
        let metadata = runtime.db().physical_metadata().expect("");
        assert!(metadata
            .superblock
            .collection_roots
            .contains_key("inspection_rows"));
        let _indexes = runtime.db().physical_indexes();
        let _exports = runtime.db().exports();
        assert!(
            runtime
                .db()
                .store()
                .try_get_storage_metadata("physical")
                .expect("")
                == metadata_before
        );
        assert!(published_file_bytes(&store) == before);
    }
    runtime.db().run_maintenance().expect("");
    assert!(
        runtime
            .db()
            .store()
            .try_get_storage_metadata("physical")
            .expect("")
            != metadata_before
    );
}

#[test]
fn metadata_inspection_reads_a_journal_without_healing_the_primary() {
    use reddb_server::{PhysicalMetadataFile, RedDBOptions, RedDBRuntime, StorageDeployPreset};
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect(""),
    )
    .expect("");
    runtime.exec("CREATE TABLE journal_rows (value INT)");
    runtime.checkpoint().expect("");
    let metadata = runtime.db().physical_metadata().expect("");
    let primary = PhysicalMetadataFile::metadata_binary_path_for(&path);
    let journal =
        PhysicalMetadataFile::metadata_journal_path_for(&path, metadata.superblock.sequence);
    runtime
        .db()
        .delete_kv("red.storage.metadata", "physical")
        .expect("");
    metadata.save_to_binary_path(&journal).expect("");
    let bytes = std::fs::read(&journal).expect("");
    std::fs::write(&primary, b"damaged primary").expect("");
    let before = published_file_bytes(&runtime.db().store());
    for _ in 0..3 {
        let inspected = runtime.db().physical_metadata().expect("");
        assert_eq!(inspected.superblock.sequence, metadata.superblock.sequence);
        let _health = runtime.db().health();
        let _authority = runtime.db().physical_authority_status();
        assert!(std::fs::read(&primary).expect("") == b"damaged primary");
        assert!(std::fs::read(&journal).expect("") == bytes);
        assert!(published_file_bytes(&runtime.db().store()) == before);
    }
    runtime.db().run_maintenance().expect("");
    assert!(!primary.exists());
    assert!(!journal.exists());
    assert!(runtime
        .db()
        .store()
        .try_get_storage_metadata("physical")
        .expect("")
        .is_some());
}

#[test]
#[cfg(target_os = "linux")]
fn failed_checkpoint_preserves_all_previously_committed_rows() {
    const CHILD: &str = "REDDB_TEST_CHECKPOINT_FSIZE_PATH";
    if let Some(path) = std::env::var_os(CHILD) {
        let path = Path::new(&path);
        let store = open(path);
        insert_unpublished_row(&store);
        let limit = (std::fs::metadata(path).unwrap().len() / 2).max((64 * PAGE_SIZE) as u64);
        unsafe {
            libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
            assert_eq!(
                libc::setrlimit(
                    libc::RLIMIT_FSIZE,
                    &libc::rlimit {
                        rlim_cur: limit,
                        rlim_max: limit,
                    }
                ),
                0
            );
        }
        let failed = store.persist().is_err();
        std::process::exit(if failed { 0 } else { 91 });
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.rdb");
    seed(&path);
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "paged_checkpoint_rebuild::failed_checkpoint_preserves_all_previously_committed_rows",
            "--nocapture",
        ])
        .env(CHILD, &path)
        .status()
        .unwrap();
    assert!(result.success());
    let recovered = open(&path);
    assert_eq!(recovered.get_collection("rows").unwrap().count(), 400);
    for id in 1..=400 {
        let entity = recovered
            .get_collection("rows")
            .unwrap()
            .get(EntityId::new(id))
            .unwrap();
        assert_eq!(
            entity.data.as_row().unwrap().columns,
            vec![Value::text(payload(id))]
        );
    }
}

#[test]
fn crash_during_freelist_reuse_preserves_allocator() {
    const CHILD: &str = "REDDB_TEST_RECLAIM_ALLOCATOR_PATH";
    let open_pager = |path: &Path| {
        reddb_server::storage::engine::Pager::open(
            path,
            reddb_server::storage::engine::PagerConfig {
                cache_size: 1,
                ..Default::default()
            },
        )
        .expect("")
    };
    if let Some(path) = std::env::var_os(CHILD) {
        let pager = open_pager(Path::new(&path));
        for _ in 0..2048 {
            pager
                .allocate_page(reddb_server::storage::engine::PageType::BTreeLeaf)
                .expect("");
        }
        std::process::exit(0);
    }
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let pager = open_pager(&path);
    let mut pages = Vec::new();
    for _ in 0..32 {
        pages.push(
            pager
                .allocate_page(reddb_server::storage::engine::PageType::BTreeLeaf)
                .expect("")
                .page_id(),
        );
    }
    pager.sync().expect("");
    for id in pages {
        pager.free_page(id).expect("");
    }
    pager.sync().expect("");
    drop(pager);
    assert!(
        std::process::Command::new(std::env::current_exe().expect(""))
            .args([
                "--exact",
                "paged_checkpoint_rebuild::crash_during_freelist_reuse_preserves_allocator"
            ])
            .env(CHILD, &path)
            .status()
            .expect("")
            .success()
    );
    let pager = open_pager(&path);
    pager
        .allocate_page(reddb_server::storage::engine::PageType::BTreeLeaf)
        .expect("");
}

#[test]
fn document_indexes_survive_reused_checkpoints_and_uncheckpointed_wal_recovery() {
    use reddb_server::{RedDBOptions, RedDBRuntime, RuntimeQueryResult, StorageDeployPreset};
    const CHILD: &str = "REDDB_TEST_INDEX_RECOVERY_PATH";
    let runtime = |path: &Path| {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_storage_profile(StorageDeployPreset::Serverless.selection())
                .expect(""),
        )
        .expect("")
    };
    let names = |result: RuntimeQueryResult| {
        result
            .result
            .records
            .iter()
            .map(|row| match row.get("name") {
                Some(Value::Text(name)) => name.to_string(),
                other => panic!("{other:?}"),
            })
            .collect::<Vec<_>>()
    };
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = runtime(Path::new(&path));
        for revision in 1..=12 {
            rt.exec(&format!(
                "UPDATE indexed_docs SET score = {} WHERE name = 'bob'",
                100 + revision
            ));
            rt.checkpoint().expect("");
            assert_eq!(
                names(rt.exec("SELECT name FROM indexed_docs WHERE score > 40 ORDER BY score ASC")),
                vec!["carol", "bob"]
            );
        }
        rt.exec("UPDATE indexed_docs SET score = 200 WHERE name = 'alice'");
        std::process::exit(0);
    }
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("indexes.rdb");
    {
        let rt = runtime(&path);
        rt.exec("CREATE DOCUMENT indexed_docs");
        for (name, score) in [("alice", 30), ("bob", 10), ("carol", 50), ("dave", 20)] {
            rt.exec(&format!(
                "INSERT INTO indexed_docs DOCUMENT VALUES ({{\"name\":\"{name}\",\"score\":{score}}})"
            ));
        }
        rt.exec("CREATE INDEX idx_score ON indexed_docs (score) USING BTREE");
        rt.exec("CREATE INDEX idx_name ON indexed_docs (name) USING HASH");
        rt.checkpoint().expect("");
    }
    let status = std::process::Command::new(std::env::current_exe().expect(""))
        .args([
            "--exact",
            "paged_checkpoint_rebuild::document_indexes_survive_reused_checkpoints_and_uncheckpointed_wal_recovery",
        ])
        .env(CHILD, &path)
        .status()
        .expect("");
    assert!(status.success());
    let rt = runtime(&path);
    assert!(rt
        .index_store_ref()
        .sorted
        .has_index("indexed_docs", "score"));
    assert_eq!(
        names(rt.exec("SELECT name FROM indexed_docs WHERE name = 'alice' AND score = 200")),
        vec!["alice"]
    );
    assert_eq!(
        names(rt.exec("SELECT name FROM indexed_docs WHERE score > 40 ORDER BY score ASC")),
        vec!["carol", "bob", "alice"]
    );
    assert_eq!(
        names(rt.exec("SELECT name FROM indexed_docs ORDER BY score DESC LIMIT 2")),
        vec!["alice", "bob"]
    );
}

#[test]
fn malformed_entity_payload_fails_open_instead_of_silently_losing_the_row() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("payload.rdb");
    seed(&path);
    let root_page = {
        let store = open(&path);
        root(&store)
    };
    let pager = Arc::new(
        reddb_server::storage::engine::Pager::open(
            &path,
            reddb_server::storage::engine::PagerConfig::default(),
        )
        .expect(""),
    );
    let tree = BTree::with_root(Arc::clone(&pager), root_page);
    tree.upsert(&1_u64.to_be_bytes(), &[0xff]).expect("");
    pager.sync().expect("");
    drop(tree);
    drop(pager);
    let damaged = std::fs::read(&path).expect("");
    let error = UnifiedStore::open(&path).err().expect("");
    assert!(error.to_string().contains("rows"));
    assert_eq!(std::fs::read(&path).expect(""), damaged);
}

#[test]
fn embedded_options_preserve_document_contracts_when_opening_an_existing_paged_store() {
    use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("existing.rdb");
    let options = |preset: StorageDeployPreset| {
        RedDBOptions::persistent(&path)
            .with_storage_profile(preset.selection())
            .expect("")
    };
    {
        let runtime =
            RedDBRuntime::with_options(options(StorageDeployPreset::Serverless)).expect("");
        runtime.checkpoint().expect("");
    }
    {
        let runtime = RedDBRuntime::with_options(options(StorageDeployPreset::Embedded)).expect("");
        assert!(runtime.db().is_paged());
        runtime.exec("CREATE DOCUMENT reopened_docs");
        runtime
            .exec("INSERT INTO reopened_docs DOCUMENT VALUES ({\"name\":\"alice\",\"score\":1})");
        runtime.exec("CREATE INDEX idx_reopened_name ON reopened_docs (name) USING HASH");
        runtime.checkpoint().expect("");
    }
    let runtime = RedDBRuntime::with_options(options(StorageDeployPreset::Embedded)).expect("");
    assert!(runtime.db().is_paged());
    assert_eq!(
        runtime
            .db()
            .collection_contract("reopened_docs")
            .expect("")
            .declared_model,
        reddb_server::catalog::CollectionModel::Document,
    );
    assert!(runtime
        .index_store_ref()
        .list_indices("reopened_docs")
        .iter()
        .any(|index| index.name == "idx_reopened_name"));
    runtime.exec("UPDATE reopened_docs SET score = 2 WHERE name = 'alice'");
    let result = runtime.exec("SELECT score FROM reopened_docs WHERE name = 'alice'");
    assert_eq!(
        result.result.records[0].get("score"),
        Some(&Value::Integer(2))
    );
    runtime
        .db()
        .remove_collection_contract("reopened_docs")
        .expect("")
        .expect("");
    runtime.checkpoint().expect("");
    drop(runtime);
    let runtime = RedDBRuntime::with_options(options(StorageDeployPreset::Embedded)).expect("");
    assert!(runtime.db().collection_contract("reopened_docs").is_none());
}

#[test]
fn legacy_paged_document_definition_survives_exit_without_checkpoint() {
    use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    const CHILD: &str = "REDDB_LEGACY_PAGED_CONTRACT_CHILD";
    let options = |path: &Path, preset: StorageDeployPreset| {
        RedDBOptions::persistent(path)
            .with_storage_profile(preset.selection())
            .expect("")
    };
    if let Some(path) = std::env::var_os(CHILD) {
        let runtime =
            RedDBRuntime::with_options(options(Path::new(&path), StorageDeployPreset::Embedded))
                .expect("");
        assert!(runtime.db().is_paged());
        runtime.exec("CREATE DOCUMENT acknowledged_docs");
        runtime.exec("INSERT INTO acknowledged_docs DOCUMENT VALUES ({\"score\":7})");
        std::process::exit(0);
    }
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("legacy.rdb");
    {
        let runtime =
            RedDBRuntime::with_options(options(&path, StorageDeployPreset::Serverless)).expect("");
        runtime.checkpoint().expect("");
    }
    let status = std::process::Command::new(std::env::current_exe().expect(""))
        .args([
            "--exact",
            "paged_checkpoint_rebuild::legacy_paged_document_definition_survives_exit_without_checkpoint",
        ])
        .env(CHILD, &path)
        .status()
        .expect("");
    assert!(status.success());
    let runtime =
        RedDBRuntime::with_options(options(&path, StorageDeployPreset::Embedded)).expect("");
    assert_eq!(
        runtime
            .db()
            .collection_contract("acknowledged_docs")
            .expect("")
            .declared_model,
        reddb_server::catalog::CollectionModel::Document,
    );
    let result = runtime.exec("SELECT score FROM acknowledged_docs");
    assert_eq!(
        result.result.records[0].get("score"),
        Some(&Value::Integer(7))
    );
}

#[test]
fn malformed_collection_name_fails_open_instead_of_truncating_the_catalog() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("catalog.rdb");
    seed(&path);
    let pager = reddb_server::storage::engine::Pager::open(
        &path,
        reddb_server::storage::engine::PagerConfig::default(),
    )
    .expect("");
    let mut page = pager.read_manifest_page().expect("");
    let name = reddb_file::METADATA_HEADER_BYTES + 4;
    assert_eq!(&page.content()[name..name + 4], b"rows");
    page.content_mut()[name] = 0xff;
    page.update_checksum();
    let reference = reddb_file::page_proof::PageReference {
        page_id: page.page_id(),
        digest: reddb_file::page_proof::page_digest(page.as_bytes()),
    };
    pager.write_page(reference.page_id, page).expect("");
    pager.sync().expect("");
    pager.publish_manifest_reference(reference).expect("");
    drop(pager);
    let damaged = std::fs::read(&path).expect("");
    let error = UnifiedStore::open(&path).err().expect("");
    assert!(error.to_string().contains("utf-8"));
    assert_eq!(std::fs::read(&path).expect(""), damaged);
}

#[test]
fn existing_unique_index_if_not_exists_does_not_revalidate_legacy_duplicates() {
    use reddb_server::RedDBRuntime;
    let rt = RedDBRuntime::in_memory().expect("");
    rt.exec("CREATE TABLE lease_rows (id TEXT, holder TEXT)");
    rt.exec("INSERT INTO lease_rows (id,holder) VALUES ('worker','first')");
    rt.exec("CREATE UNIQUE INDEX idx_lease_rows_id ON lease_rows (id)");
    let store = rt.db().store();
    let manager = store.get_collection("lease_rows").expect("");
    let mut duplicate = manager.query_all(|_| true).remove(0);
    duplicate.id = EntityId::new(100_000);
    duplicate.set_logical_id(duplicate.id);
    manager.insert(duplicate).expect("");
    let registry = store.get_collection("red_index_registry").expect("");
    let before = registry.count();
    for _ in 0..3 {
        rt.exec("CREATE UNIQUE INDEX IF NOT EXISTS idx_lease_rows_id ON lease_rows (id)");
    }
    assert_eq!(registry.count(), before);
    assert_eq!(manager.count(), 2);
    assert!(rt
        .execute_query("CREATE UNIQUE INDEX another_lease_id ON lease_rows (id)")
        .is_err());
}

#[test]
fn catalog_observation_does_not_publish_missing_metadata() {
    use reddb_server::{PhysicalMetadataFile, RedDBOptions, RedDBRuntime, StorageDeployPreset};
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("catalog.rdb");
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect(""),
    )
    .expect("");
    rt.exec("CREATE TABLE observed_rows (id INT)");
    rt.exec("INSERT INTO observed_rows (id) VALUES (1)");
    rt.checkpoint().expect("");
    let metadata_paths = [
        PhysicalMetadataFile::metadata_path_for(&path),
        PhysicalMetadataFile::metadata_binary_path_for(&path),
    ];
    for metadata_path in &metadata_paths {
        if metadata_path.exists() {
            std::fs::remove_file(metadata_path).expect("");
        }
    }
    let before = published_file_bytes(&rt.db().store());
    let snapshot = rt.catalog();
    assert!(snapshot
        .collections
        .iter()
        .any(|collection| collection.name == "observed_rows"));
    assert!(metadata_paths.iter().all(|path| !path.exists()));
    assert_eq!(published_file_bytes(&rt.db().store()), before);
}

#[test]
fn metadata_only_health_detects_artifact_descriptor_drift() {
    use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    let directory = tempfile::tempdir().expect("");
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("health.rdb"))
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("")
            .with_capability(reddb_server::api::Capability::FullText),
    )
    .expect("");
    rt.exec("CREATE TABLE artifact_rows (body TEXT)");
    rt.exec("INSERT INTO artifact_rows (body) VALUES ('searchable text')");
    rt.checkpoint().expect("");
    let db = rt.db();
    let before = db.health();
    assert_eq!(
        before
            .diagnostics
            .get("native_vector_artifacts.validation_scope")
            .map(String::as_str),
        Some("metadata-only")
    );
    assert!(!before
        .issues
        .iter()
        .any(|issue| issue.component == "native_vector_artifacts"));
    let store = db.store();
    let mut header = store.physical_file_header().expect("");
    let mut registry = store
        .read_native_registry_summary(header.registry_page)
        .expect("");
    assert!(!registry.vector_artifacts.is_empty());
    registry.vector_artifacts[0].checksum ^= 1;
    let (page, checksum) = store
        .write_native_registry_summary(&registry, Some(header.registry_page))
        .expect("");
    header.registry_page = page;
    header.registry_checksum = checksum;
    store.update_physical_file_header(header).expect("");
    let after = db.health();
    assert!(after
        .issues
        .iter()
        .any(|issue| issue.component == "native_vector_artifacts"
            && issue.message.contains("descriptors diverge")));
}
